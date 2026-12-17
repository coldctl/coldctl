//! Bounded, key-locked Oracle deletion transactions.
//!
//! Each batch locks its archived keys with SELECT ... FOR UPDATE WAIT, so a batch
//! waits a bounded time for application transactions and then fails cleanly. Source
//! identity, columns, triggers and incoming foreign keys are checked under those
//! locks and again after the DELETE, before COMMIT. Oracle hides other schemas'
//! triggers and constraints from ALL_ views, so deletion reads the DBA_ views and
//! refuses when it cannot.
//!
//! A coordinated parent (after its children) may have incoming foreign keys only
//! when every one is ON DELETE NO ACTION: a row lock does not stop a new child
//! insert in Oracle, but NO ACTION makes the parent DELETE wait for, and then fail
//! on, any child that references it, so no unarchived child can be removed or
//! changed. Live values defer rows that changed or are no longer eligible.
use crate::{
    archive::{OracleArchive, key_type, retention},
    oracle::{self, bad, integer, q, select_list, size_expr, table},
};
use ::oracle::sql_type::ToSql;
use coldctl_core::{
    archive::planner::ArchivePlan,
    error::Error,
    source::{
        config::ResolvedConnection,
        connector::{DeleteBatchResult, DeleteSpec, LiveDeleteBatchResult},
        oracle_types::{self, ROW_BYTES},
    },
};
use std::collections::{HashMap, HashSet};

pub struct DeleteSession {
    archive: OracleArchive,
    spec: DeleteSpec,
    live: bool,
    in_transaction: bool,
}

pub const INCOMING_FK: &str = "Oracle deletion refuses incoming foreign keys: parent deletion blocked for every incoming FK, including ON DELETE CASCADE and SET NULL; child archival cannot be assumed";
pub const CASCADING_FK: &str = "Oracle coordinated parent deletion requires every incoming foreign key to be ON DELETE NO ACTION; CASCADE and SET NULL could change unarchived child rows";
pub const CATALOG: &str = "Oracle deletion permission missing: SELECT on DBA_TRIGGERS and DBA_CONSTRAINTS (for example SELECT_CATALOG_ROLE) is required to inspect every trigger and incoming foreign key";

fn catalog(e: Error) -> Error {
    match e {
        Error::Archive("Oracle permission denied") => Error::Archive(CATALOG),
        Error::Archive(m) if m.starts_with("Oracle validation failed") => Error::Archive(CATALOG),
        other => other,
    }
}

/// Triggers and incoming foreign keys on the table, from views no schema can hide from.
pub(crate) fn guard(
    archive: &OracleArchive,
    schema: &str,
    name: &str,
    allow_incoming: bool,
) -> Result<(), Error> {
    let row = archive
        .conn()
        .first(
            "SELECT (SELECT COUNT(*) FROM dba_triggers WHERE table_owner=:1 AND table_name=:2 AND base_object_type='TABLE'), \
             (SELECT COUNT(*) FROM dba_constraints c JOIN dba_constraints p ON p.owner=c.r_owner AND p.constraint_name=c.r_constraint_name \
               WHERE c.constraint_type='R' AND p.owner=:3 AND p.table_name=:4), \
             (SELECT COUNT(*) FROM dba_constraints c JOIN dba_constraints p ON p.owner=c.r_owner AND p.constraint_name=c.r_constraint_name \
               WHERE c.constraint_type='R' AND p.owner=:5 AND p.table_name=:6 AND c.delete_rule<>'NO ACTION') FROM dual",
            &[&schema, &name, &schema, &name, &schema, &name],
        )
        .map_err(catalog)?
        .ok_or_else(bad)?;
    let incoming = integer(&row, 1)?.ok_or_else(bad)?;
    if incoming != 0 && !allow_incoming {
        return Err(Error::Archive(INCOMING_FK));
    }
    if integer(&row, 2)?.ok_or_else(bad)? != 0 {
        return Err(Error::Archive(if allow_incoming {
            CASCADING_FK
        } else {
            INCOMING_FK
        }));
    }
    if integer(&row, 0)?.ok_or_else(bad)? != 0 {
        return Err(Error::Archive(
            "Oracle deletion refuses tables with triggers: source-table triggers can affect unarchived data",
        ));
    }
    Ok(())
}

/// Live values: a single table whose changed rows are deferred, never deleted.
/// Checked before export and again in every deletion batch.
pub(crate) fn validate_live(archive: &mut OracleArchive, plan: &ArchivePlan) -> Result<(), Error> {
    if !plan.live_values() || !plan.parent_selection.is_empty() || plan.delete {
        return Err(Error::Archive("live values require a single Oracle table"));
    }
    archive.validate_resume(plan)?;
    let (schema, name) = (&plan.policy.config.schema, &plan.policy.config.table);
    // Owner, a DELETE grant to the login, PUBLIC or an enabled role, or DELETE ANY TABLE.
    let permitted = archive
        .conn()
        .first(
            "SELECT CASE WHEN USER=:1 THEN 1 \
             WHEN EXISTS (SELECT 1 FROM all_tab_privs WHERE table_schema=:2 AND table_name=:3 AND privilege='DELETE') THEN 1 \
             WHEN EXISTS (SELECT 1 FROM session_privs WHERE privilege='DELETE ANY TABLE') THEN 1 ELSE 0 END FROM dual",
            &[schema, schema, name],
        )?
        .and_then(|r| integer(&r, 0).ok().flatten());
    if permitted != Some(1) {
        return Err(Error::Archive(
            "live values require DELETE permission on the table",
        ));
    }
    guard(archive, schema, name, false)
}

impl DeleteSession {
    pub fn open(
        connection: ResolvedConnection,
        spec: DeleteSpec,
        live: bool,
    ) -> Result<Self, Error> {
        spec.plan.policy.config.validate()?;
        if spec.plan.safety.is_none()
            || spec.plan.live_values() != live
            || (live && (spec.require_empty_children || !spec.plan.parent_selection.is_empty()))
        {
            return Err(bad());
        }
        let mut archive = OracleArchive::connect(connection)?;
        if archive.identity() != spec.source_identity {
            return Err(Error::Archive(
                "Oracle source identity changed; refusing deletion",
            ));
        }
        if live {
            validate_live(&mut archive, &spec.plan)?;
        } else {
            archive.validate_resume(&spec.plan)?;
            let c = &spec.plan.policy.config;
            guard(&archive, &c.schema, &c.table, spec.require_empty_children)?;
        }
        Ok(Self {
            archive,
            spec,
            live,
            in_transaction: false,
        })
    }

    pub(crate) fn conn(&self) -> &oracle::Conn {
        self.archive.conn()
    }

    /// Roll back an open batch; dropping the session would also roll it back.
    pub fn abort(&mut self) {
        if self.in_transaction {
            let _ = self.archive.conn().rollback();
            self.in_transaction = false;
        }
    }

    pub fn batch(&mut self, rows: &[Vec<Option<String>>]) -> Result<DeleteBatchResult, Error> {
        if self.live {
            return Err(Error::Archive("legacy operation on live deletion session"));
        }
        let result = self.run(rows)?;
        Ok(DeleteBatchResult {
            deleted: result.deleted,
            absent: result.absent,
        })
    }

    pub fn batch_live(
        &mut self,
        rows: &[Vec<Option<String>>],
    ) -> Result<LiveDeleteBatchResult, Error> {
        if !self.live {
            return Err(Error::Archive("live operation on legacy deletion session"));
        }
        self.run(rows)
    }

    fn run(&mut self, rows: &[Vec<Option<String>>]) -> Result<LiveDeleteBatchResult, Error> {
        let result = self.batch_inner(rows);
        if result.is_err() {
            self.abort();
        }
        result
    }

    /// Coordinated parent deletion: no child row may reference a locked parent key.
    /// NO ACTION keys make the DELETE itself wait for and fail on later children;
    /// this check gives the clear error first.
    fn children_absent(&self, keys: &[i64]) -> Result<(), Error> {
        let plan = &self.spec.plan;
        let (schema, name) = (&plan.policy.config.schema, &plan.policy.config.table);
        let found = self
            .archive
            .conn()
            .rows(
                "SELECT c.owner, c.table_name, c.constraint_name, cc.column_name, pc.column_name \
                 FROM dba_constraints c JOIN dba_constraints p ON p.owner=c.r_owner AND p.constraint_name=c.r_constraint_name \
                 JOIN dba_cons_columns cc ON cc.owner=c.owner AND cc.constraint_name=c.constraint_name \
                 JOIN dba_cons_columns pc ON pc.owner=p.owner AND pc.constraint_name=p.constraint_name AND pc.position=cc.position \
                 WHERE c.constraint_type='R' AND p.owner=:1 AND p.table_name=:2 \
                 ORDER BY c.owner, c.table_name, c.constraint_name, cc.position",
                &[schema, name],
            )
            .map_err(catalog)?;
        type Key = (String, String, String);
        let mut incoming: Vec<(Key, Vec<(String, String)>)> = Vec::new();
        for row in &found {
            let id = (
                oracle::required(row, 0)?,
                oracle::required(row, 1)?,
                oracle::required(row, 2)?,
            );
            let pair = (oracle::required(row, 3)?, oracle::required(row, 4)?);
            match incoming.last_mut() {
                Some((last, pairs)) if *last == id => pairs.push(pair),
                _ => incoming.push((id, vec![pair])),
            }
        }
        let target = table(schema, name);
        let placeholders = (1..=keys.len())
            .map(|i| format!(":{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let refs = keys.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
        for ((owner, child, _), pairs) in incoming {
            let join = pairs
                .iter()
                .map(|(c, p)| format!("c.{}=p.{}", q(c), q(p)))
                .collect::<Vec<_>>()
                .join(" AND ");
            let blocked = self.archive.conn().first(
                &format!(
                    "SELECT 1 FROM {} c JOIN {target} p ON {join} WHERE p.{} IN ({placeholders}) FETCH FIRST 1 ROWS ONLY",
                    table(&owner, &child),
                    q(&plan.primary_key)
                ),
                &refs,
            )?;
            if blocked.is_some() {
                return Err(Error::Archive(
                    "Oracle parent deletion blocked for every incoming FK with remaining children; archive, verify and explicitly delete children first",
                ));
            }
        }
        Ok(())
    }

    fn check(&mut self, plan: &ArchivePlan) -> Result<(), Error> {
        if self.live {
            validate_live(&mut self.archive, plan)
        } else {
            let c = &plan.policy.config;
            guard(
                &self.archive,
                &c.schema,
                &c.table,
                self.spec.require_empty_children,
            )
        }
    }

    fn batch_inner(
        &mut self,
        rows_expected: &[Vec<Option<String>>],
    ) -> Result<LiveDeleteBatchResult, Error> {
        let plan = self.spec.plan.clone();
        if self.in_transaction
            || rows_expected.is_empty()
            || rows_expected.len() > 400
            || rows_expected.len() > plan.policy.config.batch_size as usize
        {
            return Err(bad());
        }
        let key_index = plan
            .columns
            .iter()
            .position(|c| c.name == plan.primary_key)
            .ok_or_else(bad)?;
        let kind = key_type(&plan)?;
        let mut expected = HashMap::new();
        for row in rows_expected {
            if row.len() != plan.columns.len()
                || row.iter().flatten().map(String::len).sum::<usize>() > 65536
            {
                return Err(bad());
            }
            let key = oracle_types::cursor(kind, row[key_index].as_deref().ok_or_else(bad)?)?;
            if expected.insert(key, row).is_some() {
                return Err(bad());
            }
        }
        let keys = expected.keys().copied().collect::<Vec<i64>>();
        let target = table(&plan.policy.config.schema, &plan.policy.config.table);
        let k = q(&plan.primary_key);
        let placeholders = |n: usize| {
            (1..=n)
                .map(|i| format!(":{i}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        // Lock the bounded key set before fetching values. Missing keys take no lock,
        // so a later insert cannot be swept up. The first locking read opens the transaction.
        self.in_transaction = true;
        let refs = keys.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
        let found = self.archive.conn().rows(
            &format!(
                "SELECT TO_CHAR({k},'TM9'), {} FROM {target} WHERE {k} IN ({}) FOR UPDATE WAIT {}",
                size_expr(&plan.columns),
                placeholders(keys.len()),
                self.archive.lock_wait_seconds
            ),
            &refs,
        )?;
        let mut present = Vec::new();
        let mut fetch = Vec::new();
        let mut deferred = 0u64;
        for row in &found {
            let size = integer(row, 1)?.ok_or_else(bad)?;
            let key = oracle_types::cursor(kind, &oracle::required(row, 0)?)?;
            present.push(key);
            if size > ROW_BYTES {
                // A row that grew past the archive limit has changed since export.
                if !self.live {
                    return Err(Error::Archive(
                        "Oracle source row changed or exceeds archive byte limit",
                    ));
                }
                deferred += 1;
                continue;
            }
            fetch.push(key);
        }
        // Under the row locks: identity, columns, key and object id are unchanged, and
        // no trigger or disallowed incoming foreign key exists.
        self.archive.validate_resume(&plan)?;
        self.check(&plan)?;
        let mut matched = Vec::new();
        if !fetch.is_empty() {
            // Live values also re-evaluate the retention filter on the locked row.
            // Oracle binds positions in order of appearance, so the filter's
            // placeholders (in the select list) are numbered before the key list's.
            let (eligible, filter) = if self.live {
                let (sql, params) = retention(&plan, 1)?;
                (format!(",CASE WHEN {sql} THEN 1 ELSE 0 END"), params)
            } else {
                (String::new(), vec![])
            };
            let keys_from = filter.len() + 1;
            let mut refs = filter.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
            refs.extend(fetch.iter().map(|v| v as &dyn ToSql));
            let actual = self.archive.conn().rows(
                &format!(
                    "SELECT {}{eligible} FROM {target} WHERE {k} IN ({}) ORDER BY {k}",
                    select_list(&plan.columns)?,
                    (keys_from..keys_from + fetch.len())
                        .map(|i| format!(":{i}"))
                        .collect::<Vec<_>>()
                        .join(",")
                ),
                &refs,
            )?;
            if actual.len() != fetch.len() {
                return Err(bad());
            }
            for row in &actual {
                let values = oracle::encode(row, &plan.columns)?;
                let key =
                    oracle_types::cursor(kind, values[key_index].as_deref().ok_or_else(bad)?)?;
                let same = expected.get(&key).copied() == Some(&values);
                if !self.live {
                    if !same {
                        return Err(Error::Archive(
                            "Oracle source row differs from archive; deletion batch rolled back",
                        ));
                    }
                    matched.push(key);
                    continue;
                }
                // The row stays locked to COMMIT, so a deferral is final for this batch.
                if same && integer(row, plan.columns.len())? == Some(1) {
                    matched.push(key);
                } else {
                    deferred += 1;
                }
            }
        }
        if !matched.is_empty() {
            if self.spec.require_empty_children {
                self.children_absent(&matched)?;
            }
            let refs = matched.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
            let deleted = self.archive.conn().execute(
                &format!(
                    "DELETE FROM {target} WHERE {k} IN ({})",
                    placeholders(matched.len())
                ),
                &refs,
            )?;
            if deleted != matched.len() as u64 {
                return Err(bad());
            }
            // Defense in depth: nothing the DELETE could have fired or cascaded into.
            self.check(&plan)?;
        }
        let present_set = present.iter().copied().collect::<HashSet<_>>();
        if present_set.len() != present.len()
            || !present_set.iter().all(|k| expected.contains_key(k))
        {
            return Err(bad());
        }
        self.archive.conn().commit()?;
        self.in_transaction = false;
        Ok(LiveDeleteBatchResult {
            deleted: matched.len() as u64,
            absent: (rows_expected.len() - present.len()) as u64,
            deferred,
        })
    }
}
