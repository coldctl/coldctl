//! Bounded, key-locked Oracle deletion transactions.
//!
//! Each batch locks its archived keys with SELECT ... FOR UPDATE WAIT, so a batch
//! waits a bounded time for application transactions and then fails cleanly. Source
//! identity, columns, triggers and incoming foreign keys are checked under those
//! locks and again after the DELETE, before COMMIT. Oracle hides other schemas'
//! triggers and constraints from ALL_ views, so deletion reads the DBA_ views and
//! refuses when it cannot.
use crate::{
    archive::{OracleArchive, key_type},
    oracle::{self, bad, integer, q, select_list, size_expr, table},
};
use ::oracle::sql_type::ToSql;
use coldctl_core::{
    error::Error,
    source::{
        config::ResolvedConnection,
        connector::{DeleteBatchResult, DeleteSpec},
        oracle_types::{self, ROW_BYTES},
    },
};
use std::collections::{HashMap, HashSet};

pub struct DeleteSession {
    archive: OracleArchive,
    spec: DeleteSpec,
    in_transaction: bool,
}

pub const INCOMING_FK: &str = "Oracle deletion refuses incoming foreign keys: parent deletion blocked for every incoming FK, including ON DELETE CASCADE and SET NULL; child archival cannot be assumed";
pub const CATALOG: &str = "Oracle deletion permission missing: SELECT on DBA_TRIGGERS and DBA_CONSTRAINTS (for example SELECT_CATALOG_ROLE) is required to inspect every trigger and incoming foreign key";

/// Triggers and incoming foreign keys on the table, from views no schema can hide from.
pub(crate) fn guard(archive: &OracleArchive, schema: &str, name: &str) -> Result<(), Error> {
    let row = archive
        .conn()
        .first(
            "SELECT (SELECT COUNT(*) FROM dba_triggers WHERE table_owner=:1 AND table_name=:2 AND base_object_type='TABLE'), \
             (SELECT COUNT(*) FROM dba_constraints c JOIN dba_constraints p ON p.owner=c.r_owner AND p.constraint_name=c.r_constraint_name \
               WHERE c.constraint_type='R' AND p.owner=:3 AND p.table_name=:4) FROM dual",
            &[&schema, &name, &schema, &name],
        )
        .map_err(|e| match e {
            Error::Archive("Oracle permission denied") => Error::Archive(CATALOG),
            Error::Archive(m) if m.starts_with("Oracle validation failed") => Error::Archive(CATALOG),
            other => other,
        })?
        .ok_or_else(bad)?;
    if integer(&row, 1)?.ok_or_else(bad)? != 0 {
        return Err(Error::Archive(INCOMING_FK));
    }
    if integer(&row, 0)?.ok_or_else(bad)? != 0 {
        return Err(Error::Archive(
            "Oracle deletion refuses tables with triggers: source-table triggers can affect unarchived data",
        ));
    }
    Ok(())
}

impl DeleteSession {
    pub fn open(connection: ResolvedConnection, spec: DeleteSpec) -> Result<Self, Error> {
        spec.plan.policy.config.validate()?;
        if spec.plan.safety.is_none()
            || spec.plan.live_values()
            || spec.require_empty_children
            || !spec.plan.parent_selection.is_empty()
        {
            return Err(bad());
        }
        let mut archive = OracleArchive::connect(connection)?;
        if archive.identity() != spec.source_identity {
            return Err(Error::Archive(
                "Oracle source identity changed; refusing deletion",
            ));
        }
        archive.validate_resume(&spec.plan)?;
        let c = &spec.plan.policy.config;
        guard(&archive, &c.schema, &c.table)?;
        Ok(Self {
            archive,
            spec,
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
        let result = self.batch_inner(rows);
        if result.is_err() {
            self.abort();
        }
        result
    }

    fn batch_inner(
        &mut self,
        rows_expected: &[Vec<Option<String>>],
    ) -> Result<DeleteBatchResult, Error> {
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
        let (schema, name) = (&plan.policy.config.schema, &plan.policy.config.table);
        let target = table(schema, name);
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
        for row in &found {
            let size = integer(row, 1)?.ok_or_else(bad)?;
            if size > ROW_BYTES {
                // A row that grew past the archive limit has changed since export.
                return Err(Error::Archive(
                    "Oracle source row changed or exceeds archive byte limit",
                ));
            }
            present.push(oracle_types::cursor(kind, &oracle::required(row, 0)?)?);
        }
        // Under the row locks: identity, columns, key and object id are unchanged, and
        // no trigger or incoming foreign key exists.
        self.archive.validate_resume(&plan)?;
        guard(&self.archive, schema, name)?;
        if !present.is_empty() {
            let refs = present.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
            let actual = self.archive.conn().rows(
                &format!(
                    "SELECT {} FROM {target} WHERE {k} IN ({}) ORDER BY {k}",
                    select_list(&plan.columns)?,
                    placeholders(present.len())
                ),
                &refs,
            )?;
            if actual.len() != present.len() {
                return Err(bad());
            }
            for row in &actual {
                let values = oracle::encode(row, &plan.columns)?;
                let key =
                    oracle_types::cursor(kind, values[key_index].as_deref().ok_or_else(bad)?)?;
                if expected.get(&key).copied() != Some(&values) {
                    return Err(Error::Archive(
                        "Oracle source row differs from archive; deletion batch rolled back",
                    ));
                }
            }
            let deleted = self.archive.conn().execute(
                &format!(
                    "DELETE FROM {target} WHERE {k} IN ({})",
                    placeholders(present.len())
                ),
                &refs,
            )?;
            if deleted != present.len() as u64 {
                return Err(bad());
            }
            // Defense in depth: nothing the DELETE could have fired or cascaded into.
            guard(&self.archive, schema, name)?;
        }
        let present_set = present.iter().copied().collect::<HashSet<_>>();
        if present_set.len() != present.len()
            || !present_set.iter().all(|k| expected.contains_key(k))
        {
            return Err(bad());
        }
        self.archive.conn().commit()?;
        self.in_transaction = false;
        Ok(DeleteBatchResult {
            deleted: present.len() as u64,
            absent: (rows_expected.len() - present.len()) as u64,
        })
    }
}
