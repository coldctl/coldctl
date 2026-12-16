//! Bounded, key-locked SQL Server deletion transactions.
//!
//! Each batch first takes UPDLOCK row locks on its archived keys. The intent lock
//! this places on the table is held until commit and blocks schema modification
//! (CREATE TRIGGER, adding or dropping a foreign key that references the table),
//! while unrelated DML continues. Triggers, incoming foreign keys, schema and
//! identity are checked under that lock and again after the DELETE, before COMMIT.
use crate::{
    archive::{SqlserverArchive, key_type, retention},
    sqlserver::{self, ROW_BYTES, bad, first, q, rows, select_list, size_expr, table},
};
use coldctl_core::{
    archive::planner::ArchivePlan,
    error::Error,
    source::{
        config::ResolvedConnection,
        connector::{DeleteBatchResult, DeleteSpec, LiveDeleteBatchResult},
        sqlserver_types,
    },
};
use std::collections::{HashMap, HashSet};
use tiberius::ToSql;

pub struct DeleteSession {
    archive: SqlserverArchive,
    spec: DeleteSpec,
    live: bool,
    in_transaction: bool,
}

pub const INCOMING_FK: &str = "SQL Server deletion refuses incoming foreign keys: parent deletion blocked for every incoming FK, including CASCADE and SET NULL; child archival cannot be assumed";

/// Metadata a deletion depends on. Without database-wide VIEW DEFINITION, SQL
/// Server silently hides triggers and foreign keys, so an empty answer is not proof.
pub(crate) async fn guard(
    archive: &mut SqlserverArchive,
    object_id: i32,
    allow_incoming: bool,
) -> Result<(), Error> {
    let row = first(
        archive.conn(),
        "SELECT HAS_PERMS_BY_NAME(NULL, 'DATABASE', 'VIEW DEFINITION'), \
         (SELECT COUNT(*) FROM sys.triggers WHERE parent_id=@P1), \
         (SELECT COUNT(*) FROM sys.foreign_keys WHERE referenced_object_id=@P1)",
        &[&object_id],
    )
    .await?
    .ok_or_else(bad)?;
    let value = |i| row.try_get::<i32, _>(i).ok().flatten().ok_or_else(bad);
    if value(0)? != 1 {
        return Err(Error::Archive(
            "SQL Server deletion permission missing: VIEW DEFINITION on the database is required to inspect every trigger and incoming foreign key",
        ));
    }
    if value(2)? != 0 && !allow_incoming {
        return Err(Error::Archive(INCOMING_FK));
    }
    if value(1)? != 0 {
        return Err(Error::Archive(
            "SQL Server deletion refuses tables with triggers: source-table triggers can affect unarchived data",
        ));
    }
    Ok(())
}

/// Live values: a single table whose changed rows are deferred, never deleted.
/// Checked before export and again in every deletion batch.
pub(crate) async fn validate_live(
    archive: &mut SqlserverArchive,
    plan: &ArchivePlan,
) -> Result<(), Error> {
    if !plan.live_values() || !plan.parent_selection.is_empty() || plan.delete {
        return Err(Error::Archive(
            "live values require a single SQL Server table",
        ));
    }
    archive.validate_resume(plan).await?;
    let object_id = i32::try_from(plan.table_oid).map_err(|_| bad())?;
    let target = table(&plan.policy.config.schema, &plan.policy.config.table);
    let permitted = first(
        archive.conn(),
        "SELECT HAS_PERMS_BY_NAME(@P1, 'OBJECT', 'DELETE')",
        &[&target.as_str()],
    )
    .await?
    .and_then(|r| r.try_get::<i32, _>(0).ok().flatten());
    if permitted != Some(1) {
        return Err(Error::Archive(
            "live values require DELETE permission on the table",
        ));
    }
    guard(archive, object_id, false).await
}

impl DeleteSession {
    pub async fn open(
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
        let mut archive = SqlserverArchive::connect(connection).await?;
        if archive.identity() != spec.source_identity {
            return Err(Error::Archive(
                "SQL Server source identity changed; refusing deletion",
            ));
        }
        if live {
            validate_live(&mut archive, &spec.plan).await?;
        }
        Ok(Self {
            archive,
            spec,
            live,
            in_transaction: false,
        })
    }

    pub async fn abort(&mut self) {
        if self.in_transaction {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let _ = sqlserver::batch(
                    self.archive.conn(),
                    "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION",
                )
                .await;
            })
            .await;
            self.in_transaction = false;
        }
    }

    pub async fn batch(
        &mut self,
        rows: &[Vec<Option<String>>],
    ) -> Result<DeleteBatchResult, Error> {
        if self.live {
            return Err(Error::Archive("legacy operation on live deletion session"));
        }
        let result = self.run(rows).await?;
        Ok(DeleteBatchResult {
            deleted: result.deleted,
            absent: result.absent,
        })
    }

    pub async fn batch_live(
        &mut self,
        rows: &[Vec<Option<String>>],
    ) -> Result<LiveDeleteBatchResult, Error> {
        if !self.live {
            return Err(Error::Archive("live operation on legacy deletion session"));
        }
        self.run(rows).await
    }

    async fn run(&mut self, rows: &[Vec<Option<String>>]) -> Result<LiveDeleteBatchResult, Error> {
        let result = self.batch_inner(rows).await;
        if result.is_err() {
            self.abort().await;
        }
        result
    }

    /// Coordinated parent deletion: every incoming foreign key, CASCADE and SET NULL
    /// included, must have no child row referencing the locked parent keys. Children
    /// are read with locking reads so an in-flight child write is waited for, not missed.
    async fn children_absent(&mut self, object_id: i32, keys: &[i64]) -> Result<(), Error> {
        let plan = &self.spec.plan;
        let (schema, name) = (&plan.policy.config.schema, &plan.policy.config.table);
        let incoming = sqlserver::relationships(self.archive.conn())
            .await?
            .foreign_keys
            .into_iter()
            .filter(|fk| fk.parent_schema == *schema && fk.parent_table == *name)
            .collect::<Vec<_>>();
        let declared = first(
            self.archive.conn(),
            "SELECT COUNT(*) FROM sys.foreign_keys WHERE referenced_object_id=@P1",
            &[&object_id],
        )
        .await?
        .and_then(|r| r.try_get::<i32, _>(0).ok().flatten())
        .ok_or_else(bad)?;
        if usize::try_from(declared).ok() != Some(incoming.len()) {
            return Err(Error::Archive(
                "coordinated deletion cannot inspect every incoming relationship",
            ));
        }
        let target = table(schema, name);
        let placeholders = (1..=keys.len())
            .map(|i| format!("@P{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let refs = keys.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
        for fk in incoming {
            if fk.child_columns.is_empty() || fk.child_columns.len() != fk.parent_columns.len() {
                return Err(bad());
            }
            let join = fk
                .child_columns
                .iter()
                .zip(&fk.parent_columns)
                .map(|(c, p)| format!("c.{}=p.{}", q(c), q(p)))
                .collect::<Vec<_>>()
                .join(" AND ");
            let blocked = first(
                self.archive.conn(),
                &format!(
                    "SELECT TOP (1) 1 FROM {} c WITH (READCOMMITTEDLOCK) JOIN {target} p ON {join} WHERE p.{} IN ({placeholders})",
                    table(&fk.child_schema, &fk.child_table),
                    q(&plan.primary_key)
                ),
                &refs,
            )
            .await?;
            if blocked.is_some() {
                return Err(Error::Archive(
                    "SQL Server parent deletion blocked for every incoming FK with remaining children; archive, verify and explicitly delete children first",
                ));
            }
        }
        Ok(())
    }

    async fn batch_inner(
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
            let key = sqlserver_types::cursor(kind, row[key_index].as_deref().ok_or_else(bad)?)?;
            if expected.insert(key, row).is_some() {
                return Err(bad());
            }
        }
        let keys = expected.keys().copied().collect::<Vec<i64>>();
        let target = table(&plan.policy.config.schema, &plan.policy.config.table);
        let k = q(&plan.primary_key);
        let placeholders = |n: usize| {
            (1..=n)
                .map(|i| format!("@P{i}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        sqlserver::batch(
            self.archive.conn(),
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; BEGIN TRANSACTION",
        )
        .await?;
        self.in_transaction = true;
        // Lock the bounded key set before fetching potentially large values. No range
        // locks are taken for missing keys, so a later insert cannot be swept up.
        let refs = keys.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
        // A coordinated parent takes exclusive row locks: a child insert or update that
        // would reference these rows waits on its foreign key check until commit.
        let lock = if self.spec.require_empty_children {
            "XLOCK, ROWLOCK"
        } else {
            "UPDLOCK, ROWLOCK"
        };
        let found = rows(
            self.archive.conn(),
            &format!(
                "SELECT CONVERT(nvarchar(20),{k}), {} FROM {target} WITH ({lock}) WHERE {k} IN ({}) ORDER BY {k}",
                size_expr(&plan.columns),
                placeholders(keys.len())
            ),
            &refs,
        )
        .await?;
        let mut present = Vec::new();
        let mut fetch = Vec::new();
        let mut deferred = 0u64;
        for row in &found {
            let size = row
                .try_get::<i64, _>(1)
                .map_err(|_| bad())?
                .ok_or_else(bad)?;
            let key = sqlserver_types::cursor(kind, &sqlserver::required(row, 0)?)?;
            present.push(key);
            if size > ROW_BYTES {
                // A row that grew past the archive limit has changed since export.
                if !self.live {
                    return Err(Error::Archive(
                        "SQL Server source row changed or exceeds archive byte limit",
                    ));
                }
                deferred += 1;
                continue;
            }
            fetch.push(key);
        }
        // Under the table intent lock: identity, columns, key and object_id are unchanged.
        self.archive.validate_resume(&plan).await?;
        let object_id = i32::try_from(plan.table_oid).map_err(|_| bad())?;
        if self.live {
            validate_live(&mut self.archive, &plan).await?;
        } else {
            guard(
                &mut self.archive,
                object_id,
                self.spec.require_empty_children,
            )
            .await?;
        }
        let mut matched = Vec::new();
        if !fetch.is_empty() {
            // Live values also re-evaluate the retention filter on the locked row.
            let (eligible, filter) = if self.live {
                let (sql, params) = retention(&plan, fetch.len() + 1);
                (format!(",CASE WHEN {sql} THEN 1 ELSE 0 END"), params)
            } else {
                (String::new(), vec![])
            };
            let mut refs = fetch.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
            refs.extend(filter.iter().map(|v| v as &dyn ToSql));
            let actual = rows(
                self.archive.conn(),
                &format!(
                    "SELECT {}{eligible} FROM {target} WITH ({lock}) WHERE {k} IN ({}) ORDER BY {k}",
                    select_list(&plan.columns)?,
                    placeholders(fetch.len())
                ),
                &refs,
            )
            .await?;
            if actual.len() != fetch.len() {
                return Err(bad());
            }
            for row in &actual {
                let values = sqlserver::encode(row, &plan.columns)?;
                let key =
                    sqlserver_types::cursor(kind, values[key_index].as_deref().ok_or_else(bad)?)?;
                let same = expected.get(&key).copied() == Some(&values);
                if !self.live {
                    if !same {
                        return Err(Error::Archive(
                            "SQL Server source row differs from archive; deletion batch rolled back",
                        ));
                    }
                    matched.push(key);
                    continue;
                }
                let eligible = row
                    .try_get::<i32, _>(plan.columns.len())
                    .map_err(|_| bad())?
                    .ok_or_else(bad)?
                    == 1;
                // The row stays locked to COMMIT, so a deferral is final for this batch.
                if same && eligible {
                    matched.push(key);
                } else {
                    deferred += 1;
                }
            }
        }
        if !matched.is_empty() {
            let refs = matched.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
            if self.spec.require_empty_children {
                self.children_absent(object_id, &matched).await?;
            }
            let deleted = sqlserver::execute(
                self.archive.conn(),
                &format!(
                    "DELETE FROM {target} WHERE {k} IN ({})",
                    placeholders(matched.len())
                ),
                &refs,
            )
            .await?;
            if deleted != matched.len() as u64 {
                return Err(bad());
            }
            // Defense in depth: nothing the DELETE could have fired or cascaded into.
            guard(
                &mut self.archive,
                object_id,
                self.spec.require_empty_children,
            )
            .await?;
        }
        let present_set = present.iter().copied().collect::<HashSet<_>>();
        if present_set.len() != present.len()
            || !present_set.iter().all(|k| expected.contains_key(k))
        {
            return Err(bad());
        }
        sqlserver::batch(self.archive.conn(), "COMMIT TRANSACTION").await?;
        self.in_transaction = false;
        Ok(LiveDeleteBatchResult {
            deleted: matched.len() as u64,
            absent: (rows_expected.len() - present.len()) as u64,
            deferred,
        })
    }
}
