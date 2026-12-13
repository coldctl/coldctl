//! Bounded, key-locked SQL Server deletion transactions.
//!
//! Each batch first takes UPDLOCK row locks on its archived keys. The intent lock
//! this places on the table is held until commit and blocks schema modification
//! (CREATE TRIGGER, adding or dropping a foreign key that references the table),
//! while unrelated DML continues. Triggers, incoming foreign keys, schema and
//! identity are checked under that lock and again after the DELETE, before COMMIT.
use crate::{
    archive::{SqlserverArchive, key_type},
    sqlserver::{self, ROW_BYTES, bad, first, q, rows, select_list, size_expr, table},
};
use coldctl_core::{
    error::Error,
    source::{
        config::ResolvedConnection,
        connector::{DeleteBatchResult, DeleteSpec},
        sqlserver_types,
    },
};
use std::collections::{HashMap, HashSet};
use tiberius::ToSql;

pub struct DeleteSession {
    archive: SqlserverArchive,
    spec: DeleteSpec,
    in_transaction: bool,
}

pub const INCOMING_FK: &str = "SQL Server deletion refuses incoming foreign keys: parent deletion blocked for every incoming FK, including CASCADE and SET NULL; child archival cannot be assumed";

impl DeleteSession {
    pub async fn open(connection: ResolvedConnection, spec: DeleteSpec) -> Result<Self, Error> {
        spec.plan.policy.config.validate()?;
        if spec.plan.safety.is_none() || spec.require_empty_children {
            return Err(bad());
        }
        let archive = SqlserverArchive::connect(connection).await?;
        if archive.identity() != spec.source_identity {
            return Err(Error::Archive(
                "SQL Server source identity changed; refusing deletion",
            ));
        }
        Ok(Self {
            archive,
            spec,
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
        let result = self.batch_inner(rows).await;
        if result.is_err() {
            self.abort().await;
        }
        result
    }

    /// Metadata the batch depends on. Without database-wide VIEW DEFINITION, SQL
    /// Server silently hides triggers and foreign keys, so an empty answer is not proof.
    async fn guard(&mut self, object_id: i32) -> Result<(), Error> {
        let row = first(
            self.archive.conn(),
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
        if value(2)? != 0 {
            return Err(Error::Archive(INCOMING_FK));
        }
        if value(1)? != 0 {
            return Err(Error::Archive(
                "SQL Server deletion refuses tables with triggers: source-table triggers can affect unarchived data",
            ));
        }
        Ok(())
    }

    async fn batch_inner(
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
        let found = rows(
            self.archive.conn(),
            &format!(
                "SELECT CONVERT(nvarchar(20),{k}), {} FROM {target} WITH (UPDLOCK, ROWLOCK) WHERE {k} IN ({}) ORDER BY {k}",
                size_expr(&plan.columns),
                placeholders(keys.len())
            ),
            &refs,
        )
        .await?;
        let mut present = Vec::new();
        for row in &found {
            let size = row
                .try_get::<i64, _>(1)
                .map_err(|_| bad())?
                .ok_or_else(bad)?;
            if size > ROW_BYTES {
                return Err(Error::Archive(
                    "SQL Server source row changed or exceeds archive byte limit",
                ));
            }
            present.push(sqlserver_types::cursor(
                kind,
                &sqlserver::required(row, 0)?,
            )?);
        }
        // Under the table intent lock: identity, columns, key and object_id are unchanged.
        self.archive.validate_resume(&plan).await?;
        let object_id = i32::try_from(plan.table_oid).map_err(|_| bad())?;
        self.guard(object_id).await?;
        if !present.is_empty() {
            let refs = present.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
            let actual = rows(
                self.archive.conn(),
                &format!(
                    "SELECT {} FROM {target} WITH (UPDLOCK, ROWLOCK) WHERE {k} IN ({}) ORDER BY {k}",
                    select_list(&plan.columns)?,
                    placeholders(present.len())
                ),
                &refs,
            )
            .await?;
            if actual.len() != present.len() {
                return Err(bad());
            }
            for row in &actual {
                let actual = sqlserver::encode(row, &plan.columns)?;
                let key =
                    sqlserver_types::cursor(kind, actual[key_index].as_deref().ok_or_else(bad)?)?;
                if expected.get(&key).copied() != Some(&actual) {
                    return Err(Error::Archive(
                        "SQL Server source row differs from archive; deletion batch rolled back",
                    ));
                }
            }
            let deleted = sqlserver::execute(
                self.archive.conn(),
                &format!(
                    "DELETE FROM {target} WHERE {k} IN ({})",
                    placeholders(present.len())
                ),
                &refs,
            )
            .await?;
            if deleted != present.len() as u64 {
                return Err(bad());
            }
            // Defense in depth: nothing the DELETE could have fired or cascaded into.
            self.guard(object_id).await?;
        }
        let present_set = present.iter().copied().collect::<HashSet<_>>();
        if present_set.len() != present.len()
            || !present_set.iter().all(|k| expected.contains_key(k))
        {
            return Err(bad());
        }
        sqlserver::batch(self.archive.conn(), "COMMIT TRANSACTION").await?;
        self.in_transaction = false;
        Ok(DeleteBatchResult {
            deleted: present.len() as u64,
            absent: (rows_expected.len() - present.len()) as u64,
        })
    }
}
