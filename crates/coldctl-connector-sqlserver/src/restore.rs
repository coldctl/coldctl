//! SQL Server DDL is transactional: the journal, target table and their ownership
//! markers are created together or not at all. Data and progress always commit together.
use crate::{
    archive::key_type,
    sqlserver::{
        self, Conn, ROW_BYTES, bad, execute, first, q, rows, schema, select_list, size_expr, table,
        write_expr,
    },
};
use coldctl_core::{
    error::Error,
    source::{
        config::ResolvedConnection,
        connector::{RestoreProgress, RestoreSpec},
        sqlserver_types,
    },
};
use sha2::{Digest, Sha256};
use tiberius::ToSql;

const OWNER_PROPERTY: &str = "coldctl_owner";
/// Stay well below the 2100-parameter request limit.
const MAX_PARAMETERS: usize = 2000;

pub struct RestoreSession {
    conn: Conn,
    spec: RestoreSpec,
    journal: String,
    target: String,
    target_id: i32,
    saved: RestoreProgress,
    in_transaction: bool,
}

fn marker(spec: &RestoreSpec) -> String {
    format!("coldctl:{}", spec.manifest_hash)
}

/// None: no such table. Some(None): a table without an ownership marker.
async fn owner(conn: &mut Conn, schema: &str, name: &str) -> Result<Option<Option<String>>, Error> {
    let row = first(
        conn,
        "SELECT t.object_id, CONVERT(nvarchar(200), ep.value) FROM sys.tables t \
         JOIN sys.schemas s ON s.schema_id=t.schema_id \
         LEFT JOIN sys.extended_properties ep ON ep.class=1 AND ep.major_id=t.object_id AND ep.minor_id=0 AND ep.name=@P3 \
         WHERE s.name=@P1 AND t.name=@P2",
        &[&schema, &name, &OWNER_PROPERTY],
    )
    .await?;
    row.map(|r| sqlserver::text(&r, 1)).transpose()
}

fn mark(schema: &str, name: &str, owner: &str) -> Result<String, Error> {
    // Literal values: sp_addextendedproperty arguments cannot be expressions.
    if !owner
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b':')
    {
        return Err(bad());
    }
    let literal = |s: &str| format!("N'{}'", s.replace('\'', "''"));
    Ok(format!(
        "EXEC sys.sp_addextendedproperty @name=N'{OWNER_PROPERTY}', @value=N'{owner}', \
         @level0type=N'SCHEMA', @level0name={}, @level1type=N'TABLE', @level1name={};",
        literal(schema),
        literal(name)
    ))
}

impl RestoreSession {
    pub async fn open(c: ResolvedConnection, spec: RestoreSpec) -> Result<Self, Error> {
        sqlserver::name(&spec.schema)?;
        sqlserver::name(&spec.table)?;
        if spec
            .plan
            .connector_pin
            .as_ref()
            .is_none_or(|p| p.id != "sqlserver")
            || spec.plan.safety.as_ref().is_none_or(|s| {
                s.source_identity
                    .database_name
                    .eq_ignore_ascii_case(&c.database)
            })
            || !coldctl_core::connectors::model::digest(&spec.manifest_hash)
            || spec.objects_created < 0
            || spec.rows_processed < 0
            || spec.table.starts_with("_coldctl_")
        {
            return Err(bad());
        }
        let mut conn = sqlserver::connect(&c).await?;
        let target = table(&spec.schema, &spec.table);
        let name = format!(
            "_coldctl_restore_{:x}",
            Sha256::digest(format!("{}:{}", spec.schema, spec.table))
        );
        let name = &name[..58];
        let journal = table(&spec.schema, name);
        // Session-owned: released when this connector's connection closes.
        let lock = first(
            &mut conn,
            "DECLARE @r int; EXEC @r = sp_getapplock @Resource=@P1, @LockMode='Exclusive', @LockOwner='Session', @LockTimeout=0; SELECT @r",
            &[&name],
        )
        .await?
        .and_then(|r| r.try_get::<i32, _>(0).ok().flatten());
        if lock.is_none_or(|r| r < 0) {
            return Err(Error::Archive("SQL Server restore target is busy"));
        }
        let owned = marker(&spec);
        let journal_owner = owner(&mut conn, &spec.schema, name).await?;
        let target_owner = owner(&mut conn, &spec.schema, &spec.table).await?;
        let mine =
            |o: &Option<Option<String>>| o.as_ref().is_some_and(|m| m.as_ref() == Some(&owned));
        match (&journal_owner, &target_owner) {
            (None, None) if !spec.validate_only => {
                let mut cols = Vec::new();
                for col in &spec.plan.columns {
                    let (ty, collation, _) = sqlserver_types::parts(&col.postgres_type)?;
                    cols.push(format!(
                        "{} {ty}{} {}",
                        q(&col.name),
                        if collation.is_empty() {
                            String::new()
                        } else {
                            format!(" COLLATE {collation}")
                        },
                        if col.nullable { "NULL" } else { "NOT NULL" }
                    ));
                }
                cols.push(format!("PRIMARY KEY ({})", q(&spec.plan.primary_key)));
                let ddl = format!(
                    "BEGIN TRANSACTION; \
                     CREATE TABLE {journal}(id tinyint PRIMARY KEY, batches bigint NOT NULL, row_count bigint NOT NULL, completed bit NOT NULL, target_id int NULL); \
                     CREATE TABLE {target}({}); \
                     INSERT INTO {journal} VALUES(1,0,0,0,OBJECT_ID(N'{}')); \
                     {} {} \
                     COMMIT TRANSACTION;",
                    cols.join(","),
                    target.replace('\'', "''"),
                    mark(&spec.schema, name, &owned)?,
                    mark(&spec.schema, &spec.table, &owned)?,
                );
                sqlserver::batch(&mut conn, &ddl).await?;
            }
            _ if mine(&journal_owner) && mine(&target_owner) => {}
            (Some(_), _) | (_, Some(_)) => {
                return Err(Error::Archive(
                    "SQL Server target or journal already exists and is not owned by this archive",
                ));
            }
            _ => return Err(bad()),
        }
        let (columns, key, id) = schema(&mut conn, &spec.schema, &spec.table).await?;
        if columns != spec.plan.columns || key != spec.plan.primary_key {
            return Err(bad());
        }
        let recorded = first(
            &mut conn,
            &format!("SELECT target_id FROM {journal} WHERE id=1"),
            &[],
        )
        .await?
        .and_then(|r| r.try_get::<i32, _>(0).ok().flatten());
        if recorded != Some(id as i32) {
            return Err(bad());
        }
        Ok(Self {
            conn,
            spec,
            journal,
            target,
            target_id: id as i32,
            saved: RestoreProgress {
                batches: 0,
                rows: 0,
                completed: false,
            },
            in_transaction: false,
        })
    }

    pub async fn begin(&mut self, verify_count: bool) -> Result<RestoreProgress, Error> {
        if self.in_transaction {
            return Err(bad());
        }
        sqlserver::batch(&mut self.conn, "BEGIN TRANSACTION").await?;
        self.in_transaction = true;
        let row = first(
            &mut self.conn,
            &format!(
                "SELECT batches,row_count,CAST(completed AS int),target_id FROM {} WITH (UPDLOCK, HOLDLOCK) WHERE id=1",
                self.journal
            ),
            &[],
        )
        .await?
        .ok_or_else(bad)?;
        let get = |i| row.try_get::<i64, _>(i).ok().flatten().ok_or_else(bad);
        let (batches, rows_done) = (get(0)?, get(1)?);
        let completed = row.try_get::<i32, _>(2).ok().flatten().ok_or_else(bad)?;
        let target_id = row.try_get::<i32, _>(3).ok().flatten();
        if target_id != Some(self.target_id)
            || batches < 0
            || rows_done < 0
            || batches > self.spec.objects_created
            || rows_done > self.spec.rows_processed
            || !(0..=1).contains(&completed)
        {
            return Err(bad());
        }
        if verify_count {
            let count = first(
                &mut self.conn,
                &format!("SELECT COUNT_BIG(*) FROM {} WITH (HOLDLOCK)", self.target),
                &[],
            )
            .await?
            .and_then(|r| r.try_get::<i64, _>(0).ok().flatten());
            if count != Some(rows_done) {
                return Err(bad());
            }
        }
        let (columns, key, id) =
            schema(&mut self.conn, &self.spec.schema, &self.spec.table).await?;
        if id as i32 != self.target_id
            || columns != self.spec.plan.columns
            || key != self.spec.plan.primary_key
        {
            return Err(bad());
        }
        self.saved = RestoreProgress {
            batches,
            rows: rows_done,
            completed: completed == 1,
        };
        Ok(RestoreProgress {
            batches,
            rows: rows_done,
            completed: completed == 1,
        })
    }

    fn check(&self, rows: &[Vec<Option<String>>]) -> Result<(), Error> {
        if rows.is_empty() || rows.len() > 1000 {
            return Err(bad());
        }
        let mut total = 0usize;
        for row in rows {
            if row.len() != self.spec.plan.columns.len() {
                return Err(bad());
            }
            let size = row.iter().flatten().map(String::len).sum::<usize>();
            total = total.saturating_add(size);
            if size > 65536
                || total > 32 * 1024 * 1024
                || row
                    .iter()
                    .zip(&self.spec.plan.columns)
                    .any(|(v, c)| v.is_none() && !c.nullable)
            {
                return Err(bad());
            }
        }
        Ok(())
    }

    fn keys(&self, rows: &[Vec<Option<String>>]) -> Result<Vec<i64>, Error> {
        let index = self
            .spec
            .plan
            .columns
            .iter()
            .position(|c| c.name == self.spec.plan.primary_key)
            .ok_or_else(bad)?;
        let kind = key_type(&self.spec.plan)?;
        rows.iter()
            .map(|r| sqlserver_types::cursor(kind, r[index].as_deref().ok_or_else(bad)?))
            .collect()
    }

    pub async fn validate(&mut self, rows_expected: &[Vec<Option<String>>]) -> Result<(), Error> {
        if !self.in_transaction {
            return Err(bad());
        }
        self.check(rows_expected)?;
        let keys = self.keys(rows_expected)?;
        let k = q(&self.spec.plan.primary_key);
        let mut actual = Vec::new();
        for chunk in keys.chunks(MAX_PARAMETERS) {
            let placeholders = (1..=chunk.len())
                .map(|i| format!("@P{i}"))
                .collect::<Vec<_>>()
                .join(",");
            let refs = chunk.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
            for row in rows(
                &mut self.conn,
                &format!(
                    "SELECT {} FROM {} WHERE {k} IN ({placeholders}) AND ({})<={ROW_BYTES} ORDER BY {k}",
                    select_list(&self.spec.plan.columns)?,
                    self.target,
                    size_expr(&self.spec.plan.columns),
                ),
                &refs,
            )
            .await?
            {
                actual.push(sqlserver::encode(&row, &self.spec.plan.columns)?);
            }
        }
        let mut expected = rows_expected.to_vec();
        let order = self.keys(&expected)?;
        let mut indexed = order
            .into_iter()
            .zip(expected.drain(..))
            .collect::<Vec<_>>();
        indexed.sort_by_key(|(k, _)| *k);
        if actual != indexed.into_iter().map(|(_, r)| r).collect::<Vec<_>>() {
            return Err(Error::Archive(
                "SQL Server restore values differ from archive",
            ));
        }
        Ok(())
    }

    pub async fn apply(
        &mut self,
        sequence: i64,
        rows_new: &[Vec<Option<String>>],
    ) -> Result<(), Error> {
        if !self.in_transaction
            || self.spec.validate_only
            || self.saved.completed
            || sequence != self.saved.batches + 1
            || sequence > self.spec.objects_created
        {
            return Err(bad());
        }
        self.check(rows_new)?;
        let keys = self.keys(rows_new)?;
        if keys.windows(2).any(|w| w[0] >= w[1]) {
            return Err(bad());
        }
        let columns = &self.spec.plan.columns;
        let names = columns
            .iter()
            .map(|c| q(&c.name))
            .collect::<Vec<_>>()
            .join(",");
        let per_statement = (MAX_PARAMETERS / columns.len().max(1)).clamp(1, 1000);
        for chunk in rows_new.chunks(per_statement) {
            let mut params: Vec<&dyn ToSql> = Vec::new();
            let mut tuples = Vec::new();
            for row in chunk {
                let mut values = Vec::new();
                for (value, column) in row.iter().zip(columns) {
                    match value {
                        None => values.push("NULL".to_owned()),
                        Some(v) => {
                            params.push(v);
                            values.push(write_expr(column, &format!("@P{}", params.len()))?);
                        }
                    }
                }
                tuples.push(format!("({})", values.join(",")));
            }
            let inserted = execute(
                &mut self.conn,
                &format!(
                    "INSERT INTO {} ({names}) VALUES {}",
                    self.target,
                    tuples.join(",")
                ),
                &params,
            )
            .await?;
            if inserted != chunk.len() as u64 {
                return Err(bad());
            }
        }
        let count = self
            .saved
            .rows
            .checked_add(rows_new.len() as i64)
            .ok_or_else(bad)?;
        if count > self.spec.rows_processed {
            return Err(bad());
        }
        // Read back before committing: rejects silent coercion, truncation or code-page loss.
        self.validate(rows_new).await?;
        let updated = execute(
            &mut self.conn,
            &format!(
                "UPDATE {} SET batches=@P1,row_count=@P2 WHERE id=1",
                self.journal
            ),
            &[&sequence, &count],
        )
        .await?;
        if updated != 1 {
            return Err(bad());
        }
        sqlserver::batch(&mut self.conn, "COMMIT TRANSACTION").await?;
        self.in_transaction = false;
        Ok(())
    }

    pub async fn finish(&mut self, completed: bool) -> Result<(), Error> {
        if !self.in_transaction {
            return Err(bad());
        }
        if completed
            && (self.saved.batches != self.spec.objects_created
                || self.saved.rows != self.spec.rows_processed)
        {
            return Err(bad());
        }
        if !self.spec.validate_only && completed {
            execute(
                &mut self.conn,
                &format!("UPDATE {} SET completed=1 WHERE id=1", self.journal),
                &[],
            )
            .await?;
        }
        sqlserver::batch(&mut self.conn, "COMMIT TRANSACTION").await?;
        self.in_transaction = false;
        Ok(())
    }
}
