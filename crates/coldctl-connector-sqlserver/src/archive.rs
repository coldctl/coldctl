use crate::sqlserver::{
    self, Conn, ROW_BYTES, bad, first, q, required, rows, schema, select_list, size_expr, table,
};
use coldctl_core::{
    archive::{
        batch::DataBatch,
        controls::ExecutionControls,
        planner::{ArchivePlan, SourceIdentity},
    },
    error::Error,
    policy::model::Policy,
    source::{config::ResolvedConnection, sqlserver_types},
};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use tiberius::ToSql;

pub struct SqlserverArchive {
    conn: Conn,
    database: String,
    identity: String,
    plan: Option<ArchivePlan>,
    pub(crate) selection: Option<crate::selection::Selection>,
}

/// One bound parameter of a scan predicate.
enum Param {
    Text(String),
    Key(i64),
}
impl Param {
    fn sql(&self) -> &dyn ToSql {
        match self {
            Self::Text(v) => v,
            Self::Key(v) => v,
        }
    }
}

impl SqlserverArchive {
    pub async fn connect(c: ResolvedConnection) -> Result<Self, Error> {
        let mut conn = sqlserver::connect(&c).await?;
        // The broker GUID changes when a database is restored as a copy, so a
        // resume cannot silently continue against a different database.
        let row = first(
            &mut conn,
            "SELECT ISNULL(CONVERT(nvarchar(128), @@SERVERNAME), N'') + N'/' + CONVERT(nvarchar(36), service_broker_guid), name \
             FROM sys.databases WHERE database_id=DB_ID()",
            &[],
        )
        .await?
        .ok_or_else(bad)?;
        Ok(Self {
            conn,
            identity: required(&row, 0)?,
            database: required(&row, 1)?,
            plan: None,
            selection: None,
        })
    }
    pub fn identity(&self) -> &str {
        &self.identity
    }
    pub(crate) fn conn(&mut self) -> &mut Conn {
        &mut self.conn
    }
    pub async fn configure_timeouts(&mut self, c: &ExecutionControls) -> Result<(), Error> {
        c.validate()?;
        // SQL Server has no per-session statement timeout; the host deadline bounds each call.
        sqlserver::batch(
            &mut self.conn,
            &format!("SET LOCK_TIMEOUT {}", c.lock_timeout_ms),
        )
        .await?;
        Ok(())
    }
    pub async fn plan(
        &mut self,
        policy: Policy,
        destination_path: PathBuf,
    ) -> Result<ArchivePlan, Error> {
        policy.config.validate()?;
        let c = &policy.config;
        sqlserver::name(&c.schema)?;
        sqlserver::name(&c.table)?;
        let (columns, key, oid) = schema(&mut self.conn, &c.schema, &c.table).await?;
        if !columns
            .iter()
            .any(|col| col.name == c.time_column && sqlserver_types::temporal(&col.postgres_type))
        {
            return Err(Error::Archive(
                "SQL Server retention requires DATE, DATETIME, SMALLDATETIME, DATETIME2 or DATETIMEOFFSET",
            ));
        }
        if let Some(equal) = &c.equals_column
            && !columns
                .iter()
                .any(|col| col.name == *equal && sqlserver_types::text(&col.postgres_type))
        {
            return Err(Error::Archive(
                "SQL Server --equals-column supports CHAR, VARCHAR, NCHAR and NVARCHAR only",
            ));
        }
        let days = i64::from(c.older_than_days);
        let cutoff_utc = required(
            &first(
                &mut self.conn,
                "SELECT CONVERT(nvarchar(27), DATEADD(day, -CAST(@P1 AS int), SYSUTCDATETIME()), 121)",
                &[&days],
            )
            .await?
            .ok_or_else(bad)?,
            0,
        )?;
        let oid_param = oid as i32;
        let estimated_rows = first(
            &mut self.conn,
            "SELECT CAST(SUM(rows) AS bigint) FROM sys.partitions WHERE object_id=@P1 AND index_id IN (0,1)",
            &[&oid_param],
        )
        .await?
        .and_then(|r| r.try_get::<i64, _>(0).ok().flatten());
        let relationships = sqlserver::relationships(&mut self.conn).await?;
        let incoming = relationships
            .foreign_keys
            .iter()
            .filter(|fk| fk.parent_schema == c.schema && fk.parent_table == c.table)
            .count();
        let outgoing = relationships
            .foreign_keys
            .iter()
            .filter(|fk| fk.child_schema == c.schema && fk.child_table == c.table)
            .count();
        let warnings = vec![
            "SQL Server: freeze eligible rows and membership through export/resume under READ COMMITTED; no reusable snapshot is claimed. Naive DATE/DATETIME/DATETIME2 retention values are compared as UTC. Data-only restore preserves the primary key, column types and collations, not secondary indexes, defaults, constraints, triggers or IDENTITY properties.".into(),
            format!("Visible foreign keys: {incoming} incoming, {outgoing} outgoing. Discovery may omit hidden relationships; see source discover for ordered column mappings and referential actions."),
            "Verified deletion (archive delete) requires DELETE plus database VIEW DEFINITION, and refuses tables with triggers. A table with incoming foreign keys is deleted only as the parent of a coordinated group (archive group), after its children, and only while no child row still references it.".into(),
        ];
        let plan = ArchivePlan {
            parent_selection: vec![],
            destination_config: None,
            connector_pin: None,
            policy,
            destination_path,
            cutoff_utc,
            primary_key: key,
            table_oid: oid,
            columns,
            estimated_rows,
            delete: false,
            warnings,
            safety: None,
        };
        self.plan = Some(plan.clone());
        Ok(plan)
    }
    pub async fn source_identity(&mut self, oid: u32) -> Result<SourceIdentity, Error> {
        let plan = self.plan.as_ref().ok_or_else(bad)?;
        let (schema_name, table_name) = (
            plan.policy.config.schema.clone(),
            plan.policy.config.table.clone(),
        );
        let (columns, key, table_id) = schema(&mut self.conn, &schema_name, &table_name).await?;
        if table_id != oid {
            return Err(bad());
        }
        let signature = serde_json::to_vec(&(
            &self.identity,
            table_id,
            &self.database,
            &schema_name,
            &table_name,
            &columns,
            key,
        ))
        .map_err(|_| bad())?;
        Ok(SourceIdentity {
            database_oid: 0,
            database_name: self.database.clone(),
            schema_signature: format!("{:x}", Sha256::digest(signature)),
        })
    }
    pub async fn validate_resume(&mut self, plan: &ArchivePlan) -> Result<(), Error> {
        if plan.delete
            || plan
                .connector_pin
                .as_ref()
                .is_none_or(|p| p.id != "sqlserver")
        {
            return Err(bad());
        }
        let (columns, key, id) = schema(
            &mut self.conn,
            &plan.policy.config.schema,
            &plan.policy.config.table,
        )
        .await?;
        if columns != plan.columns || key != plan.primary_key || id != plan.table_oid {
            return Err(bad());
        }
        self.plan = Some(plan.clone());
        if let Some(safety) = &plan.safety
            && self.source_identity(plan.table_oid).await? != safety.source_identity
        {
            return Err(Error::Archive(
                "SQL Server source identity or schema changed",
            ));
        }
        Ok(())
    }
    fn predicate(&self, plan: &ArchivePlan) -> Result<(String, Vec<Param>), Error> {
        if !plan.parent_selection.is_empty() {
            return Ok((self.selection_predicate(plan)?, vec![]));
        }
        if plan
            .warnings
            .iter()
            .any(|w| w.starts_with("Automatic child selection:"))
        {
            return Err(Error::Archive(
                "automatic child selection metadata missing; use a compatible agent",
            ));
        }
        let (sql, params) = retention(plan, 1);
        Ok((sql, params.into_iter().map(Param::Text).collect()))
    }
    fn target(plan: &ArchivePlan) -> String {
        table(&plan.policy.config.schema, &plan.policy.config.table)
    }
    pub async fn upper_key(&mut self, plan: &ArchivePlan) -> Result<Option<i64>, Error> {
        let (predicate, params) = self.predicate(plan)?;
        let key = key_type(plan)?;
        let refs = params.iter().map(Param::sql).collect::<Vec<_>>();
        let row = first(
            &mut self.conn,
            &format!(
                "SELECT TOP (1) CONVERT(nvarchar(20),{k}) FROM {} WHERE {predicate} ORDER BY {k} DESC",
                Self::target(plan),
                k = q(&plan.primary_key),
            ),
            &refs,
        )
        .await?;
        row.map(|r| sqlserver_types::cursor(key, &required(&r, 0)?))
            .transpose()
    }
    pub async fn read_batch(
        &mut self,
        plan: &ArchivePlan,
        last: Option<i64>,
        upper: i64,
    ) -> Result<Option<DataBatch>, Error> {
        let key = key_type(plan)?;
        let (mut where_sql, mut params) = self.predicate(plan)?;
        let k = q(&plan.primary_key);
        params.push(Param::Key(upper));
        where_sql.push_str(&format!(" AND {k}<=@P{}", params.len()));
        if let Some(last) = last {
            params.push(Param::Key(last));
            where_sql.push_str(&format!(" AND {k}>@P{}", params.len()));
        }
        // A first bounded query returns only keys and sizes. Never fetch an oversized cell.
        let bytes = size_expr(&plan.columns);
        let limit = plan.policy.config.batch_size.clamp(1, 400);
        let refs = params.iter().map(Param::sql).collect::<Vec<_>>();
        let keys = rows(
            &mut self.conn,
            &format!(
                "SELECT TOP ({limit}) CONVERT(nvarchar(20),{k}), {bytes} FROM {} WHERE {where_sql} ORDER BY {k}",
                Self::target(plan)
            ),
            &refs,
        )
        .await?;
        if keys.is_empty() {
            return Ok(None);
        }
        let mut values = Vec::new();
        for row in &keys {
            let size = row
                .try_get::<i64, _>(1)
                .map_err(|_| bad())?
                .ok_or_else(bad)?;
            if size > ROW_BYTES {
                return Err(Error::Archive(
                    "SQL Server row exceeds supported byte limit",
                ));
            }
            values.push(sqlserver_types::cursor(key, &required(row, 0)?)?);
        }
        let placeholders = (1..=values.len())
            .map(|i| format!("@P{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let refs = values.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
        let fetched = rows(
            &mut self.conn,
            &format!(
                "SELECT {} FROM {} WHERE {k} IN ({placeholders}) AND ({bytes})<={ROW_BYTES} ORDER BY {k}",
                select_list(&plan.columns)?,
                Self::target(plan)
            ),
            &refs,
        )
        .await?;
        if fetched.len() != values.len() {
            return Err(Error::Archive(
                "SQL Server source changed or row exceeded byte limit",
            ));
        }
        let rows = fetched
            .iter()
            .map(|r| sqlserver::encode(r, &plan.columns))
            .collect::<Result<Vec<_>, _>>()?;
        let index = plan
            .columns
            .iter()
            .position(|c| c.name == plan.primary_key)
            .ok_or_else(bad)?;
        let last_key = sqlserver_types::cursor(
            key,
            rows.last().ok_or_else(bad)?[index]
                .as_deref()
                .ok_or_else(bad)?,
        )?;
        if rows
            .iter()
            .map(|r| r[index].as_deref().map(|v| sqlserver_types::cursor(key, v)))
            .zip(&values)
            .any(|(actual, expected)| !matches!(actual, Some(Ok(v)) if v == *expected))
        {
            return Err(Error::Archive(
                "SQL Server source changed during batch read",
            ));
        }
        Ok(Some(DataBatch {
            rows,
            last_key: last_key.into(),
        }))
    }
}

/// The age (and optional equality) filter, with parameters numbered from `@P{first}`.
pub(crate) fn retention(plan: &ArchivePlan, first: usize) -> (String, Vec<String>) {
    let mut sql = format!(
        "{} < CONVERT(datetime2(7), @P{first}, 121)",
        q(&plan.policy.config.time_column)
    );
    let mut params = vec![plan.cutoff_utc.clone()];
    if let (Some(col), Some(value)) = (
        &plan.policy.config.equals_column,
        &plan.policy.config.equals_value,
    ) {
        sql.push_str(&format!(" AND {}=@P{}", q(col), first + 1));
        params.push(value.clone());
    }
    (sql, params)
}

pub fn key_type(plan: &ArchivePlan) -> Result<&str, Error> {
    plan.columns
        .iter()
        .find(|c| c.name == plan.primary_key)
        .map(|c| c.postgres_type.as_str())
        .filter(|kind| sqlserver_types::integer(kind))
        .ok_or_else(bad)
}
