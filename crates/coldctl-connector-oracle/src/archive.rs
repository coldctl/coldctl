use crate::oracle::{self, Conn, bad, q, required, schema, select_list, size_expr, table};
use ::oracle::sql_type::ToSql;
use coldctl_core::{
    archive::{
        batch::DataBatch,
        controls::ExecutionControls,
        planner::{ArchivePlan, SourceIdentity},
    },
    error::Error,
    policy::model::Policy,
    source::{
        config::ResolvedConnection,
        oracle_types::{self, Family, ROW_BYTES},
    },
};
use sha2::{Digest, Sha256};
use std::path::PathBuf;

pub struct OracleArchive {
    conn: Conn,
    database: String,
    identity: String,
    plan: Option<ArchivePlan>,
    pub(crate) lock_wait_seconds: u32,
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

impl OracleArchive {
    pub fn connect(c: ResolvedConnection) -> Result<Self, Error> {
        let conn = oracle::connect(&c)?;
        // A PDB clone or a restored copy gets a new DBID, so a resume cannot silently
        // continue against a different database.
        let row = conn
            .first(
                "SELECT SYS_CONTEXT('USERENV','DBID')||'/'||SYS_CONTEXT('USERENV','DB_UNIQUE_NAME')||'/'||SYS_CONTEXT('USERENV','CON_NAME'), \
                 SYS_CONTEXT('USERENV','CON_NAME') FROM dual",
                &[],
            )?
            .ok_or_else(bad)?;
        Ok(Self {
            identity: required(&row, 0)?,
            database: required(&row, 1)?,
            conn,
            plan: None,
            lock_wait_seconds: 5,
            selection: None,
        })
    }
    pub fn identity(&self) -> &str {
        &self.identity
    }
    pub(crate) fn conn(&self) -> &Conn {
        &self.conn
    }
    pub fn configure_timeouts(&mut self, c: &ExecutionControls) -> Result<(), Error> {
        c.validate()?;
        // Oracle reads never wait for row locks; row locking (deletion) waits at most
        // this many whole seconds. Each call is bounded by the host deadline.
        self.lock_wait_seconds = c.lock_timeout_ms.div_ceil(1000).clamp(1, 60);
        Ok(())
    }
    pub fn plan(
        &mut self,
        policy: Policy,
        destination_path: PathBuf,
    ) -> Result<ArchivePlan, Error> {
        policy.config.validate()?;
        let c = &policy.config;
        oracle::name(&c.schema)?;
        oracle::name(&c.table)?;
        let (columns, key, oid) = schema(&self.conn, &c.schema, &c.table)?;
        if !columns
            .iter()
            .any(|col| col.name == c.time_column && oracle_types::temporal(&col.postgres_type))
        {
            return Err(Error::Archive(
                "Oracle retention requires a DATE or TIMESTAMP column (with or without time zone)",
            ));
        }
        if let Some(equal) = &c.equals_column
            && !columns
                .iter()
                .any(|col| col.name == *equal && oracle_types::text(&col.postgres_type))
        {
            return Err(Error::Archive(
                "Oracle --equals-column supports CHAR, VARCHAR2, NCHAR and NVARCHAR2 only",
            ));
        }
        let days = i64::from(c.older_than_days);
        let cutoff_utc = required(
            &self
                .conn
                .first(
                    "SELECT TO_CHAR(SYS_EXTRACT_UTC(SYSTIMESTAMP) - NUMTODSINTERVAL(:1,'DAY'),'YYYY-MM-DD HH24:MI:SS.FF6') FROM dual",
                    &[&days],
                )?
                .ok_or_else(bad)?,
            0,
        )?;
        let estimated_rows = self
            .conn
            .first(
                "SELECT num_rows FROM all_tables WHERE owner=:1 AND table_name=:2",
                &[&c.schema, &c.table],
            )?
            .and_then(|r| oracle::integer(&r, 0).ok().flatten());
        let relationships = oracle::relationships(&self.conn)?;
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
            "Oracle: freeze eligible rows and membership through export/resume under READ COMMITTED; no reusable snapshot is claimed. DATE and TIMESTAMP retention values are compared as UTC; DATE cutoffs round down to the second. Data-only restore preserves the primary key and column types, not secondary indexes, defaults, constraints, triggers, identity properties or storage clauses.".into(),
            format!("Visible foreign keys: {incoming} incoming, {outgoing} outgoing. Discovery may omit relationships owned by schemas this login cannot see; see source discover for ordered column mappings and delete rules."),
            "Verified deletion (archive delete) requires DELETE on the table plus SELECT on DBA_TRIGGERS and DBA_CONSTRAINTS (for example SELECT_CATALOG_ROLE), and refuses tables with triggers. A table with incoming foreign keys is deleted only as the parent of a coordinated group (archive group), after its children, only when every incoming key is ON DELETE NO ACTION and no child row still references it.".into(),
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
    pub fn source_identity(&mut self, oid: u32) -> Result<SourceIdentity, Error> {
        let plan = self.plan.as_ref().ok_or_else(bad)?;
        let (schema_name, table_name) = (
            plan.policy.config.schema.clone(),
            plan.policy.config.table.clone(),
        );
        let (columns, key, table_id) = schema(&self.conn, &schema_name, &table_name)?;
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
    pub fn validate_resume(&mut self, plan: &ArchivePlan) -> Result<(), Error> {
        if plan.delete || plan.connector_pin.as_ref().is_none_or(|p| p.id != "oracle") {
            return Err(bad());
        }
        let (columns, key, id) = schema(
            &self.conn,
            &plan.policy.config.schema,
            &plan.policy.config.table,
        )?;
        if columns != plan.columns || key != plan.primary_key || id != plan.table_oid {
            return Err(bad());
        }
        self.plan = Some(plan.clone());
        if let Some(safety) = &plan.safety
            && self.source_identity(plan.table_oid)? != safety.source_identity
        {
            return Err(Error::Archive("Oracle source identity or schema changed"));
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
        let (sql, params) = retention(plan, 1)?;
        Ok((sql, params.into_iter().map(Param::Text).collect()))
    }
    fn target(plan: &ArchivePlan) -> String {
        table(&plan.policy.config.schema, &plan.policy.config.table)
    }
    pub fn upper_key(&mut self, plan: &ArchivePlan) -> Result<Option<i64>, Error> {
        let (predicate, params) = self.predicate(plan)?;
        let key = key_type(plan)?;
        let refs = params.iter().map(Param::sql).collect::<Vec<_>>();
        let row = self.conn.first(
            &format!(
                "SELECT TO_CHAR({k},'TM9') FROM {} WHERE {predicate} ORDER BY {k} DESC FETCH FIRST 1 ROWS ONLY",
                Self::target(plan),
                k = q(&plan.primary_key),
            ),
            &refs,
        )?;
        row.map(|r| oracle_types::cursor(key, &required(&r, 0)?))
            .transpose()
            .map_err(|_| integer_key())
    }
    pub fn read_batch(
        &mut self,
        plan: &ArchivePlan,
        last: Option<i64>,
        upper: i64,
    ) -> Result<Option<DataBatch>, Error> {
        let key = key_type(plan)?;
        let (mut where_sql, mut params) = self.predicate(plan)?;
        let k = q(&plan.primary_key);
        params.push(Param::Key(upper));
        where_sql.push_str(&format!(" AND {k}<=:{}", params.len()));
        if let Some(last) = last {
            params.push(Param::Key(last));
            where_sql.push_str(&format!(" AND {k}>:{}", params.len()));
        }
        // A first bounded query returns only keys and sizes. Never fetch an oversized cell.
        let bytes = size_expr(&plan.columns);
        let limit = plan.policy.config.batch_size.clamp(1, 400);
        let refs = params.iter().map(Param::sql).collect::<Vec<_>>();
        let keys = self.conn.rows(
            &format!(
                "SELECT TO_CHAR({k},'TM9'), {bytes} FROM {} WHERE {where_sql} ORDER BY {k} FETCH FIRST {limit} ROWS ONLY",
                Self::target(plan)
            ),
            &refs,
        )?;
        if keys.is_empty() {
            return Ok(None);
        }
        let mut values = Vec::new();
        for row in &keys {
            let size = oracle::integer(row, 1)?.ok_or_else(bad)?;
            if size > ROW_BYTES {
                return Err(Error::Archive("Oracle row exceeds supported byte limit"));
            }
            values.push(oracle_types::cursor(key, &required(row, 0)?).map_err(|_| integer_key())?);
        }
        let placeholders = (1..=values.len())
            .map(|i| format!(":{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let refs = values.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
        let fetched = self.conn.rows(
            &format!(
                "SELECT {} FROM {} WHERE {k} IN ({placeholders}) AND ({bytes})<={ROW_BYTES} ORDER BY {k}",
                select_list(&plan.columns)?,
                Self::target(plan)
            ),
            &refs,
        )?;
        if fetched.len() != values.len() {
            return Err(Error::Archive(
                "Oracle source changed or row exceeded byte limit",
            ));
        }
        let rows = fetched
            .iter()
            .map(|r| oracle::encode(r, &plan.columns))
            .collect::<Result<Vec<_>, _>>()?;
        let index = plan
            .columns
            .iter()
            .position(|c| c.name == plan.primary_key)
            .ok_or_else(bad)?;
        let last_key = oracle_types::cursor(
            key,
            rows.last().ok_or_else(bad)?[index]
                .as_deref()
                .ok_or_else(bad)?,
        )?;
        if rows
            .iter()
            .map(|r| r[index].as_deref().map(|v| oracle_types::cursor(key, v)))
            .zip(&values)
            .any(|(actual, expected)| !matches!(actual, Some(Ok(v)) if v == *expected))
        {
            return Err(Error::Archive("Oracle source changed during batch read"));
        }
        Ok(Some(DataBatch {
            rows,
            last_key: last_key.into(),
        }))
    }
}

fn integer_key() -> Error {
    Error::Archive("Oracle primary key value is not an integer within the 64-bit range")
}

/// The age (and optional equality) filter, with binds numbered from `:{first}`. The
/// column stays bare on the left so its index can be used.
pub(crate) fn retention(plan: &ArchivePlan, first: usize) -> Result<(String, Vec<String>), Error> {
    let c = &plan.policy.config;
    let kind = plan
        .columns
        .iter()
        .find(|col| col.name == c.time_column)
        .map(|col| col.postgres_type.as_str())
        .ok_or_else(bad)?;
    const FORMAT: &str = "YYYY-MM-DD HH24:MI:SS.FF";
    let p = format!(":{first}");
    let bound = match oracle_types::family(kind) {
        // DATE has no fractional seconds: compare with the cutoff rounded down.
        Some(Family::Date) => format!("TO_DATE(SUBSTR({p},1,19),'YYYY-MM-DD HH24:MI:SS')"),
        Some(Family::Timestamp) => format!("TO_TIMESTAMP({p},'{FORMAT}')"),
        Some(Family::TimestampTz) => format!("FROM_TZ(TO_TIMESTAMP({p},'{FORMAT}'),'+00:00')"),
        Some(Family::TimestampLtz) => format!(
            "CAST(FROM_TZ(TO_TIMESTAMP({p},'{FORMAT}'),'+00:00') AS TIMESTAMP WITH LOCAL TIME ZONE)"
        ),
        _ => return Err(bad()),
    };
    let mut sql = format!("{} < {bound}", q(&c.time_column));
    let mut params = vec![plan.cutoff_utc.clone()];
    if let (Some(col), Some(value)) = (&c.equals_column, &c.equals_value) {
        sql.push_str(&format!(" AND {}=:{}", q(col), first + 1));
        params.push(value.clone());
    }
    Ok((sql, params))
}

pub fn key_type(plan: &ArchivePlan) -> Result<&str, Error> {
    plan.columns
        .iter()
        .find(|c| c.name == plan.primary_key)
        .map(|c| c.postgres_type.as_str())
        .filter(|kind| oracle_types::integer(kind))
        .ok_or_else(bad)
}
