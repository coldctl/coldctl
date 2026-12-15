//! Native SQL Server 2019/2022 and Azure SQL implementation. No driver is linked
//! into the base agent. Values are rendered by the server into canonical text so
//! archives never depend on driver-side numeric, temporal or code-page decoding.
use coldctl_core::{
    analysis::{Analysis, TableStatistics},
    archive::batch::ArchiveColumn,
    error::Error,
    source::{
        Column, ConnectionInfo, Discovery, ForeignKey, Index, Relationships, Table,
        config::{ResolvedConnection, TlsMode},
        sqlserver_types::{self, Family},
    },
};
use std::collections::BTreeMap;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Row, ToSql};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

pub type Conn = Client<Compat<TcpStream>>;

/// Rows whose stored values exceed this many bytes are refused, never truncated.
pub const ROW_BYTES: i64 = 30000;

pub fn bad() -> Error {
    Error::Archive(
        "SQL Server validation failed; unsupported schema, identity or values; details omitted",
    )
}

pub fn err(e: tiberius::error::Error) -> Error {
    match e {
        tiberius::error::Error::Server(e) => match e.code() {
            18456 | 18452 | 18486 | 18487 | 18488 => {
                Error::Archive("SQL Server authentication failed")
            }
            229 | 230 | 262 | 297 | 300 | 916 | 4060 => {
                Error::Archive("SQL Server permission denied")
            }
            1222 => Error::Archive("SQL Server lock timeout"),
            _ => bad(),
        },
        _ => Error::Archive("SQL Server connection or TLS failed"),
    }
}

/// Bracket-quote an identifier. Names come from catalogs or validated policy fields.
pub fn q(s: &str) -> String {
    format!("[{}]", s.replace(']', "]]"))
}

pub fn table(schema: &str, name: &str) -> String {
    format!("{}.{}", q(schema), q(name))
}

pub fn name(s: &str) -> Result<(), Error> {
    if s.is_empty()
        || s.chars().count() > 128
        || s.chars().any(char::is_control)
        || s.starts_with('#')
    {
        Err(bad())
    } else {
        Ok(())
    }
}

/// tiberius reads exactly one certificate from a file; refuse bundles it would truncate.
fn ca_file(pem: &str) -> Result<tempfile::NamedTempFile, Error> {
    if pem.matches("-----BEGIN CERTIFICATE-----").count() != 1 {
        return Err(Error::SourceConfiguration(
            "SQL Server custom CA must contain exactly one PEM certificate",
        ));
    }
    let file = tempfile::Builder::new()
        .prefix("coldctl-sqlserver-ca")
        .suffix(".pem")
        .tempfile()
        .map_err(|_| Error::Archive("SQL Server connection or TLS failed"))?;
    std::fs::write(file.path(), pem.as_bytes())
        .map_err(|_| Error::Archive("SQL Server connection or TLS failed"))?;
    Ok(file)
}

pub async fn connect(c: &ResolvedConnection) -> Result<Conn, Error> {
    let mut config = Config::new();
    config.host(&c.host);
    config.port(c.port);
    config.database(&c.database);
    config.application_name("coldctl");
    config.authentication(AuthMethod::sql_server(
        &c.user,
        c.password.as_deref().unwrap_or(""),
    ));
    // Keep the CA file alive until the TLS handshake (and any redirect) is complete.
    let _ca = match (&c.tls, &c.ca_pem) {
        (TlsMode::Require, Some(pem)) => {
            let file = ca_file(pem)?;
            config.trust_cert_ca(file.path().display());
            Some(file)
        }
        _ => None,
    };
    config.encryption(if c.tls == TlsMode::Require {
        EncryptionLevel::Required
    } else {
        EncryptionLevel::NotSupported
    });
    let mut conn = None;
    // Azure SQL may redirect once to the database's gateway node.
    for _ in 0..2 {
        let tcp = TcpStream::connect(config.get_addr())
            .await
            .map_err(|_| Error::Archive("SQL Server connection or TLS failed"))?;
        tcp.set_nodelay(true)
            .map_err(|_| Error::Archive("SQL Server connection or TLS failed"))?;
        match Client::connect(config.clone(), tcp.compat_write()).await {
            Ok(client) => {
                conn = Some(client);
                break;
            }
            Err(tiberius::error::Error::Routing { host, port }) => {
                config.host(&host);
                config.port(port);
            }
            Err(e) => return Err(err(e)),
        }
    }
    let mut conn = conn.ok_or(Error::Archive("SQL Server connection or TLS failed"))?;
    let (edition, major, database) = {
        let row = first(
            &mut conn,
            "SELECT CAST(SERVERPROPERTY('EngineEdition') AS int), CAST(SERVERPROPERTY('ProductMajorVersion') AS nvarchar(8)), DB_NAME()",
            &[],
        )
        .await?
        .ok_or_else(bad)?;
        (
            row.get::<i32, _>(0).ok_or_else(bad)?,
            row.get::<&str, _>(1).unwrap_or("").to_owned(),
            row.get::<&str, _>(2).ok_or_else(bad)?.to_owned(),
        )
    };
    // 1-4: boxed editions; 5: Azure SQL Database; 8: Azure SQL Managed Instance.
    if !(matches!(edition, 5 | 8)
        || (matches!(edition, 1..=4) && matches!(major.as_str(), "15" | "16")))
    {
        return Err(Error::Archive(
            "SQL Server connector requires qualified SQL Server 2019, 2022 or Azure SQL",
        ));
    }
    if !database.eq_ignore_ascii_case(&c.database) {
        return Err(Error::Archive(
            "SQL Server login did not open the configured database",
        ));
    }
    batch(
        &mut conn,
        "SET LOCK_TIMEOUT 5000; SET XACT_ABORT ON; SET LANGUAGE us_english; SET DATEFORMAT ymd; \
         SET ANSI_NULLS ON; SET ANSI_WARNINGS ON; SET ANSI_PADDING ON; SET ARITHABORT ON; \
         SET CONCAT_NULL_YIELDS_NULL ON; SET QUOTED_IDENTIFIER ON; SET NUMERIC_ROUNDABORT OFF; \
         SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
    )
    .await?;
    Ok(conn)
}

pub async fn rows(conn: &mut Conn, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<Row>, Error> {
    conn.query(sql, params)
        .await
        .map_err(err)?
        .into_first_result()
        .await
        .map_err(err)
}

pub async fn first(
    conn: &mut Conn,
    sql: &str,
    params: &[&dyn ToSql],
) -> Result<Option<Row>, Error> {
    Ok(rows(conn, sql, params).await?.into_iter().next())
}

pub async fn execute(conn: &mut Conn, sql: &str, params: &[&dyn ToSql]) -> Result<u64, Error> {
    Ok(conn.execute(sql, params).await.map_err(err)?.total())
}

/// Unparameterized batch. Session SETs and transaction control must not run inside
/// sp_executesql, where they are scoped to (or must balance within) that call.
pub async fn batch(conn: &mut Conn, sql: &str) -> Result<(), Error> {
    conn.simple_query(sql)
        .await
        .map_err(err)?
        .into_results()
        .await
        .map_err(err)?;
    Ok(())
}

pub fn text(row: &Row, index: usize) -> Result<Option<String>, Error> {
    row.try_get::<&str, _>(index)
        .map_err(|_| bad())
        .map(|v| v.map(str::to_owned))
}

pub fn required(row: &Row, index: usize) -> Result<String, Error> {
    text(row, index)?.ok_or_else(bad)
}

/// Render a catalog column as `sqlserver:<type>|<collation>`; None when unsupported.
pub fn native_type(
    base: Option<&str>,
    max_length: i16,
    precision: u8,
    scale: u8,
    collation: Option<&str>,
) -> Option<String> {
    let base = base?;
    let length = |divisor: i16| {
        if max_length == -1 {
            "max".to_owned()
        } else {
            (max_length / divisor).to_string()
        }
    };
    let ty = match base {
        "decimal" | "numeric" => format!("{base}({precision},{scale})"),
        "datetime2" | "datetimeoffset" | "time" => format!("{base}({scale})"),
        "char" | "varchar" | "binary" | "varbinary" => format!("{base}({})", length(1)),
        "nchar" | "nvarchar" => format!("{base}({})", length(2)),
        other => other.to_owned(),
    };
    let kind = format!(
        "{}{ty}|{}",
        sqlserver_types::PREFIX,
        if matches!(base, "char" | "varchar" | "nchar" | "nvarchar") {
            collation.unwrap_or("")
        } else {
            ""
        }
    );
    sqlserver_types::parts(&kind).is_ok().then_some(kind)
}

/// Server-side canonical text for one column. Styles are fixed and locale-independent.
pub fn read_expr(column: &ArchiveColumn) -> Result<String, Error> {
    let c = q(&column.name);
    let (_, _, family) = sqlserver_types::parts(&column.postgres_type)?;
    Ok(match family {
        Family::Integer | Family::Bit | Family::Decimal | Family::Uuid => {
            format!("CONVERT(nvarchar(64),{c})")
        }
        Family::Money => format!("CONVERT(nvarchar(64),{c},2)"),
        Family::Float => format!("CONVERT(nvarchar(64),{c},3)"),
        Family::Date => format!("CONVERT(nvarchar(10),{c},23)"),
        Family::DateTime | Family::DateTime2 | Family::DateTimeOffset => {
            format!("CONVERT(nvarchar(40),{c},121)")
        }
        Family::Time => format!("CONVERT(nvarchar(20),{c})"),
        Family::Text => format!("CONVERT(nvarchar(max),{c})"),
        Family::Binary => format!("CONVERT(varchar(max),{c},2)"),
    })
}

/// Inverse of `read_expr` for one bound nvarchar parameter.
pub fn write_expr(column: &ArchiveColumn, parameter: &str) -> Result<String, Error> {
    let (ty, _, family) = sqlserver_types::parts(&column.postgres_type)?;
    Ok(match family {
        Family::Text => parameter.to_owned(),
        Family::Date => format!("CONVERT({ty},{parameter},23)"),
        Family::DateTime | Family::DateTime2 | Family::DateTimeOffset => {
            format!("CONVERT({ty},{parameter},121)")
        }
        Family::Binary => format!("CONVERT({ty},CONVERT(varchar(max),{parameter}),2)"),
        _ => format!("CONVERT({ty},{parameter})"),
    })
}

pub fn size_expr(columns: &[ArchiveColumn]) -> String {
    columns
        .iter()
        .map(|c| format!("ISNULL(CAST(DATALENGTH({}) AS bigint),0)", q(&c.name)))
        .collect::<Vec<_>>()
        .join("+")
}

pub fn select_list(columns: &[ArchiveColumn]) -> Result<String, Error> {
    Ok(columns
        .iter()
        .map(read_expr)
        .collect::<Result<Vec<_>, _>>()?
        .join(","))
}

pub fn encode(row: &Row, columns: &[ArchiveColumn]) -> Result<Vec<Option<String>>, Error> {
    if row.len() < columns.len() {
        return Err(bad());
    }
    let values = columns
        .iter()
        .enumerate()
        .map(|(i, col)| match text(row, i)? {
            None if col.nullable => Ok(None),
            None => Err(bad()),
            Some(v) => Ok(Some(v)),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if values.iter().flatten().map(String::len).sum::<usize>() > 65536 {
        return Err(Error::Archive(
            "SQL Server row exceeds supported byte limit",
        ));
    }
    Ok(values)
}

pub struct SqlserverSource {
    connection: ResolvedConnection,
}

impl SqlserverSource {
    pub fn new(connection: ResolvedConnection) -> Self {
        Self { connection }
    }
    pub async fn test_connection(&self) -> Result<ConnectionInfo, Error> {
        let mut conn = connect(&self.connection).await?;
        let row = first(
            &mut conn,
            "SELECT DB_NAME(), CONVERT(nvarchar(256), SUSER_SNAME()), CONVERT(nvarchar(64), SERVERPROPERTY('ProductVersion')) + N' ' + CONVERT(nvarchar(64), SERVERPROPERTY('Edition'))",
            &[],
        )
        .await?
        .ok_or_else(bad)?;
        Ok(ConnectionInfo {
            database: required(&row, 0)?,
            user: required(&row, 1)?,
            server_version: required(&row, 2)?,
        })
    }
    pub async fn discover(&self) -> Result<Discovery, Error> {
        let mut conn = connect(&self.connection).await?;
        discover(&mut conn).await
    }
    pub async fn analyze(&self) -> Result<Analysis, Error> {
        let mut conn = connect(&self.connection).await?;
        let discovery = discover(&mut conn).await?;
        let sizes = rows(
            &mut conn,
            "SELECT s.name, t.name, \
             CAST(SUM(CASE WHEN p.index_id IN (0,1) THEN a.used_pages ELSE 0 END) AS bigint)*8192, \
             CAST(SUM(CASE WHEN p.index_id > 1 THEN a.used_pages ELSE 0 END) AS bigint)*8192 \
             FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id \
             JOIN sys.partitions p ON p.object_id=t.object_id \
             JOIN sys.allocation_units a ON a.container_id=p.partition_id \
             WHERE t.is_ms_shipped=0 GROUP BY s.name, t.name",
            &[],
        )
        .await?;
        let mut stats = BTreeMap::new();
        for row in sizes {
            let data = row.try_get::<i64, _>(2).map_err(|_| bad())?;
            let index = row.try_get::<i64, _>(3).map_err(|_| bad())?;
            stats.insert(
                (required(&row, 0)?, required(&row, 1)?),
                TableStatistics {
                    total_bytes: data.zip(index).and_then(|(a, b)| a.checked_add(b)),
                    table_bytes: data,
                    index_bytes: index,
                    ..Default::default()
                },
            );
        }
        let mut result = coldctl_core::analysis::assess(discovery, stats);
        result.method =
            "SQL Server catalog estimates (sys.partitions, sys.allocation_units); no source row scans"
                .into();
        Ok(result)
    }
}

pub async fn discover(conn: &mut Conn) -> Result<Discovery, Error> {
    let entries = rows(
        conn,
        "SELECT TOP (1001) t.object_id, s.name, t.name, \
         (SELECT CAST(SUM(p.rows) AS bigint) FROM sys.partitions p WHERE p.object_id=t.object_id AND p.index_id IN (0,1)), \
         (SELECT COUNT(*) FROM sys.partitions p WHERE p.object_id=t.object_id AND p.index_id IN (0,1)) \
         FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id \
         WHERE t.is_ms_shipped=0 ORDER BY s.name, t.name",
        &[],
    )
    .await?;
    if entries.len() > 1000 {
        return Err(Error::Archive("discovery exceeds 1000 table limit"));
    }
    let columns = rows(
        conn,
        "SELECT c.object_id, c.name, ty.name, c.max_length, c.precision, c.scale, c.is_nullable, c.collation_name \
         FROM sys.columns c JOIN sys.tables t ON t.object_id=c.object_id \
         LEFT JOIN sys.types ty ON ty.user_type_id=c.system_type_id \
         WHERE t.is_ms_shipped=0 ORDER BY c.object_id, c.column_id",
        &[],
    )
    .await?;
    let mut by_table: BTreeMap<i32, Vec<Column>> = BTreeMap::new();
    for row in columns {
        let base = row.try_get::<&str, _>(2).map_err(|_| bad())?;
        let kind = native_type(
            base,
            row.try_get::<i16, _>(3)
                .map_err(|_| bad())?
                .ok_or_else(bad)?,
            row.try_get::<u8, _>(4)
                .map_err(|_| bad())?
                .ok_or_else(bad)?,
            row.try_get::<u8, _>(5)
                .map_err(|_| bad())?
                .ok_or_else(bad)?,
            row.try_get::<&str, _>(7).map_err(|_| bad())?,
        );
        let data_type = match &kind {
            Some(k) => sqlserver_types::parts(k)?.0.to_owned(),
            None => base.unwrap_or("unknown").to_owned(),
        };
        let entry = by_table
            .entry(
                row.try_get::<i32, _>(0)
                    .map_err(|_| bad())?
                    .ok_or_else(bad)?,
            )
            .or_default();
        if entry.len() >= 1024 {
            return Err(bad());
        }
        entry.push(Column {
            archive_time_candidate: kind.as_deref().is_some_and(sqlserver_types::temporal),
            name: required(&row, 1)?,
            data_type,
            nullable: row
                .try_get::<bool, _>(6)
                .map_err(|_| bad())?
                .unwrap_or(true),
        });
    }
    let index_rows = rows(
        conn,
        "SELECT i.object_id, i.name, i.type, i.is_unique, i.is_primary_key, i.is_disabled, i.has_filter, \
         c.name, ic.is_included_column \
         FROM sys.indexes i JOIN sys.tables t ON t.object_id=i.object_id \
         LEFT JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id \
         LEFT JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id \
         WHERE t.is_ms_shipped=0 AND i.type > 0 \
         ORDER BY i.object_id, i.name, ic.is_included_column, ic.key_ordinal, ic.index_column_id",
        &[],
    )
    .await?;
    let mut indexes: BTreeMap<i32, BTreeMap<String, Index>> = BTreeMap::new();
    for row in index_rows {
        let object = row
            .try_get::<i32, _>(0)
            .map_err(|_| bad())?
            .ok_or_else(bad)?;
        let index_name = required(&row, 1)?;
        let kind = row
            .try_get::<u8, _>(2)
            .map_err(|_| bad())?
            .ok_or_else(bad)?;
        let flag = |i: usize| row.try_get::<bool, _>(i).ok().flatten().unwrap_or(false);
        let entry = indexes
            .entry(object)
            .or_default()
            .entry(index_name.clone())
            .or_insert_with(|| Index {
                name: index_name,
                method: match kind {
                    1 | 2 => "btree",
                    5 | 6 => "columnstore",
                    7 => "hash",
                    _ => "other",
                }
                .into(),
                unique: flag(3),
                primary: flag(4),
                valid: !flag(5),
                columns: vec![],
                included_columns: vec![],
                has_expressions: false,
                partial: flag(6),
            });
        if let Some(column) = text(&row, 7)? {
            if flag(8) {
                entry.included_columns.push(column);
            } else {
                entry.columns.push(column);
            }
        }
    }
    let mut tables = Vec::new();
    let mut schemas = Vec::new();
    for row in entries {
        let object = row
            .try_get::<i32, _>(0)
            .map_err(|_| bad())?
            .ok_or_else(bad)?;
        let schema = required(&row, 1)?;
        let indexes = indexes.remove(&object).unwrap_or_default();
        let primary_key = indexes
            .values()
            .find(|i| i.primary)
            .map(|i| i.columns.clone())
            .unwrap_or_default();
        if !schemas.contains(&schema) {
            schemas.push(schema.clone());
        }
        tables.push(Table {
            schema,
            name: required(&row, 2)?,
            partitioned: row.try_get::<i32, _>(4).map_err(|_| bad())?.unwrap_or(0) > 1,
            estimated_rows: row
                .try_get::<i64, _>(3)
                .map_err(|_| bad())?
                .map(|n| n as f64),
            columns: by_table.remove(&object).unwrap_or_default(),
            primary_key,
            indexes: indexes.into_values().collect(),
        });
    }
    Ok(Discovery {
        schemas,
        tables,
        relationships: Some(relationships(conn).await?),
    })
}

pub async fn relationships(conn: &mut Conn) -> Result<Relationships, Error> {
    // Declared column order is retained for composite keys. Advisory metadata only.
    let found = rows(
        conn,
        "SELECT TOP (10001) fk.name, cs.name, ct.name, cc.name, ps.name, pt.name, pc.name, \
         fk.delete_referential_action_desc, fk.update_referential_action_desc \
         FROM sys.foreign_keys fk \
         JOIN sys.foreign_key_columns fkc ON fkc.constraint_object_id=fk.object_id \
         JOIN sys.tables ct ON ct.object_id=fk.parent_object_id JOIN sys.schemas cs ON cs.schema_id=ct.schema_id \
         JOIN sys.tables pt ON pt.object_id=fk.referenced_object_id JOIN sys.schemas ps ON ps.schema_id=pt.schema_id \
         JOIN sys.columns cc ON cc.object_id=fkc.parent_object_id AND cc.column_id=fkc.parent_column_id \
         JOIN sys.columns pc ON pc.object_id=fkc.referenced_object_id AND pc.column_id=fkc.referenced_column_id \
         ORDER BY cs.name, ct.name, fk.name, fkc.constraint_column_id",
        &[],
    )
    .await?;
    if found.len() > 10000 {
        return Err(Error::Archive(
            "relationship discovery exceeds 10000 column-pair limit",
        ));
    }
    let mut keys: BTreeMap<(String, String, String), ForeignKey> = BTreeMap::new();
    for row in found {
        let v = (0..9)
            .map(|i| required(&row, i))
            .collect::<Result<Vec<_>, _>>()?;
        let entry = keys
            .entry((v[1].clone(), v[2].clone(), v[0].clone()))
            .or_insert_with(|| ForeignKey {
                name: v[0].clone(),
                child_schema: v[1].clone(),
                child_table: v[2].clone(),
                child_columns: vec![],
                parent_schema: v[4].clone(),
                parent_table: v[5].clone(),
                parent_columns: vec![],
                on_delete: v[7].replace('_', " "),
                on_update: v[8].replace('_', " "),
            });
        entry.child_columns.push(v[3].clone());
        entry.parent_columns.push(v[6].clone());
    }
    Ok(Relationships {
        visibility: "visible_metadata_only; hidden relationships may exist; deletion independently rechecks triggers and incoming foreign keys with VIEW DEFINITION".into(),
        foreign_keys: keys.into_values().collect(),
    })
}

/// Columns, single integer key and object_id of one user table. Refuses rather
/// than omits anything it cannot archive and restore losslessly.
pub async fn schema(
    conn: &mut Conn,
    schema: &str,
    table_name: &str,
) -> Result<(Vec<ArchiveColumn>, String, u32), Error> {
    name(schema)?;
    name(table_name)?;
    let object = first(
        conn,
        "SELECT t.object_id, CAST(t.is_external AS int) FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id \
         WHERE s.name=@P1 AND t.name=@P2 AND t.is_ms_shipped=0",
        &[&schema, &table_name],
    )
    .await?
    .ok_or(Error::Archive("SQL Server table not found or not visible"))?;
    let id = object
        .try_get::<i32, _>(0)
        .map_err(|_| bad())?
        .ok_or_else(bad)?;
    if id <= 0 || object.try_get::<i32, _>(1).map_err(|_| bad())? != Some(0) {
        return Err(Error::Archive(
            "SQL Server archive requires a local user table",
        ));
    }
    let found = rows(
        conn,
        "SELECT c.name, ty.name, c.max_length, c.precision, c.scale, c.is_nullable, c.collation_name, \
         CAST(c.is_computed AS int) + CAST(c.is_column_set AS int) + CAST(c.generated_always_type AS int) \
         FROM sys.columns c LEFT JOIN sys.types ty ON ty.user_type_id=c.system_type_id \
         WHERE c.object_id=@P1 ORDER BY c.column_id",
        &[&id],
    )
    .await?;
    if found.is_empty() || found.len() > 1024 {
        return Err(bad());
    }
    let mut columns = Vec::new();
    for row in found {
        let special = row.try_get::<i32, _>(7).map_err(|_| bad())?.unwrap_or(1);
        let kind = native_type(
            row.try_get::<&str, _>(1).map_err(|_| bad())?,
            row.try_get::<i16, _>(2)
                .map_err(|_| bad())?
                .ok_or_else(bad)?,
            row.try_get::<u8, _>(3)
                .map_err(|_| bad())?
                .ok_or_else(bad)?,
            row.try_get::<u8, _>(4)
                .map_err(|_| bad())?
                .ok_or_else(bad)?,
            row.try_get::<&str, _>(6).map_err(|_| bad())?,
        );
        let Some(postgres_type) = kind.filter(|_| special == 0) else {
            return Err(Error::Archive(
                "unsupported column: SQL Server computed, generated, column-set or non-portable type",
            ));
        };
        columns.push(ArchiveColumn {
            name: required(&row, 0)?,
            postgres_type,
            nullable: row
                .try_get::<bool, _>(5)
                .map_err(|_| bad())?
                .ok_or_else(bad)?,
        });
    }
    let keys = rows(
        conn,
        "SELECT c.name FROM sys.indexes i \
         JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id AND ic.key_ordinal>0 \
         JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id \
         WHERE i.object_id=@P1 AND i.is_primary_key=1 ORDER BY ic.key_ordinal",
        &[&id],
    )
    .await?
    .iter()
    .map(|r| required(r, 0))
    .collect::<Result<Vec<_>, _>>()?;
    if keys.len() != 1
        || !columns
            .iter()
            .any(|c| c.name == keys[0] && !c.nullable && sqlserver_types::integer(&c.postgres_type))
    {
        return Err(Error::Archive(
            "SQL Server archive requires one TINYINT, SMALLINT, INT or BIGINT primary key",
        ));
    }
    Ok((columns, keys[0].clone(), id as u32))
}

#[cfg(test)]
mod unit {
    use super::*;

    fn col(kind: &str) -> ArchiveColumn {
        ArchiveColumn {
            name: "a]b".into(),
            postgres_type: kind.into(),
            nullable: true,
        }
    }

    #[test]
    fn catalog_types_render_into_the_closed_grammar() {
        assert_eq!(
            native_type(Some("nvarchar"), 200, 0, 0, Some("Latin1_General_CI_AS")).as_deref(),
            Some("sqlserver:nvarchar(100)|Latin1_General_CI_AS")
        );
        assert_eq!(
            native_type(Some("varbinary"), -1, 0, 0, None).as_deref(),
            Some("sqlserver:varbinary(max)|")
        );
        assert_eq!(
            native_type(Some("decimal"), 17, 38, 10, None).as_deref(),
            Some("sqlserver:decimal(38,10)|")
        );
        assert_eq!(
            native_type(Some("datetime2"), 8, 27, 7, None).as_deref(),
            Some("sqlserver:datetime2(7)|")
        );
        for unsupported in [
            "xml",
            "sql_variant",
            "timestamp",
            "text",
            "ntext",
            "image",
            "hierarchyid",
        ] {
            assert!(native_type(Some(unsupported), 16, 0, 0, None).is_none());
        }
        assert!(native_type(None, 16, 0, 0, None).is_none());
    }

    #[test]
    fn expressions_quote_identifiers_and_use_fixed_styles() {
        assert_eq!(q("a]b"), "[a]]b]");
        assert_eq!(
            read_expr(&col("sqlserver:datetime2(3)|")).unwrap(),
            "CONVERT(nvarchar(40),[a]]b],121)"
        );
        assert_eq!(
            write_expr(&col("sqlserver:varbinary(16)|"), "@P1").unwrap(),
            "CONVERT(varbinary(16),CONVERT(varchar(max),@P1),2)"
        );
        assert_eq!(
            write_expr(&col("sqlserver:nvarchar(10)|Latin1_General_CI_AS"), "@P2").unwrap(),
            "@P2"
        );
        assert!(read_expr(&col("sqlserver:int); DROP TABLE x|")).is_err());
        assert!(name("#temp").is_err());
        assert!(name("Order Details").is_ok());
    }

    #[test]
    fn custom_ca_must_be_one_certificate() {
        let one = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n";
        assert!(ca_file(one).is_ok());
        assert!(ca_file(&one.repeat(2)).is_err());
        assert!(ca_file("").is_err());
    }
}
