//! Oracle Database 19c-23ai implementation over Oracle Instant Client (ODPI-C). No
//! driver is linked into the base agent. Values are rendered by the server into
//! canonical text with fixed formats in a UTC session, so archives never depend on
//! client-side numeric, temporal or character-set decoding. LOBs are fetched whole
//! by the driver within the row byte limit.
use coldctl_core::{
    analysis::{AgeStatistics, Analysis, TableStatistics},
    archive::batch::ArchiveColumn,
    error::Error,
    source::{
        Column, ConnectionInfo, Discovery, ForeignKey, Index, Relationships, Table,
        config::{ResolvedConnection, TlsMode},
        oracle_types::{self, Family},
    },
};
use oracle::{Connection, Connector, Row, sql_type::ToSql};
use std::collections::BTreeMap;

pub fn bad() -> Error {
    Error::Archive(
        "Oracle validation failed; unsupported schema, identity or values; details omitted",
    )
}

pub const CONNECTION_FAILED: &str = "Oracle connection failed";
pub const TLS_FAILED: &str = "Oracle TLS handshake or certificate validation failed";
pub const CLIENT_FAILED: &str = "Oracle connection failed: the bundled Oracle Instant Client could not be loaded; on Linux install the libaio package";
pub const LOCK_TIMEOUT: &str = "Oracle lock timeout";
pub const QUOTA: &str = "Oracle permission denied: the login has no quota, or too little, on the tablespace for the table";
pub const CHILD_FOUND: &str = "Oracle parent deletion blocked for every incoming FK with remaining children; archive, verify and explicitly delete children first";

/// Run blocking ODPI-C work without stalling the async protocol loop.
pub fn blocking<T>(f: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(f)
}

pub fn err(e: oracle::Error) -> Error {
    if let Some(db) = e.db_error() {
        return match db.code() {
            1017 | 1005 | 28000 | 28001 | 28009 | 28040 | 28273 | 1045 => {
                Error::Archive("Oracle authentication failed")
            }
            1031 | 1749 | 1720 | 942 | 980 | 4043 => Error::Archive("Oracle permission denied"),
            1950 | 1536 => Error::Archive(QUOTA),
            54 | 30006 | 4021 => Error::Archive(LOCK_TIMEOUT),
            // A NO ACTION foreign key found a child of a parent being deleted.
            2292 => Error::Archive(CHILD_FOUND),
            1013 | 3136 | 3156 => Error::Archive("Oracle call timeout"),
            12170 | 12535 | 12541 | 12514 | 12505 | 12528 | 12537 | 12543 | 12545 | 12547
            | 12560 | 12570 | 3113 | 3114 | 3135 | 1033 | 1034 | 1089 | 1090 | 1092 | 12516
            | 12518 | 12519 | 12520 => Error::Archive(CONNECTION_FAILED),
            code if (28750..=28890).contains(&code) || (29000..=29260).contains(&code) => {
                Error::Archive(TLS_FAILED)
            }
            _ => match e.kind() {
                oracle::ErrorKind::DpiError if db.message().contains("DPI-1047") => {
                    Error::Archive(CLIENT_FAILED)
                }
                oracle::ErrorKind::DpiError if db.message().contains("DPI-1080") => {
                    Error::Archive("Oracle call timeout")
                }
                oracle::ErrorKind::DpiError => Error::Archive(CONNECTION_FAILED),
                _ => bad(),
            },
        };
    }
    bad()
}

/// Double-quote an identifier. Oracle identifiers can never contain a double quote.
pub fn q(s: &str) -> String {
    format!("\"{s}\"")
}

pub fn table(schema: &str, name: &str) -> String {
    format!("{}.{}", q(schema), q(name))
}

pub fn name(s: &str) -> Result<(), Error> {
    if s.is_empty()
        || s.len() > 128
        || s.contains('"')
        || s.chars().any(|c| c.is_control() || c == '\0')
    {
        Err(bad())
    } else {
        Ok(())
    }
}

/// Values allowed inside a connect descriptor: never parentheses, '=' or quotes.
fn descriptor_value(s: &str) -> Result<&str, Error> {
    if s.is_empty()
        || s.len() > 255
        || !s.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b':' | b'$' | b'#')
        })
    {
        return Err(Error::SourceConfiguration(
            "Oracle host and service name may contain only letters, digits, '.', '-', '_', ':', '$' and '#'",
        ));
    }
    Ok(s)
}

/// TCPS verifies the server certificate against the operating system trust store and
/// requires its DNS name to match the host (SSL_SERVER_DN_MATCH).
pub fn descriptor(c: &ResolvedConnection) -> Result<String, Error> {
    let host = descriptor_value(&c.host)?;
    let service = descriptor_value(&c.database)?;
    let (protocol, security) = match c.tls {
        TlsMode::Disable => ("TCP", String::new()),
        TlsMode::Require => (
            "TCPS",
            "(SECURITY=(SSL_SERVER_DN_MATCH=ON)(WALLET_LOCATION=SYSTEM))".to_owned(),
        ),
    };
    Ok(format!(
        "(DESCRIPTION=(CONNECT_TIMEOUT=10)(TRANSPORT_CONNECT_TIMEOUT=10)(RETRY_COUNT=0)\
         (ADDRESS=(PROTOCOL={protocol})(HOST={host})(PORT={}))\
         (CONNECT_DATA=(SERVICE_NAME={service})){security})",
        c.port
    ))
}

/// Every session: UTC, '.' decimals, binary sort and compare, READ COMMITTED.
const SESSION: &str = "ALTER SESSION SET TIME_ZONE='+00:00' NLS_NUMERIC_CHARACTERS='.,' \
    NLS_DATE_FORMAT='SYYYY-MM-DD\"T\"HH24:MI:SS' NLS_TIMESTAMP_FORMAT='SYYYY-MM-DD\"T\"HH24:MI:SS.FF9' \
    NLS_TIMESTAMP_TZ_FORMAT='SYYYY-MM-DD\"T\"HH24:MI:SS.FF9 TZR' NLS_SORT=BINARY NLS_COMP=BINARY \
    ISOLATION_LEVEL=READ COMMITTED";

pub struct Conn {
    pub inner: Connection,
}

impl Conn {
    pub fn rows(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<Row>, Error> {
        blocking(|| {
            let mut statement = self
                .inner
                .statement(sql)
                .fetch_array_size(500)
                .build()
                .map_err(err)?;
            let rows = statement.query(params).map_err(err)?;
            rows.map(|r| r.map_err(err)).collect()
        })
    }
    pub fn first(&self, sql: &str, params: &[&dyn ToSql]) -> Result<Option<Row>, Error> {
        Ok(self.rows(sql, params)?.into_iter().next())
    }
    pub fn execute(&self, sql: &str, params: &[&dyn ToSql]) -> Result<u64, Error> {
        blocking(|| {
            self.inner
                .execute(sql, params)
                .map_err(err)?
                .row_count()
                .map_err(err)
        })
    }
    /// Binds by name: a placeholder used several times takes one value.
    pub fn execute_named(&self, sql: &str, params: &[(&str, &dyn ToSql)]) -> Result<u64, Error> {
        blocking(|| {
            self.inner
                .execute_named(sql, params)
                .map_err(err)?
                .row_count()
                .map_err(err)
        })
    }
    pub fn rollback(&self) -> Result<(), Error> {
        blocking(|| self.inner.rollback().map_err(err))
    }
    pub fn commit(&self) -> Result<(), Error> {
        blocking(|| self.inner.commit().map_err(err))
    }
    /// Bound one round trip; when it expires Oracle cancels the call and closes the session.
    pub fn set_call_timeout(&self, ms: Option<u32>) -> Result<(), Error> {
        self.inner
            .set_call_timeout(ms.map(|m| std::time::Duration::from_millis(m.into())))
            .map_err(err)
    }
}

pub fn connect(c: &ResolvedConnection) -> Result<Conn, Error> {
    crate::client::init()?;
    if c.ca_pem.is_some() {
        return Err(Error::SourceConfiguration(
            "Oracle verifies TLS certificates against the operating system trust store; add your CA certificate there",
        ));
    }
    let descriptor = descriptor(c)?;
    let mut inner = blocking(|| {
        let mut connector =
            Connector::new(&c.user, c.password.as_deref().unwrap_or(""), &descriptor);
        connector.driver_name("coldctl");
        connector.connect().map_err(err)
    })?;
    inner.set_autocommit(false);
    let conn = Conn { inner };
    let major = blocking(|| conn.inner.server_version().map_err(err))?
        .0
        .major();
    if !(19..=23).contains(&major) {
        return Err(Error::Archive(
            "Oracle connector requires qualified Oracle Database 19c, 21c or 23ai",
        ));
    }
    conn.execute(SESSION, &[])?;
    Ok(conn)
}

pub fn text(row: &Row, index: usize) -> Result<Option<String>, Error> {
    row.get::<usize, Option<String>>(index).map_err(|_| bad())
}

pub fn required(row: &Row, index: usize) -> Result<String, Error> {
    text(row, index)?.ok_or_else(bad)
}

pub fn integer(row: &Row, index: usize) -> Result<Option<i64>, Error> {
    row.get::<usize, Option<i64>>(index).map_err(|_| bad())
}

pub fn float(row: &Row, index: usize) -> Result<Option<f64>, Error> {
    row.get::<usize, Option<f64>>(index).map_err(|_| bad())
}

/// Render a catalog column as `oracle:<TYPE>`; None when unsupported.
pub fn native_type(
    data_type: &str,
    data_length: Option<i64>,
    precision: Option<i64>,
    scale: Option<i64>,
    char_length: Option<i64>,
    char_used: Option<&str>,
) -> Option<String> {
    let ty = match data_type {
        "NUMBER" => match (precision, scale) {
            (None, None) => "NUMBER".to_owned(),
            (None, Some(0)) => "NUMBER(*,0)".to_owned(),
            (Some(p), Some(s)) => format!("NUMBER({p},{s})"),
            _ => return None,
        },
        "FLOAT" => format!("FLOAT({})", precision?),
        "VARCHAR2" | "CHAR" => format!(
            "{data_type}({} {})",
            char_length?,
            match char_used? {
                "B" => "BYTE",
                "C" => "CHAR",
                _ => return None,
            }
        ),
        "NVARCHAR2" | "NCHAR" => format!("{data_type}({})", char_length?),
        "RAW" => format!("RAW({})", data_length?),
        other => other.to_owned(),
    };
    let kind = format!("{}{ty}", oracle_types::PREFIX);
    oracle_types::parts(&kind).is_ok().then_some(kind)
}

fn precision(ty: &str) -> u32 {
    ty.split_once('(')
        .and_then(|(_, rest)| rest.split_once(')'))
        .and_then(|(p, _)| p.parse().ok())
        .unwrap_or(0)
}

/// Fixed formats. `n` is the fractional-second precision of the column type.
fn timestamp_format(n: u32) -> String {
    if n == 0 {
        "SYYYY-MM-DD\"T\"HH24:MI:SS".into()
    } else {
        format!("SYYYY-MM-DD\"T\"HH24:MI:SS.FF{n}")
    }
}

/// Server-side canonical text for one column, or the bare column for LOBs.
pub fn read_expr(column: &ArchiveColumn) -> Result<String, Error> {
    let c = q(&column.name);
    let (ty, family) = oracle_types::parts(&column.postgres_type)?;
    let n = precision(ty);
    Ok(match family {
        Family::Integer | Family::WideNumber | Family::Number => {
            format!("TO_CHAR({c},'TM9','NLS_NUMERIC_CHARACTERS=''.,''')")
        }
        // Text that round-trips (9 or 17 significant digits), or Inf, -Inf or Nan.
        Family::BinaryFloat | Family::BinaryDouble => format!("TO_CHAR({c})"),
        Family::Date => format!("TO_CHAR({c},'SYYYY-MM-DD\"T\"HH24:MI:SS')"),
        Family::Timestamp => format!("TO_CHAR({c},'{}')", timestamp_format(n)),
        // Offsets render as +hh:mm; regions keep their name and daylight-saving
        // abbreviation, which disambiguates the repeated hour.
        Family::TimestampTz => format!(
            "CASE WHEN EXTRACT(TIMEZONE_REGION FROM {c})='UNKNOWN' \
             THEN TO_CHAR({c},'{f} TZH:TZM') ELSE TO_CHAR({c},'{f} TZR TZD') END",
            f = timestamp_format(n)
        ),
        // NVL2: Oracle concatenates NULL as an empty string.
        Family::TimestampLtz => format!(
            "NVL2({c},TO_CHAR(SYS_EXTRACT_UTC(CAST({c} AS TIMESTAMP({n}) WITH TIME ZONE)),'{}')||'Z',NULL)",
            timestamp_format(n)
        ),
        Family::Raw => format!("RAWTOHEX({c})"),
        Family::Text | Family::Lob | Family::Blob => c,
    })
}

/// Inverse of `read_expr` for one bound text parameter.
pub fn write_expr(column: &ArchiveColumn, parameter: &str) -> Result<String, Error> {
    let (ty, family) = oracle_types::parts(&column.postgres_type)?;
    let n = precision(ty);
    Ok(match family {
        Family::Integer | Family::WideNumber | Family::Number => {
            // The session fixes '.' as the decimal character; accepts E notation.
            format!("TO_NUMBER({parameter})")
        }
        Family::BinaryFloat => format!("TO_BINARY_FLOAT({parameter})"),
        Family::BinaryDouble => format!("TO_BINARY_DOUBLE({parameter})"),
        Family::Date => format!("TO_DATE({parameter},'SYYYY-MM-DD\"T\"HH24:MI:SS')"),
        Family::Timestamp => format!("TO_TIMESTAMP({parameter},'{}')", timestamp_format(n)),
        Family::TimestampTz => format!(
            "CASE WHEN REGEXP_LIKE({parameter},' [+-][0-9]{{2}}:[0-9]{{2}}$') \
             THEN TO_TIMESTAMP_TZ({parameter},'{f} TZH:TZM') ELSE TO_TIMESTAMP_TZ({parameter},'{f} TZR TZD') END",
            f = timestamp_format(n)
        ),
        Family::TimestampLtz => format!(
            "CAST(FROM_TZ(TO_TIMESTAMP(RTRIM({parameter},'Z'),'{}'),'+00:00') AS TIMESTAMP({n}) WITH LOCAL TIME ZONE)",
            timestamp_format(n)
        ),
        // RAW and BLOB values are bound as decoded bytes.
        Family::Raw | Family::Text | Family::Lob | Family::Blob => parameter.to_owned(),
    })
}

/// Stored bytes per row (LOB lengths in characters or bytes), checked before any fetch.
pub fn size_expr(columns: &[ArchiveColumn]) -> String {
    columns
        .iter()
        .map(|c| match oracle_types::family(&c.postgres_type) {
            Some(Family::Lob | Family::Blob) => {
                format!("NVL(DBMS_LOB.GETLENGTH({}),0)", q(&c.name))
            }
            _ => format!("NVL(VSIZE({}),0)", q(&c.name)),
        })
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

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[(b >> 4) as usize] as char);
        out.push(DIGITS[(b & 15) as usize] as char);
    }
    out
}

/// Fetch one column's canonical text from a row selected with `select_list`.
fn value(row: &Row, index: usize, column: &ArchiveColumn) -> Result<Option<String>, Error> {
    let family = oracle_types::family(&column.postgres_type).ok_or_else(bad)?;
    Ok(match family {
        Family::Blob => row
            .get::<usize, Option<Vec<u8>>>(index)
            .map_err(|_| bad())?
            .map(|b| hex(&b)),
        Family::Integer | Family::WideNumber | Family::Number => {
            text(row, index)?.map(|v| oracle_types::number_text(&v))
        }
        // 'SYYYY' renders a space in place of '+'.
        Family::Date | Family::Timestamp | Family::TimestampTz | Family::TimestampLtz => {
            text(row, index)?.map(|v| v.strip_prefix(' ').unwrap_or(&v).trim_end().to_owned())
        }
        _ => text(row, index)?,
    })
}

pub fn unhex(text: &str) -> Result<Vec<u8>, Error> {
    if text.len() % 2 != 0 {
        return Err(bad());
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2).ok_or_else(bad)?, 16).map_err(|_| bad()))
        .collect()
}

pub fn encode(row: &Row, columns: &[ArchiveColumn]) -> Result<Vec<Option<String>>, Error> {
    if row.sql_values().len() < columns.len() {
        return Err(bad());
    }
    let values = columns
        .iter()
        .enumerate()
        .map(|(i, col)| match value(row, i, col)? {
            None if col.nullable => Ok(None),
            None => Err(bad()),
            Some(v) => Ok(Some(v)),
        })
        .collect::<Result<Vec<_>, _>>()?;
    if values.iter().flatten().map(String::len).sum::<usize>() > 65536 {
        return Err(Error::Archive("Oracle row exceeds supported byte limit"));
    }
    Ok(values)
}

pub struct OracleSource {
    connection: ResolvedConnection,
}

/// Oracle-maintained schemas never hold application tables.
const USER_SCHEMAS: &str = "(SELECT username FROM all_users WHERE oracle_maintained='N')";

/// Ordinary heap or index-organized tables, never temporary, nested, external or dropped.
const ORDINARY: &str = "t.temporary='N' AND t.nested='NO' AND t.secondary='N' AND t.dropped='NO' \
    AND (t.iot_type IS NULL OR t.iot_type='IOT') \
    AND NOT EXISTS (SELECT 1 FROM all_external_tables x WHERE x.owner=t.owner AND x.table_name=t.table_name)";

impl OracleSource {
    pub fn new(connection: ResolvedConnection) -> Self {
        Self { connection }
    }
    pub fn test_connection(&self) -> Result<ConnectionInfo, Error> {
        let conn = connect(&self.connection)?;
        let row = conn
            .first(
                "SELECT SYS_CONTEXT('USERENV','CON_NAME'), SYS_CONTEXT('USERENV','SESSION_USER'), \
                 (SELECT banner_full FROM v$version WHERE ROWNUM=1) FROM dual",
                &[],
            )
            .or_else(|_| {
                conn.first(
                    "SELECT SYS_CONTEXT('USERENV','CON_NAME'), SYS_CONTEXT('USERENV','SESSION_USER'), NULL FROM dual",
                    &[],
                )
            })?
            .ok_or_else(bad)?;
        let version = blocking(|| conn.inner.server_version().map_err(err))?;
        Ok(ConnectionInfo {
            database: required(&row, 0)?,
            user: required(&row, 1)?,
            server_version: text(&row, 2)?
                .map(|b| {
                    let line = b.lines().next().unwrap_or("").trim();
                    line.strip_prefix("Oracle ").unwrap_or(line).to_owned()
                })
                .filter(|b| !b.is_empty())
                .unwrap_or_else(|| format!("Oracle Database {}", version.0)),
        })
    }
    pub fn discover(&self) -> Result<Discovery, Error> {
        let conn = connect(&self.connection)?;
        discover(&conn)
    }
    pub fn analyze(&self) -> Result<Analysis, Error> {
        let conn = connect(&self.connection)?;
        let discovery = discover(&conn)?;
        let block = conn
            .first(
                "SELECT TO_NUMBER(value) FROM v$parameter WHERE name='db_block_size'",
                &[],
            )
            .ok()
            .flatten()
            .and_then(|r| integer(&r, 0).ok().flatten())
            .unwrap_or(8192);
        // Segment sizes when the login may read them; otherwise optimizer statistics.
        let measured = conn.rows(
            &format!(
                "SELECT t.owner, t.table_name, \
                 (SELECT NVL(SUM(s.bytes),0) FROM dba_segments s WHERE s.owner=t.owner AND (s.segment_name=t.table_name \
                   OR s.segment_name IN (SELECT l.segment_name FROM dba_lobs l WHERE l.owner=t.owner AND l.table_name=t.table_name))), \
                 (SELECT NVL(SUM(s.bytes),0) FROM dba_segments s JOIN dba_indexes i ON i.owner=s.owner AND i.index_name=s.segment_name \
                   WHERE i.table_owner=t.owner AND i.table_name=t.table_name AND i.index_type<>'LOB') \
                 FROM all_tables t WHERE t.owner IN {USER_SCHEMAS} AND {ORDINARY}"
            ),
            &[],
        );
        let (sizes, measured) = match measured {
            Ok(rows) => (rows, true),
            Err(_) => (
                conn.rows(
                    &format!(
                        "SELECT t.owner, t.table_name, t.blocks*{block}, \
                         (SELECT SUM(i.leaf_blocks)*{block} FROM all_indexes i WHERE i.table_owner=t.owner AND i.table_name=t.table_name) \
                         FROM all_tables t WHERE t.owner IN {USER_SCHEMAS} AND {ORDINARY}"
                    ),
                    &[],
                )?,
                false,
            ),
        };
        let mut stats = BTreeMap::new();
        for row in sizes {
            let data = integer(&row, 2)?;
            let index = integer(&row, 3)?;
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
        // Statistics are optional: without them estimates stay unknown.
        let histograms = time_histograms(&conn).unwrap_or_default();
        for entry in &mut result.tables {
            for candidate in &mut entry.time_candidates {
                let key = (
                    entry.table.schema.clone(),
                    entry.table.name.clone(),
                    candidate.column.clone(),
                );
                let Some(found) = histograms.get(&key) else {
                    continue;
                };
                candidate.age_statistics = AgeStatistics::from_steps(&found.steps);
                if entry.statistics.last_analyzed_at.is_none() {
                    entry.statistics.last_analyzed_at = found.last_analyzed.clone();
                }
            }
        }
        result.method = if measured {
            "Oracle segment sizes (DBA_SEGMENTS) and existing optimizer statistics histograms; no source row scans"
        } else {
            "Oracle optimizer statistics (ALL_TABLES, ALL_INDEXES blocks) and existing histograms; no source row scans"
        }
        .into();
        Ok(result)
    }
}

#[derive(Default)]
struct TimeHistogram {
    last_analyzed: Option<String>,
    steps: Vec<(Option<f64>, f64, f64)>,
}

/// Julian day number (with day fraction) of 1970-01-01T00:00:00Z.
const UNIX_EPOCH_JULIAN: f64 = 2_440_588.0;

/// Read existing optimizer histograms only; never scans table rows. Oracle records
/// DATE and TIMESTAMP endpoints as Julian days. Every histogram type reduces to
/// (key, rows strictly below the key since the previous one, rows equal to the key).
fn time_histograms(
    conn: &Conn,
) -> Result<BTreeMap<(String, String, String), TimeHistogram>, Error> {
    let found = conn.rows(
        &format!(
            "SELECT s.owner, s.table_name, s.column_name, s.histogram, s.num_nulls, t.num_rows, \
             TO_CHAR(SYS_EXTRACT_UTC(CAST(s.last_analyzed AS TIMESTAMP WITH TIME ZONE)),'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), \
             h.endpoint_number, h.endpoint_value, h.endpoint_repeat_count \
             FROM all_tab_col_statistics s \
             JOIN all_tab_cols c ON c.owner=s.owner AND c.table_name=s.table_name AND c.column_name=s.column_name \
             JOIN all_tables t ON t.owner=s.owner AND t.table_name=s.table_name \
             JOIN all_tab_histograms h ON h.owner=s.owner AND h.table_name=s.table_name AND h.column_name=s.column_name \
             WHERE s.owner IN {USER_SCHEMAS} AND (c.data_type='DATE' OR c.data_type LIKE 'TIMESTAMP(%') \
             AND t.num_rows IS NOT NULL \
             ORDER BY s.owner, s.table_name, s.column_name, h.endpoint_number"
        ),
        &[],
    )?;
    struct Raw {
        kind: String,
        nulls: f64,
        rows: f64,
        analyzed: Option<String>,
        points: Vec<(f64, f64, f64)>,
    }
    let mut all: BTreeMap<(String, String, String), Raw> = BTreeMap::new();
    for row in found {
        let key = (required(&row, 0)?, required(&row, 1)?, required(&row, 2)?);
        let entry = all.entry(key).or_insert(Raw {
            kind: text(&row, 3)?.unwrap_or_default(),
            nulls: float(&row, 4)?.unwrap_or(0.0),
            rows: float(&row, 5)?.unwrap_or(0.0),
            analyzed: text(&row, 6)?,
            points: vec![],
        });
        entry.points.push((
            float(&row, 7)?.ok_or_else(bad)?,
            (float(&row, 8)?.ok_or_else(bad)? - UNIX_EPOCH_JULIAN) * 86_400.0,
            float(&row, 9)?.unwrap_or(0.0),
        ));
    }
    Ok(all
        .into_iter()
        .filter_map(|(key, raw)| {
            let steps = histogram_steps(&raw.kind, raw.rows, raw.nulls, &raw.points)?;
            Some((
                key,
                TimeHistogram {
                    last_analyzed: raw.analyzed,
                    steps,
                },
            ))
        })
        .collect())
}

/// `points`: (endpoint_number, endpoint as Unix seconds, endpoint_repeat_count).
pub(crate) fn histogram_steps(
    kind: &str,
    rows: f64,
    nulls: f64,
    points: &[(f64, f64, f64)],
) -> Option<Vec<(Option<f64>, f64, f64)>> {
    let non_null = rows - nulls;
    if non_null.is_nan()
        || non_null <= 0.0
        || (points.len() < 2 && kind != "FREQUENCY" && kind != "TOP-FREQUENCY")
    {
        return None;
    }
    let total = points.last()?.0;
    if total.is_nan() || total <= 0.0 {
        return None;
    }
    let scale = non_null / total;
    let mut steps = vec![];
    let mut previous = 0.0;
    for (i, &(number, key, repeat)) in points.iter().enumerate() {
        let bucket = (number - previous).max(0.0) * scale;
        previous = number;
        steps.push(match kind {
            "FREQUENCY" | "TOP-FREQUENCY" => (Some(key), 0.0, bucket),
            "HYBRID" => {
                let equal = (repeat * scale).min(bucket);
                (Some(key), bucket - equal, equal)
            }
            // HEIGHT BALANCED and NONE: endpoint 0 is the minimum value.
            _ if i == 0 => (Some(key), 0.0, 0.0),
            _ => (Some(key), bucket, 0.0),
        });
    }
    if nulls > 0.0 {
        steps.insert(0, (None, 0.0, nulls));
    }
    Some(steps)
}

pub fn discover(conn: &Conn) -> Result<Discovery, Error> {
    let entries = conn.rows(
        &format!(
            "SELECT t.owner, t.table_name, t.num_rows, t.partitioned FROM all_tables t \
             WHERE t.owner IN {USER_SCHEMAS} AND {ORDINARY} ORDER BY t.owner, t.table_name \
             FETCH FIRST 1001 ROWS ONLY"
        ),
        &[],
    )?;
    if entries.len() > 1000 {
        return Err(Error::Archive("discovery exceeds 1000 table limit"));
    }
    let columns = conn.rows(
        &format!(
            "SELECT c.owner, c.table_name, c.column_name, c.data_type, c.data_length, c.data_precision, \
             c.data_scale, c.char_length, c.char_used, c.nullable, c.data_type_owner \
             FROM all_tab_cols c JOIN all_tables t ON t.owner=c.owner AND t.table_name=c.table_name \
             WHERE c.owner IN {USER_SCHEMAS} AND {ORDINARY} AND c.hidden_column='NO' AND c.user_generated='YES' \
             ORDER BY c.owner, c.table_name, c.column_id"
        ),
        &[],
    )?;
    let mut by_table: BTreeMap<(String, String), Vec<Column>> = BTreeMap::new();
    for row in columns {
        let data_type = required(&row, 3)?;
        let kind = text(&row, 10)?
            .is_none()
            .then(|| {
                native_type(
                    &data_type,
                    integer(&row, 4).ok().flatten(),
                    integer(&row, 5).ok().flatten(),
                    integer(&row, 6).ok().flatten(),
                    integer(&row, 7).ok().flatten(),
                    text(&row, 8).ok().flatten().as_deref(),
                )
            })
            .flatten();
        let entry = by_table
            .entry((required(&row, 0)?, required(&row, 1)?))
            .or_default();
        if entry.len() >= 1024 {
            return Err(bad());
        }
        entry.push(Column {
            archive_time_candidate: kind.as_deref().is_some_and(oracle_types::temporal),
            name: required(&row, 2)?,
            data_type: match &kind {
                Some(k) => oracle_types::parts(k)?.0.to_owned(),
                None => data_type,
            },
            nullable: text(&row, 9)?.as_deref() != Some("N"),
        });
    }
    let index_rows = conn.rows(
        &format!(
            "SELECT i.table_owner, i.table_name, i.index_name, i.index_type, i.uniqueness, i.status, \
             (SELECT COUNT(*) FROM all_constraints k WHERE k.owner=i.table_owner AND k.table_name=i.table_name \
               AND k.constraint_type='P' AND k.index_owner=i.owner AND k.index_name=i.index_name), \
             ic.column_name \
             FROM all_indexes i JOIN all_ind_columns ic ON ic.index_owner=i.owner AND ic.index_name=i.index_name \
             WHERE i.table_owner IN {USER_SCHEMAS} AND i.index_type<>'LOB' \
             ORDER BY i.table_owner, i.table_name, i.index_name, ic.column_position"
        ),
        &[],
    )?;
    let mut indexes: BTreeMap<(String, String), BTreeMap<String, Index>> = BTreeMap::new();
    for row in index_rows {
        let index_name = required(&row, 2)?;
        let kind = required(&row, 3)?;
        let entry = indexes
            .entry((required(&row, 0)?, required(&row, 1)?))
            .or_default()
            .entry(index_name.clone())
            .or_insert_with(|| Index {
                name: index_name,
                method: if kind.contains("BITMAP") {
                    "bitmap"
                } else if kind.contains("NORMAL") || kind == "IOT - TOP" {
                    "btree"
                } else {
                    "other"
                }
                .into(),
                unique: text(&row, 4).ok().flatten().as_deref() == Some("UNIQUE"),
                primary: integer(&row, 6).ok().flatten().unwrap_or(0) > 0,
                valid: !matches!(text(&row, 5).ok().flatten().as_deref(), Some("UNUSABLE")),
                columns: vec![],
                included_columns: vec![],
                has_expressions: kind.starts_with("FUNCTION-BASED"),
                partial: false,
            });
        entry.columns.push(required(&row, 7)?);
    }
    let mut tables = Vec::new();
    let mut schemas = Vec::new();
    for row in entries {
        let key = (required(&row, 0)?, required(&row, 1)?);
        let indexes = indexes.remove(&key).unwrap_or_default();
        let primary_key = indexes
            .values()
            .find(|i| i.primary)
            .map(|i| i.columns.clone())
            .unwrap_or_default();
        if !schemas.contains(&key.0) {
            schemas.push(key.0.clone());
        }
        tables.push(Table {
            schema: key.0.clone(),
            name: key.1.clone(),
            partitioned: text(&row, 3)?.as_deref() == Some("YES"),
            estimated_rows: float(&row, 2)?,
            columns: by_table.remove(&key).unwrap_or_default(),
            primary_key,
            indexes: indexes.into_values().collect(),
        });
    }
    Ok(Discovery {
        schemas,
        tables,
        relationships: Some(relationships(conn)?),
    })
}

pub fn relationships(conn: &Conn) -> Result<Relationships, Error> {
    // Declared column order is retained for composite keys. Advisory metadata only.
    let found = conn.rows(
        &format!(
            "SELECT fk.constraint_name, fk.owner, fk.table_name, cc.column_name, pk.owner, pk.table_name, pc.column_name, \
             fk.delete_rule \
             FROM all_constraints fk \
             JOIN all_constraints pk ON pk.owner=fk.r_owner AND pk.constraint_name=fk.r_constraint_name \
             JOIN all_cons_columns cc ON cc.owner=fk.owner AND cc.constraint_name=fk.constraint_name \
             JOIN all_cons_columns pc ON pc.owner=pk.owner AND pc.constraint_name=pk.constraint_name AND pc.position=cc.position \
             WHERE fk.constraint_type='R' AND fk.owner IN {USER_SCHEMAS} \
             ORDER BY fk.owner, fk.table_name, fk.constraint_name, cc.position \
             FETCH FIRST 10001 ROWS ONLY"
        ),
        &[],
    )?;
    if found.len() > 10000 {
        return Err(Error::Archive(
            "relationship discovery exceeds 10000 column-pair limit",
        ));
    }
    let mut keys: BTreeMap<(String, String, String), ForeignKey> = BTreeMap::new();
    for row in found {
        let v = (0..8)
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
                on_delete: v[7].clone(),
                // Oracle has no ON UPDATE actions.
                on_update: "NO ACTION".into(),
            });
        entry.child_columns.push(v[3].clone());
        entry.parent_columns.push(v[6].clone());
    }
    Ok(Relationships {
        visibility: "visible_metadata_only; constraints owned by schemas this login cannot see are omitted; deletion independently rechecks triggers and incoming foreign keys".into(),
        foreign_keys: keys.into_values().collect(),
    })
}

/// Columns, single integer key and object id of one ordinary table. Refuses rather
/// than omits anything it cannot archive and restore losslessly.
pub fn schema(
    conn: &Conn,
    schema: &str,
    table_name: &str,
) -> Result<(Vec<ArchiveColumn>, String, u32), Error> {
    name(schema)?;
    name(table_name)?;
    let object = conn
        .first(
            &format!(
                "SELECT o.object_id FROM all_objects o JOIN all_tables t ON t.owner=o.owner AND t.table_name=o.object_name \
                 WHERE o.owner=:1 AND o.object_name=:2 AND o.object_type='TABLE' AND {ORDINARY}"
            ),
            &[&schema, &table_name],
        )?
        .ok_or(Error::Archive("Oracle table not found, not visible or not an ordinary table"))?;
    let id = integer(&object, 0)?.ok_or_else(bad)?;
    let found = conn.rows(
        "SELECT column_name, data_type, data_length, data_precision, data_scale, char_length, char_used, \
         nullable, data_type_owner, virtual_column, identity_column, hidden_column, user_generated \
         FROM all_tab_cols WHERE owner=:1 AND table_name=:2 ORDER BY column_id NULLS LAST, internal_column_id",
        &[&schema, &table_name],
    )?;
    let mut columns = Vec::new();
    for row in found {
        // Hidden system columns (for example of JSON or function-based indexes) are not data.
        if text(&row, 11)?.as_deref() == Some("YES") && text(&row, 12)?.as_deref() == Some("NO") {
            continue;
        }
        let special = text(&row, 8)?.is_some()
            || text(&row, 9)?.as_deref() == Some("YES")
            || text(&row, 11)?.as_deref() == Some("YES");
        let kind = native_type(
            &required(&row, 1)?,
            integer(&row, 2)?,
            integer(&row, 3)?,
            integer(&row, 4)?,
            integer(&row, 5)?,
            text(&row, 6)?.as_deref(),
        );
        let Some(postgres_type) = kind.filter(|_| !special) else {
            return Err(Error::Archive(
                "unsupported column: Oracle virtual, hidden, object, LONG, XMLTYPE, JSON, INTERVAL or other non-portable type",
            ));
        };
        columns.push(ArchiveColumn {
            name: required(&row, 0)?,
            postgres_type,
            nullable: required(&row, 7)? != "N",
        });
    }
    if columns.is_empty() || columns.len() > 1000 {
        return Err(bad());
    }
    let keys = conn
        .rows(
            "SELECT cc.column_name FROM all_constraints k \
             JOIN all_cons_columns cc ON cc.owner=k.owner AND cc.constraint_name=k.constraint_name \
             WHERE k.owner=:1 AND k.table_name=:2 AND k.constraint_type='P' AND k.status='ENABLED' \
             ORDER BY cc.position",
            &[&schema, &table_name],
        )?
        .iter()
        .map(|r| required(r, 0))
        .collect::<Result<Vec<_>, _>>()?;
    if keys.len() != 1
        || !columns
            .iter()
            .any(|c| c.name == keys[0] && !c.nullable && oracle_types::integer(&c.postgres_type))
    {
        return Err(Error::Archive(
            "Oracle archive requires one enabled single-column NUMBER primary key holding integers",
        ));
    }
    let id = u32::try_from(id).map_err(|_| bad())?;
    Ok((columns, keys[0].clone(), id))
}

#[cfg(test)]
mod unit {
    use super::*;

    fn col(kind: &str) -> ArchiveColumn {
        ArchiveColumn {
            name: "A b".into(),
            postgres_type: kind.into(),
            nullable: true,
        }
    }

    #[test]
    fn catalog_types_render_into_the_closed_grammar() {
        let t = |d, l, p, s, c, u| native_type(d, l, p, s, c, u);
        assert_eq!(
            t("NUMBER", Some(22), None, None, None, None).as_deref(),
            Some("oracle:NUMBER")
        );
        assert_eq!(
            t("NUMBER", Some(22), None, Some(0), None, None).as_deref(),
            Some("oracle:NUMBER(*,0)")
        );
        assert_eq!(
            t("NUMBER", Some(22), Some(10), Some(2), None, None).as_deref(),
            Some("oracle:NUMBER(10,2)")
        );
        assert_eq!(
            t("VARCHAR2", Some(80), None, None, Some(20), Some("C")).as_deref(),
            Some("oracle:VARCHAR2(20 CHAR)")
        );
        assert_eq!(
            t("NVARCHAR2", Some(20), None, None, Some(10), Some("C")).as_deref(),
            Some("oracle:NVARCHAR2(10)")
        );
        assert_eq!(
            t("RAW", Some(16), None, None, None, None).as_deref(),
            Some("oracle:RAW(16)")
        );
        assert_eq!(
            t(
                "TIMESTAMP(6) WITH TIME ZONE",
                Some(13),
                None,
                Some(6),
                None,
                None
            )
            .as_deref(),
            Some("oracle:TIMESTAMP(6) WITH TIME ZONE")
        );
        for unsupported in [
            "LONG",
            "XMLTYPE",
            "JSON",
            "BOOLEAN",
            "INTERVAL DAY(2) TO SECOND(6)",
            "ROWID",
            "BFILE",
        ] {
            assert!(
                t(unsupported, Some(1), None, None, None, None).is_none(),
                "{unsupported}"
            );
        }
    }

    #[test]
    fn expressions_quote_identifiers_and_use_fixed_formats() {
        assert_eq!(q("A b"), "\"A b\"");
        assert!(name("a\"b").is_err());
        assert_eq!(
            read_expr(&col("oracle:TIMESTAMP(3)")).unwrap(),
            "TO_CHAR(\"A b\",'SYYYY-MM-DD\"T\"HH24:MI:SS.FF3')"
        );
        assert_eq!(
            read_expr(&col("oracle:TIMESTAMP(0)")).unwrap(),
            "TO_CHAR(\"A b\",'SYYYY-MM-DD\"T\"HH24:MI:SS')"
        );
        assert_eq!(write_expr(&col("oracle:RAW(16)"), ":1").unwrap(), ":1");
        assert_eq!(
            write_expr(&col("oracle:NVARCHAR2(10)"), ":2").unwrap(),
            ":2"
        );
        assert!(read_expr(&col("oracle:NUMBER); DROP TABLE x")).is_err());
        assert_eq!(hex(&[0, 255, 16]), "00FF10");
    }

    #[test]
    fn descriptors_refuse_injection_and_require_tls_by_default() {
        let mut c = ResolvedConnection {
            host: "db.example.com".into(),
            port: 2484,
            database: "ORCLPDB1".into(),
            user: "u".into(),
            tls: TlsMode::Require,
            password: None,
            ca_pem: None,
            sqlserver_login: None,
        };
        let d = descriptor(&c).unwrap();
        assert!(
            d.contains("(PROTOCOL=TCPS)")
                && d.contains("(SSL_SERVER_DN_MATCH=ON)")
                && d.contains("WALLET_LOCATION=SYSTEM")
        );
        c.tls = TlsMode::Disable;
        assert!(descriptor(&c).unwrap().contains("(PROTOCOL=TCP)"));
        c.database = "ORCL)(SERVICE_NAME=other".into();
        assert!(descriptor(&c).is_err());
    }

    #[test]
    fn histograms_reduce_to_steps() {
        // NONE: min and max only, uniform between them.
        let steps =
            histogram_steps("NONE", 110.0, 10.0, &[(0.0, 0.0, 0.0), (1.0, 100.0, 0.0)]).unwrap();
        let stats = AgeStatistics::from_steps(&steps).unwrap();
        assert!((stats.null_fraction - 10.0 / 110.0).abs() < 1e-9);
        assert!((stats.fraction_older_than(50.0).unwrap() - 50.0 / 110.0).abs() < 1e-3);
        // FREQUENCY: cumulative counts of exact values.
        let steps =
            histogram_steps("FREQUENCY", 10.0, 0.0, &[(4.0, 1.0, 0.0), (10.0, 2.0, 0.0)]).unwrap();
        let stats = AgeStatistics::from_steps(&steps).unwrap();
        assert!((stats.fraction_older_than(1.5).unwrap() - 0.4).abs() < 1e-9);
        // HYBRID: repeat counts are rows equal to the endpoint.
        let steps = histogram_steps(
            "HYBRID",
            100.0,
            0.0,
            &[(10.0, 0.0, 10.0), (100.0, 100.0, 10.0)],
        )
        .unwrap();
        let stats = AgeStatistics::from_steps(&steps).unwrap();
        assert!((stats.fraction_older_than(50.0).unwrap() - 0.5).abs() < 0.02);
        assert!(histogram_steps("NONE", 0.0, 0.0, &[(0.0, 0.0, 0.0), (1.0, 1.0, 0.0)]).is_none());
    }
}
