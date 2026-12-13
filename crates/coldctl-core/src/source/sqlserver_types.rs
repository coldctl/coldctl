//! SQL Server text v1. Native types are recorded as `sqlserver:<type>|<collation>`.
//! Values travel as canonical server-rendered text (binary as upper-case hex);
//! only this closed grammar ever reaches restore DDL.
use crate::error::Error;

pub const PREFIX: &str = "sqlserver:";

pub fn bad() -> Error {
    Error::Archive("unsupported or invalid SQL Server type/value; row values omitted")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Family {
    Integer,
    Bit,
    Decimal,
    Money,
    Float,
    Date,
    DateTime,
    DateTime2,
    DateTimeOffset,
    Time,
    Text,
    Binary,
    Uuid,
}

/// Returns (type, collation, family). Collations appear only on character types.
pub fn parts(kind: &str) -> Result<(&str, &str, Family), Error> {
    let (ty, collation) = kind
        .strip_prefix(PREFIX)
        .and_then(|s| s.split_once('|'))
        .ok_or_else(bad)?;
    if ty.len() > 40
        || collation.len() > 128
        || !collation
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(bad());
    }
    let (base, args) = match ty.split_once('(') {
        Some((base, rest)) => (base, Some(rest.strip_suffix(')').ok_or_else(bad)?)),
        None => (ty, None),
    };
    let numbers = |args: &str| -> Result<Vec<u32>, Error> {
        args.split(',')
            .map(|n| {
                if n.is_empty() || n.len() > 4 || !n.bytes().all(|b| b.is_ascii_digit()) {
                    Err(bad())
                } else {
                    n.parse().map_err(|_| bad())
                }
            })
            .collect()
    };
    let length = |max: u32| -> Result<(), Error> {
        match args {
            Some("max") => Ok(()),
            Some(a) => match numbers(a)?.as_slice() {
                [n] if (1..=max).contains(n) => Ok(()),
                _ => Err(bad()),
            },
            None => Err(bad()),
        }
    };
    let fixed = |max: u32| -> Result<(), Error> {
        match args.map(numbers).transpose()?.as_deref() {
            Some([n]) if (1..=max).contains(n) => Ok(()),
            _ => Err(bad()),
        }
    };
    let scale = || -> Result<(), Error> {
        match args.map(numbers).transpose()?.as_deref() {
            Some([n]) if *n <= 7 => Ok(()),
            _ => Err(bad()),
        }
    };
    let none = || if args.is_none() { Ok(()) } else { Err(bad()) };
    let family = match base {
        "tinyint" | "smallint" | "int" | "bigint" => none().map(|_| Family::Integer)?,
        "bit" => none().map(|_| Family::Bit)?,
        "money" | "smallmoney" => none().map(|_| Family::Money)?,
        "real" | "float" => none().map(|_| Family::Float)?,
        "date" => none().map(|_| Family::Date)?,
        "datetime" | "smalldatetime" => none().map(|_| Family::DateTime)?,
        "uniqueidentifier" => none().map(|_| Family::Uuid)?,
        "decimal" | "numeric" => match args.map(numbers).transpose()?.as_deref() {
            Some([p, s]) if (1..=38).contains(p) && s <= p => Family::Decimal,
            _ => return Err(bad()),
        },
        "datetime2" => scale().map(|_| Family::DateTime2)?,
        "datetimeoffset" => scale().map(|_| Family::DateTimeOffset)?,
        "time" => scale().map(|_| Family::Time)?,
        "char" => fixed(8000).map(|_| Family::Text)?,
        "nchar" => fixed(4000).map(|_| Family::Text)?,
        "varchar" => length(8000).map(|_| Family::Text)?,
        "nvarchar" => length(4000).map(|_| Family::Text)?,
        "binary" => fixed(8000).map(|_| Family::Binary)?,
        "varbinary" => length(8000).map(|_| Family::Binary)?,
        _ => return Err(bad()),
    };
    if (family == Family::Text) == collation.is_empty() {
        return Err(bad());
    }
    Ok((ty, collation, family))
}

pub fn family(kind: &str) -> Option<Family> {
    parts(kind).ok().map(|(_, _, f)| f)
}

pub fn integer(kind: &str) -> bool {
    family(kind) == Some(Family::Integer)
}

/// Retention columns: DATE, DATETIME, SMALLDATETIME, DATETIME2 and DATETIMEOFFSET.
pub fn temporal(kind: &str) -> bool {
    matches!(
        family(kind),
        Some(Family::Date | Family::DateTime | Family::DateTime2 | Family::DateTimeOffset)
    )
}

pub fn text(kind: &str) -> bool {
    family(kind) == Some(Family::Text)
}

/// Integer keys keep their canonical decimal text; the cursor is the value itself.
pub fn cursor(kind: &str, value: &str) -> Result<i64, Error> {
    if !integer(kind) {
        return Err(bad());
    }
    let n: i64 = value.parse().map_err(|_| bad())?;
    if n.to_string() != value {
        return Err(bad());
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grammar_accepts_only_known_types() {
        for ok in [
            "sqlserver:bigint|",
            "sqlserver:decimal(38,10)|",
            "sqlserver:datetime2(7)|",
            "sqlserver:datetimeoffset(0)|",
            "sqlserver:nvarchar(max)|Latin1_General_100_CI_AS_SC_UTF8",
            "sqlserver:char(10)|SQL_Latin1_General_CP1_CI_AS",
            "sqlserver:varbinary(max)|",
            "sqlserver:uniqueidentifier|",
        ] {
            assert!(parts(ok).is_ok(), "{ok}");
        }
        for rejected in [
            "sqlserver:int); DROP TABLE t|",
            "sqlserver:nvarchar(4001)|Latin1_General_CI_AS",
            "sqlserver:nvarchar(10)|",
            "sqlserver:int|Latin1_General_CI_AS",
            "sqlserver:decimal(10,11)|",
            "sqlserver:datetime2(8)|",
            "sqlserver:xml|",
            "sqlserver:geography|",
            "sqlserver:timestamp|",
            "sqlserver:varchar(10)|bad-collation",
            "mysql:int|",
        ] {
            assert!(parts(rejected).is_err(), "{rejected}");
        }
    }

    #[test]
    fn cursors_require_canonical_integers() {
        assert_eq!(
            cursor("sqlserver:bigint|", "-9223372036854775808").unwrap(),
            i64::MIN
        );
        assert_eq!(cursor("sqlserver:tinyint|", "255").unwrap(), 255);
        assert!(cursor("sqlserver:int|", "007").is_err());
        assert!(cursor("sqlserver:int|", "+7").is_err());
        assert!(cursor("sqlserver:nvarchar(10)|Latin1_General_CI_AS", "1").is_err());
        assert!(temporal("sqlserver:datetimeoffset(7)|"));
        assert!(!temporal("sqlserver:time(7)|"));
    }
}
