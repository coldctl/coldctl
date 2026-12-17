//! Oracle text v1. Native types are recorded as `oracle:<TYPE>`, spelled as Oracle's
//! catalog describes them. Values travel as canonical server-rendered text (RAW and
//! BLOB as upper-case hex); only this closed grammar ever reaches restore DDL.
use crate::error::Error;

pub const PREFIX: &str = "oracle:";

/// Rows whose stored values exceed this many bytes are refused, never truncated.
pub const ROW_BYTES: i64 = 30000;

pub fn bad() -> Error {
    Error::Archive("unsupported or invalid Oracle type/value; row values omitted")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Family {
    /// NUMBER(p,0) with p <= 18: always fits a 64-bit integer.
    Integer,
    /// NUMBER, NUMBER(*,0) or NUMBER(p,0) with p > 18: integer keys are accepted,
    /// each value checked against the 64-bit range when it is read.
    WideNumber,
    Number,
    BinaryFloat,
    BinaryDouble,
    Date,
    Timestamp,
    TimestampTz,
    TimestampLtz,
    Text,
    Lob,
    Raw,
    Blob,
}

/// Returns (type, family).
pub fn parts(kind: &str) -> Result<(&str, Family), Error> {
    let ty = kind.strip_prefix(PREFIX).ok_or_else(bad)?;
    if ty.is_empty() || ty.len() > 48 {
        return Err(bad());
    }
    let (base, args) = match ty.split_once('(') {
        Some((base, rest)) => {
            let (args, tail) = rest.split_once(')').ok_or_else(bad)?;
            (base, Some((args, tail)))
        }
        None => (ty, None),
    };
    let number = |n: &str, max: u32, min: u32| -> Result<u32, Error> {
        if n.is_empty()
            || n.len() > 5
            || !n.bytes().all(|b| b.is_ascii_digit())
            || (n.starts_with('0') && n != "0")
        {
            return Err(bad());
        }
        let v: u32 = n.parse().map_err(|_| bad())?;
        if v < min || v > max {
            Err(bad())
        } else {
            Ok(v)
        }
    };
    let plain = |family| {
        if args.is_none() {
            Ok(family)
        } else {
            Err(bad())
        }
    };
    let family = match (base, args) {
        ("NUMBER", None) => Family::WideNumber,
        ("NUMBER", Some(("*,0", ""))) => Family::WideNumber,
        ("NUMBER", Some((a, ""))) => match a.split_once(',') {
            Some((p, s)) => {
                let p = number(p, 38, 1)?;
                let s: i32 = match s.strip_prefix('-') {
                    Some(neg) => -(number(neg, 84, 1)? as i32),
                    None => number(s, 127, 0)? as i32,
                };
                match (p, s) {
                    (..=18, 0) => Family::Integer,
                    (_, 0) => Family::WideNumber,
                    _ => Family::Number,
                }
            }
            None => return Err(bad()),
        },
        ("FLOAT", Some((b, ""))) => {
            number(b, 126, 1)?;
            Family::Number
        }
        ("BINARY_FLOAT", _) => plain(Family::BinaryFloat)?,
        ("BINARY_DOUBLE", _) => plain(Family::BinaryDouble)?,
        ("DATE", _) => plain(Family::Date)?,
        ("TIMESTAMP", Some((p, tail))) => {
            number(p, 9, 0)?;
            match tail {
                "" => Family::Timestamp,
                " WITH TIME ZONE" => Family::TimestampTz,
                " WITH LOCAL TIME ZONE" => Family::TimestampLtz,
                _ => return Err(bad()),
            }
        }
        ("VARCHAR2" | "CHAR", Some((a, ""))) => {
            let (n, unit) = a.split_once(' ').ok_or_else(bad)?;
            let max = if base == "CHAR" { 2000 } else { 32767 };
            number(n, max, 1)?;
            if !matches!(unit, "BYTE" | "CHAR") {
                return Err(bad());
            }
            Family::Text
        }
        ("NVARCHAR2", Some((n, ""))) => {
            number(n, 16383, 1)?;
            Family::Text
        }
        ("NCHAR", Some((n, ""))) => {
            number(n, 1000, 1)?;
            Family::Text
        }
        ("CLOB" | "NCLOB", _) => plain(Family::Lob)?,
        ("RAW", Some((n, ""))) => {
            number(n, 32767, 1)?;
            Family::Raw
        }
        ("BLOB", _) => plain(Family::Blob)?,
        _ => return Err(bad()),
    };
    Ok((ty, family))
}

pub fn family(kind: &str) -> Option<Family> {
    parts(kind).ok().map(|(_, f)| f)
}

/// Primary keys: NUMBER(p,0), NUMBER(*,0) or NUMBER holding 64-bit integers.
pub fn integer(kind: &str) -> bool {
    matches!(family(kind), Some(Family::Integer | Family::WideNumber))
}

/// Retention columns: DATE and the TIMESTAMP types.
pub fn temporal(kind: &str) -> bool {
    matches!(
        family(kind),
        Some(Family::Date | Family::Timestamp | Family::TimestampTz | Family::TimestampLtz)
    )
}

/// `--equals-column`: CHAR, VARCHAR2, NCHAR and NVARCHAR2.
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

/// Canonical text for Oracle's `TO_CHAR(n, 'TM9')`: a leading zero before the point.
pub fn number_text(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix("-.") {
        format!("-0.{rest}")
    } else if let Some(rest) = raw.strip_prefix('.') {
        format!("0.{rest}")
    } else {
        raw.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grammar_accepts_only_known_types() {
        for (ok, expected) in [
            ("oracle:NUMBER", Family::WideNumber),
            ("oracle:NUMBER(*,0)", Family::WideNumber),
            ("oracle:NUMBER(10,0)", Family::Integer),
            ("oracle:NUMBER(18,0)", Family::Integer),
            ("oracle:NUMBER(19,0)", Family::WideNumber),
            ("oracle:NUMBER(19,2)", Family::Number),
            ("oracle:NUMBER(38,10)", Family::Number),
            ("oracle:NUMBER(5,-2)", Family::Number),
            ("oracle:FLOAT(126)", Family::Number),
            ("oracle:BINARY_DOUBLE", Family::BinaryDouble),
            ("oracle:DATE", Family::Date),
            ("oracle:TIMESTAMP(9)", Family::Timestamp),
            ("oracle:TIMESTAMP(6) WITH TIME ZONE", Family::TimestampTz),
            (
                "oracle:TIMESTAMP(0) WITH LOCAL TIME ZONE",
                Family::TimestampLtz,
            ),
            ("oracle:VARCHAR2(4000 BYTE)", Family::Text),
            ("oracle:CHAR(10 CHAR)", Family::Text),
            ("oracle:NVARCHAR2(2000)", Family::Text),
            ("oracle:NCLOB", Family::Lob),
            ("oracle:RAW(16)", Family::Raw),
            ("oracle:BLOB", Family::Blob),
        ] {
            assert_eq!(family(ok), Some(expected), "{ok}");
        }
        for rejected in [
            "oracle:NUMBER(10,0)); DROP TABLE t",
            "oracle:NUMBER(39,0)",
            "oracle:NUMBER(010,0)",
            "oracle:VARCHAR2(10)",
            "oracle:VARCHAR2(10 BYTES)",
            "oracle:TIMESTAMP(10)",
            "oracle:TIMESTAMP(6) WITH TIME ZONE X",
            "oracle:DATE(1)",
            "oracle:LONG",
            "oracle:XMLTYPE",
            "oracle:INTERVAL DAY(2) TO SECOND(6)",
            "oracle:JSON",
            "oracle:number",
            "sqlserver:int|",
        ] {
            assert!(parts(rejected).is_err(), "{rejected}");
        }
    }

    #[test]
    fn cursors_and_numbers_are_canonical() {
        assert_eq!(
            cursor("oracle:NUMBER", "-9223372036854775808").unwrap(),
            i64::MIN
        );
        assert!(cursor("oracle:NUMBER", "9223372036854775808").is_err());
        assert!(cursor("oracle:NUMBER(10,0)", "1.5").is_err());
        assert!(cursor("oracle:NUMBER(10,0)", "007").is_err());
        assert!(cursor("oracle:NUMBER(10,2)", "1").is_err());
        assert!(temporal("oracle:TIMESTAMP(6) WITH LOCAL TIME ZONE"));
        assert!(!temporal("oracle:NUMBER"));
        assert_eq!(number_text(".5"), "0.5");
        assert_eq!(number_text("-.5"), "-0.5");
        assert_eq!(number_text("1E+125"), "1E+125");
    }
}
