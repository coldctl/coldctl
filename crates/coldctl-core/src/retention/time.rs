//! Cutoff parsing and retain-until arithmetic without a date library.
//!
//! Connectors record the cutoff in their own database's text form:
//! PostgreSQL `2025-01-01 12:00:00.123456+00`, MySQL/Oracle/SQL Server naive UTC
//! `2025-01-01 12:00:00.123456`, MongoDB RFC 3339. Every form is read as an
//! instant; anything else is refused, which keeps the job forever.

const DAY: i64 = 86_400;

/// Seconds since the Unix epoch, rounded up so a cutoff is never moved earlier.
pub(crate) fn parse_instant(text: &str) -> Option<i64> {
    let text = text.trim();
    let bytes = text.as_bytes();
    let number = |range: std::ops::Range<usize>| -> Option<i64> {
        let part = text.get(range)?;
        (!part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())).then(|| part.parse().ok())?
    };
    if bytes.len() < 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    let mut seconds = days_from_civil(year, month, day) * DAY;
    let mut rest = &text[10..];
    if rest.is_empty() {
        return Some(seconds);
    }
    if !(rest.starts_with(' ') || rest.starts_with('T') || rest.starts_with('t')) {
        return None;
    }
    rest = &rest[1..];
    let clock = rest.get(0..5)?;
    let c = clock.as_bytes();
    if c[2] != b':' || ![c[0], c[1], c[3], c[4]].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let hour: i64 = clock.get(0..2)?.parse().ok()?;
    let minute: i64 = clock.get(3..5)?.parse().ok()?;
    rest = &rest[5..];
    let mut second = 0;
    if let Some(after) = rest.strip_prefix(':') {
        second = after.get(0..2)?.parse().ok()?;
        if !after.as_bytes()[..2].iter().all(u8::is_ascii_digit) {
            return None;
        }
        rest = &after[2..];
    }
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    seconds += hour * 3600 + minute * 60 + second;
    if let Some(after) = rest.strip_prefix('.') {
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 || digits > 9 {
            return None;
        }
        if after.as_bytes()[..digits].iter().any(|&b| b != b'0') {
            seconds += 1;
        }
        rest = &after[digits..];
    }
    let offset = match rest {
        "" | "Z" | "z" => 0,
        zone => {
            let sign = match zone.as_bytes()[0] {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            let zone = &zone[1..];
            let (h, m) = match zone.len() {
                2 => (zone, "00"),
                4 => (&zone[0..2], &zone[2..4]),
                5 if zone.as_bytes()[2] == b':' => (&zone[0..2], &zone[3..5]),
                _ => return None,
            };
            if !h.bytes().chain(m.bytes()).all(|b| b.is_ascii_digit()) {
                return None;
            }
            let (h, m): (i64, i64) = (h.parse().ok()?, m.parse().ok()?);
            if h > 15 || m > 59 {
                return None;
            }
            sign * (h * 3600 + m * 60)
        }
    };
    Some(seconds - offset)
}

/// RFC 3339 in UTC with whole seconds, the form S3 Object Lock accepts.
pub(crate) fn format_instant(seconds: i64) -> String {
    let days = seconds.div_euclid(DAY);
    let clock = seconds.rem_euclid(DAY);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        clock / 3600,
        clock % 3600 / 60,
        clock % 60
    )
}

pub(crate) fn add_days(seconds: i64, days: i32) -> Option<i64> {
    seconds.checked_add(i64::from(days).checked_mul(DAY)?)
}

pub(crate) fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}
fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}
// Howard Hinnant's civil calendar algorithms, proleptic Gregorian.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_every_connector_cutoff_form_as_the_same_instant() {
        let utc = parse_instant("2025-03-01T10:20:30Z").unwrap();
        assert_eq!(format_instant(utc), "2025-03-01T10:20:30Z");
        for form in [
            "2025-03-01 10:20:30",
            "2025-03-01 10:20:30+00",
            "2025-03-01 12:20:30+02",
            "2025-03-01 12:20:30+02:00",
            "2025-03-01 04:50:30-05:30",
            "2025-03-01T10:20:30+0000",
            "2025-03-01 10:20:30.000000",
        ] {
            assert_eq!(parse_instant(form), Some(utc), "{form}");
        }
        // Fractions round up, never earlier.
        assert_eq!(parse_instant("2025-03-01 10:20:30.000001"), Some(utc + 1));
        assert_eq!(parse_instant("2025-03-01"), Some(utc - 37_230));
        assert_eq!(parse_instant("2024-02-29 00:00:00"), Some(1_709_164_800));
    }

    #[test]
    fn refuses_anything_it_cannot_read_exactly() {
        for bad in [
            "",
            "infinity",
            "2025-02-29 00:00:00",
            "2025-13-01",
            "2025-03-01 24:00:00",
            "2025-03-01 10:20:30 BC",
            "2025-03-01 10:20:30+1",
            "2025-03-01 10:20:30.",
            "2025-03-01x10:20:30",
            "01/03/2025",
        ] {
            assert_eq!(parse_instant(bad), None, "{bad}");
        }
    }

    #[test]
    fn calendar_round_trips_and_adds_days() {
        for days in [-1_000_000, -1, 0, 1, 11_016, 20_000, 2_000_000] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
        }
        let start = parse_instant("2024-01-31T00:00:00Z").unwrap();
        assert_eq!(
            format_instant(add_days(start, 366).unwrap()),
            "2025-01-31T00:00:00Z"
        );
        assert_eq!(format_instant(0), "1970-01-01T00:00:00Z");
    }
}
