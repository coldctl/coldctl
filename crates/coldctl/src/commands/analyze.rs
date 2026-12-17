use super::source::Output;
use crate::output::text;
use clap::Args as ClapArgs;
use coldctl_core::{
    analysis::{Analysis, AnalyzedTable, Finding, TimeCandidate},
    paths::StatePaths,
    source::{ConnectorSource, DataSource},
    state::{destinations, sources},
};
use serde::Serialize;
use std::time::{SystemTime, UNIX_EPOCH};

/// Assumed storage price when `--storage-price` is not given: a typical list price for
/// general-purpose SSD storage on managed PostgreSQL (for example RDS gp2/gp3), per GB-month.
const DEFAULT_STORAGE_PRICE: f64 = 0.115;
const GB: f64 = 1024.0 * 1024.0 * 1024.0;
const SECONDS_PER_DAY: i64 = 86_400;

#[derive(ClapArgs)]
pub struct Args {
    /// Configured source name.
    pub source: String,
    /// Estimate how much data is older than this age: e.g. 30d, 12w, 6m (30-day months), 1y.
    #[arg(long, default_value = "30d", value_parser = parse_age_days, value_name = "AGE")]
    pub older_than: u32,
    /// Storage price in USD per GB-month for the cost estimate [default: 0.115, assumed].
    #[arg(long, value_parser = parse_storage_price, value_name = "USD")]
    pub storage_price: Option<f64>,
    #[arg(long, value_enum, default_value_t = Output::Table)]
    pub output: Output,
}

pub async fn run(args: Args, paths: &StatePaths) -> Result<(), Box<dyn std::error::Error>> {
    let source = sources::show(paths, &args.source)?;
    let engine = source.connection.engine();
    let mut analysis = ConnectorSource::in_state(source.connection, paths)
        .analyze()
        .await?;
    // Local state only; used to print a ready-to-run next step.
    let destination = destinations::list(paths)
        .ok()
        .and_then(|d| d.into_iter().next())
        .map(|d| d.name);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default();
    let estimate = Estimate::build(
        &source.name,
        &analysis,
        args.older_than,
        args.storage_price,
        now,
        destination.as_deref(),
    );
    match args.output {
        Output::Json => {
            // Raw statistics values are derived from row contents; report only the estimates.
            for entry in &mut analysis.tables {
                for candidate in &mut entry.time_candidates {
                    candidate.age_statistics = None;
                }
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "source": source.name,
                    "analysis": analysis,
                    "estimate": estimate,
                }))?
            )
        }
        Output::Table => print_report(&source.name, &wording(engine), &analysis, &estimate),
    }
    Ok(())
}

/// Parse an age such as `30d`, `12w`, `6m` (30-day months) or `1y` (365 days) into days.
pub fn parse_age_days(value: &str) -> Result<u32, String> {
    let value = value.trim();
    let invalid = || format!("invalid age '{value}'; use a number and unit, e.g. 30d, 12w, 6m, 1y");
    let unit = value.chars().last().ok_or_else(invalid)?;
    let multiplier = match unit {
        'd' => 1,
        'w' => 7,
        'm' => 30,
        'y' => 365,
        _ => return Err(invalid()),
    };
    let number = &value[..value.len() - 1];
    if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let days = number
        .parse::<u32>()
        .ok()
        .and_then(|n| n.checked_mul(multiplier))
        .ok_or_else(invalid)?;
    if !(1..=365_000).contains(&days) {
        return Err(format!(
            "age '{value}' must be between 1 day and 1000 years"
        ));
    }
    Ok(days)
}

pub fn parse_storage_price(value: &str) -> Result<f64, String> {
    match value.trim().parse::<f64>() {
        Ok(price) if price.is_finite() && (0.0..=1000.0).contains(&price) => Ok(price),
        _ => Err(format!(
            "invalid storage price '{value}'; use USD per GB-month, e.g. 0.115"
        )),
    }
}

/// Why a candidate table has no age estimate.
#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum UnknownReason {
    /// No planner statistics for the time column (table never analyzed, or not readable).
    NoStatistics,
    /// Statistics exist but cannot support an estimate.
    InsufficientStatistics,
    /// Table size is unknown.
    UnknownSize,
}

#[derive(Debug, Serialize)]
struct TableEstimate {
    schema: String,
    table: String,
    time_column: String,
    /// Measured: table + TOAST + indexes.
    total_bytes: Option<i64>,
    /// Estimate from planner statistics: share of rows older than the cutoff.
    estimated_fraction_older: Option<f64>,
    estimated_reclaimable_bytes: Option<i64>,
    estimated_monthly_cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unknown_reason: Option<UnknownReason>,
}

#[derive(Debug, Serialize)]
struct NextStep {
    schema: String,
    table: String,
    time_column: String,
    commands: Vec<String>,
}

#[derive(Debug, Serialize)]
struct Estimate {
    /// "planner_statistics": no rows were scanned.
    method: &'static str,
    older_than_days: u32,
    cutoff_utc: String,
    storage_price_usd_per_gb_month: f64,
    storage_price_assumed: bool,
    /// Tables with a primary key and a date/timestamp column (partitioned parents excluded).
    candidate_tables: usize,
    analyzed_tables: usize,
    /// Measured sum of candidate table sizes.
    candidate_total_bytes: i64,
    tables_with_estimate: usize,
    tables_without_estimate: usize,
    /// Sum over tables with an estimate; null when no table has one.
    estimated_reclaimable_bytes: Option<i64>,
    estimated_monthly_cost_usd: Option<f64>,
    tables: Vec<TableEstimate>,
    next_step: Option<NextStep>,
}

fn monthly_cost(bytes: i64, price: f64) -> f64 {
    bytes as f64 / GB * price
}

/// Prefer the column a policy would most likely use: indexed, with statistics.
fn pick_column(candidates: &[TimeCandidate], cutoff: f64) -> Option<(&TimeCandidate, Option<f64>)> {
    let fraction = |c: &TimeCandidate| {
        c.age_statistics
            .as_ref()
            .and_then(|s| s.fraction_older_than(cutoff))
    };
    candidates
        .iter()
        .map(|c| (c, fraction(c)))
        .enumerate()
        .max_by_key(|(i, (c, f))| {
            (
                !c.range_indexes.is_empty() && f.is_some(),
                f.is_some(),
                !c.range_indexes.is_empty(),
                std::cmp::Reverse(*i),
            )
        })
        .map(|(_, pair)| pair)
}

fn is_candidate(entry: &AnalyzedTable) -> bool {
    !entry.table.primary_key.is_empty()
        && !entry.table.partitioned
        && !entry.time_candidates.is_empty()
}

impl Estimate {
    fn build(
        source: &str,
        analysis: &Analysis,
        older_than_days: u32,
        storage_price: Option<f64>,
        now_unix: i64,
        destination: Option<&str>,
    ) -> Self {
        let price = storage_price.unwrap_or(DEFAULT_STORAGE_PRICE);
        let cutoff = now_unix - i64::from(older_than_days) * SECONDS_PER_DAY;
        let mut tables = Vec::new();
        for entry in analysis.tables.iter().filter(|e| is_candidate(e)) {
            let Some((column, fraction)) = pick_column(&entry.time_candidates, cutoff as f64)
            else {
                continue;
            };
            let total = entry.statistics.total_bytes;
            let reclaimable = match (total, fraction) {
                (Some(total), Some(fraction)) => Some((total as f64 * fraction).round() as i64),
                _ => None,
            };
            let unknown_reason = if total.is_none() {
                Some(UnknownReason::UnknownSize)
            } else if fraction.is_some() {
                None
            } else if column.age_statistics.is_none() {
                Some(UnknownReason::NoStatistics)
            } else {
                Some(UnknownReason::InsufficientStatistics)
            };
            tables.push(TableEstimate {
                schema: entry.table.schema.clone(),
                table: entry.table.name.clone(),
                time_column: column.column.clone(),
                total_bytes: total,
                estimated_fraction_older: fraction.filter(|_| total.is_some()),
                estimated_reclaimable_bytes: reclaimable,
                estimated_monthly_cost_usd: reclaimable.map(|b| monthly_cost(b, price)),
                unknown_reason,
            });
        }
        tables.sort_by(|a, b| {
            b.estimated_reclaimable_bytes
                .cmp(&a.estimated_reclaimable_bytes)
                .then(b.total_bytes.cmp(&a.total_bytes))
        });
        let with: Vec<_> = tables
            .iter()
            .filter_map(|t| t.estimated_reclaimable_bytes)
            .collect();
        let reclaimable = (!with.is_empty()).then(|| with.iter().sum::<i64>());
        let next_step = tables
            .first()
            .map(|top| next_step(source, top, older_than_days, destination));
        Estimate {
            method: "planner_statistics",
            older_than_days,
            cutoff_utc: format_date(cutoff),
            storage_price_usd_per_gb_month: price,
            storage_price_assumed: storage_price.is_none(),
            candidate_tables: tables.len(),
            analyzed_tables: analysis.tables.len(),
            candidate_total_bytes: tables.iter().filter_map(|t| t.total_bytes).sum(),
            tables_with_estimate: with.len(),
            tables_without_estimate: tables.len() - with.len(),
            estimated_reclaimable_bytes: reclaimable,
            estimated_monthly_cost_usd: reclaimable.map(|b| monthly_cost(b, price)),
            tables,
            next_step,
        }
    }
}

/// Quote a value for POSIX shells when it is not a plain word.
fn shell(value: &str) -> String {
    if !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_./:".contains(&b))
    {
        value.to_string()
    } else {
        format!("'{}'", value.replace('\'', r"'\''"))
    }
}

fn policy_name(table: &str) -> String {
    let base: String = table
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let base = base.trim_matches('-');
    let base: String = base.chars().take(56).collect();
    if base.is_empty() {
        "archive-policy".into()
    } else {
        format!("{base}-archive")
    }
}

fn next_step(
    source: &str,
    top: &TableEstimate,
    older_than_days: u32,
    destination: Option<&str>,
) -> NextStep {
    let policy = policy_name(&top.table);
    let mut commands = Vec::new();
    let destination = match destination {
        Some(name) => name.to_string(),
        None => {
            commands.push(
                "coldctl destination add local --name archive --path ./coldctl-archive".into(),
            );
            "archive".into()
        }
    };
    commands.push(format!(
        "coldctl policy create --name {} --source {} --destination {} --schema {} --table {} --time-column {} --older-than-days {}",
        shell(&policy),
        shell(source),
        shell(&destination),
        shell(&top.schema),
        shell(&top.table),
        shell(&top.time_column),
        older_than_days
    ));
    commands.push(format!("coldctl archive plan {}", shell(&policy)));
    NextStep {
        schema: top.schema.clone(),
        table: top.table.clone(),
        time_column: top.time_column.clone(),
        commands,
    }
}

/// UTC calendar date (YYYY-MM-DD) for a Unix timestamp.
fn format_date(unix: i64) -> String {
    // Howard Hinnant's civil_from_days.
    let z = unix.div_euclid(SECONDS_PER_DAY) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

fn bytes(value: Option<i64>) -> String {
    match value {
        None => "unknown".into(),
        Some(value) if value >= 1024 * 1024 * 1024 => {
            format!("{:.1} GiB", value as f64 / (1024.0 * 1024.0 * 1024.0))
        }
        Some(value) if value >= 1024 * 1024 => {
            format!("{:.1} MiB", value as f64 / (1024.0 * 1024.0))
        }
        Some(value) if value >= 1024 => format!("{:.1} KiB", value as f64 / 1024.0),
        Some(value) => format!("{value} B"),
    }
}

fn usd(value: f64) -> String {
    if value >= 100.0 {
        format!("${value:.0}")
    } else {
        format!("${value:.2}")
    }
}

/// Unit prices keep up to four decimals (0.115, 0.023), at least two.
fn unit_price(value: f64) -> String {
    let fixed = format!("{value:.4}");
    let trimmed = fixed.trim_end_matches('0');
    let decimals = trimmed.split('.').nth(1).map_or(0, str::len);
    if decimals < 2 {
        format!("${value:.2}")
    } else {
        format!("${trimmed}")
    }
}

fn names(values: &[String]) -> String {
    if values.is_empty() {
        "none".into()
    } else {
        values
            .iter()
            .map(|s| text(s))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn plural(n: usize, word: &str) -> String {
    format!("{n} {word}{}", if n == 1 { "" } else { "s" })
}

/// Engine-specific terms; PostgreSQL wording must not leak into other engines' reports.
struct Wording {
    /// What the measured size includes.
    size: &'static str,
    /// Label for the table part of the size.
    data: &'static str,
    /// Where age estimates come from.
    statistics: &'static str,
    /// How freed space is returned to the disk.
    reclaim: &'static str,
    /// Label for leading time-range indexes.
    indexes: &'static str,
}

fn wording(engine: &str) -> Wording {
    match engine {
        "sqlserver" => Wording {
            size: "data + LOB + indexes",
            data: "Data",
            statistics: "statistics histograms",
            reclaim: "an index rebuild, DBCC SHRINKFILE or a resize",
            indexes: "Leading rowstore indexes",
        },
        "oracle" => Wording {
            size: "table + LOB + indexes",
            data: "Table/LOB",
            statistics: "optimizer statistics histograms",
            reclaim: "ALTER TABLE ... SHRINK SPACE, MOVE ONLINE or a resize",
            indexes: "Leading B-tree indexes",
        },
        "mysql" => Wording {
            size: "data + indexes",
            data: "Data",
            statistics: "index statistics",
            reclaim: "OPTIMIZE TABLE or a resize",
            indexes: "Leading B-tree indexes",
        },
        "mongodb" => Wording {
            size: "collection + indexes",
            data: "Data",
            statistics: "statistics",
            reclaim: "compact or a resize",
            indexes: "Leading indexes",
        },
        _ => Wording {
            size: "table + TOAST + indexes",
            data: "Table/TOAST",
            statistics: "planner statistics",
            reclaim: "VACUUM FULL, pg_repack or a resize",
            indexes: "Leading B-tree/BRIN indexes",
        },
    }
}

fn print_summary(w: &Wording, estimate: &Estimate) {
    println!(
        "Summary: rows older than {} days (before {} UTC)",
        estimate.older_than_days, estimate.cutoff_utc
    );
    println!(
        "  Candidate tables      {} of {} (primary key + date/timestamp column)",
        estimate.candidate_tables, estimate.analyzed_tables
    );
    println!(
        "  Candidate size        {:<12} measured ({})",
        bytes(Some(estimate.candidate_total_bytes)),
        w.size
    );
    let coverage = if estimate.tables_without_estimate == 0 {
        String::new()
    } else {
        format!(
            "; unknown for {}",
            plural(estimate.tables_without_estimate, "table")
        )
    };
    match estimate.estimated_reclaimable_bytes {
        Some(reclaimable) => println!(
            "  Older than cutoff     {:<12} estimate, from {}{}",
            bytes(Some(reclaimable)),
            w.statistics,
            coverage
        ),
        None => println!(
            "  Older than cutoff     {:<12} no table has usable {}",
            "unknown", w.statistics
        ),
    }
    let price = format!(
        "{} per GB-month{}",
        unit_price(estimate.storage_price_usd_per_gb_month),
        if estimate.storage_price_assumed {
            ", assumed; set --storage-price"
        } else {
            ""
        }
    );
    match estimate.estimated_monthly_cost_usd {
        Some(cost) => println!(
            "  Cost of old data      {:<12} estimate, at {}",
            format!("{}/month", usd(cost)),
            price
        ),
        None => println!("  Cost of old data      {:<12} at {}", "unknown", price),
    }
    println!(
        "  Excludes backups, replicas and Multi-AZ copies. Deleting rows frees space for reuse inside"
    );
    println!(
        "  the database; shrinking disk or allocated storage may need {}.",
        w.reclaim
    );
    println!();
    if estimate.tables.is_empty() {
        return;
    }
    println!("Top candidates (size measured; older share, data and cost are estimates)");
    let rows: Vec<_> = estimate
        .tables
        .iter()
        .take(10)
        .map(|t| {
            (
                text(&format!("{}.{}", t.schema, t.table)),
                text(&t.time_column),
                bytes(t.total_bytes),
                t.estimated_fraction_older
                    .map(|f| format!("~{:.0}%", f * 100.0))
                    .unwrap_or_else(|| "unknown".into()),
                t.estimated_reclaimable_bytes
                    .map(|b| format!("~{}", bytes(Some(b))))
                    .unwrap_or_else(|| "unknown".into()),
                t.estimated_monthly_cost_usd
                    .map(|c| format!("~{}/mo", usd(c)))
                    .unwrap_or_else(|| match t.unknown_reason {
                        Some(UnknownReason::NoStatistics) => format!("no {}", w.statistics),
                        Some(UnknownReason::InsufficientStatistics) => {
                            "statistics too sparse".into()
                        }
                        Some(UnknownReason::UnknownSize) => "size unknown".into(),
                        None => String::new(),
                    }),
            )
        })
        .collect();
    let w0 = rows
        .iter()
        .map(|r| r.0.chars().count())
        .max()
        .unwrap_or(0)
        .max(5);
    let w1 = rows
        .iter()
        .map(|r| r.1.chars().count())
        .max()
        .unwrap_or(0)
        .max(6);
    println!(
        "  {:<w0$}  {:<w1$}  {:>10}  {:>7}  {:<12}  COST",
        "TABLE", "COLUMN", "SIZE", "OLDER", "OLD DATA"
    );
    for r in &rows {
        println!(
            "  {:<w0$}  {:<w1$}  {:>10}  {:>7}  {:<12}  {}",
            r.0, r.1, r.2, r.3, r.4, r.5
        );
    }
    if estimate.tables.len() > rows.len() {
        println!(
            "  ... and {} more (see details below)",
            plural(estimate.tables.len() - rows.len(), "table")
        );
    }
    println!();
}

fn print_report(source: &str, w: &Wording, analysis: &Analysis, estimate: &Estimate) {
    println!("coldctl analyze: {}", text(source));
    println!(
        "Read-only. Sizes are measured. Values marked \"estimate\" come from existing {}.",
        w.statistics
    );
    println!("No rows were scanned and no data was changed.\n");
    if analysis.tables.is_empty() {
        println!(
            "No accessible tables found. Check the selected database and schema USAGE/table SELECT permissions."
        );
        return;
    }
    print_summary(w, estimate);
    println!("Table details (largest first; row counts are estimates)\n");
    for entry in &analysis.tables {
        let table = &entry.table;
        let stats = &entry.statistics;
        println!("{}.{}", text(&table.schema), text(&table.name));
        println!(
            "  Rows: {} | Total: {} | {}: {} | Indexes: {}",
            table
                .estimated_rows
                .map(|v| format!("~{v:.0}"))
                .unwrap_or_else(|| "unknown".into()),
            bytes(stats.total_bytes),
            w.data,
            bytes(stats.table_bytes),
            bytes(stats.index_bytes)
        );
        println!("  Primary key: {}", names(&table.primary_key));
        println!(
            "  Last statistics analysis: {} | Estimated changes since: {}",
            stats
                .last_analyzed_at
                .as_deref()
                .map(text)
                .unwrap_or_else(|| "unknown".into()),
            stats
                .estimated_changes_since_analyze
                .map(|n| n.to_string())
                .unwrap_or_else(|| "unknown".into())
        );
        for candidate in &entry.time_candidates {
            println!(
                "  Time candidate: {} ({}){}",
                text(&candidate.column),
                text(&candidate.data_type),
                if candidate.nullable {
                    " — nullable; a policy must account for NULLs"
                } else {
                    ""
                }
            );
            println!("    {}: {}", w.indexes, names(&candidate.range_indexes));
            if !candidate.partial_range_indexes.is_empty() {
                println!(
                    "    Partial indexes (predicate must match policy): {}",
                    names(&candidate.partial_range_indexes)
                );
            }
            if candidate.range_indexes.is_empty() {
                println!("    ! No unconditional, valid leading time-range index identified.");
            }
        }
        for finding in &entry.findings {
            println!(
                "  ! {}",
                match finding {
                    Finding::MissingPrimaryKey =>
                        "No primary key; a stable archive/resume key needs review.",
                    Finding::NoTimeColumn => "No supported date/timestamp archive column found.",
                    Finding::UnknownRowEstimate =>
                        "Row estimate unavailable; this does not mean the table is empty.",
                    Finding::PartitionedParent =>
                        "Partitioned parent: sizes/row counts are not aggregated; inspect individual partitions.",
                }
            );
        }
        println!();
    }
    match &estimate.next_step {
        Some(step) => {
            println!(
                "Next step: preview an archive of {}.{} by {} (no table rows are read or written):",
                text(&step.schema),
                text(&step.table),
                text(&step.time_column)
            );
            for command in &step.commands {
                println!("  {}", text(command));
            }
            println!(
                "Check the retention rule and column with your team first. Archiving never deletes; deletion is a separate, opt-in step."
            );
        }
        None => println!(
            "No table has both a primary key and a date/timestamp column. Run `coldctl source discover {}` to inspect columns.",
            text(&shell(source))
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coldctl_core::{
        analysis::{AgeStatistics, TableStatistics, assess},
        source::{Column, Discovery, Table},
    };
    use std::collections::BTreeMap;

    const NOW: i64 = 1_765_152_000; // 2025-12-08T00:00:00Z

    #[test]
    fn age_parsing_accepts_simple_units() {
        assert_eq!(parse_age_days("30d"), Ok(30));
        assert_eq!(parse_age_days(" 90d "), Ok(90));
        assert_eq!(parse_age_days("2w"), Ok(14));
        assert_eq!(parse_age_days("12m"), Ok(360));
        assert_eq!(parse_age_days("1y"), Ok(365));
        assert_eq!(parse_age_days("1000y"), Ok(365_000));
        for bad in [
            "",
            "d",
            "30",
            "0d",
            "-5d",
            "+5d",
            "1.5y",
            "30D",
            "30 d",
            "5h",
            "1001y",
            "99999999999d",
            "4294967295y",
        ] {
            assert!(parse_age_days(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn storage_price_must_be_a_sane_number() {
        assert_eq!(parse_storage_price("0.023"), Ok(0.023));
        assert_eq!(parse_storage_price("0"), Ok(0.0));
        for bad in ["-1", "NaN", "inf", "abc", "1001"] {
            assert!(
                parse_storage_price(bad).is_err(),
                "{bad} should be rejected"
            );
        }
    }

    #[test]
    fn prices_are_formatted_readably() {
        assert_eq!(unit_price(0.115), "$0.115");
        assert_eq!(unit_price(0.023), "$0.023");
        assert_eq!(unit_price(0.1), "$0.10");
        assert_eq!(unit_price(1.0), "$1.00");
        assert_eq!(usd(4.255), "$4.25");
        assert_eq!(usd(1234.4), "$1234");
    }

    #[test]
    fn dates_are_formatted_in_utc() {
        assert_eq!(format_date(0), "1970-01-01");
        assert_eq!(format_date(NOW), "2025-12-08");
        assert_eq!(format_date(951_782_400), "2000-02-29");
        assert_eq!(format_date(-86_400), "1969-12-31");
    }

    fn table(name: &str, columns: &[&str], pk: bool) -> Table {
        Table {
            schema: "public".into(),
            name: name.into(),
            partitioned: false,
            estimated_rows: Some(1000.0),
            columns: columns
                .iter()
                .map(|c| Column {
                    name: c.to_string(),
                    data_type: "timestamptz".into(),
                    nullable: false,
                    archive_time_candidate: true,
                })
                .collect(),
            primary_key: if pk { vec!["id".into()] } else { vec![] },
            indexes: vec![],
        }
    }

    fn analysis() -> Analysis {
        let size = |n: i64| TableStatistics {
            total_bytes: Some(n),
            ..Default::default()
        };
        let mut result = assess(
            Discovery {
                relationships: None,
                schemas: vec!["public".into()],
                tables: vec![
                    table("events", &["created_at"], true),
                    table("Order History", &["created_at"], true),
                    table("no_pk", &["created_at"], false),
                    table("no_time", &[], true),
                ],
            },
            BTreeMap::from([
                (("public".into(), "events".into()), size(40 * GB as i64)),
                (
                    ("public".into(), "Order History".into()),
                    size(10 * GB as i64),
                ),
                (("public".into(), "no_pk".into()), size(99 * GB as i64)),
                (("public".into(), "no_time".into()), size(98 * GB as i64)),
            ]),
        );
        // events: uniform from NOW-400d to NOW; 30d cutoff => 370/400 older.
        let day = SECONDS_PER_DAY as f64;
        let start = NOW as f64 - 400.0 * day;
        let bounds = (0..=100).map(|i| start + i as f64 * 4.0 * day).collect();
        for entry in &mut result.tables {
            if entry.table.name == "events" {
                entry.time_candidates[0].age_statistics = Some(AgeStatistics {
                    histogram_bounds: bounds,
                    ..Default::default()
                });
                break;
            }
        }
        result
    }

    #[test]
    fn estimate_uses_only_candidates_and_statistics() {
        let a = analysis();
        let e = Estimate::build("prod", &a, 30, None, NOW, None);
        assert_eq!(e.analyzed_tables, 4);
        assert_eq!(e.candidate_tables, 2);
        assert_eq!(e.candidate_total_bytes, 50 * GB as i64);
        assert_eq!(e.tables_with_estimate, 1);
        assert_eq!(e.tables_without_estimate, 1);
        let expected = (40.0 * GB * 370.0 / 400.0).round() as i64;
        assert_eq!(e.estimated_reclaimable_bytes, Some(expected));
        let cost = e.estimated_monthly_cost_usd.unwrap();
        assert!((cost - 37.0 * 0.115).abs() < 1e-9);
        assert!(e.storage_price_assumed);
        assert_eq!(e.cutoff_utc, "2025-11-08");
        assert_eq!(e.tables[0].table, "events");
        assert_eq!(
            e.tables[1].unknown_reason,
            Some(UnknownReason::NoStatistics)
        );
        assert_eq!(e.tables[1].estimated_reclaimable_bytes, None);

        let e = Estimate::build("prod", &a, 30, Some(0.023), NOW, None);
        assert!(!e.storage_price_assumed);
        assert!((e.estimated_monthly_cost_usd.unwrap() - 37.0 * 0.023).abs() < 1e-9);
        // Older than every histogram bound => nothing reclaimable.
        let e = Estimate::build("prod", &a, 500, None, NOW, None);
        assert_eq!(e.estimated_reclaimable_bytes, Some(0));
    }

    #[test]
    fn estimate_is_unknown_without_statistics() {
        let mut a = analysis();
        for entry in &mut a.tables {
            for c in &mut entry.time_candidates {
                c.age_statistics = None;
            }
        }
        let e = Estimate::build("prod", &a, 30, None, NOW, None);
        assert_eq!(e.estimated_reclaimable_bytes, None);
        assert_eq!(e.estimated_monthly_cost_usd, None);
        assert_eq!(e.candidate_total_bytes, 50 * GB as i64);
        // Falls back to the largest candidate for the next step.
        assert_eq!(e.next_step.unwrap().table, "events");
    }

    #[test]
    fn next_step_uses_real_policy_and_archive_syntax() {
        let a = analysis();
        let e = Estimate::build("prod", &a, 90, None, NOW, None);
        assert_eq!(
            e.next_step.unwrap().commands,
            [
                "coldctl destination add local --name archive --path ./coldctl-archive",
                "coldctl policy create --name events-archive --source prod --destination archive --schema public --table events --time-column created_at --older-than-days 90",
                "coldctl archive plan events-archive",
            ]
        );
        let top = TableEstimate {
            schema: "public".into(),
            table: "Order History".into(),
            time_column: "it's".into(),
            total_bytes: None,
            estimated_fraction_older: None,
            estimated_reclaimable_bytes: None,
            estimated_monthly_cost_usd: None,
            unknown_reason: None,
        };
        let step = next_step("prod", &top, 30, Some("s3-archive"));
        assert_eq!(step.commands.len(), 2);
        assert!(step.commands[0].contains("--name order-history-archive "));
        assert!(step.commands[0].contains("--destination s3-archive "));
        assert!(step.commands[0].contains("--table 'Order History' "));
        assert!(step.commands[0].contains(r"--time-column 'it'\''s' "));
        assert_eq!(policy_name("..."), "archive-policy");
    }

    #[test]
    fn indexed_column_with_statistics_is_preferred() {
        let make = |name: &str, indexed: bool, stats: bool| TimeCandidate {
            column: name.into(),
            data_type: "date".into(),
            nullable: false,
            range_indexes: if indexed { vec!["i".into()] } else { vec![] },
            partial_range_indexes: vec![],
            age_statistics: stats.then(|| AgeStatistics {
                histogram_bounds: vec![0.0, 1.0],
                ..Default::default()
            }),
        };
        let pick = |c: &[TimeCandidate]| pick_column(c, 0.5).unwrap().0.column.clone();
        assert_eq!(
            pick(&[
                make("a", false, false),
                make("b", true, true),
                make("c", false, true)
            ]),
            "b"
        );
        assert_eq!(pick(&[make("a", true, false), make("c", false, true)]), "c");
        assert_eq!(
            pick(&[make("a", false, false), make("b", true, false)]),
            "b"
        );
        assert_eq!(
            pick(&[make("a", false, false), make("b", false, false)]),
            "a"
        );
    }
}
