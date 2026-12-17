//! Metadata-based archival assessment. No retention rules or deletion eligibility are inferred.
use crate::source::{Discovery, Table};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct TableStatistics {
    /// Physical storage includes TOAST and indexes, not predicted archive size.
    pub total_bytes: Option<i64>,
    pub table_bytes: Option<i64>,
    pub index_bytes: Option<i64>,
    pub last_analyzed_at: Option<String>,
    pub estimated_changes_since_analyze: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TimeCandidate {
    pub column: String,
    pub data_type: String,
    pub nullable: bool,
    /// Valid, non-partial B-tree/BRIN indexes with this column first.
    pub range_indexes: Vec<String>,
    /// These require checking the index predicate against a future policy.
    pub partial_range_indexes: Vec<String>,
    /// Planner statistics (pg_stats) for this column, when the connector can read them.
    /// Absent for connectors or columns without statistics; never computed by scanning rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_statistics: Option<AgeStatistics>,
}

/// Existing planner statistics for a time column, as Unix epoch seconds (UTC).
/// Values for `-infinity`/`infinity` are clamped to very large negative/positive numbers.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AgeStatistics {
    /// Fraction of rows whose value is NULL.
    pub null_fraction: f64,
    /// Equal-population histogram bounds, ascending. Excludes most-common values.
    #[serde(default)]
    pub histogram_bounds: Vec<f64>,
    /// Most-common values and their row fractions (same length).
    #[serde(default)]
    pub most_common_values: Vec<f64>,
    #[serde(default)]
    pub most_common_frequencies: Vec<f64>,
}

impl AgeStatistics {
    /// Convert histogram steps into the planner model coldctl estimates with. Each step
    /// is (upper key as Unix seconds, or None for NULLs; rows strictly between this key
    /// and the previous one; rows equal to the key). Equal rows become most-common
    /// values; range rows, spread evenly between adjacent keys, become an
    /// equal-population histogram. SQL Server and Oracle histograms both reduce to this.
    pub fn from_steps(steps: &[(Option<f64>, f64, f64)]) -> Option<Self> {
        const BUCKETS: usize = 100;
        let ok = |v: f64| v.is_finite() && v >= 0.0;
        if steps
            .iter()
            .any(|(k, r, e)| !ok(*r) || !ok(*e) || k.is_some_and(|k| !k.is_finite()))
        {
            return None;
        }
        let total: f64 = steps.iter().map(|(_, r, e)| r + e).sum();
        if total <= 0.0 {
            return None;
        }
        let mut null_rows = 0.0;
        let mut values = Vec::new();
        let mut frequencies = Vec::new();
        // Segments (low, high, rows) holding RANGE_ROWS strictly between two keys.
        let mut segments = Vec::new();
        let mut previous: Option<f64> = None;
        for &(key, range, equal) in steps {
            let Some(key) = key else {
                null_rows += range + equal;
                continue;
            };
            if previous.is_some_and(|p| key < p) {
                return None;
            }
            match previous {
                Some(low) if range > 0.0 => segments.push((low, key, range)),
                // No lower bound: count the rows at the key itself.
                None if range > 0.0 => {
                    values.push(key);
                    frequencies.push(range / total);
                }
                _ => {}
            }
            if equal > 0.0 {
                values.push(key);
                frequencies.push(equal / total);
            }
            previous = Some(key);
        }
        let in_ranges: f64 = segments.iter().map(|s| s.2).sum();
        let mut bounds = Vec::new();
        if in_ranges > 0.0 {
            bounds.push(segments[0].0);
            let (mut i, mut before) = (0, 0.0);
            for q in 1..BUCKETS {
                let target = in_ranges * q as f64 / BUCKETS as f64;
                while i + 1 < segments.len() && before + segments[i].2 < target {
                    before += segments[i].2;
                    i += 1;
                }
                let (low, high, rows) = segments[i];
                let within = ((target - before) / rows).clamp(0.0, 1.0);
                bounds.push(low + (high - low) * within);
            }
            bounds.push(segments[segments.len() - 1].1);
        }
        Some(Self {
            null_fraction: null_rows / total,
            histogram_bounds: bounds,
            most_common_values: values,
            most_common_frequencies: frequencies,
        })
    }
}

impl AgeStatistics {
    /// Estimated fraction (0..=1) of all rows with a value strictly before `cutoff`
    /// (Unix epoch seconds), using the same model as the PostgreSQL planner.
    /// Returns `None` when the statistics cannot support an estimate.
    pub fn fraction_older_than(&self, cutoff: f64) -> Option<f64> {
        let finite = |v: &f64| v.is_finite();
        if !cutoff.is_finite()
            || !(0.0..=1.0).contains(&self.null_fraction)
            || self.most_common_values.len() != self.most_common_frequencies.len()
            || !self.histogram_bounds.iter().all(finite)
            || !self.most_common_values.iter().all(finite)
            || !self
                .most_common_frequencies
                .iter()
                .all(|f| f.is_finite() && *f >= 0.0)
            || self.histogram_bounds.windows(2).any(|w| w[0] > w[1])
        {
            return None;
        }
        let mcv_total: f64 = self.most_common_frequencies.iter().sum();
        let mcv_older: f64 = self
            .most_common_values
            .iter()
            .zip(&self.most_common_frequencies)
            .filter(|(value, _)| **value < cutoff)
            .map(|(_, frequency)| frequency)
            .sum();
        let remainder = (1.0 - self.null_fraction - mcv_total).max(0.0);
        let bounds = &self.histogram_bounds;
        let histogram_older = if bounds.len() >= 2 {
            let buckets = (bounds.len() - 1) as f64;
            if cutoff <= bounds[0] {
                0.0
            } else if cutoff >= bounds[bounds.len() - 1] {
                1.0
            } else {
                // First bucket whose upper bound is above the cutoff.
                let i = bounds.partition_point(|b| *b <= cutoff) - 1;
                let (low, high) = (bounds[i], bounds[i + 1]);
                let within = if high > low {
                    ((cutoff - low) / (high - low)).clamp(0.0, 1.0)
                } else {
                    0.5
                };
                (i as f64 + within) / buckets
            }
        } else if remainder <= 0.01 {
            // Most-common values describe (almost) every non-NULL row.
            0.0
        } else {
            return None;
        };
        Some((mcv_older + remainder * histogram_older).clamp(0.0, 1.0))
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Finding {
    MissingPrimaryKey,
    NoTimeColumn,
    UnknownRowEstimate,
    PartitionedParent,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AnalyzedTable {
    pub table: Table,
    pub statistics: TableStatistics,
    pub time_candidates: Vec<TimeCandidate>,
    pub findings: Vec<Finding>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Analysis {
    pub schemas: Vec<String>,
    pub tables: Vec<AnalyzedTable>,
    pub method: String,
    pub timestamp_ranges: String,
}

pub fn assess(
    discovery: Discovery,
    mut statistics: BTreeMap<(String, String), TableStatistics>,
) -> Analysis {
    let mut tables: Vec<_> = discovery
        .tables
        .into_iter()
        .map(|table| {
            let statistics = statistics
                .remove(&(table.schema.clone(), table.name.clone()))
                .unwrap_or_default();
            let time_candidates: Vec<_> = table
                .columns
                .iter()
                .filter(|c| c.archive_time_candidate)
                .map(|column| {
                    let mut range_indexes = Vec::new();
                    let mut partial_range_indexes = Vec::new();
                    for index in &table.indexes {
                        if index.valid
                            && !index.has_expressions
                            && matches!(index.method.as_str(), "btree" | "brin")
                            && index.columns.first() == Some(&column.name)
                        {
                            if index.partial {
                                partial_range_indexes.push(index.name.clone());
                            } else {
                                range_indexes.push(index.name.clone());
                            }
                        }
                    }
                    TimeCandidate {
                        column: column.name.clone(),
                        data_type: column.data_type.clone(),
                        nullable: column.nullable,
                        range_indexes,
                        partial_range_indexes,
                        age_statistics: None,
                    }
                })
                .collect();
            let mut findings = Vec::new();
            if table.primary_key.is_empty() {
                findings.push(Finding::MissingPrimaryKey);
            }
            if time_candidates.is_empty() {
                findings.push(Finding::NoTimeColumn);
            }
            if table.estimated_rows.is_none() {
                findings.push(Finding::UnknownRowEstimate);
            }
            if table.partitioned {
                findings.push(Finding::PartitionedParent);
            }
            AnalyzedTable {
                table,
                statistics,
                time_candidates,
                findings,
            }
        })
        .collect();
    tables.sort_by(|a, b| {
        b.statistics
            .total_bytes
            .cmp(&a.statistics.total_bytes)
            .then_with(|| a.table.schema.cmp(&b.table.schema))
            .then_with(|| a.table.name.cmp(&b.table.name))
    });
    Analysis {
        schemas: discovery.schemas,
        tables,
        method: "metadata_only".into(),
        timestamp_ranges: "not_measured".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{Column, Index};

    fn table(name: &str) -> Table {
        Table {
            schema: "public".into(),
            name: name.into(),
            partitioned: false,
            estimated_rows: None,
            columns: vec![],
            primary_key: vec![],
            indexes: vec![],
        }
    }
    fn index(name: &str, method: &str, columns: &[&str]) -> Index {
        Index {
            name: name.into(),
            method: method.into(),
            unique: false,
            primary: false,
            valid: true,
            columns: columns.iter().map(|s| s.to_string()).collect(),
            included_columns: vec![],
            has_expressions: false,
            partial: false,
        }
    }

    #[test]
    fn sorts_known_sizes_first_and_distinguishes_zero_from_unknown() {
        let mut empty = table("empty");
        empty.estimated_rows = Some(0.0);
        let mut parent = table("parent");
        parent.partitioned = true;
        let discovery = Discovery {
            relationships: None,
            schemas: vec!["public".into()],
            tables: vec![parent, empty, table("big")],
        };
        let stats = BTreeMap::from([
            (
                ("public".into(), "empty".into()),
                TableStatistics {
                    total_bytes: Some(0),
                    ..Default::default()
                },
            ),
            (
                ("public".into(), "big".into()),
                TableStatistics {
                    total_bytes: Some(8192),
                    ..Default::default()
                },
            ),
        ]);
        let result = assess(discovery, stats);
        assert_eq!(
            result
                .tables
                .iter()
                .map(|t| t.table.name.as_str())
                .collect::<Vec<_>>(),
            ["big", "empty", "parent"]
        );
        assert!(
            !result.tables[1]
                .findings
                .contains(&Finding::UnknownRowEstimate)
        );
        assert!(
            result.tables[2]
                .findings
                .contains(&Finding::PartitionedParent)
        );
        assert!(
            result.tables[2]
                .findings
                .contains(&Finding::MissingPrimaryKey)
        );
        assert!(result.tables[2].findings.contains(&Finding::NoTimeColumn));
    }

    #[test]
    fn range_indexes_require_valid_leading_keys_and_partial_indexes_are_separate() {
        let mut t = table("orders");
        t.primary_key = vec!["id".into()];
        t.columns.push(Column {
            name: "created_at".into(),
            data_type: "timestamptz".into(),
            nullable: true,
            archive_time_candidate: true,
        });
        let mut partial = index("partial", "btree", &["created_at"]);
        partial.partial = true;
        let mut invalid = index("invalid", "btree", &["created_at"]);
        invalid.valid = false;
        let mut expression = index("expr", "btree", &["created_at"]);
        expression.has_expressions = true;
        let mut included = index("include", "btree", &["id"]);
        included.included_columns = vec!["created_at".into()];
        t.indexes = vec![
            index("time", "btree", &["created_at", "id"]),
            index("brin", "brin", &["created_at"]),
            index("nonleading", "btree", &["id", "created_at"]),
            index("hash", "hash", &["created_at"]),
            partial,
            invalid,
            expression,
            included,
        ];
        let result = assess(
            Discovery {
                relationships: None,
                schemas: vec![],
                tables: vec![t],
            },
            BTreeMap::new(),
        );
        let candidate = &result.tables[0].time_candidates[0];
        assert_eq!(candidate.range_indexes, ["time", "brin"]);
        assert_eq!(candidate.partial_range_indexes, ["partial"]);
        assert!(candidate.nullable);
        assert!(
            !result.tables[0]
                .findings
                .contains(&Finding::MissingPrimaryKey)
        );
    }

    fn stats(bounds: &[f64], mcv: &[(f64, f64)], nulls: f64) -> AgeStatistics {
        AgeStatistics {
            null_fraction: nulls,
            histogram_bounds: bounds.to_vec(),
            most_common_values: mcv.iter().map(|v| v.0).collect(),
            most_common_frequencies: mcv.iter().map(|v| v.1).collect(),
        }
    }

    #[test]
    fn histogram_fraction_interpolates_within_equal_population_buckets() {
        let s = stats(&[0.0, 10.0, 20.0, 40.0, 80.0], &[], 0.0);
        assert_eq!(s.fraction_older_than(-5.0), Some(0.0));
        assert_eq!(s.fraction_older_than(0.0), Some(0.0));
        assert_eq!(s.fraction_older_than(10.0), Some(0.25));
        assert_eq!(s.fraction_older_than(30.0), Some(0.625));
        assert_eq!(s.fraction_older_than(80.0), Some(1.0));
        assert_eq!(s.fraction_older_than(1e9), Some(1.0));
    }

    #[test]
    fn nulls_and_most_common_values_are_weighted() {
        // 10% NULL (never archived), 20% on one old value, 70% in the histogram.
        let s = stats(&[100.0, 200.0, 300.0], &[(50.0, 0.2)], 0.1);
        let f = s.fraction_older_than(200.0).unwrap();
        assert!((f - (0.2 + 0.7 * 0.5)).abs() < 1e-12);
        let f = s.fraction_older_than(10.0).unwrap();
        assert!(f.abs() < 1e-12);
        // Only most-common values, covering every non-NULL row (typical for dates).
        let s = stats(&[], &[(1.0, 0.5), (2.0, 0.3), (3.0, 0.2)], 0.0);
        assert!((s.fraction_older_than(2.5).unwrap() - 0.8).abs() < 1e-12);
    }

    #[test]
    fn insufficient_or_inconsistent_statistics_are_unknown() {
        assert_eq!(stats(&[], &[], 0.0).fraction_older_than(1.0), None);
        assert_eq!(
            stats(&[], &[(1.0, 0.5)], 0.0).fraction_older_than(2.0),
            None
        );
        assert_eq!(stats(&[5.0, 1.0], &[], 0.0).fraction_older_than(2.0), None);
        assert_eq!(stats(&[1.0, 5.0], &[], 1.5).fraction_older_than(2.0), None);
        let mut s = stats(&[1.0, 5.0], &[(1.0, 0.1)], 0.0);
        s.most_common_frequencies.clear();
        assert_eq!(s.fraction_older_than(2.0), None);
        assert_eq!(
            stats(&[1.0, 5.0], &[], 0.0).fraction_older_than(f64::NAN),
            None
        );
    }

    #[test]
    fn age_statistics_are_optional_on_the_wire() {
        let candidate: TimeCandidate = serde_json::from_str(
            r#"{"column":"c","data_type":"date","nullable":false,"range_indexes":[],"partial_range_indexes":[]}"#,
        )
        .unwrap();
        assert!(candidate.age_statistics.is_none());
        assert!(
            !serde_json::to_string(&candidate)
                .unwrap()
                .contains("age_statistics")
        );
    }

    #[test]
    fn empty_database_has_an_explicit_metadata_only_report() {
        let result = assess(
            Discovery {
                relationships: None,
                schemas: vec!["public".into()],
                tables: vec![],
            },
            BTreeMap::new(),
        );
        assert!(result.tables.is_empty());
        assert_eq!(result.method, "metadata_only");
        assert_eq!(result.timestamp_ranges, "not_measured");
    }
}
