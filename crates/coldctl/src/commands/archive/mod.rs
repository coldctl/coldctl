use crate::output::{Output, bytes, text};
use clap::{Args as ClapArgs, Subcommand};
use coldctl_core::{
    archive::{
        executor,
        planner::{self, ArchivePlan},
        recovery, verifier,
    },
    paths::StatePaths,
};

#[derive(ClapArgs)]
pub struct Args {
    #[arg(long,global=true,value_enum,default_value_t=Output::Table)]
    pub output: Output,
    #[command(subcommand)]
    pub command: Command,
}
#[derive(Subcommand)]
pub enum Command {
    /// Show measured sizes, deletion attribution and optional billing observations.
    Outcomes { id: String },
    /// Reclaim within an active customer window (UTC Unix milliseconds, at most 24h).
    Reclaim {
        id: String,
        #[arg(long, required = true)]
        confirm_original_source: bool,
        #[arg(long)]
        window_start_unix_ms: u64,
        #[arg(long)]
        window_end_unix_ms: u64,
        #[arg(long, default_value_t = 5)]
        wait_timeout_seconds: u32,
        /// Bound this attempt (1-290 seconds), also limited by the window end.
        #[arg(long, default_value_t = 240)]
        max_duration_seconds: u32,
    },
    /// Acknowledge manual inspection/cleanup after an interrupted reclaim; never replays it.
    ReclaimAcknowledge {
        id: String,
        #[arg(long, required = true)]
        confirm_inspected_source: bool,
    },
    /// Record observed invoice totals in minor currency units for two completed periods.
    RecordBilling {
        id: String,
        #[arg(long)]
        currency: String,
        #[arg(long)]
        before_minor_units: u64,
        #[arg(long)]
        after_minor_units: u64,
        #[arg(long)]
        before_start_unix_ms: u64,
        #[arg(long)]
        before_end_unix_ms: u64,
        #[arg(long)]
        after_start_unix_ms: u64,
        #[arg(long)]
        after_end_unix_ms: u64,
    },
    /// Archive and verify explicit PostgreSQL/MySQL/SQL Server table policies as a group. Never deletes.
    GroupRun {
        #[arg(long, required=true, num_args=2..=32)]
        policies: Vec<String>,
        /// Select descendants from archived parent FK values instead of child retention filters.
        #[arg(long)]
        select_children: bool,
        /// Confirm all selected tables and their eligibility remain quiescent.
        #[arg(long, required = true)]
        confirm_quiescent_source: bool,
    },
    /// Reverify every member, then delete children before parents; refuse remaining references.
    GroupDelete {
        #[arg(long, required=true, num_args=2..=32)]
        jobs: Vec<String>,
        #[arg(long, required = true)]
        confirm_delete: bool,
        #[arg(long, required = true)]
        confirm_original_source: bool,
    },
    /// Compare a completed archive with retained source rows and optional gateway ID lookups. Never deletes.
    Shadow {
        /// Completed archive job ID.
        id: String,
        #[arg(long, required = true)]
        /// Confirm the original source still retains the archived records.
        confirm_original_source: bool,
        #[arg(long)]
        /// Stop after this many batches; a partial report cannot pass.
        max_batches: Option<u64>,
        /// Keys per Gateway request (1-100); defaults to 64.
        #[arg(long)]
        gateway_batch_size: Option<usize>,
        /// Stop after this duration; partial coverage cannot pass. Blocking storage I/O may finish first.
        #[arg(long)]
        max_duration_seconds: Option<u64>,
        #[arg(long, requires_all=["dataset_id","token_env"])]
        /// Gateway HTTPS origin (HTTP is allowed only on loopback).
        gateway_url: Option<String>,
        #[arg(long, requires = "gateway_url")]
        /// Gateway dataset ID containing this archive.
        dataset_id: Option<String>,
        #[arg(long, requires = "gateway_url")]
        /// Environment variable containing the gateway bearer token.
        token_env: Option<String>,
    },
    /// Show up to 100 latest durable shadow reports; interrupted runs remain running/unfinalized.
    ShadowReports {
        /// Completed archive job ID.
        id: String,
    },
    /// Delete unchanged source records only after verifying their completed archive.
    Delete {
        id: String,
        #[arg(long, required = true)]
        confirm_delete: bool,
        /// Confirm the original source, stable rows, and immutable archive files.
        #[arg(long, required = true)]
        confirm_original_source: bool,
        #[arg(long)]
        max_batches: Option<u64>,
    },
    /// Show durable source-deletion progress for an archive job.
    DeletionStatus { id: String },
    /// Validate and estimate without reading table rows or writing archive files.
    Plan { policy: String },
    /// Export eligible rows to a NEW local Parquet job directory. Never deletes source rows.
    Run {
        policy: String,
        /// Assert stable rows AND eligibility (including no backdated inserts).
        #[arg(long, value_enum)]
        source_stability: Stability,
        /// Acknowledge that a new run can duplicate previous exports.
        #[arg(long)]
        allow_repeat: bool,
        #[command(flatten)]
        execution: crate::execution::ExecutionArgs,
    },
    /// Continue an interrupted, failed, or cancelled job using its saved checkpoint.
    Resume {
        id: String,
        /// Confirm the original database and continued stability of eligible rows.
        #[arg(long)]
        confirm_original_source: bool,
        #[command(flatten)]
        execution: crate::execution::ExecutionArgs,
    },
    /// Verify a completed archive offline, without database credentials.
    Verify { id: String },
    /// Inspect a format-v2 manifest without the original state or database.
    Inspect { directory: std::path::PathBuf },
    /// Check manifest/file consistency offline; this does not prove authenticity.
    VerifyDirectory { directory: std::path::PathBuf },
    /// Verify and import a completed archive; never overwrites an existing job ID.
    Import {
        directory: std::path::PathBuf,
        /// Acknowledge that supplied files and manifest do not prove authenticity.
        #[arg(long, required = true)]
        accept_untrusted_manifest: bool,
    },
    /// List unreferenced staging candidates only; never deletes files.
    StagingList { id: String },
    /// Restore into a new dedicated target table in the same database engine; rerun to resume.
    Restore {
        id: String,
        #[arg(long)]
        target: String,
        #[arg(long)]
        schema: String,
        #[arg(long)]
        table: String,
        #[arg(long, required = true)]
        confirm_separate_target: bool,
        #[arg(long)]
        max_batches: Option<u64>,
    },
    /// Compare every committed restored value with the verified archive.
    ValidateRestore {
        id: String,
        #[arg(long)]
        target: String,
        #[arg(long)]
        schema: String,
        #[arg(long)]
        table: String,
    },
}
pub async fn run(args: Args, paths: &StatePaths) -> Result<(), Box<dyn std::error::Error>> {
    match args.command {
        Command::GroupRun {
            policies,
            select_children,
            confirm_quiescent_source: _,
        } => {
            let signals = crate::execution::Signals::install()?;
            let result = coldctl_core::archive::group::run(
                paths,
                &policies,
                select_children,
                signals.shutdown.clone(),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
        Command::GroupDelete {
            jobs,
            confirm_delete: _,
            confirm_original_source: _,
        } => {
            let signals = crate::execution::Signals::install()?;
            let result =
                coldctl_core::archive::group::delete(paths, &jobs, signals.shutdown.clone())
                    .await?;
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
        Command::Shadow {
            id,
            confirm_original_source,
            max_batches,
            gateway_batch_size,
            max_duration_seconds,
            gateway_url,
            dataset_id,
            token_env,
        } => {
            let signals = crate::execution::Signals::install()?;
            let report = coldctl_core::archive::shadow::run(
                paths,
                &id,
                coldctl_core::archive::shadow::Options {
                    confirm_original_source,
                    max_batches,
                    gateway_batch_size,
                    max_duration_seconds,
                    gateway_url,
                    dataset_id,
                    token_env,
                    shutdown: signals.shutdown.clone(),
                },
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if report.status != "passed" {
                return Err("shadow validation did not pass; source data was not deleted".into());
            }
        }
        Command::Outcomes { id } => println!(
            "{}",
            serde_json::to_string_pretty(&coldctl_core::archive::outcomes::report(paths, &id)?)?
        ),
        Command::Reclaim {
            id,
            confirm_original_source,
            window_start_unix_ms,
            window_end_unix_ms,
            wait_timeout_seconds,
            max_duration_seconds,
        } => {
            if !confirm_original_source {
                return Err("original source confirmation required".into());
            }
            let signals = crate::execution::Signals::install()?;
            let r = tokio::select! { result=coldctl_core::archive::outcomes::reclaim(
                paths,
                &id,
                coldctl_core::archive::outcomes::ReclaimOptions {
                    window_start_unix_ms,
                    window_end_unix_ms,
                    wait_timeout_seconds,
                    max_duration_seconds,
                },
            )
            => result?,
            _=async { while !signals.shutdown.requested() {tokio::time::sleep(std::time::Duration::from_millis(100)).await;} } => return Err("reclamation interrupted; inspect the source and durable outcome before retrying".into()),
            };
            println!("{}", serde_json::to_string_pretty(&r)?);
            if !matches!(r.status.as_str(), "completed" | "completed_reusable_only") {
                return Err("reclamation did not complete; inspect the durable outcome".into());
            }
        }
        Command::ReclaimAcknowledge {
            id,
            confirm_inspected_source,
        } => {
            if !confirm_inspected_source {
                return Err("source inspection confirmation required".into());
            }
            coldctl_core::archive::outcomes::acknowledge(paths, &id)?;
        }
        Command::RecordBilling {
            id,
            currency,
            before_minor_units,
            after_minor_units,
            before_start_unix_ms,
            before_end_unix_ms,
            after_start_unix_ms,
            after_end_unix_ms,
        } => {
            coldctl_core::archive::outcomes::billing(
                paths,
                &id,
                coldctl_core::archive::outcomes::Billing {
                    currency,
                    before_minor_units,
                    after_minor_units,
                    before_start_unix_ms,
                    before_end_unix_ms,
                    after_start_unix_ms,
                    after_end_unix_ms,
                },
            )?;
        }
        Command::ShadowReports { id } => println!(
            "{}",
            serde_json::to_string_pretty(&coldctl_core::archive::shadow::reports(paths, &id)?)?
        ),
        Command::Delete {
            id,
            confirm_delete,
            confirm_original_source,
            max_batches,
        } => {
            let signals = crate::execution::Signals::install()?;
            let report = coldctl_core::archive::deletion::run(
                paths,
                &id,
                coldctl_core::archive::deletion::Options {
                    confirm_delete,
                    confirm_original_source,
                    max_batches,
                    shutdown: signals.shutdown.clone(),
                },
            )
            .await?;
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print_deletion(&report);
            }
        }
        Command::DeletionStatus { id } => {
            coldctl_core::state::archive::job_show(paths, &id)?;
            let progress = coldctl_core::state::deletion::show(paths, &id)?;
            match (&progress, args.output) {
                (_, Output::Json) => println!("{}", serde_json::to_string_pretty(&progress)?),
                (Some(progress), Output::Table) => print_deletion(progress),
                (None, Output::Table) => println!("No deletion has started for job {}.", text(&id)),
            }
        }
        Command::Restore {
            id,
            target,
            schema,
            table,
            confirm_separate_target,
            max_batches,
        } => {
            let signals = crate::execution::Signals::install()?;
            eprintln!(
                "Verifying archive before restore. Restore checkpoints are committed in the target database."
            );
            let report = coldctl_core::source::restore::run(
                paths,
                &id,
                coldctl_core::source::restore::Options {
                    target,
                    schema,
                    table,
                    confirm_separate_target,
                    max_batches,
                    shutdown: signals.shutdown.clone(),
                    validate_only: false,
                    progress: Some(restore_progress()),
                },
            )
            .await?;
            print_restore(&report, args.output)?;
        }
        Command::ValidateRestore {
            id,
            target,
            schema,
            table,
        } => {
            let signals = crate::execution::Signals::install()?;
            let report = coldctl_core::source::restore::run(
                paths,
                &id,
                coldctl_core::source::restore::Options {
                    target,
                    schema,
                    table,
                    confirm_separate_target: false,
                    max_batches: None,
                    shutdown: signals.shutdown.clone(),
                    validate_only: true,
                    progress: Some(restore_progress()),
                },
            )
            .await?;
            print_restore(&report, args.output)?;
        }
        Command::Inspect { directory } => {
            let report = recovery::inspect(&directory)?;
            print_recovery(&report, args.output)?;
        }
        Command::VerifyDirectory { directory } => {
            let progress = crate::progress::Display::start();
            let report = recovery::verify_directory(&directory, progress.observer())?;
            drop(progress);
            print_recovery(&report, args.output)?;
        }
        Command::Import {
            directory,
            accept_untrusted_manifest: _,
        } => {
            let progress = crate::progress::Display::start();
            let job = recovery::import(paths, &directory, progress.observer())?;
            drop(progress);
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&job)?);
            } else {
                println!(
                    "Imported completed job {}: {} rows, {} files. Integrity checked against the supplied manifest; authenticity is not established.",
                    job.id, job.rows_processed, job.objects_created
                );
            }
        }
        Command::StagingList { id } => {
            let report = recovery::staging_candidates(paths, &id)?;
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "Dry run: {} unreferenced staging candidates. Nothing deleted. Stop all writers before any manual cleanup; this lock covers only this state directory.",
                    report.candidates.len()
                );
                for path in report.candidates {
                    println!("{}", text(&path.to_string_lossy()));
                }
            }
        }
        Command::Plan { policy } => print_plan(&planner::plan(paths, &policy).await?, args.output)?,
        Command::Verify { id } => {
            let progress = crate::progress::Display::start();
            let report = verifier::verify_with_progress(paths, &id, progress.observer())?;
            drop(progress);
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                crate::output::success(&format!(
                    "Verified {}: {} rows in {} files in {:.3} seconds.",
                    report.job_id, report.rows, report.objects, report.elapsed_seconds
                ));
                if report.integrity_basis == "supplied_manifest_not_authenticated" {
                    println!(
                        "Integrity checked against the imported manifest; authenticity is not established."
                    );
                }
            }
        }
        Command::Resume {
            id,
            confirm_original_source,
            execution,
        } => {
            let controls =
                execution.apply(coldctl_core::state::archive::job_show(paths, &id)?.execution)?;
            let signals = crate::execution::Signals::install()?;
            let progress = crate::progress::Display::start();
            let job = executor::resume_with_progress(
                paths,
                &id,
                confirm_original_source,
                controls,
                signals.shutdown.clone(),
                progress.observer(),
            )
            .await?;
            drop(progress);
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&job)?);
            } else {
                println!(
                    "Job {}: {:?}, {} rows, {} files.",
                    job.id, job.status, job.rows_processed, job.objects_created
                );
            }
        }
        Command::Run {
            policy,
            source_stability,
            allow_repeat,
            execution,
        } => {
            let controls = execution.apply(Default::default())?;
            let signals = crate::execution::Signals::install()?;
            let progress = crate::progress::Display::start();
            let job = executor::run_with_preflight_report(
                paths,
                &policy,
                executor::RunOptions {
                    source_stability: source_stability.into(),
                    allow_repeat,
                    minimum_free_bytes: controls.minimum_free_bytes,
                    execution: controls,
                    shutdown: signals.shutdown.clone(),
                    progress: progress.observer(),
                },
                |plan| {
                    // Notes were shown by `archive plan`; repeat only what needs attention.
                    let (review, notes) = split_warnings(&plan.warnings);
                    for warning in review { eprintln!("! {}", text(warning)); }
                    if !notes.is_empty() {
                        eprintln!("{} standing notes apply; see `coldctl archive plan {}`.", notes.len(), text(&plan.policy.name));
                    }
                    if let Some(safety)=&plan.safety {
                        eprintln!("Preflight: {} free ({} minimum). --source-stability {} is your assertion.", bytes(safety.available_bytes_at_preflight), bytes(safety.minimum_free_bytes), stability_flag(safety.source_stability));
                    }
                },
            )
            .await?;
            drop(progress);
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&job)?);
            } else {
                crate::output::success(&format!("Archive job {}: {:?}.", job.id, job.status));
                println!(
                    "Rows: {} | Parquet files: {} | Bytes: {}",
                    job.rows_processed, job.objects_created, job.bytes_written
                );
                println!(
                    "Archive: {}",
                    text(
                        &job.plan
                            .destination_config
                            .as_ref()
                            .map(|config| format!(
                                "{}/{}",
                                config.location().trim_end_matches('/'),
                                job.id
                            ))
                            .unwrap_or_else(|| job
                                .plan
                                .destination_path
                                .join(&job.id)
                                .to_string_lossy()
                                .into_owned())
                    )
                );
                println!("Source rows were not deleted.");
            }
        }
    }
    Ok(())
}
pub(super) fn print_plan(plan: &ArchivePlan, output: Output) -> Result<(), serde_json::Error> {
    if matches!(output, Output::Json) {
        println!("{}", serde_json::to_string_pretty(plan)?);
        return Ok(());
    }
    println!(
        "coldctl archive plan\n\nPolicy       {}\nSource       {}\nTable        {}.{}\nTime column  {}\nCutoff (UTC) {}\nPrimary key  {}\nDestination  {}\nBatch rows   {}\nEstimated rows {}\nDelete       NO",
        text(&plan.policy.name),
        text(&plan.policy.source),
        text(&plan.policy.config.schema),
        text(&plan.policy.config.table),
        text(&plan.policy.config.time_column),
        text(&plan.cutoff_utc),
        text(&plan.primary_key),
        text(
            &plan
                .destination_config
                .as_ref()
                .map(|config| config.location())
                .unwrap_or_else(|| plan.destination_path.to_string_lossy().into_owned())
        ),
        plan.policy.config.batch_size,
        plan.estimated_rows
            .map(|n| format!("~{n} (planner estimate)"))
            .unwrap_or_else(|| "unknown".into())
    );
    if let (Some(column), Some(value)) = (
        &plan.policy.config.equals_column,
        &plan.policy.config.equals_value,
    ) {
        println!("Equality     {} = {}", text(column), text(value));
    }
    let (review, notes) = split_warnings(&plan.warnings);
    if !review.is_empty() {
        println!("\nReview before running");
        for warning in review {
            println!("! {}", text(warning));
        }
    }
    if !notes.is_empty() {
        println!("\nNotes");
        for note in notes {
            println!("  - {}", text(note));
        }
    }
    println!(
        "\nNo data or archive files have been modified. Storage access is checked during run."
    );
    Ok(())
}

/// Standing caveats that hold for every export from a connector. Anything not
/// recognised here is treated as needing review, so new warnings stay prominent.
const STANDING_NOTES: [&str; 7] = [
    "Export uses per-batch snapshots",
    "Numeric/date/timestamp/UUID/JSON columns are stored losslessly",
    "Rows larger than 64 KiB",
    "Planner total cost:",
    "Estimated rows and source bytes do not predict Parquet size",
    "Endpoint and database/table OIDs cannot reliably detect",
    "Most of the table qualifies",
];

fn stability_flag(value: coldctl_core::archive::planner::SourceStability) -> &'static str {
    use coldctl_core::archive::planner::SourceStability::*;
    match value {
        ImmutableRows => "immutable-rows",
        QuiescentCopy => "quiescent-copy",
        LiveValues => "live-values",
    }
}

fn split_warnings(warnings: &[String]) -> (Vec<&String>, Vec<&String>) {
    warnings
        .iter()
        .partition(|w| !STANDING_NOTES.iter().any(|note| w.starts_with(note)))
}

fn print_deletion(report: &coldctl_core::state::deletion::Progress) {
    if report.completed {
        crate::output::success(&format!(
            "Deletion complete for job {}.",
            text(&report.job_id)
        ));
    } else {
        println!(
            "Deletion paused for job {}; run the same command to continue.",
            text(&report.job_id)
        );
    }
    println!(
        "Rows checked: {} | Deleted: {} | Left in source (changed since archive): {} | Already absent: {}",
        report.rows_processed, report.rows_deleted, report.rows_deferred, report.rows_absent
    );
    match report.archive_verification {
        Some("full_content") => {
            println!("Every archive file was re-verified before any row was deleted.")
        }
        Some("version_bound_incremental") => println!(
            "Archive files were checked against their recorded object versions before deleting."
        ),
        _ => {}
    }
    if report.rows_deferred > 0 {
        println!(
            "! {} rows no longer match the archive and were not deleted.",
            report.rows_deferred
        );
    }
    if report.rows_absent_uncertain > 0 {
        println!(
            "! {} rows may have been deleted without a commit acknowledgement; check `coldctl archive deletion-status {}`.",
            report.rows_absent_uncertain,
            text(&report.job_id)
        );
    }
    println!("Use --output json for the full report.");
}

#[cfg(test)]
mod output_tests {
    use super::split_warnings;
    #[test]
    fn standing_notes_are_separated_and_unknown_warnings_stay_prominent() {
        let warnings = vec![
            "Export uses per-batch snapshots; archive immutable cold rows.".to_string(),
            "Planner selected a sequential scan; review filter indexes.".to_string(),
            "Planner total cost: 12.00 (relative units, not seconds).".to_string(),
            "Something new from a future connector.".to_string(),
        ];
        let (review, notes) = split_warnings(&warnings);
        assert_eq!(review, vec![&warnings[1], &warnings[3]]);
        assert_eq!(notes, vec![&warnings[0], &warnings[2]]);
    }
}

#[derive(Clone, Copy, clap::ValueEnum)]
pub enum Stability {
    ImmutableRows,
    QuiescentCopy,
    LiveValues,
}
impl From<Stability> for coldctl_core::archive::planner::SourceStability {
    fn from(value: Stability) -> Self {
        match value {
            Stability::ImmutableRows => Self::ImmutableRows,
            Stability::QuiescentCopy => Self::QuiescentCopy,
            Stability::LiveValues => Self::LiveValues,
        }
    }
}

fn print_recovery(report: &recovery::Inspection, output: Output) -> Result<(), serde_json::Error> {
    if matches!(output, Output::Json) {
        println!("{}", serde_json::to_string_pretty(report)?);
    } else {
        println!(
            "Archive {} | format {} | {} rows | {} files | {} bytes | verified: {}",
            report.job_id,
            report.format_version,
            report.rows,
            report.objects,
            report.bytes,
            report.verified
        );
        println!("Directory: {}", text(&report.directory.to_string_lossy()));
        println!(
            "Supplied manifest: consistency checks cannot prove authenticity. Inspect alone does not verify batch files."
        );
    }
    Ok(())
}

fn print_restore(
    report: &coldctl_core::source::restore::Report,
    output: Output,
) -> Result<(), serde_json::Error> {
    if matches!(output, Output::Json) {
        println!("{}", serde_json::to_string_pretty(report)?);
    } else {
        println!(
            "Restore {}: {} rows, {} batches; values validated: {}. Integrity basis: {}",
            report.status,
            report.rows,
            report.batches,
            report.values_validated,
            report.integrity_basis
        );
    }
    Ok(())
}

fn restore_progress() -> coldctl_core::source::restore::Observer {
    let started = std::time::Instant::now();
    std::sync::Arc::new(move |stage, rows, batches| {
        eprintln!(
            "Restore {stage}: {rows} rows, {batches} batches | {:.1}s elapsed",
            started.elapsed().as_secs_f64()
        );
    })
}
