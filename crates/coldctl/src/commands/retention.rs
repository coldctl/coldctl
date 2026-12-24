use crate::output::{Output, success, text};
use clap::{Args as ClapArgs, Subcommand, ValueEnum};
use coldctl_core::{
    paths::StatePaths,
    retention::{self, HoldChange, HoldScope},
};

#[derive(ClapArgs)]
pub struct Args {
    #[arg(long, global = true, value_enum, default_value_t = Output::Table)]
    pub output: Output,
    #[command(subcommand)]
    pub command: Command,
}
#[derive(Subcommand)]
pub enum Command {
    /// Show each archive job's retain-until date, holds and disposal state.
    Status,
    /// Legal holds: an active hold blocks disposal of every job it covers.
    #[command(subcommand)]
    Hold(Hold),
    /// Permanently remove archives past their retain-until date. Without
    /// --confirm, only lists what would be removed.
    Dispose {
        /// Only this job.
        #[arg(long)]
        job: Option<String>,
        /// Remove the archives. This cannot be undone.
        #[arg(long)]
        confirm: bool,
    },
}
#[derive(Clone, Copy, ValueEnum)]
pub enum Scope {
    Policy,
    Job,
}
#[derive(Subcommand)]
pub enum Hold {
    /// Place a hold on every job of a policy, or on one job.
    Create {
        name: String,
        #[arg(long, conflicts_with = "job", required_unless_present = "job")]
        policy: Option<String>,
        #[arg(long)]
        job: Option<String>,
        #[arg(long)]
        reason: String,
    },
    /// Release an active hold. Its history is kept.
    Release {
        name: String,
        #[arg(long)]
        reason: String,
    },
    List {
        /// Include released holds.
        #[arg(long)]
        all: bool,
    },
}

fn report_change(change: &HoldChange, verb: &str, output: Output) -> Result<(), serde_json::Error> {
    if matches!(output, Output::Json) {
        println!("{}", serde_json::to_string_pretty(change)?);
        return Ok(());
    }
    success(&format!(
        "Hold '{}' {verb} ({} {}).",
        text(&change.hold.name),
        text(&change.hold.scope),
        text(&change.hold.target)
    ));
    if change.objects_changed > 0 {
        println!(
            "Storage legal hold changed on {} objects.",
            change.objects_changed
        );
    }
    for failure in &change.storage_failures {
        crate::output::error(&format!(
            "storage legal hold not changed for job {}; the hold is recorded and still blocks disposal",
            text(failure)
        ));
    }
    Ok(())
}

pub fn run(args: Args, paths: &StatePaths) -> Result<(), Box<dyn std::error::Error>> {
    match args.command {
        Command::Status => {
            let jobs = retention::status(paths)?;
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&jobs)?);
                return Ok(());
            }
            println!(
                "{:<38} {:<20} {:<12} {:<21} Holds / reason",
                "Job", "Policy", "State", "Retain until"
            );
            for job in jobs {
                let state = serde_json::to_value(job.state)?;
                let detail = if job.holds.is_empty() {
                    job.reason
                        .or(job.disposed_at.map(|at| format!("disposed {at}")))
                        .unwrap_or_default()
                } else {
                    job.holds.join(", ")
                };
                println!(
                    "{:<38} {:<20} {:<12} {:<21} {}",
                    text(&job.job_id),
                    text(&job.policy),
                    state.as_str().unwrap_or_default(),
                    job.retain_until.as_deref().unwrap_or("never"),
                    text(&detail)
                );
            }
        }
        Command::Hold(Hold::Create {
            name,
            policy,
            job,
            reason,
        }) => {
            let (scope, target) = match (policy, job) {
                (Some(policy), None) => (HoldScope::Policy, policy),
                (None, Some(job)) => (HoldScope::Job, job),
                _ => return Err("give exactly one of --policy or --job".into()),
            };
            let change = retention::hold_create(paths, &name, scope, &target, &reason)?;
            report_change(&change, "placed", args.output)?;
        }
        Command::Hold(Hold::Release { name, reason }) => {
            let change = retention::hold_release(paths, &name, &reason)?;
            report_change(&change, "released", args.output)?;
        }
        Command::Hold(Hold::List { all }) => {
            let holds = retention::hold_list(paths, all)?;
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&holds)?);
                return Ok(());
            }
            for hold in holds {
                println!(
                    "{}  {} {}  by {} at {}  {}{}",
                    text(&hold.name),
                    text(&hold.scope),
                    text(&hold.target),
                    text(&hold.created_by),
                    text(&hold.created_at),
                    text(&hold.reason),
                    hold.released_at
                        .map(|at| format!(
                            "  [released {} by {}]",
                            text(&at),
                            text(hold.released_by.as_deref().unwrap_or(""))
                        ))
                        .unwrap_or_default()
                );
            }
        }
        Command::Dispose { job, confirm } => {
            let results = retention::dispose(paths, job.as_deref(), confirm)?;
            if matches!(args.output, Output::Json) {
                println!("{}", serde_json::to_string_pretty(&results)?);
                return Ok(());
            }
            if results.is_empty() {
                println!("No archives are due for disposal.");
            }
            for result in &results {
                println!(
                    "{} {} (policy {}, retained until {}, {} objects){}",
                    if result.disposed { "Disposed" } else { "Due" },
                    text(&result.job_id),
                    text(&result.policy),
                    text(&result.retain_until),
                    result.objects,
                    if result.disposed {
                        format!(", record {}", text(&result.record_key))
                    } else {
                        String::new()
                    }
                );
            }
            if !confirm && !results.is_empty() {
                println!(
                    "Nothing was removed. Rerun with --confirm to dispose these archives permanently."
                );
            }
        }
    }
    Ok(())
}
