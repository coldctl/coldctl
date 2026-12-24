//! Archive retention, legal holds and disposal (roadmap R2).
//!
//! A policy with `keep_archive_days` gives each job a fixed retain-until date:
//! its cutoff plus that many days. The cutoff is at or after every archived
//! row's time value, so no row is disposed before its own period ends.
//! Disposal is explicit (`coldctl retention dispose --confirm`), resumable,
//! blocked by any active legal hold, and leaves a signed record in storage.
pub(crate) mod time;

use crate::{
    archive::{checkpoint as journal, manifest_signing, planner::ArchivePlan},
    destination::{ArchiveDestination, StoredObject},
    error::Error,
    paths::StatePaths,
    state::{
        archive::{self as store, Job, JobStatus},
        database::sql_error,
    },
};
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;

/// Retain-until for a job's plan: `None` when its policy keeps archives forever.
pub fn retain_until(plan: &ArchivePlan) -> Result<Option<i64>, Error> {
    let Some(days) = plan.policy.config.keep_archive_days else {
        return Ok(None);
    };
    let cutoff = time::parse_instant(&plan.cutoff_utc).ok_or_else(|| {
        Error::Retention(format!(
            "cannot read the job cutoff {:?}, so its retention date is unknown",
            printable(&plan.cutoff_utc)
        ))
    })?;
    time::add_days(cutoff, days)
        .map(Some)
        .ok_or_else(|| Error::Retention("retention date out of range".into()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldScope {
    Policy,
    Job,
}
impl HoldScope {
    fn as_str(self) -> &'static str {
        match self {
            Self::Policy => "policy",
            Self::Job => "job",
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Hold {
    pub name: String,
    pub scope: String,
    pub target: String,
    pub reason: String,
    pub created_at: String,
    pub created_by: String,
    pub released_at: Option<String>,
    pub released_by: Option<String>,
    pub release_reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct HoldChange {
    pub hold: Hold,
    /// Objects whose storage legal hold was set or cleared.
    pub objects_changed: usize,
    /// Jobs whose storage legal hold could not be changed. State already
    /// records the hold, and disposal honours it either way.
    pub storage_failures: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// The policy has no `keep_archive_days`.
    KeptForever,
    /// Inside its retention period.
    Retained,
    /// Past its date but covered by an active legal hold.
    Held,
    /// Past its date but something else stops disposal; see `reason`.
    Blocked,
    /// Will be disposed by `retention dispose --confirm`.
    Expired,
    /// Disposal started and did not finish; `dispose --confirm` resumes it.
    Disposing,
    Disposed,
}

#[derive(Debug, Serialize)]
pub struct JobRetention {
    pub job_id: String,
    pub policy: String,
    pub state: State,
    pub retain_until: Option<String>,
    pub holds: Vec<String>,
    pub reason: Option<String>,
    pub disposed_at: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Disposal {
    pub job_id: String,
    pub policy: String,
    pub retain_until: String,
    pub objects: usize,
    pub record_key: String,
    /// False for a dry run.
    pub disposed: bool,
}

fn printable(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).take(80).collect()
}
fn actor() -> String {
    let user = std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_default();
    let user = printable(&user);
    if user.is_empty() {
        "unknown".into()
    } else {
        user
    }
}
fn open(paths: &StatePaths, write: bool) -> Result<Connection, Error> {
    let conn = store::open(paths, write)?;
    if crate::state::schema_version(&conn)? < 23 {
        return Err(Error::Archive(
            "retention needs a state upgrade; run `coldctl init`",
        ));
    }
    Ok(conn)
}
fn event(
    conn: &Connection,
    action: &str,
    subject: &str,
    detail: serde_json::Value,
) -> Result<(), Error> {
    conn.execute(
        "INSERT INTO retention_events(actor,action,subject,detail_json) VALUES(?1,?2,?3,?4)",
        (actor(), action, subject, detail.to_string()),
    )
    .map_err(sql_error)?;
    Ok(())
}
fn validate_text(value: &str, max: usize, what: &'static str) -> Result<(), Error> {
    if value.trim().is_empty() || value.len() > max || value.chars().any(char::is_control) {
        return Err(Error::Retention(format!(
            "{what} must be 1–{max} bytes without control characters"
        )));
    }
    Ok(())
}

const HOLD_COLUMNS: &str =
    "name,scope,target,reason,created_at,created_by,released_at,released_by,release_reason";
fn hold_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Hold> {
    Ok(Hold {
        name: r.get(0)?,
        scope: r.get(1)?,
        target: r.get(2)?,
        reason: r.get(3)?,
        created_at: r.get(4)?,
        created_by: r.get(5)?,
        released_at: r.get(6)?,
        released_by: r.get(7)?,
        release_reason: r.get(8)?,
    })
}

/// Names of the active holds that cover a job.
fn active_holds(conn: &Connection, job: &Job) -> Result<Vec<String>, Error> {
    let mut stmt = conn
        .prepare("SELECT name FROM retention_holds WHERE released_at IS NULL AND ((scope='job' AND target=?1) OR (scope='policy' AND target=?2)) ORDER BY name")
        .map_err(sql_error)?;
    stmt.query_map((&job.id, &job.policy_name), |r| r.get(0))
        .map_err(sql_error)?
        .collect::<Result<_, _>>()
        .map_err(sql_error)
}

/// Whether any active hold covers the job. Used when writing new objects.
pub(crate) fn held(paths: &StatePaths, job: &Job) -> Result<bool, Error> {
    let conn = store::open(paths, false)?;
    if crate::state::schema_version(&conn)? < 23 {
        return Ok(false);
    }
    Ok(!active_holds(&conn, job)?.is_empty())
}

/// Every recorded object of a job: batches in order, then the manifest.
fn receipts(paths: &StatePaths, job: &Job) -> Result<Vec<StoredObject>, Error> {
    let checkpoint = journal::load(paths, &job.id)?;
    let mut objects = Vec::new();
    for sequence in 1..=job.objects_created {
        let (entry, committed) = journal::entry(paths, &job.id, sequence)?
            .ok_or(Error::Archive("missing batch checkpoint"))?;
        if !committed {
            return Err(Error::Archive("uncommitted batch checkpoint"));
        }
        objects.push(entry.batch.object);
    }
    if let Some(manifest) = checkpoint.manifest {
        objects.push(manifest);
    }
    Ok(objects)
}

/// Set or clear storage legal holds on a job's objects. Ok(None) when its
/// destination does not manage Object Lock.
fn apply_storage_hold(paths: &StatePaths, job: &Job, on: bool) -> Result<Option<usize>, Error> {
    let locked = !job.imported
        && job
            .plan
            .destination_config
            .as_ref()
            .is_some_and(|c| c.object_lock().is_some());
    if !locked {
        return Ok(None);
    }
    let destination = crate::destination::for_job(job)?;
    let mut changed = 0;
    for object in receipts(paths, job)? {
        if destination.set_legal_hold(&object, on)? {
            changed += 1;
        }
    }
    Ok(Some(changed))
}

fn covered_jobs(paths: &StatePaths, scope: HoldScope, target: &str) -> Result<Vec<Job>, Error> {
    Ok(store::job_list(paths)?
        .into_iter()
        .filter(|job| match scope {
            HoldScope::Job => job.id == target,
            HoldScope::Policy => job.policy_name == target,
        })
        .collect())
}

pub fn hold_create(
    paths: &StatePaths,
    name: &str,
    scope: HoldScope,
    target: &str,
    reason: &str,
) -> Result<HoldChange, Error> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::Retention(
            "hold name must contain 1–64 ASCII letters, digits, hyphens, or underscores".into(),
        ));
    }
    validate_text(reason, 1000, "reason")?;
    match scope {
        HoldScope::Job => {
            store::job_show(paths, target)?;
        }
        HoldScope::Policy => {
            if store::policy_show(paths, target).is_err()
                && covered_jobs(paths, scope, target)?.is_empty()
            {
                return Err(Error::Retention(format!(
                    "no policy or archived job uses the policy name {:?}",
                    printable(target)
                )));
            }
        }
    }
    let mut conn = open(paths, true)?;
    let tx = conn.transaction().map_err(sql_error)?;
    let inserted = tx
        .execute(
            "INSERT INTO retention_holds(id,name,scope,target,reason,created_at,created_by) SELECT ?1,?2,?3,?4,?5,strftime('%Y-%m-%dT%H:%M:%fZ','now'),?6 WHERE NOT EXISTS (SELECT 1 FROM retention_holds WHERE name=?2 AND released_at IS NULL)",
            (uuid::Uuid::new_v4().to_string(), name, scope.as_str(), target, reason, actor()),
        )
        .map_err(sql_error)?;
    if inserted == 0 {
        return Err(Error::Retention(format!(
            "an active hold named {name:?} already exists"
        )));
    }
    event(
        &tx,
        "hold_created",
        name,
        serde_json::json!({"scope":scope.as_str(),"target":target,"reason":reason}),
    )?;
    tx.commit().map_err(sql_error)?;
    let mut change = HoldChange {
        hold: hold_show(paths, name)?,
        objects_changed: 0,
        storage_failures: vec![],
    };
    for job in covered_jobs(paths, scope, target)? {
        match apply_storage_hold(paths, &job, true) {
            Ok(n) => change.objects_changed += n.unwrap_or(0),
            Err(error) => change.storage_failures.push(format!("{}: {error}", job.id)),
        }
    }
    Ok(change)
}

pub fn hold_release(paths: &StatePaths, name: &str, reason: &str) -> Result<HoldChange, Error> {
    validate_text(reason, 1000, "reason")?;
    let mut conn = open(paths, true)?;
    let tx = conn.transaction().map_err(sql_error)?;
    let changed = tx
        .execute(
            "UPDATE retention_holds SET released_at=strftime('%Y-%m-%dT%H:%M:%fZ','now'),released_by=?2,release_reason=?3 WHERE name=?1 AND released_at IS NULL",
            (name, actor(), reason),
        )
        .map_err(sql_error)?;
    if changed == 0 {
        return Err(Error::Retention(format!("no active hold named {name:?}")));
    }
    event(
        &tx,
        "hold_released",
        name,
        serde_json::json!({"reason":reason}),
    )?;
    tx.commit().map_err(sql_error)?;
    let released = hold_history(paths, name)?
        .pop()
        .ok_or(Error::Archive("released hold missing"))?;
    let scope = if released.scope == "job" {
        HoldScope::Job
    } else {
        HoldScope::Policy
    };
    let mut change = HoldChange {
        objects_changed: 0,
        storage_failures: vec![],
        hold: released,
    };
    let conn = open(paths, false)?;
    for job in covered_jobs(paths, scope, &change.hold.target)? {
        // Another hold still covering the job keeps its storage hold in place.
        if !active_holds(&conn, &job)?.is_empty() {
            continue;
        }
        match apply_storage_hold(paths, &job, false) {
            Ok(n) => change.objects_changed += n.unwrap_or(0),
            Err(error) => change.storage_failures.push(format!("{}: {error}", job.id)),
        }
    }
    Ok(change)
}

fn hold_show(paths: &StatePaths, name: &str) -> Result<Hold, Error> {
    open(paths, false)?
        .query_row(
            &format!(
                "SELECT {HOLD_COLUMNS} FROM retention_holds WHERE name=?1 AND released_at IS NULL"
            ),
            [name],
            hold_row,
        )
        .optional()
        .map_err(sql_error)?
        .ok_or_else(|| Error::Retention(format!("no active hold named {name:?}")))
}
fn hold_history(paths: &StatePaths, name: &str) -> Result<Vec<Hold>, Error> {
    let conn = open(paths, false)?;
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {HOLD_COLUMNS} FROM retention_holds WHERE name=?1 ORDER BY created_at, rowid"
        ))
        .map_err(sql_error)?;
    stmt.query_map([name], hold_row)
        .map_err(sql_error)?
        .collect::<Result<_, _>>()
        .map_err(sql_error)
}

pub fn hold_list(paths: &StatePaths, include_released: bool) -> Result<Vec<Hold>, Error> {
    let conn = open(paths, false)?;
    let filter = if include_released {
        ""
    } else {
        "WHERE released_at IS NULL"
    };
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {HOLD_COLUMNS} FROM retention_holds {filter} ORDER BY name, created_at"
        ))
        .map_err(sql_error)?;
    stmt.query_map([], hold_row)
        .map_err(sql_error)?
        .collect::<Result<_, _>>()
        .map_err(sql_error)
}

/// Refuse reads of a job whose archive was disposed (or is being disposed).
pub(crate) fn require_not_disposed(paths: &StatePaths, id: &str) -> Result<(), Error> {
    let conn = store::open(paths, false)?;
    if crate::state::schema_version(&conn)? < 23 {
        return Ok(());
    }
    let row: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT state,completed_at FROM archive_disposals WHERE job_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(sql_error)?;
    match row {
        None => Ok(()),
        Some((_, Some(at))) => Err(Error::Retention(format!(
            "job {id} was disposed at {at} under its retention policy; its archive no longer exists"
        ))),
        Some(_) => Err(Error::Retention(format!(
            "job {id} is being disposed; run `coldctl retention dispose --confirm` to finish"
        ))),
    }
}

fn assess(
    conn: &Connection,
    paths: &StatePaths,
    job: &Job,
    now: i64,
) -> Result<JobRetention, Error> {
    let mut report = JobRetention {
        job_id: job.id.clone(),
        policy: job.policy_name.clone(),
        state: State::KeptForever,
        retain_until: None,
        holds: active_holds(conn, job)?,
        reason: None,
        disposed_at: None,
    };
    let disposal: Option<(String, String, Option<String>)> = conn
        .query_row(
            "SELECT state,retain_until,completed_at FROM archive_disposals WHERE job_id=?1",
            [&job.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(sql_error)?;
    if let Some((state, until, completed)) = disposal {
        report.retain_until = Some(until);
        report.state = if state == "completed" {
            State::Disposed
        } else {
            State::Disposing
        };
        report.disposed_at = completed;
        return Ok(report);
    }
    let until = match retain_until(&job.plan) {
        Ok(None) => return Ok(report),
        Ok(Some(until)) => until,
        Err(error) => {
            report.state = State::Blocked;
            report.reason = Some(error.to_string());
            return Ok(report);
        }
    };
    report.retain_until = Some(time::format_instant(until));
    report.state = State::Retained;
    if now < until {
        return Ok(report);
    }
    let blocked = |report: &mut JobRetention, reason: &str| {
        report.state = State::Blocked;
        report.reason = Some(reason.into());
    };
    if !report.holds.is_empty() {
        report.state = State::Held;
    } else if job.status != JobStatus::Completed {
        blocked(&mut report, "the archive job did not complete");
    } else if job.verified_at.is_none() {
        blocked(
            &mut report,
            "the archive was never verified; run `coldctl archive verify` first",
        );
    } else if job.imported {
        blocked(&mut report, "imported archives are never disposed");
    } else if crate::state::deletion::show(paths, &job.id)?.is_some_and(|d| !d.completed) {
        blocked(
            &mut report,
            "source deletion for this job is unfinished and relies on the archive",
        );
    } else if let Some(kind) = job
        .plan
        .destination_config
        .as_ref()
        .map(|c| c.kind())
        .filter(|k| !matches!(*k, "s3" | "memory"))
    {
        report.state = State::Blocked;
        report.reason = Some(format!(
            "disposal is not supported on {kind} destinations yet; only S3 and local directories"
        ));
    } else {
        report.state = State::Expired;
    }
    Ok(report)
}

/// Retention state of every archive job, oldest first.
pub fn status(paths: &StatePaths) -> Result<Vec<JobRetention>, Error> {
    let conn = open(paths, false)?;
    let now = time::now();
    let mut jobs = store::job_list(paths)?;
    jobs.sort_by(|a, b| a.started_at.cmp(&b.started_at));
    jobs.iter()
        .map(|job| assess(&conn, paths, job, now))
        .collect()
}

/// Dispose expired jobs (all, or only `job_id`). Without `confirm` nothing
/// changes: the result lists what would be disposed.
pub fn dispose(
    paths: &StatePaths,
    job_id: Option<&str>,
    confirm: bool,
) -> Result<Vec<Disposal>, Error> {
    let candidates: Vec<JobRetention> = status(paths)?
        .into_iter()
        .filter(|r| job_id.is_none_or(|id| r.job_id == id))
        .collect();
    if let Some(id) = job_id {
        let report = candidates
            .first()
            .ok_or_else(|| Error::Retention(format!("no archive job {id}")))?;
        if !matches!(report.state, State::Expired | State::Disposing) {
            return Err(Error::Retention(format!(
                "job {id} is not due for disposal ({:?}{})",
                report.state,
                report
                    .reason
                    .as_deref()
                    .map(|r| format!(": {r}"))
                    .unwrap_or_default()
            )));
        }
    }
    let mut results = vec![];
    for report in candidates
        .into_iter()
        .filter(|r| matches!(r.state, State::Expired | State::Disposing))
    {
        let job = store::job_show(paths, &report.job_id)?;
        let objects = receipts(paths, &job)?.len();
        let mut result = Disposal {
            record_key: record_key(&job.id),
            job_id: job.id.clone(),
            policy: job.policy_name.clone(),
            retain_until: report.retain_until.clone().unwrap_or_default(),
            objects,
            disposed: false,
        };
        if confirm {
            let destination = crate::destination::for_job(&job)?;
            dispose_job(paths, &job.id, destination.as_ref())?;
            result.disposed = true;
        }
        results.push(result);
    }
    Ok(results)
}

fn record_key(id: &str) -> String {
    format!("disposals/{id}.json")
}

/// The disposal record is fixed when disposal starts, so a resumed disposal
/// writes byte-identical (deterministically signed) content.
fn record(job: &Job, until: &str, objects: &[StoredObject], started_at: &str) -> serde_json::Value {
    serde_json::json!({
        "format_version": 1,
        "kind": "coldctl-disposal",
        "job_id": job.id,
        "policy": job.policy_name,
        "dataset": {"schema": job.plan.policy.config.schema, "table": job.plan.policy.config.table},
        "cutoff_utc": job.plan.cutoff_utc,
        "keep_archive_days": job.plan.policy.config.keep_archive_days,
        "retain_until": until,
        "rows": job.rows_processed,
        "objects": objects,
        "holds_active": [],
        "disposed_by": actor(),
        "agent_version": env!("CARGO_PKG_VERSION"),
        "started_at": started_at,
    })
}

pub(crate) fn dispose_job(
    paths: &StatePaths,
    id: &str,
    destination: &dyn ArchiveDestination,
) -> Result<(), Error> {
    // The job lock keeps verification, deletion and other disposals out.
    let _guard = journal::lock(paths, id)?;
    let job = store::job_show(paths, id)?;
    let conn = open(paths, true)?;
    let now = time::now();
    let report = assess(&conn, paths, &job, now)?;
    let (objects, record_json) = match report.state {
        State::Expired => {
            let objects = receipts(paths, &job)?;
            let until = report.retain_until.clone().unwrap_or_default();
            let started_at = time::format_instant(now);
            let record = record(&job, &until, &objects, &started_at).to_string();
            let objects_json = serde_json::to_string(&objects)
                .map_err(|_| Error::Archive("cannot encode disposal"))?;
            conn.execute(
                "INSERT INTO archive_disposals(job_id,state,retain_until,objects_json,record_json,started_at) VALUES(?1,'pending',?2,?3,?4,?5)",
                (&job.id, &until, &objects_json, &record, &started_at),
            )
            .map_err(sql_error)?;
            event(
                &conn,
                "disposal_started",
                &job.id,
                serde_json::json!({"retain_until":until,"objects":objects.len()}),
            )?;
            (objects, record)
        }
        State::Disposing => {
            let (objects, record): (String, String) = conn
                .query_row(
                    "SELECT objects_json,record_json FROM archive_disposals WHERE job_id=?1",
                    [&job.id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(sql_error)?;
            (
                serde_json::from_str(&objects)
                    .map_err(|_| Error::Archive("invalid disposal state"))?,
                record,
            )
        }
        State::Disposed => return Ok(()),
        _ => {
            return Err(Error::Retention(format!(
                "job {id} is no longer due for disposal"
            )));
        }
    };
    for object in &objects {
        // A hold placed mid-disposal stops it before the next object.
        if !active_holds(&conn, &job)?.is_empty() {
            return Err(Error::Retention(format!(
                "a legal hold now covers job {id}; disposal stopped with some objects already removed. Release the hold and rerun to finish"
            )));
        }
        destination.dispose(object)?;
    }
    for object in &objects {
        if !destination.is_gone(object)? {
            return Err(Error::Retention(format!(
                "object {} is still readable after disposal",
                object.key
            )));
        }
    }
    let mut file = tempfile::NamedTempFile::new()
        .map_err(|_| Error::Archive("cannot stage disposal record"))?;
    std::io::Write::write_all(&mut file, record_json.as_bytes())
        .map_err(|_| Error::Archive("cannot stage disposal record"))?;
    let started_at: String = conn
        .query_row(
            "SELECT started_at FROM archive_disposals WHERE job_id=?1",
            [&job.id],
            |r| r.get(0),
        )
        .map_err(sql_error)?;
    manifest_signing::sign_as(&mut file, &started_at, manifest_signing::DISPOSAL)?;
    let (bytes, sha256) = crate::destination::fingerprint(file.path())?;
    let key = record_key(&job.id);
    if destination.exists(&key)? {
        // A resumed disposal finds its own record already written.
        destination.verify(&StoredObject {
            key: key.clone(),
            bytes,
            sha256: sha256.clone(),
            version: None,
        })?;
    } else {
        destination.put_file(&key, file.path())?;
    }
    let changed = conn
        .execute(
            "UPDATE archive_disposals SET state='completed',completed_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE job_id=?1 AND state='pending'",
            [&job.id],
        )
        .map_err(sql_error)?;
    if changed == 1 {
        event(
            &conn,
            "disposal_completed",
            &job.id,
            serde_json::json!({"record":key,"record_sha256":sha256}),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
