use super::controls::{ExecutionControls, Shutdown};
use super::progress::{Observer, Reporter, Stage};
use super::{checkpoint as journal, manifest::ManifestObject, planner::ArchivePlan, verifier};
use crate::archive::key::ArchiveKey;
use crate::{
    destination::{
        ArchiveDestination, StoredObject,
        local::{LocalDestination, fingerprint},
    },
    error::Error,
    format::parquet,
    paths::StatePaths,
    source::{ArchiveSource, ConnectorArchive},
    state::{archive as store, destinations, sources},
};
use std::io::Write;
use std::time::{Duration, Instant};

pub struct RunOptions {
    pub source_stability: super::planner::SourceStability,
    pub allow_repeat: bool,
    pub minimum_free_bytes: u64,
    pub execution: ExecutionControls,
    pub shutdown: Shutdown,
    pub progress: Option<Observer>,
}

fn check_prior_runs(paths: &StatePaths, policy_id: &str, allow_repeat: bool) -> Result<(), Error> {
    let jobs = store::job_list(paths)?;
    if jobs
        .iter()
        .any(|job| job.plan.policy.id == policy_id && job.status == store::JobStatus::Running)
    {
        return Err(Error::Archive(
            "policy has a running or interrupted job; resume it or cancel it before a new run",
        ));
    }
    if !allow_repeat && jobs.iter().any(|job| job.plan.policy.id == policy_id) {
        return Err(Error::Archive(
            "policy already has an archive job; use resume, or --allow-repeat to acknowledge possible duplicate exports",
        ));
    }
    Ok(())
}

pub async fn run(paths: &StatePaths, name: &str, options: RunOptions) -> Result<store::Job, Error> {
    run_with_preflight_report(paths, name, options, |_| {}).await
}

pub async fn run_with_preflight_report(
    paths: &StatePaths,
    name: &str,
    options: RunOptions,
    report: impl FnOnce(&ArchivePlan),
) -> Result<store::Job, Error> {
    run_queued(paths, name, options, report, None).await
}

pub(crate) async fn run_queued(
    paths: &StatePaths,
    name: &str,
    options: RunOptions,
    report: impl FnOnce(&ArchivePlan),
    queue_id: Option<&str>,
) -> Result<store::Job, Error> {
    run_selected(paths, name, options, report, queue_id, Vec::new()).await
}

pub(crate) async fn run_selected(
    paths: &StatePaths,
    name: &str,
    options: RunOptions,
    report: impl FnOnce(&ArchivePlan),
    queue_id: Option<&str>,
    parent_selection: Vec<super::planner::ParentSelection>,
) -> Result<store::Job, Error> {
    let started = Instant::now();
    if matches!(
        options.source_stability,
        super::planner::SourceStability::LiveValues
    ) {
        crate::state::deletion::require_live_schema(paths)?;
    }
    let mut controls = options.execution.clone();
    controls.minimum_free_bytes = options.minimum_free_bytes;
    controls.validate()?;
    let policy = store::policy_show(paths, name)?;
    crate::protection::admit(paths, &policy.source)?;
    let _policy_guard = journal::policy_lock(paths, &policy.id)?;
    check_prior_runs(paths, &policy.id, options.allow_repeat)?;
    let source = sources::show(paths, &policy.source)?;
    let destination = destinations::show(paths, &policy.destination)?;
    let mut reader = ConnectorArchive::connect_in_state(source.connection, paths, None).await?;
    reader.configure_timeouts(&controls).await?;
    let mut plan = reader.plan(policy, destination.path.clone()).await?;
    plan.parent_selection = parent_selection;
    if !plan.parent_selection.is_empty() {
        plan.warnings.push("Automatic child selection: archived parent FK values replace this table's age and equality filters; all matching child rows are eligible.".into());
    }
    plan.destination_config = destination.config.clone();
    crate::destination::open(destination.config.as_ref(), &destination.path)?.test_access()?;
    let source_identity = reader.source_identity(plan.table_oid).await?;
    let minimum_free_bytes = options.minimum_free_bytes.max(1);
    let available =
        LocalDestination::new(plan.destination_path.clone())?.preflight(minimum_free_bytes)?;
    plan.safety = Some(super::planner::SafetyContract {
        source_stability: options.source_stability,
        source_identity,
        available_bytes_at_preflight: available,
        minimum_free_bytes,
    });
    crate::state::recurring::guard_plan(paths, queue_id, &mut plan, reader.identity())?;
    crate::state::recurring_groups::guard_plan(paths, queue_id, &mut plan, reader.identity())?;
    reader.validate_live(&plan).await?;
    if plan.live_values() {
        plan.warnings
            .retain(|w| !w.contains("immutable cold rows") && !w.contains("stable eligibility"));
        plan.warnings.push("Live values: each export batch has its own snapshot; this is not a point-in-time backup. Changed rows are deferred at deletion. Identical replacement rows may be deleted. Late arrivals may wait for the next cycle.".into());
    }
    report(&plan);
    reader.prepare_parents(paths, &plan).await?;
    let upper = reader.upper_key(&plan).await?;
    let job = store::job_create_queued(
        paths,
        &plan,
        &source.id,
        reader.identity(),
        upper,
        &controls,
        queue_id,
    )?;
    let _guard = journal::lock(paths, &job.id)?;
    execute_observed(
        paths,
        &job.id,
        &mut reader,
        &controls,
        &options.shutdown,
        // A scheduled slice budgets export work, not preflight. Otherwise a
        // slow preflight can exhaust every slice before any batch is written.
        if queue_id.is_some() {
            Instant::now()
        } else {
            started
        },
        options.progress,
    )
    .await
}

/// Resume/retry keeps the same ID, immutable plan, maximum key, and object names.
pub async fn resume(
    paths: &StatePaths,
    id: &str,
    confirm_original_source: bool,
) -> Result<store::Job, Error> {
    let controls = store::job_show(paths, id)?.execution;
    resume_with_controls(
        paths,
        id,
        confirm_original_source,
        controls,
        Shutdown::default(),
    )
    .await
}

pub async fn resume_with_controls(
    paths: &StatePaths,
    id: &str,
    confirm_original_source: bool,
    controls: ExecutionControls,
    shutdown: Shutdown,
) -> Result<store::Job, Error> {
    resume_with_progress(paths, id, confirm_original_source, controls, shutdown, None).await
}

pub async fn resume_with_progress(
    paths: &StatePaths,
    id: &str,
    confirm_original_source: bool,
    controls: ExecutionControls,
    shutdown: Shutdown,
    observer: Option<Observer>,
) -> Result<store::Job, Error> {
    resume_scheduled(
        paths,
        id,
        confirm_original_source,
        controls,
        shutdown,
        observer,
        false,
    )
    .await
}

pub(crate) async fn resume_scheduled(
    paths: &StatePaths,
    id: &str,
    confirm_original_source: bool,
    controls: ExecutionControls,
    shutdown: Shutdown,
    observer: Option<Observer>,
    preserve_cancellation: bool,
) -> Result<store::Job, Error> {
    controls.validate()?;
    let started = Instant::now();
    let _guard = journal::lock(paths, id)?;
    let job = store::job_show(paths, id)?;
    if job.status == store::JobStatus::Completed {
        verifier::verify_observed(paths, id, observer)?;
        return store::job_show(paths, id);
    }
    crate::protection::admit(paths, &job.plan.policy.source)?;
    let _policy_guard = journal::policy_lock(paths, &job.plan.policy.id)?;
    if !confirm_original_source {
        return Err(Error::Archive(
            "validate that this is the original database and that eligible rows remain stable, then pass --confirm-original-source; endpoint/OID checks cannot prove this",
        ));
    }
    let checkpoint = journal::load(paths, id)?;
    journal::execution(paths, id, &controls)?;
    if preserve_cancellation {
        if !journal::restart_uncancelled(paths, id)? {
            return store::job_show(paths, id);
        }
    } else {
        journal::restart(paths, id)?;
    }
    let mut progress = Reporter::new(paths, id, started, observer.clone())?;
    let result = async {
        progress.stage(Stage::Validating)?;
        let source = sources::show(paths, &job.plan.policy.source)?;
        if source.id != checkpoint.source_id {
            return Err(Error::Archive(
                "original source configuration no longer exists",
            ));
        }
        // Verify all committed files before connecting to or reading the source.
        verifier::verify_batches(paths, &job)?;
        progress.stage(Stage::Connecting)?;
        let mut reader = ConnectorArchive::connect_in_state(
            source.connection,
            paths,
            job.plan.connector_pin.as_ref(),
        )
        .await?;
        if reader.identity() != checkpoint.source_identity {
            return Err(Error::Archive(
                "resolved source endpoint or user changed; refusing resume",
            ));
        }
        reader.configure_timeouts(&controls).await?;
        progress.stage(Stage::Validating)?;
        reader.validate_resume(&job.plan).await?;
        reader.prepare_parents(paths, &job.plan).await?;
        crate::destination::for_archive_write(paths, &job)?.test_access()?;
        execute_observed(
            paths,
            id,
            &mut reader,
            &controls,
            &shutdown,
            // Verification grows with the archive. Always grant scheduled
            // resumes a fresh export budget after integrity/source validation.
            if preserve_cancellation {
                Instant::now()
            } else {
                started
            },
            observer.clone(),
        )
        .await
    }
    .await;
    match result {
        Err(error @ Error::JobFailed { .. }) => Err(error),
        Err(error) => {
            let failure = error.failure();
            store::job_failure(paths, id, &error)?;
            progress.finish()?;
            Err(Error::JobFailed {
                job_id: id.into(),
                reason: failure.message.clone(),
                failure,
            })
        }
        Ok(job) => Ok(job),
    }
}

#[cfg(test)]
pub(crate) async fn execute(
    paths: &StatePaths,
    id: &str,
    reader: &mut impl ArchiveSource,
) -> Result<store::Job, Error> {
    let controls = store::job_show(paths, id)?.execution;
    execute_controlled(
        paths,
        id,
        reader,
        &controls,
        &Shutdown::default(),
        Instant::now(),
    )
    .await
}

#[cfg(test)]
async fn execute_controlled(
    paths: &StatePaths,
    id: &str,
    reader: &mut impl ArchiveSource,
    controls: &ExecutionControls,
    shutdown: &Shutdown,
    started: Instant,
) -> Result<store::Job, Error> {
    execute_observed(paths, id, reader, controls, shutdown, started, None).await
}

async fn execute_observed(
    paths: &StatePaths,
    id: &str,
    reader: &mut impl ArchiveSource,
    controls: &ExecutionControls,
    shutdown: &Shutdown,
    started: Instant,
    observer: Option<Observer>,
) -> Result<store::Job, Error> {
    let mut progress = Reporter::new(paths, id, started, observer)?;
    let result = export(
        paths,
        id,
        reader,
        controls,
        shutdown,
        started,
        &mut progress,
    )
    .await;
    match result {
        Ok(()) => {
            progress.finish()?;
            store::job_show(paths, id)
        }
        Err(error) => {
            let failure = error.failure();
            let reason = failure.message.clone();
            store::job_failure(paths, id, &error)?;
            progress.finish()?;
            Err(Error::JobFailed {
                job_id: id.into(),
                reason,
                failure,
            })
        }
    }
}

/// Publish (or confirm an earlier publication of) `expected`, returning the
/// provider version identity of the verified object, if it has one.
pub(crate) fn publish(
    destination: &dyn ArchiveDestination,
    expected: &StoredObject,
    source: &std::path::Path,
) -> Result<Option<String>, Error> {
    match destination.exists(&expected.key) {
        // A crash after upload: the read-back proves the content, and its version
        // becomes the recorded identity.
        Ok(true) => destination.verify(expected),
        Ok(false) => {
            let (bytes, sha256) = fingerprint(source)?;
            if bytes != expected.bytes || sha256 != expected.sha256 {
                return Err(Error::Archive("staged object failed verification"));
            }
            // Each sink read-back verifies publication. Compare its receipt with
            // the journal without downloading an S3 object a second time.
            let stored = destination.put_file(&expected.key, source)?;
            if stored.key != expected.key
                || stored.bytes != expected.bytes
                || stored.sha256 != expected.sha256
            {
                return Err(Error::Archive("published object differs from checkpoint"));
            }
            Ok(stored.version)
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn manifest_file(
    paths: &StatePaths,
    id: &str,
    plan: &ArchivePlan,
    upper: Option<ArchiveKey>,
) -> Result<tempfile::NamedTempFile, Error> {
    let mut file =
        tempfile::NamedTempFile::new().map_err(|_| Error::Archive("cannot stage manifest"))?;
    let mut header = serde_json::to_string(
        &serde_json::json!({"format_version":match plan.connector_pin.as_ref().map(|p|p.id.as_str()) {Some("oracle")=>6,Some("sqlserver")=>5,Some("mongodb")=>4,Some("mysql")=>3,_=>2},"job_id":id,"plan":plan,"upper_key":upper}),
    )
    .map_err(|_| Error::Archive("cannot encode manifest"))?;
    header.pop();
    write!(file, "{header},\"objects\":[").map_err(|_| Error::Archive("cannot write manifest"))?;
    let job = store::job_show(paths, id)?;
    for sequence in 1..=job.objects_created {
        let (entry, committed) = journal::entry(paths, id, sequence)?
            .ok_or(Error::Archive("missing batch checkpoint"))?;
        if !committed {
            return Err(Error::Archive("uncommitted batch in manifest"));
        }
        if sequence > 1 {
            file.write_all(b",")
                .map_err(|_| Error::Archive("cannot write manifest"))?;
        }
        serde_json::to_writer(&mut file, &entry.batch)
            .map_err(|_| Error::Archive("cannot encode manifest entry"))?;
    }
    write!(
        file,
        "],\"rows\":{},\"source_deleted\":false}}",
        job.rows_processed
    )
    .map_err(|_| Error::Archive("cannot finish manifest"))?;
    super::manifest_signing::sign(&mut file, &job.started_at)?;
    file.as_file()
        .sync_all()
        .map_err(|_| Error::Archive("cannot sync manifest"))?;
    Ok(file)
}

async fn export(
    paths: &StatePaths,
    id: &str,
    reader: &mut impl ArchiveSource,
    controls: &ExecutionControls,
    shutdown: &Shutdown,
    started: Instant,
    progress: &mut Reporter<'_>,
) -> Result<(), Error> {
    let checkpoint = journal::load(paths, id)?;
    let mut job = store::job_show(paths, id)?;
    if job.status != store::JobStatus::Running {
        return Ok(());
    }
    let initial_rows = job.rows_processed;
    let mut next_batch = Instant::now();
    let staging = LocalDestination::new(job.plan.destination_path.clone())?;
    let destination = crate::destination::for_archive_write(paths, &job)?;
    loop {
        if journal::cancelled(paths, id)? {
            return Ok(());
        }
        if stop(
            paths,
            id,
            controls,
            shutdown,
            started,
            job.rows_processed - initial_rows,
        )? {
            return Ok(());
        }
        if Instant::now() < next_batch {
            tokio::time::sleep(
                next_batch
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(100)),
            )
            .await;
            continue;
        }
        if let Err(error) =
            crate::protection::boundary(paths, &job.plan.policy.source, shutdown).await
        {
            if crate::protection::is_pause(&error) {
                journal::pause(
                    paths,
                    id,
                    "production protection paused; inspect protection status",
                )?;
                return Ok(());
            }
            return Err(error);
        }
        let remaining = controls
            .max_rows
            .map(|limit| limit - (job.rows_processed - initial_rows) as u64);
        let sequence = job.objects_created + 1;
        let entry = match journal::entry(paths, id, sequence)? {
            Some((entry, false)) => {
                if remaining.is_some_and(|n| entry.batch.rows as u64 > n) {
                    journal::pause(
                        paths,
                        id,
                        "pending batch exceeds this invocation's remaining row budget; resume with a larger --max-rows",
                    )?;
                    return Ok(());
                }
                entry
            }
            Some((_, true)) => {
                return Err(Error::Archive("inconsistent committed batch checkpoint"));
            }
            None => {
                // A manifest checkpoint means source reading already finished.
                if checkpoint.manifest.is_some() {
                    break;
                }
                let Some(upper) = checkpoint.upper else {
                    break;
                };
                if !staging.has_capacity(controls.minimum_free_bytes, 0)? {
                    journal::pause(paths, id, "destination free-space reserve reached")?;
                    return Ok(());
                }
                let mut read_plan = job.plan.clone();
                if let Some(n) = remaining {
                    read_plan.policy.config.batch_size = read_plan
                        .policy
                        .config
                        .batch_size
                        .min(n.min(i32::MAX as u64) as i32);
                }
                progress.stage(Stage::Reading)?;
                let Some(batch) = reader.read_batch(&read_plan, job.last_key, upper).await? else {
                    break;
                };
                progress.stage(Stage::Encoding)?;
                let encoded = parquet::encode(&job.plan.columns, &batch)?;
                let encoded_bytes = encoded
                    .as_file()
                    .metadata()
                    .map_err(|_| Error::Archive("cannot inspect encoded batch"))?
                    .len();
                if !staging
                    .has_capacity(controls.minimum_free_bytes, encoded_bytes.saturating_mul(2))?
                {
                    journal::pause(
                        paths,
                        id,
                        "insufficient free space to stage and publish the batch",
                    )?;
                    return Ok(());
                }
                let staged_key = format!("{id}/.staged-{}.parquet", uuid::Uuid::new_v4());
                progress.stage(Stage::Staging)?;
                let staged = staging.put_file(&staged_key, encoded.path())?;
                let entry = journal::Entry {
                    batch: ManifestObject {
                        object: StoredObject {
                            key: format!("{id}/batch-{sequence:08}.parquet"),
                            bytes: staged.bytes,
                            sha256: staged.sha256,
                            version: None,
                        },
                        rows: batch.rows.len() as i64,
                        last_key: batch.last_key,
                    },
                    staged_key,
                };
                journal::prepare(paths, id, sequence, &entry)?;
                entry
            }
        };
        let staged_name = entry
            .staged_key
            .strip_prefix(&format!("{id}/.staged-"))
            .and_then(|name| name.strip_suffix(".parquet"));
        if entry.batch.object.key != format!("{id}/batch-{sequence:08}.parquet")
            || staged_name.is_none_or(|name| uuid::Uuid::parse_str(name).is_err())
        {
            return Err(Error::Archive("invalid pending object key"));
        }
        if !staging.has_capacity(controls.minimum_free_bytes, entry.batch.object.bytes)? {
            journal::pause(
                paths,
                id,
                "insufficient free space to publish pending batch",
            )?;
            return Ok(());
        }
        progress.stage(Stage::Publishing)?;
        let mut entry = entry;
        entry.batch.object.version = publish(
            destination.as_ref(),
            &entry.batch.object,
            &staging.object_path(&entry.staged_key)?,
        )?;
        progress.stage(Stage::Checkpointing)?;
        journal::commit(paths, id, sequence, &entry)?;
        progress.stage(Stage::Waiting)?;
        // Cleanup is best effort: a crash may leave an unreferenced staging file.
        let _ = std::fs::remove_file(staging.object_path(&entry.staged_key)?);
        job = store::job_show(paths, id)?;
        next_batch = Instant::now() + Duration::from_millis(controls.batch_delay_ms);
    }
    if journal::cancelled(paths, id)? {
        return Ok(());
    }
    if stop(
        paths,
        id,
        controls,
        shutdown,
        started,
        job.rows_processed - initial_rows,
    )? {
        return Ok(());
    }
    progress.stage(Stage::Manifest)?;
    let file = manifest_file(paths, id, &job.plan, checkpoint.upper)?;
    let (bytes, sha256) = fingerprint(file.path())?;
    let mut object = StoredObject {
        key: format!("{id}/manifest.json"),
        bytes,
        sha256,
        version: None,
    };
    if let Some(expected) = checkpoint.manifest {
        if expected.key != object.key
            || expected.bytes != object.bytes
            || expected.sha256 != object.sha256
        {
            return Err(Error::Archive("manifest differs from durable checkpoint"));
        }
        object = expected;
    } else {
        journal::manifest(paths, id, &object)?;
    }
    if !staging.has_capacity(controls.minimum_free_bytes, object.bytes)? {
        journal::pause(paths, id, "insufficient free space to publish manifest")?;
        return Ok(());
    }
    let version = publish(destination.as_ref(), &object, file.path())?;
    if version != object.version {
        object.version = version;
        journal::manifest(paths, id, &object)?;
    }
    // Cancellation is cooperative; once finalization wins, the job is complete.
    if !journal::cancelled(paths, id)? {
        store::job_finish(paths, id, None)?;
    }
    Ok(())
}

fn stop(
    paths: &StatePaths,
    id: &str,
    controls: &ExecutionControls,
    shutdown: &Shutdown,
    started: Instant,
    rows: i64,
) -> Result<bool, Error> {
    let reason = if shutdown.requested() {
        Some("shutdown requested")
    } else if controls.max_rows.is_some_and(|limit| rows as u64 >= limit) {
        Some("invocation row limit reached")
    } else if controls
        .max_duration_seconds
        .is_some_and(|seconds| started.elapsed() >= Duration::from_secs(seconds))
    {
        Some("invocation duration limit reached")
    } else {
        None
    };
    if let Some(reason) = reason {
        journal::pause(paths, id, reason)?;
        return Ok(true);
    }
    Ok(false)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        archive::batch::{ArchiveColumn, DataBatch},
        policy::model::{Policy, PolicyConfig},
        state,
    };

    pub(crate) fn fixture() -> (tempfile::TempDir, StatePaths, store::Job) {
        let temp = tempfile::tempdir().unwrap();
        let paths = StatePaths::resolve(Some(&temp.path().join("state"))).unwrap();
        state::initialize(&paths, "test").unwrap();
        crate::state::sources::add(
            &paths,
            "source",
            crate::source::SourceConnection::from_url_env("FIXTURE_UNUSED".into()).unwrap(),
        )
        .unwrap();
        let plan = ArchivePlan {
            parent_selection: vec![],
            connector_pin: None,
            safety: None,
            policy: Policy {
                id: uuid::Uuid::new_v4().to_string(),
                name: "test".into(),
                source: "source".into(),
                destination: "disk".into(),
                created_at: "test".into(),
                config: PolicyConfig {
                    schema: "public".into(),
                    table: "events".into(),
                    time_column: "created_at".into(),
                    older_than_days: 365,
                    batch_size: 2,
                    equals_column: None,
                    equals_value: None,
                    keep_archive_days: None,
                },
            },
            destination_config: None,
            destination_path: temp.path().join("archives"),
            cutoff_utc: "2025-01-01T00:00:00Z".into(),
            primary_key: "id".into(),
            table_oid: 42,
            columns: vec![ArchiveColumn {
                name: "id".into(),
                postgres_type: "int8".into(),
                nullable: false,
            }],
            estimated_rows: None,
            delete: false,
            warnings: vec![],
        };
        let job = store::job_create(
            &paths,
            &plan,
            "original-source",
            "identity",
            Some(3.into()),
            &ExecutionControls::default(),
        )
        .unwrap();
        (temp, paths, job)
    }
    #[tokio::test]
    async fn protection_pauses_before_source_read_and_resumes_same_job() {
        let (_temp, paths, job) = fixture();
        crate::protection::set(
            &paths,
            "source",
            crate::protection::Policy {
                max_replica_lag_ms: Some(2000),
                sample_max_age_seconds: 30,
                ..Default::default()
            },
        )
        .unwrap();
        let mut source = reader();
        execute(&paths, &job.id, &mut source).await.unwrap();
        assert!(source.calls.is_empty());
        assert_eq!(
            store::job_show(&paths, &job.id).unwrap().status,
            store::JobStatus::Paused
        );
        let id = crate::state::sources::show(&paths, "source").unwrap().id;
        crate::protection::sample(
            &paths,
            "source",
            crate::protection::Sample {
                source_id: id,
                observed_at_unix_ms: crate::protection::now_ms(),
                replica_lag_ms: Some(0),
                cpu_percent: None,
                lock_waiters: None,
            },
        )
        .unwrap();
        journal::restart(&paths, &job.id).unwrap();
        execute(&paths, &job.id, &mut source).await.unwrap();
        assert_eq!(
            store::job_show(&paths, &job.id).unwrap().status,
            store::JobStatus::Completed
        );
    }
    pub(crate) struct Reader {
        calls: Vec<(Option<i64>, i64)>,
        cancel: Option<(StatePaths, String)>,
    }
    impl ArchiveSource for Reader {
        async fn upper_key(&mut self, _: &ArchivePlan) -> Result<Option<ArchiveKey>, Error> {
            panic!("resume must not recalculate the upper bound")
        }
        async fn read_batch(
            &mut self,
            plan: &ArchivePlan,
            last: Option<ArchiveKey>,
            upper: ArchiveKey,
        ) -> Result<Option<DataBatch>, Error> {
            let last = last.map(|k| k.integer()).transpose()?;
            let upper = upper.integer()?;
            self.calls.push((last, upper));
            if let Some((paths, id)) = self.cancel.take() {
                journal::cancel(&paths, &id)?;
            }
            let keys: Vec<i64> = (1..=4)
                .filter(|key| last.is_none_or(|v| *key > v) && *key <= upper)
                .take(plan.policy.config.batch_size as usize)
                .collect();
            Ok(keys.last().copied().map(|last_key| DataBatch {
                rows: keys.iter().map(|n| vec![Some(n.to_string())]).collect(),
                last_key: last_key.into(),
            }))
        }
    }
    pub(crate) fn reader() -> Reader {
        Reader {
            calls: vec![],
            cancel: None,
        }
    }
    #[tokio::test]
    #[ignore = "requires COLDCTL_TEST_S3_ENDPOINT and fixture AWS credentials; existing coldctl-test bucket"]
    async fn s3_archive_replays_publication_and_reads_restore_batches() {
        remote_archive_replays("s3").await;
    }
    #[tokio::test]
    #[ignore = "requires Azurite, COLDCTL_TEST_AZURE_ENDPOINT and fixture AZURE_STORAGE_ACCOUNT_KEY"]
    async fn azure_archive_replays_publication_and_reads_restore_batches() {
        remote_archive_replays("azure").await;
    }
    #[tokio::test]
    #[ignore = "requires loopback GCS emulator with coldctl-test bucket"]
    async fn gcs_archive_replays_publication_and_reads_restore_batches() {
        remote_archive_replays("gcs").await;
    }
    async fn remote_archive_replays(provider: &str) {
        use crate::destination::{DestinationConfig, azure::AzureConfig, s3::S3Config};
        for publication in [0, 1, 2] {
            let (temp, paths, old) = fixture();
            let mut plan = old.plan;
            plan.destination_config = Some(if provider == "gcs" {
                crate::destination::gcs::GcsConfig {
                    bucket: "coldctl-test".into(),
                    prefix: format!("tests/{}", uuid::Uuid::new_v4()),
                    credentials_env: None,
                    endpoint: Some(std::env::var("COLDCTL_TEST_GCS_ENDPOINT").unwrap()),
                    allow_http: true,
                }
                .into()
            } else if provider == "azure" {
                DestinationConfig::Azure(AzureConfig {
                    managed_identity: false,
                    managed_identity_client_id: None,
                    account: "coldctltest".into(),
                    container: "coldctl-test".into(),
                    prefix: format!("tests/{}", uuid::Uuid::new_v4()),
                    endpoint: Some(std::env::var("COLDCTL_TEST_AZURE_ENDPOINT").unwrap()),
                    account_key_env: "AZURE_STORAGE_ACCOUNT_KEY".into(),
                    allow_http: true,
                })
            } else {
                DestinationConfig::S3(S3Config {
                    role_auth: false,
                    bucket: "coldctl-test".into(),
                    region: "us-east-1".into(),
                    prefix: format!("tests/{}", uuid::Uuid::new_v4()),
                    endpoint: Some(std::env::var("COLDCTL_TEST_S3_ENDPOINT").unwrap()),
                    access_key_env: "AWS_ACCESS_KEY_ID".into(),
                    secret_key_env: "AWS_SECRET_ACCESS_KEY".into(),
                    session_token_env: None,
                    allow_http: true,
                    lock: None,
                })
            });
            let job = store::job_create(
                &paths,
                &plan,
                "source",
                "identity",
                Some(3.into()),
                &ExecutionControls::default(),
            )
            .unwrap();
            let sink = crate::destination::for_job(&job).unwrap();
            sink.test_access().unwrap();
            let staged = pending(&paths, &job);
            if publication == 1 {
                let local = LocalDestination::new(plan.destination_path.clone()).unwrap();
                publish(
                    sink.as_ref(),
                    &staged.batch.object,
                    &local.object_path(&staged.staged_key).unwrap(),
                )
                .unwrap();
            }
            if publication == 2 {
                let mut wrong = tempfile::NamedTempFile::new().unwrap();
                wrong.write_all(b"wrong existing object").unwrap();
                sink.put_file(&staged.batch.object.key, wrong.path())
                    .unwrap();
                assert!(execute(&paths, &job.id, &mut reader()).await.is_err());
                assert_eq!(store::job_show(&paths, &job.id).unwrap().rows_processed, 0);
                assert!(!sink.exists(&format!("{}/manifest.json", job.id)).unwrap());
                continue;
            }
            assert!(!sink.exists(&format!("{}/manifest.json", job.id)).unwrap());
            let mut source = reader();
            let complete = execute(&paths, &job.id, &mut source).await.unwrap();
            assert_eq!(complete.status, store::JobStatus::Completed);
            assert_eq!(complete.rows_processed, 3);
            assert_eq!(source.calls[0].0, Some(2)); // Pending data was not reread.
            assert!(verifier::verify(&paths, &job.id).unwrap().verified);
            assert_eq!(
                crate::source::postgres_restore::read_batch(&paths, &complete, 1).unwrap(),
                vec![vec![Some("1".into())], vec![Some("2".into())]]
            );
            assert_eq!(
                std::fs::read_dir(plan.destination_path.join(&job.id))
                    .unwrap()
                    .count(),
                0
            );
            assert!(sink.exists(&format!("{}/manifest.json", job.id)).unwrap());
            // Downloaded archives retain the original manifest but import from the
            // explicit directory, never the remote configuration inside it.
            let directory = temp.path().join("downloaded").join(&job.id);
            std::fs::create_dir_all(&directory).unwrap();
            let mut objects = vec![journal::load(&paths, &job.id).unwrap().manifest.unwrap()];
            for seq in 1..=complete.objects_created {
                objects.push(
                    journal::entry(&paths, &job.id, seq)
                        .unwrap()
                        .unwrap()
                        .0
                        .batch
                        .object,
                );
            }
            for object in objects {
                let mut input = sink.read_verified(&object).unwrap();
                let mut output =
                    std::fs::File::create(directory.join(object.key.rsplit('/').next().unwrap()))
                        .unwrap();
                std::io::copy(&mut input, &mut output).unwrap();
            }
            assert!(
                super::super::recovery::verify_directory(&directory, None)
                    .unwrap()
                    .verified
            );
        }
    }
    #[tokio::test]
    async fn completed_archive_recovers_after_state_loss_and_directory_move() {
        use crate::archive::recovery;
        let (temp, paths, job) = fixture();
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        let old = job.plan.destination_path.join(&job.id);
        let original = std::fs::read(old.join("manifest.json")).unwrap();
        let moved_root = temp.path().join("moved archives");
        std::fs::create_dir(&moved_root).unwrap();
        let moved = moved_root.join(&job.id);
        std::fs::rename(&old, &moved).unwrap();
        std::fs::remove_dir_all(&paths.data_dir).unwrap();
        assert!(!recovery::inspect(&moved).unwrap().verified);
        let report = recovery::verify_directory(&moved, None).unwrap();
        assert!(report.verified);
        assert_eq!(report.rows, 3);
        assert_eq!(
            report.integrity_basis,
            "supplied_manifest_not_authenticated"
        );
        let fresh = StatePaths::resolve(Some(&temp.path().join("fresh"))).unwrap();
        state::initialize(&fresh, "test").unwrap();
        let imported = recovery::import(&fresh, &moved, None).unwrap();
        assert!(imported.imported);
        assert_eq!(imported.plan.destination_path, job.plan.destination_path);
        assert_eq!(imported.storage_root, moved_root.canonicalize().unwrap());
        assert_eq!(imported.status, store::JobStatus::Completed);
        assert_eq!(imported.rows_processed, 3);
        assert!(imported.verified_at.is_some());
        assert_eq!(
            verifier::verify(&fresh, &job.id).unwrap().integrity_basis,
            "supplied_manifest_not_authenticated"
        );
        assert!(resume(&fresh, &job.id, false).await.is_ok());
        assert!(
            recovery::import(&fresh, &moved, None)
                .unwrap_err()
                .to_string()
                .contains("already exists")
        );
        assert_eq!(store::job_list(&fresh).unwrap().len(), 1);
        assert!(state::sources::list(&fresh).unwrap().is_empty());
        assert!(store::policy_list(&fresh).unwrap().is_empty());
        assert_eq!(
            std::fs::read(moved.join("manifest.json")).unwrap(),
            original
        );
    }

    #[tokio::test]
    async fn recovery_rejects_bad_manifests_and_damage_without_partial_import() {
        use crate::archive::recovery;
        let (temp, paths, job) = fixture();
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        let directory = job.plan.destination_path.join(&job.id);
        let file = directory.join("manifest.json");
        let original = std::fs::read(&file).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&original).unwrap();
        let fresh = StatePaths::resolve(Some(&temp.path().join("fresh"))).unwrap();
        state::initialize(&fresh, "test").unwrap();
        for mutate in 0..6 {
            let mut bad = value.clone();
            match mutate {
                0 => bad["format_version"] = 999.into(),
                1 => bad["objects"][0]["object"]["key"] = "../outside.parquet".into(),
                2 => bad["rows"] = 100.into(),
                3 => bad["upper_key"] = serde_json::Value::Null,
                4 => bad["source_deleted"] = true.into(),
                _ => bad["plan"]["columns"][0]["nullable"] = true.into(),
            }
            std::fs::write(&file, serde_json::to_vec(&bad).unwrap()).unwrap();
            assert!(recovery::import(&fresh, &directory, None).is_err());
            assert!(store::job_list(&fresh).unwrap().is_empty());
        }
        std::fs::write(&file, &original).unwrap();
        std::fs::write(directory.join("batch-00000001.parquet"), b"damaged").unwrap();
        assert!(recovery::verify_directory(&directory, None).is_err());
        assert!(recovery::import(&fresh, &directory, None).is_err());
        assert!(store::job_list(&fresh).unwrap().is_empty());
    }

    #[tokio::test]
    async fn standalone_recovery_handles_empty_archives_and_rejects_partial_jobs() {
        use crate::archive::recovery;
        let (_temp, paths, job) = fixture();
        let directory = job.plan.destination_path.join(&job.id);
        pending(&paths, &job);
        assert!(recovery::verify_directory(&directory, None).is_err());
        // Remove the synthetic pending record/file before exercising an empty export.
        let conn = store::open(&paths, true).unwrap();
        conn.execute("DELETE FROM archive_objects WHERE job_id=?1", [&job.id])
            .unwrap();
        conn.execute(
            "UPDATE archive_checkpoints SET upper_key=NULL WHERE job_id=?1",
            [&job.id],
        )
        .unwrap();
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        let verified = recovery::verify_directory(&directory, None).unwrap();
        assert!(verified.verified);
        assert_eq!(verified.rows, 0);
        assert_eq!(verified.objects, 0);
    }

    #[test]
    fn staging_dry_run_excludes_references_and_refuses_active_workers() {
        use crate::archive::recovery;
        let (_temp, paths, job) = fixture();
        let referenced = pending(&paths, &job);
        let directory = job.plan.destination_path.join(&job.id);
        let orphan = directory.join(format!(".staged-{}.parquet", uuid::Uuid::new_v4()));
        std::fs::write(&orphan, b"orphan").unwrap();
        std::fs::write(directory.join("unrelated.txt"), b"keep").unwrap();
        let guard = journal::lock(&paths, &job.id).unwrap();
        assert!(recovery::staging_candidates(&paths, &job.id).is_err());
        drop(guard);
        let report = recovery::staging_candidates(&paths, &job.id).unwrap();
        assert!(report.dry_run);
        assert_eq!(report.candidates, vec![orphan.clone()]);
        assert!(orphan.exists());
        assert!(
            job.plan
                .destination_path
                .join(referenced.staged_key)
                .exists()
        );
    }

    #[tokio::test]
    async fn v7_upgrade_preserves_original_verification_basis() {
        let (_temp, paths, job) = fixture();
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        let conn = rusqlite::Connection::open(paths.database()).unwrap();
        conn.execute_batch("DROP TABLE IF EXISTS retention_events; DROP TABLE IF EXISTS archive_disposals; DROP TABLE IF EXISTS retention_holds; DROP TRIGGER IF EXISTS monitor_jobs_insert; DROP TRIGGER IF EXISTS monitor_jobs_update; DROP TRIGGER IF EXISTS monitor_archive_queue_insert; DROP TRIGGER IF EXISTS monitor_archive_queue_update; DROP TRIGGER IF EXISTS monitor_recurring_archives_insert; DROP TRIGGER IF EXISTS monitor_recurring_archives_update; DROP TABLE IF EXISTS operational_events; ALTER TABLE jobs DROP COLUMN imported_root; DROP TABLE recurring_group_members; DROP TABLE recurring_group_reservations; DROP TABLE recurring_groups; DROP TABLE recurring_archives; DROP TABLE archive_queue; DROP TABLE archive_deletion_batches; DROP TABLE archive_deletions; DELETE FROM schema_migrations WHERE version>=8;").unwrap();
        assert!(store::job_show(&paths, &job.id).is_err());
        state::initialize(&paths, "test").unwrap();
        let upgraded = store::job_show(&paths, &job.id).unwrap();
        assert!(!upgraded.imported);
        assert_eq!(upgraded.storage_root, job.plan.destination_path);
        assert_eq!(
            verifier::verify(&paths, &job.id).unwrap().integrity_basis,
            "existing_local_journal"
        );
    }
    #[tokio::test]
    async fn progress_reports_only_committed_rows_and_finishes_with_saved_totals() {
        let (_temp, paths, job) = fixture();
        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = events.clone();
        let observer: Observer = std::sync::Arc::new(move |_, progress| {
            captured.lock().unwrap().push(progress.clone());
        });
        let complete = execute_observed(
            &paths,
            &job.id,
            &mut reader(),
            &job.execution,
            &Shutdown::default(),
            Instant::now(),
            Some(observer),
        )
        .await
        .unwrap();
        let events = events.lock().unwrap();
        let first_publish = events
            .iter()
            .find(|p| p.stage == Stage::Publishing)
            .unwrap();
        assert_eq!(first_publish.rows_committed, 0);
        assert!(
            events
                .iter()
                .any(|p| p.stage == Stage::Reading && p.rows_committed == 2)
        );
        let final_progress = complete.progress.unwrap();
        assert_eq!(final_progress.stage, Stage::Completed);
        assert_eq!(final_progress.rows_committed, complete.rows_processed);
        assert_eq!(final_progress.bytes_committed, complete.bytes_written);
        assert!(final_progress.recent_rows_per_second.is_finite());
        assert!(final_progress.recent_rows_per_second > 0.0);
        assert!(
            events
                .windows(2)
                .all(|p| p[0].elapsed_seconds <= p[1].elapsed_seconds)
        );
    }

    struct FailingReader;
    impl ArchiveSource for FailingReader {
        async fn upper_key(&mut self, _: &ArchivePlan) -> Result<Option<ArchiveKey>, Error> {
            unreachable!()
        }
        async fn read_batch(
            &mut self,
            _: &ArchivePlan,
            _: Option<ArchiveKey>,
            _: ArchiveKey,
        ) -> Result<Option<DataBatch>, Error> {
            Err(Error::Filesystem {
                path: "PRIVATE_ROW_OR_PASSWORD".into(),
                source: std::io::Error::other("PRIVATE_ROW_OR_PASSWORD"),
            })
        }
    }
    #[tokio::test]
    async fn failure_is_safe_persisted_and_cleared_on_successful_retry() {
        let (_temp, paths, job) = fixture();
        let error = execute(&paths, &job.id, &mut FailingReader)
            .await
            .unwrap_err();
        assert!(!error.to_string().contains("PRIVATE_ROW_OR_PASSWORD"));
        let failed = store::job_show(&paths, &job.id).unwrap();
        let json = serde_json::to_string(&failed).unwrap();
        assert!(!json.contains("PRIVATE_ROW_OR_PASSWORD"));
        assert_eq!(failed.status, store::JobStatus::Failed);
        assert_eq!(failed.progress.unwrap().stage, Stage::Failed);
        let failure = failed.failure.unwrap();
        assert_eq!(failure.category, crate::error::FailureCategory::Storage);
        assert!(!failure.retryable);
        assert!(!failure.next_step.is_empty());
        journal::restart(&paths, &job.id).unwrap();
        let completed = execute(&paths, &job.id, &mut reader()).await.unwrap();
        assert!(completed.failure.is_none());
        assert!(completed.error.is_none());
        assert_eq!(completed.rows_processed, 3);
    }

    #[tokio::test]
    async fn populated_v6_upgrade_preserves_archive_and_starts_without_diagnostics() {
        let (_temp, paths, job) = fixture();
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        let conn = rusqlite::Connection::open(paths.database()).unwrap();
        conn.execute_batch("DROP TABLE IF EXISTS retention_events; DROP TABLE IF EXISTS archive_disposals; DROP TABLE IF EXISTS retention_holds; DROP TRIGGER IF EXISTS monitor_jobs_insert; DROP TRIGGER IF EXISTS monitor_jobs_update; DROP TRIGGER IF EXISTS monitor_archive_queue_insert; DROP TRIGGER IF EXISTS monitor_archive_queue_update; DROP TRIGGER IF EXISTS monitor_recurring_archives_insert; DROP TRIGGER IF EXISTS monitor_recurring_archives_update; DROP TABLE IF EXISTS operational_events; ALTER TABLE jobs DROP COLUMN imported_root; ALTER TABLE jobs DROP COLUMN progress_json; ALTER TABLE jobs DROP COLUMN failure_json; DROP TABLE recurring_group_members; DROP TABLE recurring_group_reservations; DROP TABLE recurring_groups; DROP TABLE recurring_archives; DROP TABLE archive_queue; DROP TABLE archive_deletion_batches; DROP TABLE archive_deletions; DELETE FROM schema_migrations WHERE version>=7;").unwrap();
        assert!(store::job_show(&paths, &job.id).is_err());
        state::initialize(&paths, "test").unwrap();
        let upgraded = store::job_show(&paths, &job.id).unwrap();
        assert!(upgraded.progress.is_none());
        assert!(upgraded.failure.is_none());
        assert_eq!(upgraded.rows_processed, 3);
        assert!(verifier::verify(&paths, &job.id).unwrap().verified);
    }
    #[tokio::test]
    async fn exact_row_budget_pauses_and_resumes_without_gaps() {
        let (_temp, paths, job) = fixture();
        let controls = ExecutionControls {
            max_rows: Some(1),
            ..Default::default()
        };
        journal::execution(&paths, &job.id, &controls).unwrap();
        for expected in 1..=3 {
            if expected > 1 {
                journal::restart(&paths, &job.id).unwrap();
            }
            let mut source = reader();
            let stopped = execute(&paths, &job.id, &mut source).await.unwrap();
            assert_eq!(stopped.status, store::JobStatus::Paused);
            assert_eq!(stopped.rows_processed, expected);
            assert_eq!(source.calls.len(), 1);
            assert_eq!(stopped.execution.max_rows, Some(1));
            assert!(
                !job.plan
                    .destination_path
                    .join(&job.id)
                    .join("manifest.json")
                    .exists()
            );
        }
        journal::restart(&paths, &job.id).unwrap();
        let completed = execute(&paths, &job.id, &mut reader()).await.unwrap();
        assert_eq!(completed.status, store::JobStatus::Completed);
        assert_eq!(completed.rows_processed, 3);
        verifier::verify(&paths, &job.id).unwrap();
    }
    #[tokio::test]
    async fn shutdown_during_read_finishes_only_the_inflight_batch() {
        struct Interrupting {
            inner: Reader,
            shutdown: Shutdown,
        }
        impl ArchiveSource for Interrupting {
            async fn upper_key(&mut self, _: &ArchivePlan) -> Result<Option<ArchiveKey>, Error> {
                unreachable!()
            }
            async fn read_batch(
                &mut self,
                plan: &ArchivePlan,
                last: Option<ArchiveKey>,
                upper: ArchiveKey,
            ) -> Result<Option<DataBatch>, Error> {
                let result = self.inner.read_batch(plan, last, upper).await;
                self.shutdown.request();
                result
            }
        }
        let (_temp, paths, job) = fixture();
        let shutdown = Shutdown::default();
        let mut source = Interrupting {
            inner: reader(),
            shutdown: shutdown.clone(),
        };
        let stopped = execute_controlled(
            &paths,
            &job.id,
            &mut source,
            &ExecutionControls::default(),
            &shutdown,
            Instant::now(),
        )
        .await
        .unwrap();
        assert_eq!(stopped.status, store::JobStatus::Paused);
        assert_eq!(stopped.rows_processed, 2);
        assert_eq!(source.inner.calls.len(), 1);
        assert_eq!(stopped.error.as_deref(), Some("shutdown requested"));
        journal::restart(&paths, &job.id).unwrap();
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        verifier::verify(&paths, &job.id).unwrap();
    }

    #[tokio::test]
    async fn time_shutdown_space_and_pending_budget_stop_safely() {
        let (_temp, paths, job) = fixture();
        let mut source = reader();
        let controls = ExecutionControls {
            max_duration_seconds: Some(1),
            ..Default::default()
        };
        let stopped = execute_controlled(
            &paths,
            &job.id,
            &mut source,
            &controls,
            &Shutdown::default(),
            Instant::now() - Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(stopped.status, store::JobStatus::Paused);
        assert!(source.calls.is_empty());
        journal::restart(&paths, &job.id).unwrap();
        let shutdown = Shutdown::default();
        shutdown.request();
        execute_controlled(
            &paths,
            &job.id,
            &mut source,
            &ExecutionControls::default(),
            &shutdown,
            Instant::now(),
        )
        .await
        .unwrap();
        assert!(source.calls.is_empty());
        journal::restart(&paths, &job.id).unwrap();
        let controls = ExecutionControls {
            minimum_free_bytes: u64::MAX,
            ..Default::default()
        };
        execute_controlled(
            &paths,
            &job.id,
            &mut source,
            &controls,
            &Shutdown::default(),
            Instant::now(),
        )
        .await
        .unwrap();
        assert!(source.calls.is_empty());
        journal::restart(&paths, &job.id).unwrap();
        pending(&paths, &job);
        let controls = ExecutionControls {
            max_rows: Some(1),
            ..Default::default()
        };
        let stopped = execute_controlled(
            &paths,
            &job.id,
            &mut source,
            &controls,
            &Shutdown::default(),
            Instant::now(),
        )
        .await
        .unwrap();
        assert_eq!(stopped.rows_processed, 0);
        assert_eq!(stopped.status, store::JobStatus::Paused);
        assert!(source.calls.is_empty());
        journal::restart(&paths, &job.id).unwrap();
        execute(&paths, &job.id, &mut source).await.unwrap();
        verifier::verify(&paths, &job.id).unwrap();
    }

    #[tokio::test]
    async fn batch_delay_is_applied_and_populated_v5_upgrade_preserves_archive() {
        let (_temp, paths, job) = fixture();
        let controls = ExecutionControls {
            batch_delay_ms: 60,
            ..Default::default()
        };
        let start = Instant::now();
        execute_controlled(
            &paths,
            &job.id,
            &mut reader(),
            &controls,
            &Shutdown::default(),
            start,
        )
        .await
        .unwrap();
        assert!(start.elapsed() >= Duration::from_millis(120));
        let conn = rusqlite::Connection::open(paths.database()).unwrap();
        conn.execute_batch("DROP TABLE IF EXISTS retention_events; DROP TABLE IF EXISTS archive_disposals; DROP TABLE IF EXISTS retention_holds; DROP TRIGGER IF EXISTS monitor_jobs_insert; DROP TRIGGER IF EXISTS monitor_jobs_update; DROP TRIGGER IF EXISTS monitor_archive_queue_insert; DROP TRIGGER IF EXISTS monitor_archive_queue_update; DROP TRIGGER IF EXISTS monitor_recurring_archives_insert; DROP TRIGGER IF EXISTS monitor_recurring_archives_update; DROP TABLE IF EXISTS operational_events; ALTER TABLE jobs DROP COLUMN imported_root; ALTER TABLE jobs DROP COLUMN progress_json; ALTER TABLE jobs DROP COLUMN failure_json; ALTER TABLE jobs DROP COLUMN execution_json; DROP TABLE recurring_group_members; DROP TABLE recurring_group_reservations; DROP TABLE recurring_groups; DROP TABLE recurring_archives; DROP TABLE archive_queue; DROP TABLE archive_deletion_batches; DROP TABLE archive_deletions; DELETE FROM schema_migrations WHERE version>=6;").unwrap();
        state::initialize(&paths, "upgrade").unwrap();
        verifier::verify(&paths, &job.id).unwrap();
        assert_eq!(store::job_show(&paths, &job.id).unwrap().rows_processed, 3);
        let violations: i64 = conn
            .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(violations, 0);
    }
    #[test]
    fn policy_lock_and_repeat_guards_cover_all_prior_states() {
        let (_temp, paths, job) = fixture();
        let guard = journal::policy_lock(&paths, &job.plan.policy.id).unwrap();
        assert!(journal::policy_lock(&paths, &job.plan.policy.id).is_err());
        assert!(journal::policy_lock(&paths, &uuid::Uuid::new_v4().to_string()).is_ok());
        assert!(check_prior_runs(&paths, &job.plan.policy.id, true).is_err());
        drop(guard);
        assert!(journal::policy_lock(&paths, &job.plan.policy.id).is_ok());
        store::job_finish(&paths, &job.id, Some("test failure")).unwrap();
        assert!(check_prior_runs(&paths, &job.plan.policy.id, false).is_err());
        assert!(check_prior_runs(&paths, &job.plan.policy.id, true).is_ok());
        journal::restart(&paths, &job.id).unwrap();
        store::job_finish(&paths, &job.id, None).unwrap();
        assert!(check_prior_runs(&paths, &job.plan.policy.id, false).is_err());
        assert!(check_prior_runs(&paths, &job.plan.policy.id, true).is_ok());
    }

    #[tokio::test]
    async fn resume_requires_confirmation_before_modifying_job() {
        let (_temp, paths, job) = fixture();
        store::job_finish(&paths, &job.id, Some("original failure")).unwrap();
        let error = resume(&paths, &job.id, false).await.unwrap_err();
        assert!(error.to_string().contains("--confirm-original-source"));
        let after = store::job_show(&paths, &job.id).unwrap();
        assert_eq!(after.status, store::JobStatus::Failed);
        assert_eq!(after.error.as_deref(), Some("original failure"));
    }
    #[test]
    fn migration_preserves_legacy_jobs_and_explains_recovery_limit() {
        let (_temp, paths, job) = fixture();
        store::job_finish(&paths, &job.id, None).unwrap();
        let installation = state::status(&paths).unwrap();
        let conn = rusqlite::Connection::open(paths.database()).unwrap();
        conn.execute_batch("DROP TABLE archive_objects; DROP TABLE archive_checkpoints; ALTER TABLE jobs RENAME TO saved_jobs;").unwrap();
        let old = include_str!("../../migrations/0004_archive.sql");
        let start = old.find("CREATE TABLE jobs").unwrap();
        conn.execute_batch(&old[start..]).unwrap();
        conn.execute_batch("DROP TABLE IF EXISTS retention_events; DROP TABLE IF EXISTS archive_disposals; DROP TABLE IF EXISTS retention_holds; DROP TRIGGER IF EXISTS monitor_jobs_insert; DROP TRIGGER IF EXISTS monitor_jobs_update; DROP TRIGGER IF EXISTS monitor_archive_queue_insert; DROP TRIGGER IF EXISTS monitor_archive_queue_update; DROP TRIGGER IF EXISTS monitor_recurring_archives_insert; DROP TRIGGER IF EXISTS monitor_recurring_archives_update; DROP TABLE IF EXISTS operational_events; INSERT INTO jobs SELECT id,policy_name,plan_json,status,started_at,completed_at,rows_processed,bytes_written,objects_created,last_key,error FROM saved_jobs; DROP TABLE saved_jobs; DROP TABLE recurring_group_members; DROP TABLE recurring_group_reservations; DROP TABLE recurring_groups; DROP TABLE recurring_archives; DROP TABLE archive_queue; DROP TABLE archive_deletion_batches; DROP TABLE archive_deletions; DELETE FROM schema_migrations WHERE version>=5;").unwrap();
        state::initialize(&paths, "upgraded").unwrap();
        assert_eq!(state::status(&paths).unwrap(), installation);
        let preserved = store::job_show(&paths, &job.id).unwrap();
        assert_eq!(preserved.status, store::JobStatus::Completed);
        assert_eq!(preserved.plan.cutoff_utc, job.plan.cutoff_utc);
        assert!(
            verifier::verify(&paths, &job.id)
                .unwrap_err()
                .to_string()
                .contains("legacy")
        );
    }
    #[test]
    fn subprocess_lock_helper() {
        let Ok(directory) = std::env::var("COLDCTL_INTERNAL_LOCK_TEST") else {
            return;
        };
        let id = std::env::var("COLDCTL_INTERNAL_LOCK_ID").unwrap();
        let paths = StatePaths::resolve(Some(std::path::Path::new(&directory))).unwrap();
        let _guard = journal::lock(&paths, &id).unwrap();
        std::fs::write(paths.data_dir.join("lock-ready"), b"ready").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(30));
    }
    #[test]
    fn killed_worker_releases_lock_for_another_process() {
        let (_temp, paths, job) = fixture();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "archive::executor::tests::subprocess_lock_helper",
            ])
            .env("COLDCTL_INTERNAL_LOCK_TEST", &paths.data_dir)
            .env("COLDCTL_INTERNAL_LOCK_ID", &job.id)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let ready = paths.data_dir.join("lock-ready");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !ready.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let was_ready = ready.exists();
        let was_locked = journal::lock(&paths, &job.id).is_err();
        let _ = child.kill();
        child.wait().unwrap();
        assert!(was_ready && was_locked);
        assert!(journal::lock(&paths, &job.id).is_ok());
    }
    fn pending(paths: &StatePaths, job: &store::Job) -> journal::Entry {
        let dest = LocalDestination::new(job.plan.destination_path.clone()).unwrap();
        let batch = DataBatch {
            rows: vec![vec![Some("1".into())], vec![Some("2".into())]],
            last_key: 2.into(),
        };
        let file = parquet::encode(&job.plan.columns, &batch).unwrap();
        let staged_key = format!("{}/.staged-{}.parquet", job.id, uuid::Uuid::new_v4());
        let obj = dest.put_file(&staged_key, file.path()).unwrap();
        let entry = journal::Entry {
            batch: ManifestObject {
                object: StoredObject {
                    key: format!("{}/batch-00000001.parquet", job.id),
                    bytes: obj.bytes,
                    sha256: obj.sha256,
                    version: None,
                },
                rows: 2,
                last_key: 2.into(),
            },
            staged_key,
        };
        journal::prepare(paths, &job.id, 1, &entry).unwrap();
        entry
    }

    #[tokio::test]
    async fn bson_object_ids_survive_publication_retry_and_state_loss() {
        use crate::{archive::recovery, format::bson as codec};
        use bson::{DateTime, doc, oid::ObjectId};
        struct Documents {
            rows: Vec<Vec<Option<String>>>,
            calls: Vec<Option<ArchiveKey>>,
        }
        impl ArchiveSource for Documents {
            async fn upper_key(&mut self, _: &ArchivePlan) -> Result<Option<ArchiveKey>, Error> {
                panic!("resume must retain the frozen upper bound")
            }
            async fn read_batch(
                &mut self,
                plan: &ArchivePlan,
                last: Option<ArchiveKey>,
                upper: ArchiveKey,
            ) -> Result<Option<DataBatch>, Error> {
                self.calls.push(last);
                let mut selected = Vec::new();
                let mut final_key = None;
                for row in &self.rows {
                    let key = codec::key(row[0].as_deref().unwrap())?;
                    if last.is_none_or(|last| key.follows(last)) && key.within(upper) {
                        selected.push(row.clone());
                        final_key = Some(key);
                        if selected.len() == plan.policy.config.batch_size as usize {
                            break;
                        }
                    }
                }
                Ok(final_key.map(|last_key| DataBatch {
                    rows: selected,
                    last_key,
                }))
            }
        }
        for published in [false, true] {
            let (temp, paths, old) = fixture();
            let mut plan = old.plan;
            plan.connector_pin = Some(coldctl_connector_protocol::model::ConnectorPin {
                id: "mongodb".into(),
                version: "0.1.1".into(),
                sha256: "a".repeat(64),
            });
            plan.primary_key = "_id".into();
            plan.columns = codec::columns();
            // Keys share the first eight bytes; the low 32 bits must not disappear.
            let ids = [1u8, 2, 3].map(|last| {
                let mut bytes = [255; 12];
                bytes[11] = last;
                ObjectId::from_bytes(bytes)
            });
            let rows = ids.iter().map(|id| {
                let bytes = bson::to_vec(&doc! {"_id": id, "created_at": DateTime::from_millis(0), "nested": {"nullable": bson::Bson::Null}, "wide": i64::MAX}).unwrap();
                codec::encode(&bytes, "created_at").unwrap()
            }).collect::<Vec<_>>();
            let job = store::job_create(
                &paths,
                &plan,
                "document-source",
                "collection-uuid",
                Some(ArchiveKey::object_id(ids[2].bytes())),
                &ExecutionControls::default(),
            )
            .unwrap();
            let destination = LocalDestination::new(plan.destination_path.clone()).unwrap();
            let batch = DataBatch {
                rows: rows[..2].to_vec(),
                last_key: ArchiveKey::object_id(ids[1].bytes()),
            };
            let file = parquet::encode(&plan.columns, &batch).unwrap();
            let staged_key = format!("{}/.staged-{}.parquet", job.id, uuid::Uuid::new_v4());
            let object = destination.put_file(&staged_key, file.path()).unwrap();
            let entry = journal::Entry {
                batch: ManifestObject {
                    object: StoredObject {
                        key: format!("{}/batch-00000001.parquet", job.id),
                        bytes: object.bytes,
                        sha256: object.sha256,
                        version: None,
                    },
                    rows: 2,
                    last_key: batch.last_key,
                },
                staged_key,
            };
            journal::prepare(&paths, &job.id, 1, &entry).unwrap();
            if published {
                publish(
                    &destination,
                    &entry.batch.object,
                    &destination.object_path(&entry.staged_key).unwrap(),
                )
                .unwrap();
            }
            // Simulate a fresh worker after losing the publish acknowledgment.
            let mut reader = Documents {
                rows,
                calls: Vec::new(),
            };
            let finished = execute(&paths, &job.id, &mut reader).await.unwrap();
            assert_eq!(finished.rows_processed, 3);
            assert_eq!(finished.objects_created, 2);
            assert_eq!(
                finished.last_key,
                Some(ArchiveKey::object_id(ids[2].bytes()))
            );
            assert_eq!(reader.calls[0], Some(batch.last_key));
            verifier::verify(&paths, &job.id).unwrap();
            let directory = plan.destination_path.join(&job.id);
            assert_eq!(recovery::inspect(&directory).unwrap().format_version, 4);
            let fresh = StatePaths::resolve(Some(&temp.path().join("fresh-state"))).unwrap();
            state::initialize(&fresh, "test").unwrap();
            let imported = recovery::import(&fresh, &directory, None).unwrap();
            assert_eq!(imported.last_key, finished.last_key);
            assert_eq!(verifier::verify(&fresh, &job.id).unwrap().rows, 3);
            // Even a plausible ObjectId cannot replace the integer domain in old archives.
            let mut manifest: serde_json::Value =
                serde_json::from_slice(&std::fs::read(directory.join("manifest.json")).unwrap())
                    .unwrap();
            manifest["format_version"] = 3.into();
            assert!(serde_json::to_vec(&manifest).is_ok());
            std::fs::write(
                directory.join("manifest.json"),
                serde_json::to_vec(&manifest).unwrap(),
            )
            .unwrap();
            assert!(recovery::inspect(&directory).is_err());
        }
    }
    #[tokio::test]
    async fn recovers_prepared_and_published_batches_without_rereading_or_duplicates() {
        for already_published in [false, true] {
            let (_temp, paths, job) = fixture();
            let entry = pending(&paths, &job);
            let dest = LocalDestination::new(job.plan.destination_path.clone()).unwrap();
            if already_published {
                publish(
                    &dest,
                    &entry.batch.object,
                    &dest.object_path(&entry.staged_key).unwrap(),
                )
                .unwrap();
                std::fs::remove_file(dest.object_path(&entry.staged_key).unwrap()).unwrap();
            }
            let mut input = reader();
            let result = execute(&paths, &job.id, &mut input).await.unwrap();
            assert_eq!(result.status, store::JobStatus::Completed);
            assert_eq!(result.rows_processed, 3);
            assert_eq!(result.objects_created, 2);
            assert_eq!(input.calls, [(Some(2), 3), (Some(3), 3)]);
            verifier::verify(&paths, &job.id).unwrap();
            assert!(
                store::job_show(&paths, &job.id)
                    .unwrap()
                    .verified_at
                    .is_some()
            );
        }
    }
    fn memory_job(
        versioned: bool,
    ) -> (
        tempfile::TempDir,
        StatePaths,
        store::Job,
        crate::destination::memory::VersionedMemory,
    ) {
        memory_job_with(versioned, false)
    }
    fn memory_job_with(
        versioned: bool,
        inconsistent: bool,
    ) -> (
        tempfile::TempDir,
        StatePaths,
        store::Job,
        crate::destination::memory::VersionedMemory,
    ) {
        let (temp, paths, old) = fixture();
        let config = crate::destination::memory::MemoryConfig {
            name: uuid::Uuid::new_v4().to_string(),
            versioned,
            inconsistent,
        };
        let mut plan = old.plan;
        plan.destination_config = Some(crate::destination::DestinationConfig::Memory(
            config.clone(),
        ));
        let job = store::job_create(
            &paths,
            &plan,
            "source",
            "identity",
            Some(3.into()),
            &ExecutionControls::default(),
        )
        .unwrap();
        (temp, paths, job, config.build())
    }
    #[tokio::test]
    async fn versioned_archives_bind_deletion_evidence_and_reads_to_recorded_versions() {
        let (_temp, paths, job, bucket) = memory_job(true);
        let complete = execute(&paths, &job.id, &mut reader()).await.unwrap();
        assert_eq!(complete.status, store::JobStatus::Completed);
        let (entry, _) = journal::entry(&paths, &job.id, 1).unwrap().unwrap();
        let recorded = entry.batch.object.version.clone().expect("batch version");
        assert!(
            journal::load(&paths, &job.id)
                .unwrap()
                .manifest
                .unwrap()
                .version
                .is_some()
        );
        // Recorded versions alone are not evidence: the first deletion run verifies fully.
        assert_eq!(
            verifier::verify_for_deletion(&paths, &job.id).unwrap(),
            "full_content"
        );
        assert_eq!(
            verifier::verify_for_deletion(&paths, &job.id).unwrap(),
            "version_bound_incremental"
        );
        // Another actor replaces the key. Evidence and reads stay on the verified version.
        bucket.overwrite(&entry.batch.object.key, b"replacement at the same key");
        assert_eq!(
            verifier::verify_for_deletion(&paths, &job.id).unwrap(),
            "version_bound_incremental"
        );
        assert_eq!(
            crate::source::postgres_restore::read_batch(&paths, &complete, 1).unwrap(),
            vec![vec![Some("1".into())], vec![Some("2".into())]]
        );
        assert!(verifier::verify(&paths, &job.id).unwrap().verified);
        // A vanished recorded version is an error, never a silent fallback.
        bucket.delete_version(&entry.batch.object.key, Some(&recorded));
        assert!(verifier::verify_for_deletion(&paths, &job.id).is_err());
        assert!(crate::source::postgres_restore::read_batch(&paths, &complete, 1).is_err());
    }
    #[tokio::test]
    async fn unversioned_and_local_archives_fall_back_to_full_verification() {
        let (_temp, paths, job, bucket) = memory_job(false);
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        let (entry, _) = journal::entry(&paths, &job.id, 1).unwrap().unwrap();
        assert!(entry.batch.object.version.is_none());
        for _ in 0..2 {
            assert_eq!(
                verifier::verify_for_deletion(&paths, &job.id).unwrap(),
                "full_content"
            );
        }
        // Without version identity, full verification is what catches a replacement.
        bucket.overwrite(&entry.batch.object.key, b"replacement at the same key");
        assert!(verifier::verify_for_deletion(&paths, &job.id).is_err());
        let (_temp, paths, job) = fixture();
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        verifier::verify(&paths, &job.id).unwrap();
        assert_eq!(
            verifier::verify_for_deletion(&paths, &job.id).unwrap(),
            "full_content"
        );
    }
    #[tokio::test]
    async fn contradictory_provider_versions_are_not_used_as_evidence() {
        // Like the GCS emulator: the read-back reports another version than the
        // write did. Publication succeeds; the object stays on full verification.
        let (_temp, paths, job, _bucket) = memory_job_with(true, true);
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        let (entry, _) = journal::entry(&paths, &job.id, 1).unwrap().unwrap();
        assert!(entry.batch.object.version.is_none());
        for _ in 0..2 {
            assert_eq!(
                verifier::verify_for_deletion(&paths, &job.id).unwrap(),
                "full_content"
            );
        }
    }
    #[tokio::test]
    async fn recovered_publication_records_the_version_it_read_back() {
        let (_temp, paths, job, _bucket) = memory_job(true);
        let entry = pending(&paths, &job);
        let sink = crate::destination::for_job(&job).unwrap();
        let local = LocalDestination::new(job.plan.destination_path.clone()).unwrap();
        // Upload succeeds, then the worker dies before the checkpoint commit.
        let published = publish(
            sink.as_ref(),
            &entry.batch.object,
            &local.object_path(&entry.staged_key).unwrap(),
        )
        .unwrap();
        assert!(published.is_some());
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        let (committed, _) = journal::entry(&paths, &job.id, 1).unwrap().unwrap();
        assert_eq!(committed.batch.object.version, published);
    }
    #[tokio::test]
    async fn recovers_manifest_publication_without_reading_source() {
        for already_published in [false, true] {
            let (_temp, paths, job) = fixture();
            let entry = pending(&paths, &job);
            let dest = LocalDestination::new(job.plan.destination_path.clone()).unwrap();
            publish(
                &dest,
                &entry.batch.object,
                &dest.object_path(&entry.staged_key).unwrap(),
            )
            .unwrap();
            journal::commit(&paths, &job.id, 1, &entry).unwrap();
            let file = manifest_file(&paths, &job.id, &job.plan, Some(3.into())).unwrap();
            let (bytes, sha256) = fingerprint(file.path()).unwrap();
            let object = StoredObject {
                key: format!("{}/manifest.json", job.id),
                bytes,
                sha256,
                version: None,
            };
            journal::manifest(&paths, &job.id, &object).unwrap();
            if already_published {
                publish(&dest, &object, file.path()).unwrap();
            }
            let mut input = reader();
            execute(&paths, &job.id, &mut input).await.unwrap();
            assert!(input.calls.is_empty());
            verifier::verify(&paths, &job.id).unwrap();
        }
    }
    #[tokio::test]
    async fn cancellation_commits_inflight_batch_and_resume_keeps_bounds() {
        let (_temp, paths, job) = fixture();
        let guard = journal::lock(&paths, &job.id).unwrap();
        assert!(journal::lock(&paths, &job.id).is_err());
        let mut input = Reader {
            calls: vec![],
            cancel: Some((
                StatePaths::resolve(Some(&paths.data_dir)).unwrap(),
                job.id.clone(),
            )),
        };
        let stopped = execute(&paths, &job.id, &mut input).await.unwrap();
        assert_eq!(stopped.status, store::JobStatus::Cancelled);
        assert_eq!(stopped.rows_processed, 2);
        assert!(
            !job.plan
                .destination_path
                .join(&job.id)
                .join("manifest.json")
                .exists()
        );
        drop(guard);
        let _new_guard = journal::lock(&paths, &job.id).unwrap();
        journal::restart(&paths, &job.id).unwrap();
        let mut input = reader();
        let completed = execute(&paths, &job.id, &mut input).await.unwrap();
        assert_eq!(completed.rows_processed, 3);
        assert_eq!(input.calls[0], (Some(2), 3));
    }
    #[tokio::test]
    async fn corruption_is_not_overwritten_and_failed_verification_revokes_timestamp() {
        let (_temp, paths, job) = fixture();
        execute(&paths, &job.id, &mut reader()).await.unwrap();
        verifier::verify(&paths, &job.id).unwrap();
        let file = job
            .plan
            .destination_path
            .join(&job.id)
            .join("batch-00000001.parquet");
        std::fs::write(&file, b"damaged").unwrap();
        assert!(verifier::verify(&paths, &job.id).is_err());
        let failed = store::job_show(&paths, &job.id).unwrap();
        assert_eq!(failed.status, store::JobStatus::Completed);
        assert_eq!(
            failed.failure.unwrap().category,
            crate::error::FailureCategory::Corruption
        );
        assert_eq!(failed.progress.unwrap().stage, Stage::VerificationFailed);
        assert!(
            store::job_show(&paths, &job.id)
                .unwrap()
                .verified_at
                .is_none()
        );
        assert!(resume(&paths, &job.id, false).await.is_err());
        assert_eq!(std::fs::read(file).unwrap(), b"damaged");
    }
    #[tokio::test]
    async fn missing_pending_files_fail_instead_of_skipping_rows() {
        let (_temp, paths, job) = fixture();
        let entry = pending(&paths, &job);
        std::fs::remove_file(job.plan.destination_path.join(entry.staged_key)).unwrap();
        let mut input = reader();
        assert!(execute(&paths, &job.id, &mut input).await.is_err());
        assert!(input.calls.is_empty());
        let failed = store::job_show(&paths, &job.id).unwrap();
        assert_eq!(failed.status, store::JobStatus::Failed);
        assert_eq!(failed.rows_processed, 0);
    }
}
