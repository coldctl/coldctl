use super::*;
use crate::archive::{
    controls::ExecutionControls,
    executor::{execute, tests as executor},
    verifier,
};
use crate::destination::{DestinationConfig, memory::MemoryConfig};
use std::cell::Cell;

/// A completed, archived job whose policy keeps archives `days` after the
/// fixture cutoff (2025-01-01), optionally on another destination.
async fn archived(
    days: Option<i32>,
    destination: Option<DestinationConfig>,
) -> (tempfile::TempDir, StatePaths, Job) {
    let (temp, paths, old) = executor::fixture();
    let mut plan = old.plan;
    plan.policy.config.keep_archive_days = days;
    plan.destination_config = destination;
    let job = store::job_create(
        &paths,
        &plan,
        "source",
        "identity",
        Some(3.into()),
        &ExecutionControls::default(),
    )
    .unwrap();
    let done = execute(&paths, &job.id, &mut executor::reader())
        .await
        .unwrap();
    assert_eq!(done.status, JobStatus::Completed);
    (temp, paths, done)
}
fn state_of(paths: &StatePaths, id: &str) -> JobRetention {
    status(paths)
        .unwrap()
        .into_iter()
        .find(|r| r.job_id == id)
        .unwrap()
}

#[tokio::test]
async fn local_archive_is_held_then_disposed_with_a_signed_record_after_its_date() {
    let (_temp, paths, job) = archived(Some(1), None).await;
    let root = job.plan.destination_path.clone();
    let report = state_of(&paths, &job.id);
    assert_eq!(report.retain_until.as_deref(), Some("2025-01-02T00:00:00Z"));
    assert_eq!(report.state, State::Blocked, "{:?}", report.reason);
    assert!(report.reason.unwrap().contains("never verified"));

    assert!(verifier::verify(&paths, &job.id).unwrap().verified);
    assert_eq!(state_of(&paths, &job.id).state, State::Expired);

    // A hold on the policy blocks disposal of every job archived under it.
    let held = hold_create(&paths, "case-17", HoldScope::Policy, "test", "litigation").unwrap();
    assert_eq!(
        held.objects_changed, 0,
        "local storage has no storage holds"
    );
    let report = state_of(&paths, &job.id);
    assert_eq!(report.state, State::Held);
    assert_eq!(report.holds, ["case-17"]);
    assert!(dispose(&paths, None, true).unwrap().is_empty());
    assert!(dispose(&paths, Some(&job.id), true).is_err());
    assert!(
        hold_create(&paths, "case-17", HoldScope::Job, &job.id, "again").is_err(),
        "active hold names are unique"
    );
    hold_release(&paths, "case-17", "case closed").unwrap();
    assert!(hold_release(&paths, "case-17", "twice").is_err());

    // A dry run changes nothing.
    let planned = dispose(&paths, None, false).unwrap();
    assert_eq!(planned.len(), 1);
    assert!(!planned[0].disposed);
    assert_eq!(planned[0].objects, 3);
    assert!(root.join(&job.id).join("manifest.json").exists());

    let done = dispose(&paths, None, true).unwrap();
    assert!(done[0].disposed);
    assert!(
        !root.join(&job.id).exists(),
        "batches, manifest and job folder are gone"
    );
    let record: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.join("disposals").join(format!("{}.json", job.id))).unwrap(),
    )
    .unwrap();
    assert_eq!(record["kind"], "coldctl-disposal");
    assert_eq!(record["retain_until"], "2025-01-02T00:00:00Z");
    assert_eq!(record["objects"].as_array().unwrap().len(), 3);
    assert_eq!(record["rows"], 3);

    let report = state_of(&paths, &job.id);
    assert_eq!(report.state, State::Disposed);
    assert!(report.disposed_at.is_some());
    let refused = verifier::verify(&paths, &job.id).unwrap_err().to_string();
    assert!(refused.contains("was disposed"), "{refused}");
    assert!(dispose(&paths, None, true).unwrap().is_empty());

    // The history is append-only, and holds and disposals cannot be erased.
    let conn = open(&paths, true).unwrap();
    let actions: Vec<String> = conn
        .prepare("SELECT action FROM retention_events ORDER BY seq")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        actions,
        [
            "hold_created",
            "hold_released",
            "disposal_started",
            "disposal_completed"
        ]
    );
    for tamper in [
        "DELETE FROM retention_events",
        "UPDATE retention_events SET actor='x'",
        "DELETE FROM retention_holds",
        "UPDATE retention_holds SET reason='edited'",
        "UPDATE retention_holds SET released_at=NULL,released_by=NULL,release_reason=NULL",
        "DELETE FROM archive_disposals",
        "UPDATE archive_disposals SET state='pending',completed_at=NULL",
    ] {
        assert!(conn.execute(tamper, []).is_err(), "{tamper}");
    }
}

#[tokio::test]
async fn archives_inside_their_period_or_without_retention_are_never_disposed() {
    let (_temp, paths, forever) = archived(None, None).await;
    verifier::verify(&paths, &forever.id).unwrap();
    assert_eq!(state_of(&paths, &forever.id).state, State::KeptForever);
    let (_temp2, paths2, kept) = archived(Some(36_500), None).await;
    verifier::verify(&paths2, &kept.id).unwrap();
    let report = state_of(&paths2, &kept.id);
    assert_eq!(report.state, State::Retained);
    assert_eq!(report.retain_until.as_deref(), Some("2124-12-08T00:00:00Z"));
    for (paths, id) in [(&paths, &forever.id), (&paths2, &kept.id)] {
        assert!(dispose(paths, None, true).unwrap().is_empty());
        assert!(dispose(paths, Some(id), true).is_err());
        verifier::verify(paths, id).unwrap();
    }
}

/// Fails the nth disposal call, as a crash or network loss would.
struct Interrupted<'a> {
    inner: &'a dyn ArchiveDestination,
    remaining: Cell<u32>,
}
impl ArchiveDestination for Interrupted<'_> {
    fn exists(&self, key: &str) -> Result<bool, Error> {
        self.inner.exists(key)
    }
    fn read_verified(&self, object: &StoredObject) -> Result<std::fs::File, Error> {
        self.inner.read_verified(object)
    }
    fn test_access(&self) -> Result<crate::destination::AccessCheck, Error> {
        self.inner.test_access()
    }
    fn put_file(&self, key: &str, source: &std::path::Path) -> Result<StoredObject, Error> {
        self.inner.put_file(key, source)
    }
    fn verify(&self, object: &StoredObject) -> Result<Option<String>, Error> {
        self.inner.verify(object)
    }
    fn confirm_version(&self, object: &StoredObject) -> Result<bool, Error> {
        self.inner.confirm_version(object)
    }
    fn dispose(&self, object: &StoredObject) -> Result<(), Error> {
        if self.remaining.get() == 0 {
            return Err(Error::Archive("interrupted"));
        }
        self.remaining.set(self.remaining.get() - 1);
        self.inner.dispose(object)
    }
    fn is_gone(&self, object: &StoredObject) -> Result<bool, Error> {
        self.inner.is_gone(object)
    }
}

#[tokio::test]
async fn versioned_disposal_removes_exactly_recorded_versions_and_resumes() {
    let config = MemoryConfig {
        name: uuid::Uuid::new_v4().to_string(),
        versioned: true,
        inconsistent: false,
    };
    let store = config.build();
    let (_temp, paths, job) = archived(Some(1), Some(DestinationConfig::Memory(config))).await;
    verifier::verify(&paths, &job.id).unwrap();
    let objects = receipts(&paths, &job).unwrap();
    assert!(objects.iter().all(|o| o.version.is_some()));
    // Someone else later writes a newer version at a recorded key: not ours to remove.
    let foreign = &objects[0].key;
    store.overwrite(foreign, b"written later by someone else");

    let destination = crate::destination::for_job(&job).unwrap();
    let interrupted = Interrupted {
        inner: destination.as_ref(),
        remaining: Cell::new(1),
    };
    assert!(dispose_job(&paths, &job.id, &interrupted).is_err());
    assert_eq!(state_of(&paths, &job.id).state, State::Disposing);
    let refused = verifier::verify(&paths, &job.id).unwrap_err().to_string();
    assert!(refused.contains("being disposed"), "{refused}");
    assert!(store.exists_version(&objects[2].key, objects[2].version.as_deref()));

    // A hold placed mid-disposal stops it; releasing it lets disposal finish.
    hold_create(&paths, "late", HoldScope::Job, &job.id, "new request").unwrap();
    assert!(dispose(&paths, None, true).is_err());
    hold_release(&paths, "late", "withdrawn").unwrap();
    let done = dispose(&paths, None, true).unwrap();
    assert_eq!(done.len(), 1);
    assert_eq!(state_of(&paths, &job.id).state, State::Disposed);
    for object in &objects {
        assert!(!store.exists_version(&object.key, object.version.as_deref()));
    }
    assert!(store.exists_version(foreign, None), "foreign version kept");
    assert!(store.exists_version(&format!("disposals/{}.json", job.id), None));
}

#[test]
fn retention_dates_come_from_the_cutoff_and_unreadable_cutoffs_keep_the_job() {
    let (_temp, _paths, job) = executor::fixture();
    let mut plan = job.plan;
    assert_eq!(retain_until(&plan).unwrap(), None);
    plan.policy.config.keep_archive_days = Some(30);
    plan.cutoff_utc = "2025-01-01 05:00:00.5-05".into();
    assert_eq!(
        time::format_instant(retain_until(&plan).unwrap().unwrap()),
        "2025-01-31T10:00:01Z"
    );
    plan.cutoff_utc = "yesterday".into();
    assert!(retain_until(&plan).is_err());
}

#[tokio::test]
#[ignore = "requires COLDCTL_TEST_S3_ENDPOINT, fixture AWS credentials and Object Lock bucket coldctl-locked"]
async fn s3_locked_archive_is_written_under_retention_and_holds_reach_storage() {
    use crate::destination::s3::{LockMode, S3Config};
    let locked = |prefix: &str| {
        DestinationConfig::S3(S3Config {
            role_auth: false,
            bucket: "coldctl-locked".into(),
            region: "us-east-1".into(),
            prefix: prefix.into(),
            endpoint: Some(std::env::var("COLDCTL_TEST_S3_ENDPOINT").unwrap()),
            access_key_env: "AWS_ACCESS_KEY_ID".into(),
            secret_key_env: "AWS_SECRET_ACCESS_KEY".into(),
            session_token_env: None,
            allow_http: true,
            lock: Some(LockMode::Governance),
        })
    };
    let prefix = format!("tests/{}", uuid::Uuid::new_v4());
    let (_temp, paths, job) = archived(Some(36_500), Some(locked(&prefix))).await;
    verifier::verify(&paths, &job.id).unwrap();
    let destination = crate::destination::for_job(&job).unwrap();
    let objects = receipts(&paths, &job).unwrap();
    assert!(objects.iter().all(|o| o.version.is_some()));
    for object in &objects {
        assert!(
            destination.dispose(object).is_err(),
            "Object Lock retention"
        );
    }
    let held = hold_create(&paths, "audit", HoldScope::Job, &job.id, "regulator").unwrap();
    assert_eq!(held.objects_changed, objects.len());
    assert!(held.storage_failures.is_empty());
    let released = hold_release(&paths, "audit", "closed").unwrap();
    assert_eq!(released.objects_changed, objects.len());
    assert_eq!(state_of(&paths, &job.id).state, State::Retained);

    // Without a retention period nothing can be archived to a locked destination.
    let (_t, paths, old) = executor::fixture();
    let mut plan = old.plan;
    plan.destination_config = Some(locked(&prefix));
    let job = store::job_create(
        &paths,
        &plan,
        "source",
        "identity",
        Some(3.into()),
        &ExecutionControls::default(),
    )
    .unwrap();
    assert!(
        execute(&paths, &job.id, &mut executor::reader())
            .await
            .is_err()
    );
    // Rows already past their retention are refused too: S3 cannot lock into the past.
    plan.policy.config.keep_archive_days = Some(1);
    let job = store::job_create(
        &paths,
        &plan,
        "source",
        "identity",
        Some(3.into()),
        &ExecutionControls::default(),
    )
    .unwrap();
    assert!(
        execute(&paths, &job.id, &mut executor::reader())
            .await
            .is_err()
    );
}
