use super::*;
use crate::oracle::{Conn, q};
use coldctl_core::{
    archive::{controls::ExecutionControls, executor, planner, verifier},
    paths::StatePaths,
    policy::model::PolicyConfig,
    source::{DataSource, SourceConnection, postgres::PostgresSource, postgres_restore},
    state::{self, archive as store, destinations, sources},
};

#[test]
fn failures_keep_specific_kinds_across_the_connector_transport() {
    let cases = [
        (oracle::TLS_FAILED, runtime::Error::Tls),
        (oracle::CONNECTION_FAILED, runtime::Error::Connection),
        (oracle::CLIENT_FAILED, runtime::Error::Unavailable),
        ("Oracle restore target is busy", runtime::Error::Busy),
        (
            "Oracle target or journal already exists and is not owned by this archive",
            runtime::Error::TargetNotOwned,
        ),
        (
            "Oracle authentication failed",
            runtime::Error::Authentication,
        ),
        ("Oracle permission denied", runtime::Error::Permission),
        (oracle::LOCK_TIMEOUT, runtime::Error::Timeout),
        (
            "Oracle row exceeds supported byte limit",
            runtime::Error::OversizedRow,
        ),
        (
            "unsupported column: Oracle virtual, hidden, object, LONG, XMLTYPE, JSON, INTERVAL or other non-portable type",
            runtime::Error::UnsupportedColumn,
        ),
    ];
    for (message, kind) in cases {
        let error = classify(&Error::Archive(message));
        assert_eq!(error, kind, "{message}");
        let decoded: runtime::Error =
            serde_json::from_str(&serde_json::to_string(&error).unwrap()).unwrap();
        assert_eq!(decoded, kind);
    }
}

#[test]
fn sessions_are_required_and_parity_errors_keep_their_kinds() {
    let mut server = Server::default();
    for request in [
        Request::DeleteBatch { rows: vec![] },
        Request::DeleteBatchLiveV1 { rows: vec![] },
    ] {
        assert!(
            matches!(server.dispatch(request), Err(Error::Archive(m)) if m == "deletion not open")
        );
    }
    assert!(matches!(
        server.dispatch(Request::ParentSelectionFinish),
        Err(Error::Archive(m)) if m == "scan not open"
    ));
    for message in [
        delete::INCOMING_FK,
        delete::CASCADING_FK,
        oracle::CHILD_FOUND,
    ] {
        assert_eq!(
            classify(&Error::Archive(message)),
            runtime::Error::IncomingForeignKey
        );
    }
    for message in [delete::CATALOG, selection::PRIVILEGE, oracle::QUOTA] {
        assert_eq!(
            classify(&Error::Archive(message)),
            runtime::Error::Permission,
            "{message}"
        );
    }
}

pub(crate) fn suffix() -> String {
    format!(
        "{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
            % 0xffff_ffff_ffff
    )
}

pub(crate) fn admin(variable: &str) -> (SourceConnection, Conn) {
    let config = SourceConnection::from_oracle_url_env(variable.into()).unwrap();
    let conn = oracle::connect(&config.resolve().unwrap()).unwrap();
    (config, conn)
}

pub(crate) fn run(conn: &Conn, sql: &str) {
    conn.execute(sql, &[]).unwrap();
    conn.commit().unwrap();
}

pub(crate) fn scalar(conn: &Conn, sql: &str) -> i64 {
    oracle::integer(&conn.first(sql, &[]).unwrap().unwrap(), 0)
        .unwrap()
        .unwrap()
}

pub(crate) fn run_options(max: Option<u64>) -> executor::RunOptions {
    executor::RunOptions {
        source_stability: planner::SourceStability::QuiescentCopy,
        allow_repeat: false,
        minimum_free_bytes: 1,
        execution: ExecutionControls {
            max_rows: max,
            ..Default::default()
        },
        shutdown: Default::default(),
        progress: None,
    }
}

fn restore(schema: &str, table: &str, max_batches: Option<u64>) -> postgres_restore::Options {
    postgres_restore::Options {
        target: "target".into(),
        schema: schema.into(),
        table: table.into(),
        confirm_separate_target: true,
        max_batches,
        shutdown: Default::default(),
        validate_only: false,
        progress: None,
    }
}

const COLUMNS: &str = "id NUMBER(19) PRIMARY KEY, created_at TIMESTAMP(6) NOT NULL, day DATE, \
    precise TIMESTAMP(9), zoned TIMESTAMP(9) WITH TIME ZONE, local_ts TIMESTAMP(3) WITH LOCAL TIME ZONE, \
    amount NUMBER(38,10), wide NUMBER, flt FLOAT(126), ratio BINARY_DOUBLE, narrow BINARY_FLOAT, \
    note NVARCHAR2(100), legacy VARCHAR2(50 BYTE), fixed CHAR(5 CHAR), bytes RAW(30), body CLOB, \
    wide_body NCLOB, doc BLOB";

const VALUES: &str = "TIMESTAMP '2020-01-01 00:00:00.123456', TO_DATE('-4712-01-01 23:59:59','SYYYY-MM-DD HH24:MI:SS'), \
    TIMESTAMP '2020-01-02 03:04:05.123456789', TIMESTAMP '2020-10-25 02:30:00.5 Europe/Paris CEST', \
    TIMESTAMP '2024-06-01 12:00:00.123 +00:00', -1234567890123456789012345678.0123456789, 1E125, 0.1, \
    1.2345678901234567E+300d, TO_BINARY_FLOAT('-Inf'), N'PRIVATE_ORACLE snow 雪 😀 '' quote', 'caf'||CHR(195)||CHR(169), \
    'ab', HEXTORAW('0001FF207F'), TO_CLOB(RPAD('x', 4000, 'y')) || TO_CLOB(RPAD('z', 4000, 'w')), \
    TO_NCLOB(N'雪'), TO_BLOB(HEXTORAW('DEADBEEF'))";

#[test]
#[ignore = "requires disposable Oracle source and restore PDBs, Instant Client and the built connector; see CONNECTORS.md"]
fn oracle_archive_resume_restore_and_least_privilege() {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(archive_resume_restore());
}

async fn archive_resume_restore() {
    let (source_admin_config, source_admin) = admin("COLDCTL_TEST_ORACLE_URL");
    let (target_admin_config, target_admin) = admin("COLDCTL_TEST_ORACLE_RESTORE_URL");
    let resolved = source_admin_config.resolve().unwrap();
    let target_resolved = target_admin_config.resolve().unwrap();
    let n = suffix();
    let reader = format!("COLDCTL_R_{n}").to_uppercase();
    let writer = format!("COLDCTL_W_{n}").to_uppercase();
    let owner = format!("COLDCTL_O_{n}").to_uppercase();
    let password = std::env::var("COLDCTL_TEST_ORACLE_ROLE_PASSWORD").unwrap();
    let source_table = oracle::table(&owner, "EVENTS");
    // The table lives in its own schema; the reader only has CREATE SESSION and SELECT.
    run(
        &source_admin,
        &format!(
            "CREATE USER {} IDENTIFIED BY \"{password}\" QUOTA UNLIMITED ON USERS",
            q(&owner)
        ),
    );
    run(
        &source_admin,
        &format!("CREATE TABLE {source_table}({COLUMNS})"),
    );
    for key in [i64::MIN, -1, 0, 1, i64::MAX] {
        run(
            &source_admin,
            &format!("INSERT INTO {source_table} VALUES({key}, {VALUES})"),
        );
    }
    // A recent row is never eligible; NULLs survive in every nullable column.
    run(
        &source_admin,
        &format!("INSERT INTO {source_table}(id, created_at) VALUES(42, SYSTIMESTAMP)"),
    );
    run(
        &source_admin,
        &format!(
            "UPDATE {source_table} SET day=NULL, precise=NULL, zoned=NULL, local_ts=NULL, amount=NULL, wide=NULL, flt=NULL, ratio=NULL, narrow=NULL, note=NULL, legacy=NULL, fixed=NULL, bytes=NULL, body=NULL, wide_body=NULL, doc=NULL WHERE id=1"
        ),
    );
    run(
        &source_admin,
        &format!("CREATE USER {} IDENTIFIED BY \"{password}\"", q(&reader)),
    );
    run(
        &source_admin,
        &format!("GRANT CREATE SESSION TO {}", q(&reader)),
    );
    run(
        &source_admin,
        &format!("GRANT SELECT ON {source_table} TO {}", q(&reader)),
    );
    run(
        &target_admin,
        // No tablespace quota yet: the first restore must fail and then recover.
        &format!("CREATE USER {} IDENTIFIED BY \"{password}\"", q(&writer)),
    );
    run(
        &target_admin,
        &format!("GRANT CREATE SESSION, CREATE TABLE TO {}", q(&writer)),
    );
    let role = |user: &str, r: &coldctl_core::source::config::ResolvedConnection| {
        SourceConnection::from_url(
            &format!(
                "oracle://{user}@{}:{}/{}?sslmode=disable",
                r.host, r.port, r.database
            ),
            Some("COLDCTL_TEST_ORACLE_ROLE_PASSWORD".into()),
        )
        .unwrap()
    };
    let reader_config = role(&reader, &resolved);
    let writer_config = role(&writer, &target_resolved);
    let restricted = oracle::connect(&reader_config.resolve().unwrap()).unwrap();
    assert!(
        restricted
            .execute(&format!("DELETE FROM {source_table}"), &[])
            .is_err()
    );
    drop(restricted);
    let mut wrong = resolved.clone();
    wrong.password = Some("PRIVATE_WRONG_PASSWORD".into());
    let error = oracle::connect(&wrong).err().unwrap();
    assert!(error.to_string().contains("authentication"));
    assert!(!error.to_string().contains("PRIVATE_WRONG_PASSWORD"));

    let temp = tempfile::tempdir().unwrap();
    let paths = StatePaths::resolve(Some(&temp.path().join("state"))).unwrap();
    state::initialize(&paths, "test").unwrap();
    sources::add(&paths, "source", reader_config.clone()).unwrap();
    sources::add(&paths, "target", writer_config).unwrap();
    destinations::add_local(&paths, "disk", &temp.path().join("archive")).unwrap();
    let info = PostgresSource::in_state(reader_config.clone(), &paths)
        .test_connection()
        .await
        .unwrap();
    assert_eq!(info.user, reader);
    let discovery = PostgresSource::in_state(reader_config.clone(), &paths)
        .discover()
        .await
        .unwrap();
    let found = discovery
        .tables
        .iter()
        .find(|t| t.schema == owner && t.name == "EVENTS")
        .expect("table discovered through a SELECT grant");
    assert_eq!(found.primary_key, ["ID"]);
    assert!(
        found
            .columns
            .iter()
            .any(|c| c.name == "NOTE" && c.data_type == "NVARCHAR2(100)")
    );
    let analysis = PostgresSource::in_state(reader_config.clone(), &paths)
        .analyze()
        .await
        .unwrap();
    assert!(
        analysis.tables.iter().any(|t| t.table.name == "EVENTS"
            && t.time_candidates.iter().any(|c| c.column == "CREATED_AT"))
    );
    store::policy_create(
        &paths,
        "events",
        "source",
        "disk",
        PolicyConfig {
            schema: owner.clone(),
            table: "EVENTS".into(),
            time_column: "CREATED_AT".into(),
            older_than_days: 365,
            batch_size: 2,
            equals_column: None,
            equals_value: None,
            keep_archive_days: None,
        },
    )
    .unwrap();
    let paused = executor::run(&paths, "events", run_options(Some(2)))
        .await
        .unwrap();
    assert_eq!(paused.status, store::JobStatus::Paused);
    assert_eq!(paused.rows_processed, 2);
    let done = executor::resume_with_controls(
        &paths,
        &paused.id,
        true,
        ExecutionControls {
            minimum_free_bytes: 1,
            ..Default::default()
        },
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(done.rows_processed, 5);
    assert_eq!(done.last_key, Some(i64::MAX.into()));
    verifier::verify(&paths, &done.id).unwrap();
    let directory = temp.path().join("archive").join(&done.id);
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["format_version"], 6);
    let recovered = StatePaths::resolve(Some(&temp.path().join("recovered"))).unwrap();
    state::initialize(&recovered, "test").unwrap();
    coldctl_core::archive::recovery::import(&recovered, &directory, None).unwrap();
    // A read-only login cannot delete: refused before any row is touched.
    assert!(
        coldctl_core::archive::deletion::run(
            &paths,
            &done.id,
            coldctl_core::archive::deletion::Options {
                confirm_delete: true,
                confirm_original_source: true,
                max_batches: None,
                shutdown: Default::default(),
            },
        )
        .await
        .is_err()
    );
    assert_eq!(
        scalar(
            &source_admin,
            &format!("SELECT COUNT(*) FROM {source_table}")
        ),
        6
    );
    // Without quota the journal is created and marked but its first row cannot be
    // written. The failure is a permission error, and once quota is granted the same
    // restore recovers instead of refusing forever.
    let error = postgres_restore::run(&paths, &done.id, restore(&writer, "RESTORED", Some(1)))
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().to_lowercase().contains("permission"),
        "{error}"
    );
    run(
        &target_admin,
        &format!("ALTER USER {} QUOTA UNLIMITED ON USERS", q(&writer)),
    );
    // Restore: stop after one batch, inject a failure, then resume; every batch is
    // read back before commit.
    let paused = postgres_restore::run(&paths, &done.id, restore(&writer, "RESTORED", Some(1)))
        .await
        .unwrap();
    assert_eq!((paused.rows, paused.status), (2, "paused"));
    let target_table = oracle::table(&writer, "RESTORED");
    run(
        &target_admin,
        &format!(
            "CREATE TRIGGER {}.\"FAIL_{n}\" BEFORE INSERT ON {target_table} FOR EACH ROW WHEN (new.id = 1) BEGIN RAISE_APPLICATION_ERROR(-20001, 'injected failure'); END;",
            q(&writer)
        ),
    );
    assert!(
        postgres_restore::run(&paths, &done.id, restore(&writer, "RESTORED", None))
            .await
            .is_err()
    );
    assert_eq!(
        scalar(
            &target_admin,
            &format!("SELECT COUNT(*) FROM {target_table}")
        ),
        2
    );
    run(
        &target_admin,
        &format!("DROP TRIGGER {}.\"FAIL_{n}\"", q(&writer)),
    );
    let report = postgres_restore::run(&paths, &done.id, restore(&writer, "RESTORED", None))
        .await
        .unwrap();
    assert_eq!((report.rows, report.status), (5, "completed"));
    assert!(report.values_validated);
    let mut validate = restore(&writer, "RESTORED", None);
    validate.validate_only = true;
    assert!(
        postgres_restore::run(&paths, &done.id, validate)
            .await
            .unwrap()
            .values_validated
    );
    // Spot checks on the server: NULLs, the repeated daylight-saving hour and the
    // never-eligible recent row.
    assert_eq!(
        scalar(
            &target_admin,
            &format!("SELECT COUNT(*) FROM {target_table} WHERE note IS NULL AND local_ts IS NULL")
        ),
        1
    );
    assert_eq!(
        scalar(
            &target_admin,
            &format!(
                "SELECT COUNT(*) FROM {target_table} WHERE TO_CHAR(zoned,'TZR TZD')='EUROPE/PARIS CEST'"
            )
        ),
        4
    );
    assert_eq!(
        scalar(
            &target_admin,
            &format!("SELECT COUNT(*) FROM {target_table} WHERE id=42")
        ),
        0
    );
    // A table this archive did not create is never written to.
    run(
        &target_admin,
        &format!(
            "CREATE TABLE {}(id NUMBER PRIMARY KEY)",
            oracle::table(&writer, "FOREIGN_TARGET")
        ),
    );
    let error = postgres_restore::run(&paths, &done.id, restore(&writer, "FOREIGN_TARGET", None))
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("different archive job"),
        "{error}"
    );
    // Interrupted between CREATE TABLE and its ownership comment: an empty target
    // created after this archive's journal, with exactly the archived columns, is adopted.
    let journal = {
        use sha2::{Digest, Sha256};
        let name = format!(
            "_coldctl_restore_{:x}",
            Sha256::digest(format!("{writer}:ADOPTED"))
        );
        oracle::table(&writer, &name[..58])
    };
    let adopted_table = oracle::table(&writer, "ADOPTED");
    let first = postgres_restore::run(&paths, &done.id, restore(&writer, "ADOPTED", Some(1)))
        .await
        .unwrap();
    assert_eq!(first.status, "paused");
    let crash = |rows: bool| {
        if !rows {
            run(&target_admin, &format!("DELETE FROM {adopted_table}"));
        }
        run(
            &target_admin,
            &format!("COMMENT ON TABLE {adopted_table} IS ''"),
        );
        run(
            &target_admin,
            &format!(
                "UPDATE {journal} SET state='creating', target_id=NULL, batches=0, row_count=0"
            ),
        );
    };
    crash(false);
    let adopted = postgres_restore::run(&paths, &done.id, restore(&writer, "ADOPTED", None))
        .await
        .unwrap();
    assert_eq!((adopted.rows, adopted.status), (5, "completed"));
    // A non-empty unmarked target is never adopted.
    crash(true);
    let error = postgres_restore::run(&paths, &done.id, restore(&writer, "ADOPTED", None))
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("different archive job"),
        "{error}"
    );
    // Cleanup.
    for user in [&reader, &owner] {
        run(&source_admin, &format!("DROP USER {} CASCADE", q(user)));
    }
    run(&target_admin, &format!("DROP USER {} CASCADE", q(&writer)));
}

pub(crate) fn delete_options(max_batches: Option<u64>) -> coldctl_core::archive::deletion::Options {
    coldctl_core::archive::deletion::Options {
        confirm_delete: true,
        confirm_original_source: true,
        max_batches,
        shutdown: Default::default(),
    }
}

#[test]
#[ignore = "requires a disposable Oracle source PDB, Instant Client and the built connector; see CONNECTORS.md"]
fn oracle_verified_deletion_guards_rollback_and_resume() {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(verified_deletion());
}

async fn verified_deletion() {
    use coldctl_core::archive::deletion;
    let (admin_config, admin) = admin("COLDCTL_TEST_ORACLE_URL");
    let resolved = admin_config.resolve().unwrap();
    let n = suffix();
    let owner = format!("COLDCTL_O_{n}").to_uppercase();
    let deleter = format!("COLDCTL_D_{n}").to_uppercase();
    let password = std::env::var("COLDCTL_TEST_ORACLE_ROLE_PASSWORD").unwrap();
    let target = oracle::table(&owner, "EVENTS");
    run(
        &admin,
        &format!(
            "CREATE USER {} IDENTIFIED BY \"{password}\" QUOTA UNLIMITED ON USERS",
            q(&owner)
        ),
    );
    run(
        &admin,
        &format!(
            "CREATE TABLE {target}(id NUMBER(19) PRIMARY KEY, created_at TIMESTAMP(6) NOT NULL, note NVARCHAR2(50), body CLOB)"
        ),
    );
    for id in [-5, -1, 0, 1, 2, 3] {
        run(
            &admin,
            &format!(
                "INSERT INTO {target} VALUES({id}, TIMESTAMP '2020-01-01 00:00:00', N'original 雪', TO_CLOB(RPAD('x', 5000, 'y')))"
            ),
        );
    }
    run(
        &admin,
        &format!("INSERT INTO {target}(id, created_at) VALUES(99, SYSTIMESTAMP)"),
    );
    // Only the documented grants: no catalog role yet.
    run(
        &admin,
        &format!("CREATE USER {} IDENTIFIED BY \"{password}\"", q(&deleter)),
    );
    run(&admin, &format!("GRANT CREATE SESSION TO {}", q(&deleter)));
    run(
        &admin,
        &format!("GRANT SELECT, DELETE ON {target} TO {}", q(&deleter)),
    );
    let config = SourceConnection::from_url(
        &format!(
            "oracle://{deleter}@{}:{}/{}?sslmode=disable",
            resolved.host, resolved.port, resolved.database
        ),
        Some("COLDCTL_TEST_ORACLE_ROLE_PASSWORD".into()),
    )
    .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let paths = StatePaths::resolve(Some(&temp.path().join("state"))).unwrap();
    state::initialize(&paths, "test").unwrap();
    sources::add(&paths, "source", config).unwrap();
    destinations::add_local(&paths, "disk", &temp.path().join("archive")).unwrap();
    store::policy_create(
        &paths,
        "events",
        "source",
        "disk",
        PolicyConfig {
            schema: owner.clone(),
            table: "EVENTS".into(),
            time_column: "CREATED_AT".into(),
            older_than_days: 365,
            batch_size: 2,
            equals_column: None,
            equals_value: None,
            keep_archive_days: None,
        },
    )
    .unwrap();
    let job = executor::run(&paths, "events", run_options(None))
        .await
        .unwrap();
    assert_eq!(job.rows_processed, 6);
    let count_sql = format!("SELECT COUNT(*) FROM {target}");
    // Without the DBA_ views, triggers and keys owned by other schemas cannot be ruled out.
    let error = deletion::run(&paths, &job.id, delete_options(None))
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().to_lowercase().contains("permission"),
        "{error}"
    );
    assert_eq!(scalar(&admin, &count_sql), 7);
    run(
        &admin,
        &format!("GRANT SELECT_CATALOG_ROLE TO {}", q(&deleter)),
    );
    // A changed value in the second row rolls back the first row's deletion too.
    run(
        &admin,
        &format!("UPDATE {target} SET note=N'changed' WHERE id=-1"),
    );
    assert!(
        deletion::run(&paths, &job.id, delete_options(None))
            .await
            .is_err()
    );
    assert_eq!(scalar(&admin, &count_sql), 7);
    run(
        &admin,
        &format!("UPDATE {target} SET note=N'original 雪' WHERE id=-1"),
    );
    // Triggers, owned by any schema, and every incoming foreign key are refused.
    run(
        &admin,
        &format!(
            "CREATE TRIGGER {}.\"TR_{n}\" AFTER DELETE ON {target} BEGIN NULL; END;",
            q(&owner)
        ),
    );
    assert!(
        deletion::run(&paths, &job.id, delete_options(None))
            .await
            .is_err()
    );
    run(&admin, &format!("DROP TRIGGER {}.\"TR_{n}\"", q(&owner)));
    let child = oracle::table(&owner, "CHILD");
    run(
        &admin,
        &format!(
            "CREATE TABLE {child}(id NUMBER PRIMARY KEY, parent NUMBER(19) REFERENCES {target}(id) ON DELETE CASCADE)"
        ),
    );
    let error = deletion::run(&paths, &job.id, delete_options(None))
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("incoming foreign keys"),
        "{error}"
    );
    run(&admin, &format!("DROP TABLE {child} PURGE"));
    assert_eq!(scalar(&admin, &count_sql), 7);
    // A row held by another transaction makes the batch wait a bounded time, then fail.
    let holder = oracle::connect(&resolved).unwrap();
    holder
        .rows(
            &format!("SELECT id FROM {target} WHERE id=-5 FOR UPDATE"),
            &[],
        )
        .unwrap();
    let started = std::time::Instant::now();
    assert!(
        deletion::run(&paths, &job.id, delete_options(None))
            .await
            .is_err()
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(30));
    holder.rollback().unwrap();
    drop(holder);
    assert_eq!(scalar(&admin, &count_sql), 7);
    // One batch, then a row deleted outside coldctl is counted absent on resume.
    let first_batch = deletion::run(&paths, &job.id, delete_options(Some(1)))
        .await
        .unwrap();
    assert_eq!(
        (first_batch.rows_deleted, first_batch.completed),
        (2, false)
    );
    run(&admin, &format!("DELETE FROM {target} WHERE id=1"));
    let done = deletion::run(&paths, &job.id, delete_options(None))
        .await
        .unwrap();
    assert!(done.completed);
    assert_eq!(
        (done.rows_processed, done.rows_deleted, done.rows_absent),
        (6, 5, 1)
    );
    // Only the recent, never-archived row remains; a rerun changes nothing.
    assert_eq!(scalar(&admin, &count_sql), 1);
    assert_eq!(scalar(&admin, &format!("SELECT MIN(id) FROM {target}")), 99);
    assert!(
        deletion::run(&paths, &job.id, delete_options(None))
            .await
            .unwrap()
            .completed
    );
    assert_eq!(scalar(&admin, &count_sql), 1);
    for user in [&deleter, &owner] {
        run(&admin, &format!("DROP USER {} CASCADE", q(user)));
    }
}
