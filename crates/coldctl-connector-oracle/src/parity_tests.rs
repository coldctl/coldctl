use crate::oracle::{self, q};
use crate::tests_support::{admin, run, run_options, scalar, suffix};
use coldctl_core::{
    archive::{group, outcomes, planner},
    paths::StatePaths,
    policy::model::PolicyConfig,
    source::SourceConnection,
    state::{self, archive as store, destinations, sources},
};

fn policy(schema: &str, table: &str) -> PolicyConfig {
    PolicyConfig {
        schema: schema.into(),
        table: table.into(),
        time_column: "CREATED_AT".into(),
        older_than_days: 365,
        batch_size: 2,
        equals_column: None,
        equals_value: None,
        keep_archive_days: None,
    }
}

fn state(temp: &tempfile::TempDir, source: SourceConnection) -> StatePaths {
    let paths = StatePaths::resolve(Some(&temp.path().join("state"))).unwrap();
    state::initialize(&paths, "test").unwrap();
    sources::add(&paths, "source", source).unwrap();
    destinations::add_local(&paths, "disk", &temp.path().join("archive")).unwrap();
    paths
}

/// A schema owning the tables and a separate login holding only the documented grants.
fn owner_and_role(
    admin: &oracle::Conn,
    n: &str,
    tables: &[&str],
) -> (String, String, SourceConnection) {
    let password = std::env::var("COLDCTL_TEST_ORACLE_ROLE_PASSWORD").unwrap();
    let owner = format!("COLDCTL_O_{n}").to_uppercase();
    let user = format!("COLDCTL_P_{n}").to_uppercase();
    run(
        admin,
        &format!(
            "CREATE USER {} IDENTIFIED BY \"{password}\" QUOTA UNLIMITED ON USERS",
            q(&owner)
        ),
    );
    run(
        admin,
        &format!("CREATE USER {} IDENTIFIED BY \"{password}\"", q(&user)),
    );
    // CREATE TABLE only for session-private temporary tables (no quota: nothing permanent).
    run(
        admin,
        &format!(
            "GRANT CREATE SESSION, CREATE TABLE, SELECT_CATALOG_ROLE TO {}",
            q(&user)
        ),
    );
    let _ = tables;
    let resolved = SourceConnection::from_oracle_url_env("COLDCTL_TEST_ORACLE_URL".into())
        .unwrap()
        .resolve()
        .unwrap();
    let source = SourceConnection::from_url(
        &format!(
            "oracle://{user}@{}:{}/{}?sslmode=disable",
            resolved.host, resolved.port, resolved.database
        ),
        Some("COLDCTL_TEST_ORACLE_ROLE_PASSWORD".into()),
    )
    .unwrap();
    (owner, user, source)
}

fn grant(admin: &oracle::Conn, user: &str, table: &str, privileges: &str) {
    run(
        admin,
        &format!("GRANT {privileges} ON {table} TO {}", q(user)),
    );
}

fn shutdown() -> coldctl_core::archive::controls::Shutdown {
    Default::default()
}

#[test]
#[ignore = "requires a disposable Oracle source PDB, Instant Client and the built connector"]
fn oracle_group_selects_children_and_deletes_parents_last() {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(group_case());
}

async fn group_case() {
    let (_, admin) = admin("COLDCTL_TEST_ORACLE_URL");
    let n = suffix();
    let (owner, user, source) = owner_and_role(&admin, &n, &[]);
    let parent = oracle::table(&owner, "ORDERS");
    let child = oracle::table(&owner, "ITEMS");
    run(
        &admin,
        &format!(
            "CREATE TABLE {parent}(id NUMBER(19) PRIMARY KEY, created_at TIMESTAMP NOT NULL, region NCHAR(2) NOT NULL)"
        ),
    );
    run(
        &admin,
        &format!(
            "CREATE TABLE {child}(id NUMBER(19) PRIMARY KEY, created_at TIMESTAMP NOT NULL, order_id NUMBER(19) NULL REFERENCES {parent}(id), note NVARCHAR2(20))"
        ),
    );
    for (id, old, region) in [
        (1, true, "eu"),
        (2, true, "eu"),
        (3, true, "us"),
        (4, true, "us"),
        (5, true, "eu"),
        (6, false, "eu"),
    ] {
        let at = if old {
            "TIMESTAMP '2020-01-01 00:00:00'"
        } else {
            "SYSTIMESTAMP"
        };
        run(
            &admin,
            &format!("INSERT INTO {parent} VALUES ({id}, {at}, N'{region}')"),
        );
    }
    for (id, old, parent_id, note) in [
        (10, false, "1", "a"),
        (11, false, "1", "b"),
        (12, false, "2", "c"),
        (13, true, "3", "d"),
        (14, false, "5", "e"),
        (15, true, "6", "recent parent"),
        (16, true, "NULL", "orphan"),
    ] {
        let at = if old {
            "TIMESTAMP '2020-01-01 00:00:00'"
        } else {
            "SYSTIMESTAMP"
        };
        run(
            &admin,
            &format!("INSERT INTO {child} VALUES ({id}, {at}, {parent_id}, N'{note}')"),
        );
    }
    for table in [&parent, &child] {
        grant(&admin, &user, table, "SELECT, DELETE");
    }
    let temp = tempfile::tempdir().unwrap();
    let paths = state(&temp, source);
    store::policy_create(&paths, "orders", "source", "disk", policy(&owner, "ORDERS")).unwrap();
    store::policy_create(&paths, "items", "source", "disk", policy(&owner, "ITEMS")).unwrap();
    let jobs = group::run(&paths, &["orders".into(), "items".into()], true, shutdown())
        .await
        .unwrap();
    let rows = |table: &str| {
        jobs.iter()
            .find(|j| j.plan.policy.config.table == table)
            .unwrap()
            .rows_processed
    };
    // Children are chosen by archived parent keys, not their own age: 10-14 only.
    assert_eq!((rows("ORDERS"), rows("ITEMS")), (5, 5));
    let ids = jobs.iter().map(|j| j.id.clone()).collect::<Vec<_>>();
    let count = |t: &str| format!("SELECT COUNT(*) FROM {t}");
    // A cascading key from another table is never relied on: refused up front.
    let cascade = oracle::table(&owner, "NOTES");
    run(
        &admin,
        &format!(
            "CREATE TABLE {cascade}(id NUMBER PRIMARY KEY, order_id NUMBER(19) REFERENCES {parent}(id) ON DELETE CASCADE)"
        ),
    );
    let error = group::delete(&paths, &ids, shutdown()).await.err().unwrap();
    assert!(error.to_string().contains("cascaded"), "{error}");
    run(&admin, &format!("DROP TABLE {cascade} PURGE"));
    // A child written after the archive still references parent 1: the parent
    // deletion stops before any parent row is removed.
    run(
        &admin,
        &format!("INSERT INTO {child} VALUES (17, SYSTIMESTAMP, 1, N'late')"),
    );
    let error = group::delete(&paths, &ids, shutdown()).await.err().unwrap();
    assert!(error.to_string().contains("incoming"), "{error}");
    assert_eq!(scalar(&admin, &count(&parent)), 6);
    assert_eq!(scalar(&admin, &count(&child)), 3);
    run(&admin, &format!("DELETE FROM {child} WHERE id=17"));
    let done = group::delete(&paths, &ids, shutdown()).await.unwrap();
    assert!(done.iter().all(|p| p.completed));
    assert_eq!(scalar(&admin, &count(&parent)), 1);
    assert_eq!(scalar(&admin, &format!("SELECT MIN(id) FROM {child}")), 15);
    assert_eq!(scalar(&admin, &count(&child)), 2);
    for u in [&user, &owner] {
        run(&admin, &format!("DROP USER {} CASCADE", q(u)));
    }
}

#[test]
#[ignore = "requires a disposable Oracle source PDB, Instant Client and the built connector"]
fn oracle_live_values_defer_changed_rows_and_reclaim() {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(live_case());
}

async fn live_case() {
    use coldctl_core::archive::{deletion, executor};
    let (_, admin) = admin("COLDCTL_TEST_ORACLE_URL");
    let n = suffix();
    let (owner, user, source) = owner_and_role(&admin, &n, &[]);
    let target = oracle::table(&owner, "EVENTS");
    run(
        &admin,
        &format!(
            "CREATE TABLE {target}(id NUMBER(19) PRIMARY KEY, created_at TIMESTAMP(3) WITH TIME ZONE NOT NULL, note NVARCHAR2(200), pad CHAR(2000))"
        ),
    );
    run(
        &admin,
        &format!("CREATE INDEX {}.\"IX_NOTE\" ON {target}(note)", q(&owner)),
    );
    run(
        &admin,
        &format!(
            "INSERT INTO {target} SELECT LEVEL, TIMESTAMP '2020-01-01 00:00:00 +05:30', N'v', 'x' FROM dual CONNECT BY LEVEL <= 2000"
        ),
    );
    run(
        &admin,
        &format!("INSERT INTO {target} VALUES (9999, SYSTIMESTAMP, N'recent', NULL)"),
    );
    grant(&admin, &user, &target, "SELECT, DELETE, ALTER");
    let temp = tempfile::tempdir().unwrap();
    let paths = state(&temp, source);
    let mut config = policy(&owner, "EVENTS");
    config.batch_size = 400;
    store::policy_create(&paths, "events", "source", "disk", config).unwrap();
    let mut options = run_options(None);
    options.source_stability = planner::SourceStability::LiveValues;
    let job = executor::run(&paths, "events", options).await.unwrap();
    assert_eq!(job.rows_processed, 2000);
    // After export: one value changes, one row becomes too new, one disappears.
    run(
        &admin,
        &format!("UPDATE {target} SET note=N'changed' WHERE id=2"),
    );
    run(
        &admin,
        &format!("UPDATE {target} SET created_at=SYSTIMESTAMP WHERE id=3"),
    );
    run(&admin, &format!("DELETE FROM {target} WHERE id=4"));
    let done = deletion::run(&paths, &job.id, crate::tests_support::delete_options(None))
        .await
        .unwrap();
    assert!(done.completed);
    assert_eq!(
        (done.rows_deleted, done.rows_deferred, done.rows_absent),
        (1997, 2, 1)
    );
    assert_eq!(
        scalar(
            &admin,
            &format!("SELECT COUNT(*) FROM {target} WHERE id IN (2,3,9999)")
        ),
        3
    );
    assert_eq!(scalar(&admin, &format!("SELECT COUNT(*) FROM {target}")), 3);
    // Before/after observations were captured around the deletion.
    let evidence = outcomes::evidence(&paths, &job.id).unwrap();
    let before = evidence.before_deletion.unwrap();
    let after = evidence.after_deletion.unwrap();
    assert!(before.table_bytes >= 2000 * 2000, "{before:?}");
    assert!(before.index_bytes > 0);
    assert!(after.table_bytes <= before.table_bytes);
    let window = || {
        let now = coldctl_core::protection::now_ms();
        outcomes::ReclaimOptions {
            window_start_unix_ms: now - 1000,
            window_end_unix_ms: now + 600_000,
            wait_timeout_seconds: 5,
            max_duration_seconds: 120,
        }
    };
    // coldctl never enables row movement itself.
    let refused = outcomes::reclaim(&paths, &job.id, window()).await.unwrap();
    assert_eq!(refused.status, "refused", "{refused:?}");
    assert!(refused.failure.unwrap().contains("row movement"));
    run(&admin, &format!("ALTER TABLE {target} ENABLE ROW MOVEMENT"));
    let result = outcomes::reclaim(&paths, &job.id, window()).await.unwrap();
    assert_eq!(
        (result.method.as_str(), result.status.as_str()),
        ("shrink", "completed_reusable_only"),
        "{result:?}"
    );
    let compacted = result.after.unwrap();
    assert!(compacted.table_bytes < before.table_bytes, "{compacted:?}");
    // Live values refuse a table that gained an incoming foreign key.
    let child = oracle::table(&owner, "LIVE_CHILD");
    run(
        &admin,
        &format!(
            "CREATE TABLE {child}(id NUMBER PRIMARY KEY, parent NUMBER(19) REFERENCES {target}(id))"
        ),
    );
    let mut options = run_options(None);
    options.source_stability = planner::SourceStability::LiveValues;
    options.allow_repeat = true;
    assert!(executor::run(&paths, "events", options).await.is_err());
    for u in [&user, &owner] {
        run(&admin, &format!("DROP USER {} CASCADE", q(u)));
    }
}
