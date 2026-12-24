//! Coordinated groups, live values and outcomes against a disposable server.
use super::tests_support::*;
use crate::sqlserver::{self, q};
use coldctl_core::{
    archive::{controls::Shutdown, deletion, executor, group, outcomes, planner},
    paths::StatePaths,
    policy::model::PolicyConfig,
    source::SourceConnection,
    state::{self, archive as store, destinations, sources},
};

fn policy(table: &str) -> PolicyConfig {
    PolicyConfig {
        schema: "dbo".into(),
        table: table.into(),
        time_column: "created_at".into(),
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

/// Least privilege for archive, deletion and reclaim on the named tables.
async fn role(admin: &mut sqlserver::Conn, user: &str, tables: &[&str]) -> SourceConnection {
    let password = std::env::var("COLDCTL_TEST_SQLSERVER_ROLE_PASSWORD").unwrap();
    let mut sql = format!(
        "CREATE LOGIN {u} WITH PASSWORD=N'{password}', CHECK_POLICY=OFF; CREATE USER {u} FOR LOGIN {u}; GRANT VIEW DEFINITION TO {u};",
        u = q(user)
    );
    for t in tables {
        sql.push_str(&format!(
            "GRANT SELECT, DELETE, ALTER ON {t} TO {u};",
            u = q(user)
        ));
    }
    run(admin, &sql).await;
    let resolved = SourceConnection::from_sqlserver_url_env("COLDCTL_TEST_SQLSERVER_URL".into())
        .unwrap()
        .resolve()
        .unwrap();
    SourceConnection::from_url(
        &format!(
            "sqlserver://{user}@{}:{}/coldctl_test_source?sslmode=disable",
            resolved.host, resolved.port
        ),
        Some("COLDCTL_TEST_SQLSERVER_ROLE_PASSWORD".into()),
    )
    .unwrap()
}

async fn drop_role(admin: &mut sqlserver::Conn, user: &str) {
    run(
        admin,
        &format!("DROP USER {u}; DROP LOGIN {u};", u = q(user)),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires a disposable SQL Server 2019/2022 source database and the built connector"]
async fn sqlserver_group_selects_children_and_deletes_parents_last() {
    let (_, mut admin) = admin("COLDCTL_TEST_SQLSERVER_URL").await;
    let n = suffix();
    let (parent_name, child_name) = (format!("orders_{n}"), format!("items_{n}"));
    let parent = sqlserver::table("dbo", &parent_name);
    let child = sqlserver::table("dbo", &child_name);
    // A composite-free FK with CASCADE: coldctl must never rely on it.
    run(&mut admin, &format!(
        "CREATE TABLE {parent}(id BIGINT PRIMARY KEY, created_at DATETIME2 NOT NULL, region NCHAR(2) COLLATE Latin1_General_CS_AS NOT NULL); \
         CREATE TABLE {child}(id BIGINT PRIMARY KEY, created_at DATETIME2 NOT NULL, order_id BIGINT NULL REFERENCES {parent}(id) ON DELETE CASCADE, note NVARCHAR(20)); \
         INSERT INTO {parent} VALUES (1,'2020-01-01',N'eu'),(2,'2020-01-01',N'eu'),(3,'2020-01-01',N'us'),(4,'2020-01-01',N'us'),(5,'2020-01-01',N'eu'),(6,SYSUTCDATETIME(),N'eu'); \
         INSERT INTO {child} VALUES (10,SYSUTCDATETIME(),1,N'a'),(11,SYSUTCDATETIME(),1,N'b'),(12,SYSUTCDATETIME(),2,N'c'),(13,'2020-01-01',3,N'd'),(14,SYSUTCDATETIME(),5,N'e'),(15,'2020-01-01',6,N'recent parent'),(16,'2020-01-01',NULL,N'orphan');"
    ))
    .await;
    let user = format!("coldctl_group_{n}");
    let source = role(&mut admin, &user, &[&parent, &child]).await;
    let temp = tempfile::tempdir().unwrap();
    let paths = state(&temp, source);
    store::policy_create(&paths, "orders", "source", "disk", policy(&parent_name)).unwrap();
    store::policy_create(&paths, "items", "source", "disk", policy(&child_name)).unwrap();
    let jobs = group::run(
        &paths,
        &["orders".into(), "items".into()],
        true,
        Shutdown::default(),
    )
    .await
    .unwrap();
    let rows = |table: &str| {
        jobs.iter()
            .find(|j| j.plan.policy.config.table == table)
            .unwrap()
            .rows_processed
    };
    // Children are chosen by archived parent keys, not their own age: 10-14 only.
    assert_eq!((rows(&parent_name), rows(&child_name)), (5, 5));
    let ids = jobs.iter().map(|j| j.id.clone()).collect::<Vec<_>>();
    // A child written after the archive still references parent 1: the parent
    // deletion stops before any parent row is removed; CASCADE is never used.
    run(
        &mut admin,
        &format!("INSERT INTO {child} VALUES (17,SYSUTCDATETIME(),1,N'late')"),
    )
    .await;
    let error = group::delete(&paths, &ids, Shutdown::default())
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("incoming"), "{error}");
    let count = |t: &str| format!("SELECT COUNT_BIG(*) FROM {t}");
    assert_eq!(scalar(&mut admin, &count(&parent)).await, 6);
    assert_eq!(scalar(&mut admin, &count(&child)).await, 3);
    run(&mut admin, &format!("DELETE FROM {child} WHERE id=17")).await;
    let done = group::delete(&paths, &ids, Shutdown::default())
        .await
        .unwrap();
    assert!(done.iter().all(|p| p.completed));
    assert_eq!(scalar(&mut admin, &count(&parent)).await, 1);
    assert_eq!(
        scalar(&mut admin, &format!("SELECT MIN(id) FROM {child}")).await,
        15
    );
    assert_eq!(scalar(&mut admin, &count(&child)).await, 2);
    run(
        &mut admin,
        &format!("DROP TABLE {child}; DROP TABLE {parent};"),
    )
    .await;
    drop_role(&mut admin, &user).await;
}

#[tokio::test]
#[ignore = "requires a disposable SQL Server 2019/2022 source database and the built connector"]
async fn sqlserver_live_values_defer_changed_rows_and_measure_outcomes() {
    let (_, mut admin) = admin("COLDCTL_TEST_SQLSERVER_URL").await;
    let n = suffix();
    let name = format!("live_{n}");
    let target = sqlserver::table("dbo", &name);
    run(&mut admin, &format!(
        "CREATE TABLE {target}(id BIGINT PRIMARY KEY, created_at DATETIMEOFFSET(3) NOT NULL, note NVARCHAR(200), pad CHAR(2000) NULL, INDEX ix_note (note)); \
         INSERT INTO {target} SELECT TOP (2000) ROW_NUMBER() OVER (ORDER BY (SELECT 1)), '2020-01-01 00:00:00 +05:30', N'v', 'x' FROM sys.all_objects a CROSS JOIN sys.all_objects b; \
         INSERT INTO {target} VALUES (9999, SYSDATETIMEOFFSET(), N'recent', NULL);"
    ))
    .await;
    let user = format!("coldctl_live_{n}");
    let source = role(&mut admin, &user, &[&target]).await;
    let temp = tempfile::tempdir().unwrap();
    let paths = state(&temp, source);
    let mut config = policy(&name);
    config.batch_size = 400;
    store::policy_create(&paths, "events", "source", "disk", config).unwrap();
    let mut options = run_options(None);
    options.source_stability = planner::SourceStability::LiveValues;
    let job = executor::run(&paths, "events", options).await.unwrap();
    assert_eq!(job.rows_processed, 2000);
    // After export: one value changes, one row becomes too new, one disappears.
    run(
        &mut admin,
        &format!(
            "UPDATE {target} SET note=N'changed' WHERE id=2; \
         UPDATE {target} SET created_at=SYSDATETIMEOFFSET() WHERE id=3; \
         DELETE FROM {target} WHERE id=4;"
        ),
    )
    .await;
    let done = deletion::run(&paths, &job.id, delete_options(None))
        .await
        .unwrap();
    assert!(done.completed);
    assert_eq!(
        (done.rows_deleted, done.rows_deferred, done.rows_absent),
        (1997, 2, 1)
    );
    assert_eq!(
        scalar(
            &mut admin,
            &format!("SELECT COUNT_BIG(*) FROM {target} WHERE id IN (2,3,9999)")
        )
        .await,
        3
    );
    assert_eq!(
        scalar(&mut admin, &format!("SELECT COUNT_BIG(*) FROM {target}")).await,
        3
    );
    // Before/after observations were captured around the deletion.
    let evidence = outcomes::evidence(&paths, &job.id).unwrap();
    let before = evidence.before_deletion.unwrap();
    let after = evidence.after_deletion.unwrap();
    assert!(before.table_bytes >= 2000 * 2000, "{before:?}");
    assert!(before.index_bytes > 0);
    assert!(after.table_bytes <= before.table_bytes);
    // Reclaim compacts online within a bounded window and keeps the evidence.
    let now = coldctl_core::protection::now_ms();
    let result = outcomes::reclaim(
        &paths,
        &job.id,
        outcomes::ReclaimOptions {
            window_start_unix_ms: now - 1000,
            window_end_unix_ms: now + 600_000,
            wait_timeout_seconds: 5,
            max_duration_seconds: 120,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (result.method.as_str(), result.status.as_str()),
        ("reorganize", "completed_reusable_only"),
        "{result:?}"
    );
    let compacted = result.after.unwrap();
    assert!(compacted.table_bytes < before.table_bytes, "{compacted:?}");
    // Live values refuse a table that gained an incoming foreign key.
    let child = sqlserver::table("dbo", &format!("live_child_{n}"));
    run(
        &mut admin,
        &format!("CREATE TABLE {child}(id INT PRIMARY KEY, parent BIGINT REFERENCES {target}(id))"),
    )
    .await;
    let mut options = run_options(None);
    options.source_stability = planner::SourceStability::LiveValues;
    options.allow_repeat = true;
    assert!(executor::run(&paths, "events", options).await.is_err());
    run(
        &mut admin,
        &format!("DROP TABLE {child}; DROP TABLE {target};"),
    )
    .await;
    drop_role(&mut admin, &user).await;
}
