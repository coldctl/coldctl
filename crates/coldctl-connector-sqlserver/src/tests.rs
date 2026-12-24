use super::*;
use crate::sqlserver::{Conn, q, rows};
use coldctl_core::{
    archive::{controls::ExecutionControls, executor, planner, verifier},
    paths::StatePaths,
    policy::model::PolicyConfig,
    source::{DataSource, SourceConnection, postgres::PostgresSource, postgres_restore},
    state::{self, archive as store, destinations, sources},
};

#[test]
fn failures_keep_specific_kinds_across_the_connector_transport() {
    use coldctl_core::error::FailureCategory;
    let cases = [
        (sqlserver::TLS_FAILED, runtime::Error::Tls),
        (sqlserver::CONNECTION_FAILED, runtime::Error::Connection),
        (sqlserver::UNAVAILABLE, runtime::Error::Connection),
        ("SQL Server restore target is busy", runtime::Error::Busy),
        (
            "SQL Server target or journal already exists and is not owned by this archive",
            runtime::Error::TargetNotOwned,
        ),
        (
            "SQL Server authentication failed",
            runtime::Error::Authentication,
        ),
        ("SQL Server lock timeout", runtime::Error::Timeout),
    ];
    for (message, kind) in cases {
        let error = classify(&Error::Archive(message));
        assert_eq!(error, kind, "{message}");
        let decoded: runtime::Error =
            serde_json::from_str(&serde_json::to_string(&error).unwrap()).unwrap();
        assert_eq!(decoded, kind);
    }
    // The host renders a paused Azure database as retryable connectivity, not configuration.
    let failure = Error::Connector(runtime::Error::Connection).failure();
    assert_eq!(failure.category, FailureCategory::Connectivity);
    assert!(failure.retryable);
    assert!(failure.message.contains("temporarily unavailable"));
    let failure = Error::Connector(runtime::Error::TargetNotOwned).failure();
    assert!(!failure.retryable);
    assert!(failure.message.contains("different archive job"));
    assert!(Error::Connector(runtime::Error::Busy).failure().retryable);
    assert!(
        Error::Connector(runtime::Error::Tls)
            .failure()
            .message
            .contains("TLS handshake")
    );
}

#[test]
fn deletion_and_parent_selection_are_refused_with_distinct_errors() {
    assert_eq!(
        classify(&Error::Archive("SQL Server authentication failed")),
        runtime::Error::Authentication
    );
    assert_eq!(
        classify(&Error::Archive(
            "SQL Server row exceeds supported byte limit"
        )),
        runtime::Error::OversizedRow
    );
    assert_eq!(
        classify(&Error::Archive(
            "unsupported column: SQL Server computed, generated, column-set or non-portable type"
        )),
        runtime::Error::UnsupportedColumn
    );
    let mut server = Server::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for request in [
        Request::DeleteBatch { rows: vec![] },
        Request::ParentSelectionFinish,
    ] {
        assert!(runtime.block_on(server.dispatch(request)).is_err());
    }
}

pub(crate) fn suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

pub(crate) async fn admin(variable: &str) -> (SourceConnection, Conn) {
    let config = SourceConnection::from_sqlserver_url_env(variable.into()).unwrap();
    let conn = sqlserver::connect(&config.resolve().unwrap())
        .await
        .unwrap();
    (config, conn)
}

pub(crate) async fn run(conn: &mut Conn, sql: &str) {
    conn.simple_query(sql)
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
}

pub(crate) async fn scalar(conn: &mut Conn, sql: &str) -> i64 {
    rows(conn, sql, &[]).await.unwrap()[0]
        .try_get::<i64, _>(0)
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

fn restore(table: &str) -> postgres_restore::Options {
    postgres_restore::Options {
        target: "target".into(),
        schema: "dbo".into(),
        table: table.into(),
        confirm_separate_target: true,
        max_batches: None,
        shutdown: Default::default(),
        validate_only: false,
        progress: None,
    }
}

const COLUMNS: &str = "id BIGINT PRIMARY KEY, created_at DATETIME2(7) NOT NULL, legacy_dt DATETIME, small_dt SMALLDATETIME, \
    offset_dt DATETIMEOFFSET(7), day DATE, clock TIME(7), amount DECIMAL(38,10), cash MONEY, ratio FLOAT, \
    narrow REAL, flag BIT, guid UNIQUEIDENTIFIER, note NVARCHAR(100) COLLATE Latin1_General_100_CI_AS_SC, \
    legacy VARCHAR(50) COLLATE SQL_Latin1_General_CP1_CI_AS, fixed CHAR(5) COLLATE Latin1_General_CI_AS, \
    bytes VARBINARY(30), stamp BINARY(4), body NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC";

const VALUES: &str = "'2020-01-01 00:00:00.1234567', '2020-01-02 03:04:05.997', '2020-01-02 03:04', \
    '2020-01-02 03:04:05.1234567 -05:30', '0001-01-01', '23:59:59.9999999', \
    -1234567890123456789012345678.0123456789, -922337203685477.5808, 1.2345678901234567E+300, \
    1.17549435E-38, 1, 'B8C1B3D1-7E6A-4C0E-9C51-0F6E1D5A2B3C', N'PRIVATE_SQLSERVER snow 雪 😀 '' quote', \
    'caf' + CHAR(233) + ' ' + CHAR(128), 'ab', 0x0001FF207F, 0xDEADBEEF, REPLICATE(N'x', 4000)";

#[tokio::test]
#[ignore = "requires disposable SQL Server 2019/2022 source and restore databases and the built connector; see CONNECTORS.md"]
async fn sqlserver_archive_resume_restore_and_least_privilege() {
    let (source_admin_config, mut source_admin) = admin("COLDCTL_TEST_SQLSERVER_URL").await;
    let (_, mut target_admin) = admin("COLDCTL_TEST_SQLSERVER_RESTORE_URL").await;
    let resolved = source_admin_config.resolve().unwrap();
    let n = suffix();
    let table = format!("events_{n}");
    let restored = format!("restored_{n}");
    let reader = format!("coldctl_reader_{n}");
    let writer = format!("coldctl_writer_{n}");
    let password = std::env::var("COLDCTL_TEST_SQLSERVER_ROLE_PASSWORD").unwrap();
    let source_table = sqlserver::table("dbo", &table);
    let target_table = sqlserver::table("dbo", &restored);
    run(
        &mut source_admin,
        &format!("CREATE TABLE {source_table}({COLUMNS})"),
    )
    .await;
    for key in [i64::MIN, -1, 0, 1, i64::MAX] {
        run(
            &mut source_admin,
            &format!("INSERT INTO {source_table} VALUES({key}, {VALUES})"),
        )
        .await;
    }
    // A recent row is never eligible; NULLs survive in every nullable column.
    run(
        &mut source_admin,
        &format!("INSERT INTO {source_table}(id, created_at) VALUES(42, SYSUTCDATETIME())"),
    )
    .await;
    run(&mut source_admin, &format!("UPDATE {source_table} SET legacy_dt=NULL, small_dt=NULL, offset_dt=NULL, day=NULL, clock=NULL, amount=NULL, cash=NULL, ratio=NULL, narrow=NULL, flag=NULL, guid=NULL, note=NULL, legacy=NULL, fixed=NULL, bytes=NULL, stamp=NULL, body=NULL WHERE id=1")).await;
    // Server-level logins with database users holding only the documented grants.
    run(&mut source_admin, &format!(
        "CREATE LOGIN {r} WITH PASSWORD=N'{password}', CHECK_POLICY=OFF; CREATE USER {r} FOR LOGIN {r}; ALTER ROLE db_datareader ADD MEMBER {r}; \
         CREATE LOGIN {w} WITH PASSWORD=N'{password}', CHECK_POLICY=OFF;",
        r = q(&reader), w = q(&writer)
    )).await;
    run(&mut target_admin, &format!(
        "CREATE USER {w} FOR LOGIN {w}; GRANT CREATE TABLE TO {w}; GRANT ALTER, SELECT, INSERT, UPDATE ON SCHEMA::dbo TO {w};",
        w = q(&writer)
    )).await;
    let role = |user: &str, db: &str| {
        SourceConnection::from_url(
            &format!(
                "sqlserver://{user}@{}:{}/{db}?sslmode=disable",
                resolved.host, resolved.port
            ),
            Some("COLDCTL_TEST_SQLSERVER_ROLE_PASSWORD".into()),
        )
        .unwrap()
    };
    let reader_config = role(&reader, "coldctl_test_source");
    let writer_config = role(&writer, "coldctl_test_restore");
    let mut restricted = sqlserver::connect(&reader_config.resolve().unwrap())
        .await
        .unwrap();
    assert!(
        restricted
            .execute(format!("DELETE FROM {source_table}"), &[])
            .await
            .is_err()
    );
    drop(restricted);
    // A self-signed container certificate must not pass required TLS.
    let mut tls = resolved.clone();
    tls.tls = coldctl_core::source::config::TlsMode::Require;
    assert!(sqlserver::connect(&tls).await.is_err());
    let mut wrong = resolved.clone();
    wrong.password = Some("PRIVATE_WRONG_PASSWORD".into());
    let error = sqlserver::connect(&wrong).await.err().unwrap();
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
    assert_eq!(info.database, "coldctl_test_source");
    let discovery = PostgresSource::in_state(reader_config.clone(), &paths)
        .discover()
        .await
        .unwrap();
    let found = discovery
        .tables
        .iter()
        .find(|t| t.name == table)
        .expect("table discovered");
    assert_eq!(found.primary_key, ["id"]);
    assert_eq!(found.schema, "dbo");
    assert!(
        found
            .indexes
            .iter()
            .any(|i| i.primary && i.method == "btree")
    );
    assert!(
        found
            .columns
            .iter()
            .any(|c| c.name == "note" && c.data_type == "nvarchar(100)")
    );
    let analysis = PostgresSource::in_state(reader_config.clone(), &paths)
        .analyze()
        .await
        .unwrap();
    assert!(analysis.tables.iter().any(
        |t| t.table.name == table && t.time_candidates.iter().any(|c| c.column == "created_at")
    ));
    store::policy_create(
        &paths,
        "events",
        "source",
        "disk",
        PolicyConfig {
            schema: "dbo".into(),
            table: table.clone(),
            time_column: "created_at".into(),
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
    assert_eq!(manifest["format_version"], 5);
    let recovered = StatePaths::resolve(Some(&temp.path().join("recovered"))).unwrap();
    state::initialize(&recovered, "test").unwrap();
    coldctl_core::archive::recovery::import(&recovered, &directory, None).unwrap();
    // A read-only login cannot delete: the batch rolls back and every row stays.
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
            &mut source_admin,
            &format!("SELECT COUNT_BIG(*) FROM {source_table}")
        )
        .await,
        6
    );

    // Restore one batch, then inject a failure into the second batch.
    let mut partial = restore(&restored);
    partial.max_batches = Some(1);
    let saved = postgres_restore::run(&paths, &done.id, partial)
        .await
        .unwrap();
    assert_eq!(saved.rows, 2);
    assert_eq!(saved.status, "paused");
    run(&mut target_admin, &format!(
        "CREATE TRIGGER dbo.fail_{n} ON {target_table} AFTER INSERT AS IF EXISTS(SELECT 1 FROM inserted WHERE id=1) THROW 50000, 'injected failure', 1;"
    )).await;
    assert!(
        postgres_restore::run(&paths, &done.id, restore(&restored))
            .await
            .is_err()
    );
    assert_eq!(
        scalar(
            &mut target_admin,
            &format!("SELECT COUNT_BIG(*) FROM {target_table}")
        )
        .await,
        2
    );
    run(&mut target_admin, &format!("DROP TRIGGER dbo.fail_{n}")).await;
    let complete = postgres_restore::run(&paths, &done.id, restore(&restored))
        .await
        .unwrap();
    assert_eq!((complete.rows, complete.status), (5, "completed"));
    assert_eq!(
        postgres_restore::run(&paths, &done.id, restore(&restored))
            .await
            .unwrap()
            .rows,
        5
    );
    // Byte-exact round trip, compared on the server with binary collations.
    let columns = rows(
        &mut source_admin,
        &format!("SELECT name FROM sys.columns WHERE object_id=OBJECT_ID(N'{source_table}') ORDER BY column_id"),
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| sqlserver::required(r, 0).unwrap())
    .collect::<Vec<_>>();
    let fingerprint = |t: &str| {
        format!(
            "SELECT {} FROM {t} WHERE id<>42",
            columns
                .iter()
                .map(|c| format!("CAST({} AS varbinary(max))", q(c)))
                .collect::<Vec<_>>()
                .join(",")
        )
    };
    let source_values = rows(
        &mut source_admin,
        &fingerprint(&format!("coldctl_test_source.{source_table}")),
        &[],
    )
    .await
    .unwrap();
    let target_values = rows(
        &mut target_admin,
        &fingerprint(&format!("coldctl_test_restore.{target_table}")),
        &[],
    )
    .await
    .unwrap();
    let bytes = |rows: Vec<tiberius::Row>| {
        let mut out = rows
            .iter()
            .map(|r| {
                (0..columns.len())
                    .map(|i| r.get::<&[u8], _>(i).map(<[u8]>::to_vec))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        out.sort();
        out
    };
    assert_eq!(
        bytes(source_values),
        bytes(target_values),
        "round-trip values differ"
    );
    // Tampering is caught by full prefix validation on the next invocation.
    run(
        &mut target_admin,
        &format!("UPDATE {target_table} SET note=N'tampered' WHERE id=0"),
    )
    .await;
    assert!(
        postgres_restore::run(&paths, &done.id, restore(&restored))
            .await
            .is_err()
    );
    // Recreating the source table with identical columns cannot resume the old identity.
    let mut fresh = run_options(Some(2));
    fresh.allow_repeat = true;
    let stopped = executor::run(&paths, "events", fresh).await.unwrap();
    run(
        &mut source_admin,
        &format!("DROP TABLE {source_table}; CREATE TABLE {source_table}({COLUMNS})"),
    )
    .await;
    assert!(
        executor::resume_with_controls(
            &paths,
            &stopped.id,
            true,
            ExecutionControls::default(),
            Default::default()
        )
        .await
        .is_err()
    );
    let journal = format!(
        "_coldctl_restore_{:x}",
        <sha2::Sha256 as sha2::Digest>::digest(format!("dbo:{restored}"))
    );
    run(
        &mut target_admin,
        &format!(
            "DROP TABLE {target_table}; DROP TABLE {}; DROP USER {w};",
            sqlserver::table("dbo", &journal[..58]),
            w = q(&writer)
        ),
    )
    .await;
    run(
        &mut source_admin,
        &format!(
            "DROP TABLE {source_table}; DROP USER {r}; DROP LOGIN {r}; DROP LOGIN {w};",
            r = q(&reader),
            w = q(&writer)
        ),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires a disposable SQL Server 2019/2022 source database"]
async fn sqlserver_scans_signed_key_extremes_and_rejects_unqualified_tables() {
    let (config, mut admin) = admin("COLDCTL_TEST_SQLSERVER_URL").await;
    let resolved = config.resolve().unwrap();
    let n = suffix();
    let policy = |table: &str, batch_size| coldctl_core::policy::model::Policy {
        id: "fixture".into(),
        name: "fixture".into(),
        source: "fixture".into(),
        destination: "fixture".into(),
        created_at: "test".into(),
        config: PolicyConfig {
            schema: "dbo".into(),
            table: table.into(),
            time_column: "created_at".into(),
            older_than_days: 30,
            batch_size,
            equals_column: None,
            equals_value: None,
            keep_archive_days: None,
        },
    };
    let name = format!("keys_{n}");
    let qualified = sqlserver::table("dbo", &name);
    run(&mut admin, &format!("CREATE TABLE {qualified}(id BIGINT PRIMARY KEY, created_at DATETIMEOFFSET, region NVARCHAR(10) COLLATE Latin1_General_CI_AS)")).await;
    let expected = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
    for key in expected {
        run(
            &mut admin,
            &format!("INSERT INTO {qualified} VALUES({key}, '2020-01-01 00:00 +14:00', N'eu')"),
        )
        .await;
    }
    run(
        &mut admin,
        &format!("INSERT INTO {qualified} VALUES(5, '2020-01-01 00:00 +00:00', N'us')"),
    )
    .await;
    let mut scan = archive::SqlserverArchive::connect(resolved.clone())
        .await
        .unwrap();
    let mut filtered = policy(&name, 1);
    filtered.config.equals_column = Some("region".into());
    filtered.config.equals_value = Some("eu".into());
    let plan = scan.plan(filtered, "unused".into()).await.unwrap();
    let upper = scan.upper_key(&plan).await.unwrap().unwrap();
    let mut last = None;
    for key in expected {
        let batch = scan.read_batch(&plan, last, upper).await.unwrap().unwrap();
        assert_eq!(batch.rows.len(), 1);
        assert_eq!(batch.rows[0][0].as_deref(), Some(key.to_string().as_str()));
        last = Some(batch.last_key.integer().unwrap());
    }
    assert!(scan.read_batch(&plan, last, upper).await.unwrap().is_none());
    // Equality filters are restricted to character columns.
    let mut numeric = policy(&name, 1);
    numeric.config.equals_column = Some("id".into());
    numeric.config.equals_value = Some("1".into());
    assert!(scan.plan(numeric, "unused".into()).await.is_err());
    run(&mut admin, &format!("DROP TABLE {qualified}")).await;
    for (i, definition) in [
        "id BIGINT PRIMARY KEY, created_at DATE, payload XML",
        "id NVARCHAR(20) PRIMARY KEY, created_at DATE",
        "id INT, other INT, created_at DATE, PRIMARY KEY(id, other)",
        "id INT PRIMARY KEY, created_at DATE, total AS id * 2",
        "id INT PRIMARY KEY, created_at DATE, version ROWVERSION",
        "id INT PRIMARY KEY, created_at TIME",
        "id INT, created_at DATE",
    ]
    .iter()
    .enumerate()
    {
        let rejected = format!("rejected_{n}_{i}");
        run(
            &mut admin,
            &format!(
                "CREATE TABLE {}({definition})",
                sqlserver::table("dbo", &rejected)
            ),
        )
        .await;
        assert!(
            scan.plan(policy(&rejected, 2), "unused".into())
                .await
                .is_err(),
            "{definition}"
        );
        run(
            &mut admin,
            &format!("DROP TABLE {}", sqlserver::table("dbo", &rejected)),
        )
        .await;
    }
    // Oversized rows are refused rather than truncated.
    let wide = format!("wide_{n}");
    let wide_table = sqlserver::table("dbo", &wide);
    run(&mut admin, &format!("CREATE TABLE {wide_table}(id INT PRIMARY KEY, created_at DATE, body VARBINARY(MAX)); INSERT INTO {wide_table} VALUES(1, '2020-01-01', CAST(REPLICATE(CAST('x' AS varchar(max)), 30001) AS varbinary(max)))")).await;
    let plan = scan.plan(policy(&wide, 2), "unused".into()).await.unwrap();
    let upper = scan.upper_key(&plan).await.unwrap().unwrap();
    let error = scan.read_batch(&plan, None, upper).await.err().unwrap();
    assert!(error.to_string().contains("byte limit"));
    run(&mut admin, &format!("DROP TABLE {wide_table}")).await;
}

pub(crate) fn delete_options(max_batches: Option<u64>) -> coldctl_core::archive::deletion::Options {
    coldctl_core::archive::deletion::Options {
        confirm_delete: true,
        confirm_original_source: true,
        max_batches,
        shutdown: Default::default(),
    }
}

#[tokio::test]
#[ignore = "requires a disposable SQL Server 2019/2022 source database and the built connector"]
async fn sqlserver_verified_deletion_guards_rollback_and_resume() {
    use coldctl_core::archive::deletion;
    let (admin_config, mut admin) = admin("COLDCTL_TEST_SQLSERVER_URL").await;
    let resolved = admin_config.resolve().unwrap();
    let n = suffix();
    let name = format!("delete_{n}");
    let target = sqlserver::table("dbo", &name);
    let deleter = format!("coldctl_deleter_{n}");
    let blind = format!("coldctl_blind_{n}");
    let password = std::env::var("COLDCTL_TEST_SQLSERVER_ROLE_PASSWORD").unwrap();
    run(&mut admin, &format!("CREATE TABLE {target}(id BIGINT PRIMARY KEY, created_at DATETIME2 NOT NULL, note NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC, bytes VARBINARY(8))")).await;
    for key in [i64::MIN, -1, 0, 1, 2, i64::MAX] {
        run(
            &mut admin,
            &format!("INSERT INTO {target} VALUES({key}, '2020-01-01', N'original 雪', 0x00FF)"),
        )
        .await;
    }
    run(
        &mut admin,
        &format!("INSERT INTO {target} VALUES(99, SYSUTCDATETIME(), N'recent', NULL)"),
    )
    .await;
    // Least privilege: SELECT and DELETE on the table plus database VIEW DEFINITION.
    run(&mut admin, &format!(
        "CREATE LOGIN {d} WITH PASSWORD=N'{password}', CHECK_POLICY=OFF; CREATE USER {d} FOR LOGIN {d}; \
         GRANT SELECT, DELETE ON {target} TO {d}; GRANT VIEW DEFINITION TO {d}; \
         CREATE LOGIN {b} WITH PASSWORD=N'{password}', CHECK_POLICY=OFF; CREATE USER {b} FOR LOGIN {b}; \
         GRANT SELECT, DELETE ON {target} TO {b};",
        d = q(&deleter), b = q(&blind)
    )).await;
    let role = |user: &str| {
        SourceConnection::from_url(
            &format!(
                "sqlserver://{user}@{}:{}/coldctl_test_source?sslmode=disable",
                resolved.host, resolved.port
            ),
            Some("COLDCTL_TEST_SQLSERVER_ROLE_PASSWORD".into()),
        )
        .unwrap()
    };
    let temp = tempfile::tempdir().unwrap();
    let paths = StatePaths::resolve(Some(&temp.path().join("state"))).unwrap();
    state::initialize(&paths, "test").unwrap();
    sources::add(&paths, "source", role(&deleter)).unwrap();
    destinations::add_local(&paths, "disk", &temp.path().join("archive")).unwrap();
    store::policy_create(
        &paths,
        "events",
        "source",
        "disk",
        PolicyConfig {
            schema: "dbo".into(),
            table: name.clone(),
            time_column: "created_at".into(),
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
    let count_sql = format!("SELECT COUNT_BIG(*) FROM {target}");
    // A changed value in the second row rolls back the first row's deletion too.
    run(
        &mut admin,
        &format!("UPDATE {target} SET note=N'changed' WHERE id=-1"),
    )
    .await;
    assert!(
        deletion::run(&paths, &job.id, delete_options(None))
            .await
            .is_err()
    );
    assert_eq!(scalar(&mut admin, &count_sql).await, 7);
    run(
        &mut admin,
        &format!("UPDATE {target} SET note=N'original 雪' WHERE id=-1"),
    )
    .await;
    // Triggers and every incoming foreign key are refused, even NO ACTION ones.
    run(
        &mut admin,
        &format!("EXEC('CREATE TRIGGER dbo.tr_{n} ON {target} AFTER DELETE AS RETURN')"),
    )
    .await;
    assert!(
        deletion::run(&paths, &job.id, delete_options(None))
            .await
            .is_err()
    );
    run(&mut admin, &format!("DROP TRIGGER dbo.tr_{n}")).await;
    let child = sqlserver::table("dbo", &format!("child_{n}"));
    run(&mut admin, &format!("CREATE TABLE {child}(id INT PRIMARY KEY, parent BIGINT REFERENCES {target}(id) ON DELETE CASCADE)")).await;
    let error = deletion::run(&paths, &job.id, delete_options(None))
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("incoming foreign keys"),
        "{error}"
    );
    run(&mut admin, &format!("DROP TABLE {child}")).await;
    assert_eq!(scalar(&mut admin, &count_sql).await, 7);
    // Without VIEW DEFINITION hidden triggers or keys cannot be ruled out.
    let blind_paths = StatePaths::resolve(Some(&temp.path().join("blind"))).unwrap();
    state::initialize(&blind_paths, "test").unwrap();
    sources::add(&blind_paths, "source", role(&blind)).unwrap();
    destinations::add_local(&blind_paths, "disk", &temp.path().join("blind-archive")).unwrap();
    store::policy_create(
        &blind_paths,
        "events",
        "source",
        "disk",
        PolicyConfig {
            schema: "dbo".into(),
            table: name.clone(),
            time_column: "created_at".into(),
            older_than_days: 365,
            batch_size: 2,
            equals_column: None,
            equals_value: None,
            keep_archive_days: None,
        },
    )
    .unwrap();
    let blind_job = executor::run(&blind_paths, "events", run_options(None))
        .await
        .unwrap();
    let error = deletion::run(&blind_paths, &blind_job.id, delete_options(None))
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().to_lowercase().contains("permission"),
        "{error}"
    );
    assert_eq!(scalar(&mut admin, &count_sql).await, 7);
    // One batch, then a row deleted outside coldctl is counted absent on resume.
    let first_batch = deletion::run(&paths, &job.id, delete_options(Some(1)))
        .await
        .unwrap();
    assert_eq!(
        (first_batch.rows_deleted, first_batch.completed),
        (2, false)
    );
    run(&mut admin, &format!("DELETE FROM {target} WHERE id=1")).await;
    let done = deletion::run(&paths, &job.id, delete_options(None))
        .await
        .unwrap();
    assert!(done.completed);
    assert_eq!(
        (done.rows_processed, done.rows_deleted, done.rows_absent),
        (6, 5, 1)
    );
    // Only the recent, never-archived row remains; a rerun changes nothing.
    assert_eq!(scalar(&mut admin, &count_sql).await, 1);
    assert_eq!(
        scalar(&mut admin, &format!("SELECT MIN(id) FROM {target}")).await,
        99
    );
    assert!(
        deletion::run(&paths, &job.id, delete_options(None))
            .await
            .unwrap()
            .completed
    );
    assert_eq!(scalar(&mut admin, &count_sql).await, 1);
    run(
        &mut admin,
        &format!(
            "DROP TABLE {target}; DROP USER {d}; DROP LOGIN {d}; DROP USER {b}; DROP LOGIN {b};",
            d = q(&deleter),
            b = q(&blind)
        ),
    )
    .await;
}
