//! SQL Server size observations and bounded, online space reclamation.
//!
//! Reclamation runs `ALTER INDEX ... REORGANIZE WITH (LOB_COMPACTION = ON)` one
//! index at a time. REORGANIZE is online on every edition, takes only short-lived
//! page locks, and keeps completed work if it stops. Freed pages become reusable
//! inside the database; data files are never shrunk.
use crate::{
    archive::SqlserverArchive,
    sqlserver::{self, bad, first, q, rows, table},
};
use coldctl_core::{
    archive::outcomes::{ReclaimOptions, ReclaimResult, Snapshot},
    error::Error,
    source::{config::ResolvedConnection, connector::DeleteSpec},
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn session(
    connection: ResolvedConnection,
    spec: &DeleteSpec,
) -> Result<SqlserverArchive, Error> {
    if spec.plan.safety.is_none() {
        return Err(Error::Archive("missing original safety contract"));
    }
    let mut archive = SqlserverArchive::connect(connection).await?;
    if archive.identity() != spec.source_identity {
        return Err(Error::Archive("original source identity changed"));
    }
    archive.validate_resume(&spec.plan).await?;
    Ok(archive)
}

/// Reserved bytes from catalog views (no server-state permission needed). Free
/// space inside the table's data pages is optional: it needs VIEW DATABASE STATE.
async fn snapshot(archive: &mut SqlserverArchive, object_id: i32) -> Result<Snapshot, Error> {
    let row = first(
        archive.conn(),
        "SELECT CAST(ISNULL(SUM(CASE WHEN p.index_id IN (0,1) THEN a.total_pages END),0) AS bigint)*8192, \
                CAST(ISNULL(SUM(CASE WHEN p.index_id > 1 THEN a.total_pages END),0) AS bigint)*8192 \
         FROM sys.partitions p JOIN sys.allocation_units a \
           ON a.container_id = CASE WHEN a.type = 2 THEN p.partition_id ELSE p.hobt_id END \
         WHERE p.object_id = @P1",
        &[&object_id],
    )
    .await?
    .ok_or_else(bad)?;
    let value = |i| row.try_get::<i64, _>(i).ok().flatten().ok_or_else(bad);
    let (table_bytes, index_bytes) = (value(0)? as u64, value(1)? as u64);
    // SAMPLED reads about 1% of a large table's leaf pages. Unknown, never zero, on failure.
    let free = first(
        archive.conn(),
        "SELECT CAST(SUM(page_count * 8192.0 * (100.0 - avg_page_space_used_in_percent) / 100.0) AS bigint) \
         FROM sys.dm_db_index_physical_stats(DB_ID(), @P1, NULL, NULL, 'SAMPLED') \
         WHERE index_id IN (0,1) AND index_level = 0 AND alloc_unit_type_desc = 'IN_ROW_DATA'",
        &[&object_id],
    )
    .await
    .ok()
    .flatten()
    .and_then(|r| r.try_get::<i64, _>(0).ok().flatten())
    .map(|v| v.max(0) as u64);
    Ok(Snapshot {
        observed_at_unix_ms: now(),
        table_bytes,
        index_bytes,
        heap_free_bytes: free,
        // SQL Server has no per-table file; the database files are not resized.
        filenode: 0,
        physical_allocated_bytes: None,
    })
}

pub async fn measure(connection: ResolvedConnection, spec: DeleteSpec) -> Result<Snapshot, Error> {
    let object_id = i32::try_from(spec.plan.table_oid).map_err(|_| bad())?;
    let mut archive = session(connection, &spec).await?;
    snapshot(&mut archive, object_id).await
}

const EXPIRED: &str = "maintenance deadline expired while one index was being reorganized; check sys.dm_exec_requests for a running ALTER INDEX before retrying";

pub async fn reclaim(
    connection: ResolvedConnection,
    spec: DeleteSpec,
    options: ReclaimOptions,
) -> Result<ReclaimResult, Error> {
    let remaining = options.remaining_ms(now())?;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(remaining);
    let object_id = i32::try_from(spec.plan.table_oid).map_err(|_| bad())?;
    let target = table(
        &spec.plan.policy.config.schema,
        &spec.plan.policy.config.table,
    );
    let mut archive = session(connection.clone(), &spec).await?;
    // One coldctl reclaim per table across agents; released when the session closes.
    let held = first(
        archive.conn(),
        &format!(
            "DECLARE @r int; EXEC @r = sp_getapplock @Resource = N'coldctl-reclaim-{object_id}', \
             @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 0; SELECT @r"
        ),
        &[],
    )
    .await?
    .and_then(|r| r.try_get::<i32, _>(0).ok().flatten());
    if held.is_none_or(|r| r < 0) {
        return Err(Error::Archive("table reclamation is already active"));
    }
    let permitted = first(
        archive.conn(),
        "SELECT HAS_PERMS_BY_NAME(@P1, 'OBJECT', 'ALTER')",
        &[&target.as_str()],
    )
    .await?
    .and_then(|r| r.try_get::<i32, _>(0).ok().flatten());
    if permitted != Some(1) {
        return Err(Error::Archive(
            "reclaim requires ALTER permission on the table to reorganize its indexes",
        ));
    }
    let before = snapshot(&mut archive, object_id).await?;
    let mut r = ReclaimResult {
        failure: None,
        method: "reorganize".into(),
        status: "refused".into(),
        before,
        after: None,
        required_free_bytes: None,
        minimum_free_bytes: None,
    };
    let indexes = rows(
        archive.conn(),
        "SELECT index_id, name FROM sys.indexes WHERE object_id = @P1 AND index_id > 0 \
         AND is_disabled = 0 AND is_hypothetical = 0 AND type IN (1, 2) ORDER BY index_id",
        &[&object_id],
    )
    .await?;
    let heap = first(
        archive.conn(),
        "SELECT 1 FROM sys.indexes WHERE object_id = @P1 AND index_id = 0",
        &[&object_id],
    )
    .await?
    .is_some();
    if heap {
        r.failure = Some(
            "SQL Server reclaim compacts clustered tables; rebuild this heap table during your own maintenance".into(),
        );
        return Ok(r);
    }
    let names = indexes
        .iter()
        .map(|row| sqlserver::required(row, 1))
        .collect::<Result<Vec<_>, _>>()?;
    sqlserver::batch(
        archive.conn(),
        &format!(
            "SET LOCK_TIMEOUT {}",
            u64::from(options.wait_timeout_seconds) * 1000
        ),
    )
    .await?;
    for name in &names {
        if options.remaining_ms(now()).is_err()
            || deadline.saturating_duration_since(tokio::time::Instant::now())
                < Duration::from_secs(1)
        {
            r.status = "window_expired".into();
            r.failure =
                Some("maintenance window ended between indexes; completed work is kept".into());
            break;
        }
        let statement = format!(
            "ALTER INDEX {} ON {target} REORGANIZE WITH (LOB_COMPACTION = ON)",
            q(name)
        );
        match tokio::time::timeout_at(
            deadline - Duration::from_millis(500),
            sqlserver::batch(archive.conn(), &statement),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                r.status = "failed".into();
                r.failure = Some(match error {
                    Error::Archive(reason) => reason.to_owned(),
                    _ => "SQL Server maintenance failed; completed work is kept".into(),
                });
                break;
            }
            Err(_) => {
                // The driver cannot cancel a running statement; the server may still finish it.
                r.status = "window_expired_inspect_required".into();
                r.failure = Some(EXPIRED.into());
                drop(archive);
                if let Ok(mut fresh) = session(connection, &spec).await {
                    r.after = snapshot(&mut fresh, object_id).await.ok();
                }
                return Ok(r);
            }
        }
    }
    if r.status == "refused" {
        r.status = "completed_reusable_only".into();
    }
    r.after = Some(snapshot(&mut archive, object_id).await?);
    Ok(r)
}
