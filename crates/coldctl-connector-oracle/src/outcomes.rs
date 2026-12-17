//! Measured outcomes and in-database space reclaim for Oracle.
//!
//! Sizes come from DBA_SEGMENTS (the table, its LOB segments and its indexes).
//! Reclaim runs ALTER TABLE ... SHRINK SPACE COMPACT CASCADE, which moves rows online
//! while DML continues and keeps completed work if stopped, then SHRINK SPACE CASCADE,
//! which briefly locks the table to lower its high-water mark. Space returns to the
//! tablespace for reuse; data files are never resized. Shrink needs row movement,
//! which coldctl never enables on its own, and an automatic segment space
//! management (ASSM) tablespace.
use crate::{
    archive::OracleArchive,
    oracle::{self, bad, integer, table},
};
use coldctl_core::{
    archive::outcomes::{ReclaimOptions, ReclaimResult, Snapshot},
    error::Error,
    source::{config::ResolvedConnection, connector::DeleteSpec},
};
use std::time::{SystemTime, UNIX_EPOCH};

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn session(connection: ResolvedConnection, spec: &DeleteSpec) -> Result<OracleArchive, Error> {
    if spec.plan.safety.is_none() {
        return Err(Error::Archive("missing original safety contract"));
    }
    let mut archive = OracleArchive::connect(connection)?;
    if archive.identity() != spec.source_identity {
        return Err(Error::Archive("original source identity changed"));
    }
    archive.validate_resume(&spec.plan)?;
    Ok(archive)
}

fn snapshot(archive: &OracleArchive, spec: &DeleteSpec) -> Result<Snapshot, Error> {
    let (schema, name) = (
        &spec.plan.policy.config.schema,
        &spec.plan.policy.config.table,
    );
    let row = archive
        .conn()
        .first(
            "SELECT (SELECT NVL(SUM(s.bytes),0) FROM dba_segments s WHERE s.owner=:1 AND (s.segment_name=:2 \
               OR s.segment_name IN (SELECT l.segment_name FROM dba_lobs l WHERE l.owner=:3 AND l.table_name=:4))), \
             (SELECT NVL(SUM(s.bytes),0) FROM dba_segments s JOIN dba_indexes i ON i.owner=s.owner AND i.index_name=s.segment_name \
               WHERE i.table_owner=:5 AND i.table_name=:6 AND i.index_type<>'LOB') FROM dual",
            &[schema, name, schema, name, schema, name],
        )
        .map_err(|e| match e {
            Error::Archive("Oracle permission denied") => Error::Archive(
                "Oracle outcomes need SELECT on DBA_SEGMENTS, DBA_LOBS and DBA_INDEXES (for example SELECT_CATALOG_ROLE)",
            ),
            other => other,
        })?
        .ok_or_else(bad)?;
    let value = |i| integer(&row, i)?.ok_or_else(bad).map(|v| v.max(0) as u64);
    Ok(Snapshot {
        observed_at_unix_ms: now(),
        table_bytes: value(0)?,
        index_bytes: value(1)?,
        heap_free_bytes: None,
        filenode: 0,
        physical_allocated_bytes: None,
    })
}

pub fn measure(connection: ResolvedConnection, spec: DeleteSpec) -> Result<Snapshot, Error> {
    let archive = session(connection, &spec)?;
    snapshot(&archive, &spec)
}

const EXPIRED: &str = "maintenance deadline expired during SHRINK SPACE COMPACT; compacted rows are kept. Check V$SESSION for a running ALTER TABLE before retrying";

pub fn reclaim(
    connection: ResolvedConnection,
    spec: DeleteSpec,
    options: ReclaimOptions,
) -> Result<ReclaimResult, Error> {
    let remaining = options.remaining_ms(now())?;
    let (schema, name) = (
        spec.plan.policy.config.schema.clone(),
        spec.plan.policy.config.table.clone(),
    );
    let target = table(&schema, &name);
    let archive = session(connection.clone(), &spec)?;
    let before = snapshot(&archive, &spec)?;
    let mut r = ReclaimResult {
        failure: None,
        method: "shrink".into(),
        status: "refused".into(),
        before,
        after: None,
        required_free_bytes: None,
        minimum_free_bytes: None,
    };
    let row = archive
        .conn()
        .first(
            "SELECT t.row_movement, \
             (SELECT ts.segment_space_management FROM dba_tablespaces ts WHERE ts.tablespace_name=t.tablespace_name), \
             CASE WHEN USER=:1 THEN 1 \
               WHEN EXISTS (SELECT 1 FROM all_tab_privs WHERE table_schema=:2 AND table_name=:3 AND privilege='ALTER') THEN 1 \
               WHEN EXISTS (SELECT 1 FROM session_privs WHERE privilege='ALTER ANY TABLE') THEN 1 ELSE 0 END \
             FROM all_tables t WHERE t.owner=:4 AND t.table_name=:5",
            &[&schema, &schema, &name, &schema, &name],
        )?
        .ok_or_else(bad)?;
    if integer(&row, 2)? != Some(1) {
        return Err(Error::Archive(
            "reclaim requires ALTER permission on the table to shrink it",
        ));
    }
    if oracle::text(&row, 0)?.as_deref() != Some("ENABLED") {
        r.failure = Some(
            "Oracle shrink needs row movement; coldctl does not change it. Run ALTER TABLE ... ENABLE ROW MOVEMENT if your application allows rowids to change, then retry".into(),
        );
        return Ok(r);
    }
    // Partitioned tables report no tablespace here; their partitions are checked by Oracle.
    if oracle::text(&row, 1)?.is_some_and(|m| m != "AUTO") {
        r.failure = Some(
            "Oracle shrink needs a tablespace with automatic segment space management; reorganize this table during your own maintenance".into(),
        );
        return Ok(r);
    }
    let wait = options.wait_timeout_seconds.clamp(1, 3600);
    archive
        .conn()
        .execute(&format!("ALTER SESSION SET DDL_LOCK_TIMEOUT={wait}"), &[])?;
    let budget = |reserve: u64| -> Option<u32> {
        let left = options.remaining_ms(now()).ok()?;
        let cap = u64::from(options.max_duration_seconds) * 1000;
        let ms = left.min(remaining).min(cap).saturating_sub(reserve);
        (ms >= 1000).then(|| u32::try_from(ms).unwrap_or(u32::MAX))
    };
    let Some(compact) = budget(2000) else {
        r.status = "window_expired".into();
        r.failure = Some("maintenance window too short to start; nothing was changed".into());
        return Ok(r);
    };
    archive.conn().set_call_timeout(Some(compact))?;
    match archive.conn().execute(
        &format!("ALTER TABLE {target} SHRINK SPACE COMPACT CASCADE"),
        &[],
    ) {
        Ok(_) => {}
        Err(Error::Archive(m)) if m.contains("timeout") => {
            r.status = "window_expired_inspect_required".into();
            r.failure = Some(EXPIRED.into());
            drop(archive);
            if let Ok(fresh) = session(connection, &spec) {
                r.after = snapshot(&fresh, &spec).ok();
            }
            return Ok(r);
        }
        Err(error) => {
            r.status = "failed".into();
            r.failure = Some(match error {
                Error::Archive(reason) => reason.to_owned(),
                _ => "Oracle shrink failed; compacted rows are kept".into(),
            });
            r.after = snapshot(&archive, &spec).ok();
            return Ok(r);
        }
    }
    // Lowering the high-water mark takes a brief exclusive lock.
    match budget(1000) {
        Some(ms) => {
            archive.conn().set_call_timeout(Some(ms))?;
            if let Err(error) = archive
                .conn()
                .execute(&format!("ALTER TABLE {target} SHRINK SPACE CASCADE"), &[])
            {
                r.status = "failed".into();
                r.failure = Some(match error {
                    Error::Archive(reason) if reason.contains("timeout") => {
                        "rows were compacted; lowering the high-water mark did not finish in the window. Retry in a later window".into()
                    }
                    Error::Archive(reason) => reason.to_owned(),
                    _ => "Oracle shrink failed; compacted rows are kept".into(),
                });
                if let Ok(fresh) = session(connection, &spec) {
                    r.after = snapshot(&fresh, &spec).ok();
                }
                return Ok(r);
            }
            archive.conn().set_call_timeout(None)?;
            r.status = "completed_reusable_only".into();
        }
        None => {
            r.status = "window_expired".into();
            r.failure = Some(
                "rows were compacted; the window ended before the high-water mark could be lowered"
                    .into(),
            );
        }
    }
    r.after = Some(snapshot(&archive, &spec)?);
    Ok(r)
}
