use super::{
    checkpoint as journal, executor,
    progress::{Observer, Reporter, Stage},
};
use crate::{
    destination::local::{LocalDestination, fingerprint},
    error::Error,
    paths::StatePaths,
    state::archive as store,
};
use arrow_array::{Array, Int16Array, Int32Array, Int64Array};
use arrow_schema::DataType;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;
use std::time::Instant;

#[derive(Debug, Serialize)]
pub struct Verification {
    pub job_id: String,
    pub rows: i64,
    pub objects: i64,
    pub bytes: i64,
    pub verified: bool,
    pub elapsed_seconds: f64,
    pub integrity_basis: &'static str,
}
fn invalid<T>(_: T) -> Error {
    Error::Archive("Parquet verification failed; row values are omitted from diagnostics")
}

pub fn verify(paths: &StatePaths, id: &str) -> Result<Verification, Error> {
    verify_with_progress(paths, id, None)
}
pub fn verify_with_progress(
    paths: &StatePaths,
    id: &str,
    observer: Option<Observer>,
) -> Result<Verification, Error> {
    let _guard = journal::lock(paths, id)?;
    verify_observed(paths, id, observer)
}
pub(crate) fn verify_observed(
    paths: &StatePaths,
    id: &str,
    observer: Option<Observer>,
) -> Result<Verification, Error> {
    crate::retention::require_not_disposed(paths, id)?;
    if store::job_show(paths, id)?.status != store::JobStatus::Completed {
        return Err(Error::Archive(
            "verification requires a completed job; resume interrupted jobs first",
        ));
    }
    let mut progress = Reporter::new(paths, id, Instant::now(), observer)?;
    progress.stage(Stage::Verifying)?;
    let result = verify_contents(paths, id);
    match &result {
        Ok(_) => {
            store::job_clear_failure(paths, id)?;
            progress.stage(Stage::Verified)?;
        }
        Err(error) => {
            store::job_failure(paths, id, error)?;
            progress.stage(Stage::VerificationFailed)?;
        }
    }
    result
}
fn verify_contents(paths: &StatePaths, id: &str) -> Result<Verification, Error> {
    let started = Instant::now();
    journal::verified(paths, id, false)?;
    let job = store::job_show(paths, id)?;
    if job.status != store::JobStatus::Completed {
        return Err(Error::Archive(
            "verification requires a completed job; resume interrupted jobs first",
        ));
    }
    let checkpoint = journal::load(paths, id)?;
    let manifest = checkpoint
        .manifest
        .ok_or(Error::Archive("missing manifest checkpoint"))?;
    let destination = crate::destination::for_job(&job)?;
    if job.imported {
        super::recovery::regular(&job.storage_root.join(id), true)?;
        super::recovery::regular(
            &LocalDestination::new(job.storage_root.clone())?.object_path(&manifest.key)?,
            false,
        )?;
    }
    destination.verify(&manifest)?;
    let expected = executor::manifest_file(paths, id, &job.plan, checkpoint.upper)?;
    let (bytes, hash) = fingerprint(expected.path())?;
    if manifest.key != format!("{id}/manifest.json")
        || bytes != manifest.bytes
        || hash != manifest.sha256
    {
        return Err(Error::Archive("manifest does not match job checkpoints"));
    }
    verify_batches(paths, &job)?;
    journal::verified(paths, id, true)?;
    Ok(Verification {
        job_id: id.into(),
        rows: job.rows_processed,
        objects: job.objects_created,
        bytes: job.bytes_written,
        verified: true,
        elapsed_seconds: started.elapsed().as_secs_f64(),
        integrity_basis: if job.imported {
            "supplied_manifest_not_authenticated"
        } else {
            "existing_local_journal"
        },
    })
}

/// Establish the archive before source deletion (R10b).
///
/// Full verification re-downloads and decodes every object. When an earlier full
/// verification passed, and the manifest and every batch carry a provider version
/// identity, that evidence is bound to exact immutable versions: it is enough to
/// confirm each recorded version still exists with its recorded size and that the
/// local journal still reproduces the manifest. Each batch is then read again, by
/// that version and checksum, as deletion compares rows. Anything less (local
/// storage, unversioned buckets, no prior verification, legacy receipts) falls
/// back to full verification automatically. A recorded version that has vanished
/// is an error, never a fallback.
pub(crate) fn verify_for_deletion(paths: &StatePaths, id: &str) -> Result<&'static str, Error> {
    crate::retention::require_not_disposed(paths, id)?;
    let job = store::job_show(paths, id)?;
    if job.status != store::JobStatus::Completed {
        return Err(Error::Archive(
            "verification requires a completed job; resume interrupted jobs first",
        ));
    }
    let checkpoint = journal::load(paths, id)?;
    let manifest = checkpoint
        .manifest
        .clone()
        .ok_or(Error::Archive("missing manifest checkpoint"))?;
    let mut receipts = vec![manifest.clone()];
    for sequence in 1..=job.objects_created {
        let (entry, committed) = journal::entry(paths, id, sequence)?
            .ok_or(Error::Archive("missing batch checkpoint"))?;
        if !committed {
            return Err(Error::Archive("invalid batch checkpoint"));
        }
        receipts.push(entry.batch.object);
    }
    let versioned = receipts.iter().all(|r| r.version.is_some());
    if job.imported || job.verified_at.is_none() || !versioned {
        verify_observed(paths, id, None)?;
        return Ok("full_content");
    }
    let expected = executor::manifest_file(paths, id, &job.plan, checkpoint.upper)?;
    let (bytes, hash) = fingerprint(expected.path())?;
    if manifest.key != format!("{id}/manifest.json")
        || bytes != manifest.bytes
        || hash != manifest.sha256
    {
        return Err(Error::Archive("manifest does not match job checkpoints"));
    }
    let destination = crate::destination::for_job(&job)?;
    for receipt in &receipts {
        if !destination.confirm_version(receipt)? {
            verify_observed(paths, id, None)?;
            return Ok("full_content");
        }
    }
    Ok("version_bound_incremental")
}

pub(crate) fn verify_batches(paths: &StatePaths, job: &store::Job) -> Result<(), Error> {
    crate::retention::require_not_disposed(paths, &job.id)?;
    let checkpoint = journal::load(paths, &job.id)?;
    let destination = crate::destination::for_job(job)?;
    let key_index = job
        .plan
        .columns
        .iter()
        .position(|c| c.name == job.plan.primary_key)
        .ok_or(Error::Archive("missing primary key column"))?;
    let mut rows = 0i64;
    let mut bytes = 0i64;
    let mut last = None;
    for sequence in 1..=job.objects_created {
        let (entry, committed) = journal::entry(paths, &job.id, sequence)?
            .ok_or(Error::Archive("missing batch checkpoint"))?;
        if !committed
            || entry.batch.object.key != format!("{}/batch-{sequence:08}.parquet", job.id)
            || entry.batch.rows <= 0
            || entry.batch.rows > i64::from(job.plan.policy.config.batch_size)
        {
            return Err(Error::Archive("invalid batch checkpoint"));
        }
        if job.imported {
            super::recovery::regular(
                &LocalDestination::new(job.storage_root.clone())?
                    .object_path(&entry.batch.object.key)?,
                false,
            )?;
        }
        let file = destination.read_verified(&entry.batch.object)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(invalid)?;
        if builder.schema().fields().len() != job.plan.columns.len() {
            return Err(invalid(()));
        }
        for (field, column) in builder.schema().fields().iter().zip(&job.plan.columns) {
            let kind = match column.postgres_type.as_str() {
                "int2" => DataType::Int16,
                "int4" => DataType::Int32,
                "int8" => DataType::Int64,
                "float4" => DataType::Float32,
                "float8" => DataType::Float64,
                "bool" => DataType::Boolean,
                _ => DataType::Utf8,
            };
            if field.name() != &column.name
                || field.is_nullable() != column.nullable
                || field.data_type() != &kind
                || field
                    .metadata()
                    .get(if crate::source::native_type(&column.postgres_type) {
                        "coldctl.native_type"
                    } else {
                        "coldctl.postgres_type"
                    })
                    != Some(&column.postgres_type)
            {
                return Err(invalid(()));
            }
        }
        let mut count = 0i64;
        for batch in builder.with_batch_size(1000).build().map_err(invalid)? {
            let batch = batch.map_err(invalid)?;
            count += batch.num_rows() as i64;
            if count > entry.batch.rows {
                return Err(invalid(()));
            }
            let keys = batch.column(key_index);
            if keys.null_count() != 0 {
                return Err(invalid(()));
            }
            for index in 0..batch.num_rows() {
                let key = if let Some(a) = keys.as_any().downcast_ref::<Int64Array>() {
                    super::key::ArchiveKey::from(a.value(index))
                } else if let Some(a) = keys.as_any().downcast_ref::<Int32Array>() {
                    super::key::ArchiveKey::from(i64::from(a.value(index)))
                } else if let Some(a) = keys.as_any().downcast_ref::<Int16Array>() {
                    super::key::ArchiveKey::from(i64::from(a.value(index)))
                } else if let Some(a) = keys.as_any().downcast_ref::<arrow_array::StringArray>() {
                    if job.plan.columns[key_index].postgres_type == crate::format::bson::ID_TYPE {
                        if job.plan.columns != crate::format::bson::columns() {
                            return Err(invalid(()));
                        }
                        let raw = batch
                            .column(1)
                            .as_any()
                            .downcast_ref::<arrow_array::StringArray>()
                            .ok_or_else(|| invalid(()))?;
                        if raw.is_null(index) {
                            return Err(invalid(()));
                        }
                        let row = vec![
                            Some(a.value(index).to_owned()),
                            Some(raw.value(index).to_owned()),
                        ];
                        crate::format::bson::validate_eligibility(
                            &row,
                            &job.plan.policy.config.time_column,
                            &job.plan.cutoff_utc,
                        )?;
                        crate::format::bson::key(a.value(index))?
                    } else {
                        super::key::ArchiveKey::from(crate::source::key_cursor(
                            &job.plan.columns[key_index].postgres_type,
                            a.value(index),
                        )?)
                    }
                } else {
                    return Err(invalid(()));
                };
                if last.is_some_and(|v| !key.follows(v))
                    || checkpoint.upper.is_none_or(|v| !key.within(v))
                {
                    return Err(Error::Archive(
                        "archive primary keys are out of order or bounds",
                    ));
                }
                last = Some(key);
            }
        }
        if count != entry.batch.rows || last != Some(entry.batch.last_key) {
            return Err(Error::Archive(
                "archive batch row count or boundary mismatch",
            ));
        }
        rows = rows.checked_add(count).ok_or_else(|| invalid(()))?;
        bytes = bytes
            .checked_add(i64::try_from(entry.batch.object.bytes).map_err(invalid)?)
            .ok_or_else(|| invalid(()))?;
    }
    if rows != job.rows_processed || bytes != job.bytes_written || last != job.last_key {
        return Err(Error::Archive("archive totals do not match job progress"));
    }
    Ok(())
}
