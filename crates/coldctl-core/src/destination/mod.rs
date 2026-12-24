pub mod azure;
pub mod gcs;
pub mod local;
#[cfg(test)]
pub(crate) mod memory;
mod object;
pub mod s3;
mod storage;
pub(crate) use local::fingerprint;
pub use storage::{DestinationConfig, for_archive_write, for_job, open};

use crate::error::Error;
use serde::Serialize;
use std::path::PathBuf;

#[derive(Debug, Serialize)]
pub struct Destination {
    pub id: String,
    pub name: String,
    pub destination_type: String,
    pub path: PathBuf,
    pub created_at: String,
    pub config: Option<DestinationConfig>,
}

#[derive(Debug, Serialize)]
pub struct AccessCheck {
    pub path: PathBuf,
    pub writable: bool,
    pub readable: bool,
    pub probe_removed: bool,
}

/// Shared sink contract: relative keys, create-only publication and verified reads.
///
/// Object version identity (R10b): when the provider reports a reliable version
/// (S3 version ID, Azure blob version, GCS generation), the receipt records it and
/// every later read fetches exactly that version, never whatever currently sits at
/// the key. Without a version, reads fall back to the key and callers fall back to
/// full content verification.
pub trait ArchiveDestination {
    fn exists(&self, key: &str) -> Result<bool, Error>;
    /// Return a seekable file containing exactly the checksum-verified object,
    /// read from its recorded version when it has one.
    /// Remote implementations use a bounded, automatically deleted temporary file.
    fn read_verified(&self, object: &StoredObject) -> Result<std::fs::File, Error>;
    fn test_access(&self) -> Result<AccessCheck, Error>;
    /// Create without overwrite, read-back verify, then return the content receipt,
    /// including the provider's version identity when it reports one.
    fn put_file(&self, key: &str, source: &std::path::Path) -> Result<StoredObject, Error>;
    /// Verify size and checksum; return the version that was read, if any.
    fn verify(&self, object: &StoredObject) -> Result<Option<String>, Error>;
    /// Cheaply confirm that the receipt's exact recorded version still exists with
    /// the recorded size, without downloading it. `Ok(false)` means the receipt has
    /// no version identity, so the caller must fall back to full verification.
    fn confirm_version(&self, object: &StoredObject) -> Result<bool, Error>;
    /// Retention disposal only: permanently remove exactly this recorded object,
    /// by its recorded version when it has one (not just its key, which on a
    /// versioned bucket would only hide it). Already gone counts as removed, so
    /// an interrupted disposal can repeat it. Object Lock refusals are errors.
    fn dispose(&self, object: &StoredObject) -> Result<(), Error>;
    /// Whether the recorded object (its recorded version) can no longer be read.
    fn is_gone(&self, object: &StoredObject) -> Result<bool, Error>;
    /// Set or clear a storage legal hold on the recorded object version.
    /// `Ok(false)` when this destination does not manage Object Lock.
    fn set_legal_hold(&self, _object: &StoredObject, _on: bool) -> Result<bool, Error> {
        Ok(false)
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StoredObject {
    pub key: String,
    pub bytes: u64,
    pub sha256: String,
    /// Provider version identity of the exact object written. Absent for local
    /// storage and for remote stores without versioning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

/// Provider version strings that do not identify one immutable object version.
/// S3 reports `null` for objects written while versioning is suspended.
pub(crate) fn reliable_version(version: Option<String>) -> Option<String> {
    version.filter(|v| !v.is_empty() && v != "null" && v.len() <= 1024)
}

pub fn validate_name(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::DestinationConfiguration(
            "name must contain 1â€“64 ASCII letters, digits, hyphens, or underscores",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod cloud_auth_tests;
