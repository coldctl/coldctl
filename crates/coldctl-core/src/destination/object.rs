//! Provider-independent create-only writes, bounded verified reads and access probes.
use super::{
    AccessCheck, ArchiveDestination, DestinationConfig, StoredObject,
    local::{LocalDestination, fingerprint},
};
use crate::error::Error;
use futures_util::StreamExt;
use object_store::{ObjectStoreExt, PutMode};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
const MAX_OBJECT: u64 = 128 * 1024 * 1024;
fn bad() -> Error {
    Error::DestinationConfiguration("invalid object key or size")
}
pub(super) fn network(_: impl std::fmt::Debug) -> Error {
    Error::Archive(
        "object storage request failed; check endpoint, credentials and permissions (remote diagnostics redacted)",
    )
}
fn remote(error: object_store::Error) -> Error {
    use object_store::Error::*;
    let (reason, retryable) = match error {
        NotFound { .. } => ("object missing", false),
        PermissionDenied { .. } => ("permission denied", false),
        Unauthenticated { .. } => ("authentication rejected", false),
        AlreadyExists { .. } | Precondition { .. } => (
            "create-only precondition failed; existing object preserved",
            false,
        ),
        NotSupported { .. } => ("required storage operation unsupported", false),
        Generic { .. } | JoinError { .. } => (
            "request failed after bounded retries; remote details redacted",
            true,
        ),
        _ => ("request rejected; remote details redacted", false),
    };
    Error::ObjectStorage { reason, retryable }
}
pub(super) fn key_valid(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 900
        && key
            .split('/')
            .all(|s| !s.is_empty() && s != "." && s != "..")
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/-_.".contains(&b))
}
pub struct ObjectDestination {
    config: DestinationConfig,
    staging: PathBuf,
    /// Object Lock applied to every archive write; see [`Self::with_write_lock`].
    write_lock: Option<WriteLock>,
}
#[derive(Clone)]
struct WriteLock {
    retain_until: String,
    legal_hold: bool,
}
impl ObjectDestination {
    pub fn new(config: impl Into<DestinationConfig>, staging: PathBuf) -> Result<Self, Error> {
        let config = config.into();
        config.validate()?;
        LocalDestination::new(staging.clone())?;
        Ok(Self {
            config,
            staging,
            write_lock: None,
        })
    }
    /// Write archive objects under S3 Object Lock until `retain_until`
    /// (RFC 3339), with a legal hold when `legal_hold` is set.
    pub(crate) fn with_write_lock(
        mut self,
        retain_until: String,
        legal_hold: bool,
    ) -> Result<Self, Error> {
        if self.config.object_lock().is_none() {
            return Err(Error::DestinationConfiguration(
                "destination does not use Object Lock",
            ));
        }
        self.write_lock = Some(WriteLock {
            retain_until,
            legal_hold,
        });
        Ok(self)
    }
    // Existing CLI/verifier contracts are synchronous. Isolate the SDK runtime so these
    // calls also work from the archive executor's Tokio runtime, without nested block_on.
    fn request<T: Send>(
        &self,
        f: impl FnOnce(DestinationConfig) -> Result<T, Error> + Send,
    ) -> Result<T, Error> {
        std::thread::scope(|scope| {
            scope
                .spawn(|| f(self.config.clone()))
                .join()
                .map_err(|_| network("worker"))?
        })
    }
}
pub(super) fn runtime() -> Result<tokio::runtime::Runtime, Error> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(network)
}
impl ArchiveDestination for ObjectDestination {
    fn exists(&self, key: &str) -> Result<bool, Error> {
        self.request(|config| {
            runtime()?.block_on(async {
                match config.build()?.head(&config.key(key)?).await {
                    Ok(_) => Ok(true),
                    Err(object_store::Error::NotFound { .. }) => Ok(false),
                    Err(e) => Err(remote(e)),
                }
            })
        })
    }
    fn put_file(&self, key: &str, source: &Path) -> Result<StoredObject, Error> {
        let (bytes, sha256) = fingerprint(source)?;
        if bytes > MAX_OBJECT {
            return Err(Error::Archive("sink object exceeds 128 MiB batch limit"));
        }
        let mut payload = Vec::new();
        File::open(source)
            .map_err(network)?
            .take(MAX_OBJECT + 1)
            .read_to_end(&mut payload)
            .map_err(network)?;
        if payload.len() as u64 != bytes || format!("{:x}", Sha256::digest(&payload)) != sha256 {
            return Err(Error::Archive("staged object changed"));
        }
        if self.config.object_lock().is_some() && self.write_lock.is_none() && !unlocked_key(key) {
            // A locked destination never receives an unlocked archive object.
            return Err(Error::DestinationConfiguration(
                "destination uses Object Lock; archive writes need the job's retain-until date",
            ));
        }
        let lock = self.write_lock.clone().filter(|_| !unlocked_key(key));
        let written = self.request(move |config| {
            runtime()?.block_on(async {
                if let (Some(lock), DestinationConfig::S3(s3)) = (lock, &config) {
                    return locked_put(s3, &config.key(key)?, payload, &lock).await;
                }
                // Create-only: never use head-then-unconditional-PUT or trust ETags as checksums.
                let result = config
                    .build()?
                    .put_opts(
                        &config.key(key)?,
                        bytes::Bytes::from(payload).into(),
                        PutMode::Create.into(),
                    )
                    .await
                    .map_err(remote)?;
                Ok(super::reliable_version(result.version))
            })
        })?;
        let mut object = StoredObject {
            key: key.to_owned(),
            bytes,
            sha256,
            version: written,
        };
        // Read back the exact version just written. The recorded identity is the
        // one that read was bound to: none when the provider contradicts itself,
        // which leaves this object on full verification.
        object.version = self.verify(&object)?;
        Ok(object)
    }
    fn read_verified(&self, object: &StoredObject) -> Result<File, Error> {
        self.read_observed(object).map(|(file, _)| file)
    }
    fn verify(&self, object: &StoredObject) -> Result<Option<String>, Error> {
        self.read_observed(object).map(|(_, version)| version)
    }
    fn confirm_version(&self, object: &StoredObject) -> Result<bool, Error> {
        let Some(version) = object.version.clone() else {
            return Ok(false);
        };
        let expected = object.clone();
        self.request(move |config| {
            runtime()?.block_on(async {
                let response = config
                    .build()?
                    .get_opts(
                        &config.key(&expected.key)?,
                        object_store::GetOptions {
                            head: true,
                            version: Some(version.clone()),
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| match error {
                        object_store::Error::NotFound { .. } => Error::Archive(
                            "recorded archive object version no longer exists; run full verification",
                        ),
                        error => remote(error),
                    })?;
                if response.meta.size != expected.bytes {
                    return Err(Error::Archive(
                        "recorded archive object version does not match its receipt",
                    ));
                }
                // A provider that answers with another version may have ignored the
                // request; that is not confirmation, so fall back to full verification.
                Ok(super::reliable_version(response.meta.version).is_none_or(|v| v == version))
            })
        })
    }
    fn dispose(&self, object: &StoredObject) -> Result<(), Error> {
        let object = object.clone();
        self.request(move |config| {
            runtime()?.block_on(async {
                let location = config.key(&object.key)?;
                match (&config, &object.version) {
                    (DestinationConfig::S3(s3), Some(version)) => {
                        let reply = s3
                            .signed(
                                object_store::signer::Method::DELETE,
                                &location,
                                &[("versionId", version)],
                                Default::default(),
                                None,
                            )
                            .await?;
                        match reply.status {
                            200 | 204 | 404 => Ok(()),
                            status => Err(super::s3::status_error(status)),
                        }
                    }
                    #[cfg(test)]
                    (DestinationConfig::Memory(memory), version) => {
                        let store = memory.build();
                        if store.exists_version(location.as_ref(), version.as_deref()) {
                            store.delete_version(location.as_ref(), version.as_deref());
                        }
                        Ok(())
                    }
                    (DestinationConfig::S3(_), None) => {
                        match config.build()?.delete(&location).await {
                            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                            Err(error) => Err(remote(error)),
                        }
                    }
                    _ => Err(Error::DestinationConfiguration(
                        "disposal is supported on S3 and local destinations only",
                    )),
                }
            })
        })
    }
    fn is_gone(&self, object: &StoredObject) -> Result<bool, Error> {
        let object = object.clone();
        self.request(move |config| {
            runtime()?.block_on(async {
                match config
                    .build()?
                    .get_opts(
                        &config.key(&object.key)?,
                        object_store::GetOptions {
                            head: true,
                            version: object.version.clone(),
                            ..Default::default()
                        },
                    )
                    .await
                {
                    Err(object_store::Error::NotFound { .. }) => Ok(true),
                    Ok(_) => Ok(false),
                    Err(error) => Err(remote(error)),
                }
            })
        })
    }
    fn set_legal_hold(&self, object: &StoredObject, on: bool) -> Result<bool, Error> {
        let DestinationConfig::S3(s3) = &self.config else {
            return Ok(false);
        };
        if s3.lock.is_none() {
            return Ok(false);
        }
        let object = object.clone();
        self.request(move |config| {
            runtime()?.block_on(async {
                let DestinationConfig::S3(s3) = &config else {
                    return Ok(false);
                };
                let status = if on { "ON" } else { "OFF" };
                let body = format!(
                    "<LegalHold xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>{status}</Status></LegalHold>"
                );
                let mut query = vec![("legal-hold", "")];
                if let Some(version) = &object.version {
                    query.push(("versionId", version));
                }
                let reply = s3
                    .signed(
                        object_store::signer::Method::PUT,
                        &config.key(&object.key)?,
                        &query,
                        Default::default(),
                        Some(body.into_bytes()),
                    )
                    .await?;
                match reply.status {
                    200 => Ok(true),
                    status => Err(super::s3::status_error(status)),
                }
            })
        })
    }
    fn test_access(&self) -> Result<AccessCheck, Error> {
        if let DestinationConfig::S3(s3) = &self.config
            && s3.lock.is_some()
            && !self.request(|config| {
                runtime()?.block_on(async {
                    match &config {
                        DestinationConfig::S3(s3) => s3.object_lock_enabled().await,
                        _ => Ok(false),
                    }
                })
            })?
        {
            return Err(Error::DestinationConfiguration(
                "destination is set to use Object Lock, but the bucket does not have Object Lock enabled",
            ));
        }
        let checked = LocalDestination::new(self.staging.clone())?.test_access()?;
        let key = format!(".coldctl-probe-{}", uuid::Uuid::new_v4());
        let mut source = tempfile::NamedTempFile::new_in(&self.staging).map_err(network)?;
        source
            .write_all(b"coldctl storage probe")
            .map_err(network)?;
        let result = (|| {
            let original = self.put_file(&key, source.path())?;
            // Qualify create-only semantics against this endpoint, using only a
            // disposable probe. Never accept a provider that ignores If-None-Match.
            self.request(|config| {
                runtime()?.block_on(async {
                    match config
                        .build()?
                        .put_opts(
                            &config.key(&key)?,
                            bytes::Bytes::from_static(b"must not replace probe").into(),
                            PutMode::Create.into(),
                        )
                        .await
                    {
                        Err(
                            object_store::Error::AlreadyExists { .. }
                            | object_store::Error::Precondition { .. },
                        ) => Ok(()),
                        Err(error) => Err(remote(error)),
                        Ok(_) => Err(Error::DestinationConfiguration(
                            "storage endpoint does not enforce create-only writes",
                        )),
                    }
                })
            })?;
            self.verify(&original)
        })();
        // Only this unique probe may be deleted; archive deletion is not a sink capability.
        let cleanup = self.request(|config| {
            runtime()?.block_on(async {
                config
                    .build()?
                    .delete(&config.key(&key)?)
                    .await
                    .map_err(remote)
            })
        });
        result?;
        cleanup?;
        Ok(checked)
    }
}
/// Access probes and disposal records are not archive data, so a locked
/// destination writes them without retention: probes must stay deletable.
fn unlocked_key(key: &str) -> bool {
    key.starts_with(".coldctl-probe-") || key.starts_with("disposals/")
}

/// Create-only PUT carrying Object Lock retention (and legal hold), with every
/// lock header bound into the request signature.
async fn locked_put(
    config: &super::s3::S3Config,
    location: &object_store::path::Path,
    payload: Vec<u8>,
    lock: &WriteLock,
) -> Result<Option<String>, Error> {
    use object_store::signer::{HeaderMap, HeaderValue, Method};
    let mode = config.lock.ok_or(Error::DestinationConfiguration(
        "destination does not use Object Lock",
    ))?;
    let mut headers = HeaderMap::new();
    let value = |v: &str| HeaderValue::from_str(v).map_err(|_| bad());
    headers.insert("if-none-match", value("*")?);
    headers.insert("x-amz-object-lock-mode", value(mode.header())?);
    headers.insert(
        "x-amz-object-lock-retain-until-date",
        value(&lock.retain_until)?,
    );
    if lock.legal_hold {
        headers.insert("x-amz-object-lock-legal-hold", value("ON")?);
    }
    let reply = config
        .signed(Method::PUT, location, &[], headers, Some(payload))
        .await?;
    if reply.status != 200 {
        return Err(super::s3::status_error(reply.status));
    }
    Ok(super::reliable_version(reply.version))
}

impl ObjectDestination {
    /// Download into a bounded temporary file, hashing as it streams. When the
    /// receipt records a version, fetch exactly that version and insist the
    /// provider served it.
    fn read_observed(&self, object: &StoredObject) -> Result<(File, Option<String>), Error> {
        if object.bytes > MAX_OBJECT {
            return Err(Error::Archive("sink object exceeds 128 MiB batch limit"));
        }
        crate::fs_security::create_dir(&self.staging)?;
        if !LocalDestination::new(self.staging.clone())?.has_capacity(1024 * 1024, object.bytes)? {
            return Err(Error::Archive(
                "insufficient free space for remote read-back",
            ));
        }
        let mut file = tempfile::tempfile_in(&self.staging).map_err(network)?;
        self.request(move |config| {
            runtime()?.block_on(async {
                let response = config
                    .build()?
                    .get_opts(
                        &config.key(&object.key)?,
                        object_store::GetOptions {
                            version: object.version.clone(),
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(remote)?;
                if response.meta.size != object.bytes {
                    return Err(Error::Archive("remote object size mismatch"));
                }
                // The checksum below proves the content either way. The version is
                // only an identity if the provider served the one requested.
                let reported = super::reliable_version(response.meta.version.clone());
                let observed = match (&object.version, reported) {
                    (Some(requested), Some(reported)) if *requested != reported => None,
                    (Some(requested), _) => Some(requested.clone()),
                    (None, reported) => reported,
                };
                let mut stream = response.into_stream();
                let mut hash = Sha256::new();
                let mut count = 0u64;
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.map_err(remote)?;
                    count = count.checked_add(chunk.len() as u64).ok_or_else(bad)?;
                    if count > object.bytes {
                        return Err(Error::Archive("remote object exceeds expected size"));
                    }
                    hash.update(&chunk);
                    file.write_all(&chunk).map_err(network)?;
                }
                if count != object.bytes || format!("{:x}", hash.finalize()) != object.sha256 {
                    return Err(Error::Archive("remote object checksum mismatch"));
                }
                file.seek(SeekFrom::Start(0)).map_err(network)?;
                Ok((file, observed))
            })
        })
    }
}
