//! Test-only in-process object store with optional per-object versioning.
//!
//! Models the provider behaviour R10b depends on: a versioned store keeps every
//! written version, reports each write's version, serves a requested version even
//! after the key is overwritten, and forgets only an explicitly deleted version.
//! An unversioned store reports no version and keeps only the latest bytes.
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, path::Path,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, LazyLock, Mutex},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryConfig {
    /// Registry name, so separately built handles share one store.
    pub name: String,
    pub versioned: bool,
    /// Report a different version on reads than the one written or requested,
    /// as some emulators do.
    #[serde(default)]
    pub inconsistent: bool,
}

#[derive(Default, Debug)]
struct State {
    next: u64,
    /// key -> version -> bytes; the latest version is the current object.
    objects: BTreeMap<String, BTreeMap<u64, Bytes>>,
}

#[derive(Clone, Debug)]
pub struct VersionedMemory {
    inconsistent: bool,
    versioned: bool,
    state: Arc<Mutex<State>>,
}

static STORES: LazyLock<Mutex<HashMap<String, VersionedMemory>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

impl MemoryConfig {
    pub fn build(&self) -> VersionedMemory {
        STORES
            .lock()
            .unwrap()
            .entry(self.name.clone())
            .or_insert_with(|| VersionedMemory {
                inconsistent: self.inconsistent,
                versioned: self.versioned,
                state: Arc::default(),
            })
            .clone()
    }
}

impl VersionedMemory {
    fn not_found(location: &Path) -> object_store::Error {
        object_store::Error::NotFound {
            path: location.to_string(),
            source: "no such object or version".into(),
        }
    }
    /// Write as an external actor would, bypassing create-only semantics.
    pub fn overwrite(&self, key: &str, bytes: &'static [u8]) {
        let mut state = self.state.lock().unwrap();
        state.next += 1;
        let version = state.next;
        let versions = state.objects.entry(key.into()).or_default();
        if !self.versioned {
            versions.clear();
        }
        versions.insert(version, Bytes::from_static(bytes));
    }
    /// Whether the key (or that exact version) is still stored.
    pub fn exists_version(&self, key: &str, version: Option<&str>) -> bool {
        let state = self.state.lock().unwrap();
        state.objects.get(key).is_some_and(|v| match version {
            Some(version) => version.parse().is_ok_and(|n: u64| v.contains_key(&n)),
            None => !v.is_empty(),
        })
    }
    /// Permanently delete one version, or the whole key when unversioned.
    pub fn delete_version(&self, key: &str, version: Option<&str>) {
        let mut state = self.state.lock().unwrap();
        match version {
            Some(v) => {
                state
                    .objects
                    .get_mut(key)
                    .unwrap()
                    .remove(&v.parse().unwrap());
            }
            None => {
                state.objects.remove(key);
            }
        }
    }
}

impl std::fmt::Display for VersionedMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "VersionedMemory(versioned={})", self.versioned)
    }
}

#[async_trait]
impl ObjectStore for VersionedMemory {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let mut state = self.state.lock().unwrap();
        let key = location.to_string();
        let exists = state.objects.get(&key).is_some_and(|v| !v.is_empty());
        if exists && matches!(opts.mode, PutMode::Create) {
            return Err(object_store::Error::AlreadyExists {
                path: key,
                source: "create-only".into(),
            });
        }
        state.next += 1;
        let version = state.next;
        let versions = state.objects.entry(key).or_default();
        if !self.versioned {
            versions.clear();
        }
        versions.insert(version, Bytes::from(payload));
        Ok(PutResult {
            e_tag: Some(version.to_string()),
            version: self.versioned.then(|| version.to_string()),
            extensions: Default::default(),
        })
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        unimplemented!("archive objects are single-part")
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let state = self.state.lock().unwrap();
        let versions = state
            .objects
            .get(&location.to_string())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| Self::not_found(location))?;
        let (version, bytes) = match &options.version {
            // An unversioned provider ignores the request and serves the key.
            Some(v) if self.versioned => {
                let v: u64 = v.parse().map_err(|_| Self::not_found(location))?;
                versions
                    .get_key_value(&v)
                    .ok_or_else(|| Self::not_found(location))?
            }
            _ => versions.last_key_value().unwrap(),
        };
        let size = bytes.len() as u64;
        let meta = ObjectMeta {
            location: location.clone(),
            last_modified: Default::default(),
            size,
            e_tag: Some(version.to_string()),
            version: self
                .versioned
                .then(|| version.to_string() + if self.inconsistent { "-read" } else { "" }),
        };
        let body = if options.head {
            Bytes::new()
        } else {
            bytes.clone()
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                futures_util::stream::once(async move { Ok(body) }).boxed(),
            ),
            meta,
            range: 0..size,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let state = self.state.clone();
        locations
            .map(move |location| {
                let location = location?;
                state.lock().unwrap().objects.remove(&location.to_string());
                Ok(location)
            })
            .boxed()
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        unimplemented!("archive destinations never list")
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        unimplemented!("archive destinations never list")
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        unimplemented!("archive destinations never copy")
    }
}
