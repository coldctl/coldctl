//! S3 adapter. Bounded atomic object writes; resumability is at archive-batch boundaries.
use super::object::{key_valid, network};
use crate::error::Error;
use object_store::{
    aws::{AmazonS3Builder, S3ConditionalPut},
    path::Path as ObjectPath,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub prefix: String,
    pub endpoint: Option<String>,
    pub access_key_env: String,
    pub secret_key_env: String,
    pub session_token_env: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub role_auth: bool,
    pub allow_http: bool,
    /// Write every archive object under S3 Object Lock until its job's
    /// retain-until date. The bucket must have Object Lock enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock: Option<LockMode>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockMode {
    /// Nobody can shorten or remove retention, including the account root user.
    Compliance,
    /// Users with s3:BypassGovernanceRetention can override it. Coldctl never does.
    Governance,
}
impl LockMode {
    pub fn header(self) -> &'static str {
        match self {
            Self::Compliance => "COMPLIANCE",
            Self::Governance => "GOVERNANCE",
        }
    }
}
fn bad() -> Error {
    Error::DestinationConfiguration("invalid S3 configuration")
}
impl S3Config {
    pub fn validate(&self) -> Result<(), Error> {
        if !(3..=63).contains(&self.bucket.len())
            || !self
                .bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-.".contains(&b))
            || self.region.is_empty()
            || !self
                .region
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || (!self.prefix.is_empty() && !key_valid(&self.prefix))
        {
            return Err(bad());
        }
        for name in [&self.access_key_env, &self.secret_key_env]
            .into_iter()
            .chain(self.session_token_env.iter())
        {
            if name.is_empty()
                || name.len() > 128
                || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(bad());
            }
        }
        if self.role_auth && (self.endpoint.is_some() || self.allow_http) {
            return Err(bad());
        }
        if self.role_auth && self.session_token_env.is_some() {
            return Err(bad());
        }
        if let Some(endpoint) = &self.endpoint {
            let url = url::Url::parse(endpoint).map_err(|_| bad())?;
            let loopback = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
            if !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || url.path() != "/"
                || url.host_str().is_none()
                || !(url.scheme() == "https"
                    || (url.scheme() == "http" && self.allow_http && loopback))
            {
                return Err(bad());
            }
        } else if self.allow_http {
            return Err(bad());
        }
        Ok(())
    }
    pub(super) fn build(&self) -> Result<object_store::aws::AmazonS3, Error> {
        self.builder()?.build().map_err(network)
    }
    pub(super) fn builder(&self) -> Result<AmazonS3Builder, Error> {
        self.validate()?;
        if self.role_auth {
            match (
                std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE"),
                std::env::var("AWS_ROLE_ARN"),
            ) {
                (Err(std::env::VarError::NotPresent), Err(std::env::VarError::NotPresent)) => {}
                (Ok(file), Ok(role)) if !file.is_empty() && !role.is_empty() => {}
                _ => {
                    return Err(Error::DestinationConfiguration(
                        "AWS web identity requires both a token file and role ARN",
                    ));
                }
            }
        }
        let credential = |name: &str| {
            std::env::var(name).ok().filter(|v| !v.is_empty()).ok_or(
                Error::DestinationConfiguration(
                    "S3 credential environment variable missing or empty",
                ),
            )
        };
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(&self.bucket)
            .with_region(&self.region)
            .with_virtual_hosted_style_request(false)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_client_options(
                object_store::ClientOptions::new()
                    .with_allow_http(self.allow_http)
                    .with_timeout(Duration::from_secs(120))
                    .with_connect_timeout(Duration::from_secs(10)),
            )
            .with_retry(object_store::RetryConfig {
                max_retries: 3,
                retry_timeout: Duration::from_secs(60),
                ..Default::default()
            });
        if let Some(endpoint) = &self.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        if !self.role_auth {
            builder = builder
                .with_access_key_id(credential(&self.access_key_env)?)
                .with_secret_access_key(credential(&self.secret_key_env)?);
            if let Some(name) = &self.session_token_env {
                builder = builder.with_token(credential(name)?);
            }
        }
        Ok(builder)
    }
    pub(super) fn key(&self, key: &str) -> Result<ObjectPath, Error> {
        if !key_valid(key) {
            return Err(bad());
        }
        ObjectPath::parse(if self.prefix.is_empty() {
            key.to_owned()
        } else {
            format!("{}/{key}", self.prefix)
        })
        .map_err(|_| bad())
    }
}

pub type S3Destination = super::object::ObjectDestination;

/// Outcome of a raw signed S3 request: status, version header and body.
pub(super) struct Reply {
    pub status: u16,
    pub version: Option<String>,
    pub body: Vec<u8>,
}

impl S3Config {
    /// Send one S3 request that object_store has no call for (version delete,
    /// legal hold, Object Lock headers on PUT) through a short-lived presigned
    /// URL. Every header sent is bound into the signature.
    pub(super) async fn signed(
        &self,
        method: object_store::signer::Method,
        location: &ObjectPath,
        query: &[(&str, &str)],
        mut headers: object_store::signer::HeaderMap,
        body: Option<Vec<u8>>,
    ) -> Result<Reply, Error> {
        use object_store::signer::{HeaderValue, SignedUrlOptions, Signer};
        if let Some(body) = &body {
            use base64::Engine;
            use md5::Digest;
            let digest = base64::engine::general_purpose::STANDARD.encode(md5::Md5::digest(body));
            headers.insert(
                "content-md5",
                HeaderValue::from_str(&digest).map_err(network)?,
            );
        }
        let mut options = SignedUrlOptions::new().with_query(
            query
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        );
        for (name, value) in &headers {
            options = options.with_signed_header(name.clone(), value.clone());
        }
        let url = self
            .build()?
            .signed_url_opts(method.clone(), location, Duration::from_secs(300), &options)
            .await
            .map_err(network)?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(network)?;
        let mut request = client.request(method, url).headers(headers);
        if let Some(body) = body {
            request = request.body(body);
        }
        let response = request.send().await.map_err(network)?;
        let status = response.status().as_u16();
        let version = response
            .headers()
            .get("x-amz-version-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        use futures_util::StreamExt;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(network)?;
            if body.len() + chunk.len() > 64 * 1024 {
                break;
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Reply {
            status,
            version,
            body,
        })
    }

    /// Whether the bucket reports Object Lock enabled.
    pub(super) async fn object_lock_enabled(&self) -> Result<bool, Error> {
        let reply = self
            .signed(
                object_store::signer::Method::GET,
                &ObjectPath::from(""),
                &[("object-lock", "")],
                Default::default(),
                None,
            )
            .await?;
        match reply.status {
            200 => Ok(String::from_utf8_lossy(&reply.body)
                .contains("<ObjectLockEnabled>Enabled</ObjectLockEnabled>")),
            404 => Ok(false),
            403 => Err(Error::ObjectStorage {
                reason: "permission denied reading the bucket Object Lock configuration (s3:GetBucketObjectLockConfiguration)",
                retryable: false,
            }),
            _ => Err(status_error(reply.status)),
        }
    }
}

/// Map a raw S3 status to the same redacted errors object_store calls produce.
pub(super) fn status_error(status: u16) -> Error {
    let (reason, retryable) = match status {
        403 => ("permission denied or refused by Object Lock", false),
        404 => ("object missing", false),
        409 | 412 => (
            "create-only precondition failed; existing object preserved",
            false,
        ),
        400 => ("request rejected; remote details redacted", false),
        500..=599 => (
            "request failed after bounded retries; remote details redacted",
            true,
        ),
        _ => ("request rejected; remote details redacted", false),
    };
    Error::ObjectStorage { reason, retryable }
}

#[cfg(test)]
mod tests {
    use super::super::object::runtime;
    use super::*;
    use crate::destination::ArchiveDestination;
    use object_store::ObjectStoreExt;
    fn config() -> S3Config {
        S3Config {
            role_auth: false,
            bucket: "coldctl-test".into(),
            region: "us-east-1".into(),
            prefix: format!("tests/{}", uuid::Uuid::new_v4()),
            endpoint: Some("http://127.0.0.1:19000".into()),
            access_key_env: "AWS_ACCESS_KEY_ID".into(),
            secret_key_env: "AWS_SECRET_ACCESS_KEY".into(),
            session_token_env: None,
            allow_http: true,
            lock: None,
        }
    }
    #[test]
    fn cloud_auth_is_opt_in_and_cannot_send_credentials_to_custom_endpoints() {
        let original = config();
        let serialized = serde_json::to_value(&original).unwrap();
        assert!(serialized.get("role_auth").is_none());
        let mut value: S3Config = serde_json::from_value(serialized).unwrap();
        assert!(!value.role_auth);
        value.role_auth = true;
        assert!(value.validate().is_err());
        value.endpoint = None;
        value.allow_http = false;
        value.validate().unwrap();
        // Constructing a cloud client must not resolve the static credential references.
        value.builder().unwrap();
        let roundtrip: S3Config =
            serde_json::from_value(serde_json::to_value(&value).unwrap()).unwrap();
        assert!(roundtrip.role_auth);
        value.endpoint = Some("https://attacker.example".into());
        assert!(value.validate().is_err());
    }
    #[test]
    fn endpoints_keys_and_secret_references_are_validated_without_credentials() {
        let original = config();
        original.validate().unwrap();
        for endpoint in [
            "http://example.com",
            "https://user:secret@example.com",
            "https://example.com/?token=secret",
            "https://example.com/path",
            "file:///tmp",
        ] {
            let mut value = original.clone();
            value.endpoint = Some(endpoint.into());
            assert!(value.validate().is_err());
        }
        for key in [
            "",
            "../outside",
            "a/../b",
            "/absolute",
            "a//b",
            "a\\b",
            "a%2fb",
        ] {
            assert!(original.key(key).is_err());
        }
        let mut value = original.clone();
        value.allow_http = false;
        assert!(value.validate().is_err());
        value.endpoint = None;
        value.validate().unwrap();
    }
    #[test]
    #[ignore = "requires COLDCTL_TEST_S3_ENDPOINT, fixture AWS credentials and coldctl-test bucket"]
    fn s3_emulator_create_only_tampering_missing_and_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.endpoint = Some(std::env::var("COLDCTL_TEST_S3_ENDPOINT").unwrap());
        let sink = S3Destination::new(config.clone(), dir.path().to_owned()).unwrap();
        sink.test_access().unwrap();
        let source = dir.path().join("input");
        std::fs::write(&source, b"original").unwrap();
        let object = sink.put_file("job/batch.parquet", &source).unwrap();
        assert!(sink.exists(&object.key).unwrap());
        assert!(!sink.exists("missing").unwrap());
        std::fs::write(&source, b"replacement").unwrap();
        assert!(sink.put_file(&object.key, &source).is_err());
        sink.verify(&object).unwrap(); // Conditional write preserved original bytes.
        let mut missing = object.clone();
        missing.key = "missing".into();
        assert!(sink.verify(&missing).is_err());
        // An external actor can change objects unless bucket policy prohibits it. Detect this.
        runtime().unwrap().block_on(async {
            config
                .build()
                .unwrap()
                .put(
                    &config.key(&object.key).unwrap(),
                    bytes::Bytes::from_static(b"tampered").into(),
                )
                .await
                .unwrap();
        });
        assert!(sink.verify(&object).is_err());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1); // Read-back temp files are gone.
        // An unversioned bucket gives no version identity, so deletion re-verifies fully.
        assert!(object.version.is_none());
        assert!(!sink.confirm_version(&object).unwrap());
    }
    #[test]
    #[ignore = "requires COLDCTL_TEST_S3_ENDPOINT, fixture AWS credentials and versioned coldctl-versioned bucket"]
    fn s3_emulator_versioned_bucket_binds_reads_to_recorded_versions() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config();
        config.bucket = "coldctl-versioned".into();
        config.endpoint = Some(std::env::var("COLDCTL_TEST_S3_ENDPOINT").unwrap());
        let sink = S3Destination::new(config.clone(), dir.path().to_owned()).unwrap();
        let source = dir.path().join("input");
        std::fs::write(&source, b"original").unwrap();
        let object = sink.put_file("job/batch.parquet", &source).unwrap();
        let recorded = object
            .version
            .clone()
            .expect("versioned bucket reports a version");
        assert!(sink.confirm_version(&object).unwrap());
        // Another actor overwrites the key: the recorded version is still what is read.
        runtime().unwrap().block_on(async {
            config
                .build()
                .unwrap()
                .put(
                    &config.key(&object.key).unwrap(),
                    bytes::Bytes::from_static(b"tampered").into(),
                )
                .await
                .unwrap();
        });
        assert_eq!(sink.verify(&object).unwrap(), Some(recorded.clone()));
        assert!(sink.confirm_version(&object).unwrap());
        // A receipt naming a version that does not exist is refused.
        let mut forged = object.clone();
        forged.version = Some("not-a-real-version".into());
        assert!(sink.confirm_version(&forged).is_err());
        assert!(sink.verify(&forged).is_err());
    }

    #[test]
    #[ignore = "requires COLDCTL_TEST_S3_ENDPOINT, fixture AWS credentials and Object Lock bucket coldctl-locked"]
    fn s3_emulator_object_lock_blocks_disposal_until_retention_and_hold_end() {
        use super::super::object::ObjectDestination;
        use crate::retention::time::{format_instant, now};
        let staging = tempfile::tempdir().unwrap();
        let mut config = config();
        config.endpoint = Some(std::env::var("COLDCTL_TEST_S3_ENDPOINT").unwrap());
        config.lock = Some(LockMode::Compliance);
        // A bucket without Object Lock is refused before anything is archived.
        let unlocked = ObjectDestination::new(config.clone(), staging.path().into()).unwrap();
        assert!(
            unlocked
                .test_access()
                .unwrap_err()
                .to_string()
                .contains("Object Lock")
        );
        config.bucket = "coldctl-locked".into();
        let plain = ObjectDestination::new(config.clone(), staging.path().into()).unwrap();
        plain.test_access().unwrap();
        let mut source = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut source, b"locked archive batch").unwrap();
        assert!(
            plain
                .put_file("job/batch-00000001.parquet", source.path())
                .is_err(),
            "a locked destination never writes unlocked archive objects"
        );

        let far = ObjectDestination::new(config.clone(), staging.path().into())
            .unwrap()
            .with_write_lock(format_instant(now() + 86_400), false)
            .unwrap();
        let kept = far
            .put_file("job/batch-00000001.parquet", source.path())
            .unwrap();
        assert!(kept.version.is_some());
        assert!(
            far.put_file("job/batch-00000001.parquet", source.path())
                .is_err(),
            "create-only"
        );
        assert!(
            far.dispose(&kept).is_err(),
            "retention refuses the version delete"
        );
        assert!(!far.is_gone(&kept).unwrap());

        let soon = ObjectDestination::new(config.clone(), staging.path().into())
            .unwrap()
            .with_write_lock(format_instant(now() + 3), false)
            .unwrap();
        let held = soon
            .put_file("job/batch-00000002.parquet", source.path())
            .unwrap();
        let free = soon
            .put_file("job/batch-00000003.parquet", source.path())
            .unwrap();
        assert!(soon.set_legal_hold(&held, true).unwrap());
        std::thread::sleep(std::time::Duration::from_secs(5));
        assert!(
            soon.dispose(&held).is_err(),
            "the legal hold outlasts retention"
        );
        soon.dispose(&free).unwrap();
        assert!(soon.is_gone(&free).unwrap());
        soon.dispose(&free).unwrap(); // Repeating a finished disposal is harmless.
        assert!(soon.set_legal_hold(&held, false).unwrap());
        soon.dispose(&held).unwrap();
        assert!(soon.is_gone(&held).unwrap());
    }
}
