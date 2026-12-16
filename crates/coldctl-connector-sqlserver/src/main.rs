mod archive;
mod delete;
mod outcomes;
mod restore;
mod selection;
mod sqlserver;
use coldctl_connector_protocol::{capability::*, model::ConnectorPin};
use coldctl_connector_runtime::{self as runtime, Call, Reply, transport};
use coldctl_core::{
    error::{Error, FailureCategory},
    source::{config::ResolvedConnection, connector::Request},
};
use serde::Serialize;
use std::collections::BTreeSet;

const NO_DELETE: &str = "SQL Server archives cannot be planned with delete; use archive delete";

fn value<T: Serialize>(value: T) -> Result<serde_json::Value, Error> {
    serde_json::to_value(value).map_err(|_| Error::Archive("connector serialization failed"))
}
fn classify(error: &Error) -> runtime::Error {
    if let Error::Archive(message) = error {
        if message.contains("parent deletion blocked for every incoming FK") {
            return runtime::Error::IncomingForeignKey;
        }
        if message.contains("authentication") {
            return runtime::Error::Authentication;
        }
        if message.contains("permission") {
            return runtime::Error::Permission;
        }
        if message.contains("timeout") {
            return runtime::Error::Timeout;
        }
        if message.contains("TLS handshake") {
            return runtime::Error::Tls;
        }
        if message.contains("connection failed") {
            return runtime::Error::Connection;
        }
        if message.contains("target is busy") {
            return runtime::Error::Busy;
        }
        if message.contains("not owned by this archive") {
            return runtime::Error::TargetNotOwned;
        }
        if message.contains("byte limit") {
            return runtime::Error::OversizedRow;
        }
        if message.contains("unsupported column") {
            return runtime::Error::UnsupportedColumn;
        }
    }
    match error.failure().category {
        FailureCategory::Authentication => runtime::Error::Authentication,
        FailureCategory::Permission => runtime::Error::Permission,
        FailureCategory::Timeout => runtime::Error::Timeout,
        FailureCategory::Schema => runtime::Error::Schema,
        FailureCategory::Connectivity => runtime::Error::Connection,
        FailureCategory::OversizedRow => runtime::Error::OversizedRow,
        _ => runtime::Error::Configuration,
    }
}
// Row credit is allowed to shrink for --max-rows without changing the frozen scan.
fn scan_contract(plan: &coldctl_core::archive::planner::ArchivePlan) -> serde_json::Result<String> {
    let mut contract = plan.clone();
    contract.policy.config.batch_size = 1;
    serde_json::to_string(&contract)
}
#[derive(Default)]
struct Server {
    connection: Option<ResolvedConnection>,
    scan: Option<archive::SqlserverArchive>,
    restore: Option<restore::RestoreSession>,
    deletion: Option<delete::DeleteSession>,
    bound: Option<(String, Option<coldctl_core::archive::key::ArchiveKey>)>,
}
impl Server {
    fn connection(&self) -> Result<ResolvedConnection, Error> {
        self.connection
            .clone()
            .ok_or(Error::Archive("connector not configured"))
    }
    fn scan(&mut self) -> Result<&mut archive::SqlserverArchive, Error> {
        self.scan.as_mut().ok_or(Error::Archive("scan not open"))
    }
    fn restore(&mut self) -> Result<&mut restore::RestoreSession, Error> {
        self.restore
            .as_mut()
            .ok_or(Error::Archive("restore not open"))
    }
    async fn open_deletion(
        &mut self,
        spec: coldctl_core::source::connector::DeleteSpec,
        live: bool,
    ) -> Result<serde_json::Value, Error> {
        if self.scan.is_some() || self.restore.is_some() || self.deletion.is_some() {
            return Err(Error::Archive("session already opened"));
        }
        self.deletion = Some(delete::DeleteSession::open(self.connection()?, spec, live).await?);
        value(())
    }
    async fn dispatch(&mut self, request: Request) -> Result<serde_json::Value, Error> {
        match request {
            Request::MeasurePostgres(spec) => {
                value(outcomes::measure(self.connection()?, spec).await?)
            }
            Request::ReclaimPostgres { spec, options } => {
                value(outcomes::reclaim(self.connection()?, spec, options).await?)
            }
            Request::ValidateLiveV1(plan) => {
                delete::validate_live(self.scan()?, &plan).await?;
                value(())
            }
            Request::DeleteOpen(spec) => self.open_deletion(spec, false).await,
            Request::DeleteOpenLiveV1(spec) => self.open_deletion(spec, true).await,
            Request::DeleteBatchLiveV1 { rows } => value(
                self.deletion
                    .as_mut()
                    .ok_or(Error::Archive("deletion not open"))?
                    .batch_live(&rows)
                    .await?,
            ),
            Request::DeleteBatch { rows } => value(
                self.deletion
                    .as_mut()
                    .ok_or(Error::Archive("deletion not open"))?
                    .batch(&rows)
                    .await?,
            ),
            Request::ParentSelectionBegin(plan) => {
                self.scan()?.selection_begin(&plan).await?;
                value(())
            }
            Request::ParentSelectionRows { index, rows } => {
                self.scan()?.selection_rows(index, rows).await?;
                value(())
            }
            Request::ParentSelectionFinish => {
                self.scan()?.selection_finish()?;
                value(())
            }
            Request::Configure(connection) => {
                use coldctl_core::source::config::SqlserverLogin;
                // Token and integrated sign-in carry no user name.
                let userless = matches!(
                    connection.sqlserver_login,
                    Some(SqlserverLogin::AccessToken(_) | SqlserverLogin::WindowsIntegrated)
                );
                if self.connection.is_some()
                    || connection.port == 0
                    || [&connection.host, &connection.database]
                        .iter()
                        .any(|s| s.is_empty() || s.len() > 1024 || s.chars().any(char::is_control))
                    || connection.user.len() > 1024
                    || connection.user.chars().any(char::is_control)
                    || connection.user.is_empty() != userless
                    || connection
                        .password
                        .as_ref()
                        .is_some_and(|p| p.len() > 65536)
                    || (userless && connection.password.is_some())
                    || matches!(&connection.sqlserver_login, Some(SqlserverLogin::AccessToken(t)) if t.is_empty() || t.len() > 16384)
                {
                    return Err(Error::Archive("invalid connector configuration"));
                }
                self.connection = Some(connection);
                value(())
            }
            Request::Test => value(
                sqlserver::SqlserverSource::new(self.connection()?)
                    .test_connection()
                    .await?,
            ),
            Request::Discover => value(
                sqlserver::SqlserverSource::new(self.connection()?)
                    .discover()
                    .await?,
            ),
            Request::Analyze => value(
                sqlserver::SqlserverSource::new(self.connection()?)
                    .analyze()
                    .await?,
            ),
            Request::OpenScan => {
                if self.scan.is_some() || self.restore.is_some() || self.deletion.is_some() {
                    return Err(Error::Archive("session already opened"));
                }
                let scan = archive::SqlserverArchive::connect(self.connection()?).await?;
                let identity = scan.identity().to_owned();
                self.scan = Some(scan);
                value(identity)
            }
            Request::ConfigureTimeouts(controls) => {
                self.scan()?.configure_timeouts(&controls).await?;
                value(())
            }
            Request::Plan {
                policy,
                destination,
            } => value(self.scan()?.plan(policy, destination).await?),
            Request::SourceIdentity { table_oid } => {
                value(self.scan()?.source_identity(table_oid).await?)
            }
            Request::ValidateResume(plan) => {
                plan.policy.config.validate()?;
                if plan.delete {
                    return Err(Error::Archive(NO_DELETE));
                }
                self.scan()?.validate_resume(&plan).await?;
                value(())
            }
            Request::UpperKey(plan) => {
                plan.policy.config.validate()?;
                if plan.delete {
                    return Err(Error::Archive(NO_DELETE));
                }
                let upper = self.scan()?.upper_key(&plan).await?.map(Into::into);
                self.bound = Some((
                    scan_contract(&plan).map_err(|_| Error::Archive("invalid plan"))?,
                    upper,
                ));
                value(upper)
            }
            Request::ReadBatch {
                plan,
                last,
                upper,
                rows,
                bytes,
            } => {
                plan.policy.config.validate()?;
                if plan.delete
                    || rows == 0
                    || rows > 1000
                    || rows != plan.policy.config.batch_size
                    || bytes != 32 * 1024 * 1024
                    || last.is_some_and(|v| v > upper)
                {
                    return Err(Error::Archive("invalid scan credit"));
                }
                let encoded = scan_contract(&plan).map_err(|_| Error::Archive("invalid plan"))?;
                if self
                    .bound
                    .as_ref()
                    .is_some_and(|(p, u)| p != &encoded || *u != Some(upper))
                {
                    return Err(Error::Archive("scan contract changed"));
                }
                self.bound = Some((encoded, Some(upper)));
                let batch = self
                    .scan()?
                    .read_batch(
                        &plan,
                        last.map(|k| k.integer()).transpose()?,
                        upper.integer()?,
                    )
                    .await?;
                if batch.as_ref().is_some_and(|b| {
                    b.rows
                        .iter()
                        .flatten()
                        .flatten()
                        .map(String::len)
                        .sum::<usize>()
                        > bytes as usize
                }) {
                    return Err(Error::Archive("batch exceeds byte credit"));
                }
                value(batch)
            }
            Request::RestoreOpen(spec) => {
                if self.restore.is_some() || self.scan.is_some() || self.deletion.is_some() {
                    return Err(Error::Archive("session already opened"));
                }
                self.restore = Some(restore::RestoreSession::open(self.connection()?, spec).await?);
                value(())
            }
            Request::RestoreBegin { verify_count } => {
                value(self.restore()?.begin(verify_count).await?)
            }
            Request::RestoreValidate { rows } => {
                self.restore()?.validate(&rows).await?;
                value(())
            }
            Request::RestoreApply { sequence, rows } => {
                self.restore()?.apply(sequence, &rows).await?;
                value(())
            }
            Request::RestoreFinish { completed } => {
                self.restore()?.finish(completed).await?;
                value(())
            }
            Request::Close | Request::Cancel => {
                if let Some(deletion) = self.deletion.as_mut() {
                    deletion.abort().await;
                }
                self.deletion = None;
                self.scan = None;
                self.restore = None;
                self.connection = None;
                value(())
            }
        }
    }
}
#[tokio::main]
async fn main() {
    // stdout is protocol-only; even failures never print database/credential text.
    if serve().await.is_err() {
        std::process::exit(1)
    }
}
async fn serve() -> runtime::Result<()> {
    let pin = ConnectorPin {
        id: "sqlserver".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        sha256: runtime::digest(
            &std::env::current_exe().map_err(|_| runtime::Error::Unavailable)?,
        )?,
    };
    let features = BTreeSet::from(["sqlserver-text-v1".into()]);
    let optional = [
        "verified-delete-v1",
        "sqlserver-login-v1",
        "sqlserver-parent-selection-v1",
        "sqlserver-empty-children-delete-v1",
        "sqlserver-live-values-v1",
        "sqlserver-outcomes-v1",
    ];
    let hello = Hello {
        protocol: CURRENT,
        connector: pin,
        features: features
            .iter()
            .cloned()
            .chain(optional.map(str::to_owned))
            .collect(),
        required_host_features: features,
        capabilities: Capabilities {
            source: Some(SourceCapabilities {
                analyze: true,
                encodings: BTreeSet::from(["sqlserver-text-v1".into()]),
                cursor_versions: BTreeSet::from([1]),
            }),
            sink: None,
            restore: Some(RestoreCapabilities {
                transactional_checkpoint: true,
                value_validation: true,
            }),
        },
    };
    let mut input = tokio::io::stdin();
    let mut output = tokio::io::stdout();
    transport::send(&mut output, 0, &hello).await?;
    let mut server = Server::default();
    let mut session = None;
    let mut id = 1u64;
    loop {
        let request: Call<Request> = tokio::time::timeout(
            std::time::Duration::from_secs(300),
            transport::receive(&mut input, id),
        )
        .await
        .map_err(|_| runtime::Error::Timeout)??;
        if request.deadline_ms == 0
            || request.deadline_ms > 300_000
            || request.session.is_empty()
            || request.session.len() > 64
            || !request
                .session
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || session.as_ref().is_some_and(|s| s != &request.session)
        {
            return Err(runtime::Error::Protocol);
        }
        if id == 1 && !matches!(request.body, Request::Configure(_)) {
            return Err(runtime::Error::Protocol);
        }
        session = Some(request.session.clone());
        let close = matches!(request.body, Request::Close | Request::Cancel);
        let result = match tokio::time::timeout(
            std::time::Duration::from_millis(request.deadline_ms.into()),
            server.dispatch(request.body),
        )
        .await
        {
            Ok(result) => result.map_err(|e| classify(&e)),
            Err(_) => Err(runtime::Error::Timeout),
        };
        let failed = result.is_err();
        if failed && let Some(deletion) = server.deletion.as_mut() {
            deletion.abort().await;
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            transport::send(
                &mut output,
                id,
                &Reply {
                    session: request.session,
                    result,
                },
            ),
        )
        .await
        .map_err(|_| runtime::Error::Timeout)??;
        if failed || close {
            return Ok(());
        }
        id = id.checked_add(1).ok_or(runtime::Error::Protocol)?;
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
use tests as tests_support;
#[cfg(test)]
mod parity_tests;
