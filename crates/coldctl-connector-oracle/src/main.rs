mod archive;
mod client;
mod delete;
mod oracle;
mod outcomes;
mod restore;
mod selection;
use coldctl_connector_protocol::{capability::*, model::ConnectorPin};
use coldctl_connector_runtime::{self as runtime, Call, Reply, transport};
use coldctl_core::{
    error::{Error, FailureCategory},
    source::{config::ResolvedConnection, connector::Request},
};
use serde::Serialize;
use std::collections::BTreeSet;

const NO_DELETE: &str = "Oracle archives cannot be planned with delete; use archive delete";

fn value<T: Serialize>(value: T) -> Result<serde_json::Value, Error> {
    serde_json::to_value(value).map_err(|_| Error::Archive("connector serialization failed"))
}
fn classify(error: &Error) -> runtime::Error {
    if let Error::Archive(message) = error {
        if message.contains("parent deletion blocked for every incoming FK")
            || message.contains("requires every incoming foreign key")
        {
            return runtime::Error::IncomingForeignKey;
        }
        if message.contains("Instant Client") {
            return runtime::Error::Unavailable;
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
    scan: Option<archive::OracleArchive>,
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
    fn scan(&mut self) -> Result<&mut archive::OracleArchive, Error> {
        self.scan.as_mut().ok_or(Error::Archive("scan not open"))
    }
    fn restore(&mut self) -> Result<&mut restore::RestoreSession, Error> {
        self.restore
            .as_mut()
            .ok_or(Error::Archive("restore not open"))
    }
    /// Every call runs under the host deadline: Oracle cancels a call still running
    /// when it expires (and then closes the session).
    fn deadline(&self, ms: u32) {
        let timeout = Some(ms.saturating_sub(500).max(1000));
        if let Some(scan) = &self.scan {
            let _ = scan.conn().set_call_timeout(timeout);
        }
        if let Some(restore) = &self.restore {
            let _ = restore.conn().set_call_timeout(timeout);
        }
        if let Some(deletion) = &self.deletion {
            let _ = deletion.conn().set_call_timeout(timeout);
        }
    }
    fn open_deletion(
        &mut self,
        spec: coldctl_core::source::connector::DeleteSpec,
        live: bool,
    ) -> Result<serde_json::Value, Error> {
        if self.busy() {
            return Err(Error::Archive("session already opened"));
        }
        self.deletion = Some(delete::DeleteSession::open(self.connection()?, spec, live)?);
        value(())
    }
    fn busy(&self) -> bool {
        self.scan.is_some() || self.restore.is_some() || self.deletion.is_some()
    }
    fn dispatch(&mut self, request: Request) -> Result<serde_json::Value, Error> {
        match request {
            Request::MeasurePostgres(spec) => value(outcomes::measure(self.connection()?, spec)?),
            Request::ReclaimPostgres { spec, options } => {
                value(outcomes::reclaim(self.connection()?, spec, options)?)
            }
            Request::ValidateLiveV1(plan) => {
                delete::validate_live(self.scan()?, &plan)?;
                value(())
            }
            Request::DeleteOpenLiveV1(spec) => self.open_deletion(spec, true),
            Request::DeleteBatchLiveV1 { rows } => value(
                self.deletion
                    .as_mut()
                    .ok_or(Error::Archive("deletion not open"))?
                    .batch_live(&rows)?,
            ),
            Request::ParentSelectionBegin(plan) => {
                self.scan()?.selection_begin(&plan)?;
                value(())
            }
            Request::ParentSelectionRows { index, rows } => {
                self.scan()?.selection_rows(index, rows)?;
                value(())
            }
            Request::ParentSelectionFinish => {
                self.scan()?.selection_finish()?;
                value(())
            }
            Request::Configure(connection) => {
                if self.connection.is_some()
                    || connection.port == 0
                    || [&connection.host, &connection.database, &connection.user]
                        .iter()
                        .any(|s| s.is_empty() || s.len() > 1024 || s.chars().any(char::is_control))
                    || connection
                        .password
                        .as_ref()
                        .is_some_and(|p| p.len() > 65536)
                    || connection.sqlserver_login.is_some()
                {
                    return Err(Error::Archive("invalid connector configuration"));
                }
                self.connection = Some(connection);
                value(())
            }
            Request::Test => {
                value(oracle::OracleSource::new(self.connection()?).test_connection()?)
            }
            Request::Discover => value(oracle::OracleSource::new(self.connection()?).discover()?),
            Request::Analyze => value(oracle::OracleSource::new(self.connection()?).analyze()?),
            Request::OpenScan => {
                if self.busy() {
                    return Err(Error::Archive("session already opened"));
                }
                let scan = archive::OracleArchive::connect(self.connection()?)?;
                let identity = scan.identity().to_owned();
                self.scan = Some(scan);
                value(identity)
            }
            Request::ConfigureTimeouts(controls) => {
                self.scan()?.configure_timeouts(&controls)?;
                value(())
            }
            Request::Plan {
                policy,
                destination,
            } => value(self.scan()?.plan(policy, destination)?),
            Request::SourceIdentity { table_oid } => {
                value(self.scan()?.source_identity(table_oid)?)
            }
            Request::ValidateResume(plan) => {
                plan.policy.config.validate()?;
                if plan.delete {
                    return Err(Error::Archive(NO_DELETE));
                }
                self.scan()?.validate_resume(&plan)?;
                value(())
            }
            Request::UpperKey(plan) => {
                plan.policy.config.validate()?;
                if plan.delete {
                    return Err(Error::Archive(NO_DELETE));
                }
                let upper = self.scan()?.upper_key(&plan)?.map(Into::into);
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
                let batch = self.scan()?.read_batch(
                    &plan,
                    last.map(|k| k.integer()).transpose()?,
                    upper.integer()?,
                )?;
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
                if self.restore.is_some() || self.scan.is_some() {
                    return Err(Error::Archive("session already opened"));
                }
                self.restore = Some(restore::RestoreSession::open(self.connection()?, spec)?);
                value(())
            }
            Request::RestoreBegin { verify_count } => value(self.restore()?.begin(verify_count)?),
            Request::RestoreValidate { rows } => {
                self.restore()?.validate(&rows)?;
                value(())
            }
            Request::RestoreApply { sequence, rows } => {
                self.restore()?.apply(sequence, &rows)?;
                value(())
            }
            Request::RestoreFinish { completed } => {
                self.restore()?.finish(completed)?;
                value(())
            }
            Request::DeleteOpen(spec) => self.open_deletion(spec, false),
            Request::DeleteBatch { rows } => value(
                self.deletion
                    .as_mut()
                    .ok_or(Error::Archive("deletion not open"))?
                    .batch(&rows)?,
            ),
            Request::Close | Request::Cancel => {
                // Dropping a session rolls back anything uncommitted.
                if let Some(deletion) = self.deletion.as_mut() {
                    deletion.abort();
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
fn main() {
    // Before any thread exists: may re-execute with the bundled Instant Client.
    client::prepare();
    // Packaging smoke test: load the bundled Instant Client, print nothing, exit.
    if std::env::args().nth(1).as_deref() == Some("--check-client") {
        let loaded = client::init().is_ok();
        client::cleanup();
        std::process::exit(if loaded { 0 } else { 1 });
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => std::process::exit(1),
    };
    // stdout is protocol-only; even failures never print database/credential text.
    let result = runtime.block_on(serve());
    client::cleanup();
    if result.is_err() {
        std::process::exit(1)
    }
}
async fn serve() -> runtime::Result<()> {
    let pin = ConnectorPin {
        id: "oracle".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        sha256: runtime::digest(
            &std::env::current_exe().map_err(|_| runtime::Error::Unavailable)?,
        )?,
    };
    let features = BTreeSet::from(["oracle-text-v1".into()]);
    let optional = [
        "verified-delete-v1",
        "oracle-parent-selection-v1",
        "oracle-empty-children-delete-v1",
        "oracle-live-values-v1",
        "oracle-outcomes-v1",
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
                encodings: BTreeSet::from(["oracle-text-v1".into()]),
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
        server.deadline(request.deadline_ms);
        let started = std::time::Instant::now();
        let result = server.dispatch(request.body).map_err(|e| classify(&e));
        let result = if started.elapsed().as_millis() > u128::from(request.deadline_ms) {
            Err(runtime::Error::Timeout)
        } else {
            result
        };
        let failed = result.is_err();
        if failed && let Some(deletion) = server.deletion.as_mut() {
            deletion.abort();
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
