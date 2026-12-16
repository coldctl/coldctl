//! SQL Server sign-in methods. Persisted values are public identifiers or
//! environment variable names; tokens and secrets exist only in memory and on
//! the private connector pipe.
use super::config::{validate_env, validate_field};
use crate::error::Error;
use coldctl_connector_runtime::Error as Runtime;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
pub enum SqlserverAuth {
    /// SQL Server login: user from the URL, password from `--password-env`.
    #[default]
    Sql,
    /// Microsoft Entra ID application with a client secret.
    EntraServicePrincipal {
        tenant_id: String,
        client_id: String,
        secret_env: String,
    },
    /// Azure managed identity (system-assigned, or user-assigned by client id).
    EntraManagedIdentity {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_id: Option<String>,
    },
    /// Workload identity federation (for example AKS): exchanges the projected
    /// token in `AZURE_FEDERATED_TOKEN_FILE`.
    EntraWorkloadIdentity {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_id: Option<String>,
    },
    /// The signed-in Azure CLI account (`az login`).
    EntraAzureCli,
    /// A ready access token for `https://database.windows.net/`, read from an environment variable.
    EntraAccessToken { token_env: String },
    /// The current Windows account (SSPI: Kerberos or NTLM). Windows only.
    WindowsIntegrated,
    /// A Windows account `DOMAIN\user` from the URL with `--password-env`. Windows only.
    Windows,
}

/// Resolved, private pipe form. Never Debug, logged, or persisted.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "method",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum SqlserverLogin {
    AccessToken(String),
    WindowsIntegrated,
    Windows,
}

const NO_USER: &str = "Microsoft Entra ID and Windows integrated sign-in take no user or password; remove the user from the URL and drop --password-env";

impl SqlserverAuth {
    pub fn is_sql(&self) -> bool {
        matches!(self, Self::Sql)
    }
    pub fn is_entra(&self) -> bool {
        matches!(
            self,
            Self::EntraServicePrincipal { .. }
                | Self::EntraManagedIdentity { .. }
                | Self::EntraWorkloadIdentity { .. }
                | Self::EntraAzureCli
                | Self::EntraAccessToken { .. }
        )
    }
    pub fn label(&self) -> &'static str {
        match self {
            Self::Sql => "SQL login",
            Self::EntraServicePrincipal { .. } => "Microsoft Entra ID service principal",
            Self::EntraManagedIdentity { .. } => "Microsoft Entra ID managed identity",
            Self::EntraWorkloadIdentity { .. } => "Microsoft Entra ID workload identity",
            Self::EntraAzureCli => "Microsoft Entra ID via Azure CLI",
            Self::EntraAccessToken { .. } => "Microsoft Entra ID access token",
            Self::WindowsIntegrated => "Windows integrated",
            Self::Windows => "Windows account",
        }
    }

    /// `user`/`password` are known for URL sources and unknown (None) for `--url-env`
    /// sources until they are resolved.
    pub(crate) fn validate(&self, user: Option<&str>, password: Option<bool>) -> Result<(), Error> {
        match self {
            Self::EntraServicePrincipal {
                tenant_id,
                client_id,
                secret_env,
            } => {
                tenant(tenant_id)?;
                client(client_id)?;
                validate_env(secret_env)?;
            }
            Self::EntraManagedIdentity { client_id } => {
                client_id.as_deref().map(client).transpose()?;
            }
            Self::EntraWorkloadIdentity {
                tenant_id,
                client_id,
            } => {
                tenant_id.as_deref().map(tenant).transpose()?;
                client_id.as_deref().map(client).transpose()?;
            }
            Self::EntraAccessToken { token_env } => validate_env(token_env)?,
            Self::Sql | Self::EntraAzureCli | Self::WindowsIntegrated | Self::Windows => {}
        }
        let (Some(user), Some(password)) = (user, password) else {
            return Ok(());
        };
        self.check_login(user, password)
    }

    /// Checks the user and password presence for this method.
    pub(crate) fn check_login(&self, user: &str, password: bool) -> Result<(), Error> {
        match self {
            Self::Sql if user.is_empty() => Err(Error::SourceConfiguration(
                "SQL Server SQL logins need a user in the URL",
            )),
            Self::Windows if !user.contains('\\') || user.ends_with('\\') || !password => {
                Err(Error::SourceConfiguration(
                    "Windows sign-in needs a DOMAIN\\user in the URL (percent-encoded as DOMAIN%5Cuser) and --password-env",
                ))
            }
            Self::WindowsIntegrated if !user.is_empty() || password => {
                Err(Error::SourceConfiguration(NO_USER))
            }
            _ if self.is_entra() && (!user.is_empty() || password) => {
                Err(Error::SourceConfiguration(NO_USER))
            }
            _ => {
                if !user.is_empty() {
                    validate_field(user)?;
                }
                Ok(())
            }
        }
    }
}

fn client(id: &str) -> Result<(), Error> {
    uuid::Uuid::parse_str(id)
        .map(|_| ())
        .map_err(|_| Error::SourceConfiguration("Microsoft Entra ID client id must be a GUID"))
}
fn tenant(id: &str) -> Result<(), Error> {
    if uuid::Uuid::parse_str(id).is_ok()
        || (!id.is_empty()
            && id.len() <= 253
            && id.contains('.')
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-'))
    {
        return Ok(());
    }
    Err(Error::SourceConfiguration(
        "Microsoft Entra ID tenant must be a GUID or a verified domain such as contoso.onmicrosoft.com",
    ))
}

/// Azure SQL token audience for the server's cloud.
pub fn resource(host: &str) -> &'static str {
    let host = host.to_ascii_lowercase();
    if host.ends_with(".usgovcloudapi.net") {
        "https://database.usgovcloudapi.net/"
    } else if host.ends_with(".chinacloudapi.cn") {
        "https://database.chinacloudapi.cn/"
    } else {
        "https://database.windows.net/"
    }
}

/// Where token requests go. `from_env` reads the standard Azure variables in the host process;
/// tests point it at a local fixture.
pub struct Endpoints {
    pub authority: String,
    pub imds: String,
    /// App Service, Functions and Container Apps managed identity endpoint and secret header.
    pub identity: Option<(String, String)>,
    pub federated_token_file: Option<String>,
    pub tenant_id: Option<String>,
    pub client_id: Option<String>,
    pub azure_cli: Vec<String>,
}
impl Endpoints {
    pub fn from_env() -> Self {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        Self {
            authority: var("AZURE_AUTHORITY_HOST")
                .unwrap_or_else(|| "https://login.microsoftonline.com".into())
                .trim_end_matches('/')
                .to_owned(),
            imds: "http://169.254.169.254".into(),
            identity: var("IDENTITY_ENDPOINT").zip(var("IDENTITY_HEADER")),
            federated_token_file: var("AZURE_FEDERATED_TOKEN_FILE"),
            tenant_id: var("AZURE_TENANT_ID"),
            client_id: var("AZURE_CLIENT_ID"),
            azure_cli: if cfg!(windows) {
                vec!["cmd".into(), "/d".into(), "/c".into(), "az".into()]
            } else {
                vec!["az".into()]
            },
        }
    }
}

const SP_REJECTED: &str = "Microsoft Entra ID rejected the service principal; check --tenant-id, --client-id and the client secret variable, and that the secret has not expired";
const MI_FAILED: &str = "managed identity token unavailable; run coldctl on an Azure resource with a managed identity assigned (and pass --client-id for a user-assigned identity)";
const WI_FAILED: &str = "workload identity token unavailable; check AZURE_FEDERATED_TOKEN_FILE, AZURE_TENANT_ID and AZURE_CLIENT_ID and the federated credential on the application";
const CLI_FAILED: &str = "Azure CLI token unavailable; install the Azure CLI, run `az login` for the tenant that owns the server, then retry";
const TOKEN_ENV: &str = "access token environment variable is missing or empty; set the variable named by --access-token-env";

fn http() -> Result<reqwest::Client, Error> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| Error::Connector(Runtime::Unavailable))
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
}

async fn token_response(
    request: reqwest::RequestBuilder,
    rejected: &'static str,
) -> Result<String, Error> {
    let response = request
        .send()
        .await
        .map_err(|_| Error::Connector(Runtime::Connection))?;
    let status = response.status();
    if status.is_server_error() || status.as_u16() == 429 {
        return Err(Error::Connector(Runtime::Connection));
    }
    if !status.is_success() {
        return Err(Error::SourceConfiguration(rejected));
    }
    let body: TokenResponse = response
        .json()
        .await
        .map_err(|_| Error::SourceConfiguration(rejected))?;
    usable(body.access_token, rejected)
}

fn usable(token: String, rejected: &'static str) -> Result<String, Error> {
    let token = token.trim().to_owned();
    if token.is_empty()
        || token.len() > 16384
        || token.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(Error::SourceConfiguration(rejected));
    }
    Ok(token)
}

async fn client_credentials(
    endpoints: &Endpoints,
    tenant: &str,
    form: &[(&str, &str)],
    rejected: &'static str,
) -> Result<String, Error> {
    let url = format!("{}/{tenant}/oauth2/v2.0/token", endpoints.authority);
    token_response(http()?.post(url).form(form), rejected).await
}

/// Resolves a non-SQL login in the host. Returns None for SQL logins.
pub async fn acquire(
    auth: &SqlserverAuth,
    host: &str,
    endpoints: &Endpoints,
) -> Result<Option<SqlserverLogin>, Error> {
    let resource = resource(host);
    let scope = format!("{resource}.default");
    let token = match auth {
        SqlserverAuth::Sql => return Ok(None),
        SqlserverAuth::WindowsIntegrated => return Ok(Some(SqlserverLogin::WindowsIntegrated)),
        SqlserverAuth::Windows => return Ok(Some(SqlserverLogin::Windows)),
        SqlserverAuth::EntraAccessToken { token_env } => {
            let token = std::env::var(token_env)
                .ok()
                .filter(|v| !v.trim().is_empty())
                .ok_or(Error::SourceConfiguration(TOKEN_ENV))?;
            usable(token, TOKEN_ENV)?
        }
        SqlserverAuth::EntraServicePrincipal {
            tenant_id,
            client_id,
            secret_env,
        } => {
            let secret = std::env::var(secret_env)
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or(Error::SourceConfiguration(
                    "client secret environment variable is missing or empty; set the variable named by --client-secret-env",
                ))?;
            client_credentials(
                endpoints,
                tenant_id,
                &[
                    ("grant_type", "client_credentials"),
                    ("client_id", client_id),
                    ("client_secret", &secret),
                    ("scope", &scope),
                ],
                SP_REJECTED,
            )
            .await?
        }
        SqlserverAuth::EntraWorkloadIdentity {
            tenant_id,
            client_id,
        } => {
            let tenant_id = tenant_id
                .clone()
                .or_else(|| endpoints.tenant_id.clone())
                .ok_or(Error::SourceConfiguration(WI_FAILED))?;
            let client_id = client_id
                .clone()
                .or_else(|| endpoints.client_id.clone())
                .ok_or(Error::SourceConfiguration(WI_FAILED))?;
            tenant(&tenant_id)?;
            client(&client_id)?;
            let file = endpoints
                .federated_token_file
                .as_deref()
                .ok_or(Error::SourceConfiguration(WI_FAILED))?;
            // Projected tokens rotate; read the file on every sign-in.
            let assertion =
                std::fs::read_to_string(file).map_err(|_| Error::SourceConfiguration(WI_FAILED))?;
            client_credentials(
                endpoints,
                &tenant_id,
                &[
                    ("grant_type", "client_credentials"),
                    ("client_id", &client_id),
                    (
                        "client_assertion_type",
                        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
                    ),
                    ("client_assertion", assertion.trim()),
                    ("scope", &scope),
                ],
                WI_FAILED,
            )
            .await?
        }
        SqlserverAuth::EntraManagedIdentity { client_id } => {
            let mut query = vec![("resource", resource)];
            if let Some(id) = client_id {
                query.push(("client_id", id));
            }
            let request = match &endpoints.identity {
                Some((endpoint, header)) => {
                    query.push(("api-version", "2019-08-01"));
                    http()?
                        .get(endpoint)
                        .header("X-IDENTITY-HEADER", header)
                        .query(&query)
                }
                None => {
                    query.push(("api-version", "2018-02-01"));
                    http()?
                        .get(format!("{}/metadata/identity/oauth2/token", endpoints.imds))
                        .header("Metadata", "true")
                        .query(&query)
                }
            };
            match token_response(request, MI_FAILED).await {
                // No metadata endpoint means this is not an Azure resource.
                Err(Error::Connector(Runtime::Connection)) if endpoints.identity.is_none() => {
                    return Err(Error::SourceConfiguration(MI_FAILED));
                }
                other => other?,
            }
        }
        SqlserverAuth::EntraAzureCli => azure_cli(endpoints, resource).await?,
    };
    Ok(Some(SqlserverLogin::AccessToken(token)))
}

async fn azure_cli(endpoints: &Endpoints, resource: &str) -> Result<String, Error> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct CliToken {
        access_token: String,
    }
    let (program, prefix) = endpoints
        .azure_cli
        .split_first()
        .ok_or(Error::SourceConfiguration(CLI_FAILED))?;
    let output = tokio::time::timeout(
        Duration::from_secs(60),
        tokio::process::Command::new(program)
            .args(prefix)
            .args([
                "account",
                "get-access-token",
                "--resource",
                resource,
                "--output",
                "json",
            ])
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| Error::SourceConfiguration(CLI_FAILED))?
    .map_err(|_| Error::SourceConfiguration(CLI_FAILED))?;
    if !output.status.success() {
        return Err(Error::SourceConfiguration(CLI_FAILED));
    }
    let token: CliToken = serde_json::from_slice(&output.stdout)
        .map_err(|_| Error::SourceConfiguration(CLI_FAILED))?;
    usable(token.access_token, CLI_FAILED)
}

#[cfg(test)]
#[path = "sqlserver_auth_tests.rs"]
mod tests;
