use super::Output;
use clap::{ArgGroup, Args as ClapArgs};
use coldctl_core::{
    paths::StatePaths,
    source::{SourceConnection, config::SqlserverAuth},
    state::sources,
};

#[derive(ClapArgs)]
#[command(group(ArgGroup::new("connection").required(true).args(["url", "url_env"])))]
pub struct Args {
    /// Unique local source name (ASCII letters, digits, hyphens, underscores).
    #[arg(long)]
    name: String,
    /// Environment variable containing a PEM CA bundle for PostgreSQL/MySQL/MongoDB/SQL Server/Oracle certificate validation.
    #[arg(long)]
    tls_ca_env: Option<String>,
    /// Password-free postgres://, mysql://, mongodb://, sqlserver:// or oracle:// URL; supports sslmode=require|disable.
    #[arg(long)]
    url: Option<String>,
    /// Name of an environment variable holding the full URL; its value is never stored.
    #[arg(long, conflicts_with = "password_env")]
    url_env: Option<String>,
    /// Name of an environment variable holding the password, resolved only when connecting.
    #[arg(long, requires = "url")]
    password_env: Option<String>,
}

#[derive(ClapArgs)]
pub struct SqlserverArgs {
    #[command(flatten)]
    common: Args,
    /// SQL Server sign-in method. Entra ID and Windows integrated methods take a URL without a user.
    #[arg(long, value_enum, default_value_t = Auth::Sql)]
    auth: Auth,
    /// Microsoft Entra ID tenant (GUID or domain) for entra-service-principal or entra-workload-identity.
    #[arg(long)]
    tenant_id: Option<String>,
    /// Microsoft Entra ID application (client) id, or the client id of a user-assigned managed identity.
    #[arg(long)]
    client_id: Option<String>,
    /// Name of an environment variable holding the service principal's client secret.
    #[arg(long)]
    client_secret_env: Option<String>,
    /// Name of an environment variable holding a ready Azure SQL access token.
    #[arg(long)]
    access_token_env: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Auth {
    /// SQL Server login (user in the URL, --password-env).
    Sql,
    /// Microsoft Entra ID application with a client secret.
    EntraServicePrincipal,
    /// Azure managed identity; --client-id selects a user-assigned identity.
    EntraManagedIdentity,
    /// Workload identity federation via AZURE_FEDERATED_TOKEN_FILE (for example AKS).
    EntraWorkloadIdentity,
    /// The account signed in to the Azure CLI (`az login`).
    EntraAzureCli,
    /// A ready access token from --access-token-env.
    EntraAccessToken,
    /// The current Windows account (Windows connector only).
    WindowsIntegrated,
    /// A Windows DOMAIN\user account with --password-env (Windows connector only).
    Windows,
}

fn sqlserver_auth(args: &SqlserverArgs) -> Result<SqlserverAuth, &'static str> {
    let unused = |ok: [bool; 4]| {
        let given = [
            args.tenant_id.is_some(),
            args.client_id.is_some(),
            args.client_secret_env.is_some(),
            args.access_token_env.is_some(),
        ];
        if given.iter().zip(ok).any(|(g, ok)| *g && !ok) {
            return Err(
                "--tenant-id, --client-id, --client-secret-env and --access-token-env apply only to the matching --auth method",
            );
        }
        Ok(())
    };
    Ok(match args.auth {
        Auth::Sql => {
            unused([false; 4])?;
            SqlserverAuth::Sql
        }
        Auth::EntraServicePrincipal => {
            unused([true, true, true, false])?;
            SqlserverAuth::EntraServicePrincipal {
                tenant_id: args
                    .tenant_id
                    .clone()
                    .ok_or("entra-service-principal needs --tenant-id")?,
                client_id: args
                    .client_id
                    .clone()
                    .ok_or("entra-service-principal needs --client-id")?,
                secret_env: args
                    .client_secret_env
                    .clone()
                    .ok_or("entra-service-principal needs --client-secret-env")?,
            }
        }
        Auth::EntraManagedIdentity => {
            unused([false, true, false, false])?;
            SqlserverAuth::EntraManagedIdentity {
                client_id: args.client_id.clone(),
            }
        }
        Auth::EntraWorkloadIdentity => {
            unused([true, true, false, false])?;
            SqlserverAuth::EntraWorkloadIdentity {
                tenant_id: args.tenant_id.clone(),
                client_id: args.client_id.clone(),
            }
        }
        Auth::EntraAzureCli => {
            unused([false; 4])?;
            SqlserverAuth::EntraAzureCli
        }
        Auth::EntraAccessToken => {
            unused([false, false, false, true])?;
            SqlserverAuth::EntraAccessToken {
                token_env: args
                    .access_token_env
                    .clone()
                    .ok_or("entra-access-token needs --access-token-env")?,
            }
        }
        Auth::WindowsIntegrated => {
            unused([false; 4])?;
            SqlserverAuth::WindowsIntegrated
        }
        Auth::Windows => {
            unused([false; 4])?;
            SqlserverAuth::Windows
        }
    })
}

pub fn run_sqlserver(
    args: SqlserverArgs,
    paths: &StatePaths,
    output: Output,
) -> Result<(), Box<dyn std::error::Error>> {
    let auth = sqlserver_auth(&args)?;
    run_with(args.common, paths, output, "sqlserver", auth)
}

pub fn run(
    args: Args,
    paths: &StatePaths,
    output: Output,
    engine: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    run_with(args, paths, output, engine, SqlserverAuth::Sql)
}

fn run_with(
    mut args: Args,
    paths: &StatePaths,
    output: Output,
    engine: &str,
    auth: SqlserverAuth,
) -> Result<(), Box<dyn std::error::Error>> {
    let connection = match (args.url.take(), args.url_env.take()) {
        (Some(url), None) => SourceConnection::from_url_with_auth(&url, args.password_env, auth)?,
        (None, Some(variable)) => {
            if engine == "mongodb" {
                SourceConnection::from_mongodb_url_env(variable)?
            } else if engine == "mysql" {
                SourceConnection::from_mysql_url_env(variable)?
            } else if engine == "sqlserver" {
                SourceConnection::from_sqlserver_url_env_with_auth(variable, auth)?
            } else if engine == "oracle" {
                SourceConnection::from_oracle_url_env(variable)?
            } else {
                SourceConnection::from_url_env(variable)?
            }
        }
        _ => return Err("provide exactly one of --url and --url-env".into()),
    };
    if connection.engine() != engine {
        return Err("URL engine must match the source subcommand".into());
    }
    let connection = connection.with_ca_env(args.tls_ca_env)?;
    let source = sources::add(paths, &args.name, connection)?;
    match output {
        Output::Json => super::json(&serde_json::to_value(source)?)?,
        Output::Table => crate::output::success(&format!(
            "Source '{}' configured. Run `coldctl source test {}` to check access.",
            source.name, source.name
        )),
    }
    Ok(())
}
