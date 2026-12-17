use super::{Output, text};
use coldctl_core::{
    paths::StatePaths,
    source::{SourceConnection, config::SqlserverAuth},
    state::sources,
};

pub fn run(
    paths: &StatePaths,
    name: &str,
    output: Output,
) -> Result<(), Box<dyn std::error::Error>> {
    let source = sources::show(paths, name)?;
    match output {
        Output::Json => super::json(&serde_json::to_value(source)?)?,
        Output::Table => {
            println!(
                "Name        {}\nID          {}\nType        {}\nCreated     {}",
                source.name,
                text(&source.id),
                source.source_type,
                text(&source.created_at)
            );
            if let SourceConnection::Postgres {
                ca_env: Some(v), ..
            }
            | SourceConnection::UrlEnv {
                ca_env: Some(v), ..
            }
            | SourceConnection::Mongodb {
                ca_env: Some(v), ..
            }
            | SourceConnection::MongodbUrlEnv {
                ca_env: Some(v), ..
            }
            | SourceConnection::Mysql {
                ca_env: Some(v), ..
            }
            | SourceConnection::MysqlUrlEnv {
                ca_env: Some(v), ..
            }
            | SourceConnection::Sqlserver {
                ca_env: Some(v), ..
            }
            | SourceConnection::SqlserverUrlEnv {
                ca_env: Some(v), ..
            }
            | SourceConnection::Oracle {
                ca_env: Some(v), ..
            }
            | SourceConnection::OracleUrlEnv {
                ca_env: Some(v), ..
            } = &source.connection
            {
                println!("TLS CA env  {v}");
            }
            if let Some(auth) = source.connection.sqlserver_auth().filter(|a| !a.is_sql()) {
                println!("Sign-in     {}", auth.label());
                match auth {
                    SqlserverAuth::EntraServicePrincipal {
                        tenant_id,
                        client_id,
                        secret_env,
                    } => println!(
                        "Tenant      {}\nClient id   {client_id}\nSecret env  {secret_env}",
                        text(tenant_id)
                    ),
                    SqlserverAuth::EntraManagedIdentity {
                        client_id: Some(id),
                    } => println!("Client id   {id}"),
                    SqlserverAuth::EntraWorkloadIdentity {
                        tenant_id,
                        client_id,
                    } => {
                        if let Some(t) = tenant_id {
                            println!("Tenant      {}", text(t));
                        }
                        if let Some(c) = client_id {
                            println!("Client id   {c}");
                        }
                    }
                    SqlserverAuth::EntraAccessToken { token_env } => {
                        println!("Token env   {token_env}")
                    }
                    _ => {}
                }
            }
            match source.connection {
                SourceConnection::MongodbUrlEnv { variable, .. }
                | SourceConnection::UrlEnv { variable, .. }
                | SourceConnection::MysqlUrlEnv { variable, .. }
                | SourceConnection::SqlserverUrlEnv { variable, .. }
                | SourceConnection::OracleUrlEnv { variable, .. } => {
                    println!("URL env     {variable} (value hidden; resolved only when connecting)")
                }
                SourceConnection::Mongodb {
                    host,
                    port,
                    database,
                    user,
                    tls,
                    password_env,
                    ..
                }
                | SourceConnection::Mysql {
                    host,
                    port,
                    database,
                    user,
                    tls,
                    password_env,
                    ..
                }
                | SourceConnection::Sqlserver {
                    host,
                    port,
                    database,
                    user,
                    tls,
                    password_env,
                    ..
                }
                | SourceConnection::Oracle {
                    host,
                    port,
                    database,
                    user,
                    tls,
                    password_env,
                    ..
                }
                | SourceConnection::Postgres {
                    host,
                    port,
                    database,
                    user,
                    tls,
                    password_env,
                    ..
                } => {
                    println!(
                        "Host        {}\nPort        {port}\nDatabase    {}\nUser        {}\nTLS         {tls:?}",
                        text(&host),
                        text(&database),
                        text(&user)
                    );
                    println!("Password env {}", password_env.as_deref().unwrap_or("none"));
                }
            }
        }
    }
    Ok(())
}
