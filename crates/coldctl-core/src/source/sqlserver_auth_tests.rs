//! Token flows against a local fixture: no network, cloud account or secrets.
use super::*;
use crate::source::config::SourceConnection;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Answers every request with `(status, body)` and records the raw request text.
async fn fixture(status: u16, body: &'static str) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            // Read headers, then the declared body.
            loop {
                let n = socket.read(&mut buffer).await.unwrap();
                request.extend_from_slice(&buffer[..n]);
                let text = String::from_utf8_lossy(&request).to_string();
                if let Some(end) = text.find("\r\n\r\n") {
                    let length = text
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
                if n == 0 {
                    break;
                }
            }
            log.lock()
                .unwrap()
                .push(String::from_utf8_lossy(&request).to_string());
            let reply = format!(
                "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    (address, seen)
}

fn endpoints(address: &str) -> Endpoints {
    Endpoints {
        authority: address.to_owned(),
        imds: address.to_owned(),
        identity: None,
        federated_token_file: None,
        tenant_id: None,
        client_id: None,
        azure_cli: vec!["/nonexistent/az".into()],
    }
}

fn token(login: Option<SqlserverLogin>) -> String {
    match login {
        Some(SqlserverLogin::AccessToken(t)) => t,
        _ => panic!("expected an access token"),
    }
}

const CLIENT: &str = "00000000-0000-0000-0000-0000000000c1";
const TENANT: &str = "00000000-0000-0000-0000-0000000000a1";

#[tokio::test]
async fn service_principal_posts_client_credentials_for_the_sql_audience() {
    let (address, seen) = fixture(200, r#"{"access_token":"sp-token","expires_in":3599}"#).await;
    // SAFETY: test-only variable with a unique name.
    unsafe { std::env::set_var("COLDCTL_TEST_SQL_SP_SECRET", "s3cret") };
    let auth = SqlserverAuth::EntraServicePrincipal {
        tenant_id: TENANT.into(),
        client_id: CLIENT.into(),
        secret_env: "COLDCTL_TEST_SQL_SP_SECRET".into(),
    };
    let login = acquire(&auth, "srv.database.windows.net", &endpoints(&address))
        .await
        .unwrap();
    assert_eq!(token(login), "sp-token");
    let request = seen.lock().unwrap()[0].clone();
    assert!(request.starts_with(&format!("POST /{TENANT}/oauth2/v2.0/token ")));
    assert!(request.contains("grant_type=client_credentials"));
    assert!(request.contains("client_secret=s3cret"));
    assert!(request.contains("scope=https%3A%2F%2Fdatabase.windows.net%2F.default"));
}

#[tokio::test]
async fn rejected_and_unavailable_token_endpoints_have_fixed_messages() {
    let (address, _) = fixture(
        401,
        r#"{"error":"invalid_client","error_description":"AADSTS7000215 secret leaked-text"}"#,
    )
    .await;
    unsafe { std::env::set_var("COLDCTL_TEST_SQL_SP_SECRET2", "wrong") };
    let auth = SqlserverAuth::EntraServicePrincipal {
        tenant_id: "contoso.onmicrosoft.com".into(),
        client_id: CLIENT.into(),
        secret_env: "COLDCTL_TEST_SQL_SP_SECRET2".into(),
    };
    let error = acquire(&auth, "srv", &endpoints(&address))
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::SourceConfiguration(m) if m == SP_REJECTED));
    assert!(!error.to_string().contains("leaked-text"));

    let (address, _) = fixture(503, "{}").await;
    let error = acquire(&auth, "srv", &endpoints(&address))
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::Connector(Runtime::Connection)));
}

#[tokio::test]
async fn managed_identity_uses_imds_or_the_app_service_endpoint() {
    let (address, seen) = fixture(200, r#"{"access_token":"mi-token","expires_on":"1"}"#).await;
    let auth = SqlserverAuth::EntraManagedIdentity {
        client_id: Some(CLIENT.into()),
    };
    let login = acquire(
        &auth,
        "srv.database.usgovcloudapi.net",
        &endpoints(&address),
    )
    .await
    .unwrap();
    assert_eq!(token(login), "mi-token");
    let request = seen.lock().unwrap()[0].to_ascii_lowercase();
    assert!(request.starts_with("get /metadata/identity/oauth2/token?"));
    assert!(request.contains("metadata: true"));
    assert!(request.contains("resource=https%3a%2f%2fdatabase.usgovcloudapi.net%2f"));
    assert!(request.contains(&format!("client_id={CLIENT}")));

    let mut app_service = endpoints(&address);
    app_service.identity = Some((format!("{address}/msi/token"), "header-secret".into()));
    acquire(&auth, "srv", &app_service).await.unwrap();
    let request = seen.lock().unwrap()[1].to_ascii_lowercase();
    assert!(request.starts_with("get /msi/token?"));
    assert!(request.contains("x-identity-header: header-secret"));
    assert!(request.contains("api-version=2019-08-01"));

    // No metadata service: a fixed configuration message rather than a retryable outage.
    let error = acquire(&auth, "srv", &endpoints("http://127.0.0.1:9"))
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::SourceConfiguration(m) if m == MI_FAILED));
}

#[tokio::test]
async fn workload_identity_exchanges_the_projected_token_file() {
    let (address, seen) = fixture(200, r#"{"access_token":"wi-token"}"#).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    std::fs::write(&file, "projected.jwt.value\n").unwrap();
    let mut e = endpoints(&address);
    e.federated_token_file = Some(file.display().to_string());
    e.tenant_id = Some(TENANT.into());
    e.client_id = Some(CLIENT.into());
    let auth = SqlserverAuth::EntraWorkloadIdentity {
        tenant_id: None,
        client_id: None,
    };
    assert_eq!(token(acquire(&auth, "srv", &e).await.unwrap()), "wi-token");
    let request = seen.lock().unwrap()[0].clone();
    assert!(request.contains("client_assertion=projected.jwt.value&"));
    assert!(request.contains("jwt-bearer"));
    e.federated_token_file = None;
    assert!(acquire(&auth, "srv", &e).await.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn azure_cli_token_is_read_from_its_json_output() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("az");
    std::fs::write(
        &script,
        "#!/bin/sh\n[ \"$1 $2 $3 $4\" = \"account get-access-token --resource https://database.windows.net/\" ] || exit 3\necho '{\"accessToken\":\"cli-token\",\"expiresOn\":\"x\"}'\n",
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut e = endpoints("http://127.0.0.1:9");
    e.azure_cli = vec![script.display().to_string()];
    let login = acquire(&SqlserverAuth::EntraAzureCli, "srv", &e)
        .await
        .unwrap();
    assert_eq!(token(login), "cli-token");
    e.azure_cli = vec!["/nonexistent/az".into()];
    let error = acquire(&SqlserverAuth::EntraAzureCli, "srv", &e)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::SourceConfiguration(m) if m == CLI_FAILED));
}

#[tokio::test]
async fn access_token_and_windows_logins_need_no_network() {
    unsafe { std::env::set_var("COLDCTL_TEST_SQL_TOKEN", " eyJ.token \n") };
    let e = endpoints("http://127.0.0.1:9");
    let auth = SqlserverAuth::EntraAccessToken {
        token_env: "COLDCTL_TEST_SQL_TOKEN".into(),
    };
    assert_eq!(token(acquire(&auth, "srv", &e).await.unwrap()), "eyJ.token");
    let missing = SqlserverAuth::EntraAccessToken {
        token_env: "COLDCTL_TEST_SQL_TOKEN_MISSING".into(),
    };
    assert!(acquire(&missing, "srv", &e).await.is_err());
    assert!(matches!(
        acquire(&SqlserverAuth::WindowsIntegrated, "srv", &e).await,
        Ok(Some(SqlserverLogin::WindowsIntegrated))
    ));
    assert!(
        acquire(&SqlserverAuth::Sql, "srv", &e)
            .await
            .unwrap()
            .is_none()
    );
}

#[test]
fn sources_persist_only_identifiers_and_check_users_per_method() {
    let entra = SourceConnection::from_url_with_auth(
        "sqlserver://srv.database.windows.net/sales",
        None,
        SqlserverAuth::EntraManagedIdentity { client_id: None },
    )
    .unwrap();
    let json = serde_json::to_value(&entra).unwrap();
    assert_eq!(json["auth"]["method"], "entra_managed_identity");
    let back: SourceConnection = serde_json::from_value(json).unwrap();
    assert_eq!(back, entra);

    // SQL sources keep their earlier on-disk form.
    let sql = SourceConnection::from_url("sqlserver://app@srv/sales", Some("P".into())).unwrap();
    assert!(serde_json::to_value(&sql).unwrap().get("auth").is_none());

    // Entra and integrated sign-in take no user or password.
    for auth in [
        SqlserverAuth::EntraAzureCli,
        SqlserverAuth::WindowsIntegrated,
    ] {
        assert!(
            SourceConnection::from_url_with_auth("sqlserver://app@srv/sales", None, auth.clone())
                .is_err()
        );
        assert!(
            SourceConnection::from_url_with_auth("sqlserver://srv/sales", Some("P".into()), auth)
                .is_err()
        );
    }
    assert!(SourceConnection::from_url("sqlserver://srv/sales", None).is_err());
    assert!(SourceConnection::from_url("postgres://srv/sales", None).is_err());
    assert!(
        SourceConnection::from_url_with_auth(
            "sqlserver://CORP%5Capp@srv/sales",
            Some("P".into()),
            SqlserverAuth::Windows
        )
        .is_ok()
    );
    assert!(
        SourceConnection::from_url_with_auth(
            "sqlserver://app@srv/sales",
            Some("P".into()),
            SqlserverAuth::Windows
        )
        .is_err()
    );
    assert!(
        SourceConnection::from_url_with_auth(
            "mysql://app@srv/sales",
            None,
            SqlserverAuth::EntraAzureCli
        )
        .is_err()
    );
    for bad in [
        SqlserverAuth::EntraServicePrincipal {
            tenant_id: "not a tenant".into(),
            client_id: CLIENT.into(),
            secret_env: "S".into(),
        },
        SqlserverAuth::EntraManagedIdentity {
            client_id: Some("abc".into()),
        },
        SqlserverAuth::EntraAccessToken {
            token_env: "1BAD".into(),
        },
    ] {
        assert!(SourceConnection::from_url_with_auth("sqlserver://srv/sales", None, bad).is_err());
    }
}

#[test]
fn audience_follows_the_server_cloud() {
    assert_eq!(
        resource("x.database.windows.net"),
        "https://database.windows.net/"
    );
    assert_eq!(
        resource("X.DATABASE.CHINACLOUDAPI.CN"),
        "https://database.chinacloudapi.cn/"
    );
    assert_eq!(resource("onprem.corp"), "https://database.windows.net/");
}
