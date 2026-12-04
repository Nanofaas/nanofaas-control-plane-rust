//! Source-backed HTTP 401 facade tests.
//!
//! These tests use the accepted bootstrap/credential extraction only. They
//! exercise local loopback HTTP/TLS fixtures, synthetic kubeconfig and
//! service-account files, and no cluster, environment, exec or OIDC plugin.

#[path = "kubernetes_exec_source.rs"]
mod exec_integration;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use http_body_util::BodyExt;
use k8s_openapi::api::apps::v1::Deployment;
use kube::Api;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};

use crate::kubernetes_bootstrap::BootstrapSources;
use crate::kubernetes_client::{CredentialRefreshError, SharedTokenClient, SourceFacadeError};
use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};
use crate::kubernetes_management_retries_tests::{TLS_TEST_CERT_PEM, TLS_TEST_KEY_PEM, pem_der};
use crate::kubernetes_retry::MAX_MANAGEMENT_RETRIES;

const NAMESPACE: &str = "probe";
const RESOURCE_NAME: &str = "fn-probe";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-probe";
const POST_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments";

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-source-facade-{}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create synthetic source directory");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.path.join(name);
        std::fs::write(&path, contents).expect("write synthetic source file");
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn kubeconfig(
    server: &str,
    current_context: &str,
    contexts: &[(&str, &str)],
    users: &[(&str, Option<&str>)],
) -> String {
    let mut yaml = format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: {server}\nusers:\n"
    );
    for (name, token) in users {
        yaml.push_str(&format!("- name: {name}\n  user:\n"));
        match token {
            Some(token) => yaml.push_str(&format!("    token: {token}\n")),
            None => yaml.push_str("    {}\n"),
        }
    }
    yaml.push_str("contexts:\n");
    for (context, user) in contexts {
        yaml.push_str(&format!(
            "- name: {context}\n  context:\n    cluster: c\n    user: {user}\n"
        ));
    }
    yaml.push_str(&format!("current-context: {current_context}\n"));
    yaml
}

fn kubeconfig_with_user(server: &str, user_yaml: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: {server}\nusers:\n- name: u\n  user:\n{user_yaml}contexts:\n- name: ctx\n  context:\n    cluster: c\n    user: u\ncurrent-context: ctx\n"
    )
}

fn two_context_kubeconfig(
    server: &str,
    certificate_authority: &Path,
    current_context: &str,
    a_token: &str,
    b_token: &str,
) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: {server}\n    certificate-authority: {}\nusers:\n- name: u-a\n  user:\n    token: {a_token}\n- name: u-b\n  user:\n    token: {b_token}\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c\n    user: u-a\n- name: ctx-b\n  context:\n    cluster: c\n    user: u-b\ncurrent-context: {current_context}\n",
        certificate_authority.display()
    )
}

fn mtls_kubeconfig(
    server: &str,
    ca: &Path,
    client_certificate: &Path,
    client_key: &Path,
    token: &str,
) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: {server}\n    certificate-authority: {}\nusers:\n- name: u\n  user:\n    client-certificate: {}\n    client-key: {}\n    token: {token}\ncontexts:\n- name: ctx\n  context:\n    cluster: c\n    user: u\ncurrent-context: ctx\n",
        ca.display(),
        client_certificate.display(),
        client_key.display(),
    )
}

fn sources(
    kubeconfig_path: PathBuf,
    service_account_token_path: PathBuf,
    service_account_ca_path: PathBuf,
) -> BootstrapSources {
    BootstrapSources {
        kubeconfig_paths: vec![kubeconfig_path],
        service_account_token_path,
        service_account_ca_path,
        service_account_namespace_path: None,
        context: None,
        host: None,
        port: None,
    }
}

fn service_account_sources(
    kubeconfig_path: PathBuf,
    service_account_token_path: PathBuf,
    service_account_ca_path: PathBuf,
    addr: SocketAddr,
) -> BootstrapSources {
    BootstrapSources {
        kubeconfig_paths: vec![kubeconfig_path],
        service_account_token_path,
        service_account_ca_path,
        service_account_namespace_path: None,
        context: None,
        host: Some(addr.ip().to_string()),
        port: Some(addr.port()),
    }
}

fn observer(published: &Arc<Mutex<Vec<u64>>>) -> Arc<dyn Fn(u64) + Send + Sync> {
    let published = Arc::clone(published);
    Arc::new(move |generation| {
        published
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(generation);
    })
}

fn get_request(path: &str) -> hyper::Request<kube::client::Body> {
    hyper::Request::get(path)
        .body(kube::client::Body::empty())
        .expect("GET request")
}

async fn response_body(response: hyper::Response<kube::client::Body>) -> Vec<u8> {
    response
        .into_body()
        .collect()
        .await
        .expect("response body")
        .to_bytes()
        .to_vec()
}

fn expect_api_error(error: &kube::Error, code: u16) {
    match error {
        kube::Error::Api(status) => assert_eq!(status.code, code),
        other => panic!("expected API error {code}, got {other:?}"),
    }
}

fn expect_service_error(error: &kube::Error) {
    match error {
        kube::Error::Service(_) => {}
        other => panic!("expected non-transport service error, got {other:?}"),
    }
}

async fn source_construction_error(sources: BootstrapSources) -> SourceFacadeError {
    match SharedTokenClient::from_bootstrap(sources).await {
        Ok(_) => panic!("expected source-backed constructor error"),
        Err(error) => error,
    }
}

fn assert_single_authorization(requests: &[crate::kubernetes_http_fixture::RecordedRequest]) {
    for request in requests {
        assert_eq!(
            request.authorization_values.len(),
            1,
            "expected exactly one Authorization value: {request:#?}"
        );
    }
}

/// Child-module seam: seed the private wall-clock timestamp without adding a
/// production setter or clock abstraction.
fn seed_last_refresh(client: &SharedTokenClient, age: Duration) {
    let state = client
        .state
        .as_ref()
        .expect("source-backed facade has a state");
    let mut current = state
        .current
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    current.last_refresh = SystemTime::now() - age;
}

async fn wait_for_request_count(fixture: &Fixture, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while fixture.requests().len() < expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "request not observed within the fixture deadline"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn inline_token_rotation_replays_once_and_observes_generation() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate inline token");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    api.get(RESOURCE_NAME).await.expect("rotate inline token");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);

    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token2"));
    assert_single_authorization(&requests);
    fixture.shutdown().await;
}

#[tokio::test]
async fn expired_source_sends_rotated_token_on_first_request() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate inline token");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    api.get(RESOURCE_NAME)
        .await
        .expect("expired source refreshes before the first send");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(
        requests.len(),
        1,
        "no 401-driven second request: {requests:#?}"
    );
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn malformed_expired_source_sends_zero_requests() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    // A valid Deployment response ensures the negative control cannot fail
    // merely because the default fixture body does not decode as a Deployment.
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(&config_path, "apiVersion: v1\nkind: Config\nusers: [")
        .expect("malformed kubeconfig");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("expired malformed source fails before send");
    expect_service_error(&error);
    assert_eq!(fixture.requests().len(), 0, "no HTTP request is sent");
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());
    fixture.shutdown().await;
}

#[test]
fn proactive_due_is_strictly_greater_than_60_seconds() {
    let base = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    assert!(!super::proactive_due(base, base + Duration::from_secs(60)));
    assert!(super::proactive_due(
        base,
        base + Duration::from_secs(60) + Duration::from_nanos(1)
    ));
    assert!(!super::proactive_due(base, base + Duration::from_secs(59)));
    assert!(!super::proactive_due(base, base - Duration::from_secs(1)));
}

#[tokio::test]
async fn fresh_source_ignores_rotation() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token1".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(30));
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate inline token");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    api.get(RESOURCE_NAME)
        .await
        .expect("fresh source keeps the current token");
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn same_token_success_resets_age_without_reading_malformed_source() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token1".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    api.get(RESOURCE_NAME)
        .await
        .expect("same-token proactive refresh");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);

    std::fs::write(&config_path, "apiVersion: v1\nkind: Config\nusers: [")
        .expect("malformed kubeconfig");
    api.get(RESOURCE_NAME)
        .await
        .expect("same-token success reset the timestamp");
    assert_eq!(client.generation(), 2);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    assert!(
        requests
            .iter()
            .all(|request| request.authorization.as_deref() == Some("Bearer token1")),
        "{requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn empty_proactive_reload_keeps_age_due_for_later_repair() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token1".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted: Arc::clone(&accepted),
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", None)],
        ),
    )
    .expect("empty source");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    api.get(RESOURCE_NAME)
        .await
        .expect("empty proactive reload keeps the old token");
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("later token");
    *accepted.lock().unwrap() = "Bearer token2".to_string();
    api.get(RESOURCE_NAME)
        .await
        .expect("empty reload did not reset the timestamp");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn error_proactive_reload_keeps_age_due_for_later_repair() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(&config_path, "apiVersion: v1\nkind: Config\nusers: [")
        .expect("malformed kubeconfig");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("malformed proactive reload fails before send");
    expect_service_error(&error);
    assert_eq!(fixture.requests().len(), 0);
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("repair kubeconfig");
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    api.get(RESOURCE_NAME)
        .await
        .expect("error reload did not reset the timestamp");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn expired_basic_source_does_not_reload() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig_with_user(
            &format!("http://{}", fixture.addr),
            "    username: user\n    password: pass\n",
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(401));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("Basic source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(&config_path, "apiVersion: v1\nkind: Config\nusers: [")
        .expect("malformed kubeconfig");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("Basic bypasses proactive reload");
    expect_api_error(&error, 401);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1, "{requests:#?}");
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Basic dXNlcjpwYXNz")
    );
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn concurrent_expired_requests_publish_one_proactive_generation() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    let gate = Arc::new(Gate::new(2));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Authorization {
                accepted,
                authorized: Box::new(Reply::Json(200, deployment_json())),
                unauthorized: Box::new(Reply::Status(401)),
            }),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate inline token");
    let api1 = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    let api2 = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    let (first, second) = tokio::join!(api1.get(RESOURCE_NAME), api2.get(RESOURCE_NAME));
    first.expect("first proactive request");
    second.expect("second proactive request");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    assert!(
        requests
            .iter()
            .all(|request| request.authorization.as_deref() == Some("Bearer token2")),
        "{requests:#?}"
    );
    assert_single_authorization(&requests);
    fixture.shutdown().await;
}

#[tokio::test]
async fn noncloneable_body_still_receives_proactive_refresh() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let payload = deployment_json();
    let bytes = payload.to_string().into_bytes();
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, payload));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(30));

    let source = client
        .client()
        .send(get_request(DEPLOYMENT_PATH))
        .await
        .expect("noncloneable source response");
    assert!(source.body().try_clone().is_none());

    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate inline token");
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "POST",
        POST_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, serde_json::json!({"ok": true}))),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let response = client
        .client()
        .send(
            hyper::Request::post(POST_PATH)
                .header(hyper::header::CONTENT_LENGTH, bytes.len())
                .body(source.into_body())
                .expect("POST"),
        )
        .await
        .expect("proactive noncloneable request");
    assert_eq!(response.status(), hyper::StatusCode::OK);
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn watch_handshake_uses_proactively_refreshed_token() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.push_contains(
        "GET",
        "watch=true",
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, serde_json::json!({}))),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate inline token");

    let response = client
        .client()
        .send(get_request(&format!("{DEPLOYMENT_PATH}?watch=true")))
        .await
        .expect("watch handshake");
    assert_eq!(response.status(), hyper::StatusCode::OK);
    drop(response);
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn successful_401_resets_age_after_a_proactive_empty_reload() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    let gate = Arc::new(Gate::new(2));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Authorization {
                accepted,
                authorized: Box::new(Reply::Json(200, deployment_json())),
                unauthorized: Box::new(Reply::Status(401)),
            }),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    seed_last_refresh(&client, Duration::from_secs(61));
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", None)],
        ),
    )
    .expect("empty source keeps the old header and timestamp");

    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    let request = tokio::spawn(async move { api.get(RESOURCE_NAME).await });
    wait_for_request_count(&fixture, 1).await;

    // Rotate while the initial request is held at the gate; the 401 refresh
    // must publish and reset the timestamp.
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate after the initial send");
    gate.arrive_and_wait().await;
    request
        .await
        .expect("request task")
        .expect("401 refresh replays with the rotated token");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);

    // A fresh timestamp means the malformed source is not read by a later
    // proactive check; the refreshed token is used directly.
    std::fs::write(&config_path, "apiVersion: v1\nkind: Config\nusers: [")
        .expect("malformed kubeconfig");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    api.get(RESOURCE_NAME)
        .await
        .expect("401 success reset the timestamp");
    assert_eq!(client.generation(), 2);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token2"));
    assert_eq!(requests[2].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn source_backed_management_owns_bounded_429_and_503_retries() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path,
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    // The first response is 429; the remaining retry-budget responses are 503.
    // A final 200 stays queued. The facade must stop after 11 attempts and
    // return the last 503, leaving the 200 unconsumed. A native-retry-enabled
    // mutant would consume the 200 inside the native layer and wrongly succeed.
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::StatusWithHeaders(429, vec![("Retry-After".to_string(), "0".to_string())]),
    );
    for _ in 0..MAX_MANAGEMENT_RETRIES {
        fixture.push(
            "GET",
            DEPLOYMENT_PATH,
            Reply::StatusWithHeaders(503, vec![("Retry-After".to_string(), "0".to_string())]),
        );
    }
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    // Paused virtual time keeps the facade's exponential backoff bounded; the
    // assertion is the request count, not elapsed wall time.
    tokio::time::pause();
    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("the bounded facade retry budget is exhausted");
    assert_eq!(
        fixture.requests().len(),
        MAX_MANAGEMENT_RETRIES as usize + 1,
        "facade alone owns the bounded retries; the queued 200 is unconsumed"
    );
    expect_api_error(&error, 503);

    // The queued 200 is still available after the bounded attempt returns.
    api.get(RESOURCE_NAME)
        .await
        .expect("the unconsumed 200 is used by the next request");
    tokio::time::resume();

    let requests = fixture.requests();
    assert_eq!(requests.len(), MAX_MANAGEMENT_RETRIES as usize + 2);
    assert_single_authorization(&requests);
    assert!(
        requests
            .iter()
            .all(|request| request.authorization.as_deref() == Some("Bearer token1")),
        "{requests:#?}"
    );
    assert_eq!(client.generation(), 1, "retries do not refresh credentials");
    assert!(published.lock().unwrap().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn service_account_and_kubeconfig_sources_transition_both_ways() {
    let tls = TlsServer::start(false).await;
    let dir = TempDir::new();
    let missing_kubeconfig = dir.path().join("config");
    let sa_token = dir.write("sa-token", "sa-token");
    let sa_ca = dir.write("sa-ca", TLS_TEST_CERT_PEM);
    let sources = service_account_sources(missing_kubeconfig.clone(), sa_token, sa_ca, tls.addr);
    *tls.accepted.lock().unwrap() = "Bearer sa-token".to_string();
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    api.get(RESOURCE_NAME)
        .await
        .expect("initial service-account token");
    assert_eq!(client.generation(), 1);

    // A kubeconfig appearing later takes precedence over the service account.
    std::fs::write(
        &missing_kubeconfig,
        kubeconfig(
            &format!("https://{}", tls.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("kube-token"))],
        ),
    )
    .expect("write later kubeconfig");
    *tls.accepted.lock().unwrap() = "Bearer kube-token".to_string();
    api.get(RESOURCE_NAME)
        .await
        .expect("kubeconfig source replaces service account");
    assert_eq!(client.generation(), 2);

    // Removing the kubeconfig falls back to the rotated service-account token.
    std::fs::remove_file(&missing_kubeconfig).expect("remove kubeconfig");
    std::fs::write(dir.path().join("sa-token"), "sa-rotated").expect("rotate service account");
    *tls.accepted.lock().unwrap() = "Bearer sa-rotated".to_string();
    api.get(RESOURCE_NAME)
        .await
        .expect("service-account fallback after kubeconfig removal");
    assert_eq!(client.generation(), 3);

    assert_eq!(*published.lock().unwrap(), vec![2, 3]);
    let requests = tls.requests();
    assert_eq!(requests.len(), 5, "{requests:#?}");
    assert_eq!(
        requests
            .iter()
            .map(|request| request.authorization.as_deref())
            .collect::<Vec<_>>(),
        vec![
            Some("Bearer sa-token"),
            Some("Bearer sa-token"),
            Some("Bearer kube-token"),
            Some("Bearer kube-token"),
            Some("Bearer sa-rotated"),
        ]
    );
    tls.shutdown().await;
}

#[tokio::test]
async fn pinned_context_survives_current_context_change_and_service_account_fallback() {
    let tls = TlsServer::start(false).await;
    let dir = TempDir::new();
    let ca = dir.write("ca.crt", TLS_TEST_CERT_PEM);
    let config_path = dir.write(
        "config",
        &two_context_kubeconfig(
            &format!("https://{}", tls.addr),
            &ca,
            "ctx-a",
            "a-token",
            "b-token",
        ),
    );
    let sources = service_account_sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
        tls.addr,
    );
    *tls.accepted.lock().unwrap() = "Bearer a-token".to_string();
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    api.get(RESOURCE_NAME)
        .await
        .expect("initial pinned context");

    // Current-context moves to ctx-b, but the retained original ctx-a wins.
    std::fs::write(
        &config_path,
        two_context_kubeconfig(
            &format!("https://{}", tls.addr),
            &ca,
            "ctx-b",
            "a-token-rotated",
            "b-token-rotated",
        ),
    )
    .expect("rewrite current context");
    *tls.accepted.lock().unwrap() = "Bearer a-token-rotated".to_string();
    api.get(RESOURCE_NAME)
        .await
        .expect("pinned context ignores new current-context");
    assert_eq!(client.generation(), 2);

    // Temporary service-account fallback does not replace the retained ctx-a.
    std::fs::remove_file(&config_path).expect("remove kubeconfig");
    std::fs::write(dir.path().join("sa-token"), "sa-token").expect("service-account token");
    *tls.accepted.lock().unwrap() = "Bearer sa-token".to_string();
    api.get(RESOURCE_NAME)
        .await
        .expect("service-account fallback");
    assert_eq!(client.generation(), 3);

    // A reappearing kubeconfig is still evaluated at the retained ctx-a.
    std::fs::write(
        &config_path,
        two_context_kubeconfig(
            &format!("https://{}", tls.addr),
            &ca,
            "ctx-b",
            "a-token-final",
            "b-token-final",
        ),
    )
    .expect("restore kubeconfig");
    *tls.accepted.lock().unwrap() = "Bearer a-token-final".to_string();
    api.get(RESOURCE_NAME)
        .await
        .expect("retained context after fallback");
    assert_eq!(client.generation(), 4);

    assert_eq!(*published.lock().unwrap(), vec![2, 3, 4]);
    let requests = tls.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.authorization.as_deref())
            .collect::<Vec<_>>(),
        vec![
            Some("Bearer a-token"),
            Some("Bearer a-token"),
            Some("Bearer a-token-rotated"),
            Some("Bearer a-token-rotated"),
            Some("Bearer sa-token"),
            Some("Bearer sa-token"),
            Some("Bearer a-token-final"),
        ]
    );
    tls.shutdown().await;
}

#[tokio::test]
async fn absent_initial_token_is_retried_after_appearance_without_early_generation() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", None)],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token1".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");

    let response = client
        .client()
        .send(get_request(DEPLOYMENT_PATH))
        .await
        .expect("initial no-token response");
    assert_eq!(response.status(), hyper::StatusCode::UNAUTHORIZED);
    let body = response_body(response).await;
    assert!(
        String::from_utf8_lossy(&body).contains("synthetic kubernetes failure 401"),
        "{body:?}"
    );
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    )
    .expect("write later inline token");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    api.get(RESOURCE_NAME)
        .await
        .expect("later token appearance refreshes");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);

    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert_eq!(requests[0].authorization, None);
    assert_eq!(requests[1].authorization, None);
    assert_eq!(requests[2].authorization.as_deref(), Some("Bearer token1"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn empty_replacement_returns_the_original_401_body_without_publication() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");

    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", None)],
        ),
    )
    .expect("remove inline token");
    let response = client
        .client()
        .send(get_request(DEPLOYMENT_PATH))
        .await
        .expect("401 response");
    assert_eq!(response.status(), hyper::StatusCode::UNAUTHORIZED);
    let body = response_body(response).await;
    assert!(
        String::from_utf8_lossy(&body).contains("synthetic kubernetes failure 401"),
        "{body:?}"
    );
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());
    assert_eq!(
        fixture.requests().len(),
        1,
        "empty replacement is not replayed"
    );

    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("restore inline token");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    api.get(RESOURCE_NAME)
        .await
        .expect("token recovery refreshes");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[2].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn malformed_reload_is_non_transport_and_does_not_publish_or_replay() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    std::fs::write(&config_path, "apiVersion: v1\nkind: Config\nusers: [").expect("malformed");
    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("malformed reload is explicit");
    expect_service_error(&error);
    assert_eq!(fixture.requests().len(), 1, "no retry storm");
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("repair kubeconfig");
    api.get(RESOURCE_NAME)
        .await
        .expect("repair allows a later refresh");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn unsupported_replacement_is_non_transport_and_does_not_publish_or_replay() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    std::fs::write(
        &config_path,
        kubeconfig_with_user(
            &format!("http://{}", fixture.addr),
            "    auth-provider:\n      name: oidc\n      config:\n        id-token: ignored-provider\n",
        ),
    )
    .expect("unsupported provider source");
    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("unsupported reload is explicit");
    expect_service_error(&error);
    assert_eq!(fixture.requests().len(), 1, "no retry storm");
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("repair kubeconfig");
    api.get(RESOURCE_NAME)
        .await
        .expect("repair allows a later refresh");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn invalid_header_replacement_is_non_transport_and_does_not_publish_or_replay() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    std::fs::write(
        &config_path,
        kubeconfig_with_user(
            &format!("http://{}", fixture.addr),
            "    token: \"bad\\ntoken\"\n",
        ),
    )
    .expect("invalid header token");
    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("invalid header is explicit");
    expect_service_error(&error);
    assert_eq!(fixture.requests().len(), 1, "no retry storm");
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("repair kubeconfig");
    api.get(RESOURCE_NAME)
        .await
        .expect("repair allows a later refresh");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn concurrent_401s_publish_one_source_refresh_generation() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    let gate = Arc::new(Gate::new(2));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Authorization {
                accepted,
                authorized: Box::new(Reply::Json(200, deployment_json())),
                unauthorized: Box::new(Reply::Status(401)),
            }),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate inline token");
    let api1 = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    let api2 = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    let (first, second) = tokio::join!(api1.get(RESOURCE_NAME), api2.get(RESOURCE_NAME));
    first.expect("first concurrent request");
    second.expect("second concurrent request");

    assert_eq!(client.generation(), 2, "one coalesced refresh generation");
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 4, "{requests:#?}");
    let old = requests
        .iter()
        .filter(|request| request.authorization.as_deref() == Some("Bearer token1"))
        .count();
    let new = requests
        .iter()
        .filter(|request| request.authorization.as_deref() == Some("Bearer token2"))
        .count();
    assert_eq!(old, 2);
    assert_eq!(new, 2);
    assert_single_authorization(&requests);
    fixture.shutdown().await;
}

#[tokio::test]
async fn same_token_replays_once_and_second_401_does_not_refresh_again() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(401));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    // A nonempty reload still publishes and replays when the token is unchanged.
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("a second 401 is returned without another retry");
    expect_api_error(&error, 401);
    assert_eq!(fixture.requests().len(), 2, "first attempt plus one replay");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token1"));
    assert_single_authorization(&requests);
    fixture.shutdown().await;
}

#[tokio::test]
async fn noncloneable_body_is_not_collected_or_replayed() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token1"))],
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    std::fs::write(
        &config_path,
        kubeconfig(
            &format!("http://{}", fixture.addr),
            "ctx",
            &[("ctx", "u")],
            &[("u", Some("token2"))],
        ),
    )
    .expect("rotate inline token");

    let payload = deployment_json();
    let bytes = payload.to_string().into_bytes();
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, payload));
    fixture.push("POST", POST_PATH, Reply::Status(401));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");

    let response = client
        .client()
        .send(get_request(DEPLOYMENT_PATH))
        .await
        .expect("source response");
    assert!(response.body().try_clone().is_none());
    let response = client
        .client()
        .send(
            hyper::Request::post(POST_PATH)
                .header(hyper::header::CONTENT_LENGTH, bytes.len())
                .body(response.into_body())
                .expect("POST"),
        )
        .await
        .expect("POST response");
    assert_eq!(response.status(), hyper::StatusCode::UNAUTHORIZED);
    assert_eq!(client.generation(), 1, "no refresh/replay");
    assert!(published.lock().unwrap().is_empty());
    assert_eq!(fixture.requests().len(), 2, "GET source then one POST");
    assert_eq!(fixture.requests()[1].body, bytes);
    fixture.shutdown().await;
}

#[tokio::test]
async fn basic_auth_without_plugins_uses_native_auth_and_never_refreshes() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig_with_user(
            &format!("http://{}", fixture.addr),
            "    username: user\n    password: pass\n    token: ignored-token\n",
        ),
    );
    let sources = sources(
        config_path,
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("Basic source-backed facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(401));

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("Basic 401 is not refreshed");
    expect_api_error(&error, 401);
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(
        fixture.requests()[0].authorization.as_deref(),
        Some("Basic dXNlcjpwYXNz")
    );
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn basic_with_exec_is_accepted_and_provider_only_remains_unsupported() {
    let dir = TempDir::new();
    let basic_exec = dir.write(
        "basic-exec",
        &kubeconfig_with_user(
            "http://127.0.0.1:1",
            "    username: user\n    password: pass\n    exec:\n      command: /bin/false\n      apiVersion: client.authentication.k8s.io/v1beta1\n",
        ),
    );
    let basic_sources = sources(
        basic_exec,
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    SharedTokenClient::from_bootstrap(basic_sources)
        .await
        .expect("Basic wins while exec runs as an initial side effect");

    let provider_only = dir.write(
        "provider-only",
        &kubeconfig_with_user(
            "http://127.0.0.1:1",
            "    auth-provider:\n      name: oidc\n      config:\n        id-token: ignored-provider\n",
        ),
    );
    let provider_sources = sources(
        provider_only,
        dir.write("sa-token-2", "sa-token"),
        dir.write("sa-ca-2", TLS_TEST_CERT_PEM),
    );
    let error = source_construction_error(provider_sources).await;
    assert!(
        matches!(
            error,
            SourceFacadeError::Credential(CredentialRefreshError::Unsupported(
                crate::kubernetes_bootstrap::UnsupportedCredential::AuthProvider
            ))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn ineligible_basic_fields_are_cleared_and_do_not_send_native_basic() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    let config_path = dir.write(
        "config",
        &kubeconfig_with_user(
            &format!("http://{}", fixture.addr),
            "    username: \"\"\n    password: pass\n",
        ),
    );
    let sources = sources(
        config_path,
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(401));

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("no eligible Basic auth");
    expect_api_error(&error, 401);
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(fixture.requests()[0].authorization, None);
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn initial_unsupported_and_invalid_header_sources_are_rejected_without_a_client() {
    let dir = TempDir::new();
    let provider = dir.write(
        "provider",
        &kubeconfig_with_user(
            "http://127.0.0.1:1",
            "    auth-provider:\n      name: oidc\n      config:\n        id-token: ignored-provider\n",
        ),
    );
    let provider_sources = sources(
        provider,
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    let error = source_construction_error(provider_sources).await;
    assert!(
        matches!(
            error,
            SourceFacadeError::Credential(CredentialRefreshError::Unsupported(
                crate::kubernetes_bootstrap::UnsupportedCredential::AuthProvider
            ))
        ),
        "{error:?}"
    );

    let invalid = dir.write(
        "invalid",
        &kubeconfig_with_user("http://127.0.0.1:1", "    token: \"bad\\ntoken\"\n"),
    );
    let invalid_sources = sources(
        invalid,
        dir.write("sa-token-2", "sa-token"),
        dir.write("sa-ca-2", TLS_TEST_CERT_PEM),
    );
    let error = source_construction_error(invalid_sources).await;
    assert!(
        matches!(
            error,
            SourceFacadeError::Credential(CredentialRefreshError::InvalidHeader(_))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn endpoint_ca_and_mtls_identity_changes_do_not_rebuild_transport() {
    let tls = TlsServer::start(true).await;
    let unused = TlsServer::start(false).await;
    let dir = TempDir::new();
    let ca = dir.write("ca.crt", TLS_TEST_CERT_PEM);
    let client_cert = dir.write("client.crt", TLS_TEST_CERT_PEM);
    let client_key = dir.write("client.key", TLS_TEST_KEY_PEM);
    let config_path = dir.write(
        "config",
        &mtls_kubeconfig(
            &format!("https://{}", tls.addr),
            &ca,
            &client_cert,
            &client_key,
            "token1",
        ),
    );
    let sources = sources(
        config_path.clone(),
        dir.write("sa-token", "sa-token"),
        dir.write("sa-ca", TLS_TEST_CERT_PEM),
    );
    *tls.accepted.lock().unwrap() = "Bearer token1".to_string();
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = SharedTokenClient::from_bootstrap_with_observer(sources, observer(&published))
        .await
        .expect("source-backed mTLS facade");
    let api = Api::<Deployment>::namespaced(client.client(), NAMESPACE);

    // Warm up the retained transport with the real kubeconfig CA and identity
    // files read by the source-only constructor.
    api.get(RESOURCE_NAME).await.expect("initial mTLS request");
    assert_eq!(client.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    // Rotate the token, move the kubeconfig endpoint elsewhere, corrupt the CA
    // file and remove the identity files. A source reload that rebuilt the
    // transport would fail or reach the unused endpoint; the retained transport
    // must neither reread nor replace its trust/identity.
    *tls.accepted.lock().unwrap() = "Bearer token2".to_string();
    std::fs::write(
        &config_path,
        mtls_kubeconfig(
            &format!("https://{}", unused.addr),
            &ca,
            &client_cert,
            &client_key,
            "token2",
        ),
    )
    .expect("rewrite endpoint and token");
    std::fs::write(&ca, "not a certificate").expect("corrupt CA file");
    std::fs::remove_file(&client_cert).expect("remove client certificate");
    std::fs::remove_file(&client_key).expect("remove client key");

    // The stale attempt uses the retained token1 and receives 401; the source
    // reload sees token2 without rebuilding or rereading TLS material.
    api.get(RESOURCE_NAME)
        .await
        .expect("retained mTLS transport replays with rotated token");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    assert_eq!(unused.requests().len(), 0, "endpoint did not change");
    assert_eq!(tls.requests().len(), 3, "warmup, stale attempt and replay");

    let peer_certs = tls.peer_certs();
    assert_eq!(
        peer_certs.len(),
        3,
        "client identity presented each connection"
    );
    assert!(
        peer_certs
            .iter()
            .all(|cert| cert == &pem_der(TLS_TEST_CERT_PEM)),
        "retained client certificate"
    );
    tls.shutdown().await;
    unused.shutdown().await;
}

#[derive(Debug, Clone)]
struct TlsRequest {
    authorization: Option<String>,
}

struct TlsServer {
    addr: SocketAddr,
    accepted: Arc<Mutex<String>>,
    requests: Arc<Mutex<Vec<TlsRequest>>>,
    peer_certs: Arc<Mutex<Vec<Vec<u8>>>>,
    shutdown: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl TlsServer {
    async fn start(require_client_certificate: bool) -> Self {
        let certs = vec![CertificateDer::from(pem_der(TLS_TEST_CERT_PEM))];
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pem_der(TLS_TEST_KEY_PEM)));
        let config = if require_client_certificate {
            let mut roots = RootCertStore::empty();
            roots
                .add(CertificateDer::from(pem_der(TLS_TEST_CERT_PEM)))
                .expect("synthetic client trust anchor");
            let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .expect("synthetic client verifier");
            ServerConfig::builder()
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .expect("synthetic mTLS server config")
        } else {
            ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .expect("synthetic TLS server config")
        };
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind TLS server");
        let addr = listener.local_addr().expect("TLS server address");
        let accepted = Arc::new(Mutex::new(String::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let peer_certs = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

        let task_accepted = Arc::clone(&accepted);
        let task_requests = Arc::clone(&requests);
        let task_peer_certs = Arc::clone(&peer_certs);
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted_stream = listener.accept() => {
                        let Ok((stream, _)) = accepted_stream else { break };
                        let accepted = Arc::clone(&task_accepted);
                        let requests = Arc::clone(&task_requests);
                        let peer_certs = Arc::clone(&task_peer_certs);
                        let acceptor = acceptor.clone();
                        tokio::spawn(async move {
                            let Ok(mut stream) = acceptor.accept(stream).await else {
                                return;
                            };
                            let mut header = Vec::new();
                            loop {
                                match stream.read_u8().await {
                                    Ok(byte) => header.push(byte),
                                    Err(_) => return,
                                }
                                if header.ends_with(b"\r\n\r\n") {
                                    break;
                                }
                                assert!(header.len() < 8192, "bounded TLS request header");
                            }
                            if let Some(certificates) = stream.get_ref().1.peer_certificates()
                                && let Some(certificate) = certificates.first()
                            {
                                peer_certs
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                                    .push(certificate.as_ref().to_vec());
                            }
                            let authorization = header
                                .split(|byte| *byte == b'\n')
                                .filter_map(|line| {
                                    let line = String::from_utf8_lossy(line);
                                    let line = line.trim_end_matches('\r');
                                    line.split_once(':').and_then(|(name, value)| {
                                        name.eq_ignore_ascii_case("authorization")
                                            .then(|| value.trim().to_string())
                                    })
                                })
                                .next();
                            requests
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .push(TlsRequest {
                                    authorization: authorization.clone(),
                                });
                            let accepted = accepted
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .clone();
                            let authorized = authorization
                                .as_deref()
                                .is_some_and(|value| value == accepted);
                            let response = if authorized {
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
                            } else {
                                "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: 151\r\nConnection: close\r\n\r\n{\"kind\":\"Status\",\"apiVersion\":\"v1\",\"status\":\"Failure\",\"message\":\"synthetic kubernetes failure 401\",\"reason\":\"Unauthorized\",\"code\":401}"
                            };
                            let _ = stream.write_all(response.as_bytes()).await;
                            let _ = stream.shutdown().await;
                        });
                    }
                }
            }
        });

        Self {
            addr,
            accepted,
            requests,
            peer_certs,
            shutdown: Some(shutdown_tx),
            handle: Some(handle),
        }
    }

    fn requests(&self) -> Vec<TlsRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn peer_certs(&self) -> Vec<Vec<u8>> {
        self.peer_certs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(mut handle) = self.handle.take() {
            match tokio::time::timeout(Duration::from_secs(5), &mut handle).await {
                Ok(result) => result.expect("TLS fixture server panicked"),
                Err(_) => {
                    handle.abort();
                    let _ = handle.await;
                    panic!("TLS fixture server did not stop within its deadline");
                }
            }
        }
    }
}

impl Drop for TlsServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

fn deployment_json() -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": "fn-probe",
            "namespace": "probe",
            "generation": 3
        },
        "spec": {
            "replicas": 4,
            "selector": {"matchLabels": {"function": "probe"}},
            "template": {
                "metadata": {"labels": {"function": "probe"}},
                "spec": {"containers": [{"name": "function", "image": "img"}]}
            }
        },
        "status": {"readyReplicas": 2, "observedGeneration": 3}
    })
}
