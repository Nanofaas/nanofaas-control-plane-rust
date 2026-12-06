//! Shared token-file client tests against actual loopback HTTP.
//!
//! Explicit `Config::new` with synthetic token files only: no kubeconfig,
//! environment, home, service-account or exec/OIDC discovery. The fixture
//! records the Authorization header and can hold concurrent stale requests at
//! a barrier before returning 401.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::Service;
use kube::{Api, Config};
use serde_json::{Value, json};

use crate::deployment_result::ReplicaStatus;
use crate::kubernetes_client::SharedTokenClient;
use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};
use crate::kubernetes_resource_manager::KubernetesResourceManager;

const NAMESPACE: &str = "probe";
const FUNCTION: &str = "probe";
const RESOURCE_NAME: &str = "fn-probe";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-probe";
const SERVICE_PATH: &str = "/api/v1/namespaces/probe/services/fn-probe";
const POST_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments";

static NEXT_TOKEN_FILE: AtomicU64 = AtomicU64::new(0);

struct TokenFile {
    path: PathBuf,
}

impl TokenFile {
    fn new(token: &str) -> Self {
        let id = NEXT_TOKEN_FILE.fetch_add(1, Ordering::SeqCst);
        let path =
            std::env::temp_dir().join(format!("nanofaas-kube-token-{}-{id}", std::process::id()));
        std::fs::write(&path, token).expect("write synthetic token file");
        Self { path }
    }

    fn write(&self, token: &str) {
        std::fs::write(&self.path, token).expect("rewrite synthetic token file");
    }

    fn remove(&self) {
        let _ = std::fs::remove_file(&self.path);
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TokenFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn base_config(addr: SocketAddr) -> Config {
    let mut config = Config::new(format!("http://{addr}").parse().expect("fixture URL"));
    config.default_namespace = NAMESPACE.to_string();
    config.connect_timeout = Some(Duration::from_secs(2));
    config.write_timeout = Some(Duration::from_secs(2));
    config.read_timeout = Some(Duration::from_secs(2));
    config.default_retry = false;
    config.accept_invalid_certs = false;
    config
}

fn token_file_config(addr: SocketAddr, token_file: &TokenFile) -> Config {
    let mut config = base_config(addr);
    config.auth_info.token_file = Some(token_file.path().to_string_lossy().into_owned());
    config
}

fn inline_token_config(addr: SocketAddr, token: &str, token_file: Option<&TokenFile>) -> Config {
    let auth: kube::config::AuthInfo = serde_json::from_value(json!({
        "token": token,
        "tokenFile": token_file.map(|file| file.path().to_string_lossy().into_owned()),
    }))
    .expect("synthetic AuthInfo");
    let mut config = base_config(addr);
    config.auth_info = auth;
    config
}

fn basic_config(addr: SocketAddr, token_file: Option<&TokenFile>) -> Config {
    let auth: kube::config::AuthInfo = serde_json::from_value(json!({
        "username": "user",
        "password": "pass",
        "tokenFile": token_file.map(|file| file.path().to_string_lossy().into_owned()),
    }))
    .expect("synthetic AuthInfo");
    let mut config = base_config(addr);
    config.auth_info = auth;
    config
}

fn deployment_json() -> Value {
    json!({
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

fn service_json() -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": "fn-probe", "namespace": "probe"},
        "spec": {
            "clusterIP": "None",
            "ports": [{"port": 8080}],
            "selector": {"function": "probe"},
            "type": "ClusterIP"
        }
    })
}

fn authorization_reply(accepted: Arc<Mutex<String>>, authorized: Value) -> Reply {
    Reply::Authorization {
        accepted,
        authorized: Box::new(Reply::Json(200, authorized)),
        unauthorized: Box::new(Reply::Status(401)),
    }
}

fn shared(config: Config) -> SharedTokenClient {
    SharedTokenClient::from_config(config).expect("explicit shared client")
}

fn shared_with_observer(config: Config, published: &Arc<Mutex<Vec<u64>>>) -> SharedTokenClient {
    let published = Arc::clone(published);
    let observer: Arc<dyn Fn(u64) + Send + Sync> = Arc::new(move |generation| {
        published
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(generation);
    });
    SharedTokenClient::from_config_with_observer(config, observer).expect("explicit shared client")
}

fn expect_api_error(error: &kube::Error, code: u16) {
    match error {
        kube::Error::Api(status) => assert_eq!(status.code, code),
        other => panic!("expected API error {code}, got {other:?}"),
    }
}

#[tokio::test]
async fn warm_cache_rotation_replays_once_and_existing_api_clone_observes_refresh() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let accepted = Arc::new(Mutex::new("Bearer token1".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        authorization_reply(Arc::clone(&accepted), deployment_json()),
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let shared = shared_with_observer(token_file_config(fixture.addr, &token_file), &published);
    let api_before = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);

    api_before
        .get(RESOURCE_NAME)
        .await
        .expect("warm native token cache");
    assert_eq!(shared.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    token_file.write("token2");
    *accepted.lock().unwrap() = "Bearer token2".to_string();

    api_before
        .get(RESOURCE_NAME)
        .await
        .expect("rotate and replay once");
    assert_eq!(shared.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);

    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[2].authorization.as_deref(), Some("Bearer token2"));

    // The Api clone created before rotation sees the refreshed inner client.
    api_before
        .get(RESOURCE_NAME)
        .await
        .expect("pre-rotation Api clone uses refreshed client");
    assert_eq!(shared.generation(), 2);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 4, "{requests:#?}");
    assert_eq!(requests[3].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn concurrent_stale_401s_coalesce_into_one_refresh_generation() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    let gate = Arc::new(Gate::new(2));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(authorization_reply(
                Arc::clone(&accepted),
                deployment_json(),
            )),
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let shared = shared_with_observer(token_file_config(fixture.addr, &token_file), &published);
    // The native inner client cached token1 when built; rotate the file now.
    token_file.write("token2");

    let api1 = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);
    let api2 = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);
    let (first, second) = tokio::join!(api1.get(RESOURCE_NAME), api2.get(RESOURCE_NAME));
    first.expect("first concurrent request");
    second.expect("second concurrent request");

    assert_eq!(shared.generation(), 2, "one coalesced refresh generation");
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
    assert_eq!(old, 2, "both first attempts use the cached token");
    assert_eq!(new, 2, "both requests replay with the refreshed token");
    assert!(
        requests[..2]
            .iter()
            .all(|request| request.authorization.as_deref() == Some("Bearer token1")),
        "{requests:#?}"
    );
    assert!(
        requests[2..]
            .iter()
            .all(|request| request.authorization.as_deref() == Some("Bearer token2")),
        "{requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn repeated_401_stops_after_two_attempts() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(401));
    let published = Arc::new(Mutex::new(Vec::new()));
    let shared = shared_with_observer(token_file_config(fixture.addr, &token_file), &published);
    let api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("a second 401 is returned without another retry");
    expect_api_error(&error, 401);
    assert_eq!(fixture.requests().len(), 2, "first attempt plus one replay");
    assert_eq!(shared.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn forbidden_server_error_and_transport_are_not_retried() {
    for reply in [Reply::Status(403), Reply::Status(500), Reply::Close] {
        let fixture = Fixture::start().await;
        let token_file = TokenFile::new("token1");
        fixture.set_method_reply("GET", DEPLOYMENT_PATH, reply);
        let shared = shared(token_file_config(fixture.addr, &token_file));
        let api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);

        let error = api
            .get(RESOURCE_NAME)
            .await
            .expect_err("non-401 failures are not adapter-retried");
        match error {
            kube::Error::Api(status) => assert!(status.code == 403 || status.code == 500),
            kube::Error::HyperError(_) | kube::Error::Service(_) => {}
            other => panic!("unexpected error {other:?}"),
        }
        assert_eq!(fixture.requests().len(), 1, "no adapter replay");
        assert_eq!(shared.generation(), 1, "no refresh generation");
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn post_body_is_replayed_identically_and_transport_or_5xx_are_not() {
    let body =
        br#"{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fn-probe"}}"#.to_vec();
    let make_request = || {
        hyper::Request::post(POST_PATH)
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .body(body.clone())
            .expect("POST request")
    };

    // 401: the cloneable body is replayed exactly with the refreshed token.
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "POST",
        POST_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, json!({"ok": true}))),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let client = shared(token_file_config(fixture.addr, &token_file));
    token_file.write("token2");
    let text = client
        .client()
        .request_text(make_request())
        .await
        .expect("POST replay succeeds");
    assert_eq!(text, r#"{"ok":true}"#);
    assert_eq!(client.generation(), 2);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[1].method, "POST");
    assert_eq!(requests[0].body, body);
    assert_eq!(requests[1].body, body);
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token2"));
    assert_eq!(
        requests[0].content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(
        requests[1].content_type.as_deref(),
        Some("application/json")
    );
    fixture.shutdown().await;

    // 5xx: no adapter replay, one identical request.
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    fixture.set_method_reply("POST", POST_PATH, Reply::Status(500));
    let client = shared(token_file_config(fixture.addr, &token_file));
    client
        .client()
        .request_text(make_request())
        .await
        .expect_err("500 is not replayed");
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(fixture.requests()[0].body, body);
    assert_eq!(client.generation(), 1);
    fixture.shutdown().await;

    // Transport: no adapter replay, one identical request.
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    fixture.set_method_reply("POST", POST_PATH, Reply::Close);
    let client = shared(token_file_config(fixture.addr, &token_file));
    client
        .client()
        .request_text(make_request())
        .await
        .expect_err("transport failure is not replayed");
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(fixture.requests()[0].body, body);
    assert_eq!(client.generation(), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn inline_token_and_basic_auth_do_not_use_token_file_refresh() {
    // Inline token has precedence over the lower-priority token_file.
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("file-token");
    let accepted = Arc::new(Mutex::new("Bearer file-token".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        authorization_reply(accepted, deployment_json()),
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let shared = shared_with_observer(
        inline_token_config(fixture.addr, "inline-token", Some(&token_file)),
        &published,
    );
    let api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("inline-token 401 is not refreshed");
    expect_api_error(&error, 401);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Bearer inline-token")
    );
    assert_eq!(shared.generation(), 1);
    assert!(published.lock().unwrap().is_empty());
    fixture.shutdown().await;

    // Basic auth also has precedence over token_file.
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("file-token");
    let accepted = Arc::new(Mutex::new("Bearer file-token".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        authorization_reply(accepted, deployment_json()),
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let shared = shared_with_observer(basic_config(fixture.addr, Some(&token_file)), &published);
    let api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);

    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("Basic 401 is not refreshed");
    expect_api_error(&error, 401);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Basic dXNlcjpwYXNz")
    );
    assert_eq!(shared.generation(), 1);
    assert!(published.lock().unwrap().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn refresh_failure_keeps_current_generation_and_recovery_refreshes() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        authorization_reply(accepted, deployment_json()),
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let shared = shared_with_observer(token_file_config(fixture.addr, &token_file), &published);
    let api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);

    token_file.remove();
    let error = api
        .get(RESOURCE_NAME)
        .await
        .expect_err("refresh failure is explicit");
    // The current generation is unchanged and no replay was sent.
    assert!(
        matches!(error, kube::Error::Auth(_)),
        "expected rebuild credential error: {error:?}"
    );
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(shared.generation(), 1);
    assert!(published.lock().unwrap().is_empty());

    token_file.write("token2");
    api.get(RESOURCE_NAME)
        .await
        .expect("repair allows a later refresh");
    assert_eq!(shared.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[2].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn resource_manager_operation_uses_the_shared_facade() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let accepted = Arc::new(Mutex::new("Bearer token1".to_string()));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        authorization_reply(Arc::clone(&accepted), deployment_json()),
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let shared = shared_with_observer(token_file_config(fixture.addr, &token_file), &published);
    let manager = KubernetesResourceManager::new(shared.client(), NAMESPACE);

    assert_eq!(
        manager
            .replica_status(FUNCTION)
            .await
            .expect("warm manager operation"),
        ReplicaStatus {
            desired_replicas: 4,
            ready_replicas: 2,
        }
    );
    assert_eq!(shared.generation(), 1);

    token_file.write("token2");
    *accepted.lock().unwrap() = "Bearer token2".to_string();
    assert_eq!(
        manager
            .replica_status(FUNCTION)
            .await
            .expect("manager operation replays once"),
        ReplicaStatus {
            desired_replicas: 4,
            ready_replicas: 2,
        }
    );
    assert_eq!(shared.generation(), 2);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[2].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn caller_cancellation_does_not_block_another_request() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Hold);
    fixture.set_method_reply("GET", SERVICE_PATH, Reply::Json(200, service_json()));
    let shared = shared(token_file_config(fixture.addr, &token_file));
    let deployment_api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);
    let service_api = Api::<Service>::namespaced(shared.client(), NAMESPACE);

    let cancelled = tokio::time::timeout(
        Duration::from_millis(100),
        deployment_api.get(RESOURCE_NAME),
    )
    .await;
    assert!(cancelled.is_err(), "the held request is cancelled");

    let service = tokio::time::timeout(Duration::from_secs(2), service_api.get(RESOURCE_NAME))
        .await
        .expect("a cancelled request does not block another call")
        .expect("the second request succeeds");
    assert_eq!(service.metadata.name.as_deref(), Some("fn-probe"));
    assert_eq!(shared.generation(), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn root_supplied_native_retry_policy_is_preserved() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(503));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let mut config = token_file_config(fixture.addr, &token_file);
    config.default_retry = true;
    let owner = shared(config);
    let api = Api::<Deployment>::namespaced(owner.client(), NAMESPACE);
    tokio::time::timeout(Duration::from_secs(3), api.get(RESOURCE_NAME))
        .await
        .unwrap()
        .expect("native503 retry is preserved");
    assert_eq!(fixture.requests().len(), 2);
    assert_eq!(
        owner.generation(),
        1,
        "native retry does not refresh credentials"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn root_pending_request_does_not_hold_client_ownership_lock() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Hold);
    fixture.set_method_reply("GET", SERVICE_PATH, Reply::Json(200, service_json()));
    let owner = shared(token_file_config(fixture.addr, &token_file));
    let held_api = Api::<Deployment>::namespaced(owner.client(), NAMESPACE);
    let service_api = Api::<Service>::namespaced(owner.client(), NAMESPACE);
    let mut held = Box::pin(held_api.get(RESOURCE_NAME));
    let received = async {
        while fixture.requests().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        result = &mut held => panic!("held request finished early: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(1), received) => { result.expect("first request reached fixture"); },
    }
    assert_eq!(fixture.requests().len(), 1);
    let second = tokio::time::timeout(Duration::from_secs(1), service_api.get(RESOURCE_NAME));
    tokio::select! {
        result = &mut held => panic!("held request finished before independent one: {result:?}"),
        result = second => { result.expect("HTTP must not hold ownership lock").expect("second request succeeds"); },
    }
    drop(held);
    fixture.shutdown().await;
}

#[tokio::test]
async fn root_nonreplayable_body_is_not_collected_or_retried() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let payload = json!({"synthetic": "streamed-body"});
    let bytes = payload.to_string().into_bytes();
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, payload));
    fixture.push("POST", POST_PATH, Reply::Status(401));
    let owner = shared(token_file_config(fixture.addr, &token_file));
    let client = owner.client();
    let response = client
        .send(
            hyper::Request::get(DEPLOYMENT_PATH)
                .body(kube::client::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        response.body().try_clone().is_none(),
        "exercise nonreplayable body"
    );
    let response = client
        .send(
            hyper::Request::post(POST_PATH)
                .header(hyper::header::CONTENT_LENGTH, bytes.len())
                .body(response.into_body())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), hyper::StatusCode::UNAUTHORIZED);
    assert_eq!(owner.generation(), 1);
    let requests = fixture.requests();
    assert_eq!(
        requests.len(),
        2,
        "GET source body then one POST, no replay"
    );
    assert_eq!(requests[1].body, bytes);
    fixture.shutdown().await;
}
