//! Private compact EndpointSlice observer tests against actual loopback HTTP.
//!
//! Explicit `Config::new` and the accepted shared client only: no kubeconfig,
//! environment, home, service-account or exec/OIDC discovery. Watch responses
//! are newline-delimited chunked streams; a held stream lets tests prove that
//! shutdown/drop closes the watch while the process and client remain alive.

#![allow(dead_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use kube::api::WatchParams;
use kube::runtime::watcher;
use kube::{Api, Config};
use serde_json::{Value, json};

use crate::kubernetes_client::{SharedTokenClient, WatchRegistrationError};
use crate::kubernetes_endpoints::{
    EndpointSliceObserver, SERVICE_NAME_LABEL, SliceEntry, project_slice,
};
use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};

const NAMESPACE: &str = "probe";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-probe";

type ChangedService = Arc<dyn Fn(&str) + Send + Sync>;
type Recorder = (Arc<Mutex<Vec<String>>>, ChangedService);

static NEXT_TOKEN_FILE: AtomicU64 = AtomicU64::new(0);

struct TokenFile {
    path: PathBuf,
}

impl TokenFile {
    fn new(token: &str) -> Self {
        let id = NEXT_TOKEN_FILE.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-endpointslice-token-{}-{id}",
            std::process::id()
        ));
        std::fs::write(&path, token).expect("write synthetic token file");
        Self { path }
    }

    fn write(&self, token: &str) {
        std::fs::write(&self.path, token).expect("rewrite synthetic token file");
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
    // Watch streams are held open by the fixture.
    config.read_timeout = None;
    config.default_retry = false;
    config.accept_invalid_certs = false;
    config
}

fn token_file_config(addr: SocketAddr, token_file: &TokenFile) -> Config {
    let mut config = base_config(addr);
    config.auth_info.token_file = Some(token_file.path().to_string_lossy().into_owned());
    config
}

fn shared(config: Config) -> SharedTokenClient {
    // Use the explicit observer-enabled facade so watch responses pass through
    // the shared watch-only EOF pacing adapter. `from_config` retains its
    // static-auth native bypass and is not the watched path.
    SharedTokenClient::for_watch(config).expect("explicit paced shared client")
}

fn management(config: Config) -> SharedTokenClient {
    SharedTokenClient::for_management(config).expect("explicit management client")
}

fn recorder() -> Recorder {
    let changes = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&changes);
    let callback: Arc<dyn Fn(&str) + Send + Sync> = Arc::new(move |service: &str| {
        sink.lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(service.to_string());
    });
    (changes, callback)
}

fn change_count(changes: &Arc<Mutex<Vec<String>>>, service: &str) -> usize {
    changes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .filter(|name| name.as_str() == service)
        .count()
}

fn has_change(changes: &Arc<Mutex<Vec<String>>>, service: &str) -> bool {
    change_count(changes, service) > 0
}

fn clear_changes(changes: &Arc<Mutex<Vec<String>>>) {
    changes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
}

fn watch_request_count(fixture: &Fixture) -> usize {
    fixture
        .requests()
        .iter()
        .filter(|request| request.target.contains("watch=true"))
        .count()
}

fn list_request_count(fixture: &Fixture) -> usize {
    fixture
        .requests()
        .iter()
        .filter(|request| {
            request.target.contains("endpointslices") && !request.target.contains("watch=true")
        })
        .count()
}

async fn wait_until<F: FnMut() -> bool>(timeout: Duration, mut predicate: F) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if predicate() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition not met within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_watch_requests(fixture: &Fixture, expected: usize) {
    wait_until(Duration::from_secs(2), || {
        watch_request_count(fixture) >= expected
    })
    .await;
}

async fn wait_for_request_count(fixture: &Fixture, expected: usize) {
    wait_until(Duration::from_secs(2), || {
        fixture.requests().len() >= expected
    })
    .await;
}

fn endpoint(addresses: &[&str], ready: Option<bool>, terminating: Option<bool>) -> Value {
    let mut conditions = serde_json::Map::new();
    if let Some(ready) = ready {
        conditions.insert("ready".to_string(), json!(ready));
    }
    if let Some(terminating) = terminating {
        conditions.insert("terminating".to_string(), json!(terminating));
    }
    json!({"addresses": addresses, "conditions": conditions})
}

fn endpoint_with_conditions(addresses: &[&str], conditions: Value) -> Value {
    json!({"addresses": addresses, "conditions": conditions})
}

fn endpoint_no_conditions(addresses: &[&str]) -> Value {
    json!({"addresses": addresses})
}

fn slice_json(
    name: &str,
    service: Option<&str>,
    address_type: &str,
    endpoints: Vec<Value>,
) -> Value {
    slice_json_in(NAMESPACE, name, service, address_type, endpoints)
}

fn slice_json_in(
    namespace: &str,
    name: &str,
    service: Option<&str>,
    address_type: &str,
    endpoints: Vec<Value>,
) -> Value {
    let mut labels = serde_json::Map::new();
    if let Some(service) = service {
        labels.insert(SERVICE_NAME_LABEL.to_string(), json!(service));
    }
    json!({
        "apiVersion": "discovery.k8s.io/v1",
        "kind": "EndpointSlice",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": labels,
            "resourceVersion": "1",
            "annotations": {"nanofaas-test-annotation": "must-not-be-retained"}
        },
        "addressType": address_type,
        "endpoints": endpoints,
        "ports": [{"name": "ignored", "port": 9999, "protocol": "TCP"}]
    })
}

fn list_json(items: Vec<Value>, resource_version: &str, continue_token: Option<&str>) -> Value {
    let mut metadata = json!({"resourceVersion": resource_version});
    if let Some(continue_token) = continue_token {
        metadata["continue"] = json!(continue_token);
    }
    json!({
        "apiVersion": "discovery.k8s.io/v1",
        "kind": "EndpointSliceList",
        "metadata": metadata,
        "items": items
    })
}

fn watch_event(kind: &str, object: Value) -> Value {
    json!({"type": kind, "object": object})
}

fn bookmark_event(resource_version: &str) -> Value {
    json!({
        "type": "BOOKMARK",
        "object": {
            "apiVersion": "discovery.k8s.io/v1",
            "kind": "EndpointSlice",
            "metadata": {"resourceVersion": resource_version}
        }
    })
}

fn list_needle(namespace: &str) -> String {
    format!("namespaces/{namespace}/endpointslices?&labelSelector")
}

fn watch_needle(namespace: &str) -> String {
    format!("namespaces/{namespace}/endpointslices?&watch=true")
}

fn error_event(code: u16, reason: &str) -> Value {
    json!({
        "type": "ERROR",
        "object": {
            "kind": "Status",
            "apiVersion": "v1",
            "status": "Failure",
            "reason": reason,
            "message": format!("synthetic watch error {code}"),
            "code": code
        }
    })
}

fn list_reply(items: Vec<Value>, resource_version: &str, continue_token: Option<&str>) -> Reply {
    Reply::Json(200, list_json(items, resource_version, continue_token))
}

fn watch_reply(events: Vec<Value>, hold: Option<Arc<AtomicUsize>>) -> Reply {
    Reply::Watch { events, hold }
}

fn deployment_json() -> Value {
    json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "fn-probe", "namespace": "probe", "generation": 1},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": {"function": "probe"}},
            "template": {
                "metadata": {"labels": {"function": "probe"}},
                "spec": {"containers": [{"name": "function", "image": "img"}]}
            }
        },
        "status": {"readyReplicas": 1, "observedGeneration": 1}
    })
}

fn typed_slice(value: Value) -> EndpointSlice {
    serde_json::from_value(value).expect("EndpointSlice fixture")
}

async fn start_observer_in(
    shared: &SharedTokenClient,
    namespace: &str,
    callback: ChangedService,
) -> EndpointSliceObserver {
    tokio::time::timeout(
        Duration::from_secs(2),
        EndpointSliceObserver::start(shared, namespace.to_string(), callback),
    )
    .await
    .expect("observer start deadline")
    .expect("observer starts after complete initial list")
}

async fn start_observer(
    shared: &SharedTokenClient,
    callback: ChangedService,
) -> EndpointSliceObserver {
    start_observer_in(shared, NAMESPACE, callback).await
}

#[test]
fn projection_filters_ready_and_terminating_and_ignores_serving() {
    let slice = typed_slice(slice_json(
        "s1",
        Some("svc"),
        "IPv4",
        vec![
            endpoint(&["10.0.0.2"], Some(true), None),
            endpoint(&["10.0.0.1"], None, None),
            endpoint(&["10.0.0.3"], Some(false), None),
            endpoint(&["10.0.0.4"], Some(true), Some(true)),
            endpoint(&["10.0.0.5"], Some(true), Some(false)),
            endpoint(&["10.0.0.6"], None, Some(true)),
            endpoint_no_conditions(&["10.0.0.7"]),
            endpoint_with_conditions(&["10.0.0.8"], json!({"serving": false, "ready": true})),
            endpoint_with_conditions(&["10.0.0.9"], json!({"serving": true, "ready": true})),
        ],
    ));

    let (key, entry) = project_slice(&slice, NAMESPACE).expect("named slice");
    assert_eq!(key, ("probe".to_string(), "s1".to_string()));
    assert_eq!(entry.service.as_deref(), Some("svc"));
    assert_eq!(
        entry.ready_backends,
        vec![
            "http://10.0.0.1:8080".to_string(),
            "http://10.0.0.2:8080".to_string(),
            "http://10.0.0.5:8080".to_string(),
            "http://10.0.0.7:8080".to_string(),
            "http://10.0.0.8:8080".to_string(),
            "http://10.0.0.9:8080".to_string(),
        ]
    );
    // The compact entry carries no annotations/full object.
    assert!(!format!("{entry:?}").contains("must-not-be-retained"));
}

#[test]
fn projection_brackets_only_exact_ipv6_and_ignores_ports() {
    let ipv6 = typed_slice(slice_json(
        "s1",
        Some("svc"),
        "IPv6",
        vec![endpoint(&["fd00::5"], None, None)],
    ));
    assert_eq!(
        project_slice(&ipv6, NAMESPACE).expect("named slice").1,
        SliceEntry {
            service: Some("svc".to_string()),
            ready_backends: vec!["http://[fd00::5]:8080".to_string()],
        }
    );

    let ipv4 = typed_slice(slice_json(
        "s2",
        Some("svc"),
        "IPv4",
        vec![endpoint(&["fd00::5"], None, None)],
    ));
    assert_eq!(
        project_slice(&ipv4, NAMESPACE).expect("named slice").1,
        SliceEntry {
            service: Some("svc".to_string()),
            ready_backends: vec!["http://fd00::5:8080".to_string()],
        }
    );

    let fqdn = typed_slice(slice_json(
        "s3",
        Some("svc"),
        "FQDN",
        vec![endpoint(&["function.example"], None, None)],
    ));
    assert_eq!(
        project_slice(&fqdn, NAMESPACE).expect("named slice").1,
        SliceEntry {
            service: Some("svc".to_string()),
            ready_backends: vec!["http://function.example:8080".to_string()],
        }
    );
}

#[test]
fn projection_deduplicates_and_sorts_addresses_per_slice() {
    let slice = typed_slice(slice_json(
        "s1",
        Some("svc"),
        "IPv4",
        vec![
            endpoint(&["10.0.0.2", "10.0.0.1"], Some(true), None),
            endpoint(&["10.0.0.1"], Some(true), None),
        ],
    ));
    assert_eq!(
        project_slice(&slice, NAMESPACE)
            .expect("named slice")
            .1
            .ready_backends,
        vec![
            "http://10.0.0.1:8080".to_string(),
            "http://10.0.0.2:8080".to_string(),
        ]
    );
}

#[test]
fn unnamed_slice_cannot_form_informer_identity() {
    let mut value = slice_json("s1", Some("svc"), "IPv4", vec![]);
    value["metadata"].as_object_mut().unwrap().remove("name");
    let slice = typed_slice(value);
    assert!(project_slice(&slice, NAMESPACE).is_none());
}

#[tokio::test]
async fn paginated_initial_list_publishes_complete_sorted_union() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.2", "10.0.0.1"], None, None)],
            )],
            "1",
            Some("next-page"),
        ),
    );
    fixture.push_contains(
        "GET",
        "continue=",
        list_reply(
            vec![
                slice_json(
                    "slice-b",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.1"], Some(true), None)],
                ),
                slice_json(
                    "svc-extra-slice",
                    Some("svc-extra"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.3"], Some(true), None)],
                ),
            ],
            "2",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    assert_eq!(
        observer.ready_backends("svc"),
        vec![
            "http://10.0.0.1:8080".to_string(),
            "http://10.0.0.2:8080".to_string(),
        ]
    );
    assert!(has_change(&changes, "svc"));
    assert_eq!(
        observer.ready_backends("svc-extra"),
        vec!["http://10.0.0.3:8080"]
    );

    let requests = fixture.requests();
    let lists: Vec<_> = requests
        .iter()
        .filter(|request| {
            request.target.contains("endpointslices") && !request.target.contains("watch=true")
        })
        .collect();
    assert_eq!(lists.len(), 2, "{requests:#?}");
    assert!(
        lists[0]
            .target
            .contains("labelSelector=kubernetes.io%2Fservice-name"),
        "existence selector on list: {}",
        lists[0].target
    );
    assert!(lists[0].target.contains("limit=500"), "{}", lists[0].target);
    assert!(
        lists[1].target.contains("continue=next-page"),
        "{}",
        lists[1].target
    );

    wait_for_watch_requests(&fixture, 1).await;
    let watch = fixture
        .requests()
        .into_iter()
        .find(|request| request.target.contains("watch=true"))
        .expect("watch request");
    assert!(
        watch
            .target
            .contains("labelSelector=kubernetes.io%2Fservice-name"),
        "existence selector on watch: {}",
        watch.target
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn start_waits_for_the_complete_initial_list_before_readiness() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            Some("next-page"),
        ),
    );
    fixture.push_contains("GET", "continue=", Reply::Hold);

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let mut start = Box::pin(EndpointSliceObserver::start(
        &shared,
        NAMESPACE.to_string(),
        callback,
    ));

    tokio::select! {
        _ = &mut start => panic!("start returned before the initial list completed"),
        _ = tokio::time::sleep(Duration::from_millis(150)) => {}
    }

    let requests = fixture.requests();
    assert_eq!(
        requests.len(),
        2,
        "first page plus held second page: {requests:#?}"
    );
    assert!(
        requests[1].target.contains("continue=next-page"),
        "{}",
        requests[1].target
    );

    fixture.shutdown().await;
    let result = tokio::time::timeout(Duration::from_secs(2), start)
        .await
        .expect("start resolves after the fixture closes");
    assert!(
        result.is_err(),
        "startup must fail without a complete initial list"
    );
}

#[tokio::test]
async fn startup_forbidden_fails_without_a_worker_or_readiness() {
    let fixture = Fixture::start().await;
    fixture.push_contains("GET", "limit=500", Reply::Status(403));
    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();

    let result = tokio::time::timeout(
        Duration::from_secs(2),
        EndpointSliceObserver::start(&shared, NAMESPACE.to_string(), callback),
    )
    .await
    .expect("startup failure deadline");
    match result {
        Err(watcher::Error::InitialListFailed(kube::Error::Api(status))) => {
            assert_eq!(status.code, 403);
        }
        Ok(_) => panic!("startup unexpectedly succeeded"),
        Err(error) => panic!("unexpected startup error: {error}"),
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        fixture.requests().len(),
        1,
        "no worker or watch request remains after startup failure"
    );
    assert_eq!(shared.watch_registration_count(), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn apply_updates_the_store_and_reports_the_service() {
    let fixture = Fixture::start().await;
    fixture.push_contains("GET", "limit=500", list_reply(vec![], "1", None));
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "ADDED",
                slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.1"], None, None)],
                ),
            )],
            Some(Arc::clone(&close)),
        ),
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    assert!(observer.ready_backends("svc").is_empty());

    wait_until(Duration::from_secs(2), || {
        observer.ready_backends("svc") == vec!["http://10.0.0.1:8080".to_string()]
    })
    .await;
    wait_until(Duration::from_secs(2), || has_change(&changes, "svc")).await;

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn update_replaces_the_ready_backends() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                ),
            )],
            Some(Arc::clone(&close)),
        ),
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(2), || {
        observer.ready_backends("svc") == vec!["http://10.0.0.2:8080".to_string()]
    })
    .await;
    assert!(
        !observer
            .ready_backends("svc")
            .contains(&"http://10.0.0.1:8080".to_string())
    );
    wait_until(Duration::from_secs(2), || has_change(&changes, "svc")).await;

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn delete_of_the_last_slice_leaves_no_backends() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "DELETED",
                slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.1"], None, None)],
                ),
            )],
            Some(Arc::clone(&close)),
        ),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    assert_eq!(
        observer.ready_backends("svc"),
        vec!["http://10.0.0.1:8080".to_string()]
    );

    wait_until(Duration::from_secs(2), || {
        observer.ready_backends("svc").is_empty()
    })
    .await;

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn delete_reports_the_deleted_objects_service_label() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("old-service"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "DELETED",
                slice_json(
                    "slice-a",
                    Some("new-service"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.1"], None, None)],
                ),
            )],
            Some(Arc::clone(&close)),
        ),
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(2), || {
        has_change(&changes, "new-service") && observer.ready_backends("old-service").is_empty()
    })
    .await;

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn service_label_change_notifies_old_then_new() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("old-service"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Gate::new(2));
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    Some("new-service"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                ),
            ),
            gate: Arc::clone(&gate),
            hold: Some(Arc::clone(&close)),
        },
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(2), || {
        change_count(&changes, "old-service") == 1
    })
    .await;
    clear_changes(&changes);
    // Release the event only after the initial-list callback is recorded.
    gate.arrive_and_wait().await;
    wait_until(Duration::from_secs(2), || {
        change_count(&changes, "old-service") == 1
            && has_change(&changes, "new-service")
            && observer.ready_backends("new-service") == vec!["http://10.0.0.2:8080".to_string()]
    })
    .await;
    assert_eq!(
        changes.lock().unwrap().as_slice(),
        ["old-service", "new-service"],
        "D25 notifies the old service before the new one"
    );
    assert!(
        observer.ready_backends("old-service").is_empty(),
        "the compact store follows the incoming label"
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn same_service_update_notifies_once() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("service-a"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Gate::new(2));
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    Some("service-a"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                ),
            ),
            gate: Arc::clone(&gate),
            hold: Some(Arc::clone(&close)),
        },
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_until(Duration::from_secs(2), || {
        change_count(&changes, "service-a") == 1
    })
    .await;
    clear_changes(&changes);
    // Release the event only after the initial-list callback is recorded.
    gate.arrive_and_wait().await;
    wait_until(Duration::from_secs(2), || {
        change_count(&changes, "service-a") == 1
            && observer.ready_backends("service-a") == vec!["http://10.0.0.2:8080".to_string()]
    })
    .await;
    assert_eq!(
        changes.lock().unwrap().as_slice(),
        ["service-a"],
        "a same-service update must not duplicate the callback"
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn label_removal_notifies_only_the_old_service() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("old-service"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Gate::new(2));
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    None,
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                ),
            ),
            gate: Arc::clone(&gate),
            hold: Some(Arc::clone(&close)),
        },
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_until(Duration::from_secs(2), || {
        change_count(&changes, "old-service") == 1
    })
    .await;
    clear_changes(&changes);
    // Release the event only after the initial-list callback is recorded.
    gate.arrive_and_wait().await;
    wait_until(Duration::from_secs(2), || {
        change_count(&changes, "old-service") == 1
            && observer.ready_backends("old-service").is_empty()
    })
    .await;
    assert_eq!(changes.lock().unwrap().as_slice(), ["old-service"]);

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn label_insertion_notifies_only_the_new_service() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                None,
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    Some("new-service"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                ),
            )],
            Some(Arc::clone(&close)),
        ),
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_until(Duration::from_secs(2), || {
        observer.ready_backends("new-service") == vec!["http://10.0.0.2:8080".to_string()]
    })
    .await;
    assert_eq!(changes.lock().unwrap().as_slice(), ["new-service"]);

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn gone_watch_error_relists_and_replaces_omitted_slices() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-b",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.9"], None, None)],
            )],
            "2",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![
                watch_event(
                    "MODIFIED",
                    slice_json(
                        "slice-a",
                        Some("svc"),
                        "IPv4",
                        vec![endpoint(&["10.0.0.2"], None, None)],
                    ),
                ),
                error_event(410, "Gone"),
            ],
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(5), || {
        observer.ready_backends("svc") == vec!["http://10.0.0.9:8080".to_string()]
    })
    .await;
    assert_eq!(list_request_count(&fixture), 2, "initial list plus relist");
    wait_for_watch_requests(&fixture, 2).await;
    assert!(
        watch_request_count(&fixture) >= 2,
        "watch reopened after the 410 relist"
    );
    assert!(has_change(&changes, "svc"));

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn closed_watch_stream_with_a_message_reconnects_without_relist() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                ),
            )],
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.3"], None, None)],
                ),
            )],
            Some(Arc::clone(&close)),
        ),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(2), || {
        observer.ready_backends("svc") == vec!["http://10.0.0.3:8080".to_string()]
    })
    .await;
    assert_eq!(
        list_request_count(&fixture),
        1,
        "a watch with a message must not relist"
    );
    wait_for_watch_requests(&fixture, 2).await;
    let watch2 = fixture
        .requests()
        .into_iter()
        .filter(|request| request.target.contains("watch=true"))
        .nth(1)
        .expect("second watch");
    assert!(
        watch2.target.contains("resourceVersion=1"),
        "message close keeps the current version: {}",
        watch2.target
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn clean_eof_then_in_band_forbidden_recovers_on_the_same_observer() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let mut intermediate = slice_json(
        "slice-a",
        Some("svc"),
        "IPv4",
        vec![endpoint(&["10.0.0.2"], None, None)],
    );
    intermediate["metadata"]["resourceVersion"] = json!("2");
    fixture.push_contains(
        "GET",
        "watch=true",
        watch_reply(vec![watch_event("MODIFIED", intermediate)], None),
    );
    fixture.push_contains(
        "GET",
        "watch=true",
        watch_reply(vec![error_event(403, "Forbidden")], None),
    );
    let close = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Gate::new(2));
    let mut recovered = slice_json(
        "slice-a",
        Some("svc"),
        "IPv4",
        vec![endpoint(&["10.0.0.3"], None, None)],
    );
    recovered["metadata"]["resourceVersion"] = json!("3");
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event("MODIFIED", recovered),
            gate: Arc::clone(&gate),
            hold: Some(Arc::clone(&close)),
        },
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(5), || {
        watch_request_count(&fixture) >= 3
    })
    .await;
    assert_eq!(observer.ready_backends("svc"), ["http://10.0.0.2:8080"]);
    assert_eq!(changes.lock().unwrap().as_slice(), ["svc", "svc"]);

    tokio::time::timeout(Duration::from_secs(2), gate.arrive_and_wait())
        .await
        .expect("third watch sent its headers");
    wait_until(Duration::from_secs(2), || {
        change_count(&changes, "svc") >= 3
    })
    .await;
    assert_eq!(observer.ready_backends("svc"), ["http://10.0.0.3:8080"]);
    assert_eq!(changes.lock().unwrap().as_slice(), ["svc", "svc", "svc"]);

    assert_eq!(list_request_count(&fixture), 1);
    let versions: Vec<_> = fixture
        .requests()
        .into_iter()
        .filter(|request| request.target.contains("watch=true"))
        .map(|request| {
            request
                .target
                .split(['?', '&'])
                .find_map(|query| query.strip_prefix("resourceVersion="))
                .expect("watch specifies its starting version")
                .to_owned()
        })
        .collect();
    assert_eq!(versions, ["1", "2", "2"]);

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_client_401_refresh_then_lifecycle() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    fixture.set_contains(
        "GET",
        "limit=500",
        Reply::Authorization {
            accepted: Arc::clone(&accepted),
            authorized: Box::new(list_reply(
                vec![slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.1"], None, None)],
                )],
                "1",
                None,
            )),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                ),
            )],
            Some(Arc::clone(&close)),
        ),
    );

    let shared = management(token_file_config(fixture.addr, &token_file));
    // The native client cached token1; the facade rereads the file on 401.
    token_file.write("token2");

    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    assert_eq!(shared.generation(), 2, "one coalesced refresh generation");

    let requests = fixture.requests();
    let lists: Vec<_> = requests
        .iter()
        .filter(|request| {
            request.target.contains("endpointslices") && !request.target.contains("watch=true")
        })
        .collect();
    assert_eq!(lists.len(), 2, "{requests:#?}");
    assert_eq!(lists[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(lists[1].authorization.as_deref(), Some("Bearer token2"));

    wait_until(Duration::from_secs(2), || {
        observer.ready_backends("svc") == vec!["http://10.0.0.2:8080".to_string()]
    })
    .await;

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn thirty_second_resync_reports_local_services_without_another_list() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_until(Duration::from_secs(2), || has_change(&changes, "svc")).await;
    clear_changes(&changes);
    let lists_before = list_request_count(&fixture);

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::resume();

    wait_until(Duration::from_secs(2), || has_change(&changes, "svc")).await;
    assert_eq!(
        list_request_count(&fixture),
        lists_before,
        "resync must not issue another API list"
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn explicit_shutdown_closes_watch_while_client_remains_alive() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_for_watch_requests(&fixture, 1).await;

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;

    let deployment_api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);
    let deployment = tokio::time::timeout(Duration::from_secs(2), deployment_api.get("fn-probe"))
        .await
        .expect("client request deadline")
        .expect("another client request remains alive after observer shutdown");
    assert_eq!(deployment.metadata.name.as_deref(), Some("fn-probe"));

    fixture.shutdown().await;
}

#[tokio::test]
async fn non_cancelled_watch_is_the_negative_control_for_eof_detection() {
    let fixture = Fixture::start().await;
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let api: Api<EndpointSlice> = Api::namespaced(shared.client(), NAMESPACE);
    let stream = api
        .watch(&WatchParams::default(), "1")
        .await
        .expect("raw watch starts");
    wait_for_watch_requests(&fixture, 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        close.load(Ordering::SeqCst),
        0,
        "a deliberately non-cancelled watch must not report EOF"
    );

    drop(stream);
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn drop_cancels_the_worker_and_closes_the_watch() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_for_watch_requests(&fixture, 1).await;
    let watches = watch_request_count(&fixture);

    drop(observer);
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        watch_request_count(&fixture),
        watches,
        "Drop must not reopen the watch"
    );

    fixture.shutdown().await;
}

#[tokio::test]
async fn startup_cancellation_before_initdone_releases_worker_and_stream() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            Some("next-page"),
        ),
    );
    let closed = Arc::new(AtomicUsize::new(0));
    fixture.push_contains(
        "GET",
        "continue=",
        Reply::HoldWithCounter(Arc::clone(&closed)),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let mut start = Box::pin(EndpointSliceObserver::start(
        &shared,
        NAMESPACE.to_string(),
        callback,
    ));

    tokio::select! {
        _ = &mut start => panic!("start completed before cancellation"),
        _ = wait_for_request_count(&fixture, 2) => {}
    }

    drop(start);
    wait_until(Duration::from_secs(2), || {
        closed.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        fixture.requests().len(),
        2,
        "start cancellation must release the worker and its list stream"
    );
    assert_eq!(shared.watch_registration_count(), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn shutdown_future_cancellation_after_entering_join_aborts_the_worker() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_for_watch_requests(&fixture, 1).await;
    let watches = watch_request_count(&fixture);

    // Poll the shutdown future once so it enters the worker join, then cancel
    // it while the join is pending. The handle remains owned by `self`, so
    // Drop aborts rather than detaching it.
    let mut shutdown = Box::pin(observer.shutdown());
    assert!(
        futures_util::poll!(&mut shutdown).is_pending(),
        "the join must still be pending after the first poll"
    );
    drop(shutdown);

    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        watch_request_count(&fixture),
        watches,
        "a cancelled shutdown must still abort the worker, not detach it"
    );

    // The shared client stays alive and usable after the cancelled shutdown.
    let deployment_api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);
    let deployment = tokio::time::timeout(Duration::from_secs(2), deployment_api.get("fn-probe"))
        .await
        .expect("client request deadline")
        .expect("client remains usable after cancelled shutdown");
    assert_eq!(deployment.metadata.name.as_deref(), Some("fn-probe"));

    fixture.shutdown().await;
}

#[tokio::test]
async fn successful_watch_eof_with_a_message_is_paced_without_relist() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "watch=true",
        watch_reply(
            vec![watch_event(
                "MODIFIED",
                slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                ),
            )],
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(3), || {
        watch_request_count(&fixture) >= 2
    })
    .await;
    let requests = fixture.requests();
    let watches: Vec<_> = requests
        .iter()
        .filter(|request| request.target.contains("watch=true"))
        .collect();
    assert!(
        watches.len() >= 2,
        "the watcher reopened after the paced clean EOF"
    );
    let gap = watches[1].received_at - watches[0].received_at;
    assert!(
        gap >= Duration::from_millis(900),
        "shared facade must pace a clean watch EOF by the 1 s reconnect base: {gap:?}"
    );
    assert_eq!(
        list_request_count(&fixture),
        1,
        "a message-bearing watch close must not relist"
    );
    assert_eq!(
        observer.ready_backends("svc"),
        vec!["http://10.0.0.2:8080".to_string()]
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn ordinary_list_is_not_delayed_by_watch_pacing() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let started = tokio::time::Instant::now();
    let observer = start_observer(&shared, callback).await;
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "ordinary list/management bodies must not get the watch EOF delay"
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn shutdown_during_clean_eof_pacing_prevents_reopen() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.set_contains("GET", "watch=true", watch_reply(vec![], None));

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_for_watch_requests(&fixture, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    observer.shutdown().await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        watch_request_count(&fixture),
        1,
        "shutdown must cancel the paced clean EOF and prevent reopening"
    );

    fixture.shutdown().await;
}

#[tokio::test]
async fn cancellation_during_reconnect_delay_prevents_reopening() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "watch=true",
        watch_reply(vec![error_event(403, "Forbidden")], None),
    );
    let second_watch = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "watch=true",
        watch_reply(vec![], Some(Arc::clone(&second_watch))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_for_watch_requests(&fixture, 1).await;
    // Let the client process the ERROR event and enter the bounded backoff.
    tokio::time::sleep(Duration::from_millis(100)).await;

    observer.shutdown().await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        watch_request_count(&fixture),
        1,
        "cancellation during the reconnect delay must not reopen the watch"
    );
    assert_eq!(
        second_watch.load(Ordering::SeqCst),
        0,
        "the reconnect watch was never opened"
    );

    fixture.shutdown().await;
}

#[tokio::test]
async fn fast_empty_watch_relists_with_new_version_and_backend() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-b",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.2"], None, None)],
            )],
            "2",
            None,
        ),
    );
    fixture.push_contains("GET", "resourceVersion=1", watch_reply(vec![], None));
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "resourceVersion=2",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    assert_eq!(
        observer.ready_backends("svc"),
        vec!["http://10.0.0.1:8080".to_string()]
    );

    wait_until(Duration::from_secs(5), || {
        observer.ready_backends("svc") == vec!["http://10.0.0.2:8080".to_string()]
    })
    .await;
    assert_eq!(list_request_count(&fixture), 2, "fast empty watch relists");
    wait_for_watch_requests(&fixture, 2).await;
    let watches: Vec<_> = fixture
        .requests()
        .into_iter()
        .filter(|request| request.target.contains("watch=true"))
        .collect();
    assert!(
        watches[0].target.contains("resourceVersion=1"),
        "{}",
        watches[0].target
    );
    assert!(
        watches[1].target.contains("resourceVersion=2"),
        "{}",
        watches[1].target
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    assert_eq!(shared.watch_registration_count(), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn fast_empty_relist_keeps_old_view_until_init_done() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let gate = Arc::new(Gate::new(2));
    fixture.push_contains(
        "GET",
        "limit=500",
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(list_reply(
                vec![slice_json(
                    "slice-b",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&["10.0.0.2"], None, None)],
                )],
                "2",
                None,
            )),
        },
    );
    fixture.push_contains("GET", "resourceVersion=1", watch_reply(vec![], None));
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "resourceVersion=2",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    assert_eq!(
        observer.ready_backends("svc"),
        vec!["http://10.0.0.1:8080".to_string()]
    );

    wait_until(Duration::from_secs(5), || list_request_count(&fixture) >= 2).await;
    assert_eq!(
        observer.ready_backends("svc"),
        vec!["http://10.0.0.1:8080".to_string()],
        "old complete view stays until the relist InitDone"
    );

    gate.arrive_and_wait().await;
    wait_until(Duration::from_secs(5), || {
        observer.ready_backends("svc") == vec!["http://10.0.0.2:8080".to_string()]
    })
    .await;

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn slow_empty_watch_reconnects_without_relist() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "resourceVersion=1",
        Reply::WatchDelayed {
            events: vec![],
            delay: Duration::from_millis(2_200),
            hold: None,
        },
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "resourceVersion=1",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(6), || {
        watch_request_count(&fixture) >= 2
    })
    .await;
    assert_eq!(
        list_request_count(&fixture),
        1,
        "slow empty close must not relist"
    );
    let watch2 = fixture
        .requests()
        .into_iter()
        .filter(|request| request.target.contains("watch=true"))
        .nth(1)
        .expect("second watch");
    assert!(
        watch2.target.contains("resourceVersion=1"),
        "slow empty close keeps the current version: {}",
        watch2.target
    );
    assert_eq!(
        observer.ready_backends("svc"),
        vec!["http://10.0.0.1:8080".to_string()]
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn bookmark_message_does_not_trigger_fast_empty_relist() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "resourceVersion=1",
        watch_reply(vec![bookmark_event("1")], None),
    );
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "resourceVersion=1",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(3), || {
        watch_request_count(&fixture) >= 2
    })
    .await;
    assert_eq!(
        list_request_count(&fixture),
        1,
        "a bookmark delimiter must not trigger relist"
    );
    let watch2 = fixture
        .requests()
        .into_iter()
        .filter(|request| request.target.contains("watch=true"))
        .nth(1)
        .expect("second watch");
    assert!(
        watch2.target.contains("resourceVersion=1"),
        "bookmark close keeps the current version: {}",
        watch2.target
    );
    assert_eq!(
        observer.ready_backends("svc"),
        vec!["http://10.0.0.1:8080".to_string()]
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn consecutive_fast_empty_cycles_are_bounded() {
    let fixture = Fixture::start().await;
    for (version, address) in [("1", "10.0.0.1"), ("2", "10.0.0.2"), ("3", "10.0.0.3")] {
        fixture.push_contains(
            "GET",
            "limit=500",
            list_reply(
                vec![slice_json(
                    "slice-a",
                    Some("svc"),
                    "IPv4",
                    vec![endpoint(&[address], None, None)],
                )],
                version,
                None,
            ),
        );
    }
    fixture.push_contains("GET", "resourceVersion=1", watch_reply(vec![], None));
    fixture.push_contains("GET", "resourceVersion=2", watch_reply(vec![], None));
    let close = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        "resourceVersion=3",
        watch_reply(vec![], Some(Arc::clone(&close))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;

    wait_until(Duration::from_secs(8), || {
        list_request_count(&fixture) == 3 && watch_request_count(&fixture) == 3
    })
    .await;
    let requests = fixture.requests();
    let lists: Vec<_> = requests
        .iter()
        .filter(|request| {
            request.target.contains("endpointslices") && !request.target.contains("watch=true")
        })
        .collect();
    let watches: Vec<_> = requests
        .iter()
        .filter(|request| request.target.contains("watch=true"))
        .collect();
    assert_eq!(lists.len(), 3);
    assert_eq!(watches.len(), 3);
    for pair in lists.windows(2) {
        assert!(
            pair[1].received_at - pair[0].received_at >= Duration::from_millis(900),
            "consecutive relists must be paced by the owned reconnect delay"
        );
    }
    for pair in watches.windows(2) {
        assert!(
            pair[1].received_at - pair[0].received_at >= Duration::from_millis(900),
            "consecutive fast-empty watches must be paced"
        );
    }

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        list_request_count(&fixture),
        3,
        "request count stays bounded"
    );
    assert_eq!(
        watch_request_count(&fixture),
        3,
        "watch count stays bounded"
    );

    observer.shutdown().await;
    wait_until(Duration::from_secs(2), || close.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn shutdown_during_fast_empty_recovery_delay_prevents_relist() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-a",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        "limit=500",
        list_reply(
            vec![slice_json(
                "slice-b",
                Some("svc"),
                "IPv4",
                vec![endpoint(&["10.0.0.2"], None, None)],
            )],
            "2",
            None,
        ),
    );
    fixture.push_contains("GET", "resourceVersion=1", watch_reply(vec![], None));
    fixture.set_contains("GET", "resourceVersion=2", watch_reply(vec![], None));
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));

    let shared = shared(base_config(fixture.addr));
    let (_changes, callback) = recorder();
    let observer = start_observer(&shared, callback).await;
    wait_for_watch_requests(&fixture, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    observer.shutdown().await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        list_request_count(&fixture),
        1,
        "cancellation during recovery delay prevents relist"
    );
    assert_eq!(
        watch_request_count(&fixture),
        1,
        "cancellation during recovery delay prevents reopening"
    );
    assert_eq!(shared.watch_registration_count(), 0);

    let deployment_api = Api::<Deployment>::namespaced(shared.client(), NAMESPACE);
    let deployment = tokio::time::timeout(Duration::from_secs(2), deployment_api.get("fn-probe"))
        .await
        .expect("client request deadline")
        .expect("client remains alive after recovery cancellation");
    assert_eq!(deployment.metadata.name.as_deref(), Some("fn-probe"));

    fixture.shutdown().await;
}

#[tokio::test]
async fn namespace_recovery_is_isolated_on_a_shared_client() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        &list_needle("probe-a"),
        list_reply(
            vec![slice_json_in(
                "probe-a",
                "slice-a",
                Some("svc-a"),
                "IPv4",
                vec![endpoint(&["10.0.0.1"], None, None)],
            )],
            "1",
            None,
        ),
    );
    fixture.push_contains(
        "GET",
        &list_needle("probe-a"),
        list_reply(
            vec![slice_json_in(
                "probe-a",
                "slice-a",
                Some("svc-a"),
                "IPv4",
                vec![endpoint(&["10.0.0.2"], None, None)],
            )],
            "2",
            None,
        ),
    );
    fixture.push_contains("GET", &watch_needle("probe-a"), watch_reply(vec![], None));
    let close_a = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        &watch_needle("probe-a"),
        watch_reply(vec![], Some(Arc::clone(&close_a))),
    );
    fixture.push_contains(
        "GET",
        &list_needle("probe-b"),
        list_reply(
            vec![slice_json_in(
                "probe-b",
                "slice-b",
                Some("svc-b"),
                "IPv4",
                vec![endpoint(&["10.0.0.9"], None, None)],
            )],
            "1",
            None,
        ),
    );
    let close_b = Arc::new(AtomicUsize::new(0));
    fixture.set_contains(
        "GET",
        &watch_needle("probe-b"),
        watch_reply(vec![], Some(Arc::clone(&close_b))),
    );

    let shared = shared(base_config(fixture.addr));
    let (_changes_a, callback_a) = recorder();
    let (_changes_b, callback_b) = recorder();
    let observer_a = start_observer_in(&shared, "probe-a", callback_a).await;
    let observer_b = start_observer_in(&shared, "probe-b", callback_b).await;

    assert_eq!(
        observer_a.ready_backends("svc-a"),
        vec!["http://10.0.0.1:8080".to_string()]
    );
    assert_eq!(
        observer_b.ready_backends("svc-b"),
        vec!["http://10.0.0.9:8080".to_string()]
    );

    wait_until(Duration::from_secs(5), || {
        observer_a.ready_backends("svc-a") == vec!["http://10.0.0.2:8080".to_string()]
    })
    .await;
    assert_eq!(
        observer_b.ready_backends("svc-b"),
        vec!["http://10.0.0.9:8080".to_string()],
        "namespace B must not relist or change"
    );
    wait_until(Duration::from_secs(2), || {
        let requests = fixture.requests();
        let watches_a = requests
            .iter()
            .filter(|request| request.target.contains(&watch_needle("probe-a")))
            .count();
        let watches_b = requests
            .iter()
            .filter(|request| request.target.contains(&watch_needle("probe-b")))
            .count();
        watches_a >= 2 && watches_b >= 1
    })
    .await;
    let requests = fixture.requests();
    let lists_a = requests
        .iter()
        .filter(|request| request.target.contains(&list_needle("probe-a")))
        .count();
    let lists_b = requests
        .iter()
        .filter(|request| request.target.contains(&list_needle("probe-b")))
        .count();
    let watches_a = requests
        .iter()
        .filter(|request| request.target.contains(&watch_needle("probe-a")))
        .count();
    let watches_b = requests
        .iter()
        .filter(|request| request.target.contains(&watch_needle("probe-b")))
        .count();
    assert_eq!(lists_a, 2, "namespace A relists");
    assert_eq!(lists_b, 1, "namespace B does not relist");
    assert_eq!(watches_a, 2, "namespace A reopens its watch");
    assert_eq!(watches_b, 1, "namespace B keeps one watch");

    observer_a.shutdown().await;
    observer_b.shutdown().await;
    wait_until(Duration::from_secs(2), || {
        close_a.load(Ordering::SeqCst) == 1 && close_b.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(shared.watch_registration_count(), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn watch_registration_removal_fences_replacement_observer() {
    let shared = shared(base_config(
        "127.0.0.1:1".parse().expect("synthetic address"),
    ));
    let first = shared
        .register_watch_observer(NAMESPACE)
        .expect("first registration");
    assert_eq!(shared.watch_registration_count(), 1);
    assert!(matches!(
        shared.register_watch_observer(NAMESPACE),
        Err(WatchRegistrationError::Duplicate)
    ));
    let old_notify = first.notify();
    drop(first);
    assert_eq!(shared.watch_registration_count(), 0);

    let second = shared
        .register_watch_observer(NAMESPACE)
        .expect("replacement registration");
    let new_notify = second.notify();
    assert!(
        !Arc::ptr_eq(&old_notify, &new_notify),
        "replacement has a distinct notification handle"
    );
    old_notify.notify_one();
    assert!(
        !new_notify.notified().now_or_never().is_some(),
        "an old response cannot notify the replacement observer"
    );
    drop(second);
    assert_eq!(shared.watch_registration_count(), 0);
}

#[tokio::test]
async fn static_client_reports_unsupported_recovery_registration() {
    let static_client = SharedTokenClient::from_config(base_config(
        "127.0.0.1:1".parse().expect("synthetic address"),
    ))
    .expect("static shared client");
    assert!(matches!(
        static_client.register_watch_observer(NAMESPACE),
        Err(WatchRegistrationError::Unsupported)
    ));
}

#[tokio::test]
async fn non_watch_and_non_success_responses_do_not_signal_recovery() {
    let fixture = Fixture::start().await;
    let shared = shared(base_config(fixture.addr));
    let registration = shared
        .register_watch_observer(NAMESPACE)
        .expect("watch registration");
    let notify = registration.notify();

    fixture.set_contains(
        "GET",
        "limit=500",
        Reply::Json(200, list_json(vec![], "1", None)),
    );
    let list_target = "/apis/discovery.k8s.io/v1/namespaces/probe/endpointslices?labelSelector=kubernetes.io%2Fservice-name&limit=500";
    shared
        .client()
        .request_text(
            hyper::Request::get(list_target)
                .body(Vec::new())
                .expect("list request"),
        )
        .await
        .expect("non-watch list response");
    assert!(
        !notify.notified().now_or_never().is_some(),
        "ordinary list must not signal recovery"
    );

    fixture.set_contains("GET", "watch=true", Reply::Status(403));
    let watch_target = "/apis/discovery.k8s.io/v1/namespaces/probe/endpointslices?watch=true&timeoutSeconds=290&labelSelector=kubernetes.io%2Fservice-name&allowWatchBookmarks=true&resourceVersion=1";
    let result = shared
        .client()
        .request_text(
            hyper::Request::get(watch_target)
                .body(Vec::new())
                .expect("watch request"),
        )
        .await;
    assert!(result.is_err(), "non-success watch is an error");
    assert!(
        !notify.notified().now_or_never().is_some(),
        "non-success watch must not signal recovery"
    );

    drop(registration);
    assert_eq!(shared.watch_registration_count(), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn endpoint_slice_watch_without_resource_version_does_not_signal_recovery() {
    let fixture = Fixture::start().await;
    let shared = shared(base_config(fixture.addr));
    let registration = shared
        .register_watch_observer(NAMESPACE)
        .expect("watch registration");
    let notify = registration.notify();
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::Watch {
            events: vec![],
            hold: None,
        },
    );

    for target in [
        "/apis/discovery.k8s.io/v1/namespaces/probe/endpointslices?watch=true&timeoutSeconds=290&labelSelector=kubernetes.io%2Fservice-name&allowWatchBookmarks=true",
        "/apis/discovery.k8s.io/v1/namespaces/probe/endpointslices?watch=true&timeoutSeconds=290&labelSelector=kubernetes.io%2Fservice-name&allowWatchBookmarks=true&resourceVersion=",
    ] {
        shared
            .client()
            .request_text(
                hyper::Request::get(target)
                    .body(Vec::new())
                    .expect("versionless watch request"),
            )
            .await
            .expect("successful versionless watch response");
        assert!(
            !notify.notified().now_or_never().is_some(),
            "a successful watch without a non-empty resourceVersion must not signal recovery"
        );
    }

    drop(registration);
    assert_eq!(shared.watch_registration_count(), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn non_endpoint_slice_watch_does_not_signal_endpoint_recovery() {
    let fixture = Fixture::start().await;
    let shared = shared(base_config(fixture.addr));
    let registration = shared
        .register_watch_observer(NAMESPACE)
        .expect("watch registration");
    let notify = registration.notify();
    fixture.set_contains(
        "GET",
        "namespaces/probe/pods?watch=true",
        Reply::Watch {
            events: vec![],
            hold: None,
        },
    );

    let pods_watch = "/api/v1/namespaces/probe/pods?watch=true&timeoutSeconds=290&allowWatchBookmarks=true&resourceVersion=1";
    shared
        .client()
        .request_text(
            hyper::Request::get(pods_watch)
                .body(Vec::new())
                .expect("pods watch request"),
        )
        .await
        .expect("empty Pods watch response");
    assert!(
        !notify.notified().now_or_never().is_some(),
        "a Pod watch on the shared client must not trigger EndpointSlice recovery"
    );

    drop(registration);
    fixture.shutdown().await;
}
