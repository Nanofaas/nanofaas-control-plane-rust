//! Private Kubernetes provider integration tests against actual loopback HTTP
//! and the native EndpointSlice watcher.
//!
//! Explicit `Config::new` only. The provider owns one observer, one shared
//! compact view and one service-to-pool index. Resource operations and watch
//! responses are scripted per method/path; watch streams are held so shutdown
//! and cancellation can be observed at the socket.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::poll;
use k8s_openapi::api::apps::v1::DeploymentStatus;
use kube::Config as KubeConfig;
use nanofaas_protocol::{ExecutionMode, FunctionSpec, RuntimeMode};
use serde_json::{Value, json};

use crate::deployment_result::ReplicaStatus;
use crate::kubernetes_client::SharedTokenClient;
use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};
use crate::kubernetes_provider::{BACKEND_ID, KubernetesProvider, ProviderFailure};
use crate::kubernetes_resources::KubernetesResourceBuilder;
use crate::managed_replica_pool::{ManagedReplicaLease, pool_global_limit};

const NAMESPACE: &str = "probe";
const FUNCTION: &str = "echo";
const RESOURCE_NAME: &str = "fn-echo";

const DEPLOYMENT_COLLECTION: &str = "/apis/apps/v1/namespaces/probe/deployments";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-echo";
const SERVICE_COLLECTION: &str = "/api/v1/namespaces/probe/services";
const SERVICE_PATH: &str = "/api/v1/namespaces/probe/services/fn-echo";
const HPA_PATH: &str = "/apis/autoscaling/v2/namespaces/probe/horizontalpodautoscalers/fn-echo";
const SCALE_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-echo/scale";

fn config(addr: SocketAddr) -> KubeConfig {
    let mut config = KubeConfig::new(format!("http://{addr}").parse().expect("fixture URL"));
    config.default_namespace = NAMESPACE.to_string();
    config.connect_timeout = Some(Duration::from_secs(2));
    config.write_timeout = Some(Duration::from_secs(2));
    // Watch streams are held open by the fixture.
    config.read_timeout = None;
    config.default_retry = false;
    config.accept_invalid_certs = false;
    config
}

fn shared(addr: SocketAddr) -> SharedTokenClient {
    SharedTokenClient::for_watch(config(addr)).expect("explicit watch-facade client")
}

fn management_shared(addr: SocketAddr) -> SharedTokenClient {
    SharedTokenClient::for_management(config(addr)).expect("explicit management client")
}

fn builder() -> KubernetesResourceBuilder {
    KubernetesResourceBuilder::new(None)
}

fn provider(fixture: &Fixture) -> KubernetesProvider {
    image_validation_success(fixture);
    KubernetesProvider::new(shared(fixture.addr), NAMESPACE.to_string(), builder())
}

fn management_provider(fixture: &Fixture) -> KubernetesProvider {
    image_validation_success(fixture);
    KubernetesProvider::new(
        management_shared(fixture.addr),
        NAMESPACE.to_string(),
        builder(),
    )
}

const VALIDATION_PODS: &str = "/api/v1/namespaces/probe/pods";
const VALIDATION_POD: &str = "/api/v1/namespaces/probe/pods/imgval-echo";

fn image_validation_success(fixture: &Fixture) {
    let pod = json!({
        "apiVersion":"v1", "kind":"Pod",
        "metadata":{"name":"imgval-echo","uid":"validated-image"},
        "status":{"phase":"Running"},
    });
    fixture.set_method_reply("POST", VALIDATION_PODS, Reply::Json(201, pod.clone()));
    fixture.set_method_reply("GET", VALIDATION_POD, Reply::Json(200, pod));
    fixture.set_method_reply("DELETE", VALIDATION_POD, Reply::Status(200));
}

fn spec_for(name: &str, concurrency: Option<i32>, timeout_ms: Option<i32>) -> FunctionSpec {
    FunctionSpec {
        name: Some(name.to_string()),
        image: Some("nanofaas/echo:1".to_string()),
        command: None,
        env: None,
        resources: None,
        timeout_ms,
        concurrency,
        queue_size: Some(100),
        max_retries: Some(3),
        endpoint_url: None,
        execution_mode: Some(ExecutionMode::Deployment),
        runtime_mode: Some(RuntimeMode::Http),
        runtime_command: None,
        scaling_config: None,
        image_pull_secrets: None,
        offload: None,
    }
}

fn spec(concurrency: Option<i32>, timeout_ms: Option<i32>) -> FunctionSpec {
    spec_for(FUNCTION, concurrency, timeout_ms)
}

fn resource_name(spec: &FunctionSpec) -> String {
    format!("fn-{}", spec.name.as_deref().unwrap_or_default())
}

fn deployment_path_for(resource: &str) -> String {
    format!("/apis/apps/v1/namespaces/probe/deployments/{resource}")
}

fn service_path_for(resource: &str) -> String {
    format!("/api/v1/namespaces/probe/services/{resource}")
}

fn hpa_path_for(resource: &str) -> String {
    format!("/apis/autoscaling/v2/namespaces/probe/horizontalpodautoscalers/{resource}")
}

fn deployment_json(
    spec: &FunctionSpec,
    replicas: i32,
    ready_replicas: i32,
    generation: i64,
    observed_generation: i64,
) -> Value {
    let mut deployment = builder().deployment(spec).expect("Deployment builds");
    if let Some(deployment_spec) = deployment.spec.as_mut() {
        deployment_spec.replicas = Some(replicas);
    }
    deployment.metadata.generation = Some(generation);
    deployment.status = Some(DeploymentStatus {
        ready_replicas: Some(ready_replicas),
        observed_generation: Some(observed_generation),
        ..Default::default()
    });
    serde_json::to_value(deployment).expect("Deployment serializes")
}

fn service_json(spec: &FunctionSpec) -> Value {
    serde_json::to_value(builder().service(spec)).expect("Service serializes")
}

fn scale_json(replicas: i32) -> Value {
    json!({
        "apiVersion": "autoscaling/v1",
        "kind": "Scale",
        "metadata": {"name": RESOURCE_NAME, "namespace": NAMESPACE},
        "spec": {"replicas": replicas},
        "status": {"replicas": replicas}
    })
}

fn objects() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("namespace".to_string(), NAMESPACE.to_string()),
        ("deployment".to_string(), RESOURCE_NAME.to_string()),
        ("service".to_string(), RESOURCE_NAME.to_string()),
    ])
}

fn provision_replies(fixture: &Fixture, spec: &FunctionSpec) {
    let resource = resource_name(spec);
    fixture.push("GET", &deployment_path_for(&resource), Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, deployment_json(spec, 1, 0, 1, 1)),
    );
    fixture.push("GET", &service_path_for(&resource), Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, service_json(spec)),
    );
    fixture.push("DELETE", &hpa_path_for(&resource), Reply::Status(200));
}

fn endpoint(addresses: &[&str], ready: Option<bool>) -> Value {
    json!({"addresses": addresses, "conditions": {"ready": ready}})
}

fn slice_json(name: &str, service: &str, endpoints: Vec<Value>, resource_version: &str) -> Value {
    json!({
        "apiVersion": "discovery.k8s.io/v1",
        "kind": "EndpointSlice",
        "metadata": {
            "name": name,
            "namespace": NAMESPACE,
            "labels": {"kubernetes.io/service-name": service},
            "resourceVersion": resource_version
        },
        "addressType": "IPv4",
        "endpoints": endpoints,
        "ports": [{"port": 8080}]
    })
}

fn list_json(items: Vec<Value>) -> Value {
    json!({
        "apiVersion": "discovery.k8s.io/v1",
        "kind": "EndpointSliceList",
        "metadata": {"resourceVersion": "1"},
        "items": items
    })
}

fn watch_event(kind: &str, object: Value) -> Value {
    json!({"type": kind, "object": object})
}

fn set_initial_view(
    fixture: &Fixture,
    slices: Vec<Value>,
    events: Vec<Value>,
    hold: Option<Arc<AtomicUsize>>,
) {
    fixture.push_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Json(200, list_json(slices)),
    );
    fixture.set_contains("GET", "watch=true", Reply::Watch { events, hold });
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

fn resource_write_count(fixture: &Fixture) -> usize {
    fixture
        .requests()
        .iter()
        .filter(|request| {
            !request.target.contains("endpointslices")
                && matches!(request.method.as_str(), "POST" | "PUT" | "PATCH" | "DELETE")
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

async fn wait_for_watch(fixture: &Fixture, expected: usize) {
    wait_until(Duration::from_secs(2), || {
        watch_request_count(fixture) >= expected
    })
    .await;
}

async fn wait_for_endpoint_for(provider: &KubernetesProvider, function: &str, expected: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if let Some(mut lease) = provider.acquire(function) {
            let endpoint = lease.endpoint_url();
            lease.release();
            if endpoint == expected {
                return;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "endpoint {expected} did not become acquirable for {function}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_endpoint(provider: &KubernetesProvider, expected: &str) {
    wait_for_endpoint_for(provider, FUNCTION, expected).await;
}

async fn acquire_endpoint(
    provider: &KubernetesProvider,
    function: &str,
    expected: &str,
) -> ManagedReplicaLease {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if let Some(mut lease) = provider.acquire(function) {
            if lease.endpoint_url() == expected {
                return lease;
            }
            lease.release();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "lease for {expected} did not become acquirable for {function}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn initial_list_backends_are_acquirable_after_provision() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);

    let result = tokio::time::timeout(Duration::from_secs(3), provider.provision(&spec))
        .await
        .expect("provision deadline")
        .expect("provision succeeds");
    assert_eq!(result.backend_id, BACKEND_ID);
    assert_eq!(result.endpoint_url, None);
    assert_eq!(result.effective_execution_mode, ExecutionMode::Deployment);
    assert_eq!(result.degradation_reason, None);
    assert_eq!(result.deployment_objects, objects());

    // The initial list and watch are established before any resource write.
    let requests = fixture.requests();
    let first_list = requests
        .iter()
        .position(|request| request.target.contains("endpointslices"))
        .expect("initial EndpointSlice list");
    let first_write = requests
        .iter()
        .position(|request| {
            !request.target.contains("endpointslices")
                && matches!(request.method.as_str(), "POST" | "PUT" | "PATCH" | "DELETE")
        })
        .expect("resource write");
    assert!(first_list < first_write, "{requests:#?}");

    wait_for_endpoint(&provider, "http://10.0.0.1:8080/invoke").await;
    let mut lease = provider.acquire(FUNCTION).expect("backend is acquirable");
    assert_eq!(lease.endpoint_url(), "http://10.0.0.1:8080/invoke");
    assert!(lease.mark_dispatched());
    lease.release();
    assert_eq!(list_request_count(&fixture), 1);

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_client_composes_watch_with_resource_retries_and_shutdown() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push("POST", DEPLOYMENT_COLLECTION, Reply::Status(503));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, deployment_json(&spec, 1, 0, 1, 1)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, service_json(&spec)),
    );
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, 1, 1, 1)),
    );
    let provider = management_provider(&fixture);

    provider
        .provision(&spec)
        .await
        .expect("management retry composes with the initial watch");
    let posts: Vec<_> = fixture
        .requests()
        .into_iter()
        .filter(|request| request.method == "POST" && request.path() == DEPLOYMENT_COLLECTION)
        .collect();
    assert_eq!(posts.len(), 2, "transient 503 is retried once");
    assert_eq!(posts[0].body, posts[1].body);
    assert_eq!(posts[0].content_type, posts[1].content_type);
    assert_eq!(list_request_count(&fixture), 1);
    assert_eq!(watch_request_count(&fixture), 1);
    wait_for_endpoint(&provider, "http://10.0.0.1:8080/invoke").await;

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    let status = provider
        .replica_status(FUNCTION)
        .await
        .expect("management client remains usable after watch shutdown");
    assert_eq!(
        status,
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 0,
        }
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn identity_and_set_replicas_use_the_accepted_resource_manager() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    fixture.push("GET", SCALE_PATH, Reply::Json(200, scale_json(1)));
    fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(3)));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 3, 1, 1, 1)),
    );
    let provider = provider(&fixture);

    assert_eq!(provider.backend_id(), BACKEND_ID);
    assert!(provider.is_available());
    assert!(KubernetesProvider::supports(&spec));
    assert!(!KubernetesProvider::supports(&FunctionSpec {
        execution_mode: Some(ExecutionMode::Echo),
        ..spec.clone()
    }));

    provider.provision(&spec).await.expect("provision succeeds");
    provider
        .set_replicas(FUNCTION, 3)
        .await
        .expect("scale uses the resource manager");
    let requests = fixture.requests();
    assert!(
        requests
            .iter()
            .any(|request| request.method == "GET" && request.path() == SCALE_PATH),
        "{requests:#?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.method == "PUT" && request.path() == SCALE_PATH),
        "{requests:#?}"
    );

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn failed_provision_does_not_follow() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push("POST", DEPLOYMENT_COLLECTION, Reply::Status(500));
    let provider = provider(&fixture);

    let error = provider
        .provision(&spec)
        .await
        .expect_err("resource write failure fails provision");
    assert!(matches!(error.0, ProviderFailure::Resource(_)), "{error:?}");
    assert!(
        provider.acquire(FUNCTION).is_none(),
        "follow is skipped after failed resource writes"
    );

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn watcher_failure_precedes_resource_writes() {
    let fixture = Fixture::start().await;
    fixture.set_contains("GET", "endpointslices?&labelSelector", Reply::Status(403));
    let spec = spec(Some(4), Some(30_000));
    let provider = provider(&fixture);

    let error = tokio::time::timeout(Duration::from_secs(2), provider.provision(&spec))
        .await
        .expect("watcher failure is bounded")
        .expect_err("forbidden initial list fails provision");
    assert!(matches!(error.0, ProviderFailure::Watch(_)), "{error:?}");
    let persisted = objects();
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        provider.reconcile(&spec, 1, &persisted),
    )
    .await
    .expect("watcher failure is bounded during reconcile")
    .expect_err("forbidden initial list fails reconcile");
    assert!(matches!(error.0, ProviderFailure::Watch(_)), "{error:?}");
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests.iter().all(|request| {
            request.method == "GET"
                && request.target.split('?').next()
                    == Some("/apis/discovery.k8s.io/v1/namespaces/probe/endpointslices")
        }),
        "{requests:#?}"
    );
    assert_eq!(watch_request_count(&fixture), 0);
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn functions_provisioned_together_wait_for_the_same_watch() {
    let fixture = Fixture::start().await;
    let listed = Arc::new(Gate::new(2));
    fixture.push_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Gate {
            gate: Arc::clone(&listed),
            response: Box::new(Reply::Json(200, list_json(vec![]))),
        },
    );
    let watch = Reply::Watch {
        events: vec![],
        hold: Some(Arc::new(AtomicUsize::new(0))),
    };
    fixture.set_contains("GET", "watch=true", watch);
    let first = spec(Some(4), Some(30_000));
    let second = spec_for("other", Some(4), Some(30_000));
    provision_replies(&fixture, &first);
    provision_replies(&fixture, &second);
    let provider = provider(&fixture);

    let answer_the_list = async {
        wait_until(Duration::from_secs(2), || list_request_count(&fixture) == 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        listed.arrive_and_wait().await;
    };
    let (first, second, ()) = tokio::join!(
        provider.provision(&first),
        provider.provision(&second),
        answer_the_list
    );
    first.expect("the function that starts the watch");
    second.expect("the function that finds the watch starting");
    assert_eq!(list_request_count(&fixture), 1);

    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn empty_initial_list_and_unknown_function_have_no_dispatch_target() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(&fixture, vec![], vec![], Some(Arc::clone(&hold)));
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);

    provider.provision(&spec).await.expect("provision succeeds");
    wait_for_watch(&fixture, 1).await;
    assert!(provider.acquire(FUNCTION).is_none());
    assert!(provider.acquire("never-registered").is_none());

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn deleting_the_last_slice_withdraws_dispatch_and_readiness() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Gate::new(2));
    let initial = slice_json(
        "echo-slice",
        RESOURCE_NAME,
        vec![endpoint(&["10.0.0.1"], Some(true))],
        "1",
    );
    set_initial_view(&fixture, vec![initial.clone()], vec![], None);
    let mut deleted = initial;
    deleted["metadata"]["resourceVersion"] = json!("2");
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event("DELETED", deleted),
            gate: Arc::clone(&gate),
            hold: Some(Arc::clone(&hold)),
        },
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, 1, 1, 1)),
    );
    let provider = provider(&fixture);

    provider.provision(&spec).await.expect("provision succeeds");
    wait_for_watch(&fixture, 1).await;
    wait_for_endpoint(&provider, "http://10.0.0.1:8080/invoke").await;
    assert_eq!(
        provider.replica_status(FUNCTION).await.expect("status"),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 1,
        }
    );
    let update = KubernetesProvider::sample_next_pool_update();
    tokio::time::timeout(Duration::from_secs(2), gate.arrive_and_wait())
        .await
        .expect("watch is waiting to send the deletion");
    let (dispatchable, published_ready) = tokio::time::timeout(Duration::from_secs(2), update)
        .await
        .expect("watch processes the deletion")
        .expect("refresh samples admission and readiness before it completes");
    assert!(!dispatchable, "the only backend has left the pool");
    assert_eq!(
        published_ready, 0,
        "readiness must already exclude a backend the pool has withdrawn"
    );
    assert_eq!(
        provider.replica_status(FUNCTION).await.expect("status"),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 0,
        }
    );
    assert!(provider.acquire(FUNCTION).is_none());
    assert_eq!(list_request_count(&fixture), 1);
    assert_eq!(watch_request_count(&fixture), 1);

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn readiness_update_changes_pool_and_replica_status() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    let first_update = slice_json(
        "echo-slice",
        RESOURCE_NAME,
        vec![endpoint(&["10.0.0.3"], Some(true))],
        "2",
    );
    let last_update = slice_json(
        "echo-slice",
        RESOURCE_NAME,
        vec![endpoint(&["10.0.0.4"], Some(true))],
        "3",
    );
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![
                endpoint(&["10.0.0.1"], Some(true)),
                endpoint(&["10.0.0.2"], Some(true)),
            ],
            "1",
        )],
        vec![
            watch_event("MODIFIED", first_update),
            watch_event("MODIFIED", last_update),
        ],
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 2, 2, 1, 1)),
    );
    let provider = provider(&fixture);

    provider.provision(&spec).await.expect("provision succeeds");
    wait_for_watch(&fixture, 1).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let status = loop {
        let status = provider.replica_status(FUNCTION).await.expect("status");
        if status.ready_replicas == 1 {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "watch update did not reach the pool: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(
        status,
        ReplicaStatus {
            desired_replicas: 2,
            ready_replicas: 1,
        }
    );
    wait_for_endpoint(&provider, "http://10.0.0.4:8080/invoke").await;
    for _ in 0..4 {
        let mut lease = provider.acquire(FUNCTION).expect("remaining backend");
        assert_eq!(lease.endpoint_url(), "http://10.0.0.4:8080/invoke");
        lease.release();
    }
    assert_eq!(list_request_count(&fixture), 1);
    assert_eq!(watch_request_count(&fixture), 1);

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn replica_status_shares_concurrent_reads_but_fetches_each_sequential_read() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);
    provider.provision(&spec).await.unwrap();
    let reads = || {
        fixture
            .requests()
            .iter()
            .filter(|request| request.method == "GET" && request.path() == DEPLOYMENT_PATH)
            .count()
    };
    let baseline = reads();
    let gate = Arc::new(Gate::new(2));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, deployment_json(&spec, 3, 1, 1, 1))),
        },
    );
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(403));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 4, 0, 2, 2)),
    );

    let parallel_read = async {
        wait_until(Duration::from_secs(2), || reads() > baseline).await;
        let second = provider.replica_status(FUNCTION);
        tokio::pin!(second);
        assert!(poll!(&mut second).is_pending());
        gate.arrive_and_wait().await;
        second.await.unwrap()
    };
    let (first, second) = tokio::join!(provider.replica_status(FUNCTION), parallel_read);
    assert_eq!(
        first.unwrap(),
        ReplicaStatus {
            desired_replicas: 3,
            ready_replicas: 1
        }
    );
    assert_eq!(
        second,
        ReplicaStatus {
            desired_replicas: 3,
            ready_replicas: 1
        }
    );
    assert_eq!(reads(), baseline + 1);
    assert!(
        provider.replica_status(FUNCTION).await.is_err(),
        "403 must not return a previous value or zero counts"
    );
    assert_eq!(
        provider.replica_status(FUNCTION).await.unwrap(),
        ReplicaStatus {
            desired_replicas: 4,
            ready_replicas: 0
        }
    );
    assert_eq!(reads(), baseline + 3);
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
#[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
async fn management_read_shares_readiness_or_takes_over_after_its_timeout() {
    for expire_readiness in [false, true] {
        let fixture = Fixture::start().await;
        set_initial_view(
            &fixture,
            vec![slice_json(
                "echo-slice",
                RESOURCE_NAME,
                vec![endpoint(&["10.0.0.1"], Some(true))],
                "1",
            )],
            vec![],
            Some(Arc::new(AtomicUsize::new(0))),
        );
        let spec = spec(Some(1), Some(30_000));
        provision_replies(&fixture, &spec);
        let provider = provider(&fixture);
        provider.provision(&spec).await.unwrap();
        let reads = || {
            fixture
                .requests()
                .iter()
                .filter(|r| r.method == "GET" && r.path() == DEPLOYMENT_PATH)
                .count()
        };
        let before = reads();
        let gate = Arc::new(Gate::new(2));
        let closed = Arc::new(AtomicUsize::new(0));
        let first = if expire_readiness {
            Reply::HoldWithCounter(Arc::clone(&closed))
        } else {
            Reply::Gate {
                gate: Arc::clone(&gate),
                response: Box::new(Reply::Json(200, deployment_json(&spec, 3, 1, 1, 1))),
            }
        };
        fixture.push("GET", DEPLOYMENT_PATH, first);
        fixture.push(
            "GET",
            DEPLOYMENT_PATH,
            Reply::Json(200, deployment_json(&spec, 4, 1, 2, 2)),
        );

        let readiness = async {
            let probe = provider.wake_up_ready(FUNCTION, 1, Duration::ZERO, true);
            if expire_readiness {
                assert!(
                    tokio::time::timeout(Duration::from_secs(1), probe)
                        .await
                        .is_err()
                );
            } else {
                let ready = tokio::time::timeout(Duration::from_secs(3), probe)
                    .await
                    .expect("the released readiness GET must finish")
                    .unwrap()
                    .unwrap();
                assert!(ready());
            }
        };
        let management = async {
            wait_until(Duration::from_secs(2), || reads() > before).await;
            let status = provider.replica_status(FUNCTION);
            tokio::pin!(status);
            assert!(poll!(&mut status).is_pending());
            assert_eq!(reads(), before + 1);
            if !expire_readiness {
                tokio::time::timeout(Duration::from_secs(2), gate.arrive_and_wait())
                    .await
                    .expect("release the shared readiness GET");
            }
            tokio::time::timeout(Duration::from_secs(3), status)
                .await
                .expect("management should finish even if the initiating readiness read expired")
                .unwrap()
        };
        let ((), status) = tokio::join!(readiness, management);

        assert_eq!(
            status,
            ReplicaStatus {
                desired_replicas: if expire_readiness { 4 } else { 3 },
                ready_replicas: 1,
            }
        );
        assert_eq!(reads(), before + if expire_readiness { 2 } else { 1 });
        if expire_readiness {
            wait_until(Duration::from_secs(2), || {
                closed.load(Ordering::SeqCst) == 1
            })
            .await;
        }
        provider.shutdown().await;
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn replica_status_reads_for_distinct_functions_do_not_block_each_other() {
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let slow = spec_for("slow", Some(1), Some(30_000));
    let fast = spec_for("fast", Some(1), Some(30_000));
    let provider = provider(&fixture);
    for spec in [&slow, &fast] {
        provision_replies(&fixture, spec);
        provider.provision(spec).await.unwrap();
    }

    let slow_path = deployment_path_for("fn-slow");
    let gate = Arc::new(Gate::new(2));
    let before_reads = fixture.requests().len();
    fixture.push(
        "GET",
        &slow_path,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, deployment_json(&slow, 1, 0, 1, 1))),
        },
    );
    fixture.push(
        "GET",
        &deployment_path_for("fn-fast"),
        Reply::Json(200, deployment_json(&fast, 2, 0, 1, 1)),
    );

    let read_fast_while_slow_is_held = async {
        wait_until(Duration::from_secs(2), || {
            fixture
                .requests()
                .iter()
                .skip(before_reads)
                .any(|request| request.method == "GET" && request.path() == slow_path)
        })
        .await;
        let fast_read =
            tokio::time::timeout(Duration::from_secs(2), provider.replica_status("fast")).await;
        gate.arrive_and_wait().await;
        fast_read
    };
    let (slow_status, fast_status) = tokio::join!(
        provider.replica_status("slow"),
        read_fast_while_slow_is_held
    );
    assert_eq!(
        fast_status
            .expect("fast must not wait on slow")
            .unwrap()
            .desired_replicas,
        2
    );
    assert_eq!(slow_status.unwrap().desired_replicas, 1);
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
#[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
async fn resize_invalidates_cached_and_in_flight_positive_readiness() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);
    provider.provision(&spec).await.unwrap();
    let ready = deployment_json(&spec, 1, 1, 1, 1);
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, ready.clone()));
    assert_eq!(
        provider
            .replica_status(FUNCTION)
            .await
            .unwrap()
            .ready_replicas,
        1
    );
    let fresh = Duration::from_secs(5);
    let before_write = provider
        .wake_up_ready(FUNCTION, 1, fresh, true)
        .await
        .unwrap()
        .unwrap();

    let reads = || {
        fixture
            .requests()
            .iter()
            .filter(|r| r.method == "GET" && r.path() == DEPLOYMENT_PATH)
            .count()
    };
    let reads_before = reads();
    let held = Arc::new(Gate::new(2));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&held),
            response: Box::new(Reply::Json(200, ready)),
        },
    );
    const INVALIDATIONS: usize = 200;
    let mutation = async {
        wait_until(Duration::from_secs(2), || reads() > reads_before).await;
        let mut desired = 1;
        for revision in 0..INVALIDATIONS {
            let next = if desired == 2 { 3 } else { 2 };
            fixture.push("GET", SCALE_PATH, Reply::Json(200, scale_json(desired)));
            fixture.push("PUT", SCALE_PATH, Reply::Json(200, scale_json(next)));
            fixture.push(
                "GET",
                DEPLOYMENT_PATH,
                Reply::Json(200, deployment_json(&spec, next, 0, 2, 2)),
            );
            provider.set_replicas(FUNCTION, next).await.unwrap();
            desired = next;

            let observation = provider.wake_up_ready(FUNCTION, 2, fresh, true);
            futures_util::pin_mut!(observation);
            assert!(
                poll!(&mut observation).is_pending(),
                "readiness must wait on the shared in-flight probe after resize {revision}"
            );
        }
        assert!(!before_write(), "readiness cannot commit after resize");
        assert_eq!(
            reads(),
            reads_before + 1 + INVALIDATIONS,
            "only the held probe and the scale writes' verification GETs may reach Kubernetes"
        );
        held.arrive_and_wait().await;
    };
    let (observed, ()) = tokio::join!(
        provider.wake_up_ready(FUNCTION, 2, Duration::ZERO, true),
        mutation
    );
    assert!(
        observed.unwrap().is_none(),
        "a positive GET that crossed resize is stale"
    );

    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(403));
    assert!(
        provider
            .wake_up_ready(FUNCTION, 2, fresh, true)
            .await
            .is_err(),
        "a superseded read cannot turn the next initial failure into a poll"
    );

    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 2, 1, 2, 1)),
    );
    let reads_before = reads();
    assert!(
        provider
            .wake_up_ready(FUNCTION, 2, fresh, true)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(reads(), reads_before + 1);
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
#[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
async fn failed_refresh_uses_previous_ready_status_until_successful_negative_observation() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);
    provider.provision(&spec).await.unwrap();
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, 1, 1, 1)),
    );
    assert_eq!(
        provider
            .replica_status(FUNCTION)
            .await
            .unwrap()
            .ready_replicas,
        1
    );
    // Zero disables eager reuse for this focused provider test.
    let age = Duration::ZERO;
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(403));
    let fallback = provider
        .wake_up_ready(FUNCTION, 1, age, true)
        .await
        .unwrap()
        .expect("recent positive observation survives a failed refresh");
    assert!(fallback());

    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, 0, 1, 1)),
    );
    assert!(
        provider
            .wake_up_ready(FUNCTION, 1, age, true)
            .await
            .unwrap()
            .is_none()
    );
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(403));
    assert!(
        provider
            .wake_up_ready(FUNCTION, 1, age, true)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        provider
            .wake_up_ready(FUNCTION, 2, age, true)
            .await
            .is_err()
    );
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
#[cfg(any(feature = "k8s-deployment-provider", feature = "autoscaler"))]
async fn readiness_refetches_at_freshness_boundary_and_expires_fallback() {
    let fixture = Fixture::start().await;
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        vec![],
        Some(Arc::new(AtomicUsize::new(0))),
    );
    let spec = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);
    provider.provision(&spec).await.unwrap();
    let reads = || {
        fixture
            .requests()
            .iter()
            .filter(|r| r.method == "GET" && r.path() == DEPLOYMENT_PATH)
            .count()
    };
    let before = reads();
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, 1, 1, 1)),
    );
    let max_age = crate::config::DEFAULT_READY_OBSERVATION_MAX_AGE;
    let millis = Duration::from_millis(1);
    // Keep an immediately runnable task while we await loopback responses.
    // Otherwise Tokio may skip past the cache TTL before the OS delivers a reply.
    // Only the explicit advances below should move the simulated clock.
    let keep_clock_fixed = tokio::spawn(async {
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_secs(5) {
            tokio::task::yield_now().await;
        }
    });
    tokio::time::pause();
    let readiness = |transition| provider.wake_up_ready(FUNCTION, transition, max_age, true);
    assert!(readiness(1).await.unwrap().unwrap()());
    let observed = tokio::time::Instant::now();
    assert_eq!(reads(), before + 1);

    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(403));
    for _ in 0..3 {
        assert!(readiness(1).await.unwrap().unwrap()());
    }
    tokio::time::advance(max_age - millis).await;
    assert!(readiness(1).await.unwrap().unwrap()());
    assert_eq!(
        reads(),
        before + 1,
        "fresh readiness uses the cached observation"
    );

    tokio::time::advance(millis).await;
    assert!(readiness(1).await.unwrap().unwrap()());
    assert_eq!(reads(), before + 2, "freshness expires at the TTL boundary");

    let expiry = observed + Duration::from_secs(20);
    let remaining = expiry - millis - tokio::time::Instant::now();
    tokio::time::advance(remaining).await;
    let held = readiness(1).await.unwrap().unwrap();
    assert_eq!(reads(), before + 3);
    tokio::time::advance(millis).await;
    assert!(
        !held(),
        "a fallback captured before expiry cannot commit at expiry"
    );
    assert!(readiness(1).await.unwrap().is_none());
    assert!(
        readiness(2).await.is_err(),
        "an expired observation cannot satisfy a new transition"
    );
    assert_eq!(reads(), before + 5);

    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 2, 1, 2, 2)),
    );
    tokio::time::advance(millis).await;
    assert!(readiness(2).await.unwrap().unwrap()());
    assert!(readiness(2).await.unwrap().unwrap()());
    assert_eq!(
        reads(),
        before + 6,
        "a successful refresh becomes the new cached observation"
    );
    keep_clock_fixed.abort();
    tokio::time::resume();

    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn label_move_invalidates_both_service_pools() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Gate::new(2));
    fixture.push_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Json(
            200,
            list_json(vec![
                slice_json(
                    "slice-moved",
                    "fn-a",
                    vec![endpoint(&["10.0.0.1"], Some(true))],
                    "1",
                ),
                slice_json(
                    "slice-stays",
                    "fn-a",
                    vec![endpoint(&["10.0.0.2"], Some(true))],
                    "1",
                ),
            ]),
        ),
    );
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event(
                "MODIFIED",
                slice_json(
                    "slice-moved",
                    "fn-b",
                    vec![endpoint(&["10.0.0.1"], Some(true))],
                    "2",
                ),
            ),
            gate: Arc::clone(&gate),
            hold: Some(Arc::clone(&hold)),
        },
    );
    let spec_a = spec_for("a", Some(4), Some(30_000));
    let spec_b = spec_for("b", Some(4), Some(30_000));
    provision_replies(&fixture, &spec_a);
    provision_replies(&fixture, &spec_b);
    let provider = provider(&fixture);

    provider
        .provision(&spec_a)
        .await
        .expect("A provision succeeds");
    provider
        .provision(&spec_b)
        .await
        .expect("B provision succeeds");
    wait_for_watch(&fixture, 1).await;

    // Hold the moved Pod's A lease before the label move.
    let mut held = acquire_endpoint(&provider, "a", "http://10.0.0.1:8080/invoke").await;

    // Release the fixture only after both pools are followed. D25 must notify
    // old A then new B, removing the moved Pod from A and adding it to B.
    gate.arrive_and_wait().await;
    wait_for_endpoint_for(&provider, "b", "http://10.0.0.1:8080/invoke").await;
    assert!(
        !held.mark_dispatched(),
        "the moved Pod is no longer dispatchable from the old A pool"
    );
    held.release();

    // The other A slice remains usable, and the moved Pod is never returned
    // from A again.
    for _ in 0..4 {
        let mut lease = provider
            .acquire("a")
            .expect("the remaining A slice is still acquirable");
        assert_eq!(lease.endpoint_url(), "http://10.0.0.2:8080/invoke");
        lease.release();
    }
    let mut moved_in_b = provider.acquire("b").expect("B gained the moved Pod");
    assert_eq!(moved_in_b.endpoint_url(), "http://10.0.0.1:8080/invoke");
    moved_in_b.release();

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_preserves_pool_ownership() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, 1, 1, 1)),
    );
    fixture.set_method_reply("GET", SERVICE_PATH, Reply::Json(200, service_json(&spec)));
    fixture.set_method_reply("GET", HPA_PATH, Reply::Status(404));
    let provider = provider(&fixture);

    assert!(provider.acquire(FUNCTION).is_none());
    let restored = provider
        .reconcile(&spec, 1, &objects())
        .await
        .expect("first reconcile restores the function");
    assert_eq!(restored.deployment_objects, objects());
    let mut held = provider
        .acquire(FUNCTION)
        .expect("first reconcile adopts the listed backend before returning");
    assert_eq!(held.endpoint_url(), "http://10.0.0.1:8080/invoke");
    wait_for_watch(&fixture, 1).await;

    let result = provider
        .reconcile(&spec, 1, &objects())
        .await
        .expect("reconcile succeeds");
    assert_eq!(result.deployment_objects, objects());
    assert!(held.mark_dispatched(), "existing lease remains valid");
    held.release();
    wait_for_endpoint(&provider, "http://10.0.0.1:8080/invoke").await;
    assert_eq!(list_request_count(&fixture), 1);
    assert_eq!(watch_request_count(&fixture), 1);
    assert_eq!(resource_write_count(&fixture), 0);

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn failed_environment_update_keeps_new_per_pod_limit() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let initial = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &initial);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&initial, 1, 1, 1, 1)),
    );
    fixture.set_method_reply("PATCH", DEPLOYMENT_PATH, Reply::Status(500));
    let provider = provider(&fixture);

    provider
        .provision(&initial)
        .await
        .expect("provision succeeds");
    let mut first = provider.acquire(FUNCTION).expect("first admission");
    assert!(provider.acquire(FUNCTION).is_none(), "per-Pod limit is one");

    let updated = spec(Some(2), Some(120_000));
    let error = provider
        .update_spec(&updated)
        .await
        .expect_err("environment PATCH fails");
    assert!(matches!(error.0, ProviderFailure::Resource(_)), "{error:?}");

    let mut second = provider
        .acquire(FUNCTION)
        .expect("new limit applied before failed HTTP");
    assert_eq!(second.endpoint_url(), "http://10.0.0.1:8080/invoke");
    first.release();
    second.release();

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn update_spec_for_unfollowed_function_is_noop() {
    let fixture = Fixture::start().await;
    let provider = provider(&fixture);
    provider
        .update_spec(&spec(Some(2), Some(120_000)))
        .await
        .expect("unfollowed update is a no-op");
    assert!(fixture.requests().is_empty(), "{:#?}", fixture.requests());
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn partial_deprovision_keeps_pool_then_successful_retry_removes_it() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    fixture.push("DELETE", HPA_PATH, Reply::Status(500));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(200));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(200));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));
    let provider = provider(&fixture);

    provider.provision(&spec).await.expect("provision succeeds");
    let mut lease = provider
        .acquire(FUNCTION)
        .expect("backend before deprovision");

    let error = provider
        .deprovision(FUNCTION)
        .await
        .expect_err("partial deprovision reports the failure");
    match error.0 {
        ProviderFailure::Deprovision(partial) => {
            assert_eq!(partial.failures.len(), 1);
            assert_eq!(
                partial.failures[0].resource.as_str(),
                "horizontalpodautoscaler"
            );
        }
        other => panic!("expected typed deprovision failure, got {other:?}"),
    }
    assert!(
        provider.acquire(FUNCTION).is_some(),
        "failed deprovision preserves dispatch"
    );

    provider
        .deprovision(FUNCTION)
        .await
        .expect("retry removes all resources");
    assert!(
        provider.acquire(FUNCTION).is_none(),
        "pool removed after success"
    );
    lease.release();

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn removed_entry_callback_does_not_recreate_a_pool() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    fixture.push_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Json(
            200,
            list_json(vec![slice_json(
                "echo-slice",
                RESOURCE_NAME,
                vec![endpoint(&["10.0.0.1"], Some(true))],
                "1",
            )]),
        ),
    );
    let gate = Arc::new(Gate::new(2));
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event(
                "MODIFIED",
                slice_json(
                    "echo-slice",
                    RESOURCE_NAME,
                    vec![
                        endpoint(&["10.0.0.1"], Some(true)),
                        endpoint(&["10.0.0.2"], Some(true)),
                    ],
                    "2",
                ),
            ),
            gate: Arc::clone(&gate),
            hold: Some(Arc::clone(&hold)),
        },
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(200));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));
    let provider = provider(&fixture);

    provider.provision(&spec).await.expect("provision succeeds");
    wait_for_watch(&fixture, 1).await;
    provider
        .deprovision(FUNCTION)
        .await
        .expect("deprovision succeeds");
    assert!(provider.acquire(FUNCTION).is_none());

    // Release the fixture only after deprovision completed. The same observer
    // must process the event into its shared view, but the callback must not
    // recreate the removed service entry.
    gate.arrive_and_wait().await;
    wait_until(Duration::from_secs(2), || {
        provider
            .view_for_test()
            .is_some_and(|view| view.ready_backends(RESOURCE_NAME).len() == 2)
    })
    .await;
    assert!(provider.acquire(FUNCTION).is_none());

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn outstanding_lease_release_after_shutdown_is_safe_and_repeated_shutdown_is_idempotent() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    let other = spec_for("other", Some(4), Some(30_000));
    set_initial_view(
        &fixture,
        vec![
            slice_json(
                "echo-slice",
                RESOURCE_NAME,
                vec![endpoint(&["10.0.0.1"], Some(true))],
                "1",
            ),
            slice_json(
                "other-slice",
                &resource_name(&other),
                vec![endpoint(&["10.0.0.2"], Some(true))],
                "1",
            ),
        ],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    provision_replies(&fixture, &other);
    image_validation_success(&fixture);
    let client = shared(fixture.addr);
    let external =
        kube::Api::<k8s_openapi::api::apps::v1::Deployment>::namespaced(client.client(), NAMESPACE);
    let provider = KubernetesProvider::new(client, NAMESPACE.into(), builder());

    provider.provision(&spec).await.expect("provision succeeds");
    provider.provision(&other).await.expect("other provisions");
    let mut lease = provider.acquire(FUNCTION).expect("lease before shutdown");
    let mut other_lease = provider
        .acquire("other")
        .expect("other lease before shutdown");
    assert_eq!(other_lease.endpoint_url(), "http://10.0.0.2:8080/invoke");
    wait_for_watch(&fixture, 1).await;
    let gate = Arc::new(Gate::new(2));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Gate {
            gate: Arc::clone(&gate),
            response: Box::new(Reply::Json(200, deployment_json(&spec, 3, 1, 1, 1))),
        },
    );
    let before_external_read = fixture.requests().len();
    let shutdown = async {
        wait_until(Duration::from_secs(2), || {
            fixture
                .requests()
                .iter()
                .skip(before_external_read)
                .any(|request| request.method == "GET" && request.path() == DEPLOYMENT_PATH)
        })
        .await;
        provider.shutdown().await;
        provider.shutdown().await;
        assert!(provider.view_for_test().is_none());
        wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
        gate.arrive_and_wait().await;
    };
    let (in_flight, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(external.get(RESOURCE_NAME), shutdown)
    })
    .await
    .expect("shutdown and external GET must finish");
    assert_eq!(in_flight.unwrap().spec.unwrap().replicas, Some(3));
    assert!(provider.acquire(FUNCTION).is_none());
    assert!(provider.acquire("other").is_none());
    assert!(
        !lease.mark_dispatched(),
        "owner shutdown must close the pool behind an external lease"
    );
    assert!(!other_lease.mark_dispatched());
    lease.release();
    other_lease.release();
    drop(provider);
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 5, 1, 2, 2)),
    );
    let fresh = tokio::time::timeout(Duration::from_secs(2), external.get(RESOURCE_NAME))
        .await
        .expect("external client remains usable after provider drop")
        .unwrap();
    assert_eq!(fresh.spec.unwrap().replicas, Some(5));
    fixture.shutdown().await;
}

#[tokio::test]
async fn drop_closes_pools_and_watch_even_with_an_external_lease() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);

    provider.provision(&spec).await.expect("provision succeeds");
    let mut lease = provider.acquire(FUNCTION).expect("lease before drop");
    drop(provider);
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    assert!(
        !lease.mark_dispatched(),
        "owner Drop must close the pool behind an external lease"
    );
    lease.release();
    fixture.shutdown().await;
}

#[tokio::test]
async fn cancelled_shutdown_closes_watch_and_keeps_client_usable() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(4), Some(30_000));
    provision_replies(&fixture, &spec);
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, 1, 1, 1)),
    );
    let provider = provider(&fixture);

    provider.provision(&spec).await.expect("provision succeeds");
    wait_for_watch(&fixture, 1).await;

    let mut shutdown = Box::pin(provider.shutdown());
    assert!(
        poll!(&mut shutdown).is_pending(),
        "shutdown must reach the observer join"
    );
    drop(shutdown);

    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    assert!(provider.acquire(FUNCTION).is_none());
    let status = provider
        .replica_status(FUNCTION)
        .await
        .expect("client remains usable after cancelled shutdown");
    assert_eq!(
        status,
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 0,
        }
    );
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn default_and_minimum_limits_are_independent_of_outer_capacity() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(None, Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);
    provider.provision(&spec).await.expect("provision succeeds");

    let mut leases = Vec::new();
    for _ in 0..4 {
        leases.push(
            provider
                .acquire(FUNCTION)
                .expect("default per-Pod limit is four"),
        );
    }
    assert!(
        provider.acquire(FUNCTION).is_none(),
        "global default limit is four"
    );
    for lease in &mut leases {
        lease.release();
    }
    assert!(
        provider.acquire(FUNCTION).is_some(),
        "release frees admission"
    );

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn zero_concurrency_is_clamped_to_one() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "echo-slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.1"], Some(true))],
            "1",
        )],
        Vec::new(),
        Some(Arc::clone(&hold)),
    );
    let spec = spec(Some(0), Some(30_000));
    provision_replies(&fixture, &spec);
    let provider = provider(&fixture);
    provider.provision(&spec).await.expect("provision succeeds");

    let mut lease = provider.acquire(FUNCTION).expect("one slot");
    assert!(
        provider.acquire(FUNCTION).is_none(),
        "per-Pod minimum is one"
    );
    lease.release();

    provider.shutdown().await;
    wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

#[test]
fn corrected_pool_limit_caps_at_i32_max() {
    let rows = [
        (0usize, 4i32, 1usize),
        (2, 4, 8),
        (1, i32::MAX, i32::MAX as usize),
        (2, 1_073_741_823, 2_147_483_646),
        (2, 1_073_741_824, i32::MAX as usize),
        (2, i32::MAX, i32::MAX as usize),
        (usize::MAX, 4, i32::MAX as usize),
    ];
    for (backends, per_pod, expected) in rows {
        assert_eq!(pool_global_limit(backends, per_pod), expected);
    }
}

#[tokio::test]
async fn corrected_pool_limit_rows_match_actual_admission() {
    for (per_pod, second_expected) in [
        (4i32, true),
        (1_073_741_823, true),
        (1_073_741_824, true),
        (i32::MAX, true),
    ] {
        let fixture = Fixture::start().await;
        let hold = Arc::new(AtomicUsize::new(0));
        set_initial_view(
            &fixture,
            vec![slice_json(
                "echo-slice",
                RESOURCE_NAME,
                vec![
                    endpoint(&["10.0.0.1"], Some(true)),
                    endpoint(&["10.0.0.2"], Some(true)),
                ],
                "1",
            )],
            Vec::new(),
            Some(Arc::clone(&hold)),
        );
        let spec = spec(Some(per_pod), Some(30_000));
        provision_replies(&fixture, &spec);
        let provider = provider(&fixture);
        provider.provision(&spec).await.expect("provision succeeds");

        let mut first = provider.acquire(FUNCTION).expect("first admission");
        let second = provider.acquire(FUNCTION);
        assert_eq!(
            second.is_some(),
            second_expected,
            "per-Pod {per_pod}, global {}",
            pool_global_limit(2, per_pod)
        );
        if let Some(mut second) = second {
            second.release();
        }
        first.release();

        provider.shutdown().await;
        wait_until(Duration::from_secs(2), || hold.load(Ordering::SeqCst) == 1).await;
        fixture.shutdown().await;
    }
}

#[path = "managed_lifecycle.rs"]
mod managed_lifecycle;

#[path = "kubernetes_limits.rs"]
mod limits;

#[tokio::test]
async fn rollout_waits_for_current_template_status_and_routes() {
    let fixture = Fixture::start().await;
    let hold = Arc::new(AtomicUsize::new(0));
    set_initial_view(
        &fixture,
        vec![slice_json(
            "slice",
            RESOURCE_NAME,
            vec![endpoint(&["10.0.0.2"], Some(true))],
            "1",
        )],
        vec![],
        Some(Arc::clone(&hold)),
    );
    let desired = spec(Some(1), Some(30_000));
    provision_replies(&fixture, &desired);
    let provider = provider(&fixture);
    provider.provision(&desired).await.unwrap();
    let mut rolled = deployment_json(&desired, 1, 1, 2, 2);
    rolled["status"] =
        json!({"replicas":1,"updatedReplicas":1,"availableReplicas":1,"observedGeneration":2});
    for (field, stale) in [
        ("observedGeneration", 1),
        ("replicas", 2),
        ("updatedReplicas", 0),
        ("availableReplicas", 0),
    ] {
        let mut pending = rolled.clone();
        pending["status"][field] = json!(stale);
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, pending));
    }
    for (field, stale) in [("image", json!("old")), ("env", json!([]))] {
        let mut pending = rolled.clone();
        pending["spec"]["template"]["spec"]["containers"][0][field] = stale;
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, pending));
    }
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, rolled));
    for ip in ["10.0.0.1", "10.0.0.2"] {
        fixture.push_contains(
            "GET",
            "pods?&labelSelector=function%3Decho",
            Reply::Json(
                200,
                json!({
                    "apiVersion": "v1", "kind": "PodList", "metadata": {},
                    "items": [{"metadata": {}, "status": {"podIP": ip}}]
                }),
            ),
        );
    }
    tokio::time::timeout(Duration::from_secs(5), provider.await_rollout(&desired))
        .await
        .unwrap()
        .unwrap();
    let requests = fixture.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.method == "GET" && r.path() == DEPLOYMENT_PATH)
            .count(),
        8
    );
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.method == "GET" && r.path().starts_with(VALIDATION_PODS))
            .count(),
        2
    );
    provider.shutdown().await;
    fixture.shutdown().await;
}
