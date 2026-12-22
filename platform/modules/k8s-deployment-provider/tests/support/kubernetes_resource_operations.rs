//! Private Kubernetes provision/reconcile/scale/replica-status tests.
//!
//! Every scenario drives a real `kube::Client` over a loopback HTTP fixture
//! with independently scripted responses and full request method/path/body
//! assertions.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use k8s_openapi::api::apps::v1::{Deployment, DeploymentStatus};
use k8s_openapi::api::autoscaling::v2::HorizontalPodAutoscaler;
use k8s_openapi::api::core::v1::Service;
use kube::{Client, Config};
use nanofaas_protocol::{
    ExecutionMode, FunctionSpec, ResourceQuantity, ResourceSpec, RuntimeMode, ScalingConfig,
    ScalingMetric, ScalingStrategy,
};
use serde_json::{Value, json};

use crate::deployment_result::{ImageValidationError, ReplicaStatus};
use crate::kubernetes_http_fixture::{Fixture, RecordedRequest, Reply};
use crate::kubernetes_resource_manager::{
    DeprovisionFailure, KubernetesResourceManager, OwnedResourceKind, ResourceOperationError,
};
use crate::kubernetes_resources::{BuildError, KubernetesResourceBuilder};

const NAMESPACE: &str = "edge-ns";
const FUNCTION: &str = "echo";
const RESOURCE_NAME: &str = "fn-echo";

const DEPLOYMENT_COLLECTION: &str = "/apis/apps/v1/namespaces/edge-ns/deployments";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/edge-ns/deployments/fn-echo";
const SERVICE_COLLECTION: &str = "/api/v1/namespaces/edge-ns/services";
const SERVICE_PATH: &str = "/api/v1/namespaces/edge-ns/services/fn-echo";
const HPA_COLLECTION: &str = "/apis/autoscaling/v2/namespaces/edge-ns/horizontalpodautoscalers";
const HPA_PATH: &str = "/apis/autoscaling/v2/namespaces/edge-ns/horizontalpodautoscalers/fn-echo";
const SCALE_PATH: &str = "/apis/apps/v1/namespaces/edge-ns/deployments/fn-echo/scale";

const BACKGROUND_DELETE_BODY: &[u8] = br#"{"propagationPolicy":"Background"}"#;
const PODS: &str = "/api/v1/namespaces/edge-ns/pods";
const VALIDATION_POD: &str = "/api/v1/namespaces/edge-ns/pods/imgval-echo";

#[tokio::test]
async fn image_validation_create_conflict_never_deletes_the_existing_pod() {
    let fixture = Fixture::start().await;
    fixture.push("POST", PODS, Reply::Status(409));
    let result = manager(fixture.addr)
        .validate_image(
            &builder(),
            &spec(ScalingStrategy::Internal, 1, 3),
            NAMESPACE,
        )
        .await;
    assert!(matches!(result, Err(ImageValidationError::Backend)));
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path(), PODS);
    fixture.shutdown().await;
}

#[tokio::test]
async fn image_validation_cleans_up_only_the_acknowledged_pod_uid() {
    let fixture = Fixture::start().await;
    let pod = json!({
        "apiVersion":"v1","kind":"Pod","metadata":{"name":"imgval-echo","uid":"original"}
    });
    fixture.push("POST", PODS, Reply::Json(201, pod.clone()));
    let mut waiting = pod;
    waiting["status"] = json!({
        "containerStatuses":[{
            "name":"validate", "image":"nanofaas/echo:1", "imageID":"",
            "ready":false, "restartCount":0,
            "state":{"waiting":{"reason":"ErrImagePull","message":"manifest unknown"}}
        }]
    });
    fixture.push("GET", VALIDATION_POD, Reply::Json(200, waiting));
    fixture.push("DELETE", VALIDATION_POD, Reply::Status(409));
    let mut function = spec(ScalingStrategy::Internal, 1, 3);
    function.image_pull_secrets = Some(vec![None, Some("  edge-registry  ".into())]);
    let result = manager(fixture.addr)
        .validate_image(
            &KubernetesResourceBuilder::new(Some("Never")),
            &function,
            NAMESPACE,
        )
        .await;
    assert!(matches!(result, Err(ImageValidationError::NotFound)));
    let requests = fixture.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.method.as_str())
            .collect::<Vec<_>>(),
        ["POST", "GET", "DELETE"]
    );
    assert_eq!(
        requests[0].json()["spec"]["containers"][0]["imagePullPolicy"],
        "Never"
    );
    assert_eq!(
        requests[0].json()["spec"]["imagePullSecrets"],
        json!([{"name":"edge-registry"}])
    );
    assert_eq!(requests[2].json()["preconditions"]["uid"], "original");
    fixture.shutdown().await;
}

#[tokio::test]
async fn image_validation_does_not_consume_a_replacement_pod_status() {
    let fixture = Fixture::start().await;
    let created = json!({
        "apiVersion":"v1","kind":"Pod","metadata":{"name":"imgval-echo","uid":"original"}
    });
    fixture.push("POST", PODS, Reply::Json(201, created.clone()));
    let mut running = created;
    running["status"] = json!({"phase":"Running"});
    let manager = manager(fixture.addr);
    let builder = KubernetesResourceBuilder::new(Some("IfNotPresent"));
    let function = spec(ScalingStrategy::Internal, 1, 3);

    fixture.push("GET", VALIDATION_POD, Reply::Json(200, running.clone()));
    fixture.push("DELETE", VALIDATION_POD, Reply::Json(200, running.clone()));
    assert!(
        manager
            .validate_image(&builder, &function, NAMESPACE)
            .await
            .is_ok()
    );
    let requests = fixture.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| (request.method.as_str(), request.path()))
            .collect::<Vec<_>>(),
        [
            ("POST", PODS),
            ("GET", VALIDATION_POD),
            ("DELETE", VALIDATION_POD)
        ]
    );
    assert_eq!(
        requests[0].json()["spec"]["containers"][0]["imagePullPolicy"],
        "IfNotPresent"
    );
    assert_eq!(requests[2].json()["preconditions"]["uid"], "original");
    running["metadata"]["uid"] = json!("replacement");
    fixture.push(
        "POST",
        PODS,
        Reply::Json(
            201,
            json!({
                "apiVersion":"v1","kind":"Pod","metadata":{"name":"imgval-echo","uid":"original"}
            }),
        ),
    );
    fixture.push("GET", VALIDATION_POD, Reply::Json(200, running));
    let result = manager.validate_image(&builder, &function, NAMESPACE).await;
    assert!(matches!(result, Err(ImageValidationError::InvalidIdentity)));
    assert_eq!(
        fixture.requests()[5].json()["preconditions"]["uid"],
        "original"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn image_validation_distinguishes_auth_invalid_names_and_never_pull() {
    let fixture = Fixture::start().await;
    let pod = json!({
        "apiVersion":"v1","kind":"Pod","metadata":{"name":"imgval-echo","uid":"original"}
    });
    let manager = manager(fixture.addr);
    let function = spec(ScalingStrategy::Internal, 1, 3);
    let cases = [
        (
            "ImagePullBackOff",
            "pull access denied",
            "IfNotPresent",
            ImageValidationError::AuthRequired,
        ),
        (
            "InvalidImageName",
            "invalid image reference",
            "IfNotPresent",
            ImageValidationError::NotFound,
        ),
        (
            "ErrImageNeverPull",
            "image is not present",
            "Never",
            ImageValidationError::NotFound,
        ),
    ];
    for (reason, message, policy, expected) in &cases {
        fixture.push("POST", PODS, Reply::Json(201, pod.clone()));
        let mut waiting = pod.clone();
        waiting["status"] = json!({
            "containerStatuses":[{
                "name":"validate", "image":"nanofaas/echo:1", "imageID":"",
                "ready":false, "restartCount":0,
                "state":{"waiting":{"reason":reason,"message":message}}
            }]
        });
        fixture.push("GET", VALIDATION_POD, Reply::Json(200, waiting));
        fixture.push("DELETE", VALIDATION_POD, Reply::Status(200));
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            manager.validate_image(
                &KubernetesResourceBuilder::new(Some(policy)),
                &function,
                NAMESPACE,
            ),
        )
        .await
        .expect("recognized pull errors should terminate promptly")
        .expect_err(reason);
        assert_eq!(
            std::mem::discriminant(&error),
            std::mem::discriminant(expected),
            "{reason} returned {error:?}, expected {expected:?}"
        );
    }
    let requests = fixture.requests();
    assert_eq!(requests.len(), 9);
    for (requests, (_, _, policy, _)) in requests.chunks_exact(3).zip(cases) {
        assert_eq!(
            requests[0].json()["spec"]["containers"][0]["imagePullPolicy"],
            policy
        );
        assert_eq!(
            (requests[2].method.as_str(), requests[2].path()),
            ("DELETE", VALIDATION_POD)
        );
        assert_eq!(requests[2].json()["preconditions"]["uid"], "original");
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn image_validation_reports_a_pull_error_after_uid_guarded_cleanup() {
    let fixture = Fixture::start().await;
    let mut pod = json!({
        "apiVersion":"v1","kind":"Pod","metadata":{"name":"imgval-echo","uid":"original"}
    });
    fixture.push("POST", PODS, Reply::Json(201, pod.clone()));
    pod["status"] = json!({
        "containerStatuses":[{
            "name":"validate", "image":"nanofaas/echo:1", "imageID":"",
            "ready":false, "restartCount":0,
            "state":{"waiting":{"reason":"ErrImagePull","message":"registry timed out"}}
        }]
    });
    fixture.push("GET", VALIDATION_POD, Reply::Json(200, pod));
    let result = manager(fixture.addr)
        .validate_image(
            &builder(),
            &spec(ScalingStrategy::Internal, 1, 3),
            NAMESPACE,
        )
        .await;
    assert!(
        matches!(result, Err(ImageValidationError::RegistryUnavailable(message)) if message == "ErrImagePull: registry timed out")
    );
    assert_eq!(
        fixture.requests()[2].json()["preconditions"]["uid"],
        "original"
    );
    fixture.shutdown().await;
}

fn spec(strategy: ScalingStrategy, min_replicas: i32, max_replicas: i32) -> FunctionSpec {
    FunctionSpec {
        name: Some(FUNCTION.to_string()),
        image: Some("nanofaas/echo:1".to_string()),
        command: None,
        env: None,
        resources: None,
        timeout_ms: Some(30_000),
        concurrency: Some(4),
        queue_size: Some(100),
        max_retries: Some(3),
        endpoint_url: None,
        execution_mode: Some(ExecutionMode::Deployment),
        runtime_mode: Some(RuntimeMode::Http),
        runtime_command: None,
        scaling_config: Some(ScalingConfig {
            strategy: Some(strategy),
            min_replicas: Some(min_replicas),
            max_replicas: Some(max_replicas),
            metrics: Some(vec![ScalingMetric {
                r#type: Some("cpu".to_string()),
                target: Some("80".to_string()),
                query: None,
            }]),
            concurrency_control: None,
        }),
        image_pull_secrets: None,
        offload: None,
    }
}

fn builder() -> KubernetesResourceBuilder {
    KubernetesResourceBuilder::new(None)
}

fn deployment_for(spec: &FunctionSpec) -> Deployment {
    builder().deployment(spec).expect("deployment")
}

fn service_for(spec: &FunctionSpec) -> Service {
    builder().service(spec)
}

fn hpa_for(spec: &FunctionSpec) -> HorizontalPodAutoscaler {
    builder().hpa(spec).expect("hpa").expect("hpa present")
}

fn as_json<T: serde::Serialize>(resource: &T) -> Value {
    serde_json::to_value(resource).expect("serialize resource")
}

fn deployment_json(
    spec: &FunctionSpec,
    replicas: i32,
    generation: Option<i64>,
    ready_replicas: Option<i32>,
    observed_generation: Option<i64>,
) -> Value {
    let mut deployment = deployment_for(spec);
    if let Some(deployment_spec) = deployment.spec.as_mut() {
        deployment_spec.replicas = Some(replicas);
    }
    deployment.metadata.generation = generation;
    deployment.status = Some(DeploymentStatus {
        ready_replicas,
        observed_generation,
        ..Default::default()
    });
    as_json(&deployment)
}

fn bare_deployment_json() -> Value {
    json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": RESOURCE_NAME, "namespace": NAMESPACE},
    })
}

fn service_json(spec: &FunctionSpec, headless: bool) -> Value {
    let mut service = service_for(spec);
    if !headless && let Some(service_spec) = service.spec.as_mut() {
        service_spec.cluster_ip = Some("10.0.0.1".to_string());
    }
    as_json(&service)
}

fn scale_json(replicas: i32, resource_version: Option<&str>, include_spec: bool) -> Value {
    let mut scale = json!({
        "apiVersion": "autoscaling/v1",
        "kind": "Scale",
        "metadata": {"name": RESOURCE_NAME, "namespace": NAMESPACE},
        "status": {"replicas": 2, "selector": "function=echo"},
    });
    if let Some(resource_version) = resource_version {
        scale["metadata"]["resourceVersion"] = json!(resource_version);
    }
    if include_spec {
        scale["spec"] = json!({"replicas": replicas});
    }
    scale
}

fn client(addr: SocketAddr) -> Client {
    let mut config = Config::new(format!("http://{addr}").parse().expect("fixture URL"));
    config.default_namespace = NAMESPACE.to_string();
    config.connect_timeout = Some(Duration::from_secs(2));
    config.write_timeout = Some(Duration::from_secs(2));
    config.read_timeout = Some(Duration::from_secs(2));
    config.default_retry = false;
    config.accept_invalid_certs = false;
    Client::try_from(config).expect("explicit test client")
}

fn manager(addr: SocketAddr) -> KubernetesResourceManager {
    KubernetesResourceManager::new(client(addr), NAMESPACE)
}

fn objects(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn valid_objects() -> BTreeMap<String, String> {
    objects(&[
        ("namespace", NAMESPACE),
        ("deployment", RESOURCE_NAME),
        ("service", RESOURCE_NAME),
    ])
}

fn assert_requests(requests: &[RecordedRequest], expected: &[(&str, &str)]) {
    assert_eq!(requests.len(), expected.len(), "requests: {requests:#?}");
    for (request, (method, path)) in requests.iter().zip(expected) {
        assert_eq!(request.method, *method, "{request:#?}");
        assert_eq!(request.path(), *path, "{request:#?}");
    }
}

fn assert_json_body(request: &RecordedRequest, expected: &Value) {
    assert_eq!(&request.json(), expected, "{request:#?}");
}

fn assert_background_delete(request: &RecordedRequest) {
    assert_eq!(request.method, "DELETE", "{request:#?}");
    assert_eq!(
        request.content_type.as_deref(),
        Some("application/json"),
        "{request:#?}"
    );
    assert_eq!(
        request.body.as_slice(),
        BACKGROUND_DELETE_BODY,
        "{request:#?}"
    );
}

fn expect_api_error(error: &ResourceOperationError, code: u16, reason: &str) {
    match error {
        ResourceOperationError::Kubernetes(kube::Error::Api(status)) => {
            assert_eq!(status.code, code);
            assert_eq!(status.reason, reason);
            assert_eq!(
                status.message,
                format!("synthetic kubernetes failure {code}")
            );
        }
        other => panic!("expected an API error, got {other:?}"),
    }
}

fn assert_deprovision_api_failure(
    failure: &DeprovisionFailure,
    resource: OwnedResourceKind,
    code: u16,
    reason: &str,
) {
    assert_eq!(failure.resource, resource);
    assert_eq!(failure.namespace, NAMESPACE);
    assert_eq!(failure.name, RESOURCE_NAME);
    match &failure.error {
        kube::Error::Api(status) => {
            assert_eq!(status.code, code);
            assert_eq!(status.reason, reason);
        }
        other => panic!("expected an API failure, got {other:?}"),
    }
}

fn no_writes(requests: &[RecordedRequest]) {
    assert!(
        requests.iter().all(|request| request.method == "GET"),
        "{requests:#?}"
    );
}

// ---------------------------------------------------------------------------
// Provision
// ---------------------------------------------------------------------------

#[tokio::test]
async fn provision_creates_missing_deployment_service_and_hpa() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Hpa, 2, 5);
    let deployment = deployment_for(&spec);
    let service = service_for(&spec);
    let hpa = hpa_for(&spec);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    fixture.push("POST", HPA_COLLECTION, Reply::Json(201, as_json(&hpa)));

    manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect("provision creates all owned resources");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
            ("GET", HPA_PATH),
            ("POST", HPA_COLLECTION),
        ],
    );
    assert_json_body(&requests[1], &as_json(&deployment));
    assert_json_body(&requests[3], &as_json(&service));
    assert_json_body(&requests[5], &as_json(&hpa));
    assert_eq!(
        requests[1].content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(requests[1].json()["spec"]["replicas"], json!(2));
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_patches_existing_resources_with_merge_patch() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Hpa, 2, 5);
    let deployment = deployment_for(&spec);
    let service = service_for(&spec);
    let hpa = hpa_for(&spec);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, as_json(&deployment)),
    );
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(200, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Json(200, as_json(&service)));
    fixture.push("PATCH", SERVICE_PATH, Reply::Json(200, as_json(&service)));
    fixture.push("GET", HPA_PATH, Reply::Json(200, as_json(&hpa)));
    fixture.push("PATCH", HPA_PATH, Reply::Json(200, as_json(&hpa)));

    manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect("provision patches existing resources");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("PATCH", SERVICE_PATH),
            ("GET", HPA_PATH),
            ("PATCH", HPA_PATH),
        ],
    );
    for (index, expected) in [
        (1, as_json(&deployment)),
        (3, as_json(&service)),
        (5, as_json(&hpa)),
    ] {
        assert_eq!(
            requests[index].content_type.as_deref(),
            Some("application/merge-patch+json"),
            "{:#?}",
            requests[index]
        );
        assert_json_body(&requests[index], &expected);
    }
    assert!(
        requests
            .iter()
            .all(|request| request.method != "POST" && request.method != "DELETE"),
        "{requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn repeated_provision_and_failed_service_recreation_preserve_the_existing_deployment() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let mut deployment = deployment_for(&spec);
    deployment.metadata.uid = Some("deployment-owned".into());
    let mut service = service_for(&spec);
    service.metadata.uid = Some("service-owned".into());
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    for method in ["GET", "PATCH"] {
        fixture.set_method_reply(
            method,
            DEPLOYMENT_PATH,
            Reply::Json(200, as_json(&deployment)),
        );
    }
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Json(200, as_json(&service)));
    fixture.push("PATCH", SERVICE_PATH, Reply::Json(200, as_json(&service)));
    fixture.set_method_reply("DELETE", HPA_PATH, Reply::Status(404));
    // The third provision discovers that the Service was removed externally.
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push("POST", SERVICE_COLLECTION, Reply::Status(422));

    let manager = manager(fixture.addr);
    manager
        .provision(&builder(), &spec)
        .await
        .expect("first provision creates the pair");
    manager
        .provision(&builder(), &spec)
        .await
        .expect("repeat patches the same pair");
    let error = manager
        .provision(&builder(), &spec)
        .await
        .expect_err("recreating the Service fails");
    expect_api_error(&error, 422, "Unknown");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
            ("DELETE", HPA_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("PATCH", SERVICE_PATH),
            ("DELETE", HPA_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
        ],
    );
    // Neither successful update nor failed Service creation can replace a
    // Deployment UID with a second create or a delete in the actual trace.
    for index in [6, 11] {
        assert_json_body(&requests[index], &as_json(&deployment_for(&spec)));
    }
    assert_json_body(&requests[8], &as_json(&service_for(&spec)));
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_non_hpa_deletes_stale_hpa() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let deployment = deployment_for(&spec);
    let service = service_for(&spec);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));

    manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect("non-HPA provision removes a stale HPA");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
            ("DELETE", HPA_PATH),
        ],
    );
    assert_background_delete(&requests[4]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_replaces_non_headless_service_after_absence() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let deployment = deployment_for(&spec);
    let service = service_for(&spec);
    let non_headless = service_json(&spec, false);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, as_json(&deployment)),
    );
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(200, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Json(200, non_headless.clone()));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(200));
    fixture.push("GET", SERVICE_PATH, Reply::Json(200, non_headless.clone()));
    fixture.push("GET", SERVICE_PATH, Reply::Json(200, non_headless.clone()));
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("DELETE", HPA_PATH, Reply::Status(404));

    manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect("non-headless service is replaced");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("DELETE", SERVICE_PATH),
            ("GET", SERVICE_PATH),
            ("GET", SERVICE_PATH),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
            ("DELETE", HPA_PATH),
        ],
    );
    assert_background_delete(&requests[3]);
    assert_json_body(&requests[7], &as_json(&service));
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_service_absence_timeout_prevents_post() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let deployment = deployment_for(&spec);
    let non_headless = service_json(&spec, false);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    fixture.set_method_reply("GET", SERVICE_PATH, Reply::Json(200, non_headless));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(200));
    // Rollback of the Deployment created by this operation.
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));

    let error = tokio::time::timeout(
        Duration::from_secs(40),
        manager(fixture.addr).provision(&builder(), &spec),
    )
    .await
    .expect("provision is bounded by the service absence deadline")
    .expect_err("service never disappears");

    match error {
        ResourceOperationError::ServiceAbsenceTimeout { namespace, name } => {
            assert_eq!(namespace, NAMESPACE);
            assert_eq!(name, RESOURCE_NAME);
        }
        other => panic!("expected service absence timeout, got {other:?}"),
    }

    let requests = fixture.requests();
    assert_requests(
        &requests[..4],
        &[
            ("GET", DEPLOYMENT_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("GET", SERVICE_PATH),
            ("DELETE", SERVICE_PATH),
        ],
    );
    assert!(
        requests
            .iter()
            .all(|request| !(request.method == "POST" && request.path() == SERVICE_COLLECTION)),
        "no Service POST before 404: {requests:#?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.method == "DELETE" && request.path() == DEPLOYMENT_PATH),
        "created Deployment rollback missing: {requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_build_failure_makes_no_requests() {
    let fixture = Fixture::start().await;
    let mut spec = spec(ScalingStrategy::Internal, 1, 10);
    spec.resources = Some(ResourceSpec {
        requests: Some(ResourceQuantity {
            cpu: Some(serde_json::from_str("1.2345").expect("CPU JSON number")),
            memory_mib: None,
        }),
        limits: None,
    });

    let error = manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect_err("CPU precision must fail before I/O");

    match error {
        ResourceOperationError::Build(BuildError::CpuPrecision) => {}
        other => panic!("expected typed build error, got {other:?}"),
    }
    assert!(fixture.requests().is_empty(), "{:#?}", fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_service_create_failure_rolls_back_only_created_deployment() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let deployment = deployment_for(&spec);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push("POST", SERVICE_COLLECTION, Reply::Status(500));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));

    let error = manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect_err("Service creation fails");
    expect_api_error(&error, 500, "InternalError");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
            ("DELETE", DEPLOYMENT_PATH),
        ],
    );
    assert_background_delete(&requests[4]);
    assert!(
        requests
            .iter()
            .all(|request| !(request.method == "DELETE" && request.path() == SERVICE_PATH)),
        "{requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_hpa_create_failure_rolls_back_created_service_and_deployment() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Hpa, 2, 5);
    let deployment = deployment_for(&spec);
    let service = service_for(&spec);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    fixture.push("POST", HPA_COLLECTION, Reply::Status(500));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(200));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(200));

    let error = manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect_err("HPA creation fails");
    expect_api_error(&error, 500, "InternalError");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
            ("GET", HPA_PATH),
            ("POST", HPA_COLLECTION),
            ("DELETE", SERVICE_PATH),
            ("DELETE", DEPLOYMENT_PATH),
        ],
    );
    assert_background_delete(&requests[6]);
    assert_background_delete(&requests[7]);
    assert!(
        requests
            .iter()
            .all(|request| !(request.method == "DELETE" && request.path() == HPA_PATH)),
        "{requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_cleanup_failures_are_preserved_alongside_the_cause() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Hpa, 2, 5);
    let deployment = deployment_for(&spec);
    let service = service_for(&spec);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    fixture.push("POST", HPA_COLLECTION, Reply::Status(500));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(500));
    fixture.push("DELETE", DEPLOYMENT_PATH, Reply::Status(503));

    let error = manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect_err("HPA creation fails");

    match error {
        ResourceOperationError::ProvisionRollback {
            cause,
            cleanup_failures,
        } => {
            expect_api_error(&cause, 500, "InternalError");
            assert_eq!(cleanup_failures.len(), 2, "{cleanup_failures:#?}");
            assert_deprovision_api_failure(
                &cleanup_failures[0],
                OwnedResourceKind::Service,
                500,
                "InternalError",
            );
            assert_deprovision_api_failure(
                &cleanup_failures[1],
                OwnedResourceKind::Deployment,
                503,
                "ServiceUnavailable",
            );
        }
        other => panic!("expected rollback with cleanup failures, got {other:?}"),
    }

    let requests = fixture.requests();
    assert!(
        requests
            .iter()
            .any(|request| request.method == "DELETE" && request.path() == SERVICE_PATH),
        "Service cleanup was skipped: {requests:#?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.method == "DELETE" && request.path() == DEPLOYMENT_PATH),
        "Deployment cleanup was skipped: {requests:#?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn provision_rollback_never_deletes_patched_existing_resources() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Hpa, 2, 5);
    let deployment = deployment_for(&spec);
    let service = service_for(&spec);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, as_json(&deployment)),
    );
    fixture.push(
        "PATCH",
        DEPLOYMENT_PATH,
        Reply::Json(200, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Json(200, as_json(&service)));
    fixture.push("PATCH", SERVICE_PATH, Reply::Json(200, as_json(&service)));
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    fixture.push("POST", HPA_COLLECTION, Reply::Status(500));

    let error = manager(fixture.addr)
        .provision(&builder(), &spec)
        .await
        .expect_err("HPA creation fails");
    expect_api_error(&error, 500, "InternalError");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("PATCH", SERVICE_PATH),
            ("GET", HPA_PATH),
            ("POST", HPA_COLLECTION),
        ],
    );
    assert!(
        requests.iter().all(|request| request.method != "DELETE"),
        "patched resources must not be deleted: {requests:#?}"
    );
    fixture.shutdown().await;
}

// ---------------------------------------------------------------------------
// Reconcile
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reconcile_rejects_invalid_persisted_names_without_io() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let manager = manager(fixture.addr);
    let cases = [
        objects(&[("deployment", RESOURCE_NAME), ("service", RESOURCE_NAME)]),
        objects(&[
            ("namespace", NAMESPACE),
            ("deployment", RESOURCE_NAME),
            ("service", " "),
        ]),
        objects(&[
            ("namespace", "other"),
            ("deployment", RESOURCE_NAME),
            ("service", RESOURCE_NAME),
        ]),
        objects(&[
            ("namespace", NAMESPACE),
            ("deployment", "fn-other"),
            ("service", RESOURCE_NAME),
        ]),
        objects(&[
            ("namespace", NAMESPACE),
            ("deployment", RESOURCE_NAME),
            ("service", "fn-other"),
        ]),
    ];

    for deployment_objects in cases {
        let error = manager
            .reconcile(&builder(), &spec, 1, &deployment_objects)
            .await
            .expect_err("invalid persisted names must fail before I/O");
        match error {
            ResourceOperationError::InvalidPersistedNames(detail) => {
                assert!(!detail.is_empty(), "invalid-name detail must not be blank");
            }
            other => panic!("expected invalid persisted names, got {other:?}"),
        }
    }
    assert!(fixture.requests().is_empty(), "{:#?}", fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_leaves_healthy_hpa_resources_unchanged() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Hpa, 2, 5);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 2, Some(3), Some(2), Some(3))),
    );
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&spec, true)),
    );
    fixture.push("GET", HPA_PATH, Reply::Json(200, as_json(&hpa_for(&spec))));

    manager(fixture.addr)
        .reconcile(&builder(), &spec, 7, &valid_objects())
        .await
        .expect("healthy HPA resources are left alone");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("GET", HPA_PATH),
        ],
    );
    no_writes(&requests);
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_recreates_missing_hpa_without_resizing_existing_deployment() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Hpa, 2, 5);
    let hpa = as_json(&hpa_for(&spec));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 4, Some(4), Some(1), Some(1))),
    );
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&spec, true)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    fixture.push("POST", HPA_COLLECTION, Reply::Json(201, hpa.clone()));

    manager(fixture.addr)
        .reconcile(&builder(), &spec, 1, &valid_objects())
        .await
        .expect("missing HPA is recreated");
    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("GET", HPA_PATH),
            ("POST", HPA_COLLECTION),
        ],
    );
    assert_json_body(&requests[3], &hpa);
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_leaves_healthy_non_hpa_resources_unchanged() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 4, Some(3), Some(4), Some(3))),
    );
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&spec, true)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));

    manager(fixture.addr)
        .reconcile(&builder(), &spec, 4, &valid_objects())
        .await
        .expect("healthy non-HPA resources are left alone");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("GET", HPA_PATH),
        ],
    );
    no_writes(&requests);
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_removes_callback_from_existing_function_environment() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let mut existing = deployment_json(&spec, 4, Some(3), Some(4), Some(3));
    existing["metadata"]["resourceVersion"] = json!("42");
    let containers = existing["spec"]["template"]["spec"]["containers"]
        .as_array_mut()
        .unwrap();
    containers[0]["env"].as_array_mut().unwrap().extend([
        json!({"name": "CALLBACK_URL", "value": "http://legacy"}),
        json!({"name": "ADDED_BY_OPERATOR", "value": "removed"}),
    ]);
    containers.insert(
        0,
        json!({
            "name": "sidecar", "image": "sidecar:1",
            "env": [{"name": "CALLBACK_URL", "value": "http://sidecar"}],
        }),
    );

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, existing.clone()));
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&spec, true)),
    );
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, existing.clone()));
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Json(200, existing));
    fixture.push("GET", HPA_PATH, Reply::Status(404));

    manager(fixture.addr)
        .reconcile(&builder(), &spec, 4, &valid_objects())
        .await
        .unwrap();

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", HPA_PATH),
        ],
    );
    assert_eq!(
        requests[3].content_type.as_deref(),
        Some("application/json-patch+json")
    );
    // Like Java, the catalog owns the entire function environment, including
    // deletions. The sidecar at index zero and other Pod fields are untouched.
    assert_eq!(
        requests[3].json(),
        json!([
            {"op":"add","path":"/metadata/resourceVersion","value":"42"},
            {"op":"add","path":"/spec/template/spec/containers/1/env","value":builder().environment(&spec)}
        ])
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_reapplies_the_durable_timeout_on_an_existing_deployment() {
    let fixture = Fixture::start().await;
    let previous = spec(ScalingStrategy::Internal, 1, 10);
    let persisted = FunctionSpec {
        timeout_ms: Some(50_000),
        image: Some("nanofaas/echo:2".to_owned()),
        ..previous.clone()
    };
    let mut existing = deployment_json(&previous, 4, Some(3), Some(4), Some(3));
    existing["metadata"]["resourceVersion"] = json!("42");
    let containers = existing["spec"]["template"]["spec"]["containers"]
        .as_array_mut()
        .unwrap();
    containers[0]["env"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "ADDED_BY_OPERATOR", "value": "removed"}));
    containers.insert(0, json!({"name": "sidecar", "image": "sidecar:1"}));

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, existing.clone()));
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&persisted, true)),
    );
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, existing.clone()));
    fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Json(200, existing));
    fixture.push("GET", HPA_PATH, Reply::Status(404));

    manager(fixture.addr)
        .reconcile(&builder(), &persisted, 4, &valid_objects())
        .await
        .unwrap();

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("PATCH", DEPLOYMENT_PATH),
            ("GET", HPA_PATH),
        ],
    );
    assert_eq!(
        requests[3].content_type.as_deref(),
        Some("application/json-patch+json")
    );
    // Like Java, the catalog owns the entire function environment, including
    // deletions. The sidecar at index zero and other Pod fields are untouched.
    assert_eq!(
        requests[3].json(),
        json!([
            {"op":"add","path":"/metadata/resourceVersion","value":"42"},
            {"op":"add","path":"/spec/template/spec/containers/1/image","value":"nanofaas/echo:2"},
            {"op":"add","path":"/spec/template/spec/containers/1/env","value":builder().environment(&persisted)}
        ])
    );
    let patch = requests[3].json();
    let env = patch[2]["value"].as_array().unwrap();
    for name in ["TIMEOUT_MS", "NANOFAAS_HANDLER_TIMEOUT"] {
        assert!(
            env.iter()
                .any(|entry| entry["name"] == name && entry["value"] == "50000")
        );
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_creates_missing_hpa_deployment_with_builder_replicas() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Hpa, 2, 5);
    let deployment = deployment_for(&spec);
    let service = service_for(&spec);
    let hpa = hpa_for(&spec);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    fixture.push("POST", HPA_COLLECTION, Reply::Json(201, as_json(&hpa)));

    manager(fixture.addr)
        .reconcile(&builder(), &spec, 7, &valid_objects())
        .await
        .expect("missing HPA resources are created");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("POST", SERVICE_COLLECTION),
            ("GET", HPA_PATH),
            ("POST", HPA_COLLECTION),
        ],
    );
    assert_eq!(
        requests[2].json()["spec"]["replicas"],
        json!(2),
        "HPA-managed Deployment keeps builder replicas"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_creates_missing_non_hpa_deployment_with_desired_replicas() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let service = service_for(&spec);
    let mut deployment = deployment_for(&spec);
    if let Some(deployment_spec) = deployment.spec.as_mut() {
        deployment_spec.replicas = Some(5);
    }

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, as_json(&deployment)),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));

    manager(fixture.addr)
        .reconcile(&builder(), &spec, 5, &valid_objects())
        .await
        .expect("missing non-HPA resources are created");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("POST", SERVICE_COLLECTION),
            ("GET", HPA_PATH),
        ],
    );
    assert_eq!(requests[2].json()["spec"]["replicas"], json!(5));
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_scales_mismatched_non_hpa_deployment() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let manager = manager(fixture.addr);

    for (current, desired) in [(1, 0), (0, 4)] {
        fixture.push(
            "GET",
            DEPLOYMENT_PATH,
            Reply::Json(
                200,
                deployment_json(&spec, current, Some(3), Some(current), Some(3)),
            ),
        );
        fixture.push(
            "GET",
            SERVICE_PATH,
            Reply::Json(200, service_json(&spec, true)),
        );
        fixture.push(
            "GET",
            SCALE_PATH,
            Reply::Json(200, scale_json(current, Some("42"), true)),
        );
        fixture.push(
            "PUT",
            SCALE_PATH,
            Reply::Json(200, scale_json(desired, Some("43"), true)),
        );
        fixture.push(
            "GET",
            DEPLOYMENT_PATH,
            Reply::Json(
                200,
                deployment_json(&spec, desired, Some(4), Some(desired), Some(4)),
            ),
        );
        fixture.push("GET", HPA_PATH, Reply::Status(404));
        manager
            .reconcile(&builder(), &spec, desired, &valid_objects())
            .await
            .expect("mismatched non-HPA replicas are scaled");
    }

    let requests = fixture.requests();
    let reconcile = [
        ("GET", DEPLOYMENT_PATH),
        ("GET", SERVICE_PATH),
        ("GET", SCALE_PATH),
        ("PUT", SCALE_PATH),
        ("GET", DEPLOYMENT_PATH),
        ("GET", HPA_PATH),
    ];
    assert_requests(&requests, &[reconcile, reconcile].concat());
    for (round, desired) in [0, 4].into_iter().enumerate() {
        let put = &requests[round * reconcile.len() + 3];
        assert_eq!(put.content_type.as_deref(), Some("application/json"));
        let body = put.json();
        assert_eq!(body["spec"]["replicas"], json!(desired));
        assert!(
            body["metadata"].get("resourceVersion").is_none(),
            "resourceVersion must be cleared: {body}"
        );
        assert_eq!(body["metadata"]["name"], json!(RESOURCE_NAME));
        assert_eq!(body["status"]["replicas"], json!(2));
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_replaces_non_headless_service() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let service = service_for(&spec);
    let non_headless = service_json(&spec, false);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 4, Some(3), Some(4), Some(3))),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Json(200, non_headless.clone()));
    fixture.push("DELETE", SERVICE_PATH, Reply::Status(200));
    fixture.push("GET", SERVICE_PATH, Reply::Json(200, non_headless.clone()));
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));

    manager(fixture.addr)
        .reconcile(&builder(), &spec, 4, &valid_objects())
        .await
        .expect("non-headless Service is replaced");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("DELETE", SERVICE_PATH),
            ("GET", SERVICE_PATH),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
            ("GET", HPA_PATH),
        ],
    );
    assert_background_delete(&requests[2]);
    assert_json_body(&requests[5], &as_json(&service));
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_deletes_stale_hpa_for_non_hpa() {
    let fixture = Fixture::start().await;
    let function_spec = spec(ScalingStrategy::Internal, 1, 10);
    let hpa = hpa_for(&spec(ScalingStrategy::Hpa, 1, 5));

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(
            200,
            deployment_json(&function_spec, 4, Some(3), Some(4), Some(3)),
        ),
    );
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&function_spec, true)),
    );
    fixture.push("GET", HPA_PATH, Reply::Json(200, as_json(&hpa)));
    fixture.push("DELETE", HPA_PATH, Reply::Status(200));

    manager(fixture.addr)
        .reconcile(&builder(), &function_spec, 4, &valid_objects())
        .await
        .expect("stale HPA is removed");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("GET", HPA_PATH),
            ("DELETE", HPA_PATH),
        ],
    );
    assert_background_delete(&requests[3]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn reconcile_partial_progress_survives_failure_for_retry() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let created_deployment = deployment_json(&spec, 4, Some(1), None, None);
    let service = service_for(&spec);
    let manager = manager(fixture.addr);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        DEPLOYMENT_COLLECTION,
        Reply::Json(201, created_deployment.clone()),
    );
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push("POST", SERVICE_COLLECTION, Reply::Status(500));

    let error = manager
        .reconcile(&builder(), &spec, 4, &valid_objects())
        .await
        .expect_err("Service creation fails");
    expect_api_error(&error, 500, "InternalError");
    assert_requests(
        &fixture.requests(),
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("POST", DEPLOYMENT_COLLECTION),
            ("POST", SERVICE_COLLECTION),
        ],
    );

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, created_deployment));
    fixture.push("GET", SERVICE_PATH, Reply::Status(404));
    fixture.push(
        "POST",
        SERVICE_COLLECTION,
        Reply::Json(201, as_json(&service)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));

    manager
        .reconcile(&builder(), &spec, 4, &valid_objects())
        .await
        .expect("retry completes reconcile without rolling back progress");

    let requests = fixture.requests();
    assert_eq!(requests.len(), 8, "{requests:#?}");
    assert_requests(
        &requests[4..],
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("POST", SERVICE_COLLECTION),
            ("GET", HPA_PATH),
        ],
    );
    assert!(
        requests.iter().all(|request| request.method != "DELETE"),
        "reconcile never rolls back: {requests:#?}"
    );
    fixture.shutdown().await;
}

// ---------------------------------------------------------------------------
// Scale
// ---------------------------------------------------------------------------

#[tokio::test]
async fn set_replicas_follows_accepted_fabric8_wire() {
    let fixture = Fixture::start().await;

    fixture.push(
        "GET",
        SCALE_PATH,
        Reply::Json(200, scale_json(1, Some("42"), true)),
    );
    fixture.push(
        "PUT",
        SCALE_PATH,
        Reply::Json(200, scale_json(3, Some("43"), true)),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(
            200,
            deployment_json(
                &spec(ScalingStrategy::Internal, 1, 10),
                3,
                Some(4),
                Some(3),
                Some(4),
            ),
        ),
    );

    manager(fixture.addr)
        .set_replicas(FUNCTION, 3)
        .await
        .expect("scale follows the accepted wire");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", SCALE_PATH),
            ("PUT", SCALE_PATH),
            ("GET", DEPLOYMENT_PATH),
        ],
    );
    let put = &requests[1];
    assert_eq!(put.content_type.as_deref(), Some("application/json"));
    let body = put.json();
    assert_eq!(body["spec"]["replicas"], json!(3));
    assert!(
        body["metadata"].get("resourceVersion").is_none(),
        "resourceVersion must be cleared: {body}"
    );
    assert_eq!(body["metadata"]["name"], json!(RESOURCE_NAME));
    assert_eq!(body["status"]["replicas"], json!(2));
    fixture.shutdown().await;
}

#[tokio::test]
async fn set_replicas_handles_absent_scale_spec() {
    let fixture = Fixture::start().await;

    fixture.push(
        "GET",
        SCALE_PATH,
        Reply::Json(200, scale_json(1, Some("7"), false)),
    );
    fixture.push(
        "PUT",
        SCALE_PATH,
        Reply::Json(200, scale_json(3, None, true)),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(
            200,
            deployment_json(
                &spec(ScalingStrategy::Internal, 1, 10),
                3,
                Some(4),
                Some(3),
                Some(4),
            ),
        ),
    );

    manager(fixture.addr)
        .set_replicas(FUNCTION, 3)
        .await
        .expect("absent Scale.spec is created");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", SCALE_PATH),
            ("PUT", SCALE_PATH),
            ("GET", DEPLOYMENT_PATH),
        ],
    );
    let body = requests[1].json();
    assert_eq!(body["spec"]["replicas"], json!(3));
    assert!(body["metadata"].get("resourceVersion").is_none());
    fixture.shutdown().await;
}

#[tokio::test]
async fn set_replicas_stops_on_error() {
    let fixture = Fixture::start().await;

    fixture.push("GET", SCALE_PATH, Reply::Status(500));
    fixture.push(
        "GET",
        SCALE_PATH,
        Reply::Json(200, scale_json(1, None, true)),
    );
    fixture.push("PUT", SCALE_PATH, Reply::Status(500));
    let manager = manager(fixture.addr);

    let first = manager
        .set_replicas(FUNCTION, 3)
        .await
        .expect_err("scale GET fails");
    expect_api_error(&first, 500, "InternalError");

    let second = manager
        .set_replicas(FUNCTION, 3)
        .await
        .expect_err("scale PUT fails");
    expect_api_error(&second, 500, "InternalError");

    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", SCALE_PATH),
            ("GET", SCALE_PATH),
            ("PUT", SCALE_PATH),
        ],
    );
    assert!(
        requests
            .iter()
            .all(|request| request.path() != DEPLOYMENT_PATH),
        "a failed scale must not issue the final Deployment GET: {requests:#?}"
    );
    fixture.shutdown().await;
}

// ---------------------------------------------------------------------------
// Replica status
// ---------------------------------------------------------------------------

#[tokio::test]
async fn replica_status_missing_or_absent_fields_is_zero() {
    let fixture = Fixture::start().await;
    let manager = manager(fixture.addr);

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(404));
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, bare_deployment_json()),
    );

    assert_eq!(
        manager
            .replica_status(FUNCTION)
            .await
            .expect("missing Deployment is zero availability"),
        ReplicaStatus {
            desired_replicas: 0,
            ready_replicas: 0,
        }
    );
    assert_eq!(
        manager
            .replica_status(FUNCTION)
            .await
            .expect("absent spec/status fields are zero"),
        ReplicaStatus {
            desired_replicas: 0,
            ready_replicas: 0,
        }
    );
    assert_requests(
        &fixture.requests(),
        &[("GET", DEPLOYMENT_PATH), ("GET", DEPLOYMENT_PATH)],
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn replica_status_observation_generation_semantics() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let manager = manager(fixture.addr);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 4, Some(3), Some(2), Some(3))),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 4, Some(3), Some(2), Some(2))),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 4, Some(3), Some(2), None)),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 4, None, Some(2), None)),
    );

    assert_eq!(
        manager.replica_status(FUNCTION).await.expect("current"),
        ReplicaStatus {
            desired_replicas: 4,
            ready_replicas: 2,
        }
    );
    assert_eq!(
        manager.replica_status(FUNCTION).await.expect("stale"),
        ReplicaStatus {
            desired_replicas: 4,
            ready_replicas: 0,
        }
    );
    assert_eq!(
        manager
            .replica_status(FUNCTION)
            .await
            .expect("absent observed"),
        ReplicaStatus {
            desired_replicas: 4,
            ready_replicas: 0,
        }
    );
    assert_eq!(
        manager
            .replica_status(FUNCTION)
            .await
            .expect("no generation"),
        ReplicaStatus {
            desired_replicas: 4,
            ready_replicas: 2,
        }
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn replica_status_rejects_negative_values() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);
    let manager = manager(fixture.addr);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, -1, None, Some(2), None)),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, Some(3), Some(-2), Some(3))),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, Some(3), Some(-2), Some(2))),
    );

    match manager
        .replica_status(FUNCTION)
        .await
        .expect_err("negative desired is rejected")
    {
        ResourceOperationError::NegativeReplicaCount {
            desired_replicas,
            ready_replicas,
        } => {
            assert_eq!(desired_replicas, -1);
            assert_eq!(ready_replicas, 2);
        }
        other => panic!("expected negative replica error, got {other:?}"),
    }
    match manager
        .replica_status(FUNCTION)
        .await
        .expect_err("negative ready is rejected when observed")
    {
        ResourceOperationError::NegativeReplicaCount {
            desired_replicas,
            ready_replicas,
        } => {
            assert_eq!(desired_replicas, 1);
            assert_eq!(ready_replicas, -2);
        }
        other => panic!("expected negative replica error, got {other:?}"),
    }
    assert_eq!(
        manager
            .replica_status(FUNCTION)
            .await
            .expect("stale observation forces negative ready to zero"),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 0,
        }
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn replica_status_retains_ready_above_desired() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 1, 10);

    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, deployment_json(&spec, 1, Some(3), Some(3), Some(3))),
    );

    assert_eq!(
        manager(fixture.addr)
            .replica_status(FUNCTION)
            .await
            .expect("ready above desired is retained"),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 3,
        }
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn replica_status_api_failure_is_an_error() {
    let fixture = Fixture::start().await;

    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(500));

    let error = manager(fixture.addr)
        .replica_status(FUNCTION)
        .await
        .expect_err("API failure is not zero availability");
    expect_api_error(&error, 500, "InternalError");
    fixture.shutdown().await;
}

#[tokio::test]
async fn root_reconcile_absent_replicas_is_not_zero() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 0, 10);
    let mut existing = as_json(&deployment_for(&spec));
    existing["spec"].as_object_mut().unwrap().remove("replicas");
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, existing));
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&spec, true)),
    );
    fixture.push(
        "GET",
        SCALE_PATH,
        Reply::Json(200, scale_json(1, Some("7"), true)),
    );
    fixture.push(
        "PUT",
        SCALE_PATH,
        Reply::Json(200, scale_json(0, Some("8"), true)),
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, as_json(&deployment_for(&spec))),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    manager(fixture.addr)
        .reconcile(&builder(), &spec, 0, &valid_objects())
        .await
        .unwrap();
    let requests = fixture.requests();
    assert_requests(
        &requests,
        &[
            ("GET", DEPLOYMENT_PATH),
            ("GET", SERVICE_PATH),
            ("GET", SCALE_PATH),
            ("PUT", SCALE_PATH),
            ("GET", DEPLOYMENT_PATH),
            ("GET", HPA_PATH),
        ],
    );
    assert_eq!(requests[3].json()["spec"]["replicas"], json!(0));
    fixture.shutdown().await;
}

#[tokio::test]
async fn root_service_absence_error_is_not_absence() {
    for reply in [Reply::Status(500), Reply::Close] {
        let fixture = Fixture::start().await;
        let spec = spec(ScalingStrategy::Internal, 1, 10);
        let deployment = as_json(&deployment_for(&spec));
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment.clone()));
        fixture.push("PATCH", DEPLOYMENT_PATH, Reply::Json(200, deployment));
        fixture.push(
            "GET",
            SERVICE_PATH,
            Reply::Json(200, service_json(&spec, false)),
        );
        fixture.push("DELETE", SERVICE_PATH, Reply::Status(200));
        fixture.push("GET", SERVICE_PATH, reply);
        let error = manager(fixture.addr)
            .provision(&builder(), &spec)
            .await
            .expect_err("failed observation is not absence");
        assert!(
            matches!(error, ResourceOperationError::Kubernetes(_)),
            "{error:?}"
        );
        assert_requests(
            &fixture.requests(),
            &[
                ("GET", DEPLOYMENT_PATH),
                ("PATCH", DEPLOYMENT_PATH),
                ("GET", SERVICE_PATH),
                ("DELETE", SERVICE_PATH),
                ("GET", SERVICE_PATH),
            ],
        );
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn root_scale_final_read_failure_is_not_success() {
    let fixture = Fixture::start().await;
    fixture.push(
        "GET",
        SCALE_PATH,
        Reply::Json(200, scale_json(1, Some("7"), true)),
    );
    fixture.push(
        "PUT",
        SCALE_PATH,
        Reply::Json(200, scale_json(3, Some("8"), true)),
    );
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(500));
    let error = manager(fixture.addr)
        .set_replicas(FUNCTION, 3)
        .await
        .expect_err("final read failure propagates");
    expect_api_error(&error, 500, "InternalError");
    assert_requests(
        &fixture.requests(),
        &[
            ("GET", SCALE_PATH),
            ("PUT", SCALE_PATH),
            ("GET", DEPLOYMENT_PATH),
        ],
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn root_reconcile_missing_deployment_spec_fails_before_writes() {
    let fixture = Fixture::start().await;
    let spec = spec(ScalingStrategy::Internal, 0, 10);
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Json(200, bare_deployment_json()),
    );
    fixture.push(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&spec, true)),
    );
    let error = manager(fixture.addr)
        .reconcile(&builder(), &spec, 0, &valid_objects())
        .await
        .expect_err("missing Deployment spec cannot be treated as zero replicas");
    assert!(
        matches!(
            error,
            ResourceOperationError::InvalidResource("Deployment.spec missing")
        ),
        "{error:?}"
    );
    assert_requests(
        &fixture.requests(),
        &[("GET", DEPLOYMENT_PATH), ("GET", SERVICE_PATH)],
    );
    fixture.shutdown().await;
}
