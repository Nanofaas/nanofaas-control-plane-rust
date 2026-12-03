//! Private typed Kubernetes deletion primitive tests.
//!
//! Uses the shared loopback HTTP/1.1 fixture: real kube Client over TCP,
//! recorded method/path/content-type/body, independently scripted responses.

use std::net::SocketAddr;
use std::time::Duration;

use kube::{Client, Config};

use crate::kubernetes_http_fixture::{Fixture, RecordedRequest, Reply};
use crate::kubernetes_resource_manager::{
    DeprovisionFailure, KubernetesResourceManager, OwnedResourceKind, PartialDeprovision,
};

const NAMESPACE: &str = "edge-ns";
const FUNCTION: &str = "echo";
const RESOURCE_NAME: &str = "fn-echo";

const HPA_PATH: &str = "/apis/autoscaling/v2/namespaces/edge-ns/horizontalpodautoscalers/fn-echo";
const SERVICE_PATH: &str = "/api/v1/namespaces/edge-ns/services/fn-echo";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/edge-ns/deployments/fn-echo";

const BACKGROUND_DELETE_BODY: &[u8] = br#"{"propagationPolicy":"Background"}"#;

fn client(addr: SocketAddr, read_timeout: Duration) -> Client {
    let mut config = Config::new(format!("http://{addr}").parse().expect("fixture URL"));
    config.default_namespace = NAMESPACE.to_string();
    config.connect_timeout = Some(Duration::from_secs(2));
    config.write_timeout = Some(Duration::from_secs(2));
    config.read_timeout = Some(read_timeout);
    config.default_retry = false;
    config.accept_invalid_certs = false;
    Client::try_from(config).expect("explicit test client")
}

fn manager(addr: SocketAddr) -> KubernetesResourceManager {
    KubernetesResourceManager::new(client(addr, Duration::from_secs(2)), NAMESPACE)
}

fn assert_exact_deletes(requests: &[RecordedRequest]) {
    assert_eq!(
        requests.len(),
        3,
        "expected exactly three deletes, got {requests:#?}"
    );
    let expected = [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH];
    for (request, expected_path) in requests.iter().zip(expected) {
        assert_eq!(request.method, "DELETE", "{request:#?}");
        assert_eq!(request.path(), expected_path, "{request:#?}");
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
}

fn failure(outcome: &PartialDeprovision, resource: OwnedResourceKind) -> &DeprovisionFailure {
    outcome
        .failures
        .iter()
        .find(|failure| failure.resource == resource)
        .unwrap_or_else(|| panic!("no failure for {resource:?}: {outcome:#?}"))
}

fn assert_api_failure(failure: &DeprovisionFailure, expected_code: u16, expected_reason: &str) {
    assert_eq!(failure.namespace, NAMESPACE);
    assert_eq!(failure.name, RESOURCE_NAME);
    match &failure.error {
        kube::Error::Api(status) => {
            assert_eq!(status.code, expected_code);
            assert_eq!(status.reason, expected_reason);
            assert_eq!(
                status.message,
                format!("synthetic kubernetes failure {expected_code}")
            );
        }
        other => panic!("expected an API failure, got {other:?}"),
    }
}

fn assert_transport_failure(failure: &DeprovisionFailure) {
    assert!(
        matches!(
            failure.error,
            kube::Error::HyperError(_) | kube::Error::Service(_)
        ),
        "expected a transport failure, got {:?}",
        failure.error
    );
    assert!(
        std::error::Error::source(&failure.error).is_some(),
        "transport failure must retain its underlying cause"
    );
}

#[tokio::test]
async fn deprovision_issues_only_the_three_owned_deletes_in_java_order() {
    let fixture = Fixture::start().await;
    manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect("all resources acknowledged or already absent");

    // Exactly HPA, Service, Deployment, all DELETE: no GET, PATCH, POST,
    // provision or reconcile call can be observed during deletion.
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn not_found_counts_as_already_cleaned() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(404));
    fixture.set_reply(SERVICE_PATH, Reply::Status(404));
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(404));

    manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect("all resources acknowledged or already absent");

    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn failure_on_first_resource_still_attempts_the_others() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(500));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::HorizontalPodAutoscaler);
    assert_api_failure(failure, 500, "InternalError");
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn failure_on_middle_resource_still_attempts_the_others() {
    let fixture = Fixture::start().await;
    fixture.set_reply(SERVICE_PATH, Reply::Status(503));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::Service);
    assert_api_failure(failure, 503, "ServiceUnavailable");
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn failure_on_last_resource_is_reported_after_all_attempts() {
    let fixture = Fixture::start().await;
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(500));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::Deployment);
    assert_api_failure(failure, 500, "InternalError");
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn multiple_api_failures_are_all_collected() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(500));
    fixture.set_reply(SERVICE_PATH, Reply::Status(503));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 2, "{outcome:#?}");
    assert_api_failure(
        failure(&outcome, OwnedResourceKind::HorizontalPodAutoscaler),
        500,
        "InternalError",
    );
    assert_api_failure(
        failure(&outcome, OwnedResourceKind::Service),
        503,
        "ServiceUnavailable",
    );
    assert_eq!(
        outcome.remaining_resources(),
        [
            "horizontalpodautoscaler/edge-ns/fn-echo".to_string(),
            "service/edge-ns/fn-echo".to_string(),
        ]
    );
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn all_api_failures_are_collected_without_short_circuit() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(500));
    fixture.set_reply(SERVICE_PATH, Reply::Status(500));
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(500));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 3, "{outcome:#?}");
    for resource in [
        OwnedResourceKind::HorizontalPodAutoscaler,
        OwnedResourceKind::Service,
        OwnedResourceKind::Deployment,
    ] {
        assert_api_failure(failure(&outcome, resource), 500, "InternalError");
    }
    assert_eq!(outcome.remaining_resources().len(), 3);
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn transport_failure_is_preserved_and_other_deletes_still_run() {
    let fixture = Fixture::start().await;
    fixture.set_reply(SERVICE_PATH, Reply::Close);

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::Service);
    assert_transport_failure(failure);
    // The server observed all three requests, so the transport failure did not
    // stop the remaining deletes.
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn read_timeout_is_bounded_and_other_deletes_still_run() {
    let fixture = Fixture::start().await;
    fixture.set_reply(SERVICE_PATH, Reply::Hold);
    let manager =
        KubernetesResourceManager::new(client(fixture.addr, Duration::from_millis(200)), NAMESPACE);

    let outcome = tokio::time::timeout(Duration::from_secs(5), manager.deprovision(FUNCTION))
        .await
        .expect("deprovision must be bounded by the configured read timeout")
        .expect_err("timeout must preserve an uncertain resource");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::Service);
    assert_transport_failure(failure);
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn retry_after_partial_success_repeats_all_deletes_and_404_is_clean() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(200));
    fixture.set_reply(SERVICE_PATH, Reply::Status(500));
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(200));
    let manager = manager(fixture.addr);

    let first = manager
        .deprovision(FUNCTION)
        .await
        .expect_err("first cleanup is partial");
    assert_eq!(first.failures.len(), 1, "{first:#?}");
    assert_api_failure(
        failure(&first, OwnedResourceKind::Service),
        500,
        "InternalError",
    );
    assert_exact_deletes(&fixture.requests());

    // Resources acknowledged by the first attempt now report 404; the failed
    // Service is retried and also reports 404. All three DELETEs repeat.
    fixture.set_reply(HPA_PATH, Reply::Status(404));
    fixture.set_reply(SERVICE_PATH, Reply::Status(404));
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(404));

    manager
        .deprovision(FUNCTION)
        .await
        .expect("retry completes cleanup");
    let requests = fixture.requests();
    assert_eq!(requests.len(), 6, "{requests:#?}");
    assert_exact_deletes(&requests[..3]);
    assert_exact_deletes(&requests[3..]);
    fixture.shutdown().await;
}
