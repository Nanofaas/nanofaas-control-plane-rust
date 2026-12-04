use super::{FakeDocker, ResponseSpec, version_response};
use crate::container_readiness::ReadinessProbe;
use crate::deployment_result::ReplicaStatus;
use crate::docker_engine::{DockerEngineClient, DockerEngineError};
use crate::docker_provider::{DockerProvider, DockerProviderError};
use crate::kubernetes_http_fixture::{Fixture, Reply};
use nanofaas_protocol::FunctionSpec;
use serde_json::{Value, json};
use std::time::Duration;

fn provider_spec() -> FunctionSpec {
    serde_json::from_value(json!({
        "name": "echo",
        "image": "img:latest",
        "command": ["java", "-jar", "app.jar"],
        "env": {"FUNCTION_NAME": "overridden", "WARM": "false", "CUSTOM": "x"},
        "resources": {
            "requests": {"cpu": 0.25, "memoryMiB": 256},
            "limits": {"cpu": 1, "memoryMiB": 512}
        },
        "timeoutMs": 1000,
        "executionMode": "DEPLOYMENT"
    }))
    .expect("provider spec")
}

fn idle_status() -> Value {
    json!({
        "schemaVersion": 1,
        "maxConcurrentHandlers": 1,
        "activeHandlers": 0,
        "physicalReleaseProof": true,
        "incarnation": "process-1"
    })
}

fn busy_status() -> Value {
    json!({
        "schemaVersion": 1,
        "maxConcurrentHandlers": 1,
        "activeHandlers": 1,
        "physicalReleaseProof": true,
        "incarnation": "process-1"
    })
}

async fn provider_for(fake: &FakeDocker, runtime: &Fixture, one_shot: bool) -> DockerProvider {
    let engine = DockerEngineClient::connect(fake.socket())
        .await
        .expect("connect Engine");
    let probe = ReadinessProbe::loopback(runtime.addr.port()).expect("probe");
    let mut provider = DockerProvider::new(
        engine,
        "echo",
        None,
        "nanofaas-echo",
        "nanofaas",
        probe,
        one_shot,
    )
    .expect("provider identity");
    provider.readiness_deadline = Duration::from_millis(200);
    provider.readiness_poll = Duration::from_millis(5);
    provider
}

fn pull_response() -> ResponseSpec {
    ResponseSpec::json(200, r#"{"status":"Pulled"}"#)
}

#[tokio::test]
async fn named_network_provision_publishes_after_the_whole_batch() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let result = provider
        .provision(&provider_spec(), 2, None)
        .await
        .expect("provision");
    assert_eq!(result.endpoint_url, None);
    assert_eq!(result.backend_id, "container-local");
    assert_eq!(
        result
            .deployment_objects
            .get("containerNamePrefix")
            .map(String::as_str),
        Some("nanofaas-echo")
    );
    let target = result
        .deployment_objects
        .get("invocationTargetInstance")
        .expect("invocation target");
    assert_eq!(target.len(), 36);
    assert_eq!(target.as_bytes()[14], b'4');
    assert!(matches!(target.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
    assert_eq!(
        provider.replica_status(2),
        ReplicaStatus {
            desired_replicas: 2,
            ready_replicas: 2
        }
    );
    let requests = fake.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.path.contains("/images/create"))
            .count(),
        1
    );
    let first: Value = serde_json::from_slice(&requests[2].body).expect("create body");
    assert_eq!(first["HostConfig"]["NetworkMode"], "nanofaas");
    assert!(first["HostConfig"].get("PortBindings").is_none());
    assert_eq!(first["HostConfig"]["CpuShares"], 256);
    assert_eq!(first["HostConfig"]["NanoCpus"], 1_000_000_000i64);
    assert_eq!(first["HostConfig"]["Memory"], 536_870_912i64);
    assert_eq!(first["Labels"]["io.nanofaas.function"], "echo");
    assert_eq!(first["Labels"]["io.nanofaas.replica"], "1");
    assert_eq!(first["Cmd"], json!(["java", "-jar", "app.jar"]));
    let env = first["Env"].as_array().expect("env");
    assert!(env.contains(&json!("FUNCTION_NAME=echo")));
    assert!(env.contains(&json!("WARM=true")));
    assert!(env.contains(&json!("CUSTOM=x")));
    assert!(!env.contains(&json!("FUNCTION_NAME=overridden")));
    runtime.shutdown().await;
}

#[tokio::test]
async fn provision_is_idempotent_after_publication() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let first = tokio::time::timeout(
        Duration::from_secs(2),
        provider.provision(&provider_spec(), 1, None),
    )
    .await
    .expect("idempotent provision must not self-lock")
    .expect("first provision");
    let before = fake.requests().len();
    let second = tokio::time::timeout(
        Duration::from_secs(2),
        provider.provision(&provider_spec(), 1, None),
    )
    .await
    .expect("idempotent provision must not self-lock")
    .expect("idempotent provision");
    assert_eq!(fake.requests().len(), before);
    assert_eq!(
        first.deployment_objects.get("invocationTargetInstance"),
        second.deployment_objects.get("invocationTargetInstance")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn zero_desired_provision_does_not_pull_or_create() {
    let fake = FakeDocker::start(vec![version_response()]).await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let result = tokio::time::timeout(
        Duration::from_secs(2),
        provider.provision(&provider_spec(), 0, None),
    )
    .await
    .expect("zero provision must not self-lock")
    .expect("zero provision");
    assert_eq!(result.endpoint_url, None);
    assert_eq!(fake.requests().len(), 1);
    runtime.shutdown().await;
}

#[tokio::test]
async fn function_metadata_mismatch_is_rejected_before_io() {
    let fake = FakeDocker::start(vec![version_response()]).await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;
    let mut spec = provider_spec();
    spec.name = Some("other".to_owned());

    let error = provider
        .provision(&spec, 1, None)
        .await
        .expect_err("name mismatch");
    assert!(matches!(error, DockerProviderError::InvalidSpec(_)));
    assert_eq!(fake.requests().len(), 1);
    runtime.shutdown().await;
}

#[tokio::test]
async fn conflict_rolls_back_only_created_ids() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(409, r#"{"message":"Conflict"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 2, None)
        .await
        .expect_err("conflict");
    assert!(matches!(
        error,
        DockerProviderError::Engine(DockerEngineError::Conflict)
    ));
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(deletes, vec!["/v1.44/containers/id-1?force=1"]);
    runtime.shutdown().await;
}

#[tokio::test]
async fn failed_start_rolls_back_the_acknowledged_id() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::json(500, r#"{"message":"start failed"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect_err("start failure");
    assert!(matches!(
        error,
        DockerProviderError::Engine(DockerEngineError::StartFailed { id, .. }) if id == "id-1"
    ));
    assert!(
        fake.requests()
            .iter()
            .any(|request| request.path == "/v1.44/containers/id-1?force=1")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn failed_rollback_retains_non_routable_residual_ids() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::json(500, r#"{"message":"start failed"}"#),
        ResponseSpec::json(500, r#"{"message":"remove failed"}"#),
        ResponseSpec::json(500, r#"{"message":"list failed"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect_err("start failure");
    assert!(matches!(
        error,
        DockerProviderError::Rollback { residual_ids, .. }
            if residual_ids == vec!["id-1".to_string()]
    ));
    assert_eq!(
        provider.replica_status(1),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 0
        }
    );
    let before = fake.requests().len();
    let next = provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect_err("pending removal refuses provision");
    assert!(matches!(next, DockerProviderError::InvalidSpec(_)));
    let reconcile = provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect_err("pending removal refuses reconcile before I/O");
    assert!(matches!(reconcile, DockerProviderError::InvalidSpec(_)));
    assert_eq!(fake.requests().len(), before);

    // A later discovery failure still attempts the known residual ID.
    let cleanup = provider
        .deprovision()
        .await
        .expect_err("discovery failure remains pending");
    assert!(matches!(cleanup, DockerProviderError::Cleanup(_)));
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        vec![
            "/v1.44/containers/id-1?force=1",
            "/v1.44/containers/id-1?force=1"
        ]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn retry_delete_preserves_distinct_ids_for_the_same_replica_index() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"original"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(
            200,
            r#"[{"Id":"replacement","Names":["/nanofaas-echo-r1"],"State":"running"}]"#,
        ),
        ResponseSpec::json(500, r#"{"message":"remove original failed"}"#),
        ResponseSpec::json(500, r#"{"message":"remove replacement failed"}"#),
        ResponseSpec::json(500, r#"{"message":"list failed"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;
    let spec = provider_spec();
    provider.provision(&spec, 1, None).await.unwrap();

    let error = provider.deprovision().await.unwrap_err();
    assert!(matches!(error, DockerProviderError::Cleanup(failures) if failures.len() == 2));
    assert_eq!(provider.replica_status(1).ready_replicas, 0);

    let error = provider.deprovision().await.unwrap_err();
    assert!(matches!(error, DockerProviderError::Cleanup(failures) if failures.len() == 1));
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        [
            "/v1.44/containers/original?force=1",
            "/v1.44/containers/replacement?force=1",
            "/v1.44/containers/original?force=1",
            "/v1.44/containers/replacement?force=1",
        ]
    );

    provider.deprovision().await.unwrap();
    provider.provision(&spec, 0, None).await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn failed_second_readiness_does_not_publish_the_batch() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/health", Reply::Hold);
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 2, None)
        .await
        .expect_err("second readiness fails");
    assert!(
        matches!(error, DockerProviderError::ReadinessFailed(_)),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        provider.replica_status(2),
        ReplicaStatus {
            desired_replicas: 2,
            ready_replicas: 0
        }
    );
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(
        deletes,
        vec![
            "/v1.44/containers/id-2?force=1",
            "/v1.44/containers/id-1?force=1"
        ]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn newly_started_one_shot_requires_idle_proof_before_ready() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, busy_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect_err("busy runtime is not ready");
    assert!(matches!(
        error,
        DockerProviderError::AdoptionProofMissing(_)
    ));
    assert_eq!(
        provider.replica_status(1),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 0
        }
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_adopts_with_idle_proof_and_creates_missing_replica() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-2"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let result = provider
        .reconcile(&provider_spec(), 2, None)
        .await
        .expect("reconcile");
    assert_eq!(result.endpoint_url, None);
    assert_eq!(
        provider.replica_status(2),
        ReplicaStatus {
            desired_replicas: 2,
            ready_replicas: 2
        }
    );
    assert_eq!(
        fake.requests()
            .iter()
            .filter(|request| request.path.contains("/images/create"))
            .count(),
        1
    );
    assert!(
        fake.requests()
            .iter()
            .any(|request| request.path.contains("name=nanofaas-echo-r2"))
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn successful_empty_discovery_replaces_stale_state() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-1"}"#),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        pull_response(),
        ResponseSpec::json(201, r#"{"Id":"id-new"}"#),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    provider
        .provision(&provider_spec(), 1, None)
        .await
        .expect("initial provision");
    provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect("reconcile replaces stale observation");
    let creates: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.path.contains("/containers/create"))
        .map(|request| request.path)
        .collect();
    assert_eq!(
        creates,
        vec![
            "/v1.44/containers/create?name=nanofaas-echo-r1",
            "/v1.44/containers/create?name=nanofaas-echo-r1"
        ]
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_discovery_failure_does_not_mutate() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(500, r#"{"message":"list failed"}"#),
    ])
    .await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect_err("discovery failure");
    assert!(matches!(
        error,
        DockerProviderError::Engine(DockerEngineError::Status { status: 500, .. })
    ));
    assert!(!fake.requests().iter().any(|request| {
        request.method == "DELETE" || request.path.contains("/containers/create")
    }));
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_one_shot_proof_missing_does_not_mutate() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/runtime/status", Reply::Json(200, busy_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect_err("busy runtime cannot be adopted");
    assert!(matches!(
        error,
        DockerProviderError::AdoptionProofMissing(_)
    ));
    assert!(!fake.requests().iter().any(|request| {
        request.method == "DELETE" || request.path.contains("/containers/create")
    }));
    runtime.shutdown().await;
}

#[tokio::test]
async fn stopped_one_shot_discovery_is_rejected_before_mutation() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[
                {"Id":"id-2","Names":["/nanofaas-echo-r2"],"State":"exited","Ports":[]},
                {"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}
            ]"#,
        ),
    ])
    .await;
    let runtime = Fixture::start().await;
    let provider = provider_for(&fake, &runtime, true).await;

    let error = provider
        .reconcile(&provider_spec(), 2, None)
        .await
        .expect_err("stopped one-shot discovery is rejected");
    assert!(matches!(error, DockerProviderError::InvalidSpec(_)));
    assert!(
        !fake
            .requests()
            .iter()
            .any(|request| request.method == "DELETE")
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn ordinary_reconcile_uses_health_not_idle_proof() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[{"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]}]"#,
        ),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    let provider = provider_for(&fake, &runtime, false).await;

    provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect("ordinary health adoption");
    assert_eq!(
        provider.replica_status(1),
        ReplicaStatus {
            desired_replicas: 1,
            ready_replicas: 1
        }
    );
    runtime.shutdown().await;
}

#[tokio::test]
async fn reconcile_removes_excess_running_replicas_highest_first() {
    let fake = FakeDocker::start(vec![
        version_response(),
        ResponseSpec::json(
            200,
            r#"[
                {"Id":"id-1","Names":["/nanofaas-echo-r1"],"State":"running","Ports":[]},
                {"Id":"id-2","Names":["/nanofaas-echo-r2"],"State":"running","Ports":[]}
            ]"#,
        ),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    runtime.push("GET", "/health", Reply::Json(200, json!({"status":"up"})));
    runtime.push("GET", "/runtime/status", Reply::Json(200, idle_status()));
    let provider = provider_for(&fake, &runtime, true).await;

    provider
        .reconcile(&provider_spec(), 1, None)
        .await
        .expect("scale down");
    let deletes: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path)
        .collect();
    assert_eq!(deletes, vec!["/v1.44/containers/id-2?force=1"]);
    runtime.shutdown().await;
}

#[tokio::test]
async fn namespace_mismatch_is_rejected_without_mutation() {
    let fake = FakeDocker::start(vec![version_response()]).await;
    let runtime = Fixture::start().await;
    let engine = DockerEngineClient::connect(fake.socket())
        .await
        .expect("connect Engine");
    let probe = ReadinessProbe::loopback(runtime.addr.port()).expect("probe");

    let error = match DockerProvider::new(
        engine,
        "echo",
        Some("other"),
        "nanofaas-echo",
        "nanofaas",
        probe,
        true,
    ) {
        Ok(_) => panic!("namespace mismatch must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(error, DockerProviderError::Identity(_)));
    assert_eq!(fake.requests().len(), 1);
    runtime.shutdown().await;
}
