//! Changing the CPU limit of running Docker replicas through the public API.

use super::*;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use std::sync::Arc;
use tower::ServiceExt;

const CPU: &str = "/v1/functions/echo/cpu";

async fn call(app: &Router, method: &str, path: &str, body: &str) -> (u16, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

fn info(cpus: i32) -> ResponseSpec {
    ResponseSpec::json(200, json!({"NCPU": cpus}).to_string())
}

fn updated() -> ResponseSpec {
    ResponseSpec::json(200, r#"{"Warnings":null}"#)
}

fn refused(message: &str) -> ResponseSpec {
    ResponseSpec::json(500, json!({"message": message}).to_string())
}

fn ready(runtime: &Fixture, replicas: usize) {
    for _ in 0..replicas {
        runtime.push("GET", "/health", Reply::Status(200));
    }
}

async fn start(fake: &FakeDocker, runtime: &Fixture, catalog: &CatalogFile) -> crate::AppState {
    crate::AppState::new_with_container_provider(
        crate::Config {
            catalog_path: catalog.0.clone(),
            ..Default::default()
        },
        Arc::new(manager(fake, runtime).await),
    )
    .await
    .unwrap()
}

async fn register(app: &Router, replicas: i32, resources: Value) {
    let function = json!({
        "name": "echo", "image": "img:latest", "executionMode": "DEPLOYMENT", "timeoutMs": 1000,
        "resources": resources, "scalingConfig": {"minReplicas": replicas}
    });
    let (status, body) = call(app, "POST", "/v1/functions", &function.to_string()).await;
    assert_eq!(status, 201, "{body}");
}

fn resources() -> Value {
    json!({"requests": {"cpu": 0.25, "memoryMiB": 256}, "limits": {"cpu": 1, "memoryMiB": 512}})
}

/// The `(path, body)` of every CPU update after the first `skip` requests.
fn updates(fake: &FakeDocker, skip: usize) -> Vec<(String, Value)> {
    fake.requests()[skip..]
        .iter()
        .filter(|request| request.path.ends_with("/update"))
        .map(|request| {
            assert_eq!(request.method, "POST");
            (
                request.path.clone(),
                serde_json::from_slice(&request.body).unwrap(),
            )
        })
        .collect()
}

fn saved(catalog: &CatalogFile) -> Value {
    let document: Value = serde_json::from_slice(&std::fs::read(&catalog.0).unwrap()).unwrap();
    document["functions"][0].clone()
}

async fn stop(state: crate::AppState, runtime: Fixture) {
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn a_cpu_change_updates_running_replicas_and_the_ones_started_later() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
        info(8),
        updated(),
        updated(),
        pull_response(),
        create_response("id-3"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 3);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog).await;
    let app = crate::api::router(state.clone());
    register(&app, 2, resources()).await;
    assert_eq!(
        call(&app, "GET", CPU, "").await,
        (
            200,
            json!({"function": "echo", "limit": 1, "replicas": 2, "appliedReplicas": 2})
        )
    );

    let before = fake.requests().len();
    assert_eq!(
        call(&app, "PUT", CPU, r#"{"limit":1.5}"#).await,
        (200, json!({"function": "echo", "limit": 1.5}))
    );
    let body = json!({"CpuShares": 256, "NanoCpus": 1_500_000_000i64});
    assert_eq!(
        updates(&fake, before),
        [
            ("/v1.44/containers/id-1/update".to_owned(), body.clone()),
            ("/v1.44/containers/id-2/update".to_owned(), body),
        ]
    );
    let entry = saved(&catalog);
    assert_eq!(entry["deploymentMetadata"]["desiredCpu"], json!(1.5));
    assert_eq!(entry["spec"]["resources"]["limits"]["cpu"], json!(1));
    assert_eq!(
        call(&app, "GET", "/v1/functions/echo", "").await.1["resources"]["limits"]["cpu"],
        json!(1),
        "the declared resources stay what the user registered"
    );

    let (status, body) = call(
        &app,
        "PUT",
        "/v1/functions/echo/replicas",
        r#"{"replicas":3}"#,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let requests = fake.requests();
    let create = requests
        .iter()
        .rfind(|request| request.path.contains("/containers/create"))
        .unwrap();
    let create: Value = serde_json::from_slice(&create.body).unwrap();
    assert_eq!(create["HostConfig"]["NanoCpus"], json!(1_500_000_000i64));
    assert_eq!(
        saved(&catalog)["deploymentMetadata"]["desiredCpu"],
        json!(1.5)
    );
    assert_eq!(
        call(&app, "GET", CPU, "").await.1,
        json!({"function": "echo", "limit": 1.5, "replicas": 3, "appliedReplicas": 3})
    );
    stop(state, runtime).await;
}

#[tokio::test]
async fn a_rollout_and_a_failed_delete_keep_the_changed_cpu_limit() {
    let prefix = container_prefix("echo", None);
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        info(8),
        updated(),
        // PATCH replaces the replica.
        pull_response(),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
        // DELETE removes it, cannot save, and builds the function again.
        running_replica("id-2", &prefix),
        ResponseSpec::empty(204),
        ResponseSpec::json(200, "[]"),
        pull_response(),
        create_response("id-3"),
        ResponseSpec::empty(204),
        updated(),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 3);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog).await;
    let app = crate::api::router(state.clone());
    register(&app, 1, resources()).await;
    assert_eq!(call(&app, "PUT", CPU, r#"{"limit":1.5}"#).await.0, 200);

    let (status, body) = call(&app, "PATCH", "/v1/functions/echo", r#"{"env":{"A":"1"}}"#).await;
    assert_eq!(status, 200, "{body}");
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    assert!(state.remove_function("echo").await.is_err());

    let limits: Vec<Value> = fake
        .requests()
        .iter()
        .filter(|request| request.path.contains("/containers/create"))
        .map(|request| {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            body["HostConfig"]["NanoCpus"].clone()
        })
        .collect();
    assert_eq!(limits, [1_000_000_000i64, 1_500_000_000, 1_500_000_000]);
    assert_eq!(
        call(&app, "GET", CPU, "").await,
        (
            200,
            json!({"function": "echo", "limit": 1.5, "replicas": 1, "appliedReplicas": 1})
        )
    );
    stop(state, runtime).await;
}

#[tokio::test]
async fn a_replica_that_refuses_the_cpu_change_is_reported_and_retried() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
        info(8),
        refused("no such cgroup"),
        updated(),
        info(8),
        updated(),
        updated(),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 2);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog).await;
    let app = crate::api::router(state.clone());
    // A request equal to the limit moves with it.
    register(
        &app,
        2,
        json!({"requests": {"cpu": 1}, "limits": {"cpu": 1, "memoryMiB": 512}}),
    )
    .await;

    let before = fake.requests().len();
    let (status, body) = call(&app, "PUT", CPU, r#"{"limit":2}"#).await;
    assert_eq!(
        (status, &body["error"]),
        (503, &json!("SERVICE_UNAVAILABLE"))
    );
    let message = body["message"].as_str().unwrap();
    assert!(
        message
            .starts_with("The CPU limit of 1 of 2 replicas of function 'echo' was not changed: ")
            && message.contains("no such cgroup"),
        "{message}"
    );
    assert_eq!(
        updates(&fake, before).len(),
        2,
        "every replica is attempted"
    );
    assert_eq!(
        saved(&catalog)["deploymentMetadata"]["desiredCpu"],
        json!(2)
    );
    assert_eq!(
        call(&app, "GET", CPU, "").await.1,
        json!({"function": "echo", "limit": 2, "replicas": 2, "appliedReplicas": 1})
    );

    let before = fake.requests().len();
    assert_eq!(call(&app, "PUT", CPU, r#"{"limit":2}"#).await.0, 200);
    let retried = updates(&fake, before);
    assert_eq!(retried.len(), 2);
    assert_eq!(
        retried[0].1,
        json!({"CpuShares": 2048, "NanoCpus": 2_000_000_000i64})
    );
    assert_eq!(call(&app, "GET", CPU, "").await.1["appliedReplicas"], 2);
    stop(state, runtime).await;
}

#[tokio::test]
async fn an_impossible_cpu_limit_is_refused_before_it_is_saved() {
    let mut replies = vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
    ];
    replies.extend((0..3).map(|_| info(8)));
    replies.push(ResponseSpec::empty(500));
    let fake = FakeDocker::start(replies).await;
    let runtime = Fixture::start().await;
    ready(&runtime, 1);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog).await;
    let app = crate::api::router(state.clone());
    register(&app, 1, json!({"limits": {"cpu": 1, "memoryMiB": 512}})).await;
    let before = std::fs::read(&catalog.0).unwrap();

    const HOST: &str = "CPU limit must be at least 0.01 and at most 8, the CPUs of the host of backend 'container-local'";
    for (limit, message) in [
        ("8.001", HOST),
        ("9", HOST),
        ("0.009", HOST),
        ("0.009", "CPU limit must be at least 0.01"),
        ("0", "CPU limit must be positive"),
        (
            "0.0015",
            "CPU limit accepts at most 9 integer and 3 decimal digits",
        ),
    ] {
        assert_eq!(
            call(&app, "PUT", CPU, &format!(r#"{{"limit":{limit}}}"#)).await,
            (400, json!({"error": "BAD_REQUEST", "message": message})),
            "{limit}"
        );
    }
    for body in [
        "{}",
        r#"{"limit":null}"#,
        r#"{"limit":"fast"}"#,
        r#"{"limit":1,"request":1}"#,
        "",
    ] {
        assert_eq!(call(&app, "PUT", CPU, body).await.0, 400, "{body}");
    }
    assert_eq!(
        call(&app, "PUT", CPU, "{}").await.1,
        json!({
            "error": "VALIDATION_ERROR",
            "message": "Request validation failed",
            "details": ["limit: must not be null"]
        })
    );
    for method in ["GET", "PUT"] {
        let (status, body) = call(&app, method, "/v1/functions/none/cpu", r#"{"limit":1}"#).await;
        assert_eq!(
            (status, &body["error"]),
            (404, &json!("FUNCTION_NOT_FOUND"))
        );
    }
    assert_eq!(std::fs::read(&catalog.0).unwrap(), before);
    assert!(updates(&fake, 0).is_empty());
    stop(state, runtime).await;
}

#[tokio::test]
async fn a_function_without_a_declared_cpu_limit_has_none_to_change() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 1);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog).await;
    let app = crate::api::router(state.clone());
    register(&app, 1, json!({"limits": {"memoryMiB": 512}})).await;
    assert_eq!(
        call(&app, "PUT", CPU, r#"{"limit":1}"#).await.1["message"],
        "resources.limits.cpu must be declared to change the CPU limit"
    );
    assert_eq!(
        call(&app, "GET", CPU, "").await,
        (
            400,
            json!({
                "error": "BAD_REQUEST",
                "message": "Function 'echo' does not declare resources.limits.cpu"
            })
        )
    );
    stop(state, runtime).await;
}

#[tokio::test]
async fn a_restart_applies_the_saved_cpu_limit_to_the_replicas_it_adopts() {
    let prefix = container_prefix("echo", None);
    let replicas = json!([
        {"Id": "id-1", "Names": [format!("{prefix}-r1")], "State": "running", "Ports": []},
        {"Id": "id-2", "Names": [format!("{prefix}-r2")], "State": "running", "Ports": []}
    ])
    .to_string();
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
        info(8),
        refused("busy"),
        refused("busy"),
        // The restarted control plane.
        version_response(),
        ResponseSpec::json(200, replicas),
        ResponseSpec::inspected_timeout(1000),
        ResponseSpec::inspected_timeout(1000),
        updated(),
        refused("still busy"),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 4);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog).await;
    let app = crate::api::router(state.clone());
    register(&app, 2, resources()).await;
    assert_eq!(call(&app, "PUT", CPU, r#"{"limit":0.5}"#).await.0, 503);
    state.join_shutdown().await.unwrap();

    let before = fake.requests().len();
    let state = start(&fake, &runtime, &catalog).await;
    let app = crate::api::router(state.clone());
    let applied = updates(&fake, before);
    assert_eq!(applied.len(), 2);
    assert_eq!(
        applied[0].1,
        json!({"CpuShares": 256, "NanoCpus": 500_000_000})
    );
    assert_eq!(
        call(&app, "GET", CPU, "").await,
        (
            200,
            json!({"function": "echo", "limit": 0.5, "replicas": 2, "appliedReplicas": 1})
        ),
        "a refused limit must not take a serving function down"
    );
    assert_eq!(
        saved(&catalog)["deploymentMetadata"]["desiredCpu"],
        json!(0.5)
    );
    stop(state, runtime).await;
}
