//! Changing the CPU and memory limits of running Docker replicas through the
//! public API.

use super::*;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use std::sync::Arc;
use tower::ServiceExt;

const RESOURCES: &str = "/v1/functions/echo/resources";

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

/// The answer to a reading of the limit, and to one of the memory held.
fn stats(held_mib: i64, limit_mib: i64) -> ResponseSpec {
    let memory = json!({"usage": held_mib << 20, "limit": limit_mib << 20});
    ResponseSpec::json(200, json!({"memory_stats": memory}).to_string())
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

async fn start(
    fake: &FakeDocker,
    runtime: &Fixture,
    catalog: &CatalogFile,
    strict_memory: bool,
) -> crate::AppState {
    crate::AppState::new_with_container_provider(
        crate::Config {
            catalog_path: catalog.0.clone(),
            ..Default::default()
        },
        Arc::new(manager_with(fake, runtime, strict_memory).await),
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

/// The `(path, body)` of every update after the first `skip` requests.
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
async fn a_change_updates_running_replicas_and_the_ones_started_later() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
        info(8),
        stats(20, 512),
        updated(),
        stats(20, 512),
        updated(),
        pull_response(),
        create_response("id-3"),
        ResponseSpec::empty(204),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 3);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog, false).await;
    let app = crate::api::router(state.clone());
    register(&app, 2, resources()).await;
    assert_eq!(
        call(&app, "GET", RESOURCES, "").await,
        (
            200,
            json!({
                "function": "echo", "limits": {"cpu": 1, "memoryMiB": 512},
                "replicas": 2, "appliedReplicas": 2
            })
        )
    );

    let before = fake.requests().len();
    assert_eq!(
        call(
            &app,
            "PUT",
            RESOURCES,
            r#"{"limits":{"cpu":1.5,"memoryMiB":1024}}"#
        )
        .await,
        (
            200,
            json!({"function": "echo", "limits": {"cpu": 1.5, "memoryMiB": 1024}})
        )
    );
    // Docker refuses a memory limit above the swap limit.
    let body = json!({
        "CpuShares": 256, "NanoCpus": 1_500_000_000i64,
        "Memory": 1024 << 20, "MemorySwap": 2048i64 << 20
    });
    assert_eq!(
        updates(&fake, before),
        [
            ("/v1.44/containers/id-1/update".to_owned(), body.clone()),
            ("/v1.44/containers/id-2/update".to_owned(), body),
        ]
    );
    let entry = saved(&catalog);
    assert_eq!(entry["deploymentMetadata"]["desiredCpu"], json!(1.5));
    assert_eq!(entry["deploymentMetadata"]["desiredMemoryMiB"], json!(1024));
    let declared = json!({"cpu": 1, "memoryMiB": 512});
    assert_eq!(entry["spec"]["resources"]["limits"], declared);
    assert_eq!(
        call(&app, "GET", "/v1/functions/echo", "").await.1["resources"]["limits"],
        declared,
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
    assert_eq!(create["HostConfig"]["Memory"], json!(1024 << 20));
    assert_eq!(
        saved(&catalog)["deploymentMetadata"]["desiredCpu"],
        json!(1.5)
    );
    assert_eq!(
        call(&app, "GET", RESOURCES, "").await.1,
        json!({
            "function": "echo", "limits": {"cpu": 1.5, "memoryMiB": 1024},
            "replicas": 3, "appliedReplicas": 3
        })
    );
    stop(state, runtime).await;
}

/// The kernel would kill it: it keeps its CPU too, and the other replicas
/// change all the same.
#[tokio::test]
async fn a_replica_that_holds_more_memory_than_the_new_limit_is_left_as_it_is() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
        info(8),
        // The limit, then the memory held.
        stats(300, 512),
        stats(300, 512),
        stats(299, 512),
        stats(299, 512),
        updated(),
        // Repeated once it holds less; the other one has nothing to lower.
        info(8),
        stats(299, 512),
        stats(299, 512),
        updated(),
        stats(299, 300),
        updated(),
        // Without a reading there is no change.
        info(8),
        ResponseSpec::json(200, r#"{"memory_stats":{}}"#),
        stats(20, 300),
        updated(),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 2);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog, false).await;
    let app = crate::api::router(state.clone());
    register(&app, 2, resources()).await;

    let before = fake.requests().len();
    let lower = r#"{"limits":{"cpu":0.5,"memoryMiB":300}}"#;
    let (status, body) = call(&app, "PUT", RESOURCES, lower).await;
    let message = format!(
        "The limits of 1 of 2 replicas of function 'echo' were not changed: container {}-r1 holds 300 MiB of memory, too much for a limit of 300 MiB",
        container_prefix("echo", None)
    );
    assert_eq!(
        (status, body),
        (
            503,
            json!({"error": "SERVICE_UNAVAILABLE", "message": message})
        )
    );
    let applied = updates(&fake, before);
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].0, "/v1.44/containers/id-2/update");
    let current = call(&app, "GET", RESOURCES, "").await.1;
    assert_eq!(current["limits"], json!({"cpu": 0.5, "memoryMiB": 300}));
    assert_eq!(current["appliedReplicas"], 1);

    let before = fake.requests().len();
    // The CPU that was left out stays the one in force.
    let (status, body) = call(&app, "PUT", RESOURCES, r#"{"limits":{"memoryMiB":300}}"#).await;
    assert_eq!(
        (status, &body["limits"]),
        (200, &json!({"cpu": 0.5, "memoryMiB": 300}))
    );
    assert_eq!(updates(&fake, before).len(), 2);
    assert_eq!(
        call(&app, "GET", RESOURCES, "").await.1["appliedReplicas"],
        2
    );

    let (status, body) = call(&app, "PUT", RESOURCES, r#"{"limits":{"cpu":1}}"#).await;
    assert_eq!(status, 503);
    let message = body["message"].as_str().unwrap();
    assert!(message.contains("does not report the memory"), "{message}");
    stop(state, runtime).await;
}

#[tokio::test]
async fn a_rollout_and_a_failed_delete_keep_the_changed_limits() {
    let prefix = container_prefix("echo", None);
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        info(8),
        stats(20, 512),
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
        stats(20, 1024),
        updated(),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 3);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog, true).await;
    let app = crate::api::router(state.clone());
    register(&app, 1, resources()).await;
    let both = r#"{"limits":{"cpu":1.5,"memoryMiB":1024}}"#;
    assert_eq!(call(&app, "PUT", RESOURCES, both).await.0, 200);

    let (status, body) = call(&app, "PATCH", "/v1/functions/echo", r#"{"env":{"A":"1"}}"#).await;
    assert_eq!(status, 200, "{body}");
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    assert!(state.remove_function("echo").await.is_err());

    let limits: Vec<[Value; 2]> = fake
        .requests()
        .iter()
        .filter(|request| request.path.contains("/containers/create"))
        .map(|request| {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            ["NanoCpus", "Memory"].map(|limit| body["HostConfig"][limit].clone())
        })
        .collect();
    for (_, update) in updates(&fake, 0) {
        assert_eq!(
            update["MemorySwap"], update["Memory"],
            "no swap when strict"
        );
    }
    let changed = [json!(1_500_000_000), json!(1024 << 20)];
    assert_eq!(
        limits,
        [
            [json!(1_000_000_000), json!(512 << 20)],
            changed.clone(),
            changed
        ]
    );
    assert_eq!(
        call(&app, "GET", RESOURCES, "").await,
        (
            200,
            json!({
                "function": "echo", "limits": {"cpu": 1.5, "memoryMiB": 1024},
                "replicas": 1, "appliedReplicas": 1
            })
        )
    );
    stop(state, runtime).await;
}

#[tokio::test]
async fn a_replica_that_refuses_the_change_is_reported_and_retried() {
    let fake = FakeDocker::start(vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
        info(8),
        stats(20, 512),
        refused("no such cgroup"),
        stats(20, 512),
        updated(),
        info(8),
        stats(20, 512),
        updated(),
        stats(20, 512),
        updated(),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 2);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog, false).await;
    let app = crate::api::router(state.clone());
    // A request equal to the limit moves with it.
    register(
        &app,
        2,
        json!({"requests": {"cpu": 1}, "limits": {"cpu": 1, "memoryMiB": 512}}),
    )
    .await;

    let before = fake.requests().len();
    let (status, body) = call(&app, "PUT", RESOURCES, r#"{"limits":{"cpu":2}}"#).await;
    assert_eq!(
        (status, &body["error"]),
        (503, &json!("SERVICE_UNAVAILABLE"))
    );
    let message = body["message"].as_str().unwrap();
    assert!(
        message.starts_with("The limits of 1 of 2 replicas of function 'echo' were not changed: ")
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
        call(&app, "GET", RESOURCES, "").await.1,
        json!({
            "function": "echo", "limits": {"cpu": 2, "memoryMiB": 512},
            "replicas": 2, "appliedReplicas": 1
        })
    );

    let before = fake.requests().len();
    assert_eq!(
        call(&app, "PUT", RESOURCES, r#"{"limits":{"cpu":2}}"#)
            .await
            .0,
        200
    );
    let retried = updates(&fake, before);
    assert_eq!(retried.len(), 2);
    assert_eq!(
        retried[0].1,
        json!({
            "CpuShares": 2048, "NanoCpus": 2_000_000_000i64,
            "Memory": 512 << 20, "MemorySwap": 1024 << 20
        })
    );
    assert_eq!(
        call(&app, "GET", RESOURCES, "").await.1["appliedReplicas"],
        2
    );
    stop(state, runtime).await;
}

#[tokio::test]
async fn an_impossible_limit_is_refused_before_it_is_saved() {
    let mut replies = vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
    ];
    replies.extend((0..3).map(|_| info(8)));
    replies.push(ResponseSpec::empty(500));
    replies.push(info(8));
    let fake = FakeDocker::start(replies).await;
    let runtime = Fixture::start().await;
    ready(&runtime, 1);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog, false).await;
    let app = crate::api::router(state.clone());
    register(&app, 1, json!({"limits": {"cpu": 1, "memoryMiB": 512}})).await;
    let before = std::fs::read(&catalog.0).unwrap();

    const HOST: &str = "CPU limit must be at least 0.01 and at most 8, the CPUs of the host of backend 'container-local'";
    for (limits, message) in [
        (r#""cpu":8.001"#, HOST),
        (r#""cpu":9"#, HOST),
        (r#""cpu":0.009,"memoryMiB":600"#, HOST),
        (r#""cpu":0.009"#, "CPU limit must be at least 0.01"),
        (r#""cpu":0"#, "CPU limit must be positive"),
        (
            r#""cpu":0.0015"#,
            "CPU limit accepts at most 9 integer and 3 decimal digits",
        ),
        (r#""memoryMiB":0"#, "memory limit must be positive"),
        (
            r#""cpu":1,"memoryMiB":5"#,
            "memory limit must be at least 6 MiB",
        ),
        (
            "",
            "at least one of limits.cpu and limits.memoryMiB is required",
        ),
    ] {
        let body = format!(r#"{{"limits":{{{limits}}}}}"#);
        assert_eq!(
            call(&app, "PUT", RESOURCES, &body).await,
            (400, json!({"error": "BAD_REQUEST", "message": message})),
            "{limits}"
        );
    }
    for body in [
        "{}",
        r#"{"limits":null}"#,
        r#"{"limits":{"cpu":"fast"}}"#,
        r#"{"limits":{"cpu":1},"requests":{"cpu":1}}"#,
        "",
    ] {
        assert_eq!(call(&app, "PUT", RESOURCES, body).await.0, 400, "{body}");
    }
    assert_eq!(
        call(&app, "PUT", RESOURCES, "{}").await.1,
        json!({
            "error": "VALIDATION_ERROR",
            "message": "Request validation failed",
            "details": ["limits: must not be null"]
        })
    );
    for method in ["GET", "PUT"] {
        let path = "/v1/functions/none/resources";
        let (status, body) = call(&app, method, path, r#"{"limits":{"cpu":1}}"#).await;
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
async fn only_a_declared_limit_can_change() {
    for (declared, changed, other, update) in [
        (
            json!({"cpu": 1}),
            json!({"cpu": 2}),
            r#"{"limits":{"memoryMiB":512}}"#,
            json!({"NanoCpus": 2_000_000_000i64}),
        ),
        (
            json!({"memoryMiB": 256}),
            json!({"memoryMiB": 512}),
            r#"{"limits":{"cpu":1}}"#,
            json!({"Memory": 512 << 20, "MemorySwap": 1024 << 20}),
        ),
        (
            Value::Null,
            Value::Null,
            r#"{"limits":{"cpu":1}}"#,
            json!({}),
        ),
    ] {
        let fake = FakeDocker::start(vec![
            version_response(),
            pull_response(),
            create_response("id-1"),
            ResponseSpec::empty(204),
            // The one reading each change needs.
            if changed["cpu"].is_null() {
                stats(20, 256)
            } else {
                info(8)
            },
            updated(),
        ])
        .await;
        let runtime = Fixture::start().await;
        ready(&runtime, 1);
        let catalog = CatalogFile(fake.socket().with_extension("json"));
        let state = start(&fake, &runtime, &catalog, false).await;
        let app = crate::api::router(state.clone());
        register(&app, 1, json!({"limits": declared})).await;

        let missing = if other.contains("cpu") {
            "cpu"
        } else {
            "memoryMiB"
        };
        assert_eq!(
            call(&app, "PUT", RESOURCES, other).await.1["message"],
            format!("resources.limits.{missing} must be declared to change it")
        );
        let (status, body) = call(&app, "GET", RESOURCES, "").await;
        if declared.is_null() {
            let message = "Function 'echo' does not declare resources.limits";
            assert_eq!(
                (status, body),
                (400, json!({"error": "BAD_REQUEST", "message": message}))
            );
        } else {
            assert_eq!(status, 200, "{body}");
            let body = json!({"limits": changed}).to_string();
            assert_eq!(call(&app, "PUT", RESOURCES, &body).await.0, 200);
            assert_eq!(updates(&fake, 0)[0].1, update);
            assert_eq!(
                call(&app, "GET", RESOURCES, "").await.1["appliedReplicas"],
                1
            );
        }
        stop(state, runtime).await;
    }
}

#[tokio::test]
async fn a_restart_applies_the_saved_limits_to_the_replicas_it_adopts() {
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
        stats(20, 512),
        refused("busy"),
        stats(20, 512),
        refused("busy"),
        // The restarted control plane.
        version_response(),
        ResponseSpec::json(200, replicas),
        ResponseSpec::inspected_timeout(1000),
        ResponseSpec::inspected_timeout(1000),
        // Full of page cache: that is no reason to refuse the limit it has.
        stats(512, 512),
        updated(),
        stats(20, 512),
        refused("still busy"),
    ])
    .await;
    let runtime = Fixture::start().await;
    ready(&runtime, 4);
    let catalog = CatalogFile(fake.socket().with_extension("json"));
    let state = start(&fake, &runtime, &catalog, false).await;
    let app = crate::api::router(state.clone());
    register(&app, 2, resources()).await;
    let half = r#"{"limits":{"cpu":0.5}}"#;
    assert_eq!(call(&app, "PUT", RESOURCES, half).await.0, 503);
    state.join_shutdown().await.unwrap();

    let before = fake.requests().len();
    let state = start(&fake, &runtime, &catalog, false).await;
    let app = crate::api::router(state.clone());
    let applied = updates(&fake, before);
    assert_eq!(applied.len(), 2);
    assert_eq!(
        applied[0].1,
        json!({
            "CpuShares": 256, "NanoCpus": 500_000_000,
            "Memory": 512 << 20, "MemorySwap": 1024 << 20
        })
    );
    assert_eq!(
        call(&app, "GET", RESOURCES, "").await,
        (
            200,
            json!({
                "function": "echo", "limits": {"cpu": 0.5, "memoryMiB": 512},
                "replicas": 2, "appliedReplicas": 1
            })
        ),
        "a refused limit must not take a serving function down"
    );
    assert_eq!(
        saved(&catalog)["deploymentMetadata"]["desiredCpu"],
        json!(0.5)
    );
    stop(state, runtime).await;
}
