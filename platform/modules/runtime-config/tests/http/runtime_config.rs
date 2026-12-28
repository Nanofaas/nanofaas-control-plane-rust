use common::{HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use nanofaas_control_plane::config::MetricsProfile;
use serde_json::{Value, json};

const ADMIN: &str = "/v1/admin/runtime-config";

async fn call(server: &TestServer, method: &str, suffix: &str, value: Value) -> HttpResponse {
    let path = format!("{ADMIN}{suffix}");
    if method == "GET" {
        // A GET handler can close the connection before a second write containing JSON null.
        assert!(value.is_null());
        return request(server.api_addr, method, &path, &[], &[]).await;
    }
    request(
        server.api_addr,
        method,
        &path,
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&value).unwrap(),
    )
    .await
}

async fn enabled() -> TestServer {
    TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
metrics_profile: MetricsProfile::Advanced,
        ..common::direct_default()
    })
    .await
}

#[tokio::test]
async fn basic_profile_drops_the_runtime_config_metrics_as_java_does() {
    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await;
    let path = "/actuator/prometheus";
    let metrics = request(server.management_addr, "GET", path, &[], &[]).await;
    assert_eq!(metrics.status, 200);
    assert!(!metrics.text().contains("controlplane_runtime_config_"));
    server.shutdown().await;
}

#[tokio::test]
async fn runtime_config_is_opt_in() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
metrics_profile: MetricsProfile::Advanced,
        ..common::direct_default()
    })
    .await;
    assert_eq!(call(&server, "GET", "", Value::Null).await.status, 404);
    let metrics = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert!(
        metrics
            .text()
            .contains("controlplane_runtime_config_revision 0")
    );
    assert!(
        metrics
            .text()
            .contains("controlplane_runtime_config_apply_duration_seconds_count 0")
    );
    server.shutdown().await;
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn sync_queue_runtime_config_publishes_one_revision_for_correlated_settings() {
    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
        admission_profile: nanofaas_control_plane::config::AdmissionProfile::SyncQueue,
        ..Config::default()
    })
    .await;
    let initial = call(&server, "GET", "/sync-queue", Value::Null).await;
    if initial.status != 200 {
        server.shutdown().await;
        panic!("sync-queue runtime-config GET returned {}", initial.status);
    }
    let before = call(&server, "GET", "", Value::Null).await.json();
    for values in [
        json!({"maxDepth": 4}),
        json!({"enabled": null}),
        json!({"admissionEnabled": "true"}),
        json!({"maxEstimatedWait": "500ms"}),
        json!({"maxEstimatedWait": "PT0S"}),
        json!({"maxQueueWait": "-PT1S"}),
        json!({"maxEstimatedWait": "PT3S", "maxQueueWait": "PT2S"}),
        json!({"retryAfterSeconds": 1.5}),
        json!({"retryAfterSeconds": 2147483648_u64}),
        json!({"retryAfterSeconds": "7"}),
    ] {
        let validate = call(&server, "POST", "/sync-queue/validate", values.clone()).await;
        assert_eq!(validate.status, 422, "{}", validate.text());
        let patch = call(
            &server,
            "PATCH",
            "/sync-queue",
            json!({"expectedRevision": 0, "values": values}),
        )
        .await;
        assert_eq!(patch.status, 422, "{}", patch.text());
        assert_eq!(patch.json(), validate.json());
        assert_eq!(call(&server, "GET", "", Value::Null).await.json(), before);
    }
    let values = json!({
        "enabled": false,
        "maxEstimatedWait": "pt0,5s",
        "maxQueueWait": "PT2S",
        "retryAfterSeconds": 7.0
    });
    assert_eq!(
        call(&server, "POST", "/sync-queue/validate", values.clone())
            .await
            .status,
        200
    );
    assert_eq!(call(&server, "GET", "", Value::Null).await.json(), before);
    let update = call(
        &server,
        "PATCH",
        "/sync-queue",
        json!({
            "expectedRevision": 0,
            "values": values
        }),
    )
    .await;
    assert_eq!(update.status, 200, "{}", update.text());
    assert_eq!(update.json()["revision"], 1);
    let effective = &update.json()["effectiveConfig"]["namespaces"]["sync-queue"];
    assert_eq!(effective["enabled"], false);
    assert_eq!(
        effective["admissionEnabled"],
        initial.json()["admissionEnabled"]
    );
    assert_eq!(effective["maxEstimatedWait"], "PT0.5S");
    assert_eq!(effective["maxQueueWait"], "PT2S");
    assert_eq!(effective["retryAfterSeconds"], 7);
    assert_eq!(
        call(&server, "GET", "/sync-queue", Value::Null)
            .await
            .json(),
        *effective
    );
    let stale = call(
        &server,
        "PATCH",
        "/sync-queue",
        json!({"expectedRevision": 0, "values": {"enabled": true}}),
    )
    .await;
    assert_eq!(stale.status, 409);
    assert_eq!(
        call(&server, "GET", "", Value::Null).await.json(),
        update.json()["effectiveConfig"]
    );
    server.shutdown().await;
}

#[tokio::test]
async fn null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision() {
    let server = enabled().await;
    let initial = call(&server, "GET", "", Value::Null).await;
    assert_eq!(initial.status, 200);
    assert_eq!(initial.json()["revision"], 0);
    for invalid in [json!({"values":{}}), json!({"expectedRevision":"wrong"})] {
        let response = call(&server, "PATCH", "/control-plane", invalid).await;
        assert_eq!(response.status, 400);
        assert_eq!(response.json()["error"], "INVALID_RUNTIME_CONFIG_REQUEST");
        assert!(response.json()["message"].is_string());
    }
    for values in [
        json!({"rateMaxPerSecond":null}),
        json!({"rateMaxPerSecond":0}),
        json!({"rateMaxPerSecond":-1}),
        json!({"rateMaxPerSecond":"30"}),
        json!({"rateMaxPerSecond":30.5}),
        json!({"rateMaxPerSecond":2147483648_u64}),
        json!({"maxExecutionsGlobal":1}),
        json!({"maxExecutionsGlobal":1,"maxExecutionsPerFunction":2}),
        json!({"maxWaitersGlobal":1.5}),
    ] {
        let preflight = call(&server, "POST", "/control-plane/validate", values.clone()).await;
        assert_eq!(preflight.status, 422, "{preflight:?}");
        let update = call(
            &server,
            "PATCH",
            "/control-plane",
            json!({"expectedRevision":0,"values":values}),
        )
        .await;
        assert_eq!(update.status, 422, "{update:?}");
        assert_eq!(preflight.json(), update.json());
        assert_eq!(update.json()["error"], "RUNTIME_CONFIG_VALIDATION_FAILED");
        assert!(update.json()["message"].is_string());
        assert!(update.json()["errors"].is_array());
        assert_eq!(
            call(&server, "GET", "", Value::Null).await.json(),
            initial.json()
        );
    }

    let updated = call(&server, "PATCH", "/control-plane", json!({
        "expectedRevision":0,"values":{"rateMaxPerSecond":30.0,"maxExecutionsGlobal":5,"maxExecutionsPerFunction":2}
    })).await;
    assert_eq!(updated.status, 200, "{updated:?}");
    let effective = updated.json();
    assert_eq!(effective["revision"], 1);
    assert_eq!(
        effective["effectiveConfig"]["namespaces"]["control-plane"]["rateMaxPerSecond"],
        30
    );
    assert_eq!(
        effective["effectiveConfig"]["namespaces"]["control-plane"]["maxExecutionsGlobal"],
        5
    );
    assert_eq!(
        effective["effectiveConfig"],
        call(&server, "GET", "", Value::Null).await.json()
    );
    let refused = call(
        &server,
        "PATCH",
        "/control-plane",
        json!({
            "expectedRevision":0,"values":{"rateMaxPerSecond":40}
        }),
    )
    .await;
    assert_eq!(refused.status, 409);
    assert_eq!(refused.json()["currentRevision"], 1);
    assert_eq!(refused.json()["error"], "RUNTIME_CONFIG_REVISION_CONFLICT");
    assert!(refused.json()["message"].is_string());
    for (method, suffix, body) in [
        ("GET", "/missing", Value::Null),
        ("POST", "/missing/validate", json!({"rateMaxPerSecond":20})),
        (
            "PATCH",
            "/missing",
            json!({"expectedRevision":1,"values":{"rateMaxPerSecond":20}}),
        ),
    ] {
        let missing = call(&server, method, suffix, body).await;
        assert_eq!(missing.status, 404);
        assert_eq!(
            missing.json()["error"],
            "RUNTIME_CONFIG_NAMESPACE_NOT_FOUND"
        );
        assert!(missing.json()["message"].is_string());
    }
    let unchanged = call(&server, "GET", "", Value::Null).await.json();
    assert_eq!(unchanged, effective["effectiveConfig"]);
    let metrics = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert!(
        metrics
            .text()
            .lines()
            .any(|line| line == "controlplane_runtime_config_apply_duration_seconds_count 1")
    );
    let noop = call(
        &server,
        "PATCH",
        "/control-plane",
        json!({"expectedRevision":1,"values":{"rateMaxPerSecond":30}}),
    )
    .await;
    assert_eq!(noop.status, 200);
    assert_eq!(noop.json()["revision"], 2);
    assert_eq!(
        noop.json()["effectiveConfig"]["namespaces"],
        unchanged["namespaces"]
    );
    server.shutdown().await;
}

#[tokio::test]
async fn shrinking_execution_quota_keeps_admitted_work_and_resumes_after_drain() {
    use common::{FakeUpstream, FakeUpstreamConfig};
    use std::time::Duration;
    use tokio::sync::watch;

    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
        executions_global: 2,
        executions_per_function: 2,
        ..common::direct_default()
    })
    .await;
    let (release_a, gate_a) = watch::channel(false);
    let (release_b, gate_b) = watch::channel(false);
    let a = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate_a),
        body: br#""a""#.to_vec(),
        headers: vec![("Content-Type".into(), "application/json".into())],
        ..FakeUpstreamConfig::default()
    })
    .await;
    let b = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(gate_b),
        body: br#""b""#.to_vec(),
        headers: vec![("Content-Type".into(), "application/json".into())],
        ..FakeUpstreamConfig::default()
    })
    .await;
    let base_headers = [("Content-Type".to_owned(), "application/json".to_owned())];
    for (name, upstream) in [("alpha", &a), ("beta", &b)] {
        let body = json!({
            "name": name, "image": "unused", "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(), "concurrency": 2, "timeoutMs": 8000, "maxRetries": 0
        });
        let registered = request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &base_headers,
            &serde_json::to_vec(&body).unwrap(),
        )
        .await;
        assert_eq!(registered.status, 201, "{}", registered.text());
    }
    let addr = server.api_addr;
    let invoke = move |name, key: &'static str| async move {
        request(
            addr,
            "POST",
            &format!("/v1/functions/{name}:invoke"),
            &[
                ("Content-Type".into(), "application/json".into()),
                ("Idempotency-Key".into(), key.into()),
                ("X-Timeout-Ms".into(), "8000".into()),
            ],
            br#"{"input":1}"#,
        )
        .await
    };
    let first = tokio::spawn(invoke("alpha", "first"));
    let second = tokio::spawn(invoke("beta", "second"));
    assert!(a.wait_for_requests(1, Duration::from_secs(2)).await);
    assert!(b.wait_for_requests(1, Duration::from_secs(2)).await);
    let held = server.state.invocation_snapshot();
    assert_eq!(held.executions_global, 2);
    let amended = call(
        &server,
        "PATCH",
        "/control-plane",
        json!({
            "expectedRevision":0,"values":{"maxExecutionsGlobal":1,"maxExecutionsPerFunction":1}
        }),
    )
    .await;
    assert_eq!(amended.status, 200, "{}", amended.text());
    assert_eq!(amended.json()["revision"], 1);
    let committed = call(&server, "GET", "", Value::Null).await.json();
    assert_eq!(amended.json()["effectiveConfig"], committed);
    assert_eq!(
        committed["namespaces"]["control-plane"]["maxExecutionsGlobal"],
        1
    );
    assert_eq!(
        committed["namespaces"]["control-plane"]["maxExecutionsPerFunction"],
        1
    );
    assert_eq!(server.state.invocation_snapshot(), held);

    let reject_fresh = || async {
        let before = server.state.invocation_snapshot();
        let response = invoke("alpha", "fresh").await;
        assert_eq!(response.status, 429, "{}", response.text());
        assert_eq!(response.json()["error"], "INVOCATION_QUOTA_EXCEEDED");
        assert_eq!(response.json()["resource"], "execution");
        assert!(response.header("x-execution-id").is_none());
        assert_eq!(server.state.invocation_snapshot(), before);
        assert_eq!((a.request_count(), b.request_count()), (1, 1));
    };
    reject_fresh().await;

    let state = &server.state;
    let wait_for_drain = |remaining| async move {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let owners = state.invocation_snapshot();
                if owners.executions_global == remaining
                    && owners.waiters_global == remaining
                    && owners.concurrency_by_generation.values().sum::<usize>() == remaining
                    && (remaining > 0 || owners.input_bytes_global == 0)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("invocation owners must reach the expected occupancy");
    };
    release_a.send(true).unwrap();
    let completed = first.await.unwrap();
    assert_eq!(completed.status, 200);
    assert_eq!(completed.json()["output"], "a");
    wait_for_drain(1).await;
    assert!(!second.is_finished());
    reject_fresh().await;

    release_b.send(true).unwrap();
    let completed = second.await.unwrap();
    assert_eq!(completed.status, 200);
    assert_eq!(completed.json()["output"], "b");
    wait_for_drain(0).await;
    let resumed = invoke("alpha", "fresh").await;
    assert_eq!(resumed.status, 200, "{}", resumed.text());
    let replay = invoke("alpha", "fresh").await;
    assert_eq!(replay.status, 200);
    let id = resumed
        .header("x-execution-id")
        .expect("resumed execution id");
    assert_eq!(replay.header("x-execution-id"), Some(id));
    assert_eq!(replay.json(), resumed.json());
    wait_for_drain(0).await;
    assert_eq!((a.request_count(), b.request_count()), (2, 1));

    server.shutdown().await;
    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn rate_change_reaches_invocation_and_admin_metrics() {
    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
metrics_profile: MetricsProfile::Advanced,
        rate_max_per_second: 0,
        ..common::direct_default()
    })
    .await;
    let headers = [("Content-Type".to_owned(), "application/json".to_owned())];
    let register = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers,
        br#"{"name":"echo","image":"unused","executionMode":"ECHO"}"#,
    )
    .await;
    assert_eq!(register.status, 201, "{register:?}");
    let invoke = || {
        request(
            server.api_addr,
            "POST",
            "/v1/functions/echo:invoke",
            &headers,
            br#"{"input":1}"#,
        )
    };
    assert_eq!(invoke().await.status, 429);
    let response = call(
        &server,
        "PATCH",
        "/control-plane",
        json!({
            "expectedRevision":0,"values":{"rateMaxPerSecond":20}
        }),
    )
    .await;
    assert_eq!(response.status, 200, "{response:?}");
    let invoked = invoke().await;
    assert_eq!(invoked.status, 200, "{invoked:?}");

    let metrics = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert!(
        metrics
            .text()
            .contains("controlplane_runtime_config_revision 1")
    );
    assert!(metrics.text().contains("controlplane_runtime_config_updates_total{namespace=\"control-plane\",status=\"success\"} 1"));
    assert!(
        metrics
            .text()
            .contains("controlplane_runtime_config_apply_duration_seconds_count 1")
    );
    server.shutdown().await;
}

#[cfg(not(queue_runtime))]
#[tokio::test]
async fn scheduler_namespace_needs_a_built_queue() {
    let server = enabled().await;
    for path in ["/scheduler", "/sync-queue"] {
        assert_eq!(call(&server, "GET", path, Value::Null).await.status, 404);
    }
    server.shutdown().await;
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn scheduler_switches_both_ways_and_null_is_a_validation_failure() {
    let server = enabled().await;
    let initial = call(&server, "GET", "/scheduler", Value::Null).await;
    assert_eq!(initial.status, 200, "{initial:?}");
    assert_eq!(
        initial.json()["available"],
        json!(["per-function", "shared-queue"])
    );
    assert_eq!(initial.json()["strategy"], "per-function");
    assert_eq!(initial.json()["persistence"], "restart");
    for (body, status) in [
        (json!({"expectedRevision":0}), 400),
        (json!({"values":{"strategy":"shared-queue"}}), 400),
        (
            json!({"expectedRevision":1,"values":{"strategy":"shared-queue"}}),
            409,
        ),
    ] {
        let response = call(&server, "PATCH", "/scheduler", body).await;
        assert_eq!(response.status, status);
    }
    assert_eq!(
        call(&server, "GET", "", Value::Null).await.json()["revision"],
        0
    );
    let values = json!({"strategy":null});
    let validation = call(&server, "POST", "/scheduler/validate", values.clone()).await;
    assert_eq!(validation.status, 422);
    let refused = call(
        &server,
        "PATCH",
        "/scheduler",
        json!({"expectedRevision":0,"values":values}),
    )
    .await;
    assert_eq!(refused.status, 422);
    assert_eq!(
        refused.json()["errors"],
        json!(["strategy must be a non-blank string"])
    );

    let unknown = call(
        &server,
        "PATCH",
        "/scheduler",
        json!({"expectedRevision": 0, "values": {"strategy": "round-robin"}}),
    )
    .await;
    assert_eq!(unknown.status, 422, "{unknown:?}");
    assert_eq!(
        unknown.json()["errors"],
        json!(["strategy must be one of the available strategies"])
    );
    assert_eq!(
        call(&server, "GET", "/scheduler", Value::Null).await.json(),
        initial.json()
    );

    for (revision, strategy) in ["shared-queue", "per-function", "shared-queue"]
        .into_iter()
        .enumerate()
    {
        let response = call(
            &server,
            "PATCH",
            "/scheduler",
            json!({
                "expectedRevision":revision,"values":{"strategy":strategy}
            }),
        )
        .await;
        assert_eq!(response.status, 200, "{response:?}");
        assert_eq!(response.json()["revision"], revision + 1);
        assert_eq!(
            response.json()["effectiveConfig"]["namespaces"]["scheduler"]["strategy"],
            strategy
        );
        assert_eq!(
            call(&server, "GET", "/scheduler", Value::Null).await.json()["strategy"],
            strategy
        );
    }
    server.shutdown().await;
    let restarted = enabled().await;
    let reset = call(&restarted, "GET", "", Value::Null).await.json();
    assert_eq!(reset["revision"], 0);
    assert_eq!(reset["namespaces"]["scheduler"]["strategy"], "per-function");
    restarted.shutdown().await;
}

#[cfg(any(
    all(feature = "async-queue", not(feature = "sync-queue")),
    all(feature = "sync-queue", not(feature = "async-queue"))
))]
#[tokio::test]
async fn scheduler_publishes_only_the_strategy_of_a_single_queue_artifact() {
    let server = enabled().await;
    let response = call(&server, "GET", "/scheduler", Value::Null).await;
    assert_eq!(response.status, 200);
    let strategy = if cfg!(feature = "async-queue") {
        "per-function"
    } else {
        "shared-queue"
    };
    assert_eq!(response.json()["available"], json!([strategy]));
    assert_eq!(response.json()["strategy"], strategy);
    assert_eq!(response.json()["persistence"], "restart");
    server.shutdown().await;
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn scheduler_switch_leaves_public_admission_profiles_unchanged() {
    use nanofaas_control_plane::config::{AdmissionProfile, SyncQueueConfig};

    let headers = [("Content-Type".into(), "application/json".into())];
    for (profile, async_enabled) in [
        (AdmissionProfile::SyncQueue, false),
        (AdmissionProfile::FunctionQueue, true),
    ] {
        let server = TestServer::start(Config {
            runtime_config_enabled: true,
            experimental_in_memory: true,
            admission_profile: profile,
            async_enabled,
            sync_queue: SyncQueueConfig {
                max_estimated_wait_nanos: 0,
                ..Default::default()
            },
            ..Config::default()
        })
        .await;
        let registered = request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &headers,
            br#"{"name":"echo","image":"unused","executionMode":"ECHO","maxRetries":0}"#,
        )
        .await;
        assert_eq!(registered.status, 201);

        for (revision, strategy) in ["per-function", "shared-queue", "per-function"]
            .into_iter()
            .enumerate()
        {
            if revision != 0 {
                let changed = call(
                    &server,
                    "PATCH",
                    "/scheduler",
                    json!({"expectedRevision":revision-1,"values":{"strategy":strategy}}),
                )
                .await;
                assert_eq!(changed.status, 200, "{changed:?}");
            }
            assert_eq!(
                call(&server, "GET", "/scheduler", Value::Null).await.json()["strategy"],
                strategy
            );
            let queued = request(
                server.api_addr,
                "POST",
                "/v1/functions/echo:enqueue",
                &headers,
                br#"{"input":9}"#,
            )
            .await;
            if async_enabled {
                assert_eq!(queued.status, 202, "{queued:?}");
                let queued_json = queued.json();
                let path = format!(
                    "/v1/executions/{}",
                    queued_json["executionId"].as_str().unwrap()
                );
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    loop {
                        let status = request(server.api_addr, "GET", &path, &[], &[]).await;
                        assert_eq!(status.status, 200);
                        let body = status.json();
                        if body["status"] == "success" {
                            assert_eq!(body["output"], 9);
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("accepted async invocation completes");
            } else {
                assert_eq!(queued.status, 501);
                let refused = request(
                    server.api_addr,
                    "POST",
                    "/v1/functions/echo:invoke",
                    &headers,
                    br#"{"input":9}"#,
                )
                .await;
                assert_eq!(refused.status, 429, "{refused:?}");
                assert_eq!(refused.header("Retry-After"), Some("2"));
                assert_eq!(refused.header("X-Queue-Reject-Reason"), Some("est_wait"));
            }
        }
        server.shutdown().await;
    }
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn scheduler_switch_preserves_independent_sync_waiters_in_both_directions() {
    scheduler_switch_preserves_batches("invoke").await;
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn scheduler_switch_preserves_async_tickets_in_both_directions() {
    scheduler_switch_preserves_batches("enqueue").await;
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
async fn scheduler_switch_preserves_batches(operation: &'static str) {
    use axum::{Json, Router, routing::post};
    use std::{collections::BTreeSet, time::Duration};
    use tokio::{net::TcpListener, sync::mpsc};

    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
        ..common::retry_default()
    })
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/invoke", listener.local_addr().unwrap());
    let (release, gate) = tokio::sync::watch::channel(false);
    let (dispatched, mut dispatches) = mpsc::unbounded_channel();
    let upstream = Router::new().route(
        "/invoke",
        post(move |Json(body): Json<Value>| {
            let mut gate = gate.clone();
            let dispatched = dispatched.clone();
            async move {
                dispatched.send(body["input"].clone()).unwrap();
                gate.wait_for(|open| *open).await.unwrap();
                Json(body["input"].clone())
            }
        }),
    );
    let upstream = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let headers = [("Content-Type".into(), "application/json".into())];
    let registered = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &headers,
        &serde_json::to_vec(&json!({
            "name":"echo", "image":"unused", "executionMode":"EXTERNAL",
            "endpointUrl":endpoint, "concurrency":1,
            "timeoutMs":10000, "queueSize":5, "maxRetries":0,
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201);

    let mut ids = BTreeSet::new();
    for (revision, strategy) in ["shared-queue", "per-function"].into_iter().enumerate() {
        release.send(false).unwrap();
        let payloads = [0, 1, 2].map(|index| json!(revision * 3 + index));
        let callers = payloads.clone().map(|payload| {
            let addr = server.api_addr;
            let headers = headers.clone();
            tokio::spawn(async move {
                request(
                    addr,
                    "POST",
                    &format!("/v1/functions/echo:{operation}"),
                    &headers,
                    &serde_json::to_vec(&json!({"input":payload})).unwrap(),
                )
                .await
            })
        });
        let first = tokio::time::timeout(Duration::from_secs(3), dispatches.recv())
            .await
            .expect("one invocation must reach the upstream")
            .unwrap();
        let mut tickets = Vec::new();
        let mut waiters = Vec::new();
        for (caller, payload) in callers.into_iter().zip(&payloads) {
            if operation == "enqueue" {
                let response = tokio::time::timeout(Duration::from_secs(3), caller)
                    .await
                    .expect("enqueue must return while the upstream is held")
                    .unwrap();
                assert_eq!(response.status, 202, "{response:?}");
                let accepted = response.json();
                assert_eq!(accepted["status"], "queued");
                let id = accepted["executionId"].as_str().unwrap();
                assert!(ids.insert(id.to_owned()));
                tickets.push((format!("/v1/executions/{id}"), payload));
            } else {
                waiters.push((caller, payload));
            }
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while server.state.queue_snapshot().pending != 2
                || server.state.invocation_snapshot().waiters_global != waiters.len()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("two dispatches are pending and synchronous callers are waiting");
        let check_tickets = || async {
            for (path, payload) in &tickets {
                let response = request(server.api_addr, "GET", path, &[], &[]).await;
                assert_eq!(response.status, 200, "{response:?}");
                let expected_status = if **payload == first {
                    "running"
                } else {
                    "queued"
                };
                assert_eq!(response.json()["status"], expected_status);
            }
        };
        check_tickets().await;
        let changed = call(
            &server,
            "PATCH",
            "/scheduler",
            json!({"expectedRevision":revision,"values":{"strategy":strategy}}),
        )
        .await;
        assert_eq!(changed.status, 200, "{changed:?}");
        assert_eq!(
            changed.json()["effectiveConfig"]["namespaces"]["scheduler"]["strategy"],
            strategy
        );
        assert_eq!(server.state.queue_snapshot().pending, 2);
        assert!(waiters.iter().all(|(caller, _)| !caller.is_finished()));
        assert!(dispatches.try_recv().is_err());
        check_tickets().await;

        release.send(true).unwrap();
        for (caller, payload) in waiters {
            let response = tokio::time::timeout(Duration::from_secs(3), caller)
                .await
                .expect("waiting caller must complete")
                .unwrap();
            assert_eq!(response.status, 200, "{response:?}");
            let result = response.json();
            assert_eq!(&result["output"], payload);
            assert!(ids.insert(result["executionId"].as_str().unwrap().to_owned()));
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            for (path, payload) in tickets {
                loop {
                    let response = request(server.api_addr, "GET", &path, &[], &[]).await;
                    assert_eq!(response.status, 200, "{response:?}");
                    let result = response.json();
                    match result["status"].as_str() {
                        Some("queued" | "running") => tokio::task::yield_now().await,
                        Some("success") => {
                            assert_eq!(&result["output"], payload);
                            break;
                        }
                        _ => panic!("unexpected execution state: {result}"),
                    }
                }
            }
        })
        .await
        .expect("all asynchronous tickets must complete");
        let mut observed = [
            first,
            dispatches.try_recv().unwrap(),
            dispatches.try_recv().unwrap(),
        ];
        observed.sort_by_key(Value::as_u64);
        assert_eq!(observed, payloads);
        assert!(dispatches.try_recv().is_err());
    }
    server.shutdown().await;
    upstream.abort();
}

#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
#[tokio::test]
async fn scheduler_switch_preserves_pending_invocation_and_dispatches_it_once() {
    use common::{FakeUpstream, FakeUpstreamConfig};
    use std::time::Duration;
    use tokio::sync::watch;

    let (release, blocked) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(blocked),
        body: br#"{"ok":true}"#.to_vec(),
        headers: vec![("Content-Type".into(), "application/json".into())],
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
        metrics_profile: MetricsProfile::Advanced,
        ..common::retry_default()
    })
    .await;
    let headers = [("Content-Type".to_owned(), "application/json".to_owned())];
    let registration = json!({
        "name":"echo", "image":"unused", "executionMode":"EXTERNAL",
        "endpointUrl":format!("{}/invoke", upstream.url()), "concurrency":1,
        "timeoutMs":10000, "queueSize":5, "maxRetries":0,
    });
    assert_eq!(
        request(
            server.api_addr,
            "POST",
            "/v1/functions",
            &headers,
            &serde_json::to_vec(&registration).unwrap()
        )
        .await
        .status,
        201
    );
    let enqueue = |body: &'static [u8]| {
        request(
            server.api_addr,
            "POST",
            "/v1/functions/echo:enqueue",
            &headers,
            body,
        )
    };
    let first = enqueue(br#"{"input":1}"#).await;
    assert_eq!(first.status, 202);
    let first = first.json();
    let first_id = first["executionId"].as_str().unwrap();
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let keyed_headers = [
        headers[0].clone(),
        ("Idempotency-Key".into(), "queued-echo".into()),
    ];
    let enqueue_keyed = |body: &'static [u8]| {
        request(
            server.api_addr,
            "POST",
            "/v1/functions/echo:enqueue",
            &keyed_headers,
            body,
        )
    };
    let second = enqueue_keyed(br#"{"input":2}"#).await;
    assert_eq!(second.status, 202, "{second:?}");
    let second = second.json();
    let id = second["executionId"].as_str().unwrap();
    assert_eq!(server.state.queue_snapshot().pending, 1);
    let sync_waiter = tokio::spawn({
        let addr = server.api_addr;
        let headers = keyed_headers.clone();
        async move {
            request(
                addr,
                "POST",
                "/v1/functions/echo:invoke",
                &headers,
                br#"{"input":998}"#,
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.state.invocation_snapshot().waiters_global != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the keyed sync waiter attaches before the switches");
    let callback = request(
        server.api_addr,
        "POST",
        &format!("/v1/internal/executions/{first_id}:complete"),
        &headers,
        br#"{"success":true,"output":{"from":"callback"}}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{callback:?}");
    let first_path = format!("/v1/executions/{first_id}");
    let first_status = request(server.api_addr, "GET", &first_path, &[], &[]).await;
    assert_eq!(first_status.status, 200);
    assert_eq!(first_status.json()["status"], "success");
    assert_eq!(first_status.json()["output"], json!({"from": "callback"}));

    for (revision, strategy) in ["shared-queue", "per-function"].into_iter().enumerate() {
        let switched = call(
            &server,
            "PATCH",
            "/scheduler",
            json!({
                "expectedRevision": revision, "values": {"strategy": strategy},
            }),
        )
        .await;
        assert_eq!(switched.status, 200, "{switched:?}");
        assert_eq!(
            call(&server, "GET", "/scheduler", Value::Null).await.json()["strategy"],
            strategy
        );
        let replay = enqueue_keyed(br#"{"input":999}"#).await;
        assert_eq!(replay.status, 202);
        assert_eq!(replay.json()["executionId"], id);
        assert_eq!(server.state.queue_snapshot().pending, 1);
        assert_eq!(upstream.request_count(), 1);
        assert!(!sync_waiter.is_finished());
        let metrics = request(
            server.management_addr,
            "GET",
            "/actuator/prometheus",
            &[],
            &[],
        )
        .await;
        assert_eq!(metrics.status, 200);
        let gauges: Vec<_> = metrics
            .text()
            .lines()
            .filter(|line| line.starts_with("scheduler_active{"))
            .collect();
        assert_eq!(gauges.len(), 2);
        for id in ["per-function", "shared-queue"] {
            let sample = format!(
                "scheduler_active{{strategy=\"{id}\"}} {}",
                usize::from(id == strategy)
            );
            assert!(gauges.contains(&sample.as_str()), "missing gauge {sample}");
        }
        assert!(metrics.text().lines().any(|line| line
            == format!(
                "scheduler_switch_total{{outcome=\"committed\"}} {}",
                revision + 1
            )));
        assert!(
            metrics
                .text()
                .lines()
                .any(|line| line == "scheduler_pending 1")
        );
    }
    let held = server.state.invocation_snapshot();
    assert_eq!(
        held.executions_global, 1,
        "only the queued execution is live"
    );
    assert_eq!(held.concurrency_by_generation.values().sum::<usize>(), 1);

    release.send(true).unwrap();
    let path = format!("/v1/executions/{id}");
    let completed = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let response = request(server.api_addr, "GET", &path, &[], &[]).await;
            assert_eq!(response.status, 200, "{response:?}");
            let response = response.json();
            if response["status"] == "success" {
                break response;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("pending invocation must complete after the switch");
    assert_eq!(completed["output"], json!({"ok":true}));
    let sync_response = sync_waiter.await.unwrap();
    assert_eq!(sync_response.status, 200);
    assert_eq!(sync_response.json()["executionId"], id);
    assert_eq!(sync_response.json()["output"], completed["output"]);
    let replay = enqueue_keyed(br#"{"input":999}"#).await;
    assert_eq!(replay.status, 202);
    assert_eq!(replay.json()["executionId"], id);
    assert_eq!(replay.json()["output"], completed["output"]);
    let stored_input: Value = serde_json::from_slice(&upstream.requests()[1].body).unwrap();
    assert_eq!(stored_input["input"], 2);
    assert_eq!(server.state.queue_snapshot().pending, 0);
    let after_drain = request(server.api_addr, "GET", &first_path, &[], &[]).await;
    assert_eq!(after_drain.json(), first_status.json());
    server.shutdown().await;
    assert_eq!(upstream.request_count(), 2);
    upstream.shutdown().await;
}

#[cfg(feature = "forecasting")]
#[tokio::test]
async fn forecasting_patches_use_the_shared_revision_and_preserve_unedited_options() {
    use std::time::Duration;

    let unconfigured = enabled().await;
    assert_eq!(
        call(&unconfigured, "GET", "/forecasting", Value::Null)
            .await
            .status,
        404
    );
    unconfigured.shutdown().await;
    let mut config = common::direct_default();
    config.experimental_in_memory = true;
    config.metrics_profile = MetricsProfile::Advanced;
    config.runtime_config_enabled = true;
    config.forecasting.enabled = true;
    config.forecasting.node_id = "edge".into();
    config.forecasting.window = Duration::from_secs(10);
    config.forecasting.max_age = Duration::from_secs(60);
    config.forecasting.history = 16;
    let server = TestServer::start(config).await;
    let initial = call(&server, "GET", "", Value::Null).await.json();
    assert_eq!(initial["revision"], 0);
    let forecast = &initial["namespaces"]["forecasting"];
    assert_eq!(forecast["provider"], "ewma");
    let expected_providers = if cfg!(feature = "forecasting-wasm") {
        json!(["ewma", "oracle", "holt", "ari", "holt_wasm"])
    } else {
        json!(["ewma", "oracle", "holt", "ari"])
    };
    assert_eq!(forecast["available"], expected_providers);
    assert_eq!(forecast["persistence"], "restart");

    let oracle =
        include_str!("../../../../../tools/java-oracles/forecasting-selection/results.tsv");
    assert_eq!(oracle.lines().count(), 11);
    for case in oracle.lines() {
        let mut columns = case.split('\t');
        let label = columns.next().unwrap();
        let values: Value = serde_json::from_str(columns.next().unwrap()).unwrap();
        let errors: Vec<String> = if cfg!(feature = "forecasting-wasm") && label == "wasm_missing" {
            Vec::new()
        } else {
            serde_json::from_str(columns.next().unwrap()).unwrap()
        };
        let preview = call(&server, "POST", "/forecasting/validate", values.clone()).await;
        if errors.is_empty() {
            assert_eq!(preview.status, 200, "{label}: {preview:?}");
            assert_eq!(preview.json(), json!({"valid":true}));
        } else {
            assert_eq!(preview.status, 422, "{label}: {preview:?}");
            assert_eq!(preview.json()["errors"], json!(errors));
            assert_eq!(preview.json()["error"], "RUNTIME_CONFIG_VALIDATION_FAILED");
            let update = call(
                &server,
                "PATCH",
                "/forecasting",
                json!({"expectedRevision":0,"values":values}),
            )
            .await;
            assert_eq!(update.status, 422, "{label}: {update:?}");
            assert_eq!(update.json(), preview.json());
        }
        assert_eq!(call(&server, "GET", "", Value::Null).await.json(), initial);
    }

    let values = json!({"provider":"ari","ariOrder":7.0,"holtDamping":0.8});
    let preview = call(&server, "POST", "/forecasting/validate", values.clone()).await;
    assert_eq!(preview.status, 200);
    assert_eq!(call(&server, "GET", "", Value::Null).await.json(), initial);
    let update = call(
        &server,
        "PATCH",
        "/forecasting",
        json!({"expectedRevision":0,"values":values}),
    )
    .await;
    assert_eq!(update.status, 200, "{update:?}");
    let snapshot = update.json();
    assert_eq!(snapshot["revision"], 1);
    let current = call(&server, "GET", "/forecasting", Value::Null)
        .await
        .json();
    assert_eq!(
        current,
        snapshot["effectiveConfig"]["namespaces"]["forecasting"]
    );
    assert_eq!(current["provider"], "ari");
    assert_eq!(current["ariOrder"], 7);
    assert_eq!(current["holtDamping"], 0.8);
    assert_eq!(current["holtLevel"], forecast["holtLevel"]);

    let stale = call(
        &server,
        "PATCH",
        "/control-plane",
        json!({"expectedRevision":0,"values":{"rateMaxPerSecond":123}}),
    )
    .await;
    assert_eq!(stale.status, 409);
    let metrics = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert!(metrics.text().contains(
        "controlplane_runtime_config_updates_total{namespace=\"forecasting\",status=\"success\"} 1"
    ));
    assert!(!metrics.text().contains(
        "controlplane_runtime_config_updates_total{namespace=\"scheduler\",status=\"success\"} 1"
    ));
    server.shutdown().await;
}
