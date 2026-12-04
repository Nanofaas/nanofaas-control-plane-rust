#![cfg(feature = "runtime-config")]

mod common;

use common::{HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};

const ADMIN: &str = "/v1/admin/runtime-config";

async fn call(server: &TestServer, method: &str, suffix: &str, value: Value) -> HttpResponse {
    request(
        server.api_addr,
        method,
        &format!("{ADMIN}{suffix}"),
        &[("Content-Type".into(), "application/json".into())],
        &serde_json::to_vec(&value).unwrap(),
    )
    .await
}

async fn enabled() -> TestServer {
    TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
        ..common::direct_default()
    })
    .await
}

#[tokio::test]
async fn runtime_config_is_opt_in() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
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

#[tokio::test]
async fn null_and_invalid_limits_do_not_commit_and_valid_patch_advances_revision() {
    let server = enabled().await;
    let initial = call(&server, "GET", "", Value::Null).await;
    assert_eq!(initial.status, 200);
    assert_eq!(initial.json()["revision"], 0);
    for values in [
        json!({"rateMaxPerSecond":null}),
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
    server.shutdown().await;
}

#[tokio::test]
async fn rate_change_reaches_invocation_and_admin_metrics() {
    let server = TestServer::start(Config {
        runtime_config_enabled: true,
        experimental_in_memory: true,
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
        br#"{"name":"echo","image":"unused","executionMode":"LOCAL"}"#,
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

#[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
#[tokio::test]
async fn scheduler_namespace_needs_a_built_queue() {
    let server = enabled().await;
    assert_eq!(
        call(&server, "GET", "/scheduler", Value::Null).await.status,
        404
    );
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
    assert_eq!(enqueue(br#"{"input":1}"#).await.status, 202);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(3)).await);
    let second = enqueue(br#"{"input":2}"#).await;
    assert_eq!(second.status, 202, "{second:?}");
    let second = second.json();
    let id = second["executionId"].as_str().unwrap();
    assert_eq!(server.state.queue_snapshot().pending, 1);

    let switched = call(
        &server,
        "PATCH",
        "/scheduler",
        json!({
            "expectedRevision": 0, "values": {"strategy": "shared-queue"},
        }),
    )
    .await;
    assert_eq!(switched.status, 200, "{switched:?}");
    assert_eq!(
        switched.json()["effectiveConfig"]["namespaces"]["scheduler"]["strategy"],
        "shared-queue"
    );
    assert_eq!(server.state.queue_snapshot().pending, 1);
    assert_eq!(upstream.request_count(), 1);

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
    assert_eq!(server.state.queue_snapshot().pending, 0);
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

    let oracle = include_str!("../../../tools/java-oracles/forecasting-selection/results.tsv");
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
            assert_eq!(preview.json(), json!({"errors":errors}));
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
