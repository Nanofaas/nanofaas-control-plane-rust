//! Observable invocation-envelope sharing through the public router.
//!
//! These tests assert raw envelope bytes and allocation identity rather than
//! only parsed JSON. They are red before the bounded weak delivery cache exists.

mod common;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::Request;
use axum::response::Response;
use common::{FakeUpstream, FakeUpstreamConfig};
use http_body_util::BodyExt;
use nanofaas_control_plane::{AppState, Config, router};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::watch;
use tower::ServiceExt;

fn json_request(method: &str, path: &str, key: Option<&str>, body: Value) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json");
    if let Some(key) = key {
        builder = builder.header("idempotency-key", key);
    }
    builder.body(Body::from(body.to_string())).unwrap()
}

async fn call(app: &Router, request: Request<Body>) -> Response {
    app.clone().oneshot(request).await.unwrap()
}

async fn register(app: &Router, spec: Value) {
    let response = call(app, json_request("POST", "/v1/functions", None, spec)).await;
    assert_eq!(response.status(), 201, "registration failed");
}

/// Reads the first data frame and drops the Body while keeping the frame's
/// Bytes. This is the downstream ownership case the shared owner must serve.
async fn first_frame(response: Response) -> Bytes {
    assert_eq!(response.status(), 200);
    let mut body = response.into_body();
    let bytes = body.frame().await.unwrap().unwrap().into_data().unwrap();
    drop(body);
    bytes
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn local_spec(name: &str) -> Value {
    json!({"name": name, "image": "unused", "executionMode": "LOCAL", "maxRetries": 0})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_initial_waiters_and_archived_replay_share_one_allocation() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#""shared-upstream""#.to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let app = router(state.clone());
    register(
        &app,
        json!({
            "name": "shared", "image": "unused", "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(), "concurrency": 8,
            "timeoutMs": 30000, "maxRetries": 0
        }),
    )
    .await;

    let path = "/v1/functions/shared:invoke";
    let mut waiters = Vec::new();
    for _ in 0..4 {
        let app = app.clone();
        waiters.push(tokio::spawn(async move {
            first_frame(
                call(
                    &app,
                    json_request("POST", path, Some("shared-key"), json!({"input": 1})),
                )
                .await,
            )
            .await
        }));
    }
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.invocation_snapshot().waiters_global != 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all four initial callers must subscribe before settlement");
    assert_eq!(upstream.request_count(), 1);
    release.send(true).unwrap();
    let mut frames = Vec::new();
    for waiter in waiters {
        frames.push(waiter.await.unwrap());
    }
    let first = &frames[0];
    for other in &frames[1..] {
        assert_eq!(
            first.as_ref(),
            other.as_ref(),
            "initial waiters received different wire bytes"
        );
        assert_eq!(
            first.as_ptr(),
            other.as_ptr(),
            "initial waiters did not share the encoded allocation"
        );
    }
    assert_eq!(upstream.request_count(), 1);

    let replay = first_frame(
        call(
            &app,
            json_request(
                "POST",
                path,
                Some("shared-key"),
                json!({"input": "replacement"}),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        first.as_ref(),
        replay.as_ref(),
        "archived replay changed the wire bytes"
    );
    assert_eq!(
        first.as_ptr(),
        replay.as_ptr(),
        "archived replay reserialized while a delivery frame was live"
    );
    state.begin_shutdown();
    upstream.shutdown().await;
}

#[tokio::test]
async fn distinct_execution_ids_never_mix_raw_bytes() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let app = router(state.clone());
    register(&app, local_spec("distinct")).await;

    let path = "/v1/functions/distinct:invoke";
    let alpha = first_frame(
        call(
            &app,
            json_request(
                "POST",
                path,
                Some("key-alpha"),
                json!({"input": {"value": "alpha"}}),
            ),
        )
        .await,
    )
    .await;
    let beta = first_frame(
        call(
            &app,
            json_request(
                "POST",
                path,
                Some("key-beta"),
                json!({"input": {"value": "beta"}}),
            ),
        )
        .await,
    )
    .await;

    assert_ne!(alpha.as_ref(), beta.as_ref());
    assert_ne!(alpha.as_ptr(), beta.as_ptr());
    let alpha_json: Value = serde_json::from_slice(&alpha).unwrap();
    let beta_json: Value = serde_json::from_slice(&beta).unwrap();
    assert_ne!(alpha_json["executionId"], beta_json["executionId"]);
    assert_eq!(alpha_json["output"], json!({"value": "alpha"}));
    assert_eq!(beta_json["output"], json!({"value": "beta"}));
    let alpha_id = alpha_json["executionId"].as_str().unwrap();
    let beta_id = beta_json["executionId"].as_str().unwrap();
    assert!(contains(&alpha, alpha_id.as_bytes()));
    assert!(contains(&beta, beta_id.as_bytes()));
    assert!(!contains(&alpha, beta_id.as_bytes()));
    assert!(!contains(&beta, alpha_id.as_bytes()));
    state.begin_shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_zero_status_and_archived_null_are_encoded_separately() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: br#""late""#.to_vec(),
        release: Some(gate),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let app = router(state.clone());
    register(
        &app,
        json!({
            "name": "callback-view", "image": "unused", "executionMode": "EXTERNAL",
            "endpointUrl": upstream.url(), "maxRetries": 0, "timeoutMs": 5000
        }),
    )
    .await;

    let path = "/v1/functions/callback-view:invoke";
    let caller_app = app.clone();
    let caller = tokio::spawn(async move {
        first_frame(
            call(
                &caller_app,
                json_request("POST", path, Some("zero-key"), json!({"input": 1})),
            )
            .await,
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let callback = call(
        &app,
        json_request(
            "POST",
            &format!("/v1/internal/executions/{execution_id}:complete"),
            None,
            json!({
                "success": true,
                "statusCode": 0,
                "output": {"original": 123},
                "headers": {"X-Result": "same"}
            }),
        ),
    )
    .await;
    assert_eq!(callback.status(), 204);

    let fresh = caller.await.unwrap();
    assert!(
        contains(&fresh, b"\"statusCode\":0"),
        "a fresh callback status 0 must stay 0 on its own delivery"
    );
    let replay = first_frame(
        call(
            &app,
            json_request("POST", path, Some("zero-key"), json!({"input": 2})),
        )
        .await,
    )
    .await;
    assert!(
        contains(&replay, b"\"statusCode\":null"),
        "an archived replay must carry a null status"
    );
    assert_ne!(fresh.as_ref(), replay.as_ref());
    assert_ne!(
        fresh.as_ptr(),
        replay.as_ptr(),
        "distinct envelope views must not share encoded bytes"
    );
    release.send(true).unwrap();
    state.begin_shutdown();
    upstream.shutdown().await;
}
