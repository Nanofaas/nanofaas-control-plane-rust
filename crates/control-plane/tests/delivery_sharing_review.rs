//! Independent ownership acceptance through the public router.
mod common;
use axum::{
    Router,
    body::{Body, Bytes},
    http::Request,
};
use http_body_util::BodyExt;
use nanofaas_control_plane::{AppState, Config, router};
use serde_json::{Value, json};
use tower::ServiceExt;

async fn call(
    app: &Router,
    path: &str,
    key: Option<&str>,
    body: Value,
) -> axum::response::Response {
    let mut request = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    app.clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap()
}

async fn frame(response: axum::response::Response) -> Bytes {
    assert_eq!(response.status(), 200);
    let mut body = response.into_body();
    let bytes = body.frame().await.unwrap().unwrap().into_data().unwrap();
    // Dropping Body must not invalidate or prematurely release transport-held bytes.
    drop(body);
    bytes
}

#[tokio::test]
async fn replay_reuses_encoded_allocation_while_a_transport_frame_survives() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let app = router(state.clone());
    let registration = call(
        &app,
        "/v1/functions",
        None,
        json!({
            "name":"delivery-review", "image":"unused", "executionMode":"LOCAL", "maxRetries":0
        }),
    )
    .await;
    assert_eq!(registration.status(), 201);
    let path = "/v1/functions/delivery-review:invoke";
    let first = frame(
        call(
            &app,
            path,
            Some("shared"),
            json!({"input":{"original":123}}),
        )
        .await,
    )
    .await;
    let expected: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(expected["output"], json!({"original":123}));
    let transport_clone = first.clone();
    drop(first);
    let replay =
        frame(call(&app, path, Some("shared"), json!({"input":"replacement"})).await).await;
    assert_eq!(transport_clone, replay, "replay wire bytes changed");
    assert_eq!(
        transport_clone.as_ptr(),
        replay.as_ptr(),
        "same terminal result was serialized again despite a surviving transport frame"
    );

    let other = frame(call(&app, path, Some("different"), json!({"input":"distinct"})).await).await;
    let other_json: Value = serde_json::from_slice(&other).unwrap();
    assert_eq!(other_json["output"], "distinct");
    assert_ne!(other_json["executionId"], expected["executionId"]);
    assert_ne!(other.as_ptr(), replay.as_ptr());
    assert_eq!(
        serde_json::from_slice::<Value>(&transport_clone).unwrap(),
        expected
    );
    state.begin_shutdown();
}

#[tokio::test]
async fn fresh_zero_status_and_archived_null_do_not_share_the_wrong_envelope() {
    use common::{FakeUpstream, FakeUpstreamConfig};
    use std::time::Duration;
    let (release, gate) = tokio::sync::watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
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
    let registration = call(
        &app,
        "/v1/functions",
        None,
        json!({
            "name":"callback-view", "image":"unused", "executionMode":"EXTERNAL",
            "endpointUrl":upstream.url(), "maxRetries":0, "timeoutMs":5000
        }),
    )
    .await;
    assert_eq!(registration.status(), 201);
    let caller_app = app.clone();
    let first = tokio::spawn(async move {
        call(
            &caller_app,
            "/v1/functions/callback-view:invoke",
            Some("key"),
            json!({"input":1}),
        )
        .await
    });
    assert!(upstream.wait_for_requests(1, Duration::from_secs(2)).await);
    let id = upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    let callback = call(
        &app,
        &format!("/v1/internal/executions/{id}:complete"),
        None,
        json!({
            "success":true, "statusCode":0, "output":{"original":123}, "headers":{"X-Result":"same"}
        }),
    )
    .await;
    assert_eq!(callback.status(), 204);
    let fresh = frame(first.await.unwrap()).await;
    let replay = frame(
        call(
            &app,
            "/v1/functions/callback-view:invoke",
            Some("key"),
            json!({"input":2}),
        )
        .await,
    )
    .await;
    let mut expected: Value = serde_json::from_slice(&fresh).unwrap();
    assert_eq!(expected["statusCode"], 0);
    expected["statusCode"] = Value::Null;
    assert_eq!(serde_json::from_slice::<Value>(&replay).unwrap(), expected);
    assert_ne!(
        fresh.as_ptr(),
        replay.as_ptr(),
        "different envelopes must remain distinct while both frames are live"
    );
    assert_eq!(upstream.request_count(), 1);
    release.send(true).unwrap();
    state.begin_shutdown();
    upstream.shutdown().await;
}
