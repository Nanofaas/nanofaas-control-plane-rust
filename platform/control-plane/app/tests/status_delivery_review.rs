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

async fn get(app: &Router, path: &str) -> axum::response::Response {
    app.clone()
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn terminal_status_shares_bytes_without_colliding_with_invocation_or_reviving_eviction() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        outcome_bytes: 4096,
        ..Config::default()
    })
    .await
    .unwrap();
    let app = router(state.clone());
    assert_eq!(
        call(
            &app,
            "/v1/functions",
            None,
            json!({
                "name":"status-review", "image":"unused", "executionMode":"LOCAL", "maxRetries":0
            })
        )
        .await
        .status(),
        201
    );
    let invoke = "/v1/functions/status-review:invoke";
    let original = json!({"value":123,"padding":"x".repeat(1024)});
    let post = frame(call(&app, invoke, Some("original"), json!({"input":original})).await).await;
    let post_json: Value = serde_json::from_slice(&post).unwrap();
    let id = post_json["executionId"].as_str().unwrap();
    let path = format!("/v1/executions/{id}");
    let first = frame(get(&app, &path).await).await;
    let status_json: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(status_json["executionId"], id);
    assert_eq!(status_json["output"], original);
    assert!(status_json["startedAt"].is_string());
    assert!(status_json["finishedAt"].is_string());
    assert_ne!(
        post.as_ptr(),
        first.as_ptr(),
        "GET and POST are different envelopes"
    );
    let survivor = first.clone();
    drop(first);
    let second = frame(get(&app, &path).await).await;
    assert_eq!(second, survivor);
    assert_eq!(
        second.as_ptr(),
        survivor.as_ptr(),
        "terminal GET duplicated retained transport bytes"
    );
    let replacement = frame(
        call(
            &app,
            invoke,
            Some("replacement"),
            json!({"input":"y".repeat(3072)}),
        )
        .await,
    )
    .await;
    let replacement_json: Value = serde_json::from_slice(&replacement).unwrap();
    assert_ne!(replacement_json["executionId"], id);
    assert_eq!(
        get(&app, &path).await.status(),
        404,
        "delivery cache revived evicted status"
    );
    assert_eq!(
        call(
            &app,
            invoke,
            Some("original"),
            json!({"input":"replacement-for-evicted"})
        )
        .await
        .status(),
        410,
        "held bytes must not revive an evicted keyed result"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&survivor).unwrap(),
        status_json
    );
    state.begin_shutdown();
}
