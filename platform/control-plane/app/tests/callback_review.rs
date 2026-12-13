//! Independent source-derived review: callback body binding precedes the
//! completion path. Java `InvocationController.completeExecution` uses
//! `@RequestBody @Valid InvocationResult`; a valid body for an unknown
//! execution returns 204 in M2 Task 2a.
use nanofaas_control_plane::{AppState, Config, serve_with_shutdown};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    time::{Duration, timeout},
};

#[tokio::test]
async fn malformed_callback_body_is_rejected_and_a_valid_unknown_execution_returns_204() {
    let state = AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = api.local_addr().unwrap();
    let management = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, rx) = oneshot::channel();
    let server = tokio::spawn(serve_with_shutdown(state, api, management, async {
        let _ = rx.await;
    }));
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    for (content_type, body, expected) in [
        ("application/json", "{", 400),
        ("application/json", "null", 400),
        ("application/json", "", 400),
        ("text/plain", "{}", 415),
        ("application/json", "{\"success\":true}", 204),
    ] {
        let response = client
            .post(format!(
                "http://{address}/v1/internal/executions/example:complete"
            ))
            .header("Content-Type", content_type)
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status().as_u16(),
            expected,
            "content type {content_type}, body {body:?}"
        );
    }
    tx.send(()).unwrap();
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
