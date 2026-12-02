//! Focused HTTP checks for the canonical GLOBAL rate limiter (M2 Task 5b3c1).
//!
//! The independent process/router review in `rate_inputs_review.rs` covers the
//! signed startup inputs, zero-rate scope, ingress precedence and keep-alive.
//! These tests add the remaining request-shape cases without asserting a
//! wall-clock quota: every refusal here uses a zero limit, so the outcome is
//! deterministic regardless of the current epoch second.

mod common;

use common::{HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::json;
use std::net::SocketAddr;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

fn zero_rate_config() -> Config {
    Config {
        experimental_in_memory: true,
        rate_max_per_second: 0,
        ..Config::default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

async fn register_local(server: &TestServer, name: &str) {
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        serde_json::to_vec(&json!({
            "name": name,
            "image": "unused",
            "executionMode": "LOCAL",
            "maxRetries": 0
        }))
        .expect("registration JSON")
        .as_slice(),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
}

fn assert_rate_refusal(response: &HttpResponse, context: &str) {
    assert_eq!(response.status, 429, "{context}: {}", response.text());
    assert!(response.body.is_empty(), "{context}: body must be empty");
    assert_eq!(
        response.header("retry-after"),
        Some("1"),
        "{context}: Retry-After"
    );
}

#[tokio::test]
async fn malformed_json_below_the_limit_is_refused_before_parsing_at_zero_rate() {
    let server = TestServer::start(zero_rate_config()).await;
    register_local(&server, "rate-malformed").await;

    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/rate-malformed:invoke",
        &json_headers(),
        br#"{"input":"#,
    )
    .await;
    assert_rate_refusal(&response, "malformed JSON");

    server.shutdown().await;
}

#[tokio::test]
async fn percent_encoded_enqueue_path_is_refused_at_zero_rate() {
    let server = TestServer::start(zero_rate_config()).await;

    // Axum's `Path` extractor decodes the percent-encoded colon, so the suffix
    // is recognized exactly as the Java `PathContainer` does.
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/missing%3Aenqueue",
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_rate_refusal(&response, "percent-encoded enqueue");

    server.shutdown().await;
}

#[tokio::test]
async fn malformed_transport_body_follows_the_existing_bad_request_path() {
    let server = TestServer::start(zero_rate_config()).await;
    let addr: SocketAddr = server.api_addr;
    let mut stream = TcpStream::connect(addr).await.expect("connect");

    // Declare more body bytes than are sent, then half-close the write side.
    // The refused drain observes the truncated transport and maps it to the
    // existing explicit 400 path instead of panicking.
    let head = format!(
        "POST /v1/functions/missing:invoke HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: application/json\r\nContent-Length: 10\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.expect("write head");
    stream.write_all(b"null").await.expect("write partial body");
    stream.shutdown().await.expect("half-close write side");

    let response = common::read_response_from_stream(&mut stream)
        .await
        .expect("one response before close");
    assert_eq!(response.status, 400, "{}", response.text());

    // The process must still serve requests after the malformed transport.
    assert_eq!(
        request(server.api_addr, "GET", "/v1/functions", &[], &[])
            .await
            .status,
        200
    );

    server.shutdown().await;
}

#[tokio::test]
async fn empty_captured_name_matches_the_invocation_routes_and_is_refused() {
    let server = TestServer::start(zero_rate_config()).await;

    // Spring 7.1's mixed capture-plus-literal segment uses the `(.*)` capture,
    // so `:invoke` and `%3Ainvoke` match with an empty captured name. Both are
    // invocation requests and must be rate-refused before controller lookup.
    for path in [
        "/v1/functions/:invoke",
        "/v1/functions/%3Ainvoke",
        "/v1/functions/:enqueue",
        "/v1/functions/%3Aenqueue",
    ] {
        let response = request(server.api_addr, "POST", path, &json_headers(), b"{}").await;
        assert_rate_refusal(&response, path);
    }

    server.shutdown().await;
}

#[tokio::test]
async fn literal_matrix_parameters_are_stripped_before_routing() {
    let server = TestServer::start(zero_rate_config()).await;

    for path in [
        // Matrix parameter after the invocation suffix.
        "/v1/functions/missing:invoke;v=1",
        // Matrix parameter on a literal base segment.
        "/v1;v=1/functions/missing:invoke",
        // Matrix parameter after the suffix whose value looks like another
        // invocation suffix; it is still stripped before matching.
        "/v1/functions/foo:invoke;bar=%3Aenqueue",
        // Encoded semicolon stays part of the captured function name.
        "/v1/functions/semi%3Bcolon:invoke",
        // Encoded slash also stays inside the captured name.
        "/v1/functions/slash%2Finside:invoke",
    ] {
        let response = request(server.api_addr, "POST", path, &json_headers(), b"{}").await;
        assert_rate_refusal(&response, path);
    }

    server.shutdown().await;
}

#[tokio::test]
async fn matrix_parameters_that_remove_the_suffix_are_not_invocation_routes() {
    let server = TestServer::start(zero_rate_config()).await;

    // The raw segment `foo;bar:invoke` is `foo` plus matrix parameters; the
    // `:invoke` suffix is not part of the segment value. The normalized path
    // `/v1/functions/foo` has no POST handler, so it is 405 rather than a rate
    // refusal.
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/foo;bar:invoke",
        &json_headers(),
        b"{}",
    )
    .await;
    assert_eq!(response.status, 405, "{}", response.text());
    assert!(response.header("retry-after").is_none());

    // A trailing slash is a distinct path and does not match the route.
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/foo:invoke/",
        &json_headers(),
        b"{}",
    )
    .await;
    assert_eq!(response.status, 404, "{}", response.text());
    assert!(response.header("retry-after").is_none());

    server.shutdown().await;
}

#[tokio::test]
async fn query_string_is_preserved_when_matrix_parameters_are_normalized() {
    let server = TestServer::start(zero_rate_config()).await;

    // The literal semicolon in the path is stripped, while the query (which
    // also contains semicolons) is left untouched. Both requests are refused
    // at the invocation route.
    for path in [
        "/v1/functions/missing:invoke;v=1?x=%3B;y=2",
        "/v1/functions/missing:invoke?v=1;x=2",
        "/v1/functions/missing%3Ainvoke?x=%3B",
    ] {
        let response = request(server.api_addr, "POST", path, &json_headers(), b"{}").await;
        assert_rate_refusal(&response, path);
    }

    server.shutdown().await;
}

#[tokio::test]
async fn default_rate_admits_a_local_invocation() {
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await;
    register_local(&server, "rate-default").await;

    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/rate-default:invoke",
        &json_headers(),
        br#"{"input":7}"#,
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(response.json()["output"], 7);

    server.shutdown().await;
}
