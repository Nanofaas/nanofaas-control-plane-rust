//! M2 Task 5b4: Java `@NotBlank` method validation on invocation names and
//! execution-status IDs, with the pinned Hibernate Validator `String.isBlank`
//! semantics and source-derived argument/validation ordering.
//!
//! The Unicode cases mirror `.local/java-probes/notblank-results.tsv`; the
//! ordering cases mirror the pinned `InvocationController` parameter order and
//! `GlobalExceptionHandler` response shapes. No Java server is claimed.

mod common;

use common::{HttpResponse, TestServer, raw_request_on_stream, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;

fn experimental() -> Config {
    Config {
        experimental_in_memory: true,
        ..common::direct_default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

/// Percent-encodes a decoded path segment so the test sends exactly the bytes
/// the client would send. ASCII unreserved characters stay literal.
fn encode_segment(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(*byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn invoke_path(name: &str) -> String {
    format!("/v1/functions/{}:invoke", encode_segment(name))
}

fn enqueue_path(name: &str) -> String {
    format!("/v1/functions/{}:enqueue", encode_segment(name))
}

fn validation_body(detail: &str) -> Value {
    json!({
        "error": "VALIDATION_ERROR",
        "message": "Request validation failed",
        "details": [detail],
    })
}

fn details(body: &Value) -> BTreeSet<String> {
    body["details"]
        .as_array()
        .expect("details array")
        .iter()
        .map(|detail| detail.as_str().expect("detail string").to_string())
        .collect()
}

async fn post(
    server: &TestServer,
    path: &str,
    headers: &[(String, String)],
    body: &[u8],
) -> HttpResponse {
    request(server.api_addr, "POST", path, headers, body).await
}

async fn register_local(server: &TestServer, name: &str) {
    let response = post(
        server,
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&json!({
            "name": name,
            "image": "img:latest",
            "executionMode": "ECHO",
            "maxRetries": 0,
        }))
        .expect("registration JSON"),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
}

fn chunked_request(addr: SocketAddr, path: &str, body: &[u8], chunk_size: usize) -> Vec<u8> {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
    )
    .into_bytes();
    for chunk in body.chunks(chunk_size) {
        request.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        request.extend_from_slice(chunk);
        request.extend_from_slice(b"\r\n");
    }
    request.extend_from_slice(b"0\r\n\r\n");
    request
}

async fn raw(addr: SocketAddr, bytes: &[u8]) -> HttpResponse {
    let mut stream = TcpStream::connect(addr).await.expect("raw connection");
    tokio::time::timeout(
        Duration::from_secs(5),
        raw_request_on_stream(&mut stream, bytes),
    )
    .await
    .expect("raw response deadline")
    .expect("raw response")
}

#[tokio::test]
async fn method_not_allowed_lists_supported_methods_for_plain_function_paths() {
    let server = TestServer::start(experimental()).await;
    for (method, path, expected) in [
        (
            "POST",
            "/v1/functions/missing",
            &["DELETE", "GET", "HEAD", "PATCH"][..],
        ),
        ("PUT", "/v1/functions", &["GET", "HEAD", "POST"][..]),
    ] {
        let response = request(server.api_addr, method, path, &[], b"").await;
        assert_eq!(response.status, 405, "{method} {path}");
        assert_eq!(response.header("content-type"), Some("application/json"));
        assert_eq!(
            response.json(),
            json!({
                "error": "METHOD_NOT_ALLOWED",
                "message": format!("Request method '{method}' is not supported.")
            })
        );
        let allow = response.header("allow").expect("405 must include Allow");
        let methods: BTreeSet<_> = allow.split(',').map(str::trim).collect();
        assert_eq!(
            methods,
            expected.iter().copied().collect(),
            "{method} {path}"
        );
    }
    server.shutdown().await;
}

#[tokio::test]
async fn routing_errors_match_the_java_json_contract() {
    let server = TestServer::start(experimental()).await;
    let path = "/route-audit-absent;foo=1/a%20b";
    for (target, resource) in [
        (path, &path[1..]),
        ("/", ""),
        ("/absent//part?x=1", "absent/part"),
    ] {
        let response = request(server.api_addr, "GET", target, &[], b"").await;
        assert_eq!(response.status, 404);
        assert_eq!(response.header("content-type"), Some("application/json"));
        assert_eq!(
            response.json(),
            json!({
                "error": "NOT_FOUND",
                "message": format!(
                    "No static resource {resource} for request 'http://{}{target}'.",
                    server.api_addr
                )
            })
        );
    }

    let head = request(server.api_addr, "HEAD", path, &[], b"").await;
    assert_eq!(head.status, 404);
    assert_eq!(head.header("content-type"), Some("application/json"));
    assert!(head.body.is_empty());
    let missing_function = request(server.api_addr, "GET", "/v1/functions/missing", &[], b"").await;
    assert_eq!(missing_function.json()["error"], "FUNCTION_NOT_FOUND");
    let html = [("Accept".into(), "text/html".into())];
    assert_eq!(
        request(server.api_addr, "GET", path, &html, b"")
            .await
            .status,
        404
    );
    assert_eq!(
        request(server.api_addr, "OPTIONS", "/v1/functions", &[], b"")
            .await
            .status,
        405
    );
    server.shutdown().await;
}

#[tokio::test]
async fn blank_and_nonblank_unicode_names_follow_hibernate_not_blank() {
    let server = TestServer::start(experimental()).await;
    let body = br#"{"input":1}"#;

    // Actual Hibernate Validator 9.1.6.Final results for null/empty/Unicode.
    let blank = [
        "", " ", "\t", "\u{001C}", "\u{1680}", "\u{2003}", "\u{2028}", "\u{3000}",
    ];
    let nonblank = ["x", "\u{0085}", "\u{00A0}", "\u{2007}", "\u{202F}", " x "];

    for name in blank {
        let response = post(&server, &invoke_path(name), &json_headers(), body).await;
        assert_eq!(
            response.status,
            400,
            "invoke blank {name:?}: {}",
            response.text()
        );
        assert_eq!(
            response.json(),
            validation_body("name: Function name is required"),
            "invoke blank {name:?}"
        );

        let response = post(&server, &enqueue_path(name), &json_headers(), body).await;
        assert_eq!(
            response.status,
            400,
            "enqueue blank {name:?}: {}",
            response.text()
        );
        assert_eq!(
            response.json(),
            validation_body("name: Function name is required"),
            "enqueue blank {name:?}"
        );
    }

    for name in nonblank {
        let response = post(&server, &invoke_path(name), &json_headers(), body).await;
        assert_eq!(
            response.status,
            404,
            "invoke nonblank {name:?} must reach lookup: {}",
            response.text()
        );
        let response = post(&server, &enqueue_path(name), &json_headers(), body).await;
        assert_eq!(
            response.status,
            404,
            "enqueue nonblank {name:?} must reach lookup: {}",
            response.text()
        );
    }

    // The accepted PathPattern mapping already treats these as invocations with
    // an empty captured name; the new method constraint then refuses them.
    for path in ["/v1/functions/:invoke", "/v1/functions/%3Ainvoke"] {
        let response = post(&server, path, &json_headers(), body).await;
        assert_eq!(response.status, 400, "{path}: {}", response.text());
        assert_eq!(
            response.json(),
            validation_body("name: Function name is required"),
            "{path}"
        );
    }
    let response = post(&server, "/v1/functions/:enqueue", &json_headers(), body).await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert_eq!(
        response.json(),
        validation_body("name: Function name is required")
    );

    server.shutdown().await;
}

#[tokio::test]
async fn get_execution_status_validates_execution_id() {
    let server = TestServer::start(experimental()).await;

    // An empty path segment is unmatched by the route, not a blank variable.
    let response = request(server.api_addr, "GET", "/v1/executions/", &[], &[]).await;
    assert_eq!(response.status, 404, "{}", response.text());
    assert_eq!(response.json()["error"], "NOT_FOUND");

    for execution_id in [
        " ", "\t", "\u{001C}", "\u{1680}", "\u{2003}", "\u{2028}", "\u{3000}",
    ] {
        let path = format!("/v1/executions/{}", encode_segment(execution_id));
        let response = request(server.api_addr, "GET", &path, &[], &[]).await;
        assert_eq!(
            response.status,
            400,
            "GET blank {execution_id:?}: {}",
            response.text()
        );
        assert_eq!(
            response.json(),
            validation_body("executionId: Execution ID is required"),
            "GET blank {execution_id:?}"
        );
    }

    for execution_id in ["\u{0085}", "\u{00A0}", "\u{2007}", "\u{202F}"] {
        let path = format!("/v1/executions/{}", encode_segment(execution_id));
        let response = request(server.api_addr, "GET", &path, &[], &[]).await;
        assert_eq!(
            response.status,
            404,
            "GET nonblank {execution_id:?} must reach the store: {}",
            response.text()
        );
    }

    let response = request(
        server.api_addr,
        "GET",
        "/v1/executions/00000000-0000-4000-8000-000000000000",
        &[],
        &[],
    )
    .await;
    assert_eq!(response.status, 404);

    server.shutdown().await;
}

#[tokio::test]
async fn rate_and_ingress_refusals_precede_name_validation() {
    let server = TestServer::start(Config {
        rate_max_per_second: 0,
        ingress_body_bytes: 64,
        ingress_drain_bytes: 4096,
        ..experimental()
    })
    .await;
    let blank_path = invoke_path(" ");

    let response = post(&server, &blank_path, &json_headers(), br#"{"input":1}"#).await;
    assert_eq!(response.status, 429, "{}", response.text());
    assert!(response.body.is_empty());
    assert_eq!(response.header("retry-after"), Some("1"));

    let declared_oversize = vec![b'x'; 65];
    let response = post(&server, &blank_path, &json_headers(), &declared_oversize).await;
    assert_eq!(response.status, 413, "{}", response.text());
    assert!(response.body.is_empty());

    let chunked_oversize = chunked_request(server.api_addr, &blank_path, &[b'y'; 100], 7);
    let response = raw(server.api_addr, &chunked_oversize).await;
    assert_eq!(response.status, 413, "{}", response.text());
    assert!(response.body.is_empty());

    let malformed = chunked_request(server.api_addr, &blank_path, b"{", 1);
    let response = raw(server.api_addr, &malformed).await;
    assert_eq!(response.status, 429, "rate refusal drains without parsing");
    assert!(response.body.is_empty());

    server.shutdown().await;
}

#[tokio::test]
async fn typed_timeout_conversion_precedes_validation_and_json_parse() {
    let server = TestServer::start(experimental()).await;
    let malformed = br#"{"#;

    // Conversion is an argument-resolution failure: it wins over a blank name
    // and over the controller's manual JSON parse.
    for name in [" ", "missing"] {
        let mut headers = json_headers();
        headers.push(("X-Timeout-Ms".to_string(), "invalid".to_string()));
        let response = post(&server, &invoke_path(name), &headers, malformed).await;
        assert_eq!(
            response.status,
            400,
            "conversion + {name:?}: {}",
            response.text()
        );
        assert_eq!(
            response.json(),
            json!({"error":"BAD_REQUEST","message":"Type mismatch."}),
            "conversion + {name:?}"
        );
    }

    // Range violations are method constraints and run before the manual parse.
    let mut headers = json_headers();
    headers.push(("X-Timeout-Ms".to_string(), "0".to_string()));
    let response = post(&server, &invoke_path("missing"), &headers, malformed).await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert_eq!(
        response.json(),
        validation_body("timeoutMs: X-Timeout-Ms must be at least 1")
    );

    let mut headers = json_headers();
    headers.push(("X-Timeout-Ms".to_string(), "300001".to_string()));
    let response = post(&server, &invoke_path("missing"), &headers, malformed).await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert_eq!(
        response.json(),
        validation_body("timeoutMs: X-Timeout-Ms must be at most 300000")
    );

    // A Java Set of constraint violations: both details, no ordering claim.
    let mut headers = json_headers();
    headers.push(("X-Timeout-Ms".to_string(), "0".to_string()));
    let response = post(&server, &invoke_path(" "), &headers, malformed).await;
    assert_eq!(response.status, 400, "{}", response.text());
    let body = response.json();
    assert_eq!(body["error"], "VALIDATION_ERROR");
    assert_eq!(body["message"], "Request validation failed");
    assert_eq!(
        details(&body),
        BTreeSet::from([
            "name: Function name is required".to_string(),
            "timeoutMs: X-Timeout-Ms must be at least 1".to_string(),
        ])
    );

    // An empty required body is a framework binding error before argument
    // conversion and method validation; the existing BAD_REQUEST path stays.
    let mut headers = json_headers();
    headers.push(("X-Timeout-Ms".to_string(), "invalid".to_string()));
    let response = post(&server, &invoke_path(" "), &headers, &[]).await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert_eq!(
        response.json(),
        json!({"error":"BAD_REQUEST","message":"Invalid request"})
    );

    // Mapping-level media selection precedes controller validation.
    let headers = vec![("Content-Type".to_string(), "text/plain".to_string())];
    let response = post(&server, &invoke_path(" "), &headers, malformed).await;
    assert_eq!(response.status, 415, "{}", response.text());

    server.shutdown().await;
}

#[tokio::test]
async fn method_validation_precedes_manual_json_parse_and_input_checks() {
    let server = TestServer::start(experimental()).await;
    let name_detail = "name: Function name is required";

    for (label, body) in [
        ("malformed", br#"{"#.as_slice()),
        ("missing input", br#"{}"#.as_slice()),
        ("null input", br#"{"input":null}"#.as_slice()),
        ("valid body", br#"{"input":1}"#.as_slice()),
    ] {
        let response = post(&server, &invoke_path(" "), &json_headers(), body).await;
        assert_eq!(response.status, 400, "{label}: {}", response.text());
        assert_eq!(response.json(), validation_body(name_detail), "{label}");
    }

    // Nonblank names keep the existing manual-parse and input checks.
    for malformed in [
        br#"{"input": {"a": "#.as_slice(),
        br#"{"input": "unterminated}"#,
        b"not json",
        br#"{"input": [1,,2]}"#,
    ] {
        let response = post(&server, &invoke_path("missing"), &json_headers(), malformed).await;
        assert_eq!(response.status, 400, "{}", response.text());
        assert_eq!(
            response.json(),
            json!({"error":"BAD_REQUEST","message":"Invalid request"})
        );
    }

    for missing in [
        br#"{"input":null}"#.as_slice(),
        br#"{"metadata":{}}"#,
        br#"{}"#,
    ] {
        let response = post(&server, &invoke_path("missing"), &json_headers(), missing).await;
        assert_eq!(response.status, 400, "{}", response.text());
        assert_eq!(
            response.json(),
            validation_body("input: Input payload is required")
        );
    }

    let response = post(
        &server,
        &invoke_path("missing"),
        &json_headers(),
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(response.status, 404, "{}", response.text());

    register_local(&server, "identity").await;
    let response = post(
        &server,
        &invoke_path("identity"),
        &json_headers(),
        br#"{"input":"hello"}"#,
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(response.json()["status"], "success");
    assert_eq!(response.json()["output"], "hello");

    server.shutdown().await;
}

#[tokio::test]
async fn enqueue_ignores_timeout_header_and_validates_name_before_parse() {
    let server = TestServer::start(experimental()).await;
    register_local(&server, "identity").await;
    let name_detail = "name: Function name is required";
    let mut bad_timeout = json_headers();
    bad_timeout.push(("X-Timeout-Ms".to_string(), "invalid".to_string()));

    for body in [br#"{"input":1}"#.as_slice(), br#"{"#.as_slice()] {
        let response = post(&server, &enqueue_path(" "), &bad_timeout, body).await;
        assert_eq!(response.status, 400, "{}", response.text());
        assert_eq!(response.json(), validation_body(name_detail));
    }

    // invokeAsync does not bind X-Timeout-Ms: a bad value is ignored once the
    // name is nonblank, and the existing queue-unavailable/404 paths stay.
    let response = post(
        &server,
        &enqueue_path("identity"),
        &bad_timeout,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(response.status, 501, "{}", response.text());
    assert!(response.body.is_empty());

    let response = post(
        &server,
        &enqueue_path("missing"),
        &bad_timeout,
        br#"{"input":1}"#,
    )
    .await;
    assert_eq!(response.status, 404, "{}", response.text());

    let response = post(&server, &enqueue_path("missing"), &bad_timeout, br#"{"#).await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert_eq!(
        response.json(),
        json!({"error":"BAD_REQUEST","message":"Invalid request"})
    );

    // Empty required body remains the framework error before method validation.
    let response = post(&server, &enqueue_path(" "), &bad_timeout, &[]).await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert_eq!(
        response.json(),
        json!({"error":"BAD_REQUEST","message":"Invalid request"})
    );

    server.shutdown().await;
}

#[tokio::test]
async fn incomplete_offload_headers_never_reach_the_external_function() {
    let upstream = common::FakeUpstream::start(Default::default()).await;
    let server = TestServer::start(experimental()).await;
    let registered = post(
        &server,
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&json!({
            "name":"guarded", "image":"unused", "executionMode":"EXTERNAL",
            "endpointUrl":upstream.url(), "maxRetries":0
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201);
    let path = invoke_path("guarded");
    let payload = br#"{"input":"hello"}"#;
    let mut headers = json_headers();
    headers.push(("X-NanoFaaS-Offload-Version".into(), "1".into()));
    let response = post(&server, &path, &headers, payload).await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert_eq!(
        response.json(),
        json!({
            "error":"INVALID_ONE_SHOT_METADATA","message":"Invalid one-shot metadata"
        })
    );
    assert_eq!(upstream.request_count(), 0);

    let ordinary = post(&server, &path, &json_headers(), payload).await;
    assert_eq!(ordinary.status, 200, "{}", ordinary.text());
    assert_eq!(upstream.request_count(), 1);
    server.shutdown().await;
    upstream.shutdown().await;
}
