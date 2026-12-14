//! Real TCP lifecycle and capacity tests for the experimental M1 control plane.
//!
//! Every test drives the actual Axum listener and a real fake upstream. Gate
//! releases coordinate success; owner maps are observed through the public
//! invocation snapshot, never a test-only HTTP route.

mod common;

use common::{
    FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, is_uuid_v4, raw_request_on_stream,
    request,
};
use nanofaas_control_plane::{AppState, Config, InvocationSnapshot};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(2);

fn experimental() -> Config {
    Config {
        experimental_in_memory: true,
        ..common::direct_default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn json_upstream() -> FakeUpstreamConfig {
    FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"ok":true}"#.to_vec(),
        ..FakeUpstreamConfig::default()
    }
}

fn gated_upstream(release: watch::Receiver<bool>) -> FakeUpstreamConfig {
    FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: br#"{"message":"late"}"#.to_vec(),
        release: Some(release),
        ..FakeUpstreamConfig::default()
    }
}

fn external_spec(name: &str, endpoint: &str, extra: Value) -> Value {
    let mut spec = json!({
        "name": name,
        "image": "example:latest",
        "executionMode": "EXTERNAL",
        "endpointUrl": endpoint,
        "maxRetries": 0
    });
    if let Value::Object(extra) = extra {
        for (key, value) in extra {
            spec[key] = value;
        }
    }
    spec
}

async fn register_external(
    server: &TestServer,
    name: &str,
    endpoint: &str,
    extra: Value,
) -> HttpResponse {
    let spec = external_spec(name, endpoint, extra);
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&spec).expect("registration body"),
    )
    .await
}

async fn register_ok(server: &TestServer, name: &str, endpoint: &str, extra: Value) {
    let response = register_external(server, name, endpoint, extra).await;
    assert_eq!(response.status, 201, "{}", response.text());
}

async fn invoke_at(
    addr: SocketAddr,
    name: &str,
    payload: &[u8],
    extra: &[(String, String)],
) -> HttpResponse {
    let mut headers = json_headers();
    headers.extend_from_slice(extra);
    request(
        addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        payload,
    )
    .await
}

async fn invoke_json_at(
    addr: SocketAddr,
    name: &str,
    input: Value,
    extra: &[(String, String)],
) -> HttpResponse {
    let payload = serde_json::to_vec(&json!({ "input": input })).expect("invocation body");
    invoke_at(addr, name, &payload, extra).await
}

async fn get_status_at(addr: SocketAddr, execution_id: &str) -> HttpResponse {
    request(
        addr,
        "GET",
        &format!("/v1/executions/{execution_id}"),
        &[],
        &[],
    )
    .await
}

fn assert_owners_zero(snapshot: &InvocationSnapshot) {
    assert_eq!(snapshot.live, 0, "{snapshot:?}");
    assert_eq!(snapshot.executions_global, 0, "{snapshot:?}");
    assert!(snapshot.executions_by_name.is_empty(), "{snapshot:?}");
    assert_eq!(snapshot.input_bytes_global, 0, "{snapshot:?}");
    assert!(snapshot.input_bytes_by_name.is_empty(), "{snapshot:?}");
    assert_eq!(snapshot.waiters_global, 0, "{snapshot:?}");
    assert!(snapshot.waiters_by_name.is_empty(), "{snapshot:?}");
    assert!(
        snapshot.concurrency_by_generation.is_empty(),
        "{snapshot:?}"
    );
}

async fn wait_for_snapshot_state(
    state: &AppState,
    limit: Duration,
    predicate: impl Fn(&InvocationSnapshot) -> bool,
) -> InvocationSnapshot {
    let deadline = Instant::now() + limit;
    loop {
        let snapshot = state.invocation_snapshot();
        if predicate(&snapshot) {
            return snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "snapshot condition not met within {limit:?}: {snapshot:?}"
        );
        sleep(POLL).await;
    }
}

async fn wait_for_snapshot(
    server: &TestServer,
    limit: Duration,
    predicate: impl Fn(&InvocationSnapshot) -> bool,
) -> InvocationSnapshot {
    wait_for_snapshot_state(&server.state, limit, predicate).await
}

async fn wait_owners_zero(server: &TestServer) -> InvocationSnapshot {
    wait_for_snapshot(server, WAIT, |snapshot| {
        snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.executions_by_name.is_empty()
            && snapshot.input_bytes_global == 0
            && snapshot.input_bytes_by_name.is_empty()
            && snapshot.waiters_global == 0
            && snapshot.waiters_by_name.is_empty()
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await
}

async fn wait_for_status(
    server: &TestServer,
    execution_id: &str,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = Instant::now() + WAIT;
    loop {
        let response = get_status_at(server.api_addr, execution_id).await;
        if response.status == 200 {
            let value = response.json();
            if predicate(&value) {
                return value;
            }
        }
        assert!(
            Instant::now() < deadline,
            "execution {execution_id} did not reach the expected status"
        );
        sleep(POLL).await;
    }
}

async fn wait_status_code(server: &TestServer, execution_id: &str, status: u16) {
    let deadline = Instant::now() + WAIT;
    loop {
        let response = get_status_at(server.api_addr, execution_id).await;
        if response.status == status {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "execution {execution_id} did not reach HTTP {status}; last {}",
            response.status
        );
        sleep(POLL).await;
    }
}

async fn assert_upstream_received(upstream: &FakeUpstream, count: usize) {
    assert!(
        upstream.wait_for_requests(count, WAIT).await,
        "upstream received {} requests, expected at least {count}",
        upstream.request_count()
    );
}

fn assert_quota(response: &HttpResponse, resource: &str) {
    assert_eq!(response.status, 429, "{}", response.text());
    assert_eq!(response.header("retry-after"), Some("1"));
    let body = response.json();
    assert_eq!(body["error"], "INVOCATION_QUOTA_EXCEEDED", "{body}");
    assert_eq!(
        body["message"],
        json!(format!("Invocation {resource} quota exhausted")),
        "{body}"
    );
    assert_eq!(body["resource"], resource, "{body}");
}

fn assert_empty_429(response: &HttpResponse) {
    assert_eq!(response.status, 429);
    assert!(response.body.is_empty(), "429 body must be empty");
    assert!(response.header("retry-after").is_none());
}

fn execution_id(response: &HttpResponse) -> String {
    response
        .header("x-execution-id")
        .expect("execution id header")
        .to_string()
}

fn exact_64_byte_invocation_body() -> Vec<u8> {
    let mut body = Vec::with_capacity(64);
    body.extend_from_slice(br#"{"input":""#);
    body.extend_from_slice(&[b'a'; 52]);
    body.extend_from_slice(br#""}"#);
    assert_eq!(body.len(), 64);
    body
}

fn chunked_request(addr: SocketAddr, path: &str, body: &[u8], chunk_size: usize) -> Vec<u8> {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Transfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n"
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1_waiter_timeout_keeps_execution_alive_and_releases_after_dispatch() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "slow",
        &upstream.url(),
        json!({"timeoutMs": 5000, "concurrency": 1, "queueSize": 10}),
    )
    .await;

    let response = invoke_json_at(
        server.api_addr,
        "slow",
        json!("p"),
        &[("X-Timeout-Ms".to_string(), "10".to_string())],
    )
    .await;
    assert_eq!(response.status, 408, "{}", response.text());
    let execution_id = execution_id(&response);
    assert!(is_uuid_v4(&execution_id), "{execution_id}");
    assert!(response.header("x-nanofaas-function-status").is_none());
    let body = response.json();
    assert_eq!(body["status"], "timeout");
    assert_eq!(body["executionId"], execution_id);
    for field in ["output", "error", "statusCode", "headers", "encoding"] {
        assert!(body[field].is_null(), "{field} must be null: {body}");
    }
    assert!(body.get("waiterTimedOut").is_none());

    assert_upstream_received(&upstream, 1).await;
    let snapshot = wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 1 && snapshot.waiters_global == 0 && snapshot.live == 1
    })
    .await;
    assert!(snapshot.input_bytes_global > 0, "{snapshot:?}");

    let live = get_status_at(server.api_addr, &execution_id).await;
    assert_eq!(live.status, 200);
    let live = live.json();
    assert!(
        matches!(live["status"].as_str(), Some("queued" | "running")),
        "non-terminal status expected: {live}"
    );
    assert!(live["finishedAt"].is_null(), "{live}");

    release_tx.send(true).expect("release upstream gate");
    let terminal =
        wait_for_status(&server, &execution_id, |value| value["status"] == "success").await;
    assert_eq!(terminal["executionId"], execution_id);
    assert!(terminal["startedAt"].is_string(), "{terminal}");
    assert!(terminal["finishedAt"].is_string(), "{terminal}");
    for field in ["output", "statusCode", "headers", "encoding"] {
        assert!(
            terminal[field].is_null(),
            "keyless outcome must stay compact: {terminal}"
        );
    }
    assert_eq!(upstream.request_count(), 1);
    wait_owners_zero(&server).await;

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_disconnect_releases_waiter_without_cancelling_execution() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "slow",
        &upstream.url(),
        json!({"timeoutMs": 5000, "concurrency": 1}),
    )
    .await;

    let stream = pending_tcp_waiter(server.api_addr, "slow", None).await;

    assert_upstream_received(&upstream, 1).await;
    wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 1 && snapshot.waiters_global == 1
    })
    .await;

    drop(stream);
    let snapshot = wait_for_snapshot(&server, WAIT, |snapshot| snapshot.waiters_global == 0).await;
    assert_eq!(snapshot.executions_global, 1, "{snapshot:?}");
    assert_eq!(snapshot.live, 1, "{snapshot:?}");
    assert!(snapshot.input_bytes_global > 0, "{snapshot:?}");

    release_tx.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    assert_eq!(upstream.request_count(), 1);

    server.shutdown().await;
    upstream.shutdown().await;
}

async fn pending_tcp_waiter(addr: SocketAddr, name: &str, key: Option<&str>) -> TcpStream {
    let payload = br#"{"input":"p"}"#;
    let mut stream = TcpStream::connect(addr).await.expect("connect caller");
    let key_header = key.map_or_else(String::new, |key| format!("Idempotency-Key: {key}\r\n"));
    let head = format!(
        "POST /v1/functions/{name}:invoke HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: application/json\r\nX-Timeout-Ms: 5000\r\n{key_header}\
         Content-Length: {}\r\nConnection: keep-alive\r\n\r\n",
        payload.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(payload).await.unwrap();
    stream.flush().await.unwrap();
    stream
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_racing_retired_completion_spares_the_replacement_waiter() {
    use std::sync::Arc;
    use tokio::sync::Barrier;

    let (release_old, old_gate) = watch::channel(false);
    let old_upstream = FakeUpstream::start(gated_upstream(old_gate)).await;
    let (release_new, new_gate) = watch::channel(false);
    let new_upstream = FakeUpstream::start(gated_upstream(new_gate)).await;
    let server = TestServer::start(Config {
        waiters_global: 2,
        waiters_per_function: 2,
        ..experimental()
    })
    .await;
    let spec = json!({"timeoutMs": 5000, "concurrency": 1});
    let addr = server.api_addr;
    register_ok(&server, "fn", &old_upstream.url(), spec.clone()).await;
    let old_client = pending_tcp_waiter(addr, "fn", Some("old")).await;
    assert_upstream_received(&old_upstream, 1).await;
    let old_id = old_upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();

    assert_eq!(
        request(addr, "DELETE", "/v1/functions/fn", &[], &[])
            .await
            .status,
        204
    );
    register_ok(&server, "fn", &new_upstream.url(), spec).await;
    let replacement = tokio::spawn(invoke_json_at(addr, "fn", json!("new"), &[]));
    assert_upstream_received(&new_upstream, 1).await;
    let new_id = new_upstream.requests()[0]
        .header("x-execution-id")
        .unwrap()
        .to_owned();
    assert_ne!(old_id, new_id);
    let both = wait_for_snapshot(&server, WAIT, |snapshot| snapshot.waiters_global == 2).await;
    assert_eq!(both.waiters_by_name["fn"], 2);
    assert_eq!(both.concurrency_by_generation.len(), 2);

    let start = Arc::new(Barrier::new(3));
    let disconnect = tokio::spawn({
        let start = Arc::clone(&start);
        async move {
            start.wait().await;
            drop(old_client);
        }
    });
    let completion = tokio::spawn({
        let start = Arc::clone(&start);
        async move {
            start.wait().await;
            release_old.send(true).unwrap();
        }
    });
    start.wait().await;
    disconnect.await.unwrap();
    completion.await.unwrap();
    let retired = wait_for_status(&server, &old_id, |body| body["status"] == "success").await;
    assert_eq!(retired["output"], json!({"message":"late"}));
    let remaining = wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.live == 1
            && snapshot.waiters_global == 1
            && snapshot.concurrency_by_generation.len() == 1
    })
    .await;
    assert_eq!(remaining.waiters_by_name["fn"], 1);
    assert_eq!(remaining.executions_global, 1);
    assert!(!replacement.is_finished());
    for _ in 0..2 {
        let duplicate = request(
            addr,
            "POST",
            &format!("/v1/internal/executions/{old_id}:complete"),
            &json_headers(),
            br#"{"success":true,"output":"duplicate old"}"#,
        )
        .await;
        assert_eq!(duplicate.status, 204, "{}", duplicate.text());
        assert_eq!(server.state.invocation_snapshot(), remaining);
    }
    assert_eq!(get_status_at(addr, &old_id).await.json(), retired);
    release_new.send(true).unwrap();
    let answer = replacement.await.unwrap();
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["executionId"], new_id);
    wait_owners_zero(&server).await;
    assert_eq!(old_upstream.request_count(), 1);
    assert_eq!(new_upstream.request_count(), 1);
    server.shutdown().await;
    old_upstream.shutdown().await;
    new_upstream.shutdown().await;
}

#[tokio::test]
async fn s3_body_headers_overwritten_and_every_connection_nomination_stripped() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "echo", &upstream.url(), json!({})).await;

    let payload =
        br#"{"input":[ 1, 2.50 ],"headers":{"authorization":"forged"},"metadata":{"m":"v"}}"#;
    let headers = vec![
        ("Authorization".to_string(), "Bearer real".to_string()),
        ("Connection".to_string(), "X-Hop-Data".to_string()),
        ("X-Hop-Data".to_string(), "secret".to_string()),
        ("X-Tenant".to_string(), "acme".to_string()),
        ("Idempotency-Key".to_string(), "tenant-42".to_string()),
        ("Connection".to_string(), "X-Second-Hop".to_string()),
        ("X-Second-Hop".to_string(), "two".to_string()),
        ("X-Execution-Id".to_string(), "caller-forged-id".to_string()),
        ("X-Dispatch-Attempt".to_string(), "9".to_string()),
        ("X-Trace-Id".to_string(), "caller-trace".to_string()),
        ("X-Timeout-Ms".to_string(), "5000".to_string()),
    ];
    let response = invoke_at(server.api_addr, "echo", payload, &headers).await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(response.json()["status"], "success");

    assert_upstream_received(&upstream, 1).await;
    let captured = upstream.requests().remove(0);
    let text = std::str::from_utf8(&captured.body).expect("upstream body is UTF-8");
    assert!(
        text.contains("[ 1, 2.50 ]"),
        "raw input lexemes were not preserved: {text}"
    );
    let body: Value = serde_json::from_slice(&captured.body).expect("upstream body JSON");
    let forwarded = body["headers"].as_object().expect("headers map");
    assert_eq!(forwarded["authorization"], "Bearer real");
    assert_ne!(forwarded["authorization"], "forged");
    assert_eq!(forwarded["x-tenant"], "acme");
    assert_eq!(body["metadata"]["m"], "v");
    for forbidden in [
        "connection",
        "x-hop-data",
        "x-second-hop",
        "host",
        "content-length",
        "x-execution-id",
        "x-trace-id",
        "x-dispatch-attempt",
        "x-timeout-ms",
        "idempotency-key",
        "traceparent",
        "tracestate",
    ] {
        assert!(
            !forwarded.contains_key(forbidden),
            "forbidden body header {forbidden}: {body}"
        );
    }

    let actual_id = captured.header("x-execution-id").expect("transport id");
    assert_eq!(actual_id, execution_id(&response));
    assert!(is_uuid_v4(actual_id), "{actual_id}");
    assert_eq!(captured.header_values("x-execution-id"), vec![actual_id]);
    assert_eq!(captured.header("x-dispatch-attempt"), Some("1"));
    assert_eq!(captured.header_values("x-dispatch-attempt"), vec!["1"]);
    assert_eq!(captured.header_values("idempotency-key"), vec!["tenant-42"]);
    assert!(captured.header("x-hop-data").is_none());
    assert!(captured.header("x-second-hop").is_none());

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn invoke_preserves_the_wire_spelling_of_json_inputs() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "raw", &upstream.url(), json!({})).await;
    for (index, input) in [
        r#""a \"quoted\" città \\""#,
        r#""""#,
        "-12.50e3",
        "true",
        "[0,-1,2.50,1e3,1.0E-7,12345678901234567890123,0.1000000000000000055511151231257827]",
    ]
    .into_iter()
    .enumerate()
    {
        let body = format!(r#"{{"input":{input}}}"#);
        let result = invoke_at(server.api_addr, "raw", body.as_bytes(), &[]).await;
        assert_eq!(result.status, 200, "{input}: {}", result.text());
        let requests = upstream.requests();
        assert_eq!(requests.len(), index + 1);
        let forwarded = std::str::from_utf8(&requests[index].body).unwrap();
        assert!(
            forwarded.contains(&format!(r#""input":{input},"#)),
            "{forwarded}"
        );
    }
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn declared_oversize_drains_split_body_before_closing_with_413() {
    let server = TestServer::start(Config {
        ingress_body_bytes: 64,
        ingress_drain_bytes: 4096,
        ..experimental()
    })
    .await;
    for action in ["invoke", "enqueue"] {
        let mut stream = TcpStream::connect(server.api_addr).await.unwrap();
        let headers = format!(
            "POST /v1/functions/missing:{action} HTTP/1.1\r\nHost: localhost\r\n\
             Connection: close\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n"
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        // A reply before the body arrives can close a socket with unread data.
        assert!(
            timeout(Duration::from_millis(40), stream.readable())
                .await
                .is_err()
        );
        stream.write_all(&[b'x'; 100]).await.unwrap();
        let mut response = Vec::new();
        timeout(WAIT, stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with(b"HTTP/1.1 413 "));
        assert!(response.ends_with(b"\r\n\r\n"));
    }
    server.shutdown().await;
}

#[tokio::test]
async fn s4_ingress_limit_boundaries_and_connection_reuse() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        ingress_body_bytes: 64,
        ingress_drain_bytes: 4096,
        ..experimental()
    })
    .await;
    register_ok(&server, "echo", &upstream.url(), json!({})).await;

    let declared_oversize = vec![b'x'; 65];
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/echo:invoke",
        &json_headers(),
        &declared_oversize,
    )
    .await;
    assert_eq!(response.status, 413, "{}", response.text());
    assert!(response.body.is_empty());
    assert_eq!(upstream.request_count(), 0);

    let exact = exact_64_byte_invocation_body();
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/missing:invoke",
        &json_headers(),
        &exact,
    )
    .await;
    assert_eq!(response.status, 404, "exactly 64 bytes must reach routing");

    let mut stream = TcpStream::connect(server.api_addr).await.unwrap();
    let oversized_chunked = chunked_request(
        server.api_addr,
        "/v1/functions/missing:invoke",
        &[b'y'; 100],
        7,
    );
    let first = raw_request_on_stream(&mut stream, &oversized_chunked)
        .await
        .expect("chunked response");
    assert_eq!(first.status, 413);
    assert!(first.body.is_empty());

    let head = format!(
        "POST /v1/functions/missing:invoke HTTP/1.1\r\nHost: {}\r\n\
         Content-Type: application/json\r\nContent-Length: 64\r\n\
         Connection: close\r\n\r\n",
        server.api_addr
    );
    let mut second_request = head.into_bytes();
    second_request.extend_from_slice(&exact);
    let second = raw_request_on_stream(&mut stream, &second_request)
        .await
        .expect("reused connection response");
    assert_eq!(
        second.status, 404,
        "the connection must remain usable after an oversize drain"
    );

    for _ in 0..32 {
        let response = request(
            server.api_addr,
            "POST",
            "/v1/functions/missing:enqueue",
            &json_headers(),
            &[b'z'; 65],
        )
        .await;
        assert_eq!(response.status, 413);
        assert!(response.body.is_empty());
    }
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions/missing:enqueue",
        &json_headers(),
        &exact,
    )
    .await;
    assert_eq!(
        response.status, 404,
        "repeated oversize refusals must not poison the next bounded request"
    );
    assert_eq!(upstream.request_count(), 0);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn oversized_rate_limit_response_preserves_retry_and_cold_start_metadata() {
    assert_oversized_response(429, false, false, "1", 0).await;
    assert_oversized_response(503, false, true, "120", 1).await;
}

#[tokio::test]
async fn oversized_successful_and_marked_responses_remain_transport_errors() {
    assert_oversized_response(200, false, false, "1", 0).await;
    assert_oversized_response(429, true, true, "1", 0).await;
}

async fn assert_oversized_response(
    status: u16,
    marked: bool,
    chunked: bool,
    retry_after: &str,
    max_retries: u32,
) {
    let mut headers = vec![
        ("Retry-After".into(), retry_after.into()),
        ("X-Cold-Start".into(), "true".into()),
        ("X-Init-Duration-Ms".into(), "27".into()),
    ];
    if marked {
        headers.push(("X-NanoFaaS-Function-Status".into(), "true".into()));
    }
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status,
        headers,
        chunked,
        body: vec![b'x'; if chunked { 2048 } else { 300_000 }],
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        max_response_body_bytes: 1024,
        max_lifetime: Duration::from_secs(10),
        ..experimental()
    })
    .await;
    register_ok(
        &server,
        "oversized-response",
        &upstream.url(),
        json!({"timeoutMs": 4000, "maxRetries": max_retries}),
    )
    .await;
    let response = invoke_json_at(server.api_addr, "oversized-response", json!("p"), &[]).await;
    let body = response.json();
    assert_eq!(upstream.request_count(), 1);
    wait_owners_zero(&server).await;
    let archived = get_status_at(server.api_addr, &execution_id(&response)).await;
    assert_eq!(archived.status, 200, "{}", archived.text());
    let archived = archived.json();
    let metrics = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(metrics.status, 200);
    for metric in [
        "nanofaas_http_pool_connections 0",
        "nanofaas_http_pool_active_connections 0",
        "nanofaas_http_pool_idle_connections 0",
    ] {
        assert!(
            metrics.text().lines().any(|line| line == metric),
            "{metric}"
        );
    }
    server.shutdown().await;
    upstream.shutdown().await;

    assert_eq!(body["error"]["code"], "EXTERNAL_ERROR", "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("exceeded 1024 bytes")
    );
    if !marked && matches!(status, 429 | 503) {
        assert_eq!(response.status, status);
        assert_eq!(archived["coldStart"], true, "{archived}");
        assert_eq!(archived["initDurationMs"], 27);
        assert_eq!(body["headers"]["retry-after"], retry_after);
        assert_eq!(response.header("Retry-After"), Some(retry_after));
    } else {
        assert_eq!(response.status, 502);
        assert_eq!(archived["coldStart"], false);
        assert!(archived["initDurationMs"].is_null());
        assert!(body["headers"]["retry-after"].is_null());
        assert!(response.header("Retry-After").is_none());
    }
}

#[tokio::test]
async fn s5_transport_failures_and_deadlines_release_ownership() {
    let server = TestServer::start(experimental()).await;

    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);
    register_ok(
        &server,
        "refused",
        &format!("http://{closed_addr}/invoke"),
        json!({"timeoutMs": 1000}),
    )
    .await;
    let response = invoke_json_at(server.api_addr, "refused", json!("p"), &[]).await;
    assert_eq!(response.status, 502, "{}", response.text());
    let body = response.json();
    assert_eq!(body["status"], "error");
    assert_eq!(body["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(body["statusCode"], 502);
    assert!(response.header("x-nanofaas-function-status").is_none());
    assert!(is_uuid_v4(&execution_id(&response)));
    assert!(response.header("retry-after").is_none());
    wait_owners_zero(&server).await;

    let success_upstream = FakeUpstream::start(json_upstream()).await;
    register_ok(&server, "success", &success_upstream.url(), json!({})).await;
    let response = invoke_json_at(server.api_addr, "success", json!("p"), &[]).await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(response.json()["status"], "success");
    wait_owners_zero(&server).await;

    let error_upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 500,
        body: b"boom".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    register_ok(&server, "error", &error_upstream.url(), json!({})).await;
    let response = invoke_json_at(server.api_addr, "error", json!("p"), &[]).await;
    assert_eq!(response.status, 502, "{}", response.text());
    let body = response.json();
    assert_eq!(body["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(body["statusCode"], 502);
    wait_owners_zero(&server).await;

    let slow_upstream = FakeUpstream::start(FakeUpstreamConfig {
        delay_ms: 500,
        ..json_upstream()
    })
    .await;
    register_ok(
        &server,
        "deadline",
        &slow_upstream.url(),
        json!({"timeoutMs": 50}),
    )
    .await;
    let response = invoke_json_at(
        server.api_addr,
        "deadline",
        json!("p"),
        &[("X-Timeout-Ms".to_string(), "5000".to_string())],
    )
    .await;
    assert_eq!(response.status, 504, "{}", response.text());
    let body = response.json();
    assert_eq!(body["error"]["code"], "EXTERNAL_TIMEOUT");
    assert_eq!(body["statusCode"], 504);
    wait_owners_zero(&server).await;

    server.shutdown().await;
    success_upstream.shutdown().await;
    error_upstream.shutdown().await;
    slow_upstream.shutdown().await;
}

#[tokio::test]
async fn s6_quiescent_success_is_immediately_compact_and_unowned() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "fast", &upstream.url(), json!({})).await;

    let response = invoke_json_at(server.api_addr, "fast", json!("p"), &[]).await;
    assert_eq!(response.status, 200, "{}", response.text());
    let execution_id = execution_id(&response);
    let status = get_status_at(server.api_addr, &execution_id).await;
    assert_eq!(status.status, 200, "{}", status.text());
    let status = status.json();
    assert_eq!(status["status"], "success", "{status}");
    assert_eq!(status["executionId"], execution_id);
    assert!(status["startedAt"].is_string(), "{status}");
    assert!(status["finishedAt"].is_string(), "{status}");
    for field in ["output", "statusCode", "headers", "encoding"] {
        assert!(
            status[field].is_null(),
            "keyless status must stay compact: {status}"
        );
    }

    assert_eq!(
        get_status_at(server.api_addr, "missing-execution")
            .await
            .status,
        404
    );
    wait_owners_zero(&server).await;

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn s7_unsupported_rejections_do_not_admit_dispatch_or_mutate() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "valid", &upstream.url(), json!({})).await;

    // DEPLOYMENT needs a managed provider. A valid request is
    // refused before registry mutation and never reaches the upstream.
    let deployment = json!({
        "name":"dep","image":"img","executionMode":"DEPLOYMENT",
        "endpointUrl":upstream.url(),"maxRetries":0
    });
    let response = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&deployment).unwrap(),
    )
    .await;
    assert_eq!(response.status, 503, "DEPLOYMENT: {}", response.text());
    assert_eq!(response.json()["error"], "SERVICE_UNAVAILABLE");
    assert_eq!(
        response.json()["message"],
        "No managed deployment provider available for function 'dep'"
    );
    assert_eq!(
        request(server.api_addr, "GET", "/v1/functions/dep", &[], &[])
            .await
            .status,
        404,
        "DEPLOYMENT must not be registered"
    );

    // M2 Task 5a implements LOCAL identity dispatch. Registration needs no
    // endpoint and invocation returns the input without contacting the
    // registered (or any) endpoint.
    let local = json!({
        "name":"local","image":"img","executionMode":"LOCAL","maxRetries":0
    });
    let registered = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&local).unwrap(),
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());
    assert_eq!(registered.json()["effectiveExecutionMode"], "LOCAL");
    assert_eq!(
        request(server.api_addr, "GET", "/v1/functions/local", &[], &[])
            .await
            .status,
        200,
        "LOCAL must be registered"
    );
    let local_invoke = request(
        server.api_addr,
        "POST",
        "/v1/functions/local:invoke",
        &json_headers(),
        br#"{"input":{"n":1}}"#,
    )
    .await;
    assert_eq!(local_invoke.status, 200, "{}", local_invoke.text());
    assert_eq!(local_invoke.json()["status"], "success");
    assert_eq!(local_invoke.json()["output"], json!({"n": 1}));
    assert_eq!(
        upstream.request_count(),
        0,
        "LOCAL must not dispatch to the registered upstream"
    );

    // M2 Task 2b implements retry scheduling: a positive maxRetries registers.
    let retried = request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&json!({
            "name":"retried","image":"img","executionMode":"EXTERNAL",
            "endpointUrl":upstream.url(),"maxRetries":1
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(retried.status, 201, "{}", retried.text());
    assert_eq!(retried.json()["maxRetries"], 1);
    assert_eq!(
        request(server.api_addr, "GET", "/v1/functions/retried", &[], &[],)
            .await
            .status,
        200
    );

    // M2 Task 2a implements callback completion. A valid request for an unknown
    // execution returns 204 and creates no record.
    let callback = request(
        server.api_addr,
        "POST",
        "/v1/internal/executions/example:complete",
        &json_headers(),
        br#"{"success":true}"#,
    )
    .await;
    assert_eq!(callback.status, 204, "{}", callback.text());
    assert!(callback.body.is_empty());
    assert_eq!(get_status_at(server.api_addr, "example").await.status, 404);

    let enqueue = request(
        server.api_addr,
        "POST",
        "/v1/functions/valid:enqueue",
        &json_headers(),
        br#"{"input":"p"}"#,
    )
    .await;
    assert_eq!(enqueue.status, 501);
    assert!(enqueue.body.is_empty());

    assert_eq!(upstream.request_count(), 0);

    // Task 3b implements idempotency: a blank header follows the unkeyed path,
    // a nonblank key dispatches once and then replays the same execution.
    let blank = invoke_json_at(
        server.api_addr,
        "valid",
        json!("p"),
        &[("Idempotency-Key".to_string(), String::new())],
    )
    .await;
    assert_eq!(blank.status, 200, "{}", blank.text());
    assert!(blank.header("x-execution-id").is_some());

    let keyed = invoke_json_at(
        server.api_addr,
        "valid",
        json!("p"),
        &[("Idempotency-Key".to_string(), "key".to_string())],
    )
    .await;
    assert_eq!(keyed.status, 200, "{}", keyed.text());
    let keyed_id = keyed.header("x-execution-id").expect("execution id");
    let replay = invoke_json_at(
        server.api_addr,
        "valid",
        json!("p"),
        &[("Idempotency-Key".to_string(), "key".to_string())],
    )
    .await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.header("x-execution-id"), Some(keyed_id));
    assert_eq!(upstream.request_count(), 2);

    wait_owners_zero(&server).await;
    // "valid", the M2 Task 2b "retried" registration and the M2 Task 5a
    // "local" registration are retained; DEPLOYMENT was refused before
    // mutation.
    assert_eq!(server.state.registry_stats().functions, 3);

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execution_quota_is_exact_under_two_functions_and_rolls_back() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;
    let server = TestServer::start(Config {
        executions_global: 2,
        executions_per_function: 2,
        waiters_global: 100,
        waiters_per_function: 100,
        ..experimental()
    })
    .await;
    register_ok(&server, "f1", &upstream.url(), json!({"timeoutMs": 5000})).await;
    register_ok(&server, "f2", &upstream.url(), json!({"timeoutMs": 5000})).await;

    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "f1",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    let second = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "f2",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    assert_upstream_received(&upstream, 2).await;
    wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 2 && snapshot.waiters_global == 2
    })
    .await;

    let refused = invoke_json_at(server.api_addr, "f1", json!("p"), &[]).await;
    assert_quota(&refused, "execution");
    let snapshot = server.state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 2, "{snapshot:?}");
    assert_eq!(snapshot.waiters_global, 2, "{snapshot:?}");

    release_tx.send(true).expect("release upstream gate");
    assert_eq!(first.await.unwrap().status, 200);
    assert_eq!(second.await.unwrap().status, 200);
    wait_owners_zero(&server).await;

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_quotas_span_independent_upstream_destinations() {
    let cases = [
        (
            "execution",
            1,
            Config {
                executions_global: 1,
                executions_per_function: 1,
                ..experimental()
            },
        ),
        (
            "input",
            1_000,
            Config {
                input_bytes_global: 100,
                input_bytes_per_function: 100,
                retained_input_max_bytes: 100,
                ..experimental()
            },
        ),
        (
            "waiter",
            1,
            Config {
                waiters_global: 1,
                waiters_per_function: 1,
                ..experimental()
            },
        ),
    ];
    for (resource, refusals, config) in cases {
        let server = TestServer::start(config).await;
        let (release, gate) = watch::channel(false);
        let first = FakeUpstream::start(gated_upstream(gate)).await;
        let second = FakeUpstream::start(json_upstream()).await;
        assert_ne!(first.url(), second.url());
        register_ok(&server, "host-a", &first.url(), json!({"timeoutMs": 5000})).await;
        register_ok(&server, "host-b", &second.url(), json!({"timeoutMs": 5000})).await;

        let addr = server.api_addr;
        let owner = tokio::spawn(async move {
            invoke_json_at(
                addr,
                "host-a",
                json!("p"),
                &[("X-Timeout-Ms".to_string(), "5000".to_string())],
            )
            .await
        });
        assert_upstream_received(&first, 1).await;
        let held = wait_for_snapshot(&server, WAIT, |snapshot| {
            snapshot.live == 1
                && snapshot.executions_global == 1
                && snapshot.waiters_global == 1
                && snapshot.input_bytes_global > 0
        })
        .await;

        let headers = [("Idempotency-Key".to_string(), "host-b".to_string())];
        for _ in 0..refusals {
            let refused = invoke_json_at(addr, "host-b", json!("p"), &headers).await;
            assert_quota(&refused, resource);
            assert!(refused.header("x-execution-id").is_none());
            assert_eq!(server.state.invocation_snapshot(), held, "{resource}");
        }
        assert_eq!(first.request_count(), 1, "{resource}");
        assert_eq!(second.request_count(), 0, "{resource}");

        release.send(true).expect("release first destination");
        let response = owner.await.unwrap();
        assert_eq!(response.status, 200, "{resource}: {}", response.text());
        assert_owners_zero(&wait_owners_zero(&server).await);

        let admitted = invoke_json_at(addr, "host-b", json!("p"), &headers).await;
        assert_eq!(admitted.status, 200, "{resource}: {}", admitted.text());
        assert_eq!(admitted.json()["output"], json!({"ok": true}));
        let replay = invoke_json_at(addr, "host-b", json!("changed"), &headers).await;
        assert_eq!(replay.status, 200, "{resource}: {}", replay.text());
        assert_eq!(execution_id(&replay), execution_id(&admitted), "{resource}");
        assert_eq!(replay.json(), admitted.json(), "{resource}");
        assert_owners_zero(&wait_owners_zero(&server).await);
        assert_eq!(first.request_count(), 1, "{resource}");
        assert_eq!(second.request_count(), 1, "{resource}");

        server.shutdown().await;
        first.shutdown().await;
        second.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_function_execution_quota_is_exact() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;
    let server = TestServer::start(Config {
        executions_global: 4,
        executions_per_function: 1,
        waiters_global: 100,
        waiters_per_function: 100,
        ..experimental()
    })
    .await;
    register_ok(&server, "f1", &upstream.url(), json!({"timeoutMs": 5000})).await;
    register_ok(&server, "f2", &upstream.url(), json!({"timeoutMs": 5000})).await;

    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "f1",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    let second = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "f2",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    assert_upstream_received(&upstream, 2).await;
    wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 2 && snapshot.waiters_global == 2
    })
    .await;

    let refused = invoke_json_at(server.api_addr, "f1", json!("p"), &[]).await;
    assert_quota(&refused, "execution");
    let snapshot = server.state.invocation_snapshot();
    assert_eq!(snapshot.executions_by_name["f1"], 1, "{snapshot:?}");
    assert_eq!(snapshot.executions_by_name["f2"], 1, "{snapshot:?}");

    release_tx.send(true).expect("release upstream gate");
    assert_eq!(first.await.unwrap().status, 200);
    assert_eq!(second.await.unwrap().status, 200);
    wait_owners_zero(&server).await;

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn input_quota_is_exact_globally_and_per_function() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;

    let global = TestServer::start(Config {
        input_bytes_global: 100,
        input_bytes_per_function: 100,
        retained_input_max_bytes: 100,
        waiters_global: 100,
        waiters_per_function: 100,
        ..experimental()
    })
    .await;
    register_ok(&global, "f1", &upstream.url(), json!({"timeoutMs": 5000})).await;
    register_ok(&global, "f2", &upstream.url(), json!({"timeoutMs": 5000})).await;
    let addr = global.api_addr;
    let first = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "f1",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    assert_upstream_received(&upstream, 1).await;
    wait_for_snapshot(&global, WAIT, |snapshot| {
        snapshot.executions_global == 1 && snapshot.input_bytes_global > 0
    })
    .await;
    let refused = invoke_json_at(global.api_addr, "f2", json!("p"), &[]).await;
    assert_quota(&refused, "input");
    let snapshot = global.state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 1, "{snapshot:?}");
    assert_eq!(
        snapshot.input_bytes_by_name["f1"],
        snapshot.input_bytes_global
    );
    release_tx.send(true).expect("release upstream gate");
    assert_eq!(first.await.unwrap().status, 200);
    wait_owners_zero(&global).await;
    global.shutdown().await;

    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;
    let per_function = TestServer::start(Config {
        input_bytes_global: 1000,
        input_bytes_per_function: 100,
        retained_input_max_bytes: 100,
        waiters_global: 100,
        waiters_per_function: 100,
        ..experimental()
    })
    .await;
    register_ok(
        &per_function,
        "f1",
        &upstream.url(),
        json!({"timeoutMs": 5000}),
    )
    .await;
    let addr = per_function.api_addr;
    let first = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "f1",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    assert_upstream_received(&upstream, 1).await;
    wait_for_snapshot(&per_function, WAIT, |snapshot| {
        snapshot.executions_global == 1 && snapshot.input_bytes_global > 0
    })
    .await;
    let refused = invoke_json_at(per_function.api_addr, "f1", json!("p"), &[]).await;
    assert_quota(&refused, "input");
    let snapshot = per_function.state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 1, "{snapshot:?}");
    assert_eq!(
        snapshot.input_bytes_by_name["f1"],
        snapshot.input_bytes_global
    );
    release_tx.send(true).expect("release upstream gate");
    assert_eq!(first.await.unwrap().status, 200);
    wait_owners_zero(&per_function).await;
    per_function.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiter_quota_is_exact_globally_and_per_function() {
    exercise_waiter_quotas(experimental()).await;
}

#[cfg(feature = "async-queue")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiter_quota_is_exact_through_the_function_queue() {
    exercise_waiter_quotas(Config {
        experimental_in_memory: true,
        ..common::retry_default()
    })
    .await;
}

#[cfg(feature = "sync-queue")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiter_quota_is_exact_through_the_sync_queue() {
    use nanofaas_control_plane::config::{AdmissionProfile, SyncQueueConfig};

    exercise_waiter_quotas(Config {
        experimental_in_memory: true,
        admission_profile: AdmissionProfile::SyncQueue,
        initial_strategy: "shared-queue".into(),
        sync_queue: SyncQueueConfig {
            enabled: true,
            admission_enabled: false,
            ..SyncQueueConfig::default()
        },
        ..Config::default()
    })
    .await;
}

#[cfg(feature = "async-queue")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_function_queue_rolls_back_a_keyed_sync_publication() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate)).await;
    let server = TestServer::start(Config {
        experimental_in_memory: true,
        ..common::retry_default()
    })
    .await;
    let addr = server.api_addr;
    register_ok(
        &server,
        "bounded",
        &upstream.url(),
        json!({"timeoutMs": 5000, "concurrency": 1, "queueSize": 1}),
    )
    .await;
    let running = tokio::spawn(invoke_json_at(addr, "bounded", json!("running"), &[]));
    assert_upstream_received(&upstream, 1).await;

    let pending = request(
        addr,
        "POST",
        "/v1/functions/bounded:enqueue",
        &json_headers(),
        br#"{"input":"queued"}"#,
    )
    .await;
    assert_eq!(pending.status, 202, "{}", pending.text());
    let pending_id = pending.json()["executionId"].as_str().unwrap().to_owned();
    let queue = server.state.queue_snapshot();
    assert_eq!(queue.pending, 1);
    let before = server.state.invocation_snapshot();
    assert_eq!(before.waiters_global, 1);
    assert_eq!(before.executions_global, 2);
    assert_eq!(before.live, 2);
    assert_eq!(before.idempotency_keys_held, 0);

    let key = [("Idempotency-Key".into(), "refused".into())];
    let refused = invoke_json_at(addr, "bounded", json!("would overflow"), &key).await;
    assert_empty_429(&refused);
    assert_eq!(server.state.invocation_snapshot(), before);
    assert_eq!(server.state.queue_snapshot(), queue);
    assert_eq!(upstream.request_count(), 1);
    let metrics = request(
        server.management_addr,
        "GET",
        "/actuator/prometheus",
        &[],
        &[],
    )
    .await;
    assert_eq!(metrics.status, 200);
    assert!(
        metrics
            .text()
            .lines()
            .any(|line| { line == r#"function_queue_rejected_total{function="bounded"} 1"# })
    );

    release.send(true).unwrap();
    assert_eq!(running.await.unwrap().status, 200);
    wait_for_status(&server, &pending_id, |body| body["status"] == "success").await;
    wait_owners_zero(&server).await;
    assert_eq!(upstream.request_count(), 2);

    let retried = invoke_json_at(addr, "bounded", json!("same key after refusal"), &key).await;
    assert_eq!(retried.status, 200, "{}", retried.text());
    let replay = invoke_json_at(addr, "bounded", json!("ignored replay"), &key).await;
    assert_eq!(replay.status, 200, "{}", replay.text());
    assert_eq!(replay.json(), retried.json());
    wait_owners_zero(&server).await;
    assert_eq!(upstream.request_count(), 3);
    assert_eq!(server.state.queue_snapshot(), Default::default());
    server.shutdown().await;
    upstream.shutdown().await;
}

async fn exercise_waiter_quotas(config: Config) {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate)).await;
    let server = TestServer::start(Config {
        waiters_global: 2,
        waiters_per_function: 1,
        ..config
    })
    .await;
    for name in ["f1", "f2", "f3"] {
        register_ok(&server, name, &upstream.url(), json!({"timeoutMs": 5000})).await;
    }
    let addr = server.api_addr;
    let caller = |name| {
        tokio::spawn(async move {
            invoke_json_at(
                addr,
                name,
                json!("p"),
                &[("X-Timeout-Ms".to_string(), "5000".to_string())],
            )
            .await
        })
    };
    let first = caller("f1");
    assert_upstream_received(&upstream, 1).await;
    let single = wait_for_snapshot(&server, WAIT, |snapshot| snapshot.waiters_global == 1).await;
    assert_eq!(single.waiters_by_name["f1"], 1);
    let refused = invoke_json_at(addr, "f1", json!("per-function refusal"), &[]).await;
    assert_quota(&refused, "waiter");
    assert_eq!(server.state.invocation_snapshot(), single);
    assert_eq!(upstream.request_count(), 1);

    let second = caller("f2");
    assert_upstream_received(&upstream, 2).await;
    let full = wait_for_snapshot(&server, WAIT, |snapshot| snapshot.waiters_global == 2).await;
    assert_eq!(full.executions_global, 2);
    assert_eq!(full.waiters_by_name["f1"], 1);
    assert_eq!(full.waiters_by_name["f2"], 1);
    let refused = invoke_json_at(addr, "f3", json!("global refusal"), &[]).await;
    assert_quota(&refused, "waiter");
    assert_eq!(server.state.invocation_snapshot(), full);

    release.send(true).unwrap();
    assert_eq!(first.await.unwrap().status, 200);
    assert_eq!(second.await.unwrap().status, 200);
    wait_owners_zero(&server).await;
    assert_eq!(upstream.request_count(), 2);
    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_concurrency_saturation_is_an_empty_429_without_leaks() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "single",
        &upstream.url(),
        json!({"timeoutMs": 5000, "concurrency": 1}),
    )
    .await;

    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "single",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    assert_upstream_received(&upstream, 1).await;
    wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 1
            && snapshot.waiters_global == 1
            && snapshot
                .concurrency_by_generation
                .values()
                .copied()
                .sum::<usize>()
                == 1
    })
    .await;

    let refused = invoke_json_at(server.api_addr, "single", json!("p"), &[]).await;
    assert_empty_429(&refused);
    let snapshot = server.state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 1, "{snapshot:?}");
    assert_eq!(snapshot.waiters_global, 1, "{snapshot:?}");
    assert_eq!(
        snapshot
            .concurrency_by_generation
            .values()
            .copied()
            .sum::<usize>(),
        1,
        "{snapshot:?}"
    );

    release_tx.send(true).expect("release upstream gate");
    assert_eq!(first.await.unwrap().status, 200);
    wait_owners_zero(&server).await;

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn outcomes_expire_and_repeated_cycles_return_owner_maps_to_zero() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        sync_outcome_ttl: Duration::from_millis(30),
        ..experimental()
    })
    .await;
    register_ok(&server, "expire", &upstream.url(), json!({})).await;

    for _ in 0..8 {
        let response = invoke_json_at(server.api_addr, "expire", json!("x"), &[]).await;
        assert_eq!(response.status, 200, "{}", response.text());
        let execution_id = execution_id(&response);
        wait_owners_zero(&server).await;
        wait_status_code(&server, &execution_id, 404).await;
    }
    let snapshot = wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.outcomes == 0 && snapshot.outcome_bytes == 0
    })
    .await;
    assert_owners_zero(&snapshot);
    assert!(
        snapshot.outcome_order_len <= 64,
        "retention index must be compacted: {snapshot:?}"
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn outcome_byte_cap_evicts_the_oldest_outcome() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let probe = TestServer::start(Config {
        outcome_bytes: usize::MAX,
        sync_outcome_ttl: Duration::from_secs(60),
        ..experimental()
    })
    .await;
    register_ok(&probe, "probe", &upstream.url(), json!({})).await;
    let first = invoke_json_at(probe.api_addr, "probe", json!("a"), &[]).await;
    assert_eq!(first.status, 200);
    wait_owners_zero(&probe).await;
    let weight = probe.state.invocation_snapshot().outcome_bytes;
    assert!(weight > 0);
    probe.shutdown().await;

    for retained_count in [1, 2] {
        let cap = weight * retained_count;
        let server = TestServer::start(Config {
            outcome_bytes: cap,
            sync_outcome_ttl: Duration::from_secs(60),
            ..experimental()
        })
        .await;
        register_ok(&server, "evict", &upstream.url(), json!({})).await;

        let mut ids = Vec::new();
        for input in ["a", "b", "c"] {
            let response = invoke_json_at(server.api_addr, "evict", json!(input), &[]).await;
            assert_eq!(response.status, 200);
            ids.push(execution_id(&response));
            wait_owners_zero(&server).await;
            let stored_count = ids.len().min(retained_count);
            let snapshot = server.state.invocation_snapshot();
            assert_eq!(snapshot.outcomes, stored_count, "{snapshot:?}");
            assert_eq!(
                snapshot.outcome_bytes,
                weight * stored_count,
                "{snapshot:?}"
            );
        }

        let (evicted, retained) = ids.split_at(ids.len() - retained_count);
        for id in evicted {
            assert_eq!(get_status_at(server.api_addr, id).await.status, 404);
        }
        for id in retained {
            let status = get_status_at(server.api_addr, id).await;
            assert_eq!(status.status, 200);
            assert_eq!(status.json()["status"], "success");
        }
        server.shutdown().await;
    }

    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_recreate_isolates_generation_concurrency_and_ownership() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;
    let server = TestServer::start(experimental()).await;
    register_ok(
        &server,
        "same",
        &upstream.url(),
        json!({"timeoutMs": 5000, "concurrency": 1}),
    )
    .await;

    let addr = server.api_addr;
    let first = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "same",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    assert_upstream_received(&upstream, 1).await;
    let snapshot = wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 1
            && snapshot.concurrency_by_generation.len() == 1
            && snapshot.executions_by_name["same"] == 1
    })
    .await;
    let old_generation = *snapshot
        .concurrency_by_generation
        .keys()
        .next()
        .expect("old generation");

    let delete = request(server.api_addr, "DELETE", "/v1/functions/same", &[], &[]).await;
    assert_eq!(delete.status, 204, "{}", delete.text());
    register_ok(
        &server,
        "same",
        &upstream.url(),
        json!({"timeoutMs": 5000, "concurrency": 1}),
    )
    .await;

    let addr = server.api_addr;
    let second = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "same",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    assert_upstream_received(&upstream, 2).await;
    let snapshot = wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 2
            && snapshot.executions_by_name["same"] == 2
            && snapshot.concurrency_by_generation.len() == 2
    })
    .await;
    assert_eq!(
        snapshot.concurrency_by_generation[&old_generation], 1,
        "{snapshot:?}"
    );
    let new_generation = snapshot
        .concurrency_by_generation
        .keys()
        .copied()
        .find(|generation| *generation != old_generation)
        .expect("new generation");
    assert_eq!(
        snapshot.concurrency_by_generation[&new_generation], 1,
        "{snapshot:?}"
    );

    let refused = invoke_json_at(server.api_addr, "same", json!("p"), &[]).await;
    assert_empty_429(&refused);
    let snapshot = server.state.invocation_snapshot();
    assert_eq!(snapshot.executions_global, 2, "{snapshot:?}");
    assert_eq!(snapshot.executions_by_name["same"], 2, "{snapshot:?}");

    release_tx.send(true).expect("release upstream gate");
    assert_eq!(first.await.unwrap().status, 200);
    assert_eq!(second.await.unwrap().status, 200);
    let snapshot = wait_owners_zero(&server).await;
    assert!(snapshot.executions_by_name.is_empty(), "{snapshot:?}");
    assert!(
        snapshot.concurrency_by_generation.is_empty(),
        "{snapshot:?}"
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cancels_active_execution_and_closes_listeners() {
    let (release_tx, release_rx) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(release_rx)).await;
    let server = TestServer::start(Config {
        shutdown_drain_ms: 200,
        ..experimental()
    })
    .await;
    register_ok(&server, "slow", &upstream.url(), json!({"timeoutMs": 5000})).await;
    let addr = server.api_addr;
    let handle = tokio::spawn(async move {
        invoke_json_at(
            addr,
            "slow",
            json!("p"),
            &[("X-Timeout-Ms".to_string(), "5000".to_string())],
        )
        .await
    });
    assert_upstream_received(&upstream, 1).await;
    wait_for_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 1 && snapshot.waiters_global == 1
    })
    .await;

    let state = server.state.clone();
    let started = Instant::now();
    timeout(Duration::from_secs(2), server.shutdown())
        .await
        .expect("shutdown must return within the configured drain deadline");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "shutdown took {:?}",
        started.elapsed()
    );

    wait_for_snapshot_state(&state, WAIT, |snapshot| {
        snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.waiters_global == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await;
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "the API listener must be closed after shutdown"
    );

    let _ = timeout(Duration::from_secs(2), handle).await;
    let _ = release_tx.send(true);
    upstream.shutdown().await;
}

#[tokio::test]
async fn upstream_response_cap_applies_to_declared_chunked_and_close_delimited() {
    let declared = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: vec![b'a'; 100],
        ..FakeUpstreamConfig::default()
    })
    .await;
    let chunked = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: vec![b'b'; 100],
        chunked: true,
        ..FakeUpstreamConfig::default()
    })
    .await;
    let close_delimited = FakeUpstream::start(FakeUpstreamConfig {
        status: 200,
        headers: vec![("Content-Type".to_string(), "application/json".to_string())],
        body: vec![b'c'; 100],
        omit_content_length: true,
        ..FakeUpstreamConfig::default()
    })
    .await;

    let server = TestServer::start(Config {
        max_response_body_bytes: 16,
        ..experimental()
    })
    .await;
    for (name, upstream) in [
        ("declared", &declared),
        ("chunked", &chunked),
        ("close", &close_delimited),
    ] {
        register_ok(&server, name, &upstream.url(), json!({"timeoutMs": 1000})).await;
        let response = invoke_json_at(server.api_addr, name, json!("p"), &[]).await;
        assert_eq!(response.status, 502, "{name}: {}", response.text());
        assert_eq!(
            response.json()["error"]["code"],
            "EXTERNAL_ERROR",
            "{name}: {}",
            response.text()
        );
        wait_owners_zero(&server).await;
    }

    server.shutdown().await;
    declared.shutdown().await;
    chunked.shutdown().await;
    close_delimited.shutdown().await;
}

#[tokio::test]
async fn max_connections_refuses_excess_without_queueing() {
    let server = TestServer::start(Config {
        max_connections: 1,
        shutdown_drain_ms: 200,
        ..experimental()
    })
    .await;

    let mut first = TcpStream::connect(server.api_addr).await.unwrap();
    first
        .write_all(
            b"POST /v1/functions/missing:invoke HTTP/1.1\r\nHost: localhost\r\n\
              Content-Type: application/json\r\nContent-Length: 100\r\n\
              Expect: 100-continue\r\n\r\n",
        )
        .await
        .unwrap();
    let mut interim = Vec::new();
    timeout(Duration::from_secs(2), async {
        while !interim.ends_with(b"\r\n\r\n") {
            interim.push(first.read_u8().await.unwrap());
        }
    })
    .await
    .expect("server must accept the first connection and start reading");
    assert!(interim.starts_with(b"HTTP/1.1 100"), "interim: {interim:?}");

    if let Ok(mut second) = TcpStream::connect(server.api_addr).await {
        second
            .write_all(
                format!(
                    "GET /v1/functions HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                    server.api_addr
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut buffer = [0u8; 1];
        let read = timeout(Duration::from_secs(1), second.read(&mut buffer))
            .await
            .expect("excess connection must be closed, not queued");
        match read {
            Ok(0) | Err(_) => {}
            Ok(count) => panic!("excess connection unexpectedly served {count} bytes"),
        }
    }

    drop(first);
    server.shutdown().await;
}

#[tokio::test]
async fn near_input_shape_limits_clean_up_resources() {
    let upstream = FakeUpstream::start(json_upstream()).await;
    let server = TestServer::start(Config {
        retained_input_max_depth: 2,
        retained_input_max_entries: 16,
        retained_input_max_nodes: 5,
        retained_input_max_bytes: 100,
        ..experimental()
    })
    .await;
    register_ok(&server, "shape", &upstream.url(), json!({})).await;

    let exact = invoke_json_at(server.api_addr, "shape", json!([1, 2, 3]), &[]).await;
    assert_eq!(exact.status, 200, "{}", exact.text());
    wait_owners_zero(&server).await;
    assert_eq!(upstream.request_count(), 1);

    for (label, input, reason) in [
        ("node_limit", json!({"a": 1, "b": 2}), "node_limit"),
        ("depth_limit", json!([[[1]]]), "depth_limit"),
        (
            "container_width_limit",
            json!([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
            "container_width_limit",
        ),
        (
            "byte_limit",
            json!("abcdefghijklmnopqrstuvwxyz0123456789abcd"),
            "byte_limit",
        ),
    ] {
        let response = invoke_json_at(server.api_addr, "shape", input, &[]).await;
        assert_eq!(response.status, 400, "{label}: {}", response.text());
        assert!(
            response.json()["message"]
                .as_str()
                .unwrap()
                .contains(reason),
            "{label}: {}",
            response.text()
        );
        wait_owners_zero(&server).await;
        assert_eq!(upstream.request_count(), 1, "{label} must not dispatch");
    }

    server.shutdown().await;
    upstream.shutdown().await;
}

#[tokio::test]
async fn configured_max_lifetime_bounds_registration_attempt_budget() {
    let server = TestServer::start(Config {
        max_lifetime: Duration::from_secs(1),
        ..experimental()
    })
    .await;

    let refused = register_external(
        &server,
        "too-long",
        "http://127.0.0.1:1/invoke",
        json!({"timeoutMs": 1000}),
    )
    .await;
    assert_eq!(refused.status, 400, "{}", refused.text());
    let body = refused.json();
    assert_eq!(body["error"], "BAD_REQUEST");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("must be shorter"),
        "{body}"
    );
    assert!(
        body["message"].as_str().unwrap().contains("1000 ms"),
        "{body}"
    );

    let accepted = register_external(
        &server,
        "within-lifetime",
        "http://127.0.0.1:1/invoke",
        json!({"timeoutMs": 999}),
    )
    .await;
    assert_eq!(accepted.status, 201, "{}", accepted.text());
    assert_eq!(server.state.registry_stats().functions, 1);

    server.shutdown().await;
}

#[tokio::test]
async fn execution_lifetime_bounds_the_attempt_budget_on_registration_and_patch() {
    let server = TestServer::start(Config {
        max_lifetime: Duration::from_secs(2),
        ..experimental()
    })
    .await;
    let endpoint = "http://127.0.0.1:1/invoke";
    for (name, timeout_ms, retries) in [("single", 5000, 0), ("with-retries", 600, 3)] {
        let response = register_external(
            &server,
            name,
            endpoint,
            json!({"timeoutMs": timeout_ms, "maxRetries": retries}),
        )
        .await;
        assert_eq!(response.status, 400, "{name}: {}", response.text());
        assert_eq!(response.json()["error"], "BAD_REQUEST");
    }

    register_ok(
        &server,
        "fits",
        endpoint,
        json!({"timeoutMs": 400, "maxRetries": 3}),
    )
    .await;
    let path = "/v1/functions/fits";
    let response = request(
        server.api_addr,
        "PATCH",
        path,
        &json_headers(),
        br#"{"timeoutMs":5000}"#,
    )
    .await;
    assert_eq!(response.status, 400, "{}", response.text());
    assert_eq!(response.json()["error"], "BAD_REQUEST");
    let current = request(server.api_addr, "GET", path, &[], &[]).await;
    assert_eq!(current.status, 200, "{}", current.text());
    assert_eq!(current.json()["timeoutMs"], 400);
    assert_eq!(current.json()["maxRetries"], 3);
    server.shutdown().await;
}
