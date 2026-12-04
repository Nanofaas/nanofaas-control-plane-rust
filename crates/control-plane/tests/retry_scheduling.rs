//! M2 Task 2b: bounded retry scheduling on the accepted callback ownership.
//!
//! Oracles: `AttemptCompletion.completeUnderLock` (attempt fencing, retry
//! preparation, lifetime equality), `RetryBackoff` (capped exponential with
//! equal jitter), `ExternalDispatcher.parseRetryAfter` (delta-seconds and HTTP
//! dates), and `ExecutorBackedInvocationEnqueuer.run` (a due retry tries the
//! capacity lease once; an unavailable lease refuses the retry with the
//! triggering failed answer instead of waiting for the transport to drain).
mod common;

use common::{
    CapturedRequest, FakeUpstream, FakeUpstreamConfig, HttpResponse, TestServer, request,
};
use nanofaas_control_plane::{Config, InvocationSnapshot};
use serde_json::json;
use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(4);
const POLL: Duration = Duration::from_millis(2);

fn experimental() -> Config {
    Config {
        experimental_in_memory: true,
        ..common::retry_default()
    }
}

/// The direct scheduler refuses a retry whose lease is unavailable. With the
/// async feature compiled a DIRECT profile refuses the retry publication
/// before that lease attempt, exactly as Java's engine enqueuer does; the
/// no-feature core still exercises the direct capacity refusal.
fn direct_experimental() -> Config {
    Config {
        experimental_in_memory: true,
        ..common::direct_default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

async fn register(
    server: &TestServer,
    name: &str,
    endpoint: &str,
    max_retries: Option<i32>,
    concurrency: i32,
    timeout_ms: i32,
) -> HttpResponse {
    let mut spec = json!({
        "name": name,
        "image": "example:latest",
        "executionMode": "EXTERNAL",
        "endpointUrl": endpoint,
        "concurrency": concurrency,
        "timeoutMs": timeout_ms,
    });
    if let Some(max_retries) = max_retries {
        spec["maxRetries"] = json!(max_retries);
    }
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(&spec).expect("registration body"),
    )
    .await
}

async fn register_ok(
    server: &TestServer,
    name: &str,
    endpoint: &str,
    max_retries: Option<i32>,
    concurrency: i32,
    timeout_ms: i32,
) {
    let response = register(server, name, endpoint, max_retries, concurrency, timeout_ms).await;
    assert_eq!(response.status, 201, "{}", response.text());
}

async fn invoke(
    addr: SocketAddr,
    name: &str,
    input: &[u8],
    extra: &[(String, String)],
) -> HttpResponse {
    let mut headers = json_headers();
    headers.extend_from_slice(extra);
    request(
        addr,
        "POST",
        &format!("/v1/functions/{name}:invoke"),
        &headers,
        input,
    )
    .await
}

async fn callback(
    addr: SocketAddr,
    execution_id: &str,
    attempt: &str,
    body: &[u8],
) -> HttpResponse {
    let mut headers = json_headers();
    headers.push(("X-Dispatch-Attempt".to_string(), attempt.to_string()));
    request(
        addr,
        "POST",
        &format!("/v1/internal/executions/{execution_id}:complete"),
        &headers,
        body,
    )
    .await
}

async fn get_status(addr: SocketAddr, execution_id: &str) -> HttpResponse {
    request(
        addr,
        "GET",
        &format!("/v1/executions/{execution_id}"),
        &[],
        &[],
    )
    .await
}

async fn wait_snapshot(
    server: &TestServer,
    limit: Duration,
    predicate: impl Fn(&InvocationSnapshot) -> bool,
) -> InvocationSnapshot {
    let deadline = Instant::now() + limit;
    loop {
        let snapshot = server.state.invocation_snapshot();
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

async fn wait_owners_zero(server: &TestServer) -> InvocationSnapshot {
    wait_snapshot(server, WAIT, |snapshot| {
        snapshot.live == 0
            && snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.waiters_global == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await
}

fn concurrency_in_flight(snapshot: &InvocationSnapshot) -> usize {
    snapshot.concurrency_by_generation.values().sum()
}

fn gated_upstream(release: watch::Receiver<bool>, body: &'static [u8]) -> FakeUpstreamConfig {
    FakeUpstreamConfig {
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: body.to_vec(),
        release: Some(release),
        ..FakeUpstreamConfig::default()
    }
}

/// A local scripted upstream that returns one response per accepted connection,
/// so a retry can observe a different answer from the previous attempt.
struct ScriptedResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

struct ScriptedUpstream {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    shutdown: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl ScriptedUpstream {
    async fn start(responses: Vec<ScriptedResponse>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind scripted upstream");
        let addr = listener.local_addr().expect("scripted upstream address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let task_requests = Arc::clone(&requests);
        let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let requests = Arc::clone(&task_requests);
                        let responses = Arc::clone(&responses);
                        tokio::spawn(async move {
                            let _ = handle_scripted(stream, responses, requests).await;
                        });
                    }
                }
            }
        });
        Self {
            addr,
            requests,
            shutdown: Some(shutdown_tx),
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn request_count(&self) -> usize {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    fn requests(&self) -> Vec<CapturedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    async fn wait_for_requests(&self, count: usize, limit: Duration) -> bool {
        let deadline = Instant::now() + limit;
        loop {
            if self.request_count() >= count {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            sleep(POLL).await;
        }
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for ScriptedUpstream {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

async fn handle_scripted(
    mut stream: TcpStream,
    responses: Arc<Mutex<VecDeque<ScriptedResponse>>>,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
) -> io::Result<()> {
    let request = read_scripted_request(&mut stream).await?;
    requests
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(request);
    let response = responses
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .pop_front()
        .unwrap_or(ScriptedResponse {
            status: 500,
            headers: Vec::new(),
            body: b"scripted upstream exhausted".to_vec(),
        });
    let mut head = format!("HTTP/1.1 {} Scripted\r\n", response.status);
    for (name, value) in &response.headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str(&format!("Content-Length: {}\r\n", response.body.len()));
    head.push_str("Connection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&response.body).await?;
    stream.flush().await
}

async fn read_scripted_request(stream: &mut TcpStream) -> io::Result<CapturedRequest> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before request headers",
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = std::str::from_utf8(&buffer[..header_end])
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "request headers are not UTF-8"))?;
    let mut lines = head.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing request line"))?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        let (name, value) = line.split_once(':').ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid request header line")
        })?;
        let name = name.trim().to_string();
        let value = value.trim().to_string();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = value.parse().unwrap_or(0);
        }
        headers.push((name, value));
    }
    let mut body = buffer[header_end + 4..].to_vec();
    while body.len() < content_length {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);
    Ok(CapturedRequest {
        method,
        path,
        headers,
        body,
    })
}

/// The Java default `maxRetries=3` counts additional attempts: four total. The
/// original execution id, trace and raw input are preserved and
/// `X-Dispatch-Attempt` increases on each attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_max_retries_produces_four_attempts_with_preserved_identity() {
    let busy = || ScriptedResponse {
        status: 503,
        headers: Vec::new(),
        body: b"busy".to_vec(),
    };
    let upstream = ScriptedUpstream::start(vec![busy(), busy(), busy(), busy()]).await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "fn", &upstream.url(), None, 1, 30_000).await;

    let addr = server.api_addr;
    let input_lexeme = br#"{ "precise": 2.500000000000000000001 }"#;
    let mut raw = Vec::new();
    raw.extend_from_slice(br#"{"input":"#);
    raw.extend_from_slice(input_lexeme);
    raw.extend_from_slice(b"}");
    let caller = tokio::spawn(async move {
        invoke(
            addr,
            "fn",
            &raw,
            &[
                ("X-Trace-Id".to_string(), "retry-trace".to_string()),
                ("Idempotency-Key".to_string(), "retry-key".to_string()),
            ],
        )
        .await
    });
    assert!(
        upstream.wait_for_requests(4, WAIT).await,
        "maxRetries=3 must produce four attempts"
    );
    let answer = timeout(WAIT, caller)
        .await
        .expect("the final failed attempt must answer the caller")
        .expect("caller task");
    assert_eq!(answer.status, 503, "{}", answer.text());
    assert_eq!(answer.json()["status"], "error");
    assert_eq!(answer.json()["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(answer.json()["statusCode"], 503);
    assert_eq!(upstream.request_count(), 4);

    let requests = upstream.requests();
    let execution_id = requests[0]
        .header("x-execution-id")
        .expect("execution id")
        .to_string();
    for (index, request) in requests.iter().enumerate() {
        assert_eq!(
            request.header("x-execution-id"),
            Some(execution_id.as_str()),
            "attempt {} changed the execution id",
            index + 1
        );
        let expected_attempt = (index + 1).to_string();
        assert_eq!(
            request.header("x-dispatch-attempt"),
            Some(expected_attempt.as_str()),
            "attempt header must increase"
        );
        assert_eq!(request.header("x-trace-id"), Some("retry-trace"));
        assert_eq!(
            request.header("idempotency-key"),
            (index == 0).then_some("retry-key")
        );
        assert_eq!(
            request.body,
            requests[0].body,
            "attempt {} changed the canonical upstream body",
            index + 1
        );
        // The control plane rebuilds the upstream envelope from the raw input
        // and the filtered metadata/headers; only the input lexeme must be
        // identical to the caller's raw value.
        #[derive(serde::Deserialize)]
        struct UpstreamEnvelope<'a> {
            #[serde(borrow)]
            input: &'a serde_json::value::RawValue,
        }
        let envelope: UpstreamEnvelope<'_> =
            serde_json::from_slice(&request.body).expect("upstream envelope");
        assert_eq!(
            envelope.input.get(),
            std::str::from_utf8(input_lexeme).expect("input lexeme"),
            "attempt {} changed the raw input value",
            index + 1
        );
    }

    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A failed first attempt is retried after the local backoff; the second
/// attempt's success is the invocation answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_recovers_on_the_second_attempt() {
    let upstream = ScriptedUpstream::start(vec![
        ScriptedResponse {
            status: 503,
            headers: Vec::new(),
            body: b"busy".to_vec(),
        },
        ScriptedResponse {
            status: 200,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: br#""ok""#.to_vec(),
        },
    ])
    .await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "fn", &upstream.url(), Some(2), 1, 30_000).await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move {
        invoke(
            addr,
            "fn",
            br#"{"input":"payload"}"#,
            &[("X-Trace-Id".to_string(), "recover-trace".to_string())],
        )
        .await
    });
    assert!(upstream.wait_for_requests(2, WAIT).await);
    let answer = timeout(WAIT, caller)
        .await
        .expect("the retry must answer the caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["status"], "success");
    assert_eq!(answer.json()["output"], "ok");
    assert_eq!(upstream.request_count(), 2);

    let requests = upstream.requests();
    assert_eq!(requests[0].header("x-dispatch-attempt"), Some("1"));
    assert_eq!(requests[1].header("x-dispatch-attempt"), Some("2"));
    assert_eq!(
        requests[0].header("x-execution-id"),
        requests[1].header("x-execution-id")
    );
    assert_eq!(requests[1].header("x-trace-id"), Some("recover-trace"));
    assert_eq!(requests[0].body, requests[1].body);

    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A function-selected 429/500 envelope is a successful invocation answer and
/// is never retried, even with maxRetries=3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn marked_function_status_responses_are_never_retried() {
    let upstream = ScriptedUpstream::start(vec![
        ScriptedResponse {
            status: 429,
            headers: vec![
                ("Content-Type".into(), "application/json".into()),
                ("X-NanoFaaS-Function-Status".into(), "true".into()),
            ],
            body: br#"{"ok":true}"#.to_vec(),
        },
        ScriptedResponse {
            status: 500,
            headers: vec![
                ("Content-Type".into(), "application/json".into()),
                ("X-NanoFaaS-Function-Status".into(), "true".into()),
            ],
            body: br#"{"ok":true}"#.to_vec(),
        },
    ])
    .await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "fn", &upstream.url(), Some(3), 1, 30_000).await;

    let first = invoke(server.api_addr, "fn", br#"{"input":"one"}"#, &[]).await;
    assert_eq!(first.status, 429, "{}", first.text());
    assert_eq!(first.json()["status"], "success");
    assert_eq!(first.json()["output"], json!({"ok": true}));
    assert_eq!(first.header("x-nanofaas-function-status"), Some("true"));
    assert_eq!(upstream.request_count(), 1);

    let second = invoke(server.api_addr, "fn", br#"{"input":"two"}"#, &[]).await;
    assert_eq!(second.status, 500, "{}", second.text());
    assert_eq!(second.json()["status"], "success");
    assert_eq!(second.header("x-nanofaas-function-status"), Some("true"));
    assert_eq!(upstream.request_count(), 2);

    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A callback failure eligible for a retry is not the invocation's final
/// answer: the caller stays parked until the retry concludes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_eligible_callback_failure_does_not_notify_the_caller() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(Config {
        retry_initial_backoff: Duration::from_secs(60),
        retry_max_backoff: Duration::from_secs(60),
        ..experimental()
    })
    .await;
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 30_000).await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke(addr, "fn", br#"{"input":"p"}"#, &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    let failed = callback(
        addr,
        &execution_id,
        "1",
        br#"{"success":false,"error":{"code":"CALLBACK_FAILED","message":"keep me"},"statusCode":503}"#,
    )
    .await;
    assert_eq!(failed.status, 204, "{}", failed.text());

    // The retry is due tens of seconds from now and the transport is held, so
    // no final failure may reach the caller in this window.
    let mut caller = caller;
    assert!(
        timeout(Duration::from_millis(200), &mut caller)
            .await
            .is_err(),
        "a retry-eligible callback failure notified the caller as final"
    );
    let queued = get_status(addr, &execution_id).await;
    assert_eq!(queued.json()["status"], "queued");
    let waiting = server.state.invocation_snapshot();
    assert_eq!(waiting.executions_global, 1, "logical quota released early");
    assert!(waiting.input_bytes_global > 0, "canonical input released");
    assert_eq!(concurrency_in_flight(&waiting), 1);

    let recovered = callback(
        addr,
        &execution_id,
        "2",
        br#"{"success":true,"output":"recovered"}"#,
    )
    .await;
    assert_eq!(recovered.status, 204, "{}", recovered.text());
    let answer = timeout(WAIT, caller)
        .await
        .expect("the terminal callback must answer the caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["output"], "recovered");
    assert_eq!(upstream.request_count(), 1);

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A positive callback for the old attempt is fenced once the next attempt is
/// prepared, while a callback for the queued next attempt is accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_callback_is_ignored_and_queued_next_attempt_is_accepted() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(Config {
        retry_initial_backoff: Duration::from_secs(60),
        retry_max_backoff: Duration::from_secs(60),
        ..experimental()
    })
    .await;
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 30_000).await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke(addr, "fn", br#"{"input":"p"}"#, &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    let failed = callback(
        addr,
        &execution_id,
        "1",
        br#"{"success":false,"error":{"code":"RETRY_ME","message":"first"}}"#,
    )
    .await;
    assert_eq!(failed.status, 204, "{}", failed.text());
    assert_eq!(
        get_status(addr, &execution_id).await.json()["status"],
        "queued"
    );

    let stale = callback(
        addr,
        &execution_id,
        "1",
        br#"{"success":true,"output":"stale"}"#,
    )
    .await;
    assert_eq!(stale.status, 204, "{}", stale.text());
    let after_stale = get_status(addr, &execution_id).await;
    assert_eq!(
        after_stale.json()["status"],
        "queued",
        "a stale attempt completed the prepared retry"
    );

    let accepted = callback(
        addr,
        &execution_id,
        "2",
        br#"{"success":true,"output":"attempt2"}"#,
    )
    .await;
    assert_eq!(accepted.status, 204, "{}", accepted.text());
    let answer = timeout(WAIT, caller)
        .await
        .expect("the queued attempt's callback must answer the caller")
        .expect("caller task");
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()["output"], "attempt2");
    assert_eq!(upstream.request_count(), 1);

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A terminal callback cancels a pending retry: no new attempt may be
/// dispatched after the invocation has settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_callback_stops_a_pending_retry() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(Config {
        retry_initial_backoff: Duration::from_millis(300),
        retry_max_backoff: Duration::from_millis(300),
        ..experimental()
    })
    .await;
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 30_000).await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke(addr, "fn", br#"{"input":"p"}"#, &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    let failed = callback(
        addr,
        &execution_id,
        "1",
        br#"{"success":false,"error":{"code":"RETRY_ME","message":"first"}}"#,
    )
    .await;
    assert_eq!(failed.status, 204, "{}", failed.text());
    let terminal = callback(
        addr,
        &execution_id,
        "2",
        br#"{"success":true,"output":"done"}"#,
    )
    .await;
    assert_eq!(terminal.status, 204, "{}", terminal.text());
    let answer = timeout(WAIT, caller)
        .await
        .expect("the terminal callback must answer the caller")
        .expect("caller task");
    assert_eq!(answer.json()["output"], "done");

    // The retry was due in 150-300 ms; give it more than that and prove it was
    // cancelled, not merely delayed.
    sleep(Duration::from_millis(700)).await;
    assert_eq!(upstream.request_count(), 1, "retry ran after settlement");

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// `ExecutorBackedInvocationEnqueuer.run` tries the lease once when due. An
/// unavailable lease refuses the retry with the triggering failed answer and
/// never waits for the held transport to drain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_capacity_refusal_preserves_the_failed_callback_answer() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(direct_experimental()).await;
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 30_000).await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke(addr, "fn", br#"{"input":"p"}"#, &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    let failed = callback(
        addr,
        &execution_id,
        "1",
        br#"{"success":false,"error":{"code":"CALLBACK_FAILED","message":"keep me"},"statusCode":503}"#,
    )
    .await;
    assert_eq!(failed.status, 204, "{}", failed.text());

    let answer = timeout(WAIT, caller)
        .await
        .expect("the due retry must refuse the occupied lease, not wait for transport1")
        .expect("caller task");
    assert_eq!(answer.status, 503, "{}", answer.text());
    assert_eq!(
        answer.json()["error"],
        json!({"code": "CALLBACK_FAILED", "message": "keep me"})
    );
    assert_eq!(upstream.request_count(), 1);

    let settled = server.state.invocation_snapshot();
    assert_eq!(settled.executions_global, 0, "logical quota not settled");
    assert!(
        settled.input_bytes_global > 0,
        "physical input released early"
    );
    assert_eq!(concurrency_in_flight(&settled), 1);

    let before = get_status(addr, &execution_id).await;
    assert_eq!(before.json()["status"], "error");
    assert_eq!(before.json()["error"]["code"], "CALLBACK_FAILED");

    release.send(true).expect("release upstream gate");
    wait_owners_zero(&server).await;
    let after = get_status(addr, &execution_id).await;
    assert_eq!(
        after.json(),
        before.json(),
        "late HTTP replaced the refusal"
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

/// A retry wait owns the logical execution and canonical input but no physical
/// concurrency. The caller timeout releases only that caller's waiter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_wait_retains_logical_and_input_ownership_without_capacity() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![("Retry-After".into(), "60".into())],
        body: b"retry later".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 30_000).await;

    let addr = server.api_addr;
    let timed_out = invoke(
        addr,
        "fn",
        br#"{"input":"keep across wait"}"#,
        &[("X-Timeout-Ms".to_string(), "50".to_string())],
    )
    .await;
    assert_eq!(timed_out.status, 408, "{}", timed_out.text());
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    let waiting = wait_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 1
            && snapshot.input_bytes_global > 0
            && snapshot.waiters_global == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await;
    assert_eq!(waiting.live, 1);
    assert_eq!(
        get_status(addr, &execution_id).await.json()["status"],
        "queued"
    );

    let stale = callback(
        addr,
        &execution_id,
        "1",
        br#"{"success":true,"output":"stale"}"#,
    )
    .await;
    assert_eq!(stale.status, 204, "{}", stale.text());
    assert_eq!(
        get_status(addr, &execution_id).await.json()["status"],
        "queued"
    );

    let accepted = callback(
        addr,
        &execution_id,
        "2",
        br#"{"success":true,"output":"queued completion"}"#,
    )
    .await;
    assert_eq!(accepted.status, 204, "{}", accepted.text());
    wait_owners_zero(&server).await;
    let done = get_status(addr, &execution_id).await;
    assert_eq!(done.json()["status"], "success");
    assert_eq!(
        upstream.request_count(),
        1,
        "retry dispatched after settlement"
    );

    server.shutdown().await;
    upstream.shutdown().await;
}

/// A callback failure prepares the retry while the old transport is still
/// held. The late HTTP answer is fenced by the new attempt and cannot
/// terminate or replace the invocation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_http_after_callback_failure_does_not_terminate_the_retry() {
    let (release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late-http""#)).await;
    let server = TestServer::start(Config {
        retry_initial_backoff: Duration::from_secs(60),
        retry_max_backoff: Duration::from_secs(60),
        ..experimental()
    })
    .await;
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 30_000).await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke(addr, "fn", br#"{"input":"p"}"#, &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();

    let failed = callback(
        addr,
        &execution_id,
        "1",
        br#"{"success":false,"error":{"code":"RETRY_ME","message":"first"}}"#,
    )
    .await;
    assert_eq!(failed.status, 204, "{}", failed.text());

    release.send(true).expect("release upstream gate");
    wait_snapshot(&server, WAIT, |snapshot| {
        snapshot.concurrency_by_generation.is_empty()
    })
    .await;
    let after_drain = get_status(addr, &execution_id).await;
    assert_eq!(
        after_drain.json()["status"],
        "queued",
        "the late HTTP answer terminated or replaced the prepared retry"
    );
    let waiting = server.state.invocation_snapshot();
    assert_eq!(waiting.executions_global, 1);
    assert!(waiting.input_bytes_global > 0);

    let accepted = callback(
        addr,
        &execution_id,
        "2",
        br#"{"success":true,"output":"attempt2"}"#,
    )
    .await;
    assert_eq!(accepted.status, 204, "{}", accepted.text());
    let answer = timeout(WAIT, caller)
        .await
        .expect("the terminal retry callback must answer the caller")
        .expect("caller task");
    assert_eq!(answer.json()["output"], "attempt2");
    assert_eq!(upstream.request_count(), 1);

    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// A retry due at or after the execution's remaining lifetime is not prepared:
/// the invocation concludes with the failed attempt's own answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_due_at_or_after_lifetime_is_not_scheduled() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![("Retry-After".into(), "120".into())],
        body: b"expired budget".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(Config {
        max_lifetime: Duration::from_secs(60),
        ..experimental()
    })
    .await;
    // timeoutMs x (maxRetries + 1) = 10_000 x 2 = 20_000 ms < 60_000 ms
    // lifetime, while the 120 s hint is beyond it.
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 10_000).await;

    let answer = invoke(server.api_addr, "fn", br#"{"input":"p"}"#, &[]).await;
    assert_eq!(answer.status, 503, "{}", answer.text());
    assert_eq!(answer.json()["status"], "error");
    assert_eq!(answer.json()["error"]["code"], "EXTERNAL_ERROR");
    assert_eq!(
        upstream.request_count(),
        1,
        "a retry due after the lifetime must not dispatch"
    );

    wait_owners_zero(&server).await;
    server.shutdown().await;
    upstream.shutdown().await;
}

/// Shutdown while a retry waits cancels the wait and releases the logical,
/// input and concurrency ownership.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cancels_a_waiting_retry_and_releases_ownership() {
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        status: 503,
        headers: vec![("Retry-After".into(), "60".into())],
        body: b"retry later".to_vec(),
        ..FakeUpstreamConfig::default()
    })
    .await;
    let server = TestServer::start(experimental()).await;
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 30_000).await;

    let timed_out = invoke(
        server.api_addr,
        "fn",
        br#"{"input":"p"}"#,
        &[("X-Timeout-Ms".to_string(), "50".to_string())],
    )
    .await;
    assert_eq!(timed_out.status, 408, "{}", timed_out.text());
    wait_snapshot(&server, WAIT, |snapshot| {
        snapshot.executions_global == 1 && snapshot.concurrency_by_generation.is_empty()
    })
    .await;

    let state = server.state.clone();
    server.shutdown().await;
    let drained = wait_state_snapshot(&state, WAIT, |snapshot| {
        snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await;
    assert_eq!(drained.executions_global, 0);
    assert_eq!(upstream.request_count(), 1, "shutdown dispatched the retry");

    upstream.shutdown().await;
}

/// Shutdown while the first transport is held and a retry is pending still
/// cancels both ownerships.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cancels_held_transport_and_pending_retry() {
    let (_release, gate) = watch::channel(false);
    let upstream = FakeUpstream::start(gated_upstream(gate, br#""late""#)).await;
    let server = TestServer::start(Config {
        retry_initial_backoff: Duration::from_secs(60),
        retry_max_backoff: Duration::from_secs(60),
        ..experimental()
    })
    .await;
    register_ok(&server, "fn", &upstream.url(), Some(1), 1, 30_000).await;

    let addr = server.api_addr;
    let caller = tokio::spawn(async move { invoke(addr, "fn", br#"{"input":"p"}"#, &[]).await });
    assert!(upstream.wait_for_requests(1, WAIT).await);
    let execution_id = upstream.requests()[0]
        .header("x-execution-id")
        .expect("upstream execution id")
        .to_string();
    let failed = callback(
        addr,
        &execution_id,
        "1",
        br#"{"success":false,"error":{"code":"RETRY_ME","message":"first"}}"#,
    )
    .await;
    assert_eq!(failed.status, 204, "{}", failed.text());
    assert_eq!(server.state.invocation_snapshot().executions_global, 1);

    let state = server.state.clone();
    server.shutdown().await;
    wait_state_snapshot(&state, WAIT, |snapshot| {
        snapshot.executions_global == 0
            && snapshot.input_bytes_global == 0
            && snapshot.concurrency_by_generation.is_empty()
    })
    .await;
    assert_eq!(upstream.request_count(), 1);
    let _ = caller.await;

    upstream.shutdown().await;
}

/// `wait_snapshot` takes a `TestServer`; shutdown consumes it. This helper lets
/// the shutdown tests keep polling the cloned `AppState`.
async fn wait_state_snapshot(
    state: &nanofaas_control_plane::AppState,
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
