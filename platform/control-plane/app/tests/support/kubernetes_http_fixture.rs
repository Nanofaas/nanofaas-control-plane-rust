//! Shared loopback HTTP/1.1 fixture for private Kubernetes manager tests.
//!
//! The fixture records method, target, content type and body for every request.
//! Responses are scripted per method/path (one-shot queue or persistent) with a
//! path-level fallback and a final `200` `Status` default. Server tasks are
//! joined on shutdown with a bounded deadline.

#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tokio::task::{JoinHandle, JoinSet};

#[derive(Debug, Clone)]
pub(crate) struct RecordedRequest {
    pub(crate) method: String,
    pub(crate) target: String,
    pub(crate) content_type: Option<String>,
    /// Every `Authorization` header value in wire order. `authorization` keeps
    /// the last value for existing assertions; new facade tests assert this
    /// vector has exactly one entry so a native extra-header append is visible.
    pub(crate) authorization_values: Vec<String>,
    pub(crate) authorization: Option<String>,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
    pub(crate) received_at: tokio::time::Instant,
}

impl RecordedRequest {
    pub(crate) fn path(&self) -> &str {
        self.target.trim_end_matches('?')
    }

    pub(crate) fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body is JSON")
    }
}

#[derive(Clone)]
pub(crate) enum Reply {
    /// Respond with a Kubernetes `Status` object carrying this HTTP code.
    Status(u16),
    /// Respond with a `Status` body and extra response headers.
    StatusWithHeaders(u16, Vec<(String, String)>),
    /// Respond with this JSON body.
    Json(u16, Value),
    /// Respond with this body as it is.
    Text(u16, String),
    JsonWithHeaders(u16, Value, Vec<(String, String)>),
    /// Write response headers immediately, then wait before writing the body.
    /// Used to prove that the management send deadline ends at headers.
    DelayedJson {
        code: u16,
        value: Value,
        delay: Duration,
    },
    /// Wait before writing the complete response, including headers. Used to
    /// exercise per-send header deadlines across a 401 refresh/replay action.
    DelayedResponse {
        code: u16,
        value: Value,
        delay: Duration,
    },
    /// Close the connection without writing a response (transport failure).
    Close,
    /// Abort a fully received request with a TCP reset.
    Reset,
    /// Return an invalid HTTP status line, then close.
    MalformedResponse,
    /// Valid 201 headers, then a body shorter than Content-Length.
    TruncatedCreatedBody,
    /// Read the request and never respond until the client closes or the
    /// fixture shuts down (bounded by the client's read timeout).
    Hold,
    /// Like `Hold`, but increment the counter when the client closes.
    HoldWithCounter(Arc<AtomicUsize>),
    /// Hold the first `expected` requests at a shared barrier, then respond.
    Gate {
        gate: Arc<Gate>,
        response: Box<Reply>,
    },
    /// Compare the full `Authorization` header with `accepted`.
    Authorization {
        accepted: Arc<Mutex<String>>,
        authorized: Box<Reply>,
        unauthorized: Box<Reply>,
    },
    /// Write newline-delimited Kubernetes watch events with chunked encoding.
    /// When `hold` is set, keep the response open until the client closes and
    /// increment the counter once on EOF (used to prove watch cancellation).
    Watch {
        events: Vec<Value>,
        hold: Option<Arc<AtomicUsize>>,
    },
    /// Like `Watch`, but wait before exposing the terminal chunk. Used for the
    /// slow-empty watch control (the client-observed request age exceeds the
    /// stale threshold).
    WatchDelayed {
        events: Vec<Value>,
        delay: Duration,
        hold: Option<Arc<AtomicUsize>>,
    },
    /// Write watch headers, wait at a test-controlled gate, then write one
    /// event. Used to deliver a callback only after a function is removed.
    WatchGatedEvent {
        event: Value,
        gate: Arc<Gate>,
        hold: Option<Arc<AtomicUsize>>,
    },
}

/// Barrier for deterministic concurrent stale-token tests.
pub(crate) struct Gate {
    expected: usize,
    arrived: AtomicUsize,
    notify: Notify,
}

impl Gate {
    pub(crate) fn new(expected: usize) -> Self {
        Self {
            expected,
            arrived: AtomicUsize::new(0),
            notify: Notify::new(),
        }
    }

    pub(crate) async fn arrive_and_wait(&self) {
        self.arrived.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_waiters();
        self.wait_for_arrivals(self.expected).await;
    }

    pub(crate) async fn wait_for_arrivals(&self, count: usize) {
        loop {
            let notified = self.notify.notified();
            if self.arrived.load(Ordering::SeqCst) >= count {
                return;
            }
            notified.await;
        }
    }
}

struct ContainsRoute {
    method: String,
    needle: String,
    queued: VecDeque<Reply>,
    persistent: Option<Reply>,
}

#[derive(Default)]
struct Responses {
    queued: HashMap<(String, String), VecDeque<Reply>>,
    method: HashMap<(String, String), Reply>,
    contains: Vec<ContainsRoute>,
    path: HashMap<String, Reply>,
}

/// A pod is reached by IP on port 8080, regardless of EndpointSlice ports.
/// Keep the socket bound until the fixture takes ownership, including across
/// concurrent test binaries. Linux can use separate IPs in 127/8.
pub(crate) async fn pod_listener() -> TcpListener {
    let [_, _, hi, lo] = std::process::id().to_be_bytes();
    for host in 2..=254 {
        let addr = SocketAddr::from(([127, hi, lo, host], 8080));
        match TcpListener::bind(addr).await {
            Ok(listener) => return listener,
            Err(e) if e.kind() == io::ErrorKind::AddrInUse => continue,
            Err(e) if e.kind() == io::ErrorKind::AddrNotAvailable => break,
            Err(e) => panic!("bind test pod at {addr}: {e}"),
        }
    }

    // macOS normally has only 127.0.0.1. The socket itself serializes pods.
    // Allow the scale-to-zero test to hold it for the full 60s idle window.
    let addr = SocketAddr::from(([127, 0, 0, 1], 8080));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        match TcpListener::bind(addr).await {
            Ok(listener) => return listener,
            Err(e)
                if e.kind() == io::ErrorKind::AddrInUse
                    && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(e) => panic!("bind test pod at {addr}: {e}"),
        }
    }
}

pub(crate) struct Fixture {
    pub(crate) addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    responses: Arc<Mutex<Responses>>,
    shutdown: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl Fixture {
    pub(crate) async fn start() -> Self {
        Self::start_at(SocketAddr::from(([127, 0, 0, 1], 0))).await
    }

    pub(crate) async fn start_at(address: SocketAddr) -> Self {
        let listener = TcpListener::bind(address)
            .await
            .expect("bind Kubernetes fixture");
        Self::from_listener(listener)
    }

    pub(crate) fn from_listener(listener: TcpListener) -> Self {
        let addr = listener.local_addr().expect("fixture address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let responses = Arc::new(Mutex::new(Responses::default()));
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

        let task_requests = Arc::clone(&requests);
        let task_responses = Arc::clone(&responses);
        let handle = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let requests = Arc::clone(&task_requests);
                        let responses = Arc::clone(&task_responses);
                        connections.spawn(async move {
                            let _ = handle_connection(stream, requests, responses).await;
                        });
                    }
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                }
            }
            connections.shutdown().await;
        });

        Self {
            addr,
            requests,
            responses,
            shutdown: Some(shutdown_tx),
            handle: Some(handle),
        }
    }

    /// Persistent response for every method on this path.
    pub(crate) fn set_reply(&self, path: &str, reply: Reply) {
        self.responses
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .path
            .insert(path.to_string(), reply);
    }

    /// One-shot response for a specific method and path, consumed in order.
    pub(crate) fn push(&self, method: &str, path: &str, reply: Reply) {
        self.responses
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .queued
            .entry((method.to_string(), path.to_string()))
            .or_default()
            .push_back(reply);
    }

    /// Persistent response for a specific method and path (e.g. a GET poll).
    pub(crate) fn set_method_reply(&self, method: &str, path: &str, reply: Reply) {
        self.responses
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .method
            .insert((method.to_string(), path.to_string()), reply);
    }

    /// One-shot response for the first request whose target contains `needle`
    /// (including query parameters), consumed in insertion order.
    pub(crate) fn push_contains(&self, method: &str, needle: &str, reply: Reply) {
        let mut responses = self
            .responses
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(route) = responses
            .contains
            .iter_mut()
            .find(|route| route.method == method && route.needle == needle)
        {
            route.queued.push_back(reply);
        } else {
            responses.contains.push(ContainsRoute {
                method: method.to_string(),
                needle: needle.to_string(),
                queued: VecDeque::from([reply]),
                persistent: None,
            });
        }
    }

    /// Persistent response for every request whose target contains `needle`.
    pub(crate) fn set_contains(&self, method: &str, needle: &str, reply: Reply) {
        let mut responses = self
            .responses
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(route) = responses
            .contains
            .iter_mut()
            .find(|route| route.method == method && route.needle == needle)
        {
            route.persistent = Some(reply);
        } else {
            responses.contains.push(ContainsRoute {
                method: method.to_string(),
                needle: needle.to_string(),
                queued: VecDeque::new(),
                persistent: Some(reply),
            });
        }
    }

    pub(crate) fn requests(&self) -> Vec<RecordedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(mut handle) = self.handle.take() {
            match tokio::time::timeout(Duration::from_secs(5), &mut handle).await {
                Ok(result) => result.expect("fixture server panicked"),
                Err(_) => {
                    handle.abort();
                    let _ = handle.await;
                    panic!("fixture server did not stop within its deadline");
                }
            }
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn handle_connection(
    stream: TcpStream,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    responses: Arc<Mutex<Responses>>,
) -> io::Result<()> {
    let mut reader = BufReader::new(stream);
    loop {
        let Some(head) = read_request_head(&mut reader).await? else {
            return Ok(());
        };
        let body = read_body(&mut reader, head.content_length).await?;
        requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(RecordedRequest {
                method: head.method.clone(),
                target: head.target.clone(),
                content_type: head.content_type.clone(),
                authorization_values: head.authorization_values.clone(),
                authorization: head.authorization.clone(),
                headers: head.headers,
                body,
                received_at: tokio::time::Instant::now(),
            });

        let reply = next_reply(
            &mut responses.lock().unwrap(),
            &head.method,
            head.target.trim_end_matches('?'),
        );

        if respond(&mut reader, reply, head.authorization.as_deref()).await?
            == ConnectionAction::Close
        {
            return Ok(());
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectionAction {
    Continue,
    Close,
}

async fn respond(
    reader: &mut BufReader<TcpStream>,
    mut reply: Reply,
    authorization: Option<&str>,
) -> io::Result<ConnectionAction> {
    loop {
        match reply {
            Reply::Status(code) => {
                let body = status_body(code);
                write_json(reader, code, &body, &[]).await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::StatusWithHeaders(code, headers) => {
                let body = status_body(code);
                write_json(reader, code, &body, &headers).await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::Json(code, value) => {
                write_json(reader, code, &value.to_string(), &[]).await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::Text(code, body) => {
                write_json(reader, code, &body, &[]).await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::JsonWithHeaders(code, value, headers) => {
                write_json(reader, code, &value.to_string(), &headers).await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::DelayedJson { code, value, delay } => {
                let body = value.to_string();
                let headers = format!(
                    "HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                    http_reason(code),
                    body.len()
                );
                reader.get_mut().write_all(headers.as_bytes()).await?;
                tokio::time::sleep(delay).await;
                reader.get_mut().write_all(body.as_bytes()).await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::DelayedResponse { code, value, delay } => {
                tokio::time::sleep(delay).await;
                write_json(reader, code, &value.to_string(), &[]).await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::Close => return Ok(ConnectionAction::Close),
            Reply::Reset => {
                reader.get_ref().set_zero_linger()?;
                return Ok(ConnectionAction::Close);
            }
            Reply::MalformedResponse => {
                reader
                    .get_mut()
                    .write_all(b"THIS IS NOT HTTP\r\n\r\n")
                    .await?;
                return Ok(ConnectionAction::Close);
            }
            Reply::TruncatedCreatedBody => {
                reader.get_mut().write_all(
                    b"HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{",
                ).await?;
                return Ok(ConnectionAction::Close);
            }
            Reply::Hold => {
                let mut buf = [0u8; 256];
                loop {
                    match reader.read(&mut buf).await {
                        Ok(0) | Err(_) => return Ok(ConnectionAction::Close),
                        Ok(_) => {}
                    }
                }
            }
            Reply::HoldWithCounter(counter) => {
                let mut buf = [0u8; 256];
                loop {
                    match reader.read(&mut buf).await {
                        Ok(0) | Err(_) => {
                            counter.fetch_add(1, Ordering::SeqCst);
                            return Ok(ConnectionAction::Close);
                        }
                        Ok(_) => {}
                    }
                }
            }
            Reply::Gate { gate, response } => {
                gate.arrive_and_wait().await;
                reply = *response;
            }
            Reply::Authorization {
                accepted,
                authorized,
                unauthorized,
            } => {
                let accepted = accepted
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone();
                reply = if authorization == Some(accepted.as_str()) {
                    *authorized
                } else {
                    *unauthorized
                };
            }
            Reply::Watch { events, hold } => {
                reader
                    .get_mut()
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n",
                    )
                    .await?;
                for event in events {
                    let mut line = event.to_string();
                    line.push('\n');
                    let chunk = format!("{:x}\r\n{}\r\n", line.len(), line);
                    reader.get_mut().write_all(chunk.as_bytes()).await?;
                }
                if let Some(counter) = hold {
                    // Keep the response open until the client closes. This is
                    // how tests prove that shutdown/drop released the watch.
                    let mut buffer = [0u8; 256];
                    loop {
                        match reader.read(&mut buffer).await {
                            Ok(0) | Err(_) => {
                                counter.fetch_add(1, Ordering::SeqCst);
                                return Ok(ConnectionAction::Close);
                            }
                            Ok(_) => {}
                        }
                    }
                }
                reader.get_mut().write_all(b"0\r\n\r\n").await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::WatchDelayed {
                events,
                delay,
                hold,
            } => {
                reader
                    .get_mut()
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n",
                    )
                    .await?;
                for event in events {
                    let mut line = event.to_string();
                    line.push('\n');
                    let chunk = format!("{:x}\r\n{}\r\n", line.len(), line);
                    reader.get_mut().write_all(chunk.as_bytes()).await?;
                }
                tokio::time::sleep(delay).await;
                if let Some(counter) = hold {
                    let mut buffer = [0u8; 256];
                    loop {
                        match reader.read(&mut buffer).await {
                            Ok(0) | Err(_) => {
                                counter.fetch_add(1, Ordering::SeqCst);
                                return Ok(ConnectionAction::Close);
                            }
                            Ok(_) => {}
                        }
                    }
                }
                reader.get_mut().write_all(b"0\r\n\r\n").await?;
                return Ok(ConnectionAction::Continue);
            }
            Reply::WatchGatedEvent { event, gate, hold } => {
                reader
                    .get_mut()
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n",
                    )
                    .await?;
                gate.arrive_and_wait().await;
                let mut line = event.to_string();
                line.push('\n');
                let chunk = format!("{:x}\r\n{}\r\n", line.len(), line);
                reader.get_mut().write_all(chunk.as_bytes()).await?;
                if let Some(counter) = hold {
                    let mut buffer = [0u8; 256];
                    loop {
                        match reader.read(&mut buffer).await {
                            Ok(0) | Err(_) => {
                                counter.fetch_add(1, Ordering::SeqCst);
                                return Ok(ConnectionAction::Close);
                            }
                            Ok(_) => {}
                        }
                    }
                }
                reader.get_mut().write_all(b"0\r\n\r\n").await?;
                return Ok(ConnectionAction::Continue);
            }
        }
    }
}

fn next_reply(responses: &mut Responses, method: &str, target: &str) -> Reply {
    let key = (method.to_string(), target.to_string());
    if let Some(queue) = responses.queued.get_mut(&key)
        && let Some(reply) = queue.pop_front()
    {
        return reply;
    }
    if let Some(reply) = responses.method.get(&key) {
        return reply.clone();
    }
    for route in &mut responses.contains {
        if route.method == method && target.contains(&route.needle) {
            if let Some(reply) = route.queued.pop_front() {
                return reply;
            }
            if let Some(reply) = &route.persistent {
                return reply.clone();
            }
        }
    }
    if let Some(reply) = responses.path.get(target) {
        return reply.clone();
    }
    Reply::Status(200)
}

struct RequestHead {
    method: String,
    target: String,
    content_length: usize,
    content_type: Option<String>,
    authorization_values: Vec<String>,
    authorization: Option<String>,
    headers: Vec<(String, String)>,
}

async fn read_request_head(reader: &mut BufReader<TcpStream>) -> io::Result<Option<RequestHead>> {
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).await? == 0 {
        return Ok(None);
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();

    let mut content_length = 0usize;
    let mut content_type = None;
    let mut authorization_values = Vec::new();
    let mut authorization = None;
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            break;
        }
        if line == "\r\n" {
            break;
        }
        let Some((name, value)) = line.trim_end().split_once(':') else {
            continue;
        };
        let name = name.to_ascii_lowercase();
        let value = value.trim();
        match name.as_str() {
            "content-length" => content_length = value.parse().unwrap_or(0),
            "content-type" => content_type = Some(value.to_owned()),
            "authorization" => {
                let value = value.to_owned();
                authorization_values.push(value.clone());
                authorization = Some(value);
            }
            _ => {}
        }
        headers.push((name, value.to_owned()));
    }
    Ok(Some(RequestHead {
        method,
        target,
        content_length,
        content_type,
        authorization_values,
        authorization,
        headers,
    }))
}

async fn read_body(
    reader: &mut BufReader<TcpStream>,
    content_length: usize,
) -> io::Result<Vec<u8>> {
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body).await?;
    }
    Ok(body)
}

async fn write_json(
    reader: &mut BufReader<TcpStream>,
    code: u16,
    body: &str,
    headers: &[(String, String)],
) -> io::Result<()> {
    let mut response = format!(
        "HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        http_reason(code),
        body.len()
    );
    for (name, value) in headers {
        response.push_str(name);
        response.push_str(": ");
        response.push_str(value);
        response.push_str("\r\n");
    }
    response.push_str("\r\n");
    response.push_str(body);
    reader.get_mut().write_all(response.as_bytes()).await
}

fn http_reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        201 => "Created",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

fn status_body(code: u16) -> String {
    let (status, reason, message) = if code < 400 {
        ("Success", "", String::new())
    } else {
        let reason = match code {
            401 => "Unauthorized",
            403 => "Forbidden",
            404 => "NotFound",
            409 => "Conflict",
            500 => "InternalError",
            503 => "ServiceUnavailable",
            _ => "Unknown",
        };
        (
            "Failure",
            reason,
            format!("synthetic kubernetes failure {code}"),
        )
    };
    format!(
        r#"{{"kind":"Status","apiVersion":"v1","status":"{status}","message":"{message}","reason":"{reason}","code":{code}}}"#
    )
}
