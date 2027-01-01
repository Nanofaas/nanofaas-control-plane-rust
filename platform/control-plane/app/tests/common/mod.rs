#![allow(dead_code)]

#[cfg(unix)]
pub mod process;

use nanofaas_control_plane::{AppState, Config, serve_with_shutdown};

#[cfg(feature = "container-deployment-provider")]
const CONTAINER_VERSION_PROBE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../tests/fixtures/local-provider/docker-version-only.sh"
);

#[cfg(feature = "container-deployment-provider")]
pub fn container_version_probe_config() -> nanofaas_control_plane::config::ContainerLocalConfig {
    nanofaas_control_plane::config::ContainerLocalConfig {
        runtime_adapter: CONTAINER_VERSION_PROBE.to_owned(),
        ..Default::default()
    }
}

/// The version-only Docker fixture refuses pulls. A core build has no provider.
pub fn deployment_refusal(name: &str, image: &str) -> serde_json::Value {
    if cfg!(feature = "container-deployment-provider") {
        serde_json::json!({
            "error": "IMAGE_REGISTRY_UNAVAILABLE",
            "message": format!("Unable to validate image in registry: {image} (container image pull failed)")
        })
    } else {
        serde_json::json!({
            "error": "SERVICE_UNAVAILABLE",
            "message": format!("No managed deployment provider available for function '{name}'")
        })
    }
}

/// Direct-regression fixture base. The async feature derives FUNCTION_QUEUE
/// from the registered per-function strategy; tests that assert direct
/// saturation, compact keyless archives or the core 501 must explicitly select
/// DIRECT instead of weakening their assertions.
pub fn direct_default() -> Config {
    #[cfg(queue_runtime)]
    {
        Config {
            admission_profile: nanofaas_control_plane::config::AdmissionProfile::Direct,
            // Java derives async-enabled from an explicit profile: DIRECT is
            // not FUNCTION_QUEUE, so the async capability defaults to false.
            async_enabled: false,
            ..Config::default()
        }
    }
    #[cfg(not(queue_runtime))]
    {
        Config::default()
    }
}

/// Retry-capable fixture base. With the async feature compiled the artifact
/// owns the engine `RetryScheduler`, and Java's `EngineInvocationEnqueuer`
/// refuses retry publication for DIRECT or gateway-less SYNC_QUEUE. Tests that
/// need a real second attempt therefore select FUNCTION_QUEUE under the
/// feature; the no-feature core keeps its accepted direct retry scheduler.
pub fn retry_default() -> Config {
    #[cfg(queue_runtime)]
    {
        // Engine-owned retry regressions use the FUNCTION_QUEUE front so the
        // retry publishes into the engine directly, without the sync gateway's
        // fresh queue deadline. Java's engine owns the retry scheduler in both
        // queue profiles; DIRECT refuses retries instead.
        Config {
            admission_profile: nanofaas_control_plane::config::AdmissionProfile::FunctionQueue,
            async_enabled: true,
            ..Config::default()
        }
    }
    #[cfg(not(queue_runtime))]
    {
        Config::default()
    }
}

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Duration, sleep, timeout};

pub struct TestServer {
    pub api_addr: SocketAddr,
    pub management_addr: SocketAddr,
    pub state: AppState,
    shutdown: Option<oneshot::Sender<()>>,
    handle: JoinHandle<std::io::Result<()>>,
}

impl TestServer {
    pub async fn start(config: Config) -> Self {
        // In-process integration tests link the production library (without cfg(test)).
        // Do not probe a developer's Docker socket or pull fixture images.
        #[cfg(feature = "container-deployment-provider")]
        let config = if config.container_local.runtime_adapter == "docker" {
            Config {
                container_local: container_version_probe_config(),
                ..config
            }
        } else {
            config
        };
        let state = AppState::new(config)
            .await
            .expect("test configuration must be valid");
        let api = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind API listener");
        let management = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind management listener");
        let api_addr = api.local_addr().expect("API address");
        let management_addr = management.local_addr().expect("management address");
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let handle = tokio::spawn(serve_with_shutdown(
            state.clone(),
            api,
            management,
            async move {
                let _ = shutdown_rx.await;
            },
        ));
        Self {
            api_addr,
            management_addr,
            state,
            shutdown: Some(shutdown_tx),
            handle,
        }
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        self.handle
            .await
            .expect("server task must not panic")
            .expect("server must shut down cleanly");
    }
}

#[derive(Debug)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).expect("response body must be JSON")
    }

    pub fn text(&self) -> &str {
        std::str::from_utf8(&self.body).expect("response body must be UTF-8")
    }
}

pub async fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: &[u8],
) -> HttpResponse {
    try_request(addr, method, path, headers, body)
        .await
        .expect("HTTP request failed")
}

pub async fn try_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: &[u8],
) -> std::io::Result<HttpResponse> {
    timeout(
        Duration::from_secs(10),
        request_inner(addr, method, path, headers, body),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "HTTP request timed out"))?
}

async fn request_inner(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: &[u8],
) -> std::io::Result<HttpResponse> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = TcpStream::connect(addr).await?;
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (name, value) in headers {
        request.push_str(name);
        request.push_str(": ");
        request.push_str(value);
        request.push_str("\r\n");
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    // Send the complete test request together. An early rejection (for example 413)
    // can otherwise close the socket between the header and body writes.
    let mut wire = request.into_bytes();
    wire.extend_from_slice(body);
    stream.write_all(&wire).await?;
    stream.flush().await?;

    let mut response = Vec::new();
    stream.read_to_end(&mut response).await?;
    parse_response(&response)
}

fn parse_response(raw: &[u8]) -> std::io::Result<HttpResponse> {
    let header_end = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| invalid_data("missing HTTP header terminator"))?;
    let head = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| invalid_data("HTTP headers are not UTF-8"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| invalid_data("missing HTTP status line"))?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| invalid_data("missing HTTP status code"))?
        .parse::<u16>()
        .map_err(|_| invalid_data("invalid HTTP status code"))?;

    let mut headers = Vec::new();
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| invalid_data("invalid HTTP header line"))?;
        headers.push((name.trim().to_string(), value.trim().to_string()));
    }

    let raw_body = &raw[header_end + 4..];
    let chunked = headers.iter().any(|(name, value)| {
        name.eq_ignore_ascii_case("transfer-encoding") && value.eq_ignore_ascii_case("chunked")
    });
    let body = if chunked {
        decode_chunked(raw_body)?
    } else if let Some(length) = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.parse::<usize>().ok())
    {
        raw_body.get(..length).unwrap_or(raw_body).to_vec()
    } else {
        raw_body.to_vec()
    };

    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

fn decode_chunked(mut input: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut output = Vec::new();
    loop {
        let line_end = input
            .windows(2)
            .position(|window| window == b"\r\n")
            .ok_or_else(|| invalid_data("truncated chunk size"))?;
        let size_text = std::str::from_utf8(&input[..line_end])
            .map_err(|_| invalid_data("invalid chunk size"))?;
        let size = usize::from_str_radix(size_text.trim(), 16)
            .map_err(|_| invalid_data("invalid chunk size"))?;
        input = &input[line_end + 2..];
        if size == 0 {
            return Ok(output);
        }
        let chunk = input
            .get(..size)
            .ok_or_else(|| invalid_data("truncated chunk body"))?;
        output.extend_from_slice(chunk);
        input = input
            .get(size + 2..)
            .ok_or_else(|| invalid_data("truncated chunk terminator"))?;
    }
}

fn invalid_data(message: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.to_string())
}

/// Writes raw request bytes and reads one HTTP response, leaving the stream open
/// for a subsequent request on the same connection.
pub async fn raw_request_on_stream(
    stream: &mut TcpStream,
    request: &[u8],
) -> io::Result<HttpResponse> {
    stream.write_all(request).await?;
    stream.flush().await?;
    read_response_from_stream(stream).await
}

pub async fn read_response_from_stream(stream: &mut TcpStream) -> io::Result<HttpResponse> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(position) = find_header_end(&buffer) {
            break position;
        }
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before response headers",
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.len() > 2 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "response headers exceed the test client limit",
            ));
        }
    };
    let head = std::str::from_utf8(&buffer[..header_end])
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| invalid_data("missing HTTP status line"))?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| invalid_data("missing HTTP status code"))?
        .parse::<u16>()
        .map_err(|_| invalid_data("invalid HTTP status code"))?;
    let mut headers = Vec::new();
    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| invalid_data("invalid HTTP header line"))?;
        let name = name.trim().to_string();
        let value = value.trim().to_string();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = value.parse().ok();
        }
        if name.eq_ignore_ascii_case("transfer-encoding") && value.eq_ignore_ascii_case("chunked") {
            chunked = true;
        }
        headers.push((name, value));
    }
    let mut raw_body = buffer[header_end + 4..].to_vec();
    if chunked {
        loop {
            if let Ok(decoded) = decode_chunked(&raw_body)
                && decoded.len() <= raw_body.len()
                && chunked_complete(&raw_body)
            {
                return Ok(HttpResponse {
                    status,
                    headers,
                    body: decoded,
                });
            }
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                break;
            }
            raw_body.extend_from_slice(&chunk[..read]);
        }
        let body = decode_chunked(&raw_body).unwrap_or_default();
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    } else {
        let length = content_length.unwrap_or(0);
        while raw_body.len() < length {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                break;
            }
            raw_body.extend_from_slice(&chunk[..read]);
        }
        raw_body.truncate(length);
        Ok(HttpResponse {
            status,
            headers,
            body: raw_body,
        })
    }
}

fn chunked_complete(input: &[u8]) -> bool {
    // The zero-size chunk terminator ends the body.
    input.windows(5).any(|window| window == b"0\r\n\r\n")
        || input.windows(3).any(|window| window == b"0\r\n")
}

/// A request captured by the fake upstream.
#[derive(Debug, Clone)]
pub struct CapturedRequest {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl CapturedRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn header_values(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
            .collect()
    }
}

/// The response a fake upstream sends. Raw TCP is used so statuses outside the
/// HTTP server library's range (999), duplicated headers, chunked bodies and
/// connection drops are all representable.
#[derive(Debug, Clone)]
pub struct FakeUpstreamConfig {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub delay_ms: u64,
    pub chunked: bool,
    /// Sends the body without `Content-Length` and closes the connection, so the
    /// client must read the body until EOF.
    pub omit_content_length: bool,
    pub close_without_response: bool,
    /// When present, the response is withheld until the watch value becomes true.
    pub release: Option<watch::Receiver<bool>>,
}

impl Default for FakeUpstreamConfig {
    fn default() -> Self {
        Self {
            status: 200,
            headers: Vec::new(),
            body: Vec::new(),
            delay_ms: 0,
            chunked: false,
            omit_content_length: false,
            close_without_response: false,
            release: None,
        }
    }
}

pub struct FakeUpstream {
    pub addr: SocketAddr,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    shutdown: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl FakeUpstream {
    pub async fn start(config: FakeUpstreamConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake upstream");
        let addr = listener.local_addr().expect("fake upstream address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let task_requests = Arc::clone(&requests);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
        let config = Arc::new(config);
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let requests = Arc::clone(&task_requests);
                        let config = Arc::clone(&config);
                        tokio::spawn(async move {
                            let _ = handle_connection(stream, config, requests).await;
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

    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn request_count(&self) -> usize {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    pub fn requests(&self) -> Vec<CapturedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Bounded polling for a dispatch to reach the fake upstream. No fixed
    /// success delay is assumed; the caller supplies the ceiling.
    pub async fn wait_for_requests(&self, count: usize, limit: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            if self.request_count() >= count {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            sleep(Duration::from_millis(2)).await;
        }
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for FakeUpstream {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    config: Arc<FakeUpstreamConfig>,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
) -> io::Result<()> {
    let request = read_http_request(&mut stream).await?;
    requests
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(request);
    if config.close_without_response {
        return Ok(());
    }
    if let Some(mut release) = config.release.clone()
        && !*release.borrow()
    {
        let _ = release.changed().await;
    }
    if config.delay_ms > 0 {
        sleep(Duration::from_millis(config.delay_ms)).await;
    }
    write_http_response(&mut stream, &config).await
}

async fn read_http_request(stream: &mut TcpStream) -> io::Result<CapturedRequest> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(position) = find_header_end(&buffer) {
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
        if buffer.len() > 2 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "request headers exceed the fake upstream limit",
            ));
        }
    };
    // HTTP field values may contain obs-text. Preserve each wire octet
    // in the fixture's String representation, including nonbreaking space.
    let head: String = buffer[..header_end]
        .iter()
        .copied()
        .map(char::from)
        .collect();
    let mut lines = head.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing request line"))?;
    let mut parts = request_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing method"))?
        .to_string();
    let path = parts
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing path"))?
        .to_string();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid header line"))?;
        let name = name.trim().to_string();
        let value = value.trim_matches([' ', '\t']).to_string();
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

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

async fn write_http_response(
    stream: &mut TcpStream,
    config: &FakeUpstreamConfig,
) -> io::Result<()> {
    let mut head = format!("HTTP/1.1 {} Fake\r\n", config.status);
    for (name, value) in &config.headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    if config.chunked {
        head.push_str("Transfer-Encoding: chunked\r\n");
    } else if !config.omit_content_length {
        head.push_str(&format!("Content-Length: {}\r\n", config.body.len()));
    }
    head.push_str("Connection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).await?;
    if config.chunked {
        for chunk in config.body.chunks(7) {
            stream
                .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                .await?;
            stream.write_all(chunk).await?;
            stream.write_all(b"\r\n").await?;
        }
        stream.write_all(b"0\r\n\r\n").await?;
    } else if !config.body.is_empty() {
        stream.write_all(&config.body).await?;
    }
    stream.flush().await
}

pub fn decode_base64(text: &str) -> Vec<u8> {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = Vec::new();
    let mut buffer = 0u32;
    let mut bits = 0u32;
    for byte in text.bytes() {
        if byte == b'=' {
            break;
        }
        let value = TABLE
            .iter()
            .position(|candidate| *candidate == byte)
            .unwrap_or_else(|| panic!("invalid base64 character {}", byte as char))
            as u32;
        buffer = (buffer << 6) | value;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            output.push(((buffer >> bits) & 0xff) as u8);
        }
    }
    output
}

pub fn json_pointer<'a>(
    value: &'a serde_json::Value,
    pointer: &str,
) -> Option<&'a serde_json::Value> {
    if pointer.is_empty() {
        return Some(value);
    }
    let mut current = value;
    for token in pointer.trim_start_matches('/').split('/') {
        let token = token.replace("~1", "/").replace("~0", "~");
        current = match current {
            serde_json::Value::Object(object) => object.get(&token)?,
            serde_json::Value::Array(array) => array.get(token.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(current)
}

pub fn is_uuid_v4(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    let hyphens = [8, 13, 18, 23];
    if bytes
        .iter()
        .enumerate()
        .any(|(index, byte)| hyphens.contains(&index) != (*byte == b'-'))
    {
        return false;
    }
    if !bytes
        .iter()
        .enumerate()
        .all(|(index, byte)| hyphens.contains(&index) || byte.is_ascii_hexdigit())
    {
        return false;
    }
    bytes[14].eq_ignore_ascii_case(&b'4')
        && matches!(bytes[19].to_ascii_lowercase(), b'8' | b'9' | b'a' | b'b')
}

pub fn is_timestamp(value: &str) -> bool {
    // ISO-8601/RFC 3339-shaped; the exact format is not frozen by the fixtures.
    value.len() >= 20
        && value.as_bytes().get(4) == Some(&b'-')
        && value.as_bytes().get(10) == Some(&b'T')
        && value.ends_with('Z')
}

pub fn validate_header(value: &str, validator: &str) -> bool {
    match validator {
        "uuid" => is_uuid_v4(value),
        "timestamp" => is_timestamp(value),
        "nonempty-string" => !value.is_empty(),
        other => panic!("unknown header validator {other}"),
    }
}

pub fn substitute(value: &mut serde_json::Value, upstream_url: &str) {
    match value {
        serde_json::Value::String(text) => {
            *text = text.replace("${UPSTREAM_URL}", upstream_url);
        }
        serde_json::Value::Array(items) => {
            for item in items {
                substitute(item, upstream_url);
            }
        }
        serde_json::Value::Object(object) => {
            for item in object.values_mut() {
                substitute(item, upstream_url);
            }
        }
        _ => {}
    }
}
