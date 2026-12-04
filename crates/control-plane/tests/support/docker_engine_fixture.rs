//! Scripted Docker Engine HTTP responses over a local Unix socket.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinHandle;

const API_VERSION: &str = "1.44";
const MAX_TEST_REQUEST_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(super) struct RecordedRequest {
    pub(super) method: String,
    pub(super) path: String,
    pub(super) body: Vec<u8>,
}

#[derive(Debug)]
pub(super) struct ResponseSpec {
    status: u16,
    body: String,
    content_length: Option<usize>,
    location: Option<String>,
    stall_after_headers: Option<Duration>,
}

impl ResponseSpec {
    pub(super) fn json(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            body: body.into(),
            content_length: None,
            location: None,
            stall_after_headers: None,
        }
    }

    pub(super) fn inspected_timeout(timeout_ms: i32) -> Self {
        Self::json(
            200,
            serde_json::json!({"Config": {"Env": [format!("TIMEOUT_MS={timeout_ms}")]}})
                .to_string(),
        )
    }

    pub(super) fn empty(status: u16) -> Self {
        Self::json(status, "")
    }

    pub(super) fn with_length(status: u16, body: impl Into<String>, content_length: usize) -> Self {
        Self {
            status,
            body: body.into(),
            content_length: Some(content_length),
            location: None,
            stall_after_headers: None,
        }
    }

    pub(super) fn redirect(status: u16, location: impl Into<String>) -> Self {
        Self {
            status,
            body: String::new(),
            content_length: None,
            location: Some(location.into()),
            stall_after_headers: None,
        }
    }

    pub(super) fn stalled(status: u16, body: impl Into<String>, delay: Duration) -> Self {
        Self {
            status,
            body: body.into(),
            content_length: None,
            location: None,
            stall_after_headers: Some(delay),
        }
    }
}

pub(super) struct FakeDocker {
    socket: PathBuf,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    task: JoinHandle<()>,
}

impl FakeDocker {
    pub(super) async fn start(responses: Vec<ResponseSpec>) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let socket = std::env::temp_dir().join(format!(
            "nanofaas-docker-{}-{}.sock",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).expect("bind fake Docker socket");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
        let recorded = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                if let Err(error) =
                    serve(stream, Arc::clone(&recorded), Arc::clone(&responses)).await
                    && !matches!(
                        error.kind(),
                        std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                    )
                {
                    break;
                }
            }
        });
        Self {
            socket,
            requests,
            task,
        }
    }

    pub(super) fn socket(&self) -> &std::path::Path {
        &self.socket
    }

    pub(super) fn requests(&self) -> Vec<RecordedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl Drop for FakeDocker {
    fn drop(&mut self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.socket);
    }
}

async fn serve(
    mut stream: UnixStream,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    responses: Arc<Mutex<VecDeque<ResponseSpec>>>,
) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let header_end = loop {
        if let Some(position) = find(&buffer, b"\r\n\r\n") {
            break position + 4;
        }
        if buffer.len() > 64 * 1024 {
            return Ok(());
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
    };

    let head = std::str::from_utf8(&buffer[..header_end]).unwrap_or("");
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap_or(0);
        }
    }
    if content_length > MAX_TEST_REQUEST_BYTES {
        return Ok(());
    }
    while buffer.len() < header_end + content_length {
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = buffer
        .get(header_end..header_end + content_length)
        .unwrap_or_default()
        .to_vec();
    requests
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(RecordedRequest { method, path, body });

    let response = responses
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .pop_front()
        .unwrap_or_else(|| ResponseSpec::empty(500));
    write_response(&mut stream, response).await?;
    stream.shutdown().await?;
    Ok(())
}

async fn write_response(stream: &mut UnixStream, response: ResponseSpec) -> std::io::Result<()> {
    let reason = match response.status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        304 => "Not Modified",
        400 => "Bad Request",
        404 => "Not Found",
        409 => "Conflict",
        500 => "Internal Server Error",
        _ => "Status",
    };
    let length = response.content_length.unwrap_or(response.body.len());
    let location = response
        .location
        .as_deref()
        .map(|location| format!("Location: {location}\r\n"))
        .unwrap_or_default();
    let head = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Type: application/json\r\nContent-Length: {length}\r\n{location}Connection: close\r\n\r\n",
        response.status
    );
    stream.write_all(head.as_bytes()).await?;
    if let Some(delay) = response.stall_after_headers {
        tokio::time::sleep(delay).await;
    }
    stream.write_all(response.body.as_bytes()).await?;
    stream.flush().await
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

pub(super) fn version_response() -> ResponseSpec {
    ResponseSpec::json(200, format!(r#"{{"ApiVersion":"{API_VERSION}"}}"#))
}
