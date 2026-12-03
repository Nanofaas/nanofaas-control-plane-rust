//! Private typed Kubernetes deletion primitive tests.
//!
//! The fixture is a real loopback HTTP/1.1 server. It records the method,
//! target, content type and body of every request and independently controls
//! the response of each owned resource. All server tasks are joined on
//! shutdown and every wait has a finite deadline.

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kube::{Client, Config};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};

use crate::kubernetes_resource_manager::{
    DeprovisionFailure, KubernetesResourceManager, OwnedResourceKind, PartialDeprovision,
};

const NAMESPACE: &str = "edge-ns";
const FUNCTION: &str = "echo";
const RESOURCE_NAME: &str = "fn-echo";

const HPA_PATH: &str = "/apis/autoscaling/v2/namespaces/edge-ns/horizontalpodautoscalers/fn-echo";
const SERVICE_PATH: &str = "/api/v1/namespaces/edge-ns/services/fn-echo";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/edge-ns/deployments/fn-echo";

const BACKGROUND_DELETE_BODY: &[u8] = br#"{"propagationPolicy":"Background"}"#;

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    target: String,
    content_type: Option<String>,
    body: Vec<u8>,
}

impl RecordedRequest {
    fn path(&self) -> &str {
        self.target.trim_end_matches('?')
    }
}

#[derive(Debug, Clone)]
enum Reply {
    /// Respond with a Kubernetes `Status` object carrying this HTTP code.
    Status(u16),
    /// Close the connection without writing a response (transport failure).
    Close,
    /// Read the request and never respond until the client closes or the
    /// fixture shuts down (bounded by the client's read timeout).
    Hold,
}

struct Fixture {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    replies: Arc<Mutex<HashMap<String, Reply>>>,
    shutdown: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl Fixture {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind deletion fixture");
        let addr = listener.local_addr().expect("fixture address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let replies = Arc::new(Mutex::new(HashMap::new()));
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

        let task_requests = Arc::clone(&requests);
        let task_replies = Arc::clone(&replies);
        let handle = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let requests = Arc::clone(&task_requests);
                        let replies = Arc::clone(&task_replies);
                        connections.spawn(async move {
                            let _ = handle_connection(stream, requests, replies).await;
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
            replies,
            shutdown: Some(shutdown_tx),
            handle: Some(handle),
        }
    }

    fn set_reply(&self, path: &str, reply: Reply) {
        self.replies
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(path.to_string(), reply);
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    async fn shutdown(mut self) {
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
    replies: Arc<Mutex<HashMap<String, Reply>>>,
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
                method: head.method,
                target: head.target.clone(),
                content_type: head.content_type,
                body,
            });

        let reply = replies
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(head.target.trim_end_matches('?'))
            .cloned()
            .unwrap_or(Reply::Status(200));

        match reply {
            Reply::Status(code) => {
                let body = status_body(code);
                let response = format!(
                    "HTTP/1.1 {code} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    http_reason(code),
                    body.len()
                );
                reader.get_mut().write_all(response.as_bytes()).await?;
            }
            Reply::Close => return Ok(()),
            Reply::Hold => {
                let mut buf = [0u8; 256];
                loop {
                    match reader.read(&mut buf).await {
                        Ok(0) | Err(_) => return Ok(()),
                        Ok(_) => {}
                    }
                }
            }
        }
    }
}

struct RequestHead {
    method: String,
    target: String,
    content_length: usize,
    content_type: Option<String>,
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
        match name.to_ascii_lowercase().as_str() {
            "content-length" => content_length = value.trim().parse().unwrap_or(0),
            "content-type" => content_type = Some(value.trim().to_string()),
            _ => {}
        }
    }
    Ok(Some(RequestHead {
        method,
        target,
        content_length,
        content_type,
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

fn http_reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        404 => "Not Found",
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
            404 => "NotFound",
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

fn client(addr: SocketAddr, read_timeout: Duration) -> Client {
    let mut config = Config::new(format!("http://{addr}").parse().expect("fixture URL"));
    config.default_namespace = NAMESPACE.to_string();
    config.connect_timeout = Some(Duration::from_secs(2));
    config.write_timeout = Some(Duration::from_secs(2));
    config.read_timeout = Some(read_timeout);
    config.default_retry = false;
    config.accept_invalid_certs = false;
    Client::try_from(config).expect("explicit test client")
}

fn manager(addr: SocketAddr) -> KubernetesResourceManager {
    KubernetesResourceManager::new(client(addr, Duration::from_secs(2)), NAMESPACE)
}

fn assert_exact_deletes(requests: &[RecordedRequest]) {
    assert_eq!(
        requests.len(),
        3,
        "expected exactly three deletes, got {requests:#?}"
    );
    let expected = [HPA_PATH, SERVICE_PATH, DEPLOYMENT_PATH];
    for (request, expected_path) in requests.iter().zip(expected) {
        assert_eq!(request.method, "DELETE", "{request:#?}");
        assert_eq!(request.path(), expected_path, "{request:#?}");
        assert_eq!(
            request.content_type.as_deref(),
            Some("application/json"),
            "{request:#?}"
        );
        assert_eq!(
            request.body.as_slice(),
            BACKGROUND_DELETE_BODY,
            "{request:#?}"
        );
    }
}

fn failure(outcome: &PartialDeprovision, resource: OwnedResourceKind) -> &DeprovisionFailure {
    outcome
        .failures
        .iter()
        .find(|failure| failure.resource == resource)
        .unwrap_or_else(|| panic!("no failure for {resource:?}: {outcome:#?}"))
}

fn assert_api_failure(failure: &DeprovisionFailure, expected_code: u16, expected_reason: &str) {
    assert_eq!(failure.namespace, NAMESPACE);
    assert_eq!(failure.name, RESOURCE_NAME);
    match &failure.error {
        kube::Error::Api(status) => {
            assert_eq!(status.code, expected_code);
            assert_eq!(status.reason, expected_reason);
            assert_eq!(
                status.message,
                format!("synthetic kubernetes failure {expected_code}")
            );
        }
        other => panic!("expected an API failure, got {other:?}"),
    }
}

fn assert_transport_failure(failure: &DeprovisionFailure) {
    assert!(
        matches!(
            failure.error,
            kube::Error::HyperError(_) | kube::Error::Service(_)
        ),
        "expected a transport failure, got {:?}",
        failure.error
    );
    assert!(
        std::error::Error::source(&failure.error).is_some(),
        "transport failure must retain its underlying cause"
    );
}

#[tokio::test]
async fn deprovision_issues_only_the_three_owned_deletes_in_java_order() {
    let fixture = Fixture::start().await;
    manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect("all resources acknowledged or already absent");

    // Exactly HPA, Service, Deployment, all DELETE: no GET, PATCH, POST,
    // provision or reconcile call can be observed during deletion.
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn not_found_counts_as_already_cleaned() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(404));
    fixture.set_reply(SERVICE_PATH, Reply::Status(404));
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(404));

    manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect("all resources acknowledged or already absent");

    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn failure_on_first_resource_still_attempts_the_others() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(500));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::HorizontalPodAutoscaler);
    assert_api_failure(failure, 500, "InternalError");
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn failure_on_middle_resource_still_attempts_the_others() {
    let fixture = Fixture::start().await;
    fixture.set_reply(SERVICE_PATH, Reply::Status(503));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::Service);
    assert_api_failure(failure, 503, "ServiceUnavailable");
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn failure_on_last_resource_is_reported_after_all_attempts() {
    let fixture = Fixture::start().await;
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(500));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::Deployment);
    assert_api_failure(failure, 500, "InternalError");
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn multiple_api_failures_are_all_collected() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(500));
    fixture.set_reply(SERVICE_PATH, Reply::Status(503));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 2, "{outcome:#?}");
    assert_api_failure(
        failure(&outcome, OwnedResourceKind::HorizontalPodAutoscaler),
        500,
        "InternalError",
    );
    assert_api_failure(
        failure(&outcome, OwnedResourceKind::Service),
        503,
        "ServiceUnavailable",
    );
    assert_eq!(
        outcome.remaining_resources(),
        [
            "horizontalpodautoscaler/edge-ns/fn-echo".to_string(),
            "service/edge-ns/fn-echo".to_string(),
        ]
    );
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn all_api_failures_are_collected_without_short_circuit() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(500));
    fixture.set_reply(SERVICE_PATH, Reply::Status(500));
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(500));

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 3, "{outcome:#?}");
    for resource in [
        OwnedResourceKind::HorizontalPodAutoscaler,
        OwnedResourceKind::Service,
        OwnedResourceKind::Deployment,
    ] {
        assert_api_failure(failure(&outcome, resource), 500, "InternalError");
    }
    assert_eq!(outcome.remaining_resources().len(), 3);
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn transport_failure_is_preserved_and_other_deletes_still_run() {
    let fixture = Fixture::start().await;
    fixture.set_reply(SERVICE_PATH, Reply::Close);

    let outcome = manager(fixture.addr)
        .deprovision(FUNCTION)
        .await
        .expect_err("failed removal must be explicit");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::Service);
    assert_transport_failure(failure);
    // The server observed all three requests, so the transport failure did not
    // stop the remaining deletes.
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn read_timeout_is_bounded_and_other_deletes_still_run() {
    let fixture = Fixture::start().await;
    fixture.set_reply(SERVICE_PATH, Reply::Hold);
    let manager =
        KubernetesResourceManager::new(client(fixture.addr, Duration::from_millis(200)), NAMESPACE);

    let outcome = tokio::time::timeout(Duration::from_secs(5), manager.deprovision(FUNCTION))
        .await
        .expect("deprovision must be bounded by the configured read timeout")
        .expect_err("timeout must preserve an uncertain resource");

    assert_eq!(outcome.failures.len(), 1, "{outcome:#?}");
    let failure = failure(&outcome, OwnedResourceKind::Service);
    assert_transport_failure(failure);
    assert_exact_deletes(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn retry_after_partial_success_repeats_all_deletes_and_404_is_clean() {
    let fixture = Fixture::start().await;
    fixture.set_reply(HPA_PATH, Reply::Status(200));
    fixture.set_reply(SERVICE_PATH, Reply::Status(500));
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(200));
    let manager = manager(fixture.addr);

    let first = manager
        .deprovision(FUNCTION)
        .await
        .expect_err("first cleanup is partial");
    assert_eq!(first.failures.len(), 1, "{first:#?}");
    assert_api_failure(
        failure(&first, OwnedResourceKind::Service),
        500,
        "InternalError",
    );
    assert_exact_deletes(&fixture.requests());

    // Resources acknowledged by the first attempt now report 404; the failed
    // Service is retried and also reports 404. All three DELETEs repeat.
    fixture.set_reply(HPA_PATH, Reply::Status(404));
    fixture.set_reply(SERVICE_PATH, Reply::Status(404));
    fixture.set_reply(DEPLOYMENT_PATH, Reply::Status(404));

    manager
        .deprovision(FUNCTION)
        .await
        .expect("retry completes cleanup");
    let requests = fixture.requests();
    assert_eq!(requests.len(), 6, "{requests:#?}");
    assert_exact_deletes(&requests[..3]);
    assert_exact_deletes(&requests[3..]);
    fixture.shutdown().await;
}
