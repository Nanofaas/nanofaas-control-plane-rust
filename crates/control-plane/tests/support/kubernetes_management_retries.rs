//! Private Kubernetes management retry tests against actual loopback HTTP.
//!
//! Explicit `Config::new` only. Paused virtual time is used for exhaustion and
//! backoff checks where real TCP interaction remains deterministic; the D24
//! Retry-After runtime proof uses real time.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use k8s_openapi::jiff::Timestamp;
use kube::Config;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

use crate::kubernetes_client::{ManagementAttemptError, SharedTokenClient, management_fail_safe};
use crate::kubernetes_http_fixture::{Fixture, Reply};
use crate::deployment_result::ReplicaStatus;
use crate::kubernetes_resource_manager::KubernetesResourceManager;
use crate::kubernetes_retry::{
    backoff, is_retryable_transport, parse_retry_after_date, retry_after_duration, retry_delay,
    should_retry_status,
};

const NAMESPACE: &str = "probe";
const FUNCTION: &str = "probe";
const DEPLOYMENT_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-probe";
const SERVICE_PATH: &str = "/api/v1/namespaces/probe/services/fn-probe";
const POST_PATH: &str = "/apis/apps/v1/namespaces/probe/deployments";

static NEXT_TOKEN_FILE: AtomicU64 = AtomicU64::new(0);

// Synthetic, self-signed test material generated only for the local loopback
// TLS check. It is not a credential for any deployed service.
pub(crate) const TLS_TEST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIBWzCCAQKgAwIBAgIUcIQc67577+T9scd7pHwggPBYL0cwCgYIKoZIzj0EAwIw
HjEcMBoGA1UEAwwTbmFub2ZhYXMtbG9jYWwtdGVzdDAeFw0yNjAxMDEwMDAwMDBa
Fw0yODAxMDEwMDAwMDBaMB4xHDAaBgNVBAMME25hbm9mYWFzLWxvY2FsLXRlc3Qw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAQQ9Z71o3J3H4bAkwj0Z39oimuCY2Om
hgC+pEYELdoQi64WPJ+DVDnl2WqkFqDQbzILYcx78PaxoWWHWDgQqSYPox4wHDAa
BgNVHREEEzARhwR/AAABgglsb2NhbGhvc3QwCgYIKoZIzj0EAwIDRwAwRAIgFJPv
6BF/+V33cWxT8pOQpRIhwJ0s6CMPNiyUii1i3eICICJ8nKYzWtb/fZv9gwnIzcL1
ppDiXfTTdlt1QGkvL15w
-----END CERTIFICATE-----";
pub(crate) const TLS_TEST_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgxAdoj46K+7t3jCvb
XJmuyoXX3bQURtySe3moLyIZzAKhRANCAAQQ9Z71o3J3H4bAkwj0Z39oimuCY2Om
hgC+pEYELdoQi64WPJ+DVDnl2WqkFqDQbzILYcx78PaxoWWHWDgQqSYP
-----END PRIVATE KEY-----";

pub(crate) fn pem_der(pem: &str) -> Vec<u8> {
    let body: String = pem
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect();
    base64::engine::general_purpose::STANDARD
        .decode(body)
        .expect("PEM body")
}

pub(crate) async fn start_tls_server(
    accepted: Arc<AtomicUsize>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    start_tls_server_with_headers(accepted, None).await
}

/// Same loopback TLS server, optionally recording each complete request header
/// for Authorization checks.
pub(crate) async fn start_tls_server_with_headers(
    accepted: Arc<AtomicUsize>,
    headers: Option<Arc<Mutex<Vec<Vec<u8>>>>>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let certs = vec![CertificateDer::from(pem_der(TLS_TEST_CERT_PEM))];
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pem_der(TLS_TEST_KEY_PEM)));
    let config = tokio_rustls::rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .expect("synthetic TLS server config");
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind TLS server");
    let addr = listener.local_addr().expect("TLS server address");
    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            accepted.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut stream) = acceptor.accept(stream).await {
                let mut header = Vec::new();
                while !header.ends_with(b"\r\n\r\n") {
                    header.push(stream.read_u8().await.expect("TLS request header"));
                    assert!(header.len() < 8192, "bounded fixture request header");
                }
                if let Some(headers) = &headers {
                    headers
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(header.clone());
                }
                stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .await
                    .expect("TLS response");
                let _ = stream.shutdown().await;
            }
        }
    });
    (addr, handle)
}

struct TokenFile {
    path: PathBuf,
}

impl TokenFile {
    fn new(token: &str) -> Self {
        let id = NEXT_TOKEN_FILE.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-management-token-{}-{id}",
            std::process::id()
        ));
        std::fs::write(&path, token).expect("write synthetic token file");
        Self { path }
    }

    fn write(&self, token: &str) {
        std::fs::write(&self.path, token).expect("rewrite synthetic token file");
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TokenFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn base_config(addr: SocketAddr) -> Config {
    config_for(format!("http://{addr}"))
}

fn base_config_https(addr: SocketAddr) -> Config {
    config_for(format!("https://{addr}"))
}

fn config_for(url: String) -> Config {
    let mut config = Config::new(url.parse().expect("fixture URL"));
    config.default_namespace = NAMESPACE.to_string();
    // No native timeouts: virtual-time tests must not have competing timers.
    config.connect_timeout = None;
    config.read_timeout = None;
    config.write_timeout = None;
    config.default_retry = false;
    config.accept_invalid_certs = false;
    config
}

fn token_file_config(addr: SocketAddr, token_file: &TokenFile) -> Config {
    let mut config = base_config(addr);
    config.auth_info.token_file = Some(token_file.path().to_string_lossy().into_owned());
    config
}

fn management(config: Config) -> SharedTokenClient {
    SharedTokenClient::for_management(config).expect("explicit management client")
}

fn management_with_observer(config: Config, published: &Arc<Mutex<Vec<u64>>>) -> SharedTokenClient {
    let published = Arc::clone(published);
    let observer: Arc<dyn Fn(u64) + Send + Sync> = Arc::new(move |generation| {
        published
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(generation);
    });
    SharedTokenClient::for_management_with_observer(config, observer)
        .expect("explicit management client")
}

fn management_with_timeouts(
    config: Config,
    request_timeout: Duration,
    fail_safe: Duration,
) -> SharedTokenClient {
    SharedTokenClient::for_management_with_timeouts(config, request_timeout, fail_safe)
        .expect("explicit management client with short deadlines")
}

fn expect_header_timeout(error: &kube::Error) {
    match error {
        kube::Error::Service(error) => {
            let timeout = error
                .downcast_ref::<ManagementAttemptError>()
                .expect("typed management timeout");
            assert!(
                matches!(timeout, ManagementAttemptError::HeaderTimeout),
                "{timeout:?}"
            );
        }
        other => panic!("expected a typed header timeout, got {other:?}"),
    }
}

fn expect_action_fail_safe(error: &kube::Error) {
    match error {
        kube::Error::Service(error) => {
            let timeout = error
                .downcast_ref::<ManagementAttemptError>()
                .expect("typed management timeout");
            assert!(
                matches!(timeout, ManagementAttemptError::ActionFailSafe),
                "{timeout:?}"
            );
        }
        other => panic!("expected a typed action fail-safe, got {other:?}"),
    }
}

async fn wait_for_counter(counter: &AtomicUsize, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while counter.load(Ordering::SeqCst) != expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "counter did not reach {expected}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn deployment_json() -> Value {
    json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": "fn-probe",
            "namespace": "probe",
            "generation": 3
        },
        "spec": {
            "replicas": 4,
            "selector": {"matchLabels": {"function": "probe"}},
            "template": {
                "metadata": {"labels": {"function": "probe"}},
                "spec": {"containers": [{"name": "function", "image": "img"}]}
            }
        },
        "status": {"readyReplicas": 2, "observedGeneration": 3}
    })
}

fn service_json() -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": "fn-probe", "namespace": "probe"},
        "spec": {
            "clusterIP": "None",
            "ports": [{"port": 8080}],
            "selector": {"function": "probe"},
            "type": "ClusterIP"
        }
    })
}

fn get_request(path: &str) -> hyper::Request<Vec<u8>> {
    hyper::Request::get(path)
        .body(Vec::new())
        .expect("GET request")
}

fn post_request(path: &str, body: &[u8]) -> hyper::Request<Vec<u8>> {
    hyper::Request::post(path)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .body(body.to_vec())
        .expect("POST request")
}

fn expect_api_error(error: &kube::Error, code: u16) {
    match error {
        kube::Error::Api(status) => assert_eq!(status.code, code),
        other => panic!("expected API error {code}, got {other:?}"),
    }
}

#[tokio::test]
async fn post_500_429_and_closed_connection_replay_identical_bytes() {
    let body =
        br#"{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fn-probe"}}"#.to_vec();
    let first_replies = [
        Reply::Status(500),
        Reply::StatusWithHeaders(429, vec![("Retry-After".to_string(), "0".to_string())]),
        Reply::Close,
    ];

    for first_reply in first_replies {
        let fixture = Fixture::start().await;
        fixture.push("POST", POST_PATH, first_reply);
        fixture.push("POST", POST_PATH, Reply::Json(200, json!({"ok": true})));
        let client = management(base_config(fixture.addr));

        tokio::time::pause();
        let text = client
            .client()
            .request_text(post_request(POST_PATH, &body))
            .await
            .expect("POST is replayed");
        tokio::time::resume();

        assert_eq!(text, r#"{"ok":true}"#);
        let requests = fixture.requests();
        assert_eq!(requests.len(), 2, "{requests:#?}");
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[1].method, "POST");
        assert_eq!(requests[0].body, body);
        assert_eq!(requests[1].body, body);
        assert_eq!(
            requests[0].content_type.as_deref(),
            Some("application/json")
        );
        assert_eq!(
            requests[1].content_type.as_deref(),
            Some("application/json")
        );
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn all_5xx_statuses_are_retried() {
    for code in [500, 502, 503, 599] {
        let fixture = Fixture::start().await;
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(code));
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
        let client = management(base_config(fixture.addr));

        tokio::time::pause();
        let text = client
            .client()
            .request_text(get_request(DEPLOYMENT_PATH))
            .await
            .expect("5xx is retried");
        tokio::time::resume();

        assert!(text.contains("\"kind\":\"Deployment\""), "{text}");
        assert_eq!(fixture.requests().len(), 2, "status {code}");
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn forbidden_and_not_found_are_not_retried() {
    for code in [403, 404] {
        let fixture = Fixture::start().await;
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(code));
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
        let client = management(base_config(fixture.addr));

        let error = client
            .client()
            .request_text(get_request(DEPLOYMENT_PATH))
            .await
            .expect_err("non-retryable status");
        expect_api_error(&error, code);
        assert_eq!(fixture.requests().len(), 1, "status {code}");
        assert_eq!(client.generation(), 1);
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn management_disables_native_retry_and_exhausts_at_eleven_attempts() {
    let fixture = Fixture::start().await;
    // 503 is retried by kube's native policy, so a count of exactly 11 proves
    // the management constructor disabled it rather than multiplying it.
    for _ in 0..11 {
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(503));
    }
    let mut config = base_config(fixture.addr);
    config.default_retry = true;
    let client = management(config);

    tokio::time::pause();
    let error = client
        .client()
        .request_text(get_request(DEPLOYMENT_PATH))
        .await
        .expect_err("retries are exhausted");
    tokio::time::resume();

    expect_api_error(&error, 503);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 11, "{requests:#?}");
    let expected =
        [100u64, 200, 400, 800, 1600, 3200, 3200, 3200, 3200, 3200].map(Duration::from_millis);
    let gaps: Vec<Duration> = requests
        .windows(2)
        .map(|pair| pair[1].received_at - pair[0].received_at)
        .collect();
    assert_eq!(gaps.len(), expected.len());
    for (gap, expected) in gaps.iter().zip(expected) {
        // Paused tokio time has 1 ms timer granularity; allow that measurement
        // overhead while rejecting any different backoff value.
        assert!(
            *gap >= expected && *gap <= expected + Duration::from_millis(2),
            "backoff gap {gap:?} vs expected {expected:?}"
        );
    }
    assert_eq!(client.generation(), 1);
    fixture.shutdown().await;
}

#[test]
fn backoff_sequence_is_capped() {
    let expected = [100, 200, 400, 800, 1600, 3200, 3200, 3200, 3200, 3200, 3200];
    for (index, millis) in expected.iter().enumerate() {
        assert_eq!(
            backoff(index as u32),
            Duration::from_millis(*millis),
            "index {index}"
        );
    }
}

#[test]
fn retry_after_numeric_values_match_java_int_semantics() {
    let now = "2049-01-01T00:00:00Z"
        .parse::<Timestamp>()
        .expect("fixed clock");
    // Fabric8's helper returns a negative millisecond value for a negative
    // int. The policy applies max(backoff, value), so representing it as zero
    // is equivalent.
    let cases = [
        ("5", 5_000u64),
        ("+5", 5_000),
        ("-5", 0),
        ("0005", 5_000),
        ("0", 0),
        ("2147483647", 2_147_483_647_000),
        ("-2147483648", 0),
        ("2147483648", 0),
        ("-2147483649", 0),
        (" 5", 0),
        ("5 ", 0),
        ("5.0", 0),
        ("", 0),
        ("bad", 0),
    ];
    for (value, expected) in cases {
        assert_eq!(
            retry_after_duration(Some(value), now),
            Duration::from_millis(expected),
            "{value}"
        );
    }
}

#[test]
fn non_ascii_numeric_header_is_outside_the_http_wire_boundary() {
    // Fabric8's helper accepts Arabic-Indic digits through Java's
    // Character.digit. hyper's HeaderValue::to_str rejects non-ASCII header
    // bytes, so the policy never receives this form on the wire; the ASCII
    // parser returns zero. This is a documented boundary, not a calendar
    // rewrite.
    let now = "2049-01-01T00:00:00Z"
        .parse::<Timestamp>()
        .expect("fixed clock");
    assert_eq!(retry_after_duration(Some("٥"), now), Duration::ZERO);
}

#[test]
fn retry_after_dates_match_all_fabric8_observations() {
    let now = "2049-01-01T00:00:00Z"
        .parse::<Timestamp>()
        .expect("fixed clock");
    let date_cases: &[(&str, i64)] = &[
        ("Sat, 1 Jan 2050 00:00:00 GMT", 2_524_608_000_000),
        ("Sat, 01 Jan 2050 00:00:00 GMT", 2_524_608_000_000),
        ("1 Jan 2050 00:00:00 GMT", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 00:00 GMT", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 00:00:00 +0000", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 00:00:00 +0100", 2_524_604_400_000),
        ("sat, 1 jan 2050 00:00:00 gmt", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 0:00:00 GMT", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 00:0:00 GMT", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 00:00:0 GMT", 2_524_608_000_000),
        ("Sat, 001 Jan 2050 00:00:00 GMT", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 00:00:00 +00", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 00:00:00 -0000", 2_524_608_000_000),
        ("Sat, 1 Jan 2050 24:00:00 GMT", 2_524_694_400_000),
        ("29 Feb 2051 00:00:00 GMT", 2_561_155_200_000),
        ("Sat, 1 Jan 050 00:00:00 GMT", -60_589_296_000_000),
    ];
    for (header, expected) in date_cases {
        let parsed = parse_retry_after_date(header).unwrap_or_else(|| panic!("rejected: {header}"));
        assert_eq!(parsed.as_millisecond(), *expected, "{header}");
    }

    let rejected = [
        "Sat, 1 Jan 2050 00:00:00 UT",
        "Sat, 1 Jan 2050 00:00:00 UTC",
        "Sun, 1 Jan 2050 00:00:00 GMT",
        "Saturday, 01-Jan-50 00:00:00 GMT",
        "Sat Jan  1 00:00:00 2050",
        "Sat,  1 Jan 2050 00:00:00 GMT",
        "Sat, 1 January 2050 00:00:00 GMT",
        "Sat, 1 Jan 2050 00:00:00 +00:00",
        "Sat, 1 Jan 2050 00:00:60 GMT",
        "Sat, 1 Jan 2050 00:00:00 GMT ",
        " Sat, 1 Jan 2050 00:00:00 GMT",
        "Sat, 1 Jan 2050 00:00:00 +1801",
        "Sat, 1 Jan 2050 00:00:00 +1900",
    ];
    for header in rejected {
        assert_eq!(parse_retry_after_date(header), None, "{header}");
        assert_eq!(
            retry_after_duration(Some(header), now),
            Duration::ZERO,
            "{header}"
        );
    }
}

#[test]
fn retry_after_date_subtracts_the_current_clock() {
    let now = "2050-01-01T00:00:00Z"
        .parse::<Timestamp>()
        .expect("fixed clock");
    assert_eq!(
        retry_after_duration(Some("Sat, 1 Jan 2050 00:00:05 GMT"), now),
        Duration::from_secs(5)
    );
    assert_eq!(
        retry_after_duration(Some("Sat, 1 Jan 2050 00:00:00 GMT"), now),
        Duration::ZERO
    );
    assert_eq!(
        retry_after_duration(Some("Sat, 1 Jan 2050 00:00:00 GMT"), now),
        Duration::ZERO
    );
    let past = "2050-01-01T00:00:01Z"
        .parse::<Timestamp>()
        .expect("fixed clock");
    assert_eq!(
        retry_after_duration(Some("Sat, 1 Jan 2050 00:00:00 GMT"), past),
        Duration::ZERO
    );
}

#[test]
fn retry_delay_uses_the_maximum() {
    let now = "2049-01-01T00:00:00Z"
        .parse::<Timestamp>()
        .expect("fixed clock");
    assert_eq!(
        retry_delay(Duration::from_millis(100), Some("5"), now),
        Duration::from_secs(5)
    );
    assert_eq!(
        retry_delay(Duration::from_millis(100), Some("invalid"), now),
        Duration::from_millis(100)
    );
    assert_eq!(
        retry_delay(
            Duration::from_millis(100),
            Some("Sat, 1 Jan 2000 00:00:00 GMT"),
            now
        ),
        Duration::from_millis(100)
    );
    assert_eq!(
        retry_delay(Duration::from_millis(3200), Some("1"), now),
        Duration::from_millis(3200)
    );
}

#[test]
fn should_retry_status_classification() {
    for code in [429, 500, 501, 502, 503, 599] {
        assert!(
            should_retry_status(hyper::StatusCode::from_u16(code).expect("status")),
            "{code}"
        );
    }
    for code in [200, 401, 403, 404, 409, 422] {
        assert!(
            !should_retry_status(hyper::StatusCode::from_u16(code).expect("status")),
            "{code}"
        );
    }
}

#[test]
fn typed_transport_classification() {
    assert!(is_retryable_transport(&kube::Error::Service(Box::new(
        std::io::Error::other("connection reset")
    ))));
    assert!(!is_retryable_transport(&kube::Error::Service(Box::new(
        std::io::Error::other(tokio_rustls::rustls::Error::InvalidCertificate(
            tokio_rustls::rustls::CertificateError::UnknownIssuer
        ))
    ))));
    assert!(!is_retryable_transport(&kube::Error::Service(Box::new(
        kube::client::AuthError::UnrefreshableTokenResponse
    ))));
    assert!(!is_retryable_transport(&kube::Error::SerdeError(
        serde_json::from_str::<i32>("not-json").expect_err("serde error")
    )));
}

#[tokio::test]
async fn real_connection_failure_is_classified_as_transport_and_retried() {
    // Reserve a port, then release it so the connect attempt is refused by the
    // OS. This exercises the actual hyper-util error chain rather than a
    // synthesized kube::Error.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve port");
    let addr = listener.local_addr().expect("reserved address");
    drop(listener);

    let client = management(base_config(addr));
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let error = client
        .client()
        .request_text(get_request(DEPLOYMENT_PATH))
        .await
        .expect_err("connection refused exhausts retries");
    let elapsed = started.elapsed();
    tokio::time::resume();

    assert!(matches!(error, kube::Error::Service(_)), "{error:?}");
    // Initial attempt plus 10 retries: 100+200+400+800+1600+3200*5 ms, with
    // at most 1 ms of paused-timer granularity per sleep.
    assert!(
        elapsed >= Duration::from_millis(19_100) && elapsed <= Duration::from_millis(19_120),
        "{elapsed:?}"
    );
}

#[tokio::test]
async fn untrusted_tls_certificate_is_not_retried_and_valid_trust_succeeds() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let (addr, server) = start_tls_server(Arc::clone(&accepted)).await;
    let client = management(base_config_https(addr));
    let failure = tokio::time::timeout(
        Duration::from_secs(3),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await;
    let failed_attempts = accepted.load(Ordering::SeqCst);

    // Verify the same peer with an explicit synthetic trust anchor;
    // certificate verification remains enabled.
    let mut config = base_config_https(addr);
    config.root_cert = Some(vec![pem_der(TLS_TEST_CERT_PEM)]);
    let client = management(config);
    let success = tokio::time::timeout(
        Duration::from_secs(3),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await;
    let total_attempts = accepted.load(Ordering::SeqCst);
    server.abort();
    let stopped = server.await;

    assert!(
        stopped
            .expect_err("fixture aborted after both requests")
            .is_cancelled()
    );
    assert!(
        matches!(failure, Ok(Err(kube::Error::Service(_)))),
        "{failure:?}"
    );
    assert_eq!(
        failed_attempts, 1,
        "deterministic trust failure is not retried"
    );
    assert_eq!(
        success
            .expect("trusted request deadline")
            .expect("explicit trust anchor"),
        "{}"
    );
    assert_eq!(total_attempts, 2);
}

#[tokio::test]
async fn retry_after_one_second_is_respected_before_replay() {
    let fixture = Fixture::start().await;
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::StatusWithHeaders(429, vec![("Retry-After".to_string(), "1".to_string())]),
    );
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let client = management(base_config(fixture.addr));

    let text = client
        .client()
        .request_text(get_request(DEPLOYMENT_PATH))
        .await
        .expect("429 retry succeeds");
    assert!(text.contains("\"kind\":\"Deployment\""), "{text}");

    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    let gap = requests[1].received_at - requests[0].received_at;
    assert!(
        gap >= Duration::from_secs(1),
        "second request before Retry-After: {gap:?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn duplicate_retry_after_headers_use_the_first_value() {
    let fixture = Fixture::start().await;
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::StatusWithHeaders(
            429,
            vec![
                ("Retry-After".to_string(), "1".to_string()),
                ("Retry-After".to_string(), "10".to_string()),
            ],
        ),
    );
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let client = management(base_config(fixture.addr));

    tokio::time::pause();
    let text = client
        .client()
        .request_text(get_request(DEPLOYMENT_PATH))
        .await
        .expect("429 retry succeeds");
    tokio::time::resume();

    assert!(text.contains("\"kind\":\"Deployment\""), "{text}");
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    let gap = requests[1].received_at - requests[0].received_at;
    assert!(gap >= Duration::from_secs(1), "{gap:?}");
    assert!(
        gap < Duration::from_secs(2),
        "the second Retry-After must not be used: {gap:?}"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn cancellation_during_retry_after_wait_prevents_next_send() {
    let fixture = Fixture::start().await;
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::StatusWithHeaders(429, vec![("Retry-After".to_string(), "1".to_string())]),
    );
    fixture.set_method_reply("GET", SERVICE_PATH, Reply::Json(200, service_json()));
    let client = management(base_config(fixture.addr));

    let cancelled = tokio::time::timeout(
        Duration::from_millis(100),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await;
    assert!(cancelled.is_err(), "Retry-After wait is cancelled");

    // Wait beyond the original 1 s Retry-After deadline while the fixture stays
    // alive: a detached timer would have sent the replay by now.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(fixture.requests().len(), 1, "no retry after cancellation");

    let second = tokio::time::timeout(
        Duration::from_secs(2),
        client.client().request_text(get_request(SERVICE_PATH)),
    )
    .await
    .expect("second call is not blocked")
    .expect("second call succeeds");
    assert!(second.contains("\"kind\":\"Service\""), "{second}");
    assert_eq!(fixture.requests().len(), 2);
    fixture.shutdown().await;
}

#[tokio::test]
async fn noncloneable_body_is_not_retried() {
    let fixture = Fixture::start().await;
    let payload = json!({"synthetic": "streamed-body"});
    let bytes = payload.to_string().into_bytes();
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, payload));
    fixture.push("POST", POST_PATH, Reply::Status(500));
    let client = management(base_config(fixture.addr));

    let response = client
        .client()
        .send(
            hyper::Request::get(DEPLOYMENT_PATH)
                .body(kube::client::Body::empty())
                .expect("GET"),
        )
        .await
        .expect("source response");
    assert!(
        response.body().try_clone().is_none(),
        "exercise nonreplayable body"
    );
    let response = client
        .client()
        .send(
            hyper::Request::post(POST_PATH)
                .header(hyper::header::CONTENT_LENGTH, bytes.len())
                .body(response.into_body())
                .expect("POST"),
        )
        .await
        .expect("POST response");
    assert_eq!(response.status(), hyper::StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        fixture.requests().len(),
        2,
        "GET source body then one POST, no retry"
    );
    assert_eq!(fixture.requests()[1].body, bytes);
    fixture.shutdown().await;

    // Token-file 401 with a noncloneable body: no refresh replay either.
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let payload = json!({"synthetic": "streamed-body"});
    let bytes = payload.to_string().into_bytes();
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, payload));
    fixture.push("POST", POST_PATH, Reply::Status(401));
    let client = management(token_file_config(fixture.addr, &token_file));

    let response = client
        .client()
        .send(
            hyper::Request::get(DEPLOYMENT_PATH)
                .body(kube::client::Body::empty())
                .expect("GET"),
        )
        .await
        .expect("source response");
    assert!(response.body().try_clone().is_none());
    let response = client
        .client()
        .send(
            hyper::Request::post(POST_PATH)
                .header(hyper::header::CONTENT_LENGTH, bytes.len())
                .body(response.into_body())
                .expect("POST"),
        )
        .await
        .expect("POST response");
    assert_eq!(response.status(), hyper::StatusCode::UNAUTHORIZED);
    assert_eq!(client.generation(), 1, "no refresh/replay");
    assert_eq!(fixture.requests().len(), 2);
    assert_eq!(fixture.requests()[1].body, bytes);
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_second_401_stops_after_one_refresh() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(401));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = management_with_observer(token_file_config(fixture.addr, &token_file), &published);

    let error = client
        .client()
        .request_text(get_request(DEPLOYMENT_PATH))
        .await
        .expect_err("a second 401 ends the attempt");
    expect_api_error(&error, 401);
    assert_eq!(fixture.requests().len(), 2, "original plus one replay");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_retry_shares_token_refresh_generation() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    // Two one-shot authorization replies: the stale token gets 401, the
    // refreshed replay gets 500, and the management retry then gets 200.
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted: Arc::clone(&accepted),
            authorized: Box::new(Reply::Status(500)),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted: Arc::clone(&accepted),
            authorized: Box::new(Reply::Status(500)),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let published = Arc::new(Mutex::new(Vec::new()));
    let client = management_with_observer(token_file_config(fixture.addr, &token_file), &published);
    token_file.write("token2");

    tokio::time::pause();
    let text = client
        .client()
        .request_text(get_request(DEPLOYMENT_PATH))
        .await
        .expect("refresh then management retry");
    tokio::time::resume();

    assert!(text.contains("\"kind\":\"Deployment\""), "{text}");
    assert_eq!(client.generation(), 2);
    assert_eq!(*published.lock().unwrap(), vec![2]);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token2"));
    assert_eq!(requests[2].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn resource_manager_operation_uses_management_facade() {
    let fixture = Fixture::start().await;
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Status(500));
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let client = management(base_config(fixture.addr));
    let manager = KubernetesResourceManager::new(client.client(), NAMESPACE);

    tokio::time::pause();
    let status = manager
        .replica_status(FUNCTION)
        .await
        .expect("manager operation retries");
    tokio::time::resume();

    assert_eq!(
        status,
        ReplicaStatus {
            desired_replicas: 4,
            ready_replicas: 2,
        }
    );
    assert_eq!(fixture.requests().len(), 2);
    fixture.shutdown().await;
}

#[test]
fn root_retry_after_rejects_days_outside_java_field_range() {
    // Original Fabric8 observations: tools/java-oracles/k8s-retry-after-parser.
    for value in [
        "32 Jan 2050 00:00:00 GMT",
        "99 Feb 2051 00:00:00 GMT",
        "0 Jan 2050 00:00:00 GMT",
    ] {
        assert_eq!(parse_retry_after_date(value), None, "{value}");
    }
    let expected: Timestamp = "2050-04-30T00:00:00Z".parse().unwrap();
    assert_eq!(
        parse_retry_after_date("31 Apr 2050 00:00:00 GMT"),
        Some(expected)
    );
}

#[test]
fn root_retry_after_short_offset_respects_eighteen_hour_limit() {
    for value in [
        "Sat, 1 Jan 2050 00:00:00 +19",
        "Sat, 1 Jan 2050 00:00:00 -19",
    ] {
        assert_eq!(parse_retry_after_date(value), None, "{value}");
    }
    assert_eq!(
        parse_retry_after_date("Sat, 1 Jan 2050 00:00:00 +18")
            .unwrap()
            .as_millisecond(),
        2_524_543_200_000
    );
    assert_eq!(
        parse_retry_after_date("Sat, 1 Jan 2050 00:00:00 -18")
            .unwrap()
            .as_millisecond(),
        2_524_672_800_000
    );
}

async fn root_post_retries_wire_failure(reply: Reply) {
    let fixture = Fixture::start().await;
    fixture.push("POST", POST_PATH, reply);
    fixture.push("POST", POST_PATH, Reply::Json(201, deployment_json()));
    let client = management(base_config(fixture.addr));
    let bytes = br#"{"metadata":{"name":"fn-probe"}}"#;
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        client.client().request_text(post_request(POST_PATH, bytes)),
    )
    .await;
    let requests = fixture.requests();
    fixture.shutdown().await;
    result
        .expect("bounded retry completes")
        .expect("original Java repeats this transport failure");
    assert_eq!(requests.len(), 2, "{requests:#?}");
    for request in requests {
        assert_eq!(request.method, "POST");
        assert_eq!(request.body, bytes);
    }
}

#[tokio::test]
async fn root_post_retries_malformed_http_response() {
    root_post_retries_wire_failure(Reply::MalformedResponse).await;
}

#[tokio::test]
async fn root_post_retries_tcp_reset() {
    root_post_retries_wire_failure(Reply::Reset).await;
}

#[test]
fn root_status_retry_matches_java_greater_than_or_equal_500() {
    // Fabric8 StandardHttpClient.shouldRetry uses code >= 500, including
    // nonstandard but parseable status codes rather than only 500..599.
    for code in [500, 599, 600, 999] {
        assert!(should_retry_status(
            hyper::StatusCode::from_u16(code).unwrap()
        ));
    }
}

async fn root_post_body_failure(reply: Reply) -> kube::Error {
    // Original Java proof: tools/java-oracles/k8s-response-body-boundary/.
    // A second successful response makes an accidental retry observable as
    // both a false success and an extra POST, without a timing assertion.
    let fixture = Fixture::start().await;
    fixture.push("POST", POST_PATH, reply);
    fixture.push("POST", POST_PATH, Reply::Json(201, deployment_json()));
    let client = management(base_config(fixture.addr));
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        client
            .client()
            .request::<k8s_openapi::api::apps::v1::Deployment>(post_request(
                POST_PATH,
                br#"{"metadata":{"name":"fn-probe"}}"#,
            )),
    )
    .await;
    let requests = fixture.requests();
    fixture.shutdown().await;
    assert_eq!(
        requests.len(),
        1,
        "body reading and decoding happen outside send retries"
    );
    result
        .expect("bounded body read")
        .expect_err("failed response body")
}

#[tokio::test]
async fn root_success_status_with_invalid_resource_body_is_not_retried() {
    let error = root_post_body_failure(Reply::Json(201, json!([]))).await;
    assert!(matches!(error, kube::Error::SerdeError(_)), "{error:?}");
}

#[tokio::test]
async fn root_success_status_with_truncated_body_is_not_retried() {
    let error = root_post_body_failure(Reply::TruncatedCreatedBody).await;
    assert!(matches!(error, kube::Error::Service(_)), "{error:?}");
}

#[test]
fn management_fail_safe_matches_fabric8_formula() {
    assert_eq!(
        management_fail_safe(Duration::from_millis(200)),
        Duration::from_millis(400)
    );
    assert_eq!(
        management_fail_safe(Duration::from_secs(1)),
        Duration::from_secs(2)
    );
    assert_eq!(
        management_fail_safe(Duration::from_secs(5)),
        Duration::from_secs(10)
    );
    assert_eq!(
        management_fail_safe(Duration::from_secs(6)),
        Duration::from_secs(11)
    );
    assert_eq!(
        management_fail_safe(Duration::from_secs(10)),
        Duration::from_secs(15)
    );
}

#[tokio::test]
async fn management_header_timeout_retries_and_succeeds() {
    // Original Java k8s-request-timeout case 4: first headers delayed beyond
    // the request timeout, retry headers immediate, two requests.
    let fixture = Fixture::start().await;
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Hold);
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_millis(200),
        Duration::from_millis(400),
    );

    let text = tokio::time::timeout(
        Duration::from_secs(3),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await
    .expect("bounded retry")
    .expect("header timeout is retried");
    assert!(text.contains("\"kind\":\"Deployment\""), "{text}");
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    assert!(requests[0].received_at <= requests[1].received_at);
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_header_timeout_does_not_cover_response_body() {
    // Original Java k8s-request-timeout case 3: headers are immediate and the
    // body remainder is slower than the request timeout; one request succeeds.
    let fixture = Fixture::start().await;
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::DelayedJson {
            code: 200,
            value: deployment_json(),
            delay: Duration::from_millis(800),
        },
    );
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_millis(200),
        Duration::from_millis(400),
    );

    let text = tokio::time::timeout(
        Duration::from_secs(3),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await
    .expect("body read is outside the send deadline")
    .expect("slow body succeeds");
    assert!(text.contains("\"kind\":\"Deployment\""), "{text}");
    assert_eq!(fixture.requests().len(), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_header_timeout_retry_replays_identical_post_bytes() {
    let fixture = Fixture::start().await;
    let bytes = br#"{"metadata":{"name":"fn-probe"}}"#;
    fixture.push("POST", POST_PATH, Reply::Hold);
    fixture.push("POST", POST_PATH, Reply::Json(201, deployment_json()));
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_millis(200),
        Duration::from_millis(400),
    );

    let text = tokio::time::timeout(
        Duration::from_secs(3),
        client.client().request_text(post_request(POST_PATH, bytes)),
    )
    .await
    .expect("bounded retry")
    .expect("POST header timeout is retried");
    assert!(text.contains("\"kind\":\"Deployment\""), "{text}");
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2, "{requests:#?}");
    for request in requests {
        assert_eq!(request.method, "POST");
        assert_eq!(request.body, bytes);
        assert_eq!(request.content_type.as_deref(), Some("application/json"));
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_header_timeouts_have_no_overall_loop_deadline() {
    // Two retryable header timeouts plus backoff exceed one action fail-safe,
    // but the retry loop itself has no deadline; the third attempt succeeds.
    let fixture = Fixture::start().await;
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Hold);
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Hold);
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_millis(100),
        Duration::from_millis(200),
    );

    let started = tokio::time::Instant::now();
    let text = tokio::time::timeout(
        Duration::from_secs(3),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await
    .expect("no overall retry-loop deadline")
    .expect("third attempt succeeds");
    let elapsed = started.elapsed();
    assert!(text.contains("\"kind\":\"Deployment\""), "{text}");
    assert!(
        elapsed > Duration::from_millis(400),
        "two action fail-safes were exceeded: {elapsed:?}"
    );
    assert_eq!(fixture.requests().len(), 3);
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_header_timeouts_exhaust_at_eleven_attempts() {
    let fixture = Fixture::start().await;
    for _ in 0..11 {
        fixture.push("GET", DEPLOYMENT_PATH, Reply::Hold);
    }
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_millis(200),
        Duration::from_millis(400),
    );

    tokio::time::pause();
    let error = tokio::time::timeout(
        Duration::from_secs(30),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await
    .expect("bounded retry exhaustion")
    .expect_err("header timeouts exhaust the bounded policy");
    tokio::time::resume();

    expect_header_timeout(&error);
    assert_eq!(fixture.requests().len(), 11);
    assert_eq!(client.generation(), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_header_timeout_after_401_replay_is_retried() {
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    let accepted = Arc::new(Mutex::new("Bearer token2".to_string()));
    // Request 1: stale token -> 401. Replay: refreshed token -> headers held
    // beyond the request timeout. Management retry 3: refreshed token -> 200.
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted: Arc::clone(&accepted),
            authorized: Box::new(Reply::Status(500)),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted: Arc::clone(&accepted),
            authorized: Box::new(Reply::Hold),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted,
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Status(401)),
        },
    );
    let client = management_with_timeouts(
        token_file_config(fixture.addr, &token_file),
        Duration::from_millis(200),
        Duration::from_millis(400),
    );
    token_file.write("token2");

    let text = tokio::time::timeout(
        Duration::from_secs(3),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await
    .expect("bounded retry")
    .expect("header timeout after 401 replay is retried");
    assert!(text.contains("\"kind\":\"Deployment\""), "{text}");
    assert_eq!(client.generation(), 2);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 3, "{requests:#?}");
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token2"));
    assert_eq!(requests[2].authorization.as_deref(), Some("Bearer token2"));
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_action_fail_safe_is_terminal_across_401_replay() {
    // Original Java k8s-action-timeout shape: each of the first 401 headers
    // and the replay headers arrives below the 6 s per-send deadline, but their
    // sum exceeds the 11 s action fail-safe. The fail-safe covers the whole
    // 401 refresh/replay action and is terminal.
    let fixture = Fixture::start().await;
    let token_file = TokenFile::new("token1");
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::DelayedResponse {
            code: 401,
            value: json!({"kind":"Status","status":"Failure","code":401}),
            delay: Duration::from_millis(5_600),
        },
    );
    fixture.push(
        "GET",
        DEPLOYMENT_PATH,
        Reply::DelayedResponse {
            code: 200,
            value: deployment_json(),
            delay: Duration::from_millis(5_600),
        },
    );
    let client = management_with_timeouts(
        token_file_config(fixture.addr, &token_file),
        Duration::from_secs(6),
        Duration::from_secs(11),
    );
    token_file.write("token2");

    tokio::time::pause();
    let error = tokio::time::timeout(
        Duration::from_secs(20),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await
    .expect("fail-safe is bounded")
    .expect_err("action fail-safe is terminal");
    tokio::time::resume();

    expect_action_fail_safe(&error);
    assert_eq!(client.generation(), 2, "refresh occurred inside the action");
    let requests = fixture.requests();
    assert_eq!(
        requests.len(),
        2,
        "original 401 plus one replay, no management retry"
    );
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer token1"));
    assert_eq!(requests[1].authorization.as_deref(), Some("Bearer token2"));

    // The terminal fail-safe must not schedule a later attempt.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fixture.requests().len(), 2);
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_watch_bypasses_new_deadlines_but_keeps_status_retries() {
    let fixture = Fixture::start().await;
    let counter = Arc::new(AtomicUsize::new(0));
    let watch_target =
        "/apis/discovery.k8s.io/v1/namespaces/probe/endpointslices?watch=true&resourceVersion=1";
    fixture.push_contains("GET", "watch=true", Reply::Status(503));
    fixture.push_contains(
        "GET",
        "watch=true",
        Reply::Watch {
            events: Vec::new(),
            hold: Some(Arc::clone(&counter)),
        },
    );
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_millis(50),
        Duration::from_millis(100),
    );

    let response = tokio::time::timeout(
        Duration::from_secs(2),
        client.client().send(
            hyper::Request::get(watch_target)
                .body(kube::client::Body::empty())
                .expect("watch request"),
        ),
    )
    .await
    .expect("watch headers are not deadline-bound")
    .expect("watch status retry succeeds");
    assert_eq!(response.status(), hyper::StatusCode::OK);
    assert_eq!(
        fixture.requests().len(),
        2,
        "watch keeps the existing 503 status retry policy"
    );

    let stream = response.into_body();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        counter.load(Ordering::SeqCst),
        0,
        "watch stream has no management deadline"
    );
    drop(stream);
    wait_for_counter(&counter, 1).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_watch_handshake_has_no_header_deadline() {
    let fixture = Fixture::start().await;
    let counter = Arc::new(AtomicUsize::new(0));
    let watch_target =
        "/apis/discovery.k8s.io/v1/namespaces/probe/endpointslices?watch=true&resourceVersion=1";
    fixture.push_contains(
        "GET",
        "watch=true",
        Reply::HoldWithCounter(Arc::clone(&counter)),
    );
    fixture.set_method_reply("GET", SERVICE_PATH, Reply::Json(200, service_json()));
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_millis(50),
        Duration::from_millis(100),
    );

    let pending = tokio::time::timeout(
        Duration::from_millis(150),
        client.client().send(
            hyper::Request::get(watch_target)
                .body(kube::client::Body::empty())
                .expect("watch request"),
        ),
    )
    .await;
    assert!(
        pending.is_err(),
        "watch handshake must not receive the management header deadline"
    );
    wait_for_counter(&counter, 1).await;
    assert_eq!(fixture.requests().len(), 1, "no retry after cancellation");

    let second = tokio::time::timeout(
        Duration::from_secs(2),
        client.client().request_text(get_request(SERVICE_PATH)),
    )
    .await
    .expect("client remains usable")
    .expect("second call succeeds");
    assert!(second.contains("\"kind\":\"Service\""), "{second}");
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_cancellation_during_header_wait_prevents_retry() {
    let fixture = Fixture::start().await;
    let counter = Arc::new(AtomicUsize::new(0));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::HoldWithCounter(Arc::clone(&counter)),
    );
    fixture.set_method_reply("GET", SERVICE_PATH, Reply::Json(200, service_json()));
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_secs(1),
        Duration::from_secs(2),
    );

    let cancelled = tokio::time::timeout(
        Duration::from_millis(50),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await;
    assert!(cancelled.is_err(), "header wait is cancelled");
    wait_for_counter(&counter, 1).await;
    // Stay alive beyond the 1 s header timer and the first 100 ms backoff so a
    // detached retry would be observable.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(
        fixture.requests().len(),
        1,
        "no retry after cancellation during header wait"
    );

    let second = tokio::time::timeout(
        Duration::from_secs(2),
        client.client().request_text(get_request(SERVICE_PATH)),
    )
    .await
    .expect("client remains usable")
    .expect("second call succeeds");
    assert!(second.contains("\"kind\":\"Service\""), "{second}");
    fixture.shutdown().await;
}

#[tokio::test]
async fn management_cancellation_during_timeout_backoff_prevents_retry() {
    let fixture = Fixture::start().await;
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Hold);
    fixture.push("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    fixture.set_method_reply("GET", SERVICE_PATH, Reply::Json(200, service_json()));
    let client = management_with_timeouts(
        base_config(fixture.addr),
        Duration::from_millis(50),
        Duration::from_millis(100),
    );

    let cancelled = tokio::time::timeout(
        Duration::from_millis(80),
        client.client().request_text(get_request(DEPLOYMENT_PATH)),
    )
    .await;
    assert!(cancelled.is_err(), "timeout backoff is cancelled");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        fixture.requests().len(),
        1,
        "no retry after cancellation during timeout backoff"
    );

    let second = tokio::time::timeout(
        Duration::from_secs(2),
        client.client().request_text(get_request(SERVICE_PATH)),
    )
    .await
    .expect("client remains usable")
    .expect("second call succeeds");
    assert!(second.contains("\"kind\":\"Service\""), "{second}");
    fixture.shutdown().await;
}

#[tokio::test]
async fn native_from_config_keeps_native_timeout_policy() {
    let fixture = Fixture::start().await;
    let counter = Arc::new(AtomicUsize::new(0));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::HoldWithCounter(Arc::clone(&counter)),
    );
    let client = SharedTokenClient::from_config(base_config(fixture.addr))
        .expect("native constructor without a token file");
    let request_client = client.client();

    let task = tokio::spawn(async move {
        request_client
            .request_text(get_request(DEPLOYMENT_PATH))
            .await
    });

    // Wait in real time, bounded, until the fixture has actually received the
    // request. Then pause time and advance beyond both the 10 s request and
    // 15 s action deadlines.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while fixture.requests().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "fixture did not observe the native request"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(fixture.requests().len(), 1);

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(20)).await;
    tokio::time::resume();
    // Allow the first 100 ms retry backoff and I/O to complete if a wrong
    // management timeout was applied.
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert!(
        !task.is_finished(),
        "native from_config has no added management deadline"
    );
    assert_eq!(fixture.requests().len(), 1, "no native retry or replay");
    assert_eq!(
        counter.load(Ordering::SeqCst),
        0,
        "the original connection is still open"
    );

    task.abort();
    let _ = task.await;
    wait_for_counter(&counter, 1).await;
    assert_eq!(fixture.requests().len(), 1);
    fixture.shutdown().await;
}
