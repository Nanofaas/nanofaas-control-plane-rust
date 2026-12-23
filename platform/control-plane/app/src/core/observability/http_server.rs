//! Inbound HTTP readings under the names Spring and Reactor Netty export.
//!
//! One exchange starts when Hyper delivers the request head and ends when the
//! response body is dropped, so a disconnected caller is recorded too.

use crate::config::MetricsExport;
use crate::prometheus::{labeled_header, labeled_sample, render_timer_series};
use crate::timer::{TimerState, wall_clock_millis};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{MatchedPath, Request};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Instant;
use tower::ServiceExt;

/// The matched route, carried from the router to the connection on the response.
#[derive(Clone)]
pub(crate) enum RouteTemplate {
    Matched(MatchedPath),
    Named(&'static str),
}

impl RouteTemplate {
    fn as_str(&self) -> &str {
        match self {
            Self::Matched(path) => match path.as_str() {
                "/actuator/health/liveness" | "/actuator/health/readiness" => {
                    "/actuator/health/{*path}"
                }
                // Java serves this document through its static resource handler.
                "/openapi.yaml" => "/**",
                other => other,
            },
            Self::Named(name) => name,
        }
    }
}

/// Router layer: publishes the matched template unless a handler named one.
pub(crate) async fn tag_route(request: Request, next: Next) -> Response {
    let matched = request.extensions().get::<MatchedPath>().cloned();
    let mut response = next.run(request).await;
    if response.extensions().get::<RouteTemplate>().is_none() {
        response
            .extensions_mut()
            .insert(matched.map_or(RouteTemplate::Named("/**"), RouteTemplate::Matched));
    }
    response
}

/// Series in first-seen order.
// ponytail: linear scan. Methods, statuses and route templates bound the length.
struct Series<K>(Vec<(K, TimerState)>);

impl<K> Series<K> {
    fn record(&mut self, same: impl Fn(&K) -> bool, key: impl FnOnce() -> K, value: u64, now: i64) {
        let index = match self.0.iter().position(|(known, _)| same(known)) {
            Some(index) => index,
            None => {
                self.0.push((key(), TimerState::new(now, false)));
                self.0.len() - 1
            }
        };
        self.0[index].1.record(value, now);
    }
}

type Answer = (&'static str, Option<StatusCode>);

struct Recorded {
    requests: Series<(Answer, String)>,
    responses: Series<Answer>,
    sent: Series<Answer>,
    received: Series<&'static str>,
    received_bytes: TimerState,
    sent_bytes: TimerState,
}

/// Without a reader for any of these, exchanges are served unmeasured.
const FAMILIES: [&str; 8] = [
    "http_server_requests_seconds",
    "reactor_netty_http_server_connections",
    "reactor_netty_http_server_connections_active",
    "reactor_netty_http_server_data_received_bytes",
    "reactor_netty_http_server_data_received_time_seconds",
    "reactor_netty_http_server_data_sent_bytes",
    "reactor_netty_http_server_data_sent_time_seconds",
    "reactor_netty_http_server_response_time_seconds",
];

pub(crate) struct HttpServerMetrics {
    recording: bool,
    recorded: Mutex<Recorded>,
    /// The API listener's bound address, set when it starts serving.
    api_address: std::sync::OnceLock<SocketAddr>,
    open: AtomicUsize,
    active: AtomicUsize,
}

impl HttpServerMetrics {
    pub(crate) fn new(export: &MetricsExport) -> Self {
        let now = wall_clock_millis();
        Self {
            recording: export.exposes_prometheus()
                && FAMILIES.iter().any(|family| export.allows(family)),
            recorded: Mutex::new(Recorded {
                requests: Series(Vec::new()),
                responses: Series(Vec::new()),
                sent: Series(Vec::new()),
                received: Series(Vec::new()),
                received_bytes: TimerState::new(now, false),
                sent_bytes: TimerState::new(now, false),
            }),
            api_address: std::sync::OnceLock::new(),
            open: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
        }
    }
}

/// One listener's view. Connection-level families cover the API listener only.
#[derive(Clone)]
pub(crate) struct Listener {
    metrics: Arc<HttpServerMetrics>,
    api: bool,
}

/// Counts one open API connection until dropped.
pub(crate) struct OpenConnection(Option<Arc<HttpServerMetrics>>);

impl Drop for OpenConnection {
    fn drop(&mut self) {
        if let Some(metrics) = &self.0 {
            metrics.open.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Listener {
    pub(crate) fn api(metrics: Arc<HttpServerMetrics>, address: Option<SocketAddr>) -> Self {
        if let Some(address) = address
            && metrics.recording
        {
            let _ = metrics.api_address.set(address);
        }
        Self { metrics, api: true }
    }

    pub(crate) fn management(metrics: Arc<HttpServerMetrics>) -> Self {
        Self {
            metrics,
            api: false,
        }
    }

    pub(crate) fn open(&self) -> OpenConnection {
        OpenConnection((self.api && self.metrics.recording).then(|| {
            self.metrics.open.fetch_add(1, Ordering::Relaxed);
            Arc::clone(&self.metrics)
        }))
    }

    pub(crate) async fn serve(self, router: Router, request: Request<Incoming>) -> Response {
        if !self.metrics.recording {
            return match router.oneshot(request.map(Body::new)).await {
                Ok(response) => response,
                Err(never) => match never {},
            };
        }
        let mut exchange = Exchange::begin(self, request.method());
        let received = Arc::clone(&exchange.received);
        let request = request.map(|inner| Body::new(ReceivedBody { inner, received }));
        let response = match router.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        exchange.head = Some((
            response.status(),
            response.extensions().get::<RouteTemplate>().cloned(),
            Instant::now(),
        ));
        response.map(|inner| Body::new(SentBody { inner, exchange }))
    }
}

struct Received {
    started: Instant,
    bytes: AtomicU64,
    /// Nanoseconds from the head to the last body frame; zero without a body.
    nanos: AtomicU64,
}

struct Exchange {
    listener: Listener,
    method: &'static str,
    received: Arc<Received>,
    head: Option<(StatusCode, Option<RouteTemplate>, Instant)>,
    sent_bytes: u64,
}

fn nanos_since(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

impl Exchange {
    fn begin(listener: Listener, method: &Method) -> Self {
        if listener.api {
            listener.metrics.active.fetch_add(1, Ordering::Relaxed);
        }
        Self {
            listener,
            // Callers can invent methods; a fixed set keeps the labels bounded.
            method: match *method {
                Method::GET => "GET",
                Method::HEAD => "HEAD",
                Method::POST => "POST",
                Method::PUT => "PUT",
                Method::PATCH => "PATCH",
                Method::DELETE => "DELETE",
                Method::OPTIONS => "OPTIONS",
                _ => "UNKNOWN",
            },
            received: Arc::new(Received {
                started: Instant::now(),
                bytes: AtomicU64::new(0),
                nanos: AtomicU64::new(0),
            }),
            head: None,
            sent_bytes: 0,
        }
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        let metrics = &self.listener.metrics;
        let total = nanos_since(self.received.started);
        let now = wall_clock_millis();
        let status = self.head.as_ref().map(|(status, ..)| *status);
        let uri = match &self.head {
            Some((StatusCode::METHOD_NOT_ALLOWED, ..)) | None => "UNKNOWN",
            Some((_, template, _)) => template.as_ref().map_or("UNKNOWN", RouteTemplate::as_str),
        };
        let answer = (self.method, status);
        let mut recorded = metrics
            .recorded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        recorded.requests.record(
            |(known, path)| *known == answer && path == uri,
            || (answer, uri.to_owned()),
            total,
            now,
        );
        if !self.listener.api {
            return;
        }
        metrics.active.fetch_sub(1, Ordering::Relaxed);
        let received = self.received.nanos.load(Ordering::Relaxed);
        recorded
            .received
            .record(|known| *known == self.method, || self.method, received, now);
        recorded
            .received_bytes
            .record(self.received.bytes.load(Ordering::Relaxed), now);
        if let Some((_, _, head)) = &self.head {
            recorded
                .responses
                .record(|known| *known == answer, || answer, total, now);
            recorded
                .sent
                .record(|known| *known == answer, || answer, nanos_since(*head), now);
            recorded.sent_bytes.record(self.sent_bytes, now);
        }
    }
}

struct ReceivedBody {
    inner: Incoming,
    received: Arc<Received>,
}

impl HttpBody for ReceivedBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(context));
        if let Some(Ok(frame)) = &frame
            && let Some(data) = frame.data_ref()
        {
            let received = &self.received;
            received
                .bytes
                .fetch_add(data.len() as u64, Ordering::Relaxed);
            received
                .nanos
                .store(nanos_since(received.started), Ordering::Relaxed);
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

struct SentBody {
    inner: Body,
    exchange: Exchange,
}

impl HttpBody for SentBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(context));
        if let Some(Ok(frame)) = &frame
            && let Some(data) = frame.data_ref()
        {
            self.exchange.sent_bytes += data.len() as u64;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

fn status_label(status: Option<StatusCode>) -> String {
    status.map_or_else(|| "UNKNOWN".into(), |status| status.as_u16().to_string())
}

fn outcome(status: Option<StatusCode>) -> &'static str {
    match status.map(|status| status.as_u16() / 100) {
        Some(1) => "INFORMATIONAL",
        Some(2) => "SUCCESS",
        Some(3) => "REDIRECTION",
        Some(4) => "CLIENT_ERROR",
        Some(5) => "SERVER_ERROR",
        _ => "UNKNOWN",
    }
}

fn header(output: &mut String, name: &str, help: &str) {
    labeled_header(output, name, help, "summary");
    output.push_str(&format!("# TYPE {name}_max gauge\n"));
}

impl HttpServerMetrics {
    pub(crate) fn render(&self, output: &mut String) {
        if let Some(address) = self.api_address.get() {
            let address = address.to_string();
            let labels = [("local_address", address.as_str()), ("uri", "http")];
            for (name, help, value) in [
                (
                    "reactor_netty_http_server_connections",
                    "Open inbound API connections.",
                    &self.open,
                ),
                (
                    "reactor_netty_http_server_connections_active",
                    "Inbound API connections processing a request.",
                    &self.active,
                ),
            ] {
                labeled_header(output, name, help, "gauge");
                labeled_sample(output, name, &labels, value.load(Ordering::Relaxed));
            }
        }
        let now = wall_clock_millis();
        let mut recorded = self
            .recorded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let recorded = &mut *recorded;
        if !recorded.requests.0.is_empty() {
            let name = "http_server_requests_seconds";
            header(
                output,
                name,
                "Inbound requests, from the head to the response end.",
            );
            for (((method, status), uri), timer) in &mut recorded.requests.0 {
                let status_text = status_label(*status);
                let labels = [
                    ("error", "none"),
                    ("exception", "none"),
                    ("method", *method),
                    ("outcome", outcome(*status)),
                    ("status", status_text.as_str()),
                    ("uri", uri.as_str()),
                ];
                render_timer_series(output, name, &labels, &timer.snapshot(now), false);
            }
        }
        if recorded.received.0.is_empty() {
            return;
        }
        for (name, help, timer) in [
            (
                "reactor_netty_http_server_data_received_bytes",
                "Request body bytes read per API request.",
                &mut recorded.received_bytes,
            ),
            (
                "reactor_netty_http_server_data_sent_bytes",
                "Response body bytes produced per API request.",
                &mut recorded.sent_bytes,
            ),
        ] {
            header(output, name, help);
            let labels = [("uri", "nanofaas")];
            let bytes = timer.snapshot(now);
            labeled_sample(output, &format!("{name}_count"), &labels, bytes.count);
            labeled_sample(output, &format!("{name}_sum"), &labels, bytes.sum_nanos);
            labeled_sample(output, &format!("{name}_max"), &labels, bytes.max_nanos);
        }
        let name = "reactor_netty_http_server_data_received_time_seconds";
        header(output, name, "Time to read the API request body.");
        for (method, timer) in &mut recorded.received.0 {
            let labels = [("method", *method), ("uri", "nanofaas")];
            render_timer_series(output, name, &labels, &timer.snapshot(now), false);
        }
        for (name, help, series) in [
            (
                "reactor_netty_http_server_data_sent_time_seconds",
                "Time from the API response head to its last body frame.",
                &mut recorded.sent,
            ),
            (
                "reactor_netty_http_server_response_time_seconds",
                "Time from the API request head to the response end.",
                &mut recorded.responses,
            ),
        ] {
            if series.0.is_empty() {
                continue;
            }
            header(output, name, help);
            for ((method, status), timer) in &mut series.0 {
                let status_text = status_label(*status);
                let labels = [
                    ("method", *method),
                    ("status", status_text.as_str()),
                    ("uri", "nanofaas"),
                ];
                render_timer_series(output, name, &labels, &timer.snapshot(now), false);
            }
        }
    }
}
