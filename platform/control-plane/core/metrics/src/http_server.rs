//! Inbound HTTP readings under the names Spring and Reactor Netty export.
//!
//! One exchange starts when Hyper delivers the request head and ends when the
//! response body is dropped, so a disconnected caller is recorded too.

use crate::prometheus::{Collecting, Exposition, MetricSource, Selection, collected};
use crate::timer::{TimerState, wall_clock_millis};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{MatchedPath, Request};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use nanofaas_core_api::metrics::{Family, Level};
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

/// When none of these is shown, exchanges are served unmeasured.
const FAMILIES: &[Family] = &[
    Family::summary(
        "http_server_requests_seconds",
        "Inbound requests, from the head to the response end.",
    )
    .meter("http.server.requests"),
    // The one meter whose name loses a segment on export.
    Family::gauge(
        "reactor_netty_http_server_connections",
        "Open inbound API connections.",
    )
    .meter("reactor.netty.http.server.connections.total"),
    Family::gauge(
        "reactor_netty_http_server_connections_active",
        "Inbound API connections processing a request.",
    )
    .meter("reactor.netty.http.server.connections.active"),
    Family::summary(
        "reactor_netty_http_server_data_received_bytes",
        "Request body bytes read per API request.",
    )
    .meter("reactor.netty.http.server.data.received")
    .level(Level::Advanced),
    Family::summary(
        "reactor_netty_http_server_data_received_time_seconds",
        "Time to read the API request body.",
    )
    .meter("reactor.netty.http.server.data.received.time")
    .level(Level::Advanced),
    Family::summary(
        "reactor_netty_http_server_data_sent_bytes",
        "Response body bytes produced per API request.",
    )
    .meter("reactor.netty.http.server.data.sent")
    .level(Level::Advanced),
    Family::summary(
        "reactor_netty_http_server_data_sent_time_seconds",
        "Time from the API response head to its last body frame.",
    )
    .meter("reactor.netty.http.server.data.sent.time")
    .level(Level::Advanced),
    Family::summary(
        "reactor_netty_http_server_response_time_seconds",
        "Time from the API request head to the response end.",
    )
    .meter("reactor.netty.http.server.response.time")
    .level(Level::Advanced),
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
    pub(crate) fn new(exposed: bool, selection: Selection<'_>) -> Self {
        let now = wall_clock_millis();
        Self {
            recording: FAMILIES
                .iter()
                .any(|family| exposed && selection.shows(family) || selection.keeps(family)),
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

impl MetricSource for HttpServerMetrics {
    fn families(&self) -> &'static [Family] {
        FAMILIES
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        if let Some(address) = self.api_address.get() {
            let address = address.to_string();
            let labels = [("local_address", address.as_str()), ("uri", "http")];
            let open = self.open.load(Ordering::Relaxed);
            let active = self.active.load(Ordering::Relaxed);
            out.sample("reactor_netty_http_server_connections", &labels, open);
            out.sample(
                "reactor_netty_http_server_connections_active",
                &labels,
                active,
            );
        }
        let now = wall_clock_millis();
        let mut recorded = self
            .recorded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let recorded = &mut *recorded;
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
            out.timer(
                "http_server_requests_seconds",
                &labels,
                &timer.snapshot(now),
            );
        }
        if recorded.received.0.is_empty() {
            return collected();
        }
        for (name, bytes) in [
            (
                "reactor_netty_http_server_data_received_bytes",
                recorded.received_bytes.snapshot(now),
            ),
            (
                "reactor_netty_http_server_data_sent_bytes",
                recorded.sent_bytes.snapshot(now),
            ),
        ] {
            let max = Some(u128::from(bytes.max_nanos));
            out.summary(
                name,
                &[("uri", "nanofaas")],
                bytes.count,
                bytes.sum_nanos,
                max,
            );
        }
        for (method, timer) in &mut recorded.received.0 {
            let name = "reactor_netty_http_server_data_received_time_seconds";
            let labels = [("method", *method), ("uri", "nanofaas")];
            out.timer(name, &labels, &timer.snapshot(now));
        }
        for (name, series) in [
            (
                "reactor_netty_http_server_data_sent_time_seconds",
                &mut recorded.sent,
            ),
            (
                "reactor_netty_http_server_response_time_seconds",
                &mut recorded.responses,
            ),
        ] {
            for ((method, status), timer) in &mut series.0 {
                let status_text = status_label(*status);
                let labels = [
                    ("method", *method),
                    ("status", status_text.as_str()),
                    ("uri", "nanofaas"),
                ];
                out.timer(name, &labels, &timer.snapshot(now));
            }
        }
        collected()
    }
}
