//! Bounded invocation admission, detached EXTERNAL dispatch, and outcome
//! retention for the experimental M1 slice.
//!
//! The caller's wait is independent from the execution it admitted: a waiter
//! timeout returns 408 without cancelling the detached dispatch, and the
//! admission permits and retained input bytes stay owned by that dispatch until
//! it finishes.

// Preserve the existing public path while capacity owns the admission kind.
pub use crate::capacity::InvocationKind;
use crate::capacity::{CapacityRegistry, CompletionObservation, DispatchLease, StartKind};
use crate::config::Config;
use crate::config::LogLevel;
#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
use crate::containerd_lifecycle::ContainerdAdmission;
use crate::generation::FunctionGeneration;
use crate::http_pool::{HttpPool, PoolConfig, PoolError, PoolPolicy};
use crate::idempotency::{AcquireResult, IdempotencyStore};
use crate::log_event::LogEvent;
use crate::registry::DispatchSpec;
use crate::retry::{RetryBackoff, RetryHint};
use crate::spring_number::{java_is_whitespace, spring_integer};
use crate::text_charset::{TextCharset, parse_content_type};
use crate::timer::{ActiveTiming, AttemptTiming, TerminalTiming, TimerOutcome, TimerPath};
use crate::utc_time::format_rfc3339;
use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use base64::Engine as _;
use http_body_util::BodyExt;
use hyper::Request;
use nanofaas_protocol::{
    ErrorInfo, ExecutionMode, ExecutionStatus, InvocationResponse, OutputValue,
};
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserializer, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
#[cfg(any(
    feature = "async-queue",
    feature = "sync-queue",
    feature = "k8s-deployment-provider"
))]
use std::sync::{OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
use tokio::sync::mpsc;
use tokio::sync::{Notify, oneshot};
use tokio::task::{JoinHandle, JoinSet};

/// Headers the control plane binds to dedicated parameters or that belong to
/// the caller's connection. They never reach the handler as application
/// headers.
const EXCLUDED_REQUEST_HEADERS: [&str; 13] = [
    "connection",
    "transfer-encoding",
    "keep-alive",
    "host",
    "content-length",
    "x-execution-id",
    "x-trace-id",
    "x-dispatch-attempt",
    "x-timeout-ms",
    "x-nanofaas-offload-hop",
    "idempotency-key",
    "traceparent",
    "tracestate",
];

/// `ResponseHeaderPolicy.ALLOWED_RESPONSE_HEADERS`, lowercase.
const ALLOWED_RESPONSE_HEADERS: [&str; 8] = [
    "content-type",
    "location",
    "cache-control",
    "etag",
    "content-disposition",
    "content-language",
    "retry-after",
    "vary",
];
pub(crate) const EXECUTION_NODE_HEADER: &str = "x-nanofaas-execution-node";

/// Conservative per-outcome retention accounting.
///
/// These are estimate weights, not allocator measurements or an RSS cap. The
/// budget bounds the retained structures the control plane owns: the
/// `RetainedOutcome` record, the map slot that holds it, the execution id (kept
/// once as the key and once in the order index), and the heap-backed payload
/// fields. The Rust record is larger than the Java compact 116-byte outcome,
/// and duplicating the id in the order index was previously unpriced.
const OUTCOME_MAP_SLOT_BYTES: usize = 64;
const OUTCOME_ORDER_SLOT_BYTES: usize = 16;
const OUTCOME_STRING_SLACK_BYTES: usize = 16;
const OUTCOME_ERROR_OVERHEAD_BYTES: usize = 32;
// A one-entry BTreeMap<String, String> allocates a 544-byte node on the
// pinned Rust 1.100.1 target, before string buffers. Price a full node with
// slack; a map-header-sized estimate would undercount compact outcomes.
const OUTCOME_HEADER_MAP_OVERHEAD_BYTES: usize = 1024;
const OUTCOME_HEADER_ENTRY_OVERHEAD_BYTES: usize = 48;
// The shared `Arc<TerminalAnswer>` allocation (strong/weak counters) plus the
// answer record itself. Payload, error, header and encoding buffers are priced
// separately. This allocation is shared by waiters and the store, not copied
// per replay.
const OUTCOME_ANSWER_ARC_BYTES: usize =
    std::mem::size_of::<TerminalAnswer>() + 2 * std::mem::size_of::<usize>();

/// One parsed `:invoke`/`:enqueue` body.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct IngressInvocation<'a> {
    #[serde(borrow)]
    pub input: Option<&'a RawValue>,
    pub metadata: Option<BTreeMap<String, Value>>,
    pub headers: Option<BTreeMap<String, Value>>,
}

/// The two Java `Map<String,String>` bindings carried by an invocation.
pub type StringMaps = (
    Option<BTreeMap<String, String>>,
    Option<BTreeMap<String, String>>,
);

/// A metadata/headers map held something other than a JSON string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapBindingError;

impl<'a> IngressInvocation<'a> {
    /// Converts the optional metadata/headers maps to the Java `Map<String,String>`
    /// shape. A non-object or non-string value is a binding failure.
    pub fn string_maps(&self) -> Result<StringMaps, MapBindingError> {
        Ok((
            string_map(self.metadata.as_ref())?,
            string_map(self.headers.as_ref())?,
        ))
    }
}

fn string_map(
    map: Option<&BTreeMap<String, Value>>,
) -> Result<Option<BTreeMap<String, String>>, MapBindingError> {
    let Some(map) = map else {
        return Ok(None);
    };
    let mut converted = BTreeMap::new();
    for (key, value) in map {
        let Some(value) = value.as_str() else {
            return Err(MapBindingError);
        };
        converted.insert(key.clone(), value.to_string());
    }
    Ok(Some(converted))
}

/// Validates the retained-input shape and returns the accounted bytes.
///
/// Mirrors `RetainedInputEstimator`: depth, container width, visited nodes and
/// then the byte ceiling, in that order. Structured JSON is retained as text,
/// so its price is the raw lexeme length plus the Java holder overhead.
pub fn validate_input(raw: &RawValue, config: &Config) -> Result<usize, &'static str> {
    let scan = ShapeScan {
        max_depth: config.retained_input_max_depth,
        depth_exceeded: Cell::new(false),
        malformed: Cell::new(false),
    };
    let shape = shape_of(raw.get(), 0, &scan);
    if scan.depth_exceeded.get() {
        return Err("depth_limit");
    }
    if scan.malformed.get() {
        return Err("unsupported_representation");
    }
    if shape.depth > config.retained_input_max_depth {
        return Err("depth_limit");
    }
    if shape.width > config.retained_input_max_entries {
        return Err("container_width_limit");
    }
    if shape.nodes > config.retained_input_max_nodes {
        return Err("node_limit");
    }
    let bytes = 64usize.saturating_add(raw.get().len());
    if bytes > config.retained_input_max_bytes {
        return Err("byte_limit");
    }
    Ok(bytes)
}

/// Java `RawJsonReader` counts every token: container start and end markers,
/// object keys, and scalar values. `width` is the widest container measured the
/// same way: its start marker plus its direct child tokens.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Shape {
    nodes: usize,
    depth: usize,
    width: usize,
}

/// Per-document scan state. Depth is reported through a flag so a too-deep
/// subtree can stop being descended without aborting the serde parse of its
/// still-bounded parent (which must consume its remaining entries).
struct ShapeScan {
    max_depth: usize,
    depth_exceeded: Cell<bool>,
    malformed: Cell<bool>,
}

/// Deserializes one raw JSON value (borrowed from the caller) and counts its
/// shape. The first byte decides whether it is a container: with
/// `arbitrary_precision` serde_json presents a number as a synthetic
/// `{"$serde_json::private::Number": "..."}` map, so only the raw lexeme can
/// tell that apart from a user object using that very key. Duplicate keys stay
/// visible because the map access yields every pair.
fn shape_of(text: &str, depth: usize, scan: &ShapeScan) -> Shape {
    let trimmed = text.trim_start_matches([' ', '\n', '\r', '\t']);
    match trimmed.as_bytes().first() {
        Some(b'{') | Some(b'[') => {
            if depth.saturating_add(1) > scan.max_depth {
                scan.depth_exceeded.set(true);
                return Shape::default();
            }
            ContainerSeed { depth, scan }
                .deserialize(&mut serde_json::Deserializer::from_str(trimmed))
                .unwrap_or_else(|_| {
                    scan.malformed.set(true);
                    Shape::default()
                })
        }
        Some(_) => Shape {
            nodes: 1,
            depth,
            width: 0,
        },
        None => {
            scan.malformed.set(true);
            Shape::default()
        }
    }
}

struct ContainerSeed<'a> {
    depth: usize,
    scan: &'a ShapeScan,
}

impl<'de> DeserializeSeed<'de> for ContainerSeed<'_> {
    type Value = Shape;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(ContainerVisitor {
            depth: self.depth,
            scan: self.scan,
        })
    }
}

struct ContainerVisitor<'a> {
    depth: usize,
    scan: &'a ShapeScan,
}

impl<'de> Visitor<'de> for ContainerVisitor<'_> {
    type Value = Shape;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON array or object")
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Shape, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut shape = Shape {
            nodes: 2,
            depth: self.depth.saturating_add(1),
            width: 1,
        };
        let mut members: usize = 0;
        while let Some(child) = sequence.next_element::<&RawValue>()? {
            let child_shape = shape_of(child.get(), self.depth.saturating_add(1), self.scan);
            shape.nodes = shape.nodes.saturating_add(child_shape.nodes);
            shape.depth = shape.depth.max(child_shape.depth);
            shape.width = shape.width.max(child_shape.width);
            members = members.saturating_add(1);
        }
        shape.width = shape.width.max(members.saturating_add(1));
        Ok(shape)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Shape, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut shape = Shape {
            nodes: 2,
            depth: self.depth.saturating_add(1),
            width: 1,
        };
        let mut members: usize = 0;
        while map.next_key::<IgnoredAny>()?.is_some() {
            shape.nodes = shape.nodes.saturating_add(1);
            let child = map.next_value::<&RawValue>()?;
            let child_shape = shape_of(child.get(), self.depth.saturating_add(1), self.scan);
            shape.nodes = shape.nodes.saturating_add(child_shape.nodes);
            shape.depth = shape.depth.max(child_shape.depth);
            shape.width = shape.width.max(child_shape.width);
            members = members.saturating_add(1);
        }
        shape.width = shape.width.max(members.saturating_mul(2).saturating_add(1));
        Ok(shape)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalState {
    Success,
    Error,
    Timeout,
}

impl TerminalState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::Timeout => "timeout",
        }
    }
}

#[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
#[derive(Debug, Clone)]
pub(crate) enum OffloadMetadata {
    ExecutionNode(Arc<str>),
    AdmissionRefusal(Arc<str>),
    GatewayFailure,
}

#[derive(Debug, Clone)]
pub struct TerminalAnswer {
    pub state: TerminalState,
    pub output: Option<OutputValue>,
    pub error: Option<ErrorInfo>,
    /// Java binds a callback's `statusCode` as `Integer`; only [200,599] is
    /// applied to the HTTP response, but every value is kept in the envelope.
    pub status_code: Option<i32>,
    pub headers: Option<BTreeMap<String, String>>,
    pub encoding: Option<String>,
    pub cold_start: bool,
    pub init_duration_ms: Option<i64>,
    /// Control-plane metadata kept separate from function response headers.
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    pub(crate) offload_metadata: Option<OffloadMetadata>,
    /// An unmarked 429/503 `Retry-After`, translated once at receipt. Callback
    /// and administrative answers never carry a hint.
    pub retry_hint: Option<RetryHint>,
}

impl TerminalAnswer {
    fn success() -> Self {
        Self {
            state: TerminalState::Success,
            output: None,
            error: None,
            status_code: None,
            headers: None,
            encoding: None,
            cold_start: false,
            init_duration_ms: None,
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: None,
            retry_hint: None,
        }
    }

    /// Canonical queue expiry: TIMEOUT with the source `QUEUE_TIMEOUT` error.
    /// The canonical GET retains both; a live sync waiter maps it to 429 and an
    /// archived keyed replay nulls the envelope fields.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn timeout(code: &str, message: String) -> Self {
        Self {
            state: TerminalState::Timeout,
            output: None,
            error: Some(ErrorInfo {
                code: Some(code.to_string()),
                message: Some(message),
            }),
            status_code: None,
            headers: None,
            encoding: None,
            cold_start: false,
            init_duration_ms: None,
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: None,
            retry_hint: None,
        }
    }

    pub(crate) fn error(code: &str, message: String, status_code: Option<i32>) -> Self {
        Self {
            state: TerminalState::Error,
            output: None,
            error: Some(ErrorInfo {
                code: Some(code.to_string()),
                message: Some(message),
            }),
            status_code,
            headers: None,
            encoding: None,
            cold_start: false,
            init_duration_ms: None,
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: None,
            retry_hint: None,
        }
    }

    /// The HTTP status Java's `InvocationController.toResponse` chooses.
    ///
    /// Only [200,599] is a valid function-selected status; any other signed
    /// 32-bit value falls back to 200, as `ResponseHeaderPolicy` does.
    pub fn http_status(&self) -> u16 {
        match self.status_code {
            Some(code) if (200..=599).contains(&code) => code as u16,
            _ => 200,
        }
    }

    /// Whether the function itself decided the status, so the response carries
    /// the function-status marker.
    pub fn function_decided(&self) -> bool {
        self.state == TerminalState::Success
            && self
                .status_code
                .is_some_and(|code| (200..=599).contains(&code))
    }

    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    pub(crate) fn attribute_execution_node(&mut self, node: &str) {
        if !crate::java_text::java_is_blank(node)
            && node.encode_utf16().count() <= 256
            && HeaderValue::from_str(node).is_ok()
        {
            self.offload_metadata = Some(OffloadMetadata::ExecutionNode(Arc::from(node)));
        }
    }

    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    pub(crate) fn execution_node(&self) -> Option<&str> {
        match self.offload_metadata.as_ref() {
            Some(OffloadMetadata::ExecutionNode(node)) => Some(node),
            _ => None,
        }
    }

    /// A keyless synchronous execution's archived status is compact.
    ///
    /// `ExecutionRecord.toOutcome` drops the body and encoding because the
    /// caller already received them on its own connection, but it preserves the
    /// selected `statusCode` and only the exact
    /// `X-NanoFaaS-Terminal-Execution-Id` header (if the result carried one).
    /// This holds for callbacks too: the callback payload reaches the waiter,
    /// not the archived `GET` status.
    fn compact_for_keyless(&self) -> Self {
        Self {
            state: self.state,
            output: None,
            error: self.error.clone(),
            // Java's Outcome maps a null status to `NO_STATUS` (0), and
            // `statusCodeOrNull()` maps that sentinel back to null. A callback
            // status of 0 therefore reaches the caller as 0 but the archived
            // GET as null.
            status_code: archived_status_code(self.status_code),
            headers: terminal_execution_headers(self.headers.as_ref()),
            encoding: None,
            cold_start: self.cold_start,
            init_duration_ms: self.init_duration_ms,
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: self
                .offload_metadata
                .as_ref()
                .filter(|metadata| matches!(metadata, OffloadMetadata::ExecutionNode(_)))
                .cloned(),
            retry_hint: None,
        }
    }

    /// The retained heap weight of this answer: error strings, the full header
    /// map, the payload and the encoding. A compact keyless answer has no
    /// payload or encoding by construction, so the same function prices both.
    fn heap_weight(&self) -> usize {
        let error_weight = self.error.as_ref().map_or(0, |error| {
            OUTCOME_ERROR_OVERHEAD_BYTES
                .saturating_add(error.code.as_ref().map_or(0, owned_string_bytes))
                .saturating_add(error.message.as_ref().map_or(0, owned_string_bytes))
        });
        let header_weight = self.headers.as_ref().map_or(0, |headers| {
            headers.iter().fold(
                OUTCOME_HEADER_MAP_OVERHEAD_BYTES,
                |weight, (name, value)| {
                    weight
                        .saturating_add(OUTCOME_HEADER_ENTRY_OVERHEAD_BYTES)
                        .saturating_add(string_bytes(name))
                        .saturating_add(string_bytes(value))
                },
            )
        });
        let output_weight = self.output.as_ref().map_or(0, output_heap_weight);
        let metadata_weight = self.encoding.as_ref().map_or(0, owned_string_bytes);
        #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
        let metadata_weight =
            metadata_weight.saturating_add(self.offload_metadata.as_ref().map_or(0, |metadata| {
                let text = match metadata {
                    OffloadMetadata::ExecutionNode(node)
                    | OffloadMetadata::AdmissionRefusal(node) => node,
                    OffloadMetadata::GatewayFailure => return 0,
                };
                (2 * std::mem::size_of::<usize>()).saturating_add(string_bytes(text))
            }));
        error_weight
            .saturating_add(header_weight)
            .saturating_add(output_weight)
            .saturating_add(metadata_weight)
    }
}

/// Java's `Outcome.NO_STATUS` maps a null or zero status to null on the
/// archived view. The first caller still receives a callback status of 0 as 0.
pub(crate) fn archived_status_code(status_code: Option<i32>) -> Option<i32> {
    match status_code {
        Some(0) | None => None,
        selected => selected,
    }
}

/// The retained bytes of one output payload. `Raw` keeps the caller's exact
/// lexeme once, shared through `Arc`. The current constructors only produce
/// `Json(Value::String)` (text/plain and base64 fallbacks); any other `Value`
/// is not bounded here, so it is priced as unretainable rather than silently
/// undercounted.
fn output_heap_weight(output: &OutputValue) -> usize {
    match output {
        OutputValue::Raw(raw) => std::mem::size_of::<Arc<RawValue>>()
            .saturating_add(raw.get().len())
            .saturating_add(OUTCOME_STRING_SLACK_BYTES),
        OutputValue::Json(Value::String(value)) => {
            std::mem::size_of::<Value>().saturating_add(owned_string_bytes(value))
        }
        OutputValue::Json(_) => usize::MAX,
    }
}

/// `ExecutionRecord.terminalExecutionHeaders`: only the exact terminal
/// execution id survives into a keyless archived outcome. Keys are lowercase
/// per D10; the value is unchanged.
fn terminal_execution_headers(
    headers: Option<&BTreeMap<String, String>>,
) -> Option<BTreeMap<String, String>> {
    let headers = headers?;
    let value = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("x-nanofaas-terminal-execution-id"))
        .map(|(_, value)| value.clone())?;
    Some(BTreeMap::from([(
        "x-nanofaas-terminal-execution-id".to_string(),
        value,
    )]))
}

/// The bounded caller waiters of one shared execution. Each entry is one
/// caller's channel; the terminal transition drains the vector and sends the
/// same `Arc` answer to every live waiter.
pub(crate) type Waiters = Vec<oneshot::Sender<Arc<TerminalAnswer>>>;

/// A string's retained bytes: inline `String` storage plus the backing buffer
/// and an allocator/alignment allowance. Rust strings are UTF-8, so `len()` is
/// already the byte count.
fn string_bytes(value: &str) -> usize {
    std::mem::size_of::<String>()
        .saturating_add(value.len())
        .saturating_add(OUTCOME_STRING_SLACK_BYTES)
}

/// Owned strings expose their allocation capacity, which can exceed `len()`.
/// Pricing capacity keeps a reallocated error string from being
/// silently undercounted.
fn owned_string_bytes(value: &String) -> usize {
    std::mem::size_of::<String>()
        .saturating_add(value.capacity())
        .saturating_add(OUTCOME_STRING_SLACK_BYTES)
}

/// The full conservative weight of one retained outcome, including the map and
/// order-index entries that hold the execution id twice.
fn outcome_weight(execution_id: &str, answer: &TerminalAnswer) -> usize {
    std::mem::size_of::<RetainedOutcome>()
        .saturating_add(OUTCOME_MAP_SLOT_BYTES)
        .saturating_add(OUTCOME_ORDER_SLOT_BYTES)
        .saturating_add(string_bytes(execution_id))
        .saturating_add(string_bytes(execution_id))
        .saturating_add(OUTCOME_ANSWER_ARC_BYTES)
        .saturating_add(answer.heap_weight())
}

/// The wire body sent to the EXTERNAL endpoint. The input is embedded exactly as
/// the caller wrote it, never re-encoded from a parsed tree.
#[derive(Debug, Serialize)]
struct UpstreamInvocation<'a> {
    input: &'a RawValue,
    metadata: Option<BTreeMap<String, String>>,
    headers: BTreeMap<String, String>,
}

/// Builds the upstream body from the raw input lexeme and the filtered caller
/// headers. The body's own `headers` map was already replaced, never merged.
pub fn upstream_body(
    input: &RawValue,
    metadata: Option<BTreeMap<String, String>>,
    headers: BTreeMap<String, String>,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&UpstreamInvocation {
        input,
        metadata,
        headers,
    })
}

/// Java's header-to-String binding. The HTTP transport hands over raw octets
/// and Netty's decoder maps each one to the same ISO-8859-1 code point, so a
/// byte sequence is decoded losslessly here rather than rejected by
/// `HeaderValue::to_str` (which only accepts visible ASCII).
fn latin1_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| char::from(*byte)).collect()
}

fn latin1_header_value(value: &HeaderValue) -> String {
    latin1_bytes(value.as_bytes())
}

/// Spring's `@RequestHeader String` binding: every occurrence is bound as a
/// Latin-1 String and repeated values are joined with a comma by
/// `CollectionToStringConverter`. Absent means null.
pub fn spring_string_header(headers: &HeaderMap, name: &str) -> Option<String> {
    let mut values = headers.get_all(name).iter();
    let mut joined = latin1_header_value(values.next()?);
    for value in values {
        joined.push(',');
        joined.extend(value.as_bytes().iter().map(|byte| char::from(*byte)));
    }
    Some(joined)
}

/// Java `String.strip`: leading and trailing `Character.isWhitespace` removed.
fn java_strip(value: &str) -> &str {
    value.trim_matches(java_is_whitespace)
}

/// Lowercases every header name, keeps the first value, and strips hop-by-hop
/// headers, connection nominations and every header the control plane binds.
pub fn filtered_caller_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    application_request_headers(headers)
        .map(|(name, value)| (name.as_str().to_owned(), latin1_header_value(value)))
        .collect()
}

pub(crate) fn application_request_headers(
    headers: &HeaderMap,
) -> impl Iterator<Item = (&axum::http::HeaderName, &HeaderValue)> {
    let nominated = connection_nominated_headers(headers);
    headers.keys().filter_map(move |name| {
        let key = name.as_str();
        if key.starts_with("x-nanofaas-offload-")
            || key == EXECUTION_NODE_HEADER
            || EXCLUDED_REQUEST_HEADERS.contains(&key)
            || nominated.contains(key)
        {
            return None;
        }
        headers.get(name).map(|value| (name, value))
    })
}

/// The union of every `Connection` occurrence's nominations, lowercased. RFC
/// 9110 permits the field to be sent more than once; every value is consulted.
fn connection_nominated_headers(headers: &HeaderMap) -> BTreeSet<String> {
    let mut nominated = BTreeSet::new();
    for value in headers.get_all("connection").iter() {
        let value = latin1_header_value(value);
        for token in value.split(',') {
            let token = java_strip(token).to_ascii_lowercase();
            if !token.is_empty() {
                nominated.insert(token);
            }
        }
    }
    nominated
}

/// The caller's `X-Trace-Id`, if supplied. Spring binds a repeated String
/// header by joining the values with a comma.
pub fn trace_id(headers: &HeaderMap) -> Option<String> {
    spring_string_header(headers, "x-trace-id")
}

/// Whether an `Idempotency-Key` header is present, even if empty. M1 refuses any
/// presence with 501 rather than silently ignoring it.
pub fn has_idempotency_key(headers: &HeaderMap) -> bool {
    headers.contains_key("idempotency-key")
}

/// Why `X-Timeout-Ms` was refused. Spring reports a failed conversion as a
/// `ServerWebInputException` (`Type mismatch.`), while a successfully converted
/// value outside the controller's `@Min`/`@Max` range is a Bean Validation
/// error with a different body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutHeaderError {
    Conversion,
    BelowMinimum,
    AboveMaximum,
}

/// Parses `X-Timeout-Ms` through Spring's `Integer` conversion and then applies
/// the controller's documented 1..=300000 range. Spring converts only the first
/// repeated value (`CollectionToObjectConverter`); an empty first value becomes
/// null, which leaves the function's own timeout in force.
pub fn caller_timeout_ms(headers: &HeaderMap) -> Result<Option<u64>, TimeoutHeaderError> {
    let Some(first) = headers.get_all("x-timeout-ms").iter().next() else {
        return Ok(None);
    };
    let value = latin1_header_value(first);
    let Some(parsed) = spring_integer(&value).map_err(|_| TimeoutHeaderError::Conversion)? else {
        return Ok(None);
    };
    if parsed < 1 {
        return Err(TimeoutHeaderError::BelowMinimum);
    }
    if parsed > 300_000 {
        return Err(TimeoutHeaderError::AboveMaximum);
    }
    Ok(Some(parsed as u64))
}

/// Parses `X-Dispatch-Attempt` exactly as `InvocationController.parseDispatchAttempt`
/// does: absent, blank, unparsable, overflowing or non-positive values become
/// `None` (Java's unspecified legacy completion path); a positive signed 32-bit
/// value fences the completion.
///
/// `Integer.parseInt` does not trim. `+1` and leading zeros are accepted, the
/// maximum signed 32-bit value is accepted, and surrounding whitespace or
/// `2147483648` fail. An HTTP transport strips optional whitespace around the
/// field value before the controller sees it, so a wire value ` 1 ` arrives
/// here as `1`; the parser itself must not add a second trim. `String.isBlank`
/// uses Java whitespace, not Rust's Unicode whitespace.
pub fn parse_dispatch_attempt(value: Option<&str>) -> Option<i32> {
    let value = value?;
    if value.chars().all(java_is_whitespace) {
        return None;
    }
    let parsed = value.parse::<i32>().ok()?;
    (parsed > 0).then_some(parsed)
}

/// Admission refusals, kept distinct from the 501 capability refusals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionError {
    Execution,
    Input,
    Waiter,
    /// The function's direct-dispatch concurrency slots are all in use. Java
    /// surfaces this as an empty 429 (`QueueFullException`).
    Saturated,
    Closed,
    /// The pending claim expired or vanished before publication. This is an
    /// internal invariant race (claim lifetime is `max_lifetime`), surfaced as
    /// an empty 503 rather than inventing a second execution.
    ClaimLost,
    /// The initial queued canonical-input retain was refused by the reader cap.
    /// Java's `ExecutionRecord.prepareForQueue` throws; the generic handler
    /// returns 500 INTERNAL_ERROR. This is never a 429 and never a warm
    /// `INPUT_CAPACITY_EXHAUSTED`.
    QueuedInput,
    /// A sync gateway refusal carrying its source reason and runtime retry hint.
    #[cfg(feature = "sync-queue")]
    SyncQueue(crate::sync_queue::SyncQueueRejection),
    /// A generic sync admission arithmetic/identity failure. Java propagates it
    /// as an internal error; it is not a sync rejection and has no reason
    /// counter.
    #[cfg(feature = "sync-queue")]
    SyncInternal,
}

impl AdmissionError {
    pub fn quota_resource(self) -> Option<&'static str> {
        match self {
            Self::Execution => Some("execution"),
            Self::Input => Some("input"),
            Self::Waiter => Some("waiter"),
            Self::Saturated | Self::Closed | Self::ClaimLost | Self::QueuedInput => None,
            #[cfg(feature = "sync-queue")]
            Self::SyncQueue(_) | Self::SyncInternal => None,
        }
    }
}

impl InvocationKind {
    fn readable_with_key(self, keyed: bool) -> bool {
        self == Self::Async || keyed
    }
}

/// What a keyed lookup found under the invocation lock.
///
/// `Settled` and `Gone` are terminal bindings: the first has an archived
/// outcome (full for a keyed execution), the second is the tombstone left by
/// byte eviction or a declined outcome. `Live` is a published binding whose
/// record has not selected an outcome. `Unresolved` is a published binding
/// whose record and outcome are both absent: that is not abandonment, so the
/// caller parks and re-reads.
#[derive(Debug, Clone)]
pub(crate) enum KeyedLookup {
    Fresh {
        token: String,
    },
    Live {
        execution_id: String,
    },
    Settled {
        execution_id: String,
        answer: Arc<TerminalAnswer>,
    },
    Gone {
        execution_id: String,
    },
    Pending,
    Unresolved,
    /// The pending-claim wait reached the function timeout; map to 409.
    Busy,
    BudgetExhausted,
    Closed,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InvocationSnapshot {
    pub live: usize,
    pub executions_global: usize,
    pub executions_by_name: BTreeMap<String, usize>,
    pub input_bytes_global: usize,
    pub input_bytes_by_name: BTreeMap<String, usize>,
    pub waiters_global: usize,
    pub waiters_by_name: BTreeMap<String, usize>,
    pub concurrency_by_generation: BTreeMap<u64, usize>,
    pub outcomes: usize,
    pub outcome_bytes: usize,
    /// Entries in the retention order index. Stale ids are compacted once the
    /// index exceeds twice the retained outcomes plus a fixed slack.
    pub outcome_order_len: usize,
    /// Executions currently waiting for or dispatching a retry. Bounded by the
    /// accepted direct-scheduler limit; this is a policy counter, not a heap
    /// measurement.
    pub retry_waiting: usize,
    /// Occupied idempotency-key slots, including expired entries not yet swept.
    pub idempotency_keys_held: usize,
    /// New keyed admissions refused by the key budget. No key/execution labels.
    pub idempotency_key_budget_rejections: u64,
    /// Canonical-input holders across executions, including physical attempts
    /// still draining after their live record was removed: base plus readers. This is a
    /// reader count, not retained bytes or an allocator measurement.
    pub input_references: usize,
}

/// One admitted execution, in either of its two ownership phases.
///
/// The record stays in this map until the physical transport drains, even when
/// a callback has already selected the logical outcome. `completed` is the
/// single logical-completion flag: once set, the compact outcome is archived
/// and a later transport or callback answer cannot replace it. The task handle
/// and the waiter sender remain attached for shutdown cancellation and exactly
/// one caller notification.
///
/// A retry is prepared under this record: `attempt` advances, `retry_due` and
/// `retry_answer` describe the next attempt, and `retry_wake` wakes the
/// execution's coordinator when a callback changes that state. The triggering
/// failed answer is retained so a refused retry can conclude with the same
/// answer instead of inventing a new capacity error.
#[derive(Debug)]
struct LiveExecution {
    status: &'static str,
    /// The function the execution was admitted under, for releasing its logical
    /// execution quota at settlement.
    name: String,
    /// Registration generation captured at admission; retries must not attach
    /// to a re-registered function.
    generation: u64,
    /// Additional attempts allowed after the first.
    max_retries: i32,
    started_at: SystemTime,
    admitted_at: Instant,
    /// Which public door admitted the execution; decides the completion `path`.
    kind: InvocationKind,
    /// Monotonic enqueue instant of the current attempt. Initialized to the
    /// admission instant; reset when a retry is prepared.
    attempt_enqueued_at: Instant,
    /// Monotonic start of the current physical attempt, if it began. Cleared on
    /// retry preparation; latency and queue wait are sampled only when present.
    attempt_started_at: Option<Instant>,
    /// The current dispatch attempt. One physical attempt is number 1.
    attempt: i32,
    /// Whether the logical outcome has been selected and archived.
    completed: bool,
    /// Shared exactly-once guard for the logical execution reservation. It is
    /// released at settlement (callback/HTTP/expiry) or, if the attempt never
    /// settled, when the physical ownership guard drops.
    logical_released: Arc<AtomicBool>,
    /// Canonical-input base owner and physical-reader accounting for this
    /// execution. Released at logical settlement and physical drain.
    input_references: Arc<InputReferences>,
    /// The idempotency key the execution was admitted under, stable across
    /// retries; `None` for an unkeyed execution.
    idempotency_key: Option<String>,
    /// Java `ExecutionRecord.readableAfterFinishing`: an ASYNC caller or a keyed
    /// replay can still read the full outcome after settlement.
    readable: bool,
    /// True when the execution is dispatched through the shared engine. Its
    /// retry preparation retains a queued input reader; the direct path does
    /// not.
    queued: bool,
    /// The queued reader retained for the next retry while it is still under
    /// preparation, before the coordinator publishes its ticket. Leaf-safe
    /// `InputReferenceGuard` only; no payload or ownership handle lives here.
    retry_queued_input: Option<InputReferenceGuard>,
    /// Every caller waiting on this shared execution. The terminal transition
    /// drains them and sends one shared `Arc` answer; a caller timeout drops
    /// only its own sender.
    waiters: Waiters,
    task: Option<JoinHandle<()>>,
    /// Monotonic eligibility of the next attempt, set when a retry is prepared.
    retry_due: Option<Instant>,
    /// The failed answer that triggered the pending retry. Shared with the
    /// attempt that produced it so large error and header strings are not
    /// eagerly copied under the record lock.
    retry_answer: Option<Arc<TerminalAnswer>>,
    /// Last confirmed attribution while the execution record still exists.
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    last_execution_node: Option<Arc<str>>,
    /// Wakes the execution coordinator after a callback prepares, replaces or
    /// terminates a retry.
    retry_wake: Arc<Notify>,
    /// Weak reverse edge to the physical ownership guard. A queued retry ticket
    /// must keep the canonical input reservation alive until the engine drops
    /// it, without making the record an owner of its own coordinator.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    ownership: Option<Weak<ExecutionOwnership>>,
    /// Grant sender of the execution's one coordinator. A retry prepared by a
    /// callback is published to the engine and must be able to deliver its
    /// physical attempt back to that same coordinator.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    grant_tx: Option<mpsc::Sender<crate::queue::QueuedGrant>>,
    /// Per-function pending cap captured at admission, used when a retry is
    /// published outside the admission call site.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    queue_size: i32,
}

/// What one attempt-completion transition decided under the record monitor.
enum AttemptConclusion {
    /// Stale, duplicate or already terminal: nothing changed.
    Ignored,
    /// The next attempt is prepared. A direct execution's coordinator publishes
    /// it from its own timer; a queued execution must publish it to the engine
    /// immediately, outside the record lock, with its `not_before` instant.
    RetryPrepared { queued: bool },
    /// The invocation's terminal answer was selected; every waiter must be
    /// notified outside the lock with the same shared answer.
    Terminal {
        waiters: Waiters,
        answer: Arc<TerminalAnswer>,
    },
}

/// One ephemeral terminal observation carried out of the invocation monitor.
/// The name is the existing per-terminal copy; completion and timer recording
/// share it, so no extra string or answer clone is made for metrics.
struct TerminalObservation {
    name: String,
    generation: u64,
    /// `Some` only for an active conclusion (`completed` in the source).
    completion: Option<CompletionObservation>,
    timing: TerminalTiming,
    active: ActiveTiming,
}

enum RetryStart {
    Started,
    /// The function generation changed: refuse with the triggering answer.
    Refused,
    /// The execution's monotonic lifetime has passed: let maintenance conclude
    /// it as EXECUTION_EXPIRED rather than converting it to the old failure.
    Expired,
    Changed,
}

/// Java `AttemptCompletion.startsBeforeExpiry`: a retry due at or after the
/// execution's administrative expiry is never scheduled (equality loses).
fn retry_fits_lifetime(due: Option<Instant>, admitted_at: Instant, lifetime: Duration) -> bool {
    let Some(due) = due else {
        return false;
    };
    match admitted_at.checked_add(lifetime) {
        Some(deadline) => due < deadline,
        None => true,
    }
}

#[derive(Debug)]
struct RetainedOutcome {
    answer: Arc<TerminalAnswer>,
    started_at: SystemTime,
    finished_at: SystemTime,
    weight: usize,
    /// `None` if even the Caffeine-capped retention cannot be added to the
    /// platform's settlement instant. The byte budget still bounds retention;
    /// configured store durations are separately validated at startup.
    expires_at: Option<Instant>,
    sequence: u64,
}

/// Whether the monotonic lifetime has elapsed. Kept as a separate pure
/// function so sub-millisecond boundaries can be checked with controlled
/// instants rather than wall-clock sleeps.
fn lifetime_elapsed(admitted_at: Instant, now: Instant, lifetime: Duration) -> bool {
    now.saturating_duration_since(admitted_at) >= lifetime
}

/// The retention deadline in full precision. The requested retention is
/// capped at Caffeine's variable-expiry horizon, matching the actual
/// `Expiry.creating` cache used for outcomes. `None` means the capped deadline
/// is still not representable on the monotonic clock; the caller retains until
/// eviction.
fn expiry_deadline(settled_at: Instant, retention: Duration) -> Option<Instant> {
    settled_at.checked_add(crate::caffeine_expiry::capped_variable_expiry(retention))
}

/// The retention class for an outcome. Readable outcomes (ASYNC or keyed) keep
/// the full ttl; keyless synchronous outcomes keep only the shorter sync ttl.
fn outcome_retention(readable: bool, config: &Config) -> Duration {
    if readable {
        config.ttl
    } else {
        config.sync_outcome_ttl
    }
}

#[derive(Debug)]
struct InvocationInner {
    limits: InvocationLimits,
    live: HashMap<String, LiveExecution>,
    outcomes: HashMap<String, RetainedOutcome>,
    outcome_order: VecDeque<String>,
    outcome_bytes: usize,
    executions_global: usize,
    executions_by_name: HashMap<String, usize>,
    input_bytes_global: usize,
    input_bytes_by_name: HashMap<String, usize>,
    waiters_global: usize,
    waiters_by_name: HashMap<String, usize>,
    next_outcome_sequence: u64,
    /// Executions waiting for or dispatching a retry, bounded by
    /// `Config::retry_max_outstanding`.
    retry_jobs: usize,
    /// Idempotency-key bindings. Guarded by the same mutex as the live records
    /// and outcomes, so key protection and outcome visibility are one atomic
    /// step and there is no second lock ordering to reason about.
    idempotency: IdempotencyStore,
}

impl InvocationInner {
    fn new(config: &Config) -> Self {
        Self {
            limits: InvocationLimits::from(config),
            live: HashMap::new(),
            outcomes: HashMap::new(),
            outcome_order: VecDeque::new(),
            outcome_bytes: 0,
            executions_global: 0,
            executions_by_name: HashMap::new(),
            input_bytes_global: 0,
            input_bytes_by_name: HashMap::new(),
            waiters_global: 0,
            waiters_by_name: HashMap::new(),
            next_outcome_sequence: 0,
            retry_jobs: 0,
            idempotency: IdempotencyStore::new(config.max_lifetime, config.ttl, config.max_keys)
                .expect("idempotency limits must be validated before construction"),
        }
    }
}

/// Limits read under the same lock as their reservations. Replacing the
/// values leaves all existing owners and usage counters intact.
#[derive(Debug, Clone, Copy)]
pub(crate) struct InvocationLimits {
    #[cfg(feature = "runtime-config")]
    pub(crate) rate_max_per_second: i32,
    pub(crate) executions_global: usize,
    pub(crate) executions_per_function: usize,
    pub(crate) input_bytes_global: usize,
    pub(crate) input_bytes_per_function: usize,
    pub(crate) waiters_global: usize,
    pub(crate) waiters_per_function: usize,
}

impl From<&Config> for InvocationLimits {
    fn from(config: &Config) -> Self {
        Self {
            #[cfg(feature = "runtime-config")]
            rate_max_per_second: config.rate_max_per_second,
            executions_global: config.executions_global,
            executions_per_function: config.executions_per_function,
            input_bytes_global: config.input_bytes_global,
            input_bytes_per_function: config.input_bytes_per_function,
            waiters_global: config.waiters_global,
            waiters_per_function: config.waiters_per_function,
        }
    }
}

/// A retry may only attach to the function generation it was admitted under.
/// The control plane uses its capacity authority directly; unit fixtures use the
/// permissive default.
pub trait GenerationGate: Send + Sync {
    fn is_current(&self, function: &str, generation: u64) -> bool;
}

// The retry lookup takes only the capacity mutex, even when called under
// invocation.inner. No registry lock or forwarding allocation is needed.
impl GenerationGate for CapacityRegistry {
    fn is_current(&self, function: &str, generation: u64) -> bool {
        self.is_active_id(function, generation)
    }
}

/// Default gate for fixtures that do not model function deletion/recreation.
#[derive(Debug, Default)]
pub struct AllowAllGenerations;

impl GenerationGate for AllowAllGenerations {
    fn is_current(&self, _function: &str, _generation: u64) -> bool {
        true
    }
}

/// What opening one physical attempt decided under the record monitor.
pub(crate) enum AttemptStart {
    /// No dispatch: the record is terminal, stale, closed or expired.
    Suppressed,
    /// The canonical-input reader cap refused the physical reader.
    Refused(InputReferenceError),
    /// The attempt owns one input-reader guard until its transport drains.
    Started(InputReferenceGuard),
}

/// The state prepared under the record monitor that a queued retry needs when
/// it is published outside it.
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
struct PreparedQueuedRetry {
    attempt: i32,
    due: Instant,
    guard: InputReferenceGuard,
    answer: Arc<TerminalAnswer>,
    name: String,
    generation: u64,
    queue_size: i32,
    ownership: Weak<ExecutionOwnership>,
    grant_tx: mpsc::Sender<crate::queue::QueuedGrant>,
}

/// The outcome of opening a queued attempt's physical reader under the record
/// monitor, before its queued reader is released.
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
pub(crate) enum PreparedQueuedAttempt {
    /// The ticket is stale, terminal or closed; its queued reader was released.
    Stale,
    /// The physical reader is open and travels with the grant.
    Grant(InputReferenceGuard),
    /// The canonical reader cap refused the physical reader; the queued reader
    /// was released and the adapter must conclude warm
    /// `INPUT_CAPACITY_EXHAUSTED`.
    Refused(InputReferenceError),
}

pub struct InvocationShared {
    config: Config,
    #[cfg(any(test, feature = "k8s-deployment-provider"))]
    pub(crate) managed_provider: Option<Arc<crate::kubernetes_provider::KubernetesProvider>>,
    #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
    pub(crate) managed_container: Option<Arc<crate::docker_lifecycle::DockerLifecycle>>,
    /// Derived ready membership for containerd, installed by the composition.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub(crate) containerd_admission: Option<Arc<ContainerdAdmission>>,
    /// State installs a weak edge because the catalog owns invocation retirement.
    #[cfg(any(
        feature = "k8s-deployment-provider",
        all(
            feature = "autoscaler",
            any(test, feature = "container-deployment-provider")
        )
    ))]
    pub(crate) wake_up_catalog: OnceLock<Weak<crate::catalog_coordinator::CatalogCoordinator>>,
    backoff: RetryBackoff,
    gate: Arc<dyn GenerationGate>,
    capacity: Arc<CapacityRegistry>,
    inner: Mutex<InvocationInner>,
    pool: Arc<HttpPool>,
    /// Coordinator handles retained for an owned shutdown join. `begin_shutdown`
    /// signals them to drain their in-flight attempts instead of detaching them.
    shutdown_handles: Mutex<Vec<JoinHandle<()>>>,
    next_execution_id: AtomicU64,
    closed: AtomicBool,
    /// Shared diagnostic gauge for canonical-input reference holders. The
    /// per-execution cap lives in `InputReferences`; this counter only proves
    /// that every guard was released.
    input_references_gauge: Arc<AtomicUsize>,
    /// Wakes pending keyed lookups after a binding transition, a terminal
    /// transition, expiry or shutdown. Never held while waiting.
    idempotency_wake: Arc<Notify>,
    /// Weak reverse edge to the shared queue runtime. `AppState` owns the
    /// runtime; keeping this weak avoids Shared -> engine -> payload ->
    /// ownership -> Shared cycles.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    queue: OnceLock<Weak<crate::queue::QueueRuntime>>,
    #[cfg(all(test, any(feature = "async-queue", feature = "sync-queue")))]
    before_retry_enqueue: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(all(test, any(feature = "async-queue", feature = "sync-queue")))]
    pub(crate) before_admission_enqueue: Mutex<Option<AdmissionEnqueueHook>>,
}

#[cfg(all(test, any(feature = "async-queue", feature = "sync-queue")))]
type AdmissionEnqueueHook = Box<dyn FnOnce(&str) + Send>;

impl std::fmt::Debug for InvocationShared {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InvocationShared")
            .finish_non_exhaustive()
    }
}

/// The HTTP client used for EXTERNAL dispatch could not be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientBuildError;

/// Lifecycle snapshot of one public execution-status lookup.
///
/// It is taken under the invocation lock and owns only cheap handles: a
/// terminal snapshot clones the `Arc<TerminalAnswer>` and copies the timestamps.
/// The output, error, headers and encoding are never cloned under that lock;
/// serialization runs after it is released.
#[derive(Debug)]
pub(crate) enum ExecutionStatusSnapshot {
    Live {
        execution_id: String,
        status: &'static str,
        started_at: SystemTime,
    },
    Terminal {
        execution_id: String,
        answer: Arc<TerminalAnswer>,
        started_at: SystemTime,
        finished_at: SystemTime,
    },
}

/// Borrowed serialization view for `GET /v1/executions/{id}`.
///
/// Field order matches `ExecutionStatus` so the encoded bytes are unchanged:
/// every field, including nulls, is serialized.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExecutionStatusView<'a> {
    execution_id: &'a str,
    status: &'a str,
    started_at: Option<String>,
    finished_at: Option<String>,
    output: Option<&'a OutputValue>,
    error: Option<&'a ErrorInfo>,
    cold_start: bool,
    init_duration_ms: Option<i64>,
    status_code: Option<i32>,
    headers: Option<&'a BTreeMap<String, String>>,
    encoding: Option<&'a str>,
}

impl ExecutionStatusSnapshot {
    /// Builds the borrowed wire view outside the invocation lock. Timestamps
    /// are copied as values under the lock and formatted here.
    pub(crate) fn view(&self) -> ExecutionStatusView<'_> {
        match self {
            Self::Live {
                execution_id,
                status,
                started_at,
            } => ExecutionStatusView {
                execution_id,
                status,
                started_at: Some(format_rfc3339(*started_at)),
                finished_at: None,
                output: None,
                error: None,
                cold_start: false,
                init_duration_ms: None,
                status_code: None,
                headers: None,
                encoding: None,
            },
            Self::Terminal {
                execution_id,
                answer,
                started_at,
                finished_at,
            } => ExecutionStatusView {
                execution_id,
                status: answer.state.as_str(),
                started_at: Some(format_rfc3339(*started_at)),
                finished_at: Some(format_rfc3339(*finished_at)),
                output: answer.output.as_ref(),
                error: answer.error.as_ref(),
                cold_start: answer.cold_start,
                init_duration_ms: archived_init_duration_ms(
                    answer.cold_start,
                    answer.init_duration_ms,
                ),
                status_code: archived_status_code(answer.status_code),
                headers: answer.headers.as_ref(),
                encoding: answer.encoding.as_deref(),
            },
        }
    }

    /// Owned conversion for the public `status` convenience API. It runs after
    /// the lifecycle lock is released; HTTP deliveries use [`Self::view`]
    /// instead.
    pub(crate) fn into_owned(self) -> ExecutionStatus {
        let view = self.view();
        ExecutionStatus {
            execution_id: view.execution_id.to_owned(),
            status: view.status.to_owned(),
            started_at: view.started_at,
            finished_at: view.finished_at,
            output: view.output.cloned(),
            error: view.error.cloned(),
            cold_start: view.cold_start,
            init_duration_ms: view.init_duration_ms,
            status_code: view.status_code,
            headers: view.headers.cloned(),
            encoding: view.encoding.map(str::to_owned),
        }
    }
}

impl InvocationShared {
    pub fn new(config: Config) -> Result<Arc<Self>, ClientBuildError> {
        Self::with_capacity(
            config,
            Arc::new(AllowAllGenerations),
            Arc::new(CapacityRegistry::new()),
        )
    }

    pub fn with_gate(
        config: Config,
        gate: Arc<dyn GenerationGate>,
    ) -> Result<Arc<Self>, ClientBuildError> {
        Self::with_capacity(config, gate, Arc::new(CapacityRegistry::new()))
    }

    pub(crate) fn with_capacity(
        config: Config,
        gate: Arc<dyn GenerationGate>,
        capacity: Arc<CapacityRegistry>,
    ) -> Result<Arc<Self>, ClientBuildError> {
        let config = config.normalized();
        let pool = HttpPool::new_with_policy(
            PoolConfig {
                max_connections: config.http_pool_max_connections,
                pending_max: config.http_pool_pending_acquire_max_count,
                acquire_timeout: Duration::from_millis(config.http_pool_pending_acquire_timeout_ms),
                connect_timeout: Duration::from_millis(config.http_pool_connect_timeout_ms),
            },
            PoolPolicy {
                max_idle_time: Duration::from_millis(config.http_pool_idle_timeout_ms),
                max_life_time: Duration::from_millis(config.http_pool_max_life_time_ms),
            },
        );
        let backoff = RetryBackoff::new(config.retry_initial_backoff, config.retry_max_backoff)
            .expect("retry backoff configuration must be validated before construction");
        let inner = InvocationInner::new(&config);
        Ok(Arc::new(Self {
            config,
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            managed_provider: None,
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            managed_container: None,
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            containerd_admission: None,
            #[cfg(any(
                feature = "k8s-deployment-provider",
                all(
                    feature = "autoscaler",
                    any(test, feature = "container-deployment-provider")
                )
            ))]
            wake_up_catalog: OnceLock::new(),
            backoff,
            gate,
            capacity,
            inner: Mutex::new(inner),
            pool,
            shutdown_handles: Mutex::new(Vec::new()),
            next_execution_id: AtomicU64::new(1),
            closed: AtomicBool::new(false),
            input_references_gauge: Arc::new(AtomicUsize::new(0)),
            idempotency_wake: Arc::new(Notify::new()),
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            queue: OnceLock::new(),
            #[cfg(all(test, any(feature = "async-queue", feature = "sync-queue")))]
            before_retry_enqueue: Mutex::new(None),
            #[cfg(all(test, any(feature = "async-queue", feature = "sync-queue")))]
            before_admission_enqueue: Mutex::new(None),
        }))
    }

    /// Installs the weak queue-runtime edge once, during state construction.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn install_queue_runtime(&self, queue: Weak<crate::queue::QueueRuntime>) {
        let _ = self.queue.set(queue);
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Logical execution reservations include queued and waiting retries.
    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    pub(crate) fn has_pending_work(&self, function: &str) -> bool {
        self.lock_inner()
            .executions_by_name
            .get(function)
            .is_some_and(|count| *count > 0)
    }

    fn lock_inner(&self) -> MutexGuard<'_, InvocationInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn pool(&self) -> &Arc<HttpPool> {
        &self.pool
    }

    pub(crate) fn capacity(&self) -> &Arc<CapacityRegistry> {
        &self.capacity
    }

    /// Records one admission/replay observation through the capacity generation
    /// authority. There is no separate metrics lock or owner.
    pub(crate) fn record_queue_metric(&self, function: &str, metric: crate::capacity::QueueMetric) {
        self.capacity.record_queue_metric(function, metric);
    }

    /// Records one name-scoped application counter through the same capacity
    /// generation authority; present in every build.
    pub(crate) fn record_application_metric(
        &self,
        function: &str,
        metric: crate::capacity::ApplicationMetric,
    ) {
        self.capacity.record_application_metric(function, metric);
    }

    /// A UUIDv4-shaped id. Uniqueness, not unpredictability, is the contract.
    pub fn next_execution_id(&self) -> String {
        let counter = self.next_execution_id.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos() as u64)
            .unwrap_or(0);
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&nanos.to_be_bytes());
        bytes[8..].copy_from_slice(&(counter ^ ((std::process::id() as u64) << 32)).to_be_bytes());
        crate::generation::format_uuid_v4(bytes)
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn admission_limits(&self) -> InvocationLimits {
        self.lock_inner().limits
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn replace_admission_limits(&self, limits: InvocationLimits) {
        self.lock_inner().limits = limits;
    }

    pub fn reserve_waiter(self: &Arc<Self>, name: &str) -> Result<WaiterGuard, AdmissionError> {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            return Err(AdmissionError::Closed);
        }
        let global = inner.waiters_global;
        let per_function = inner.waiters_by_name.get(name).copied().unwrap_or(0);
        if global >= inner.limits.waiters_global
            || per_function >= inner.limits.waiters_per_function
        {
            return Err(AdmissionError::Waiter);
        }
        inner.waiters_global += 1;
        *inner.waiters_by_name.entry(name.to_string()).or_insert(0) += 1;
        Ok(WaiterGuard {
            shared: Arc::clone(self),
            name: name.to_string(),
        })
    }

    /// The wake handle pending keyed lookups register on before re-reading the
    /// store. Registration happens before the recheck, so a transition between
    /// the two cannot be lost.
    pub(crate) fn idempotency_wake(&self) -> Arc<Notify> {
        Arc::clone(&self.idempotency_wake)
    }

    /// One keyed lookup under the invocation lock. Key transitions and outcome
    /// visibility share this lock, so a terminal binding cannot be observed
    /// without its archived outcome or tombstone state.
    pub(crate) fn keyed_lookup(&self, function: &str, key: &str, now: Instant) -> KeyedLookup {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            return KeyedLookup::Closed;
        }
        loop {
            match inner.idempotency.acquire_or_get(function, key, now) {
                AcquireResult::Claimed { token } => return KeyedLookup::Fresh { token },
                AcquireResult::Pending => return KeyedLookup::Pending,
                AcquireResult::BudgetExhausted => return KeyedLookup::BudgetExhausted,
                AcquireResult::Missing => continue,
                AcquireResult::Existing {
                    execution_id,
                    terminal,
                } => {
                    // The outcome wins over the record: a callback-settled
                    // record may still be retained only to own an undrained
                    // transport, and must not masquerade as a live invocation.
                    if let Some(outcome) = inner.outcomes.get(&execution_id) {
                        return KeyedLookup::Settled {
                            execution_id,
                            answer: Arc::clone(&outcome.answer),
                        };
                    }
                    if let Some(record) = inner.live.get(&execution_id) {
                        if !record.completed {
                            return KeyedLookup::Live { execution_id };
                        }
                        if terminal {
                            return KeyedLookup::Gone { execution_id };
                        }
                        return KeyedLookup::Unresolved;
                    }
                    if terminal {
                        return KeyedLookup::Gone { execution_id };
                    }
                    // A published binding with no record/outcome is not proof
                    // of abandonment. Only an explicitly abandoned binding is
                    // reclaimable; otherwise park and re-read.
                    match inner
                        .idempotency
                        .claim_if_matches(function, key, &execution_id, now)
                    {
                        AcquireResult::Claimed { token } => {
                            return KeyedLookup::Fresh { token };
                        }
                        AcquireResult::Pending => return KeyedLookup::Pending,
                        AcquireResult::BudgetExhausted => return KeyedLookup::BudgetExhausted,
                        AcquireResult::Missing => continue,
                        AcquireResult::Existing { .. } => return KeyedLookup::Unresolved,
                    }
                }
            }
        }
    }

    /// Registers one more caller on a live execution. The waiter quota must
    /// already have been reserved. Returns false when the record completed or
    /// vanished between lookup and registration; the caller re-reads.
    pub(crate) fn subscribe_live(
        &self,
        execution_id: &str,
        waiter: oneshot::Sender<Arc<TerminalAnswer>>,
    ) -> bool {
        let mut inner = self.lock_inner();
        let Some(record) = inner.live.get_mut(execution_id) else {
            return false;
        };
        if record.completed {
            return false;
        }
        // A timed-out or disconnected caller drops its receiver; retaining its
        // closed sender until terminal completion would let sequential expired
        // replays accumulate beyond the waiter quota.
        record.waiters.retain(|sender| !sender.is_closed());
        record.waiters.push(waiter);
        true
    }

    /// Creates the RAII guard for a fresh keyed claim. Dropping it before
    /// publication abandons the claim with the fenced token; a stale token
    /// cannot remove a newer replacement.
    pub(crate) fn keyed_claim(
        self: &Arc<Self>,
        function: &str,
        key: &str,
        token: String,
    ) -> KeyedClaimGuard {
        KeyedClaimGuard {
            shared: Arc::clone(self),
            function: function.to_string(),
            key: key.to_string(),
            token,
            published: false,
        }
    }

    /// Reserves the logical execution and its retained input bytes atomically.
    pub fn admit_execution(
        self: &Arc<Self>,
        name: &str,
        _generation: u64,
        input_bytes: usize,
    ) -> Result<ExecutionOwnership, AdmissionError> {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            return Err(AdmissionError::Closed);
        }
        let executions_global = inner.executions_global;
        let executions_for_function = inner.executions_by_name.get(name).copied().unwrap_or(0);
        if executions_global >= inner.limits.executions_global
            || executions_for_function >= inner.limits.executions_per_function
        {
            return Err(AdmissionError::Execution);
        }
        let input_global = inner.input_bytes_global;
        let input_for_function = inner.input_bytes_by_name.get(name).copied().unwrap_or(0);
        if input_global.saturating_add(input_bytes) > inner.limits.input_bytes_global
            || input_for_function.saturating_add(input_bytes)
                > inner.limits.input_bytes_per_function
        {
            return Err(AdmissionError::Input);
        }
        inner.executions_global += 1;
        *inner
            .executions_by_name
            .entry(name.to_string())
            .or_insert(0) += 1;
        inner.input_bytes_global = input_global.saturating_add(input_bytes);
        *inner
            .input_bytes_by_name
            .entry(name.to_string())
            .or_insert(0) += input_bytes;
        Ok(ExecutionOwnership {
            shared: Arc::clone(self),
            name: name.to_string(),
            input_bytes,
            logical_released: Arc::new(AtomicBool::new(false)),
            references: InputReferences::new(
                self.config.max_input_references,
                Arc::clone(&self.input_references_gauge),
            ),
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            queue_trace: None,
        })
    }

    /// Publishes a live record before the detached execution is spawned. The
    /// caller's waiter sender is installed here so a callback that arrives
    /// before the task attaches can still select the outcome and wake the
    /// caller. The retry wake handle is shared with the coordinator.
    ///
    /// Kept as the unkeyed fixture entry point; production keyed admissions go
    /// through `insert_live` with their pending claim.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn publish_live(
        &self,
        execution_id: &str,
        name: &str,
        generation: u64,
        max_retries: i32,
        started_at: SystemTime,
        logical_released: Arc<AtomicBool>,
        retry_wake: Arc<Notify>,
        waiter: oneshot::Sender<Arc<TerminalAnswer>>,
    ) -> bool {
        let input_references = InputReferences::new(
            self.config.max_input_references,
            Arc::clone(&self.input_references_gauge),
        );
        let published = self.insert_live(
            execution_id,
            name,
            generation,
            max_retries,
            started_at,
            logical_released,
            Arc::clone(&input_references),
            retry_wake,
            Some(waiter),
            false,
            None,
            None,
            InvocationKind::Sync,
        );
        if published.is_err() {
            // This fixture has no ExecutionOwnership to close a rejected base.
            input_references.release_base();
        }
        published.is_ok()
    }

    /// Inserts the live record and, for a keyed admission, publishes its pending
    /// claim under the same lock. Publishing the claim here rather than after
    /// dispatch removes the window in which a terminal execution could be
    /// visible while its key was still pending; the claim and the record become
    /// visible together. A failed publish leaves the claim pending and the
    /// caller's `KeyedClaimGuard` abandons it.
    #[allow(clippy::too_many_arguments)]
    fn insert_live(
        &self,
        execution_id: &str,
        name: &str,
        generation: u64,
        max_retries: i32,
        started_at: SystemTime,
        logical_released: Arc<AtomicBool>,
        input_references: Arc<InputReferences>,
        retry_wake: Arc<Notify>,
        waiter: Option<oneshot::Sender<Arc<TerminalAnswer>>>,
        readable: bool,
        idempotency_key: Option<&str>,
        claim_token: Option<&str>,
        kind: InvocationKind,
    ) -> Result<(), AdmissionError> {
        let admitted_at = Instant::now();
        self.insert_record(
            execution_id,
            LiveExecution {
                status: "queued",
                name: name.to_string(),
                generation,
                max_retries,
                started_at,
                admitted_at,
                kind,
                attempt_enqueued_at: admitted_at,
                attempt_started_at: None,
                attempt: 1,
                completed: false,
                logical_released,
                input_references,
                idempotency_key: idempotency_key.map(str::to_owned),
                readable,
                queued: false,
                retry_queued_input: None,
                waiters: waiter.into_iter().collect(),
                task: None,
                retry_due: None,
                retry_answer: None,
                #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
                last_execution_node: None,
                retry_wake,
                #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
                ownership: None,
                #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
                grant_tx: None,
                #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
                queue_size: 0,
            },
            idempotency_key,
            claim_token,
            true,
        )
    }

    /// Inserts a queued execution without publishing its key claim. Java's
    /// `InvocationEnqueueSupport.admitIfNew` publishes only after the engine
    /// accepted the ticket; the record and its pending claim are still one
    /// atomic insertion for duplicate lookups.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_live_queued(
        &self,
        execution_id: &str,
        name: &str,
        generation: u64,
        max_retries: i32,
        started_at: SystemTime,
        logical_released: Arc<AtomicBool>,
        input_references: Arc<InputReferences>,
        retry_wake: Arc<Notify>,
        waiter: Option<oneshot::Sender<Arc<TerminalAnswer>>>,
        readable: bool,
        idempotency_key: Option<&str>,
        claim_token: Option<&str>,
        ownership: Weak<ExecutionOwnership>,
        grant_tx: mpsc::Sender<crate::queue::QueuedGrant>,
        queue_size: i32,
        kind: InvocationKind,
    ) -> Result<(), AdmissionError> {
        let admitted_at = Instant::now();
        self.insert_record(
            execution_id,
            LiveExecution {
                status: "queued",
                name: name.to_string(),
                generation,
                max_retries,
                started_at,
                admitted_at,
                kind,
                attempt_enqueued_at: admitted_at,
                attempt_started_at: None,
                attempt: 1,
                completed: false,
                logical_released,
                input_references,
                idempotency_key: idempotency_key.map(str::to_owned),
                readable,
                queued: true,
                retry_queued_input: None,
                waiters: waiter.into_iter().collect(),
                task: None,
                retry_due: None,
                retry_answer: None,
                #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
                last_execution_node: None,
                retry_wake,
                ownership: Some(ownership),
                grant_tx: Some(grant_tx),
                queue_size,
            },
            idempotency_key,
            claim_token,
            false,
        )
    }

    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn redirect_rejected_queue_to_cloud(
        &self,
        execution_id: &str,
    ) -> Result<(), AdmissionError> {
        let mut inner = self.lock_inner();
        let record = inner
            .live
            .get_mut(execution_id)
            .filter(|record| {
                record.queued
                    && record.attempt == 1
                    && record.attempt_started_at.is_none()
                    && record.task.is_none()
                    && !record.completed
            })
            .ok_or(AdmissionError::Closed)?;
        // A refused enqueue never transfers the ticket to the engine. Keep
        // the logical record, input owner and waiter; remove queue retry state.
        record.queued = false;
        record.max_retries = 0;
        record.ownership = None;
        record.grant_tx = None;
        record.queue_size = 0;
        Ok(())
    }

    fn insert_record(
        &self,
        execution_id: &str,
        record: LiveExecution,
        idempotency_key: Option<&str>,
        claim_token: Option<&str>,
        publish_claim: bool,
    ) -> Result<(), AdmissionError> {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            return Err(AdmissionError::Closed);
        }
        let name = record.name.clone();
        inner.live.insert(execution_id.to_string(), record);
        let published_key = if publish_claim
            && let (Some(key), Some(token)) = (idempotency_key, claim_token)
        {
            let published =
                inner
                    .idempotency
                    .publish_claim(&name, key, token, execution_id, Instant::now());
            if published.is_err() {
                inner.live.remove(execution_id);
                return Err(AdmissionError::ClaimLost);
            }
            true
        } else {
            false
        };
        drop(inner);
        if published_key {
            // Pending duplicates may already be registered on the wake handle;
            // publication must wake them so they join this execution.
            self.idempotency_wake.notify_waiters();
        }
        Ok(())
    }

    /// Attaches the detached task to its live record.
    ///
    /// A missing record can mean the task already drained and removed it before
    /// this attachment ran, or that shutdown drained it. Dropping the handle
    /// detaches a finishing task without aborting it; during shutdown the
    /// closed flag aborts the task so its ownership is released.
    pub(crate) fn attach_task(&self, execution_id: &str, task: JoinHandle<()>) -> bool {
        let mut inner = self.lock_inner();
        if let Some(record) = inner.live.get_mut(execution_id) {
            record.task = Some(task);
            return true;
        }
        if self.closed.load(Ordering::SeqCst) {
            task.abort();
            // Keep the aborted handle for the shutdown join so its ownership
            // drop is observed even when the record was drained first.
            self.shutdown_handles
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(task);
        }
        false
    }

    /// Starts one attempt only if it is still the record's current attempt and
    /// the invocation has not settled. A callback that arrived while the
    /// attempt was queued can therefore suppress the physical dispatch.
    ///
    /// The physical reader is acquired under the record monitor, as the pinned
    /// `AttemptCoordinator.dispatchInternal` does before releasing a queued
    /// lease. This build has no queue, so a future queue implementation must
    /// take its queued-input reference before this call and release it after,
    /// rather than changing this ordering.
    fn begin_attempt(&self, execution_id: &str, attempt: i32) -> AttemptStart {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            return AttemptStart::Suppressed;
        }
        let Some(record) = inner.live.get_mut(execution_id) else {
            return AttemptStart::Suppressed;
        };
        if record.completed || record.attempt != attempt {
            return AttemptStart::Suppressed;
        }
        // A submission delayed past the administrative lifetime must not start
        // upstream I/O, even before the maintenance sweep removes the record.
        if lifetime_elapsed(record.admitted_at, Instant::now(), self.config.max_lifetime) {
            return AttemptStart::Suppressed;
        }
        match record.input_references.retain() {
            Ok(guard) => {
                record.status = "running";
                record.attempt_started_at = Some(Instant::now());
                AttemptStart::Started(guard)
            }
            Err(error) => AttemptStart::Refused(error),
        }
    }

    /// Removes a completed record once its coordinator has drained every
    /// physical transport. A callback-settled record stays for bookkeeping
    /// until then.
    fn remove_completed(&self, execution_id: &str) {
        let mut inner = self.lock_inner();
        if inner
            .live
            .get(execution_id)
            .is_some_and(|record| record.completed)
        {
            inner.live.remove(execution_id);
        }
    }

    /// The single guarded attempt-completion transition.
    ///
    /// `expected_attempt` is the positive dispatch attempt from a callback or
    /// the attempt a transport actually ran; `None` is Java's unspecified
    /// legacy callback path. A successful or non-retryable answer selects the
    /// terminal outcome; a retryable answer whose due time fits the remaining
    /// lifetime prepares the next attempt and does not wake the caller.
    ///
    /// The live record stays after terminal selection until the execution
    /// coordinator has drained every transport, so shutdown can still abort a
    /// logically settled but physically undrained attempt. The coordinator
    /// removes it at exit. A keyed answer is archived in full; a keyless one is
    /// compacted.
    fn conclude_attempt(
        &self,
        execution_id: &str,
        expected_attempt: Option<i32>,
        answer: &Arc<TerminalAnswer>,
    ) -> AttemptConclusion {
        let mut queued_terminal = false;
        // Recorded after the invocation monitor is released. Java notifies
        // `retried` after preparation and a generation check, and counts
        // enqueue/queue-rejected at the publication boundary; the scheduling
        // decisions themselves stay unchanged.
        // One name copy carries both observations out of the monitor.
        let mut retry_observation = None;
        let mut terminal_observation = None;
        let (conclusion, wake) = {
            let mut guard = self.lock_inner();
            let inner = &mut *guard;
            let Some(record) = inner.live.get_mut(execution_id) else {
                return AttemptConclusion::Ignored;
            };
            if let Some(expected) = expected_attempt
                && record.attempt != expected
            {
                return AttemptConclusion::Ignored;
            }
            if record.completed {
                // A late/duplicate callback or the transport's own answer after
                // a callback win. Never replace the selected outcome.
                return AttemptConclusion::Ignored;
            }
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            if let Some(OffloadMetadata::ExecutionNode(node)) = &answer.offload_metadata {
                record.last_execution_node = Some(Arc::clone(node));
            }

            let retryable =
                answer.state != TerminalState::Success && record.attempt <= record.max_retries;
            let mut retry_exhausted = false;
            let prepare_retry = if retryable {
                let now = Instant::now();
                let due = self
                    .backoff
                    .not_before_random(record.attempt, now, answer.retry_hint);
                let fits_lifetime =
                    retry_fits_lifetime(due, record.admitted_at, self.config.max_lifetime);
                if fits_lifetime {
                    // Java's `prepareRetry` always runs `prepareForQueue`
                    // before publication, including for publications that will
                    // later be refused. D18 input-preparation failure therefore
                    // happens before `retried` and before any queue counter.
                    let queued_guard = if record.queued {
                        record.input_references.retain().ok()
                    } else {
                        None
                    };
                    if record.queued && queued_guard.is_none() {
                        retry_exhausted = true;
                        false
                    } else if self.retry_refused_by_profile() {
                        // With the async feature compiled, the engine owns the
                        // RetryScheduler even when the admission profile is DIRECT
                        // or SYNC_QUEUE without its gateway. Java prepares and
                        // notifies `retried`, then the publication returns false:
                        // queueRejected, no enqueue.
                        drop(queued_guard);
                        retry_observation = Some((
                            record.name.clone(),
                            self.gate
                                .is_current(&record.name, record.generation)
                                .then_some(record.generation),
                            Some(crate::capacity::ApplicationMetric::QueueRejected),
                        ));
                        retry_exhausted = true;
                        false
                    } else {
                        // The generation gate and outstanding bound are checked
                        // while the record monitor is held, exactly where Java's
                        // enqueue refuses. A refusal is the retry-exhaustion path,
                        // which records the failed answer without cold metadata.
                        let generation_current =
                            self.gate.is_current(&record.name, record.generation);
                        // A callback can conclude the queued next attempt and
                        // prepare yet another one. That replaces this execution's
                        // pending retry in place, so it does not consume a second
                        // outstanding slot.
                        let replaces_pending = record.retry_due.is_some();
                        // The direct scheduler's outstanding bound does not apply
                        // to queued retries: the engine's per-function and global
                        // pending caps bound those.
                        let has_retry_slot = record.queued
                            || replaces_pending
                            || inner.retry_jobs < self.config.retry_max_outstanding;
                        if generation_current && has_retry_slot {
                            // A callback may prepare a newer retry before the
                            // coordinator published the previous one. Release
                            // that still-record-held reader; a ticket already
                            // handed to the engine owns its own guard.
                            if let Some(previous) = record.retry_queued_input.take() {
                                drop(previous);
                            }
                            record.attempt = record.attempt.saturating_add(1);
                            // Java `resetForRetry`: the next attempt's wait
                            // starts now, and no previous start is carried over.
                            record.attempt_enqueued_at = Instant::now();
                            record.attempt_started_at = None;
                            record.retry_due = due;
                            record.retry_answer = Some(Arc::clone(answer));
                            record.retry_queued_input = queued_guard;
                            record.status = "queued";
                            if !replaces_pending && !record.queued {
                                inner.retry_jobs += 1;
                            }
                            // Java notifies `retried` after preparation and the
                            // generation check, before publication. A direct
                            // retry's scheduler acceptance is also its enqueue;
                            // a queued retry's enqueue is counted only when its
                            // ticket publication succeeds later.
                            retry_observation = Some((
                                record.name.clone(),
                                Some(record.generation),
                                (!record.queued)
                                    .then_some(crate::capacity::ApplicationMetric::Enqueue),
                            ));
                            true
                        } else {
                            // Java publication returns false: queueRejected.
                            // `retried` fires only if the generation was current
                            // at the notification check.
                            drop(queued_guard);
                            retry_observation = Some((
                                record.name.clone(),
                                generation_current.then_some(record.generation),
                                Some(crate::capacity::ApplicationMetric::QueueRejected),
                            ));
                            retry_exhausted = true;
                            false
                        }
                    }
                } else {
                    // The retry could never start before expiry: Java falls
                    // through to the normal completion, keeping this attempt's
                    // cold metadata.
                    false
                }
            } else {
                false
            };

            if prepare_retry {
                (
                    AttemptConclusion::RetryPrepared {
                        queued: record.queued,
                    },
                    Arc::clone(&record.retry_wake),
                )
            } else {
                // Terminal: the retry could never start before expiry, the
                // function generation changed, the direct scheduler is
                // saturated, or the answer was successful/non-retryable. The
                // invocation concludes with this answer.
                record.completed = true;
                queued_terminal = record.queued;
                let retry_was_pending = record.retry_due.take().is_some();
                record.retry_answer = None;
                if let Some(guard) = record.retry_queued_input.take() {
                    // Leaf-safe under the invocation lock.
                    drop(guard);
                }
                let readable = record.readable;
                let name = record.name.clone();
                let generation = record.generation;
                let logical_released = Arc::clone(&record.logical_released);
                let input_references = Arc::clone(&record.input_references);
                let started_at = record.started_at;
                let admitted_at = record.admitted_at;
                let kind = record.kind;
                let attempt_enqueued_at = record.attempt_enqueued_at;
                let attempt_started_at = record.attempt_started_at;
                let idempotency_key = record.idempotency_key.clone();
                let waiters = std::mem::take(&mut record.waiters);
                let wake = Arc::clone(&record.retry_wake);
                if retry_was_pending && !record.queued {
                    inner.retry_jobs = inner.retry_jobs.saturating_sub(1);
                }
                // The key tombstone, outcome archive and logical release are
                // one step under this lock. A retry-enqueue refusal archives
                // the same error/status/headers but no cold metadata, as Java's
                // `retryExhaustedUnderLock` does.
                let terminal_answer = if retry_exhausted {
                    without_cold_start(Arc::clone(answer))
                } else {
                    Arc::clone(answer)
                };
                let settled_at = Instant::now();
                let finished_at = SystemTime::now();
                let active = if retry_exhausted {
                    ActiveTiming::NoAttempt
                } else {
                    ActiveTiming::Attempt(AttemptTiming {
                        enqueued_at: attempt_enqueued_at,
                        started_at: attempt_started_at,
                        cold: terminal_answer.cold_start,
                        init_ms: terminal_answer.init_duration_ms,
                    })
                };
                let timing = publish_terminal(
                    inner,
                    &self.config,
                    execution_id,
                    &name,
                    idempotency_key.as_deref(),
                    readable,
                    &logical_released,
                    &input_references,
                    &terminal_answer,
                    started_at,
                    admitted_at,
                    kind,
                    settled_at,
                    finished_at,
                );
                // Move the name copy already made for `publish_terminal` out
                // with the observation; no extra per-terminal allocation.
                terminal_observation = Some(TerminalObservation {
                    name,
                    generation,
                    completion: Some(completion_disposition(retry_exhausted, &terminal_answer)),
                    timing,
                    active,
                });
                (
                    AttemptConclusion::Terminal {
                        waiters,
                        answer: terminal_answer,
                    },
                    wake,
                )
            }
        };
        let terminal = matches!(conclusion, AttemptConclusion::Terminal { .. });
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        if queued_terminal {
            // A terminal selection reclaims a pending retry ticket now, before
            // the still-held transport drains, so its per-function queue slot
            // is available to the next admission. The engine gate and the
            // adapter callouts run outside the invocation lock.
            self.remove_queued_execution_tickets(execution_id);
        }
        #[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
        let _ = queued_terminal;
        // Observations run outside the invocation monitor. Retry is
        // generation-fenced atomically in the capacity entry; enqueue and
        // queue-rejected are name-scoped, as in the original call sites.
        if let Some((name, generation, publication)) = retry_observation {
            if let Some(generation) = generation {
                self.capacity.record_retry_if_generation(&name, generation);
            }
            if let Some(metric) = publication {
                self.capacity.record_application_metric(&name, metric);
            }
        }
        // Active-completion outcome and terminal timers are generation-fenced
        // atomically. A passive terminal settlement never carries a completion
        // observation, matching the source `completed`/`terminal` distinction.
        if let Some(observation) = terminal_observation {
            self.record_terminal_observation(observation);
        }
        wake.notify_one();
        if terminal {
            self.idempotency_wake.notify_waiters();
        }
        conclusion
    }

    /// Records the existing active-completion counters and the new terminal
    /// timers from one temporary observation, outside the invocation monitor.
    fn record_terminal_observation(&self, observation: TerminalObservation) {
        if let Some(completion) = observation.completion {
            self.capacity.record_completion_if_generation(
                &observation.name,
                observation.generation,
                completion,
            );
        }
        self.capacity.record_terminal_timers_if_generation(
            &observation.name,
            observation.generation,
            observation.timing,
            observation.active,
        );
    }

    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    fn remove_queued_execution_tickets(&self, execution_id: &str) {
        if let Some(queue) = self.queue.get().and_then(Weak::upgrade) {
            queue.remove_execution(execution_id);
        }
    }

    /// Completes the logical outcome from a runtime callback. The caller of
    /// this method sends the returned waiters outside the lock, sharing the
    /// same answer. The live record remains until the physical transport
    /// drains. A retryable failure prepares the next attempt and returns no
    /// waiters.
    pub(crate) fn complete_callback(
        &self,
        execution_id: &str,
        expected_attempt: Option<i32>,
        answer: &Arc<TerminalAnswer>,
    ) -> Waiters {
        match self.conclude_attempt(execution_id, expected_attempt, answer) {
            AttemptConclusion::Terminal { waiters, .. } => waiters,
            AttemptConclusion::RetryPrepared { queued } => {
                // A queued retry must reach the engine immediately, with its
                // `not_before` instant, exactly as Java's `publishRetry` does
                // after the record monitor is released. A direct retry stays
                // parked for its own coordinator's timer.
                #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
                if queued {
                    // A retry publication refusal concludes with the preceding
                    // answer; those waiters must receive that answer, not the
                    // callback answer that triggered the retry.
                    if let Some((answer, waiters)) = self.publish_prepared_retry(execution_id) {
                        for waiter in waiters {
                            let _ = waiter.send(Arc::clone(&answer));
                        }
                    }
                    return Vec::new();
                }
                let _ = queued;
                Vec::new()
            }
            AttemptConclusion::Ignored => Vec::new(),
        }
    }

    /// Completes an attempt from its own transport. Kept for the private-store
    /// regressions; the coordinator calls `conclude_attempt` directly. The
    /// first waiter is returned for the single-waiter fixture path.
    #[cfg(test)]
    fn complete_task(
        &self,
        execution_id: &str,
        expected_attempt: Option<i32>,
        answer: &TerminalAnswer,
    ) -> Option<oneshot::Sender<Arc<TerminalAnswer>>> {
        let answer = Arc::new(answer.clone());
        match self.conclude_attempt(execution_id, expected_attempt, &answer) {
            AttemptConclusion::Terminal { waiters, .. } => waiters.into_iter().next(),
            AttemptConclusion::Ignored | AttemptConclusion::RetryPrepared { .. } => None,
        }
    }

    /// The pending retry's attempt and monotonic due time, if the invocation
    /// has not settled.
    fn pending_retry(&self, execution_id: &str) -> Option<(i32, Instant)> {
        let inner = self.lock_inner();
        let record = inner.live.get(execution_id)?;
        if record.completed {
            return None;
        }
        record.retry_due.map(|due| (record.attempt, due))
    }

    /// Whether the live invocation has reached its monotonic lifetime boundary.
    fn lifetime_expired(&self, execution_id: &str) -> bool {
        let inner = self.lock_inner();
        inner.live.get(execution_id).is_some_and(|record| {
            !record.completed
                && lifetime_elapsed(record.admitted_at, Instant::now(), self.config.max_lifetime)
        })
    }

    /// The generation a live invocation was admitted under, if it has not
    /// settled. The coordinator checks this before acquiring a retry lease.
    fn current_generation(&self, execution_id: &str) -> Option<(String, u64)> {
        let inner = self.lock_inner();
        let record = inner.live.get(execution_id)?;
        if record.completed {
            return None;
        }
        Some((record.name.clone(), record.generation))
    }

    fn generation_is_current(&self, name: &str, generation: u64) -> bool {
        self.gate.is_current(name, generation)
    }

    /// Whether the compiled admission profile owns a retry scheduler that
    /// refuses publication. The core no-feature binary has no engine and keeps
    /// its accepted direct retry scheduling.
    fn retry_refused_by_profile(&self) -> bool {
        #[cfg(feature = "sync-queue")]
        {
            // With the sync module compiled, SYNC_QUEUE retries delegate to its
            // gateway; only DIRECT has no retry scheduler.
            self.config.admission_profile == crate::config::AdmissionProfile::Direct
        }
        #[cfg(all(not(feature = "sync-queue"), feature = "async-queue"))]
        {
            // The async-only artifact has no sync gateway, so SYNC_QUEUE
            // retries have nowhere to go.
            self.config.admission_profile != crate::config::AdmissionProfile::FunctionQueue
        }
        #[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
        {
            false
        }
    }

    /// Transitions a due retry into a physical attempt. Returns `Started` only
    /// when the record still expects this attempt; `Refused` when the function
    /// generation no longer matches; `Changed` when another path (callback or
    /// terminal selection) won the record.
    fn begin_retry(&self, execution_id: &str, expected_attempt: i32) -> RetryStart {
        if self.closed.load(Ordering::SeqCst) {
            // A failed-closed catalog or shutdown must not admit a retry from
            // the old registry.
            return RetryStart::Refused;
        }
        let mut guard = self.lock_inner();
        let inner = &mut *guard;
        let Some(record) = inner.live.get_mut(execution_id) else {
            return RetryStart::Changed;
        };
        if record.completed || record.attempt != expected_attempt || record.retry_due.is_none() {
            return RetryStart::Changed;
        }
        // Preparation-time eligibility does not authorize dispatch after the
        // execution's lifetime: a late timer must not start I/O. It also must
        // not become the previous attempt's failure; maintenance owns the
        // EXECUTION_EXPIRED conclusion.
        if lifetime_elapsed(record.admitted_at, Instant::now(), self.config.max_lifetime) {
            return RetryStart::Expired;
        }
        if !self.gate.is_current(&record.name, record.generation) {
            return RetryStart::Refused;
        }
        record.retry_due = None;
        record.retry_answer = None;
        // `begin_attempt` marks the record running only after the physical
        // reader is acquired, matching Java's open-before-markRunning order.
        inner.retry_jobs = inner.retry_jobs.saturating_sub(1);
        RetryStart::Started
    }

    /// Concludes a retry that could not acquire physical capacity or whose
    /// function generation changed, with the failed answer that triggered it.
    /// This mirrors `AttemptCompletion.concludeExhaustedRetry`: the original
    /// error/status/headers are preserved, no new capacity error is invented.
    fn refuse_retry(
        &self,
        execution_id: &str,
        expected_attempt: i32,
    ) -> Option<(Arc<TerminalAnswer>, Waiters)> {
        let (answer, waiters, wake, name, generation, timing) = {
            let mut guard = self.lock_inner();
            let inner = &mut *guard;
            let record = inner.live.get_mut(execution_id)?;
            if record.completed || record.attempt != expected_attempt {
                return None;
            }
            // An expired execution is concluded by maintenance as
            // EXECUTION_EXPIRED, never with the previous attempt's answer.
            if lifetime_elapsed(record.admitted_at, Instant::now(), self.config.max_lifetime) {
                return None;
            }
            let answer = without_cold_start(record.retry_answer.take()?);
            record.retry_due.take()?;
            record.completed = true;
            if let Some(guard) = record.retry_queued_input.take() {
                // Leaf-safe under the invocation lock.
                drop(guard);
            }
            let readable = record.readable;
            let name = record.name.clone();
            let generation = record.generation;
            let admitted_at = record.admitted_at;
            let kind = record.kind;
            let logical_released = Arc::clone(&record.logical_released);
            let input_references = Arc::clone(&record.input_references);
            let started_at = record.started_at;
            let idempotency_key = record.idempotency_key.clone();
            let waiters = std::mem::take(&mut record.waiters);
            let wake = Arc::clone(&record.retry_wake);
            inner.retry_jobs = inner.retry_jobs.saturating_sub(1);
            let settled_at = Instant::now();
            let finished_at = SystemTime::now();
            let timing = publish_terminal(
                inner,
                &self.config,
                execution_id,
                &name,
                idempotency_key.as_deref(),
                readable,
                &logical_released,
                &input_references,
                &answer,
                started_at,
                admitted_at,
                kind,
                settled_at,
                finished_at,
            );
            // Keep the completed record until the coordinator drains every
            // transport; shutdown uses its task handle to abort an undrained
            // attempt after a logical settlement.
            (answer, waiters, wake, name, generation, timing)
        };
        // A refused retry is `concludeExhaustedRetry`: error only, no attempt
        // timing/start counter; terminal e2e/completion still fire.
        self.record_terminal_observation(TerminalObservation {
            name,
            generation,
            completion: Some(CompletionObservation {
                success: false,
                start: None,
            }),
            timing,
            active: ActiveTiming::NoAttempt,
        });
        wake.notify_one();
        self.idempotency_wake.notify_waiters();
        Some((answer, waiters))
    }

    /// Publishes a queued admission's key claim after the engine accepted the
    /// ticket. Java's `Fresh.publishAdmission` runs after `admitIfNew`; a record
    /// that already settled is moved straight to the terminal tombstone under
    /// the same lock, so no published key is ever observable alongside a
    /// vanished execution.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn publish_queued_claim(
        &self,
        execution_id: &str,
        name: &str,
        key: &str,
        claim_token: &str,
    ) -> Result<(), AdmissionError> {
        let mut inner = self.lock_inner();
        let now = Instant::now();
        if inner
            .idempotency
            .publish_claim(name, key, claim_token, execution_id, now)
            .is_err()
        {
            return Err(AdmissionError::ClaimLost);
        }
        let terminal = inner
            .live
            .get(execution_id)
            .is_none_or(|record| record.completed);
        if terminal {
            inner
                .idempotency
                .mark_terminal(name, key, execution_id, now);
        }
        drop(inner);
        self.idempotency_wake.notify_waiters();
        Ok(())
    }

    /// Takes the retry prepared by `conclude_attempt` exactly once. A concurrent
    /// callback may already have published or replaced it; the caller then gets
    /// `None` and does nothing.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    fn take_prepared_retry(&self, execution_id: &str) -> Option<PreparedQueuedRetry> {
        let mut inner = self.lock_inner();
        let record = inner.live.get_mut(execution_id)?;
        if record.completed {
            return None;
        }
        let due = record.retry_due.take()?;
        let answer = record.retry_answer.take()?;
        let guard = record.retry_queued_input.take()?;
        let prepared = PreparedQueuedRetry {
            attempt: record.attempt,
            due,
            guard,
            answer,
            name: record.name.clone(),
            generation: record.generation,
            queue_size: record.queue_size,
            ownership: record.ownership.clone()?,
            grant_tx: record.grant_tx.clone()?,
        };
        Some(prepared)
    }

    /// Publishes one prepared queued retry with its `not_before` instant, as
    /// Java's `AttemptCompletion.publishRetry` does after releasing the record
    /// monitor. A refusal releases the queued reader and concludes with the
    /// triggering answer, never an invented capacity error.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    fn publish_prepared_retry(&self, execution_id: &str) -> Option<(Arc<TerminalAnswer>, Waiters)> {
        let prepared = self.take_prepared_retry(execution_id)?;
        let Some(runtime) = self.queue.get().and_then(Weak::upgrade) else {
            drop(prepared.guard);
            return self.conclude_retry_refusal(execution_id, prepared.attempt, &prepared.answer);
        };
        let Some(ownership) = prepared.ownership.upgrade() else {
            drop(prepared.guard);
            return self.conclude_retry_refusal(execution_id, prepared.attempt, &prepared.answer);
        };
        let Ok(generation) = FunctionGeneration::new(&prepared.name, prepared.generation) else {
            drop(prepared.guard);
            return self.conclude_retry_refusal(execution_id, prepared.attempt, &prepared.answer);
        };
        let ticket = crate::queue::QueuedTicket::new(prepared.guard, ownership, prepared.grant_tx);
        let cap = prepared.queue_size.max(1) as usize;
        #[cfg(test)]
        {
            let before_enqueue = self.before_retry_enqueue.lock().unwrap().take();
            if let Some(before_enqueue) = before_enqueue {
                before_enqueue();
            }
        }
        // SYNC_QUEUE retries delegate to the sync gateway, which applies the
        // fresh deadline, depth/estimate gate and delayed-retry TIMEOUT refusal.
        // The immutable profile is the gate; the mutable enabled flag is not
        // consulted. FUNCTION_QUEUE keeps the existing engine admission.
        #[cfg(feature = "sync-queue")]
        let (published, policy_rejection): (bool, bool) =
            if self.config.admission_profile == crate::config::AdmissionProfile::SyncQueue {
                match runtime.sync_enqueue_retry(
                    execution_id,
                    prepared.attempt,
                    &prepared.name,
                    prepared.queue_size,
                    prepared.generation,
                    prepared.due,
                    ticket,
                ) {
                    Ok(()) => (true, false),
                    // A source rejection is a policy false return; an
                    // arithmetic/identity failure is generic and counts nowhere.
                    Err(crate::queue::SyncEnqueueError::Rejected(_)) => (false, true),
                    Err(crate::queue::SyncEnqueueError::Refused) => (false, false),
                }
            } else {
                match runtime.enqueue(
                    execution_id,
                    prepared.attempt,
                    generation,
                    prepared.due,
                    ticket,
                    cap,
                ) {
                    Ok(()) => (true, false),
                    Err(_) => (false, true),
                }
            };
        #[cfg(not(feature = "sync-queue"))]
        let (published, policy_rejection): (bool, bool) = match runtime.enqueue(
            execution_id,
            prepared.attempt,
            generation,
            prepared.due,
            ticket,
            cap,
        ) {
            Ok(()) => (true, false),
            Err(_) => (false, true),
        };
        if published {
            // Java's retry publication success counts `enqueue` after the
            // prepared `retried` notification.
            self.capacity.record_application_metric(
                &prepared.name,
                crate::capacity::ApplicationMetric::Enqueue,
            );
            // The engine clock callback may have advanced or terminated the
            // record while this ticket was being admitted. A ticket for a
            // superseded attempt must not occupy a queue slot next to the
            // newer attempt's ticket.
            if !self.retry_publication_is_current(execution_id, prepared.attempt) {
                runtime.remove_ticket(execution_id, prepared.attempt);
            }
            None
        } else {
            if policy_rejection {
                self.capacity.record_application_metric(
                    &prepared.name,
                    crate::capacity::ApplicationMetric::QueueRejected,
                );
            }
            self.conclude_retry_refusal(execution_id, prepared.attempt, &prepared.answer)
        }
    }

    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    fn retry_publication_is_current(&self, execution_id: &str, attempt: i32) -> bool {
        let inner = self.lock_inner();
        inner
            .live
            .get(execution_id)
            .is_some_and(|record| !record.completed && record.attempt == attempt)
    }

    /// Concludes a queued retry whose publication was refused. The preceding
    /// attempt's error/status/headers are preserved without cold metadata,
    /// matching `concludeExhaustedRetry`.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    fn conclude_retry_refusal(
        &self,
        execution_id: &str,
        expected_attempt: i32,
        answer: &Arc<TerminalAnswer>,
    ) -> Option<(Arc<TerminalAnswer>, Waiters)> {
        let terminal_answer = without_cold_start(Arc::clone(answer));
        let (waiters, wake, name, generation, timing) = {
            let mut inner = self.lock_inner();
            let record = inner.live.get_mut(execution_id)?;
            if record.completed || record.attempt != expected_attempt {
                return None;
            }
            record.completed = true;
            let retry_was_pending = record.retry_due.take().is_some();
            record.retry_answer = None;
            if let Some(guard) = record.retry_queued_input.take() {
                // Leaf-safe under the invocation lock.
                drop(guard);
            }
            let readable = record.readable;
            let name = record.name.clone();
            let generation = record.generation;
            let admitted_at = record.admitted_at;
            let kind = record.kind;
            let logical_released = Arc::clone(&record.logical_released);
            let input_references = Arc::clone(&record.input_references);
            let started_at = record.started_at;
            let idempotency_key = record.idempotency_key.clone();
            let waiters = std::mem::take(&mut record.waiters);
            let wake = Arc::clone(&record.retry_wake);
            let _ = retry_was_pending;
            let settled_at = Instant::now();
            let finished_at = SystemTime::now();
            let timing = publish_terminal(
                &mut inner,
                &self.config,
                execution_id,
                &name,
                idempotency_key.as_deref(),
                readable,
                &logical_released,
                &input_references,
                &terminal_answer,
                started_at,
                admitted_at,
                kind,
                settled_at,
                finished_at,
            );
            (waiters, wake, name, generation, timing)
        };
        // Retry publication refusal is the source retry-exhaustion conclusion:
        // error only, no cold/warm; terminal e2e/completion still fire.
        self.record_terminal_observation(TerminalObservation {
            name,
            generation,
            completion: Some(CompletionObservation {
                success: false,
                start: None,
            }),
            timing,
            active: ActiveTiming::NoAttempt,
        });
        wake.notify_one();
        self.idempotency_wake.notify_waiters();
        // A refused retry publication can leave an earlier retry ticket in the
        // engine. The terminal conclusion reclaims that per-function slot now,
        // before the still-held transport drains.
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        self.remove_queued_execution_tickets(execution_id);
        Some((terminal_answer, waiters))
    }

    /// Opens the physical input for an engine-granted attempt under the record
    /// monitor, before the queued reader is released. The physical guard is
    /// returned to the adapter and travels with the grant; a refusal releases
    /// the queued reader and lets the adapter conclude warm
    /// `INPUT_CAPACITY_EXHAUSTED`.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn prepare_queued_attempt(
        &self,
        execution_id: &str,
        attempt: i32,
        ticket: &crate::queue::QueuedTicket,
    ) -> PreparedQueuedAttempt {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            ticket.take_queued_input();
            return PreparedQueuedAttempt::Stale;
        }
        let Some(record) = inner.live.get_mut(execution_id) else {
            ticket.take_queued_input();
            return PreparedQueuedAttempt::Stale;
        };
        if record.completed
            || record.attempt != attempt
            || lifetime_elapsed(record.admitted_at, Instant::now(), self.config.max_lifetime)
        {
            ticket.take_queued_input();
            return PreparedQueuedAttempt::Stale;
        }
        let Some(queued) = ticket.take_queued_input() else {
            return PreparedQueuedAttempt::Stale;
        };
        match record.input_references.retain() {
            Ok(physical) => {
                record.status = "running";
                record.attempt_started_at = Some(Instant::now());
                // Leaf-safe under the invocation lock; the physical reader is
                // already counted, so the queued reader can be returned now.
                drop(queued);
                PreparedQueuedAttempt::Grant(physical)
            }
            Err(error) => {
                drop(queued);
                PreparedQueuedAttempt::Refused(error)
            }
        }
    }

    /// Revalidates an attempt after a scheduler grant or a provider wait.
    /// This does not acquire another reader or start another attempt.
    #[cfg(any(
        feature = "async-queue",
        feature = "sync-queue",
        all(test, unix),
        feature = "container-deployment-provider",
        all(feature = "containerd-backend", target_os = "linux")
    ))]
    fn live_attempt_admitted_at(&self, execution_id: &str, attempt: i32) -> Option<Instant> {
        if self.closed.load(Ordering::SeqCst) {
            return None;
        }
        let inner = self.lock_inner();
        let record = inner.live.get(execution_id)?;
        (!record.completed
            && record.attempt == attempt
            && !lifetime_elapsed(record.admitted_at, Instant::now(), self.config.max_lifetime))
        .then_some(record.admitted_at)
    }

    /// Concludes a queued attempt that failed before transport dispatch
    /// (queue expiry, removal or rejected submission). These lifecycle
    /// failures settle once and never enter the retry policy, matching
    /// `ExecutionStore.concludeQueued`.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn conclude_queued_terminal(
        &self,
        execution_id: &str,
        expected_attempt: i32,
        answer: &Arc<TerminalAnswer>,
    ) -> Waiters {
        let (waiters, wake, name, generation, timing) = {
            let mut inner = self.lock_inner();
            let Some(record) = inner.live.get_mut(execution_id) else {
                return Vec::new();
            };
            if record.completed || record.attempt != expected_attempt {
                return Vec::new();
            }
            record.completed = true;
            let retry_was_pending = record.retry_due.take().is_some();
            record.retry_answer = None;
            if let Some(guard) = record.retry_queued_input.take() {
                // Leaf-safe under the invocation lock.
                drop(guard);
            }
            let readable = record.readable;
            let name = record.name.clone();
            let generation = record.generation;
            let admitted_at = record.admitted_at;
            let kind = record.kind;
            let logical_released = Arc::clone(&record.logical_released);
            let input_references = Arc::clone(&record.input_references);
            let started_at = record.started_at;
            let idempotency_key = record.idempotency_key.clone();
            let waiters = std::mem::take(&mut record.waiters);
            let wake = Arc::clone(&record.retry_wake);
            let _ = retry_was_pending;
            let settled_at = Instant::now();
            let finished_at = SystemTime::now();
            let timing = publish_terminal(
                &mut inner,
                &self.config,
                execution_id,
                &name,
                idempotency_key.as_deref(),
                readable,
                &logical_released,
                &input_references,
                answer,
                started_at,
                admitted_at,
                kind,
                settled_at,
                finished_at,
            );
            (waiters, wake, name, generation, timing)
        };
        // Passive queue expiry/removal/rejection: no active attempt timers,
        // but the terminal e2e and completion series still fire once.
        self.record_terminal_observation(TerminalObservation {
            name,
            generation,
            completion: None,
            timing,
            active: ActiveTiming::NoAttempt,
        });
        wake.notify_one();
        self.idempotency_wake.notify_waiters();
        waiters
    }

    /// True once the record selected a terminal outcome or vanished.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn execution_finished(&self, execution_id: &str) -> bool {
        let inner = self.lock_inner();
        inner
            .live
            .get(execution_id)
            .is_none_or(|record| record.completed)
    }

    /// Retires every waiting retry admitted under `function`, mirroring
    /// `ExecutorBackedInvocationEnqueuer.onRemove`: the job is cancelled now,
    /// not when its timer eventually fires. The invocation concludes with the
    /// failed answer that triggered the retry. A retry already dispatched is
    /// not in the waiting set and is left to its transport.
    pub fn retire_function(&self, function: &str) {
        let mut notifications = Vec::new();
        let mut timer_observations = Vec::new();
        let mut wakes = Vec::new();
        let mut settled_any = false;
        {
            let mut guard = self.lock_inner();
            let inner = &mut *guard;
            let ids: Vec<String> = inner
                .live
                .iter()
                .filter(|(_, record)| {
                    !record.completed
                        && record.name == function
                        && record.retry_due.is_some()
                        && !self.gate.is_current(&record.name, record.generation)
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                let Some(record) = inner.live.get_mut(&id) else {
                    continue;
                };
                // A registration may have completed between the registry
                // removal and this notification; only retries whose generation
                // is no longer current are retired.
                if record.completed
                    || record.retry_due.is_none()
                    || self.gate.is_current(&record.name, record.generation)
                {
                    continue;
                }
                let Some(answer) = record.retry_answer.take() else {
                    continue;
                };
                let answer = without_cold_start(answer);
                record.retry_due = None;
                record.completed = true;
                if let Some(guard) = record.retry_queued_input.take() {
                    // Leaf-safe under the invocation lock.
                    drop(guard);
                }
                let readable = record.readable;
                let name = record.name.clone();
                let generation = record.generation;
                let admitted_at = record.admitted_at;
                let kind = record.kind;
                let logical_released = Arc::clone(&record.logical_released);
                let input_references = Arc::clone(&record.input_references);
                let started_at = record.started_at;
                let idempotency_key = record.idempotency_key.clone();
                let waiters = std::mem::take(&mut record.waiters);
                let wake = Arc::clone(&record.retry_wake);
                if !record.queued {
                    inner.retry_jobs = inner.retry_jobs.saturating_sub(1);
                }
                let settled_at = Instant::now();
                let finished_at = SystemTime::now();
                let timing = publish_terminal(
                    inner,
                    &self.config,
                    &id,
                    &name,
                    idempotency_key.as_deref(),
                    readable,
                    &logical_released,
                    &input_references,
                    &answer,
                    started_at,
                    admitted_at,
                    kind,
                    settled_at,
                    finished_at,
                );
                // A retired retry records no active attempt timers, but its
                // terminal e2e/completion still fire even with no waiter.
                timer_observations.push(TerminalObservation {
                    name,
                    generation,
                    completion: None,
                    timing,
                    active: ActiveTiming::NoAttempt,
                });
                if !waiters.is_empty() {
                    notifications.push((waiters, Arc::clone(&answer)));
                }
                wakes.push(wake);
                settled_any = true;
            }
        }
        // Drain every undispatched engine ticket of a retired generation. A
        // delayed deletion notification must not withdraw a replacement
        // generation's queued work; the adapter's `removed` callout runs outside
        // both the invocation lock and the engine gate.
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        if let Some(queue) = self.queue.get().and_then(Weak::upgrade) {
            queue.remove_inactive_for(function);
            // Estimator history belongs to the same retirement. This hook is
            // invoked inside the catalog's owned post-commit transaction, so a
            // cancelled caller cannot skip it. Removal is a leaf mutex
            // operation with no callbacks.
            #[cfg(feature = "sync-queue")]
            queue.function_removed(function);
        }
        for wake in wakes {
            wake.notify_one();
        }
        if settled_any {
            self.idempotency_wake.notify_waiters();
        }
        for observation in timer_observations {
            self.record_terminal_observation(observation);
        }
        for (waiters, answer) in notifications {
            for waiter in waiters {
                let _ = waiter.send(Arc::clone(&answer));
            }
        }
    }

    /// Removes expired outcomes and administratively expires stuck live records.
    ///
    /// A record whose logical outcome was already selected by a callback is no
    /// longer live: Java's store removes it from `inFlight` at settle. Its
    /// physical transport is bounded by the dispatch deadline and is cancelled
    /// by shutdown, so the administrative lifetime does not apply to it.
    fn sweep(&self) {
        self.sweep_at(Instant::now());
    }

    /// Sweep with a caller-supplied monotonic instant. Production passes
    /// `Instant::now()`; deterministic tests pass a controlled instant so
    /// sub-millisecond retention boundaries do not depend on sleeps.
    fn sweep_at(&self, now: Instant) {
        let max_lifetime = self.config.max_lifetime;
        let mut inner = self.lock_inner();
        // Expired key bindings release their slots without waiting for a
        // request on that key. The sweep is a bounded scan, not an index.
        let idempotency_released = inner.idempotency.sweep(now);
        let expired_outcomes: Vec<String> = inner
            .outcomes
            .iter()
            .filter(|(_, outcome)| outcome.expires_at.is_some_and(|deadline| deadline <= now))
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired_outcomes {
            if let Some(outcome) = inner.outcomes.remove(&id) {
                inner.outcome_bytes = inner.outcome_bytes.saturating_sub(outcome.weight);
            }
        }
        let now_system = SystemTime::now();
        let expired_live: Vec<String> = inner
            .live
            .iter()
            .filter(|(_, record)| {
                !record.completed && lifetime_elapsed(record.admitted_at, now, max_lifetime)
            })
            .map(|(id, _)| id.clone())
            .collect();
        let mut notifications = Vec::new();
        let mut terminal_observations = Vec::new();
        let mut settled_any = false;
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        let mut engine_removals = Vec::new();
        for id in expired_live {
            if let Some(mut record) = inner.live.remove(&id) {
                #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
                engine_removals.push(id.clone());
                // Administrative expiry is a logical settlement too: the
                // execution admission is released now; the physical input and
                // concurrency follow the aborted transport's ownership drop.
                // A waiting retry job is retired with the record.
                if record.retry_due.take().is_some() && !record.queued {
                    inner.retry_jobs = inner.retry_jobs.saturating_sub(1);
                }
                record.retry_answer = None;
                if let Some(guard) = record.retry_queued_input.take() {
                    // Leaf-safe under the invocation lock.
                    drop(guard);
                }
                if let Some(task) = record.task.take() {
                    task.abort();
                }
                let answer = Arc::new(TerminalAnswer::error(
                    "EXECUTION_EXPIRED",
                    "Execution exceeded its maximum lifetime before a dispatch outcome arrived"
                        .into(),
                    None,
                ));
                let waiters = std::mem::take(&mut record.waiters);
                let generation = record.generation;
                let admitted_at = record.admitted_at;
                let kind = record.kind;
                let timing = publish_terminal(
                    &mut inner,
                    &self.config,
                    &id,
                    &record.name,
                    record.idempotency_key.as_deref(),
                    record.readable,
                    &record.logical_released,
                    &record.input_references,
                    &answer,
                    record.started_at,
                    admitted_at,
                    kind,
                    now,
                    now_system,
                );
                // Administrative expiry is an active conclusion: error only,
                // no cold/warm; terminal e2e/completion still fire. Carry the
                // existing name out of the monitor even when there is no waiter.
                terminal_observations.push(TerminalObservation {
                    name: record.name,
                    generation,
                    completion: Some(CompletionObservation {
                        success: false,
                        start: None,
                    }),
                    timing,
                    active: ActiveTiming::NoAttempt,
                });
                notifications.push((waiters, answer));
                settled_any = true;
            }
        }
        // A completed record normally removes itself when its task ends. If the
        // task panicked before that, its ownership has already been dropped by
        // unwinding; only the bookkeeping record is left.
        let finished: Vec<String> = inner
            .live
            .iter()
            .filter(|(_, record)| {
                record.completed && record.task.as_ref().is_some_and(JoinHandle::is_finished)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in finished {
            inner.live.remove(&id);
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            engine_removals.push(id);
        }
        compact_outcome_order(&mut inner);
        drop(inner);
        // Removing engine tickets takes the engine gate and may run the adapter's
        // `removed` callout; both happen outside the invocation lock. A record
        // removed here has already settled logically, so the callout only
        // releases a retained queued reference.
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
        if let Some(queue) = self.queue.get().and_then(Weak::upgrade) {
            for id in engine_removals {
                queue.remove_execution(&id);
            }
        }
        if idempotency_released > 0 || settled_any {
            self.idempotency_wake.notify_waiters();
        }
        for observation in terminal_observations {
            // Recorded even with zero waiters: `handleAdministrativeExpiry`
            // counts the fabricated EXECUTION_EXPIRED error once.
            self.record_terminal_observation(observation);
        }
        for (waiters, answer) in notifications {
            for waiter in waiters {
                let _ = waiter.send(Arc::clone(&answer));
            }
        }
    }

    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    pub(crate) fn waiter_execution_node(&self, execution_id: &str) -> Option<Arc<str>> {
        let inner = self.lock_inner();
        if let Some(node) = inner
            .live
            .get(execution_id)
            .and_then(|record| record.last_execution_node.as_ref())
        {
            return Some(Arc::clone(node));
        }
        // A terminal attempt can finish and drain while the waiter is expiring.
        // Use the existing outcome without extending its retention.
        let outcome = inner.outcomes.get(execution_id)?;
        if outcome
            .expires_at
            .is_some_and(|deadline| deadline <= Instant::now())
        {
            return None;
        }
        match &outcome.answer.offload_metadata {
            Some(OffloadMetadata::ExecutionNode(node)) => Some(Arc::clone(node)),
            _ => None,
        }
    }

    /// Snapshots the public status lifecycle under one lock acquisition.
    ///
    /// The archived outcome is the public terminal view. A callback-settled
    /// record may still be physically draining in `live`; it must not leak a
    /// "running" status after the outcome was selected. A settled record whose
    /// outcome was declined or evicted has no public status, matching Java's
    /// removal from `inFlight`.
    pub(crate) fn status_snapshot(&self, execution_id: &str) -> Option<ExecutionStatusSnapshot> {
        self.sweep();
        let inner = self.lock_inner();
        if let Some(outcome) = inner.outcomes.get(execution_id) {
            return Some(ExecutionStatusSnapshot::Terminal {
                execution_id: execution_id.to_string(),
                answer: Arc::clone(&outcome.answer),
                started_at: outcome.started_at,
                finished_at: outcome.finished_at,
            });
        }
        let record = inner.live.get(execution_id)?;
        if record.completed {
            return None;
        }
        Some(ExecutionStatusSnapshot::Live {
            execution_id: execution_id.to_string(),
            status: record.status,
            started_at: record.started_at,
        })
    }

    /// Owned public DTO convenience. The deep conversion runs after the
    /// lifecycle lock is released and is not used by the HTTP delivery path.
    pub fn status(&self, execution_id: &str) -> Option<ExecutionStatus> {
        self.status_snapshot(execution_id)
            .map(ExecutionStatusSnapshot::into_owned)
    }

    pub(crate) fn sweep_now(&self) {
        self.sweep();
    }

    /// Observation-only counters. A snapshot does not run retention maintenance:
    /// status reads and the background sweep do, so a metrics scrape cannot
    /// silently repair an expired outcome or a stuck live record.
    pub fn snapshot(&self) -> InvocationSnapshot {
        let mut snapshot = {
            let inner = self.lock_inner();
            InvocationSnapshot {
                // `execution_in_flight_records` keeps its Java meaning: records that
                // have not selected a terminal outcome. A callback-settled record
                // still draining its transport is counted by the reservation and
                // concurrency gauges, not by the live-record gauge.
                live: inner
                    .live
                    .values()
                    .filter(|record| !record.completed)
                    .count(),
                executions_global: inner.executions_global,
                executions_by_name: inner
                    .executions_by_name
                    .iter()
                    .map(|(name, count)| (name.clone(), *count))
                    .collect(),
                input_bytes_global: inner.input_bytes_global,
                input_bytes_by_name: inner
                    .input_bytes_by_name
                    .iter()
                    .map(|(name, count)| (name.clone(), *count))
                    .collect(),
                waiters_global: inner.waiters_global,
                waiters_by_name: inner
                    .waiters_by_name
                    .iter()
                    .map(|(name, count)| (name.clone(), *count))
                    .collect(),
                concurrency_by_generation: BTreeMap::new(),
                outcomes: inner.outcomes.len(),
                outcome_bytes: inner.outcome_bytes,
                outcome_order_len: inner.outcome_order.len(),
                retry_waiting: inner.retry_jobs,
                idempotency_keys_held: inner.idempotency.occupied(),
                idempotency_key_budget_rejections: inner.idempotency.rejections(),
                input_references: self.input_references_gauge.load(Ordering::Relaxed),
            }
        };
        // Diagnostic only: sampled from the capacity authority after the
        // invocation lock is released. It is not an admission decision and is
        // not atomic with the other resource classes.
        snapshot.concurrency_by_generation = self.capacity.in_flight_by_generation_id();
        snapshot
    }

    /// Spawns the detached execution coordinator. The ownership guard is moved
    /// into the task so the logical admission and canonical input bytes live
    /// until every physical attempt has drained.
    pub(crate) fn spawn_execution(
        self: &Arc<Self>,
        mut context: ExecutionContext,
        ownership: ExecutionOwnership,
        waiter: oneshot::Sender<Arc<TerminalAnswer>>,
        claim: Option<&mut KeyedClaimGuard>,
    ) -> Result<(), AdmissionError> {
        let execution_id = context.execution_id.clone();
        let generation = context.generation;
        let started_at = context.started_at;
        let concurrency = context.dispatch.concurrency;
        let name = ownership.name.clone();
        let idempotency_key = claim.as_ref().map(|claim| claim.key.clone());
        let claim_token = claim.as_ref().map(|claim| claim.token.clone());
        let readable = context.kind.readable_with_key(idempotency_key.is_some());
        let wake = Arc::new(Notify::new());
        // Capacity is acquired before publication, mirroring Java's admission
        // action preceding publishAdmission. A refusal therefore leaves the
        // claim pending for the RAII guard to abandon, never a published
        // binding with no live record.
        let first_slot = if context.input.bypasses_local_capacity() {
            None
        } else {
            match self.try_concurrency_direct(&name, concurrency) {
                Ok(slot) => {
                    context.input.resolve_local_first(None);
                    Some(slot)
                }
                Err(AdmissionError::Saturated)
                    if context
                        .input
                        .resolve_local_first(Some(crate::capacity::OffloadTrigger::Depth)) =>
                {
                    None
                }
                Err(error) => return Err(error),
            }
        };
        let max_retries = if context.input.bypasses_local_capacity() {
            0
        } else {
            context.dispatch.max_retries
        };
        if let Err(error) = self.insert_live(
            &execution_id,
            &name,
            generation,
            max_retries,
            started_at,
            ownership.logical_released(),
            ownership.input_references(),
            Arc::clone(&wake),
            Some(waiter),
            readable,
            idempotency_key.as_deref(),
            claim_token.as_deref(),
            context.kind,
        ) {
            drop(first_slot);
            return Err(error);
        }
        if let Some(claim) = claim {
            claim.mark_published();
        }
        let shared = Arc::clone(self);
        // The canonical input ownership is shared by the coordinator and every
        // physical transport, so cancellation cannot free it before the
        // transport future is dropped.
        let ownership = Arc::new(ownership);
        // Attach ownership before allowing any upstream I/O. Otherwise expiry
        // can remove a record before its cancellation handle has been installed.
        let (start_tx, start_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            if start_rx.await.is_err() {
                drop(first_slot);
                drop(ownership);
                return;
            }
            run_execution(shared, context, ownership, first_slot, wake).await;
        });
        if !self.attach_task(&execution_id, task) {
            self.cleanup_spawned_admission(&execution_id, &name, idempotency_key.as_deref());
            return Err(AdmissionError::Closed);
        }
        if start_tx.send(()).is_err() {
            self.cleanup_spawned_admission(&execution_id, &name, idempotency_key.as_deref());
            return Err(AdmissionError::Closed);
        }
        Ok(())
    }

    /// Undoes a published admission that could not be attached or started. The
    /// execution never ran, so the published binding becomes explicitly
    /// reclaimable rather than being inferred abandoned from its absence.
    pub(crate) fn cleanup_spawned_admission(
        &self,
        execution_id: &str,
        name: &str,
        idempotency_key: Option<&str>,
    ) {
        {
            let mut inner = self.lock_inner();
            inner.live.remove(execution_id);
            if let Some(key) = idempotency_key {
                inner
                    .idempotency
                    .mark_reclaimable(name, key, execution_id, Instant::now());
            }
        }
        self.idempotency_wake.notify_waiters();
    }

    /// Java-compatible initial direct acquisition by function name. The lease
    /// may belong to a replacement generation; the logical execution identity is
    /// never rebound to it.
    pub(crate) fn try_concurrency_direct(
        &self,
        name: &str,
        configured: i32,
    ) -> Result<DispatchLease, AdmissionError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AdmissionError::Closed);
        }
        self.capacity
            .try_acquire_direct(name, configured)
            .ok_or(AdmissionError::Saturated)
    }

    /// Retry acquisition by the immutable logical admission generation. The
    /// current lifecycle configured/effective limit is authoritative.
    fn try_concurrency_generation(
        &self,
        name: &str,
        generation: u64,
    ) -> Result<DispatchLease, AdmissionError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(AdmissionError::Closed);
        }
        let generation =
            FunctionGeneration::new(name, generation).map_err(|_| AdmissionError::Saturated)?;
        self.capacity
            .try_acquire(&generation, || {})
            .ok_or(AdmissionError::Saturated)
    }

    /// Cancels every owned execution and drops retained state. Callers waiting
    /// on a detached execution are released by the connection shutdown that
    /// follows within the configured drain deadline.
    pub fn begin_shutdown(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let mut handles = Vec::new();
        {
            let mut inner = self.lock_inner();
            let live: Vec<LiveExecution> = inner.live.drain().map(|(_, record)| record).collect();
            for mut record in live {
                // Shutdown concludes the logical execution for records that had
                // not settled; physical input/concurrency are released by the
                // coordinator's ownership drop after it drains its transports.
                if record.retry_due.take().is_some() && !record.queued {
                    inner.retry_jobs = inner.retry_jobs.saturating_sub(1);
                }
                record.retry_answer = None;
                if let Some(guard) = record.retry_queued_input.take() {
                    // Leaf-safe under the invocation lock.
                    drop(guard);
                }
                release_logical_execution(&mut inner, &record.name, &record.logical_released);
                // The logical settlement closes the canonical base owner; the
                // drained transport drops its physical guard and the ownership
                // guard releases the input reservation.
                record.input_references.release_base();
                if let Some(task) = record.task.take() {
                    // Wake the coordinator so it observes the closed state and
                    // drains its JoinSet; the handle is joined by the caller.
                    record.retry_wake.notify_one();
                    handles.push(task);
                }
            }
            inner.outcomes.clear();
            inner.outcome_order.clear();
            inner.outcome_bytes = 0;
            // Closed admission is set before this drain, so no new pending
            // claim can be inserted after the clear. Waiters on keyed lookups
            // are woken to observe the closed state.
            inner.idempotency.clear();
        }
        self.shutdown_handles
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend(handles);
        self.idempotency_wake.notify_waiters();
    }

    /// Takes the coordinator handles retained by shutdown. The caller awaits
    /// them so physical attempt ownership is observed, not merely aborted.
    pub(crate) fn take_shutdown_handles(&self) -> Vec<JoinHandle<()>> {
        std::mem::take(
            &mut *self
                .shutdown_handles
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

/// A fresh keyed admission's pending claim. Publication happens under the
/// invocation lock in `insert_live`; if any validation, admission, spawn or
/// cancellation path drops the guard before that, the pending claim is
/// abandoned with its fenced token. A stale guard cannot debit a newer claim.
#[derive(Debug)]
pub(crate) struct KeyedClaimGuard {
    shared: Arc<InvocationShared>,
    function: String,
    pub(crate) key: String,
    pub(crate) token: String,
    published: bool,
}

impl KeyedClaimGuard {
    pub(crate) fn mark_published(&mut self) {
        self.published = true;
    }
}

impl Drop for KeyedClaimGuard {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        {
            let mut inner = self.shared.lock_inner();
            inner
                .idempotency
                .abandon_claim(&self.function, &self.key, &self.token, Instant::now());
        }
        self.shared.idempotency_wake.notify_waiters();
    }
}

/// The canonical input owned by one execution.
///
/// A fresh sync admission's local-first payload for the ordinary pressure hop.
///
/// EXTERNAL/DEPLOYMENT reuse the already serialized upstream body. LOCAL keeps
/// only the raw lexeme plus the deferred envelope inputs, so the live admission
/// never retains a second payload representation; the upstream body is built
/// only when the sync gateway actually refuses for pressure.
#[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
#[derive(Debug, Clone)]
pub enum OrdinaryPressureInput {
    Forwarded(Bytes),
    Local {
        input: Arc<RawValue>,
        metadata: Option<BTreeMap<String, String>>,
        headers: BTreeMap<String, String>,
    },
}

#[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
#[derive(Debug, Clone)]
pub struct OrdinaryPressure {
    pub(crate) input: OrdinaryPressureInput,
    pub(crate) forward: crate::offload_http::OrdinaryCloudForward,
}

/// EXTERNAL retains the serialized upstream body; LOCAL retains the exact raw
/// input lexeme that becomes the identity output. The two modes never share a
/// payload, so an EXTERNAL execution does not also retain a second copy of its
/// input and a LOCAL execution never builds an upstream body.
#[derive(Debug, Clone)]
pub enum DispatchInput {
    External(Bytes),
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    TerminalCloudHttp(Bytes),
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    TerminalCloudEcho(Arc<RawValue>),
    #[cfg(any(
        offload_one_shot,
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    PlannedLocal(Bytes, crate::offload_invocation::RouteFence),
    #[cfg(any(
        offload_one_shot,
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    PlannedRemote(Bytes, Box<crate::offload_invocation::TerminalForward>),
    /// A generation-checked ordinary hop. Unlike `PlannedRemote`, it carries no
    /// one-shot epoch fence.
    #[cfg(feature = "ordinary-offload-preview")]
    PlannedOrdinaryCloud(Bytes, Box<crate::offload_http::OrdinaryCloudForward>),
    /// A fresh sync admission that starts local and becomes
    /// `PlannedOrdinaryCloud` only when the sync gateway refuses for DEPTH or
    /// EST_WAIT. TIMEOUT and every other refusal keep the local path.
    #[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
    PlannedOrdinaryPressure(Box<OrdinaryPressure>),
    #[cfg(any(
        offload_one_shot,
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    PlannedLocalThenCloud(Bytes, Box<crate::offload_invocation::TerminalForward>),
    Local(Arc<RawValue>),
}

impl DispatchInput {
    pub(crate) fn bypasses_local_capacity(&self) -> bool {
        match self {
            #[cfg(any(
                offload_one_shot,
                all(test, unix, feature = "forecasting", offload_profiles)
            ))]
            Self::PlannedRemote(..) => true,
            #[cfg(feature = "ordinary-offload-preview")]
            Self::PlannedOrdinaryCloud(..) => true,
            _ => false,
        }
    }

    /// Resolve a local-first route at admission, before it reaches any transport.
    pub(crate) fn resolve_local_first(
        &mut self,
        offload: Option<crate::capacity::OffloadTrigger>,
    ) -> bool {
        #[cfg(any(
            offload_one_shot,
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        if let Self::PlannedLocalThenCloud(body, forward) = self {
            *self = if let Some(trigger) = offload {
                let mut forward = forward.clone();
                forward.trigger = trigger;
                Self::PlannedRemote(body.clone(), forward)
            } else {
                Self::PlannedLocal(body.clone(), forward.fence.clone())
            };
            return true;
        }
        let _ = offload;
        false
    }

    pub(crate) fn ordinary_offloaded_target(&self) -> Option<&str> {
        #[cfg(feature = "ordinary-offload-preview")]
        if let Self::PlannedOrdinaryCloud(_, forward) = self {
            return Some(forward.target.as_str());
        }
        None
    }

    /// Resolve an ordinary candidate only at the sync gateway's pressure decision.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn resolve_ordinary_pressure(
        &mut self,
        offload: Option<crate::capacity::OffloadTrigger>,
    ) -> bool {
        #[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
        if matches!(self, Self::PlannedOrdinaryPressure(..)) {
            let Self::PlannedOrdinaryPressure(candidate) =
                std::mem::replace(self, Self::External(Bytes::new()))
            else {
                unreachable!("ordinary pressure candidate checked above");
            };
            let OrdinaryPressure { input, mut forward } = *candidate;
            *self = if let Some(trigger) = offload {
                let body = match input {
                    OrdinaryPressureInput::Forwarded(body) => body,
                    OrdinaryPressureInput::Local {
                        input,
                        metadata,
                        headers,
                    } => {
                        let Ok(body) = upstream_body(input.as_ref(), metadata, headers) else {
                            *self = Self::Local(input);
                            return false;
                        };
                        body.into()
                    }
                };
                forward.trigger = trigger;
                Self::PlannedOrdinaryCloud(body, Box::new(forward))
            } else {
                match input {
                    OrdinaryPressureInput::Forwarded(body) => Self::External(body),
                    OrdinaryPressureInput::Local { input, .. } => Self::Local(input),
                }
            };
            return true;
        }
        let _ = offload;
        false
    }
}

#[derive(Debug)]
pub struct ExecutionContext {
    pub execution_id: String,
    /// Only the fields the dispatcher reads; the full registered response is not
    /// cloned into every invocation.
    pub dispatch: DispatchSpec,
    pub generation: u64,
    pub input: DispatchInput,
    pub idempotency_header: Option<HeaderValue>,
    pub trace_id: Option<String>,
    pub started_at: SystemTime,
    /// Which public door admitted the execution. It decides the archived
    /// readability together with the key, and is not duplicated per ticket.
    pub kind: InvocationKind,
}

/// The reference counter of one execution's canonical input.
///
/// This is the Rust equivalent of the pinned `RetainedInputLease`: the base
/// owner starts at one reference and `retain` fails at the configured maximum.
/// `ExecutionOwnership` separately keeps the input-byte reservation until the
/// physical transports and coordinator drain. Only the base owner and explicit
/// physical-reader guards count here; incidental `Arc` and `Bytes` clones do not.
#[derive(Debug)]
struct InputReferenceState {
    references: usize,
    base_released: bool,
}

#[derive(Debug)]
pub(crate) struct InputReferences {
    max: usize,
    state: Mutex<InputReferenceState>,
    /// Global diagnostic sum; every retain/release is paired so it returns to
    /// zero after the physical drain.
    gauge: Arc<AtomicUsize>,
    /// Contention evidence only; no peak tracking in the production binary.
    #[cfg(test)]
    peak: AtomicUsize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InputReferenceError {
    /// The configured reader cap was already reached.
    Limit,
    /// The canonical base owner has already settled, so no reader is accepted.
    BaseReleased,
}

impl InputReferenceError {
    /// The message of the pinned `RetainedInputLease` exception, which becomes
    /// the warm `INPUT_CAPACITY_EXHAUSTED` result's message.
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Limit => "canonical input reader limit reached",
            Self::BaseReleased => "canonical input no longer accepts readers",
        }
    }
}

impl InputReferences {
    fn new(max: usize, gauge: Arc<AtomicUsize>) -> Arc<Self> {
        debug_assert!(max >= 1, "max-input-references must be positive");
        gauge.fetch_add(1, Ordering::Relaxed);
        Arc::new(Self {
            max,
            state: Mutex::new(InputReferenceState {
                references: 1,
                base_released: false,
            }),
            gauge,
            #[cfg(test)]
            peak: AtomicUsize::new(1),
        })
    }

    /// Takes one more same-execution reader reference. The check and increment
    /// are one critical section, so concurrent retains cannot exceed `max`.
    fn retain(self: &Arc<Self>) -> Result<InputReferenceGuard, InputReferenceError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.base_released {
            return Err(InputReferenceError::BaseReleased);
        }
        if state.references >= self.max {
            return Err(InputReferenceError::Limit);
        }
        state.references += 1;
        #[cfg(test)]
        self.peak.fetch_max(state.references, Ordering::Relaxed);
        self.gauge.fetch_add(1, Ordering::Relaxed);
        Ok(InputReferenceGuard {
            references: Arc::clone(self),
        })
    }

    /// Releases the canonical base owner once. Java's lease is idempotent here;
    /// a duplicate settlement cannot decrement a physical reader's reference.
    fn release_base(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.base_released {
            return;
        }
        state.base_released = true;
        if state.references > 0 {
            state.references -= 1;
            self.gauge.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[cfg(test)]
    fn current(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .references
    }

    #[cfg(test)]
    fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }
}

/// One physical attempt's hold on the execution's retained input, released
/// exactly once when its transport has really dropped the request.
#[derive(Debug)]
pub(crate) struct InputReferenceGuard {
    references: Arc<InputReferences>,
}

impl Drop for InputReferenceGuard {
    fn drop(&mut self) {
        let mut state = self
            .references
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Java's `releaseReference` is a no-op at zero. Guards are owned, so a
        // second drop cannot happen; this guard keeps a defensive no-op anyway.
        if state.references > 0 {
            state.references -= 1;
            self.references.gauge.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// Releases the physical ownership exactly once, when the detached dispatch
/// ends.
///
/// The logical execution reservation has a shorter lifetime: Java's
/// `ExecutionInputResources.settleLogicalExecution` closes the logical
/// execution and the canonical base owner at settlement while the transport
/// keeps its own physical input reference. `logical_released` and
/// `InputReferences::release_base` make the two release paths exactly-once even
/// when a callback settles before the task starts, an expiry cancels the
/// attempt, or shutdown drains it.
#[derive(Debug)]
pub struct ExecutionOwnership {
    shared: Arc<InvocationShared>,
    name: String,
    input_bytes: usize,
    logical_released: Arc<AtomicBool>,
    references: Arc<InputReferences>,
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) queue_trace: Option<Arc<str>>,
}

impl ExecutionOwnership {
    /// The exactly-once guard shared with the live record.
    pub(crate) fn logical_released(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.logical_released)
    }

    /// The canonical-input reference counter shared with the live record.
    pub(crate) fn input_references(&self) -> Arc<InputReferences> {
        Arc::clone(&self.references)
    }

    /// Takes the queue-entry reader of the first attempt before it is published.
    /// Java's `ExecutionRecord.prepareForQueue` performs this retain while the
    /// record monitor is held; the admission path takes it before publication.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn retain_queued_input(&self) -> Result<InputReferenceGuard, InputReferenceError> {
        self.references.retain()
    }
}

impl Drop for ExecutionOwnership {
    fn drop(&mut self) {
        // An admission that never settled still releases its base owner here.
        // The physical attempts that held extra references have already
        // dropped them, because this is the last owner of the dispatch.
        self.references.release_base();
        let mut inner = self.shared.lock_inner();
        if !self.logical_released.swap(true, Ordering::SeqCst) {
            inner.executions_global = inner.executions_global.saturating_sub(1);
            subtract_or_remove(&mut inner.executions_by_name, &self.name, 1);
        }
        // The last owner is a physical transport (or the coordinator when no
        // transport exists), so input is released only after the actual drain.
        inner.input_bytes_global = inner.input_bytes_global.saturating_sub(self.input_bytes);
        subtract_or_remove(&mut inner.input_bytes_by_name, &self.name, self.input_bytes);
    }
}

/// One transport's completion, delivered to its execution coordinator.
struct AttemptOutcome {
    attempt: i32,
    /// `None` when the attempt was suppressed before dispatch (a callback won
    /// while it was queued).
    answer: Option<TerminalAnswer>,
}

/// The execution coordinator. It owns the canonical input and the logical
/// admission for the whole invocation, dispatches one transport per attempt,
/// and waits for a prepared retry without holding physical capacity. It never
/// performs a second public admission.
pub(crate) async fn run_execution(
    shared: Arc<InvocationShared>,
    context: ExecutionContext,
    ownership: Arc<ExecutionOwnership>,
    first_slot: Option<DispatchLease>,
    wake: Arc<Notify>,
) {
    let execution_id = context.execution_id.clone();
    let mut in_flight: JoinSet<AttemptOutcome> = JoinSet::new();
    let mut first_attempt = Some(first_slot);

    loop {
        if shared.is_closed() {
            // Shutdown wakes this coordinator instead of detaching it. Drain
            // every owned attempt so its lease/driver, input reference and
            // concurrency slot are actually dropped before the join returns.
            in_flight.shutdown().await;
            drop(first_attempt.take());
            break;
        }
        // The first attempt's lease was acquired at admission. A callback may
        // already have settled or advanced the record, in which case the
        // transport task suppresses the dispatch and releases the lease.
        if let Some(slot) = first_attempt.take() {
            spawn_attempt(
                &mut in_flight,
                &shared,
                &context,
                1,
                slot,
                Arc::clone(&ownership),
            );
        }

        // A due retry tries the lease once. An unavailable lease, a changed
        // function generation or an exhausted retry bound concludes with the
        // failed answer that triggered it; it never waits for another
        // execution's transport to drain.
        if let Some((attempt, due)) = shared.pending_retry(&execution_id)
            && Instant::now() >= due
        {
            if shared.lifetime_expired(&execution_id) {
                // Maintenance concludes EXECUTION_EXPIRED; never dispatch and
                // never convert the delayed retry into the previous failure.
                shared.sweep_now();
                continue;
            }
            let current = shared.current_generation(&execution_id);
            let generation_ok = current
                .as_ref()
                .is_some_and(|(name, generation)| shared.generation_is_current(name, *generation));
            if !generation_ok {
                if let Some((answer, waiters)) = shared.refuse_retry(&execution_id, attempt) {
                    for waiter in waiters {
                        let _ = waiter.send(Arc::clone(&answer));
                    }
                }
            } else {
                let (name, generation) = current.expect("checked generation");
                match shared.try_concurrency_generation(&name, generation) {
                    Ok(slot) => match shared.begin_retry(&execution_id, attempt) {
                        RetryStart::Started => spawn_attempt(
                            &mut in_flight,
                            &shared,
                            &context,
                            attempt,
                            Some(slot),
                            Arc::clone(&ownership),
                        ),
                        RetryStart::Refused => {
                            drop(slot);
                            if let Some((answer, waiters)) =
                                shared.refuse_retry(&execution_id, attempt)
                            {
                                for waiter in waiters {
                                    let _ = waiter.send(Arc::clone(&answer));
                                }
                            }
                        }
                        RetryStart::Expired => {
                            drop(slot);
                            // Maintenance owns the EXECUTION_EXPIRED
                            // conclusion; do not convert the delayed retry into
                            // the previous attempt's failure.
                            shared.sweep_now();
                        }
                        RetryStart::Changed => drop(slot),
                    },
                    Err(_) => {
                        if let Some((answer, waiters)) = shared.refuse_retry(&execution_id, attempt)
                        {
                            for waiter in waiters {
                                let _ = waiter.send(Arc::clone(&answer));
                            }
                        }
                    }
                }
            }
            continue;
        }

        let retry_due = shared.pending_retry(&execution_id).map(|(_, due)| due);
        if in_flight.is_empty() && retry_due.is_none() {
            break;
        }

        tokio::select! {
            biased;
            joined = in_flight.join_next(), if !in_flight.is_empty() => {
                let Some(Ok(outcome)) = joined else { continue };
                let Some(answer) = outcome.answer else { continue };
                let answer = Arc::new(answer);
                if let AttemptConclusion::Terminal { waiters, answer } =
                    shared.conclude_attempt(&execution_id, Some(outcome.attempt), &answer)
                {
                    for waiter in waiters {
                        let _ = waiter.send(Arc::clone(&answer));
                    }
                }
            }
            _ = async {
                if let Some(due) = retry_due {
                    tokio::time::sleep_until(tokio::time::Instant::from_std(due)).await;
                } else {
                    std::future::pending::<()>().await;
                }
            }, if retry_due.is_some() => {}
            _ = wake.notified() => {}
        }
    }

    // A callback-settled record stays until every transport has drained; the
    // coordinator is the last owner and removes it here.
    shared.remove_completed(&execution_id);
    drop(ownership);
}

/// The queued execution's one coordinator. The engine delivers a granted
/// attempt as a `QueuedGrant` holding the capacity lease and the physical
/// reader already opened under the record monitor. The coordinator dispatches
/// it on the shared transport path and settles through the same
/// `conclude_attempt` transition as the direct coordinator.
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_queued_execution(
    shared: Arc<InvocationShared>,
    runtime: Arc<crate::queue::QueueRuntime>,
    context: ExecutionContext,
    ownership: Arc<ExecutionOwnership>,
    wake: Arc<Notify>,
    grant_tx: mpsc::Sender<crate::queue::QueuedGrant>,
    mut grants: mpsc::Receiver<crate::queue::QueuedGrant>,
    initial_lease: Option<DispatchLease>,
) {
    let execution_id = context.execution_id.clone();
    let mut in_flight: JoinSet<AttemptOutcome> = JoinSet::new();
    let mut grants_open = true;
    // Keep one sender alive for the coordinator's lifetime. Without it the
    // channel would close whenever the last engine ticket drops, and a later
    // retry publication would find no receiver.
    let _grant_tx = grant_tx;

    // A disabled-SYNC_QUEUE fresh sync admission keeps its normal direct first
    // attempt (two-reader path, direct admission count, no estimator sample)
    // while its retries publish through the gateway. The record is constructed
    // with queue-retry capability before this coordinator starts.
    if let Some(lease) = initial_lease {
        spawn_attempt(
            &mut in_flight,
            &shared,
            &context,
            1,
            Some(lease),
            Arc::clone(&ownership),
        );
    }

    loop {
        if shared.is_closed() {
            in_flight.shutdown().await;
            break;
        }
        // Publish a retry prepared by a callback (or by the last attempt join)
        // outside the record lock. Exactly one caller takes it; a concurrent
        // publisher sees `None`.
        if let Some((answer, waiters)) = shared.publish_prepared_retry(&execution_id) {
            for waiter in waiters {
                let _ = waiter.send(Arc::clone(&answer));
            }
        }
        if shared.execution_finished(&execution_id) && in_flight.is_empty() {
            break;
        }
        tokio::select! {
            biased;
            joined = in_flight.join_next(), if !in_flight.is_empty() => {
                let Some(Ok(outcome)) = joined else { continue };
                let Some(answer) = outcome.answer else { continue };
                let answer = Arc::new(answer);
                if let AttemptConclusion::Terminal { waiters, answer } =
                    shared.conclude_attempt(&execution_id, Some(outcome.attempt), &answer)
                {
                    for waiter in waiters {
                        let _ = waiter.send(Arc::clone(&answer));
                    }
                }
            }
            grant = grants.recv(), if grants_open => {
                match grant {
                    Some(grant) => {
                        spawn_queued_attempt(&mut in_flight, &shared, &context, grant)
                    }
                    None => grants_open = false,
                }
            }
            _ = wake.notified() => {}
        }
    }

    // Terminal settlement removes any pending retry ticket before the record
    // and its ownership are released. The adapter's `removed` callout runs
    // outside every lock and only releases a queued reader for a settled
    // record.
    runtime.remove_execution(&execution_id);
    shared.remove_completed(&execution_id);
    drop(ownership);
}

/// Dispatches one engine-granted attempt. The physical reader was acquired
/// before the grant and is never acquired a second time here.
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
fn spawn_queued_attempt(
    in_flight: &mut JoinSet<AttemptOutcome>,
    shared: &Arc<InvocationShared>,
    context: &ExecutionContext,
    grant: crate::queue::QueuedGrant,
) {
    let attempt = grant.attempt;
    let attempt_context = AttemptContext {
        execution_id: context.execution_id.clone(),
        attempt,
        spec: context.dispatch.clone(),
        input: context.input.clone(),
        idempotency_header: context.idempotency_header.clone(),
        trace_id: grant
            .ownership
            .queue_trace
            .clone()
            .or_else(|| context.trace_id.as_deref().map(Arc::from)),
    };
    let shared = Arc::clone(shared);
    in_flight.spawn(async move {
        // The grant's ownership clone keeps the execution's canonical input
        // reservation alive until this attempt's future is dropped; the
        // coordinator holds the execution-wide clone for the gaps between
        // attempts. Bind it before the physical guard so cancellation drops
        // the physical reader first and releases the input-byte reservation
        // last.
        let grant_ownership = grant.ownership;
        let physical_input = grant.physical_input;
        let lease = grant.lease;
        // Revalidate stale/terminal state after the grant was buffered, before
        // any I/O. The physical reader is released if the attempt no longer
        // owns the record.
        if shared
            .live_attempt_admitted_at(&attempt_context.execution_id, attempt)
            .is_none()
        {
            drop(physical_input);
            drop(lease);
            drop(grant_ownership);
            return AttemptOutcome {
                attempt,
                answer: None,
            };
        }
        // The existing owner provides the function name without a dispatch-time
        // allocation. Observation remains outside the record monitor and is name-scoped.
        shared.capacity().record_application_metric(
            &grant_ownership.name,
            crate::capacity::ApplicationMetric::Dispatch,
        );
        let answer = dispatch(&shared, attempt_context, lease.generation()).await;
        drop(physical_input);
        drop(lease);
        drop(grant_ownership);
        AttemptOutcome {
            attempt,
            answer: Some(answer),
        }
    });
}

fn spawn_attempt(
    in_flight: &mut JoinSet<AttemptOutcome>,
    shared: &Arc<InvocationShared>,
    context: &ExecutionContext,
    attempt: i32,
    slot: Option<DispatchLease>,
    ownership: Arc<ExecutionOwnership>,
) {
    let trace_id = context.trace_id.as_deref().map(Arc::from);
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    let trace_id = trace_id.or_else(|| ownership.queue_trace.clone());
    let attempt_context = AttemptContext {
        execution_id: context.execution_id.clone(),
        attempt,
        spec: context.dispatch.clone(),
        input: context.input.clone(),
        idempotency_header: context.idempotency_header.clone(),
        trace_id,
    };
    let shared = Arc::clone(shared);
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let generation = context.generation;
    in_flight.spawn(async move {
        // This transport keeps the canonical input charged until its future is
        // dropped, even if the coordinator has already been cancelled.
        let attempt_ownership = ownership;
        // The second terminal check, after the lease: a callback may have
        // settled or advanced the record between preparation and submission.
        let answer = match shared.begin_attempt(&attempt_context.execution_id, attempt) {
            AttemptStart::Suppressed => {
                drop(slot);
                return AttemptOutcome {
                    attempt,
                    answer: None,
                };
            }
            AttemptStart::Refused(error) => {
                // `AttemptCoordinator.failInputPreparation` releases the
                // attempt/direct lease and completes the execution with a warm
                // INPUT_CAPACITY_EXHAUSTED result. The retry policy still sees
                // a non-success answer, exactly as it does in the source.
                drop(slot);
                TerminalAnswer::error(
                    "INPUT_CAPACITY_EXHAUSTED",
                    error.message().to_string(),
                    None,
                )
            }
            AttemptStart::Started(input_reference) => {
                // Java `submitted` fires after a successful attempt/input begin
                // and before transport submission; name-scoped.
                shared.capacity().record_application_metric(
                    &attempt_ownership.name,
                    crate::capacity::ApplicationMetric::Dispatch,
                );
                // The guard stays alive across the whole transport future:
                // timeout, cancellation and a failed submission all drop the
                // request before this guard is released.
                let answer = if let Some(slot) = &slot {
                    dispatch(&shared, attempt_context, slot.generation()).await
                } else {
                    #[cfg(any(
                        offload_one_shot,
                        feature = "ordinary-offload-preview",
                        all(test, unix, feature = "forecasting", offload_profiles)
                    ))]
                    {
                        let target = FunctionGeneration::new(&attempt_ownership.name, generation)
                            .expect("admitted function generation");
                        dispatch_cloud(&shared, attempt_context, &target).await
                    }
                    #[cfg(not(any(
                        offload_one_shot,
                        feature = "ordinary-offload-preview",
                        all(test, unix, feature = "forecasting", offload_profiles)
                    )))]
                    unreachable!("only a terminal forward bypasses the local lease")
                };
                drop(input_reference);
                drop(slot);
                answer
            }
        };
        AttemptOutcome {
            attempt,
            answer: Some(answer),
        }
    });
}

/// The one terminal publication step shared by every settlement path:
/// callback, HTTP transport, retry refusal, function retirement, administrative
/// expiry and shutdown-owned records.
///
/// Under the invocation lock it moves a keyed binding to its terminal tombstone
/// before the outcome becomes visible, releases the logical execution
/// reservation, and archives either the full keyed answer or the compact
/// keyless one. The same `settled_at` monotonic instant drives both the key and
/// the outcome deadline, so the key can never expire earlier than its outcome
/// merely because two `Instant::now()` calls differed by a nanosecond. A key
/// already expired or rebound to a newer execution is left alone by the store.
#[allow(clippy::too_many_arguments)]
fn publish_terminal(
    inner: &mut InvocationInner,
    config: &Config,
    execution_id: &str,
    name: &String,
    idempotency_key: Option<&str>,
    readable: bool,
    logical_released: &AtomicBool,
    input_references: &InputReferences,
    answer: &Arc<TerminalAnswer>,
    started_at: SystemTime,
    admitted_at: Instant,
    kind: InvocationKind,
    settled_at: Instant,
    finished_at: SystemTime,
) -> TerminalTiming {
    if let Some(key) = idempotency_key {
        inner
            .idempotency
            .mark_terminal(name, key, execution_id, settled_at);
    }
    release_logical_execution(inner, name, logical_released);
    // Java `settleLogicalExecution` closes the logical execution and the
    // canonical base owner together; physical readers keep the input charged.
    input_references.release_base();
    let archived = if readable {
        // A readable (ASYNC or keyed) outcome keeps the full answer, shared
        // through the same Arc the waiters received.
        Arc::clone(answer)
    } else {
        // A keyless synchronous outcome is compact: its body already reached
        // the caller on its own connection.
        Arc::new(answer.compact_for_keyless())
    };
    let retention = outcome_retention(readable, config);
    let weight = outcome_weight(execution_id, &archived);
    if weight <= config.outcome_bytes {
        let sequence = inner.next_outcome_sequence;
        inner.next_outcome_sequence = inner.next_outcome_sequence.wrapping_add(1);
        insert_outcome(
            inner,
            config,
            execution_id.to_string(),
            RetainedOutcome {
                answer: archived,
                started_at,
                finished_at,
                weight,
                expires_at: expiry_deadline(settled_at, retention),
                sequence,
            },
        );
    }
    TerminalTiming {
        admitted_at,
        settled_at,
        path: match kind {
            InvocationKind::Sync => TimerPath::Sync,
            InvocationKind::Async => TimerPath::Async,
        },
        outcome: completion_timer_outcome(answer),
    }
}

/// Source `Metrics.completion` outcome: success wins; otherwise timeout only
/// for exactly `TIMEOUT` or a `_TIMEOUT` suffix; every other failure is error.
fn completion_timer_outcome(answer: &TerminalAnswer) -> TimerOutcome {
    if answer.state == TerminalState::Success {
        return TimerOutcome::Success;
    }
    let code = answer
        .error
        .as_ref()
        .and_then(|error| error.code.as_deref());
    match code {
        Some("TIMEOUT") => TimerOutcome::Timeout,
        Some(code) if code.ends_with("_TIMEOUT") => TimerOutcome::Timeout,
        _ => TimerOutcome::Error,
    }
}

/// Releases the logical execution reservation once. The physical input and
/// concurrency stay charged until the transport drains.
fn release_logical_execution(
    inner: &mut InvocationInner,
    name: &String,
    logical_released: &AtomicBool,
) {
    if !logical_released.swap(true, Ordering::SeqCst) {
        inner.executions_global = inner.executions_global.saturating_sub(1);
        subtract_or_remove(&mut inner.executions_by_name, name, 1);
    }
}

/// Releases the caller's waiter reservation when the response is sent or the
/// connection is dropped.
#[derive(Debug)]
pub struct WaiterGuard {
    shared: Arc<InvocationShared>,
    name: String,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        let mut inner = self.shared.lock_inner();
        inner.waiters_global = inner.waiters_global.saturating_sub(1);
        subtract_or_remove(&mut inner.waiters_by_name, &self.name, 1);
    }
}

/// The single bounded retention insertion path used by both terminal
/// publication and administrative expiration. It replaces a previous record
/// for the same id, enforces the byte budget by evicting oldest entries, and
/// compacts the order index when stale ids accumulate.
fn insert_outcome(
    inner: &mut InvocationInner,
    config: &Config,
    execution_id: String,
    outcome: RetainedOutcome,
) {
    if outcome.weight > config.outcome_bytes {
        return;
    }
    if let Some(previous) = inner.outcomes.remove(&execution_id) {
        inner.outcome_bytes = inner.outcome_bytes.saturating_sub(previous.weight);
    }
    let weight = outcome.weight;
    inner.outcomes.insert(execution_id.clone(), outcome);
    inner.outcome_order.push_back(execution_id);
    inner.outcome_bytes = inner.outcome_bytes.saturating_add(weight);
    while inner.outcome_bytes > config.outcome_bytes {
        let Some(front) = inner.outcome_order.pop_front() else {
            break;
        };
        if let Some(evicted) = inner.outcomes.remove(&front) {
            inner.outcome_bytes = inner.outcome_bytes.saturating_sub(evicted.weight);
        }
    }
    compact_outcome_order(inner);
}

/// Rebuilds the order index from the live outcome sequences once it holds more
/// than twice the retained outcomes plus a fixed slack. Expired outcomes leave
/// stale ids behind until this bounded compaction runs.
fn compact_outcome_order(inner: &mut InvocationInner) {
    if inner.outcome_order.len() <= inner.outcomes.len().saturating_mul(2).saturating_add(64) {
        return;
    }
    let mut entries: Vec<(u64, String)> = inner
        .outcomes
        .iter()
        .map(|(id, outcome)| (outcome.sequence, id.clone()))
        .collect();
    entries.sort();
    inner.outcome_order = entries.into_iter().map(|(_, id)| id).collect();
}

fn subtract_or_remove<K: std::hash::Hash + Eq + Clone>(
    map: &mut HashMap<K, usize>,
    key: &K,
    units: usize,
) {
    let Some(current) = map.get(key).copied() else {
        return;
    };
    let remaining = current.saturating_sub(units);
    if remaining == 0 {
        map.remove(key);
    } else {
        map.insert(key.clone(), remaining);
    }
}

/// One physical attempt's owned dispatch input. Taking it by value lets the
/// request body move into the owned transport; attempts share the immutable
/// canonical allocation with the execution coordinator through cheap `Bytes`
/// clones.
struct AttemptContext {
    execution_id: String,
    attempt: i32,
    spec: DispatchSpec,
    input: DispatchInput,
    idempotency_header: Option<HeaderValue>,
    trace_id: Option<Arc<str>>,
}

/// Java `LocalDispatcher`: `DispatchResult.warm(InvocationResult.success(
/// task.request().input()))`. The input is returned as the output, with no
/// cold-start information, status, headers or encoding, and no endpoint is
/// contacted.
fn local_answer(input: Arc<RawValue>) -> TerminalAnswer {
    TerminalAnswer {
        state: TerminalState::Success,
        output: Some(OutputValue::Raw(input)),
        error: None,
        status_code: None,
        headers: None,
        encoding: None,
        cold_start: false,
        init_duration_ms: None,
        #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
        offload_metadata: None,
        retry_hint: None,
    }
}

async fn dispatch(
    shared: &Arc<InvocationShared>,
    context: AttemptContext,
    _generation: &FunctionGeneration,
) -> TerminalAnswer {
    match context.spec.execution_mode {
        ExecutionMode::Local => match context.input {
            DispatchInput::Local(input) => {
                let mut event = LogEvent::new(
                    LogLevel::Debug,
                    "it.unimib.datai.nanofaas.controlplane.dispatch.LocalDispatcher",
                    "dispatch-local",
                );
                event.event = Some("dispatch-local");
                event.execution_id = Some(&context.execution_id);
                event.trace_id = context.trace_id.as_deref();
                event.function_name = Some(&_generation.function);
                event.attempt = Some(context.attempt);
                event.emit(&shared.config.logging);
                local_answer(input)
            }
            #[cfg(any(
                offload_one_shot,
                feature = "ordinary-offload-preview",
                all(test, unix, feature = "forecasting", offload_profiles)
            ))]
            DispatchInput::TerminalCloudEcho(input) => {
                let mut answer = local_answer(input);
                answer.attribute_execution_node("cloud");
                answer
            }
            _ => TerminalAnswer::error(
                "LOCAL_INPUT_MISSING",
                "LOCAL dispatch requires the canonical input value".to_string(),
                Some(500),
            ),
        },
        ExecutionMode::External => dispatch_http(shared, context, None, || Ok(())).await,
        ExecutionMode::Deployment => {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            if let Some(provider) = &shared.managed_provider {
                let generation = _generation;
                let active = || {
                    shared
                        .capacity
                        .is_active_id(&generation.function, generation.id)
                };
                let mut replica = match reserve_managed(shared, generation, || {
                    provider.acquire(&generation.function)
                })
                .await
                {
                    Ok(replica) => replica,
                    Err(error) => return error.into_answer(),
                };
                let mut context = context;
                context.spec.endpoint_url = Some(replica.endpoint_url());
                return dispatch_http(shared, context, None, || {
                    if active() && replica.mark_dispatched() {
                        Ok(())
                    } else {
                        Err(PoolError::AdmissionRefused)
                    }
                })
                .await;
            }
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            if let Some(provider) = &shared.managed_container {
                let generation = _generation;
                let active = || {
                    shared
                        .capacity
                        .is_active_id(&generation.function, generation.id)
                };
                let (mut replica, deadline) = match reserve_managed_with_release_wait(
                    shared,
                    generation,
                    &context,
                    || {
                        provider.acquire(
                            &generation.function,
                            &context.execution_id,
                            context.attempt,
                        )
                    },
                    |deadline| {
                        provider.acquire_releasing_one_shot(
                            &generation.function,
                            &context.execution_id,
                            context.attempt,
                            deadline,
                        )
                    },
                )
                .await
                {
                    Ok(reserved) => reserved,
                    Err(error) => return error.into_answer(),
                };
                let mut context = context;
                let endpoint = replica.endpoint_url();
                #[cfg(any(
                    offload_one_shot,
                    all(test, unix, feature = "forecasting", offload_profiles)
                ))]
                let local_fence = match &context.input {
                    DispatchInput::PlannedLocal(_, fence) => Some(fence.clone()),
                    _ => None,
                };
                #[cfg(all(test, unix, feature = "forecasting", offload_profiles))]
                let endpoint = if local_fence.is_some() {
                    provider
                        .test_invocation_endpoint(&endpoint)
                        .unwrap_or(endpoint)
                } else {
                    endpoint
                };
                #[cfg(any(
                    offload_one_shot,
                    feature = "ordinary-offload-preview",
                    all(test, unix, feature = "forecasting", offload_profiles)
                ))]
                let execution_node = match &context.input {
                    DispatchInput::TerminalCloudHttp(_) => Some("cloud"),
                    #[cfg(any(
                        offload_one_shot,
                        all(test, unix, feature = "forecasting", offload_profiles)
                    ))]
                    DispatchInput::PlannedLocal(..) => {
                        local_fence.as_ref().map(|fence| fence.local_node())
                    }
                    _ => None,
                };
                #[cfg(any(
                    offload_one_shot,
                    feature = "ordinary-offload-preview",
                    all(test, unix, feature = "forecasting", offload_profiles)
                ))]
                let proof_budget = Duration::from_millis(context.spec.timeout_ms.max(1) as u64);
                context.spec.endpoint_url = Some(endpoint);
                let outcome = dispatch_http_outcome(shared, context, deadline, || {
                    let mut mark = || active() && replica.mark_dispatched();
                    #[cfg(any(
                        offload_one_shot,
                        all(test, unix, feature = "forecasting", offload_profiles)
                    ))]
                    if let Some(fence) = &local_fence {
                        return fence
                            .admit(generation, mark)
                            .then_some(())
                            .ok_or(PoolError::AdmissionRefused);
                    }
                    mark().then_some(()).ok_or(PoolError::AdmissionRefused)
                })
                .await;
                #[cfg(any(
                    offload_one_shot,
                    feature = "ordinary-offload-preview",
                    all(test, unix, feature = "forecasting", offload_profiles)
                ))]
                if let HttpDispatch::ReceivedError(mut answer) = outcome {
                    // The exchange has finished. A failed or slow receipt
                    // probe must leave the already decoded answer intact.
                    if let Some(node) = execution_node
                        && tokio::time::timeout(proof_budget, provider.execution_evidence(&replica))
                            .await
                            .unwrap_or(false)
                    {
                        answer.attribute_execution_node(node);
                    }
                    return answer;
                }
                return outcome.into_answer();
            }
            // Every containerd dispatch reserves the exact verified attempt.
            #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
            if let Some(admission) = &shared.containerd_admission
                && context.spec.containerd_deployment
            {
                let generation = _generation;
                let active = || {
                    shared
                        .capacity
                        .is_active_id(&generation.function, generation.id)
                };
                let (mut replica, deadline) = match reserve_managed_with_release_wait(
                    shared,
                    generation,
                    &context,
                    || {
                        admission.acquire(
                            &generation.function,
                            &context.execution_id,
                            context.attempt,
                        )
                    },
                    |deadline| {
                        admission.acquire_releasing_one_shot(
                            &generation.function,
                            &context.execution_id,
                            context.attempt,
                            deadline,
                        )
                    },
                )
                .await
                {
                    Ok(reserved) => reserved,
                    Err(error) => return error.into_answer(),
                };
                let mut context = context;
                context.spec.endpoint_url = Some(replica.endpoint_url());
                return dispatch_http(shared, context, deadline, || {
                    if active() && replica.mark_dispatched() {
                        Ok(())
                    } else {
                        Err(PoolError::AdmissionRefused)
                    }
                })
                .await;
            }
            TerminalAnswer::error(
                "EXECUTION_MODE_UNAVAILABLE",
                "DEPLOYMENT dispatch requires a managed provider".into(),
                Some(501),
            )
        }
    }
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
pub(crate) enum ManagedReplicaError {
    Saturated,
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    WakeUpUnavailable,
    #[cfg(any(feature = "k8s-deployment-provider", all(test, feature = "autoscaler")))]
    WakeUpStatusUnavailable,
    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    WakeUpTimeout,
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
impl ManagedReplicaError {
    fn into_answer(self) -> TerminalAnswer {
        let (code, message, status_code) = match self {
            Self::Saturated => (
                "RUNTIME_HANDLER_SATURATED",
                "No admissible managed replica",
                Some(503),
            ),
            #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
            Self::WakeUpUnavailable => (
                "DEPLOYMENT_WAKE_UP_FAILED",
                "DEPLOYMENT_WAKE_UP_TARGET_UNAVAILABLE",
                None,
            ),
            #[cfg(any(feature = "k8s-deployment-provider", all(test, feature = "autoscaler")))]
            Self::WakeUpStatusUnavailable => (
                "DEPLOYMENT_WAKE_UP_FAILED",
                "DEPLOYMENT_WAKE_UP_REPLICA_STATUS_UNAVAILABLE",
                None,
            ),
            #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
            Self::WakeUpTimeout => (
                "DEPLOYMENT_WAKE_UP_FAILED",
                "DEPLOYMENT_WAKE_UP_TIMEOUT",
                None,
            ),
        };
        TerminalAnswer::error(code, message.into(), status_code)
    }
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
async fn reserve_managed<T>(
    shared: &InvocationShared,
    generation: &FunctionGeneration,
    mut acquire: impl FnMut() -> Option<T>,
) -> Result<T, ManagedReplicaError> {
    let active = || {
        shared
            .capacity
            .is_active_id(&generation.function, generation.id)
    };
    #[cfg(any(
        feature = "k8s-deployment-provider",
        all(
            feature = "autoscaler",
            any(test, feature = "container-deployment-provider")
        )
    ))]
    if let Some(catalog) = shared.wake_up_catalog.get().and_then(Weak::upgrade)
        && catalog
            .wake_up_target(generation)
            .is_some_and(|(desired, pending)| desired == 0 || pending.is_some())
    {
        let deadline = tokio::time::Instant::now()
            .checked_add(shared.config.deployment_wake_up_timeout)
            .ok_or(ManagedReplicaError::WakeUpTimeout)?;
        if shared.is_closed() {
            return Err(ManagedReplicaError::WakeUpUnavailable);
        }
        let mut wake_up_waiter = shared
            .capacity
            .track_wake_up(generation)
            .ok_or(ManagedReplicaError::WakeUpUnavailable)?;
        let ready = tokio::time::timeout_at(deadline, async {
            // An observed Kubernetes target is enough to wait for this
            // dispatch, but does not replace the catalog's desired target.
            #[cfg(all(feature = "autoscaler", any(test, feature = "k8s-deployment-provider")))]
            let observe_remote = if catalog.wake_up_target(generation) == Some((0, None))
                && let Some(provider) = &shared.managed_provider
            {
                let observation = provider.replica_status(&generation.function).await;
                if catalog.wake_up_target(generation) == Some((0, None)) {
                    observation
                        .map_err(|_| ManagedReplicaError::WakeUpStatusUnavailable)?
                        .desired_replicas
                        > 0
                } else {
                    false
                }
            } else {
                false
            };
            #[cfg(all(
                feature = "autoscaler",
                not(any(test, feature = "k8s-deployment-provider"))
            ))]
            let observe_remote = false;

            #[cfg(feature = "autoscaler")]
            if !observe_remote {
                catalog.wake_up(generation, deadline).await.map_err(|_| {
                    if tokio::time::Instant::now() >= deadline {
                        ManagedReplicaError::WakeUpTimeout
                    } else {
                        ManagedReplicaError::WakeUpUnavailable
                    }
                })?;
            }
            loop {
                if shared.is_closed() || !active() {
                    return Err(ManagedReplicaError::WakeUpUnavailable);
                }
                let (desired, pending) = catalog
                    .wake_up_target(generation)
                    .ok_or(ManagedReplicaError::WakeUpUnavailable)?;
                if desired > 0
                    && let Some(wake) = pending
                    && wake.awaiting_ready()
                {
                    confirm_managed_wake_up(shared, &catalog, generation, wake).await?;
                }
                #[cfg(all(feature = "autoscaler", any(test, feature = "k8s-deployment-provider")))]
                if observe_remote
                    && (desired, pending) == (0, None)
                    && let Some(provider) = &shared.managed_provider
                    && let Some(ready) = provider
                        .wake_up_ready(
                            &generation.function,
                            generation.id,
                            managed_observation_max_age(shared),
                            false,
                        )
                        .await
                        .map_err(|_| ManagedReplicaError::WakeUpStatusUnavailable)?
                    && !shared.is_closed()
                    && active()
                    && catalog.wake_up_target(generation) == Some((0, None))
                    && ready()
                    && let Some(replica) = acquire()
                {
                    return Ok(replica);
                }
                if active()
                    && catalog
                        .wake_up_target(generation)
                        .is_some_and(|(desired, pending)| desired > 0 && pending.is_none())
                    && let Some(replica) = acquire()
                {
                    return Ok(replica);
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                tokio::time::sleep(
                    shared
                        .config
                        .deployment_wake_up_poll_interval
                        .min(remaining),
                )
                .await;
            }
        });
        return tokio::select! {
            biased;
            _ = wake_up_waiter.retired() => Err(ManagedReplicaError::WakeUpUnavailable),
            result = ready => result.unwrap_or(Err(ManagedReplicaError::WakeUpTimeout)),
        };
    }
    active()
        .then(&mut acquire)
        .flatten()
        .ok_or(ManagedReplicaError::Saturated)
}

#[cfg(any(feature = "k8s-deployment-provider", all(test, feature = "autoscaler")))]
fn managed_observation_max_age(shared: &InvocationShared) -> Duration {
    shared
        .config
        .deployment_ready_observation_max_age
        .min(crate::config::DEFAULT_READY_OBSERVATION_MAX_AGE)
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    all(
        feature = "autoscaler",
        any(test, feature = "container-deployment-provider")
    )
))]
pub(crate) async fn confirm_managed_wake_up(
    shared: &InvocationShared,
    catalog: &crate::catalog_coordinator::CatalogCoordinator,
    generation: &FunctionGeneration,
    wake: crate::registry::WakeUpTransition,
) -> Result<(), ManagedReplicaError> {
    #[cfg(any(test, feature = "k8s-deployment-provider"))]
    if let Some(provider) = &shared.managed_provider {
        // A registration's ID marks its initial readiness. A scale already
        // acknowledged by the provider uses a distinct transition ID.
        if let Some(ready) = provider
            .wake_up_ready(
                &generation.function,
                wake.id(),
                managed_observation_max_age(shared),
                wake.id() == generation.id,
            )
            .await
            .map_err(|_| ManagedReplicaError::WakeUpStatusUnavailable)?
        {
            catalog.confirm_wake_up(generation, wake, ready);
        }
        return Ok(());
    }
    // Docker publishes ordinary acquisition only after its readiness probe.
    let _ = shared;
    catalog.confirm_wake_up(generation, wake, || true);
    Ok(())
}

#[cfg(any(
    all(test, unix),
    feature = "container-deployment-provider",
    all(feature = "containerd-backend", target_os = "linux")
))]
async fn reserve_managed_with_release_wait<T, F: std::future::Future<Output = Option<T>>>(
    shared: &InvocationShared,
    generation: &FunctionGeneration,
    context: &AttemptContext,
    acquire: impl FnMut() -> Option<T>,
    wait_for_release: impl FnOnce(tokio::time::Instant) -> F,
) -> Result<(T, Option<tokio::time::Instant>), ManagedReplicaError> {
    match reserve_managed(shared, generation, acquire).await {
        Ok(lease) => Ok((lease, None)),
        Err(ManagedReplicaError::Saturated)
            if shared
                .capacity
                .is_active_id(&generation.function, generation.id) =>
        {
            let admitted_at = shared
                .live_attempt_admitted_at(&context.execution_id, context.attempt)
                .ok_or(ManagedReplicaError::Saturated)?;
            let dispatch_end = tokio::time::Instant::now()
                + Duration::from_millis(context.spec.timeout_ms.max(1) as u64);
            let deadline = admitted_at
                .checked_add(shared.config.max_lifetime)
                .map_or(dispatch_end, |end| {
                    dispatch_end.min(tokio::time::Instant::from_std(end))
                });
            let lease = wait_for_release(deadline)
                .await
                .ok_or(ManagedReplicaError::Saturated)?;
            Ok((lease, Some(deadline)))
        }
        Err(error) => Err(error),
    }
}

async fn dispatch_http(
    shared: &Arc<InvocationShared>,
    context: AttemptContext,
    deadline: Option<tokio::time::Instant>,
    before_send: impl FnOnce() -> Result<(), PoolError>,
) -> TerminalAnswer {
    dispatch_http_outcome(shared, context, deadline, before_send)
        .await
        .into_answer()
}

/// Only a complete, unmarked HTTP error is eligible for a physical receipt.
/// Pool refusals and timeouts can otherwise map to the same public status.
enum HttpDispatch {
    Outcome(TerminalAnswer),
    ReceivedError(TerminalAnswer),
}

impl HttpDispatch {
    fn into_answer(self) -> TerminalAnswer {
        match self {
            Self::Outcome(answer) | Self::ReceivedError(answer) => answer,
        }
    }
}

async fn dispatch_http_outcome(
    shared: &Arc<InvocationShared>,
    context: AttemptContext,
    deadline: Option<tokio::time::Instant>,
    before_send: impl FnOnce() -> Result<(), PoolError>,
) -> HttpDispatch {
    #[cfg(any(
        all(test, unix),
        feature = "container-deployment-provider",
        all(feature = "containerd-backend", target_os = "linux")
    ))]
    let before_send = {
        let waited_execution = deadline.map(|_| (context.execution_id.clone(), context.attempt));
        move || {
            if deadline.is_some_and(|end| tokio::time::Instant::now() >= end)
                || waited_execution.as_ref().is_some_and(|(id, attempt)| {
                    shared.live_attempt_admitted_at(id, *attempt).is_none()
                })
            {
                return Err(PoolError::AdmissionRefused);
            }
            before_send()
        }
    };
    let timeout_ms = context.spec.timeout_ms.max(1);
    let deadline = deadline
        .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_millis(timeout_ms as u64));
    match tokio::time::timeout_at(deadline, dispatch_attempt(shared, context, before_send)).await {
        Err(_) => HttpDispatch::Outcome(TerminalAnswer::error(
            "EXTERNAL_TIMEOUT",
            format!("External request timed out after {timeout_ms}ms"),
            Some(504),
        )),
        Ok(Ok(answer)) => answer,
        Ok(Err(message)) => {
            HttpDispatch::Outcome(TerminalAnswer::error("EXTERNAL_ERROR", message, Some(502)))
        }
    }
}

#[cfg(any(
    offload_one_shot,
    feature = "ordinary-offload-preview",
    all(test, unix, feature = "forecasting", offload_profiles)
))]
async fn dispatch_cloud(
    shared: &Arc<InvocationShared>,
    mut context: AttemptContext,
    target: &FunctionGeneration,
) -> TerminalAnswer {
    let (endpoint, trigger) = match &context.input {
        #[cfg(any(
            offload_one_shot,
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        DispatchInput::PlannedRemote(_, forward) => (forward.endpoint.clone(), forward.trigger),
        #[cfg(feature = "ordinary-offload-preview")]
        DispatchInput::PlannedOrdinaryCloud(_, cloud) => (cloud.endpoint.clone(), cloud.trigger),
        _ => unreachable!("only a terminal forward bypasses the local lease"),
    };
    context.spec.endpoint_url = Some(endpoint);
    #[cfg(any(
        offload_one_shot,
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let fence = match &context.input {
        DispatchInput::PlannedRemote(_, forward) => Some(forward.fence.clone()),
        _ => None,
    };
    // Match the Java offload gateway's 50 ms caller-side margin.
    let timeout_ms = context.spec.timeout_ms.saturating_sub(50).max(1);
    context.spec.timeout_ms = timeout_ms;
    let exchange = dispatch_attempt(shared, context, || {
        let is_current = || shared.generation_is_current(&target.function, target.id);
        #[cfg(any(
            offload_one_shot,
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        if let Some(fence) = fence {
            return fence
                .admit(target, is_current)
                .then_some(())
                .ok_or(PoolError::AdmissionRefused);
        }
        is_current()
            .then_some(())
            .ok_or(PoolError::AdmissionRefused)
    });
    shared.capacity().record_offload_attempt(target, trigger);
    let (answer, failed) =
        match tokio::time::timeout(Duration::from_millis(timeout_ms as u64), exchange).await {
            Err(_) => (
                TerminalAnswer::error(
                    "OFFLOAD_TIMEOUT",
                    "Cloud invocation timed out".into(),
                    Some(504),
                ),
                true,
            ),
            Ok(Err(message)) => (
                TerminalAnswer::error("OFFLOAD_FAILED", message, Some(502)),
                true,
            ),
            Ok(Ok(answer)) => {
                let answer = answer.into_answer();
                let failed = matches!(
                    &answer.offload_metadata,
                    Some(OffloadMetadata::AdmissionRefusal(_) | OffloadMetadata::GatewayFailure)
                );
                (answer, failed)
            }
        };
    if failed {
        shared.capacity().record_offload_failure(target);
    }
    answer
}

struct WireResponseHead {
    status: u16,
    headers: HeaderMap,
    received_wall: SystemTime,
    received_mono: Instant,
}

async fn dispatch_attempt(
    shared: &Arc<InvocationShared>,
    context: AttemptContext,
    before_send: impl FnOnce() -> Result<(), PoolError>,
) -> Result<HttpDispatch, String> {
    let AttemptContext {
        execution_id,
        attempt,
        spec,
        input,
        idempotency_header,
        trace_id,
    } = context;
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let mut cloud_forward = None;
    #[cfg(any(
        offload_one_shot,
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let mut route_fence = None;
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let terminal_cloud = matches!(&input, DispatchInput::TerminalCloudHttp(_));
    let body = match input {
        DispatchInput::External(body) => body,
        #[cfg(any(
            offload_one_shot,
            feature = "ordinary-offload-preview",
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        DispatchInput::TerminalCloudHttp(body) => body,
        #[cfg(any(
            offload_one_shot,
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        DispatchInput::PlannedLocal(body, fence) => {
            route_fence = Some(fence);
            body
        }
        #[cfg(any(
            offload_one_shot,
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        DispatchInput::PlannedRemote(body, forward) => {
            route_fence = Some(forward.fence);
            cloud_forward = Some((forward.target, forward.headers));
            body
        }
        #[cfg(feature = "ordinary-offload-preview")]
        DispatchInput::PlannedOrdinaryCloud(body, cloud) => {
            cloud_forward = Some((cloud.target, cloud.headers));
            body
        }

        #[cfg(any(
            offload_one_shot,
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        DispatchInput::PlannedLocalThenCloud(..) => unreachable!("resolved at admission"),
        #[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
        DispatchInput::PlannedOrdinaryPressure(..) => unreachable!("resolved at admission"),
        #[cfg(any(
            offload_one_shot,
            feature = "ordinary-offload-preview",
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        DispatchInput::TerminalCloudEcho(_) => unreachable!("terminal cloud echo stays local"),
        DispatchInput::Local(_) => {
            return Ok(HttpDispatch::Outcome(TerminalAnswer::error(
                "EXTERNAL_INPUT_MISSING",
                "EXTERNAL dispatch requires a serialized upstream body".to_string(),
                Some(500),
            )));
        }
    };
    let Some(endpoint) = spec
        .endpoint_url
        .as_deref()
        .filter(|endpoint| !endpoint.trim().is_empty())
    else {
        return Ok(HttpDispatch::Outcome(TerminalAnswer::error(
            "EXTERNAL_ENDPOINT_MISSING",
            "endpointUrl is required for EXTERNAL mode".to_string(),
            None,
        )));
    };
    let timeout_ms = spec.timeout_ms.max(1);

    let mut lease = match shared.pool.acquire(endpoint).await {
        Ok(lease) => lease,
        Err(error) => {
            #[cfg(any(
                offload_one_shot,
                feature = "ordinary-offload-preview",
                all(test, unix, feature = "forecasting", offload_profiles)
            ))]
            if cloud_forward.is_some() {
                return Err(error.to_string());
            }
            return pool_failure(error, shared, timeout_ms).map(HttpDispatch::Outcome);
        }
    };
    let mut builder = Request::builder()
        .method("POST")
        .uri(lease.path_and_query())
        .header("host", lease.host_header())
        .header("x-execution-id", execution_id.as_str())
        .header("x-dispatch-attempt", attempt.to_string())
        .header("content-type", "application/json");
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let cloud = cloud_forward.is_some();
    // The local execution owns idempotency. Cloud receives a single invocation,
    // with an independent remote execution ID.
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let idempotency_header = if cloud { None } else { idempotency_header };
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let cloud_target = cloud_forward.map(|(target, headers)| {
        builder
            .headers_mut()
            .expect("valid outbound headers")
            .extend(headers);
        target
    });
    // Java clears the client key when constructing an internal retry task.
    if attempt == 1
        && let Some(key) = idempotency_header
    {
        builder = builder.header("idempotency-key", key);
    }
    if let Some(trace_id) = trace_id
        && let Some(value) = header_value(&trace_id)
    {
        builder = builder.header("x-trace-id", value);
    }
    if let Some(authorization) = lease.authorization() {
        builder = builder.header("authorization", authorization);
    }
    let request = builder.body(body).map_err(|error| error.to_string())?;

    let mut response_head = None;
    let exchange = lease
        .exchange_if(request, before_send, |response| {
            // A Retry-After HTTP date is a wire wall time. Anchor it to the
            // monotonic clock at header receipt, before collecting the body: a
            // slow body must not shorten the upstream hint.
            let (parts, body) = response.into_parts();
            response_head = Some(WireResponseHead {
                status: parts.status.as_u16(),
                headers: parts.headers,
                received_wall: SystemTime::now(),
                received_mono: Instant::now(),
            });
            async move {
                read_response_body(body, shared.config.max_response_body_bytes)
                    .await
                    .map_err(PoolError::Response)
            }
        })
        .await;
    // A body error still crosses the pool as an error so unread bytes never
    // make this lease reusable. The response head can outlive the connection.
    let _ = lease.release();
    let body = match exchange {
        Ok(body) => Ok(body),
        Err(PoolError::Response(message)) => Err(message),
        Err(error) => {
            #[cfg(any(
                offload_one_shot,
                feature = "ordinary-offload-preview",
                all(test, unix, feature = "forecasting", offload_profiles)
            ))]
            if cloud {
                return Err(error.to_string());
            }
            return pool_failure(error, shared, timeout_ms).map(HttpDispatch::Outcome);
        }
    };
    let WireResponseHead {
        status,
        headers,
        received_wall,
        received_mono,
    } = response_head.expect("a body result has a response head");
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    if let Some(target) = cloud_target {
        let expected_node = {
            #[cfg(any(
                offload_one_shot,
                all(test, unix, feature = "forecasting", offload_profiles)
            ))]
            {
                route_fence
                    .as_ref()
                    .map(crate::offload_invocation::RouteFence::remote_node)
            }
            #[cfg(not(any(
                offload_one_shot,
                all(test, unix, feature = "forecasting", offload_profiles)
            )))]
            {
                None
            }
        };
        let body = body?;
        let answer =
            crate::offload_http::native_admission_refusal(status, &headers, &body, &target)
                .unwrap_or_else(|| {
                    crate::offload_http::cloud_response(status, &headers, &body, expected_node)
                });
        return Ok(HttpDispatch::Outcome(answer));
    }
    let cold_start = header_first(&headers, "x-cold-start")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    let init_duration_ms =
        header_first(&headers, "x-init-duration-ms").and_then(|value| value.parse::<i64>().ok());

    let marked = header_first(&headers, "x-nanofaas-function-status")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));

    let answer = if marked && (200..=599).contains(&status) {
        marked_answer(status, &body?, &headers, cold_start, init_duration_ms)?
    } else if (200..=299).contains(&status) {
        unmarked_success(&body?, &headers, cold_start, init_duration_ms)?
    } else {
        let received_error = (400..=599).contains(&status) && body.is_ok();
        let answer = external_failure(
            status,
            body,
            &headers,
            cold_start,
            init_duration_ms,
            received_wall,
            received_mono,
        );
        return Ok(if received_error {
            HttpDispatch::ReceivedError(answer)
        } else {
            HttpDispatch::Outcome(answer)
        });
    };
    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    let answer = {
        let mut answer = answer;
        if terminal_cloud {
            answer.attribute_execution_node("cloud");
        }
        #[cfg(any(
            offload_one_shot,
            all(test, unix, feature = "forecasting", offload_profiles)
        ))]
        if let Some(fence) = route_fence {
            answer.attribute_execution_node(fence.local_node());
        }
        answer
    };
    Ok(HttpDispatch::Outcome(answer))
}

/// Warm pool refusals and transport failures. Pending saturation is the exact
/// pinned Java exception text; a pool acquisition timeout uses the configured
/// function timeout because the outer function deadline owns the wording. An
/// earlier function deadline still wins by cancelling this future first.
fn pool_failure(
    error: PoolError,
    shared: &InvocationShared,
    timeout_ms: i32,
) -> Result<TerminalAnswer, String> {
    match error {
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend",
            feature = "ordinary-offload-preview"
        ))]
        PoolError::AdmissionRefused => Ok(TerminalAnswer::error(
            "RUNTIME_HANDLER_SATURATED",
            "Managed target no longer admissible".into(),
            Some(503),
        )),
        PoolError::PendingLimit => Ok(TerminalAnswer::error(
            "RUNTIME_HANDLER_SATURATED",
            format!(
                "Dispatch connection pool is saturated: Pending acquire queue has reached its maximum size of {}",
                shared.config.http_pool_pending_acquire_max_count
            ),
            Some(503),
        )),
        PoolError::Timeout => Ok(TerminalAnswer::error(
            "EXTERNAL_TIMEOUT",
            format!("External request timed out after {timeout_ms}ms"),
            Some(504),
        )),
        other => Err(other.to_string()),
    }
}

async fn read_response_body<B>(body: B, cap: usize) -> Result<Vec<u8>, String>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: std::fmt::Display,
{
    let mut body = std::pin::pin!(body);
    if let Some(length) = body.size_hint().exact()
        && length > cap as u64
    {
        return Err(format!("upstream response body exceeded {cap} bytes"));
    }
    let mut collected = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|error| error.to_string())?;
        let Ok(chunk) = frame.into_data() else {
            // Trailers do not count toward the response-body cap.
            continue;
        };
        if collected.len().saturating_add(chunk.len()) > cap {
            return Err(format!("upstream response body exceeded {cap} bytes"));
        }
        crate::body_buffer::append_within_limit(&mut collected, &chunk, cap);
    }
    Ok(collected)
}

fn marked_answer(
    status: u16,
    body: &[u8],
    headers: &HeaderMap,
    cold_start: bool,
    init_duration_ms: Option<i64>,
) -> Result<TerminalAnswer, String> {
    let output = if body
        .iter()
        .all(|byte| matches!(byte, b' ' | b'\n' | b'\r' | b'\t'))
    {
        None
    } else {
        Some(OutputValue::Raw(Arc::from(parse_raw_json(body)?)))
    };
    let encoding = header_first(headers, "x-nanofaas-encoding");
    let (cold_start, init_duration_ms) = cold_start_metadata(cold_start, init_duration_ms);
    Ok(TerminalAnswer {
        state: TerminalState::Success,
        output,
        error: None,
        status_code: Some(i32::from(status)),
        headers: Some(filter_allowed_response_headers(headers)),
        encoding,
        cold_start,
        init_duration_ms,
        #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
        offload_metadata: None,
        retry_hint: None,
    })
}

fn unmarked_success(
    body: &[u8],
    headers: &HeaderMap,
    cold_start: bool,
    init_duration_ms: Option<i64>,
) -> Result<TerminalAnswer, String> {
    let mut answer = TerminalAnswer::success();
    let (cold_start, init_duration_ms) = cold_start_metadata(cold_start, init_duration_ms);
    answer.cold_start = cold_start;
    answer.init_duration_ms = init_duration_ms;
    // Spring's `HttpHeaders.getContentType` treats an empty first value as
    // absent. A syntactically invalid value, an unsupported text charset, or a
    // duplicate/empty charset parameter is an explicit decode error (502),
    // never a silent UTF-8 or base64 fallback.
    let content_type = header_first(headers, "content-type").filter(|value| !value.is_empty());
    let parsed = match content_type.as_deref() {
        None => None,
        Some(value) => Some(parse_content_type(value)?),
    };
    if let Some(parsed) = &parsed
        && parsed.is_text_plain()
    {
        let charset = match parsed.charset() {
            None => TextCharset::Utf8,
            Some(label) => TextCharset::from_label(label)
                .ok_or_else(|| format!("unsupported charset '{label}'"))?,
        };
        // An absent body is the only "no output" case: an empty body decodes
        // to no output, while a non-empty body made of whitespace is retained.
        if body.is_empty() {
            return Ok(answer);
        }
        let text = charset.decode(body);
        answer.output = Some(OutputValue::Json(Value::String(text)));
        return Ok(answer);
    }
    if body.is_empty() {
        return Ok(answer);
    }
    if let Some(parsed) = &parsed
        && parsed.is_json()
    {
        answer.output = Some(OutputValue::Raw(Arc::from(parse_raw_json(body)?)));
        return Ok(answer);
    }
    answer.output = Some(OutputValue::Json(Value::String(base64_encode(body))));
    answer.encoding = Some("base64".to_string());
    answer.headers = content_type
        .map(|content_type| BTreeMap::from([("content-type".to_string(), content_type)]));
    Ok(answer)
}

fn external_failure(
    upstream_status: u16,
    body: Result<Vec<u8>, String>,
    headers: &HeaderMap,
    cold_start: bool,
    init_duration_ms: Option<i64>,
    received_wall: SystemTime,
    received_mono: Instant,
) -> TerminalAnswer {
    let status = match upstream_status {
        429 | 503 | 504 => upstream_status,
        _ => 502,
    };
    let mut code = "EXTERNAL_ERROR".to_string();
    // Java reads the error body through the String decoder before parsing its
    // runtime error JSON, so the declared charset (for any media type) applies.
    // A charset outside D12 is reported explicitly instead of being decoded
    // with the wrong table; that explicit error is HTTP 502, not the upstream
    // status, because the control plane cannot honour the declaration.
    let mut message = match body {
        Err(message) => message,
        Ok(body) => match error_body_text(&body, headers, upstream_status) {
            Ok(message) => message,
            Err(message) => {
                let (cold_start, init_duration_ms) =
                    cold_start_metadata(cold_start, init_duration_ms);
                let mut answer = TerminalAnswer::error(&code, message, Some(502));
                answer.cold_start = cold_start;
                answer.init_duration_ms = init_duration_ms;
                return answer;
            }
        },
    };
    if let Ok(value) = serde_json::from_str::<Value>(&message)
        && let Some(error) = value.get("error")
    {
        let runtime_code = error.get("code").and_then(Value::as_str);
        let runtime_message = error.get("message").and_then(Value::as_str);
        let recognized = (upstream_status == 429
            && matches!(
                runtime_code,
                Some("RUNTIME_HANDLER_SATURATED") | Some("RUNTIME_CALLBACK_SATURATED")
            ))
            || (upstream_status == 503 && runtime_code == Some("RUNTIME_STOPPING"));
        if recognized
            && let (Some(runtime_code), Some(runtime_message)) = (runtime_code, runtime_message)
        {
            code = runtime_code.to_string();
            message = runtime_message.to_string();
        }
    }
    // Only an unmarked 429/503 carries a retry hint, exactly as
    // `ExternalDispatcher` parses `Retry-After`. The same parse decides whether
    // the wire header is retained in the outward envelope.
    let retry_hint = if matches!(upstream_status, 429 | 503) {
        parse_retry_after(headers, received_wall, received_mono)
    } else {
        None
    };
    let retry_headers = retry_hint.and_then(|_| retry_after_header(headers));
    let (cold_start, init_duration_ms) = cold_start_metadata(cold_start, init_duration_ms);
    TerminalAnswer {
        state: TerminalState::Error,
        output: None,
        error: Some(ErrorInfo {
            code: Some(code),
            message: Some(message),
        }),
        status_code: Some(i32::from(status)),
        headers: retry_headers,
        encoding: None,
        cold_start,
        init_duration_ms,
        #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
        offload_metadata: None,
        retry_hint,
    }
}

/// Java `AttemptCompletion.completeUnderLock`: `markColdStart` is called only
/// when the dispatch reported a cold start. The raw optional duration is kept
/// internally: absent/invalid means no init timer sample, while the archive
/// boundary maps a cold absent value to zero to preserve the wire behavior. A
/// warm dispatch never carries an init duration into the outcome, even if the
/// runtime sent one.
fn cold_start_metadata(cold_start: bool, init_duration_ms: Option<i64>) -> (bool, Option<i64>) {
    if cold_start {
        (true, init_duration_ms)
    } else {
        (false, None)
    }
}

/// The retry-exhaustion path (`concludeExhaustedRetry` /
/// `retryExhaustedUnderLock`) records only the failed answer's error, status and
/// headers; it never calls `markColdStart`, so the archived outcome is warm with
/// no init duration.
fn without_cold_start(mut answer: Arc<TerminalAnswer>) -> Arc<TerminalAnswer> {
    if answer.cold_start || answer.init_duration_ms.is_some() {
        // Unique ownership clears metadata without copying the error body.
        // If another reader still shares the answer, copy-on-write preserves
        // that reader's original cold metadata.
        let metadata = Arc::make_mut(&mut answer);
        metadata.cold_start = false;
        metadata.init_duration_ms = None;
    }
    answer
}

/// Java `ExecutionCompletionHandler.completed`: success/error always follows the
/// selected answer; cold/warm follows a real attempt. `retryExhausted` is the
/// `NO_ATTEMPT` conclusion (`retryExhaustedUnderLock`), which records the
/// preceding failure without a start counter even though the archived answer
/// was made warm. A normal final completion keeps the attempt's cold metadata.
fn completion_disposition(retry_exhausted: bool, answer: &TerminalAnswer) -> CompletionObservation {
    CompletionObservation {
        success: !retry_exhausted && answer.state == TerminalState::Success,
        start: if retry_exhausted {
            None
        } else if answer.cold_start {
            Some(StartKind::Cold)
        } else {
            Some(StartKind::Warm)
        },
    }
}

/// Java `Outcome.initDurationMsOrNull`: the `NO_INIT` sentinel (-1) maps to null
/// on the archived view, while zero and other negative values are retained.
/// A cold answer whose raw duration is absent still archives as zero, which is
/// the original public behavior; internally it stays absent so no init timer
/// sample is recorded.
fn archived_init_duration_ms(cold_start: bool, init_duration_ms: Option<i64>) -> Option<i64> {
    match init_duration_ms {
        Some(-1) => None,
        Some(value) => Some(value),
        None if cold_start => Some(0),
        None => None,
    }
}

/// Java `String.trim` on the header's bytes: only bytes at or below U+0020 are
/// removed. Comparing bytes keeps an obs-text occurrence visible, so it cannot
/// be discarded to make conflicting values look identical.
fn java_trim_bytes(value: &[u8]) -> &[u8] {
    let start = value
        .iter()
        .position(|byte| *byte > b' ')
        .unwrap_or(value.len());
    let end = value
        .iter()
        .rposition(|byte| *byte > b' ')
        .map_or(start, |index| index + 1);
    &value[start..end]
}

/// `ExternalDispatcher.parseRetryAfter`: delta-seconds or an HTTP date,
/// duplicate values must be identical after trimming, and any overflow means
/// the hint is effectively never. The wire wall time is translated to the
/// monotonic clock once, here at receipt.
fn parse_retry_after(
    headers: &HeaderMap,
    received_wall: SystemTime,
    received_mono: Instant,
) -> Option<RetryHint> {
    let values: Vec<&[u8]> = headers
        .get_all("retry-after")
        .iter()
        .map(axum::http::HeaderValue::as_bytes)
        .collect();
    let first = java_trim_bytes(values.first()?);
    if first.is_empty() || values.iter().any(|value| java_trim_bytes(value) != first) {
        return None;
    }
    let first = std::str::from_utf8(first).ok()?;
    if first.chars().all(|character| character.is_ascii_digit()) {
        let Ok(seconds) = first.parse::<i64>() else {
            // `Long.parseLong` overflow -> Instant.MAX in Java.
            return Some(RetryHint::Never);
        };
        let Some(wall) = received_wall.checked_add(Duration::from_secs(seconds as u64)) else {
            return Some(RetryHint::Never);
        };
        return Some(translate_retry_wall(wall, received_wall, received_mono));
    }
    let Ok(wall) = httpdate::parse_http_date(first) else {
        return None;
    };
    if wall < UNIX_EPOCH {
        return None;
    }
    Some(translate_retry_wall(wall, received_wall, received_mono))
}

/// Translates a wire wall time to monotonic eligibility. A date already in the
/// past cannot lengthen (and therefore cannot shorten) the local backoff; a
/// date too far ahead to represent is effectively never.
fn translate_retry_wall(
    wall: SystemTime,
    received_wall: SystemTime,
    received_mono: Instant,
) -> RetryHint {
    match wall.duration_since(received_wall) {
        Ok(ahead) => match received_mono.checked_add(ahead) {
            Some(at) => RetryHint::At(at),
            None => RetryHint::Never,
        },
        Err(_) => RetryHint::At(received_mono),
    }
}

/// The outward `Retry-After` header: only present when the hint parsed, and the
/// first wire value trimmed, exactly as `ExternalDispatcher.externalFailure`.
fn retry_after_header(headers: &HeaderMap) -> Option<BTreeMap<String, String>> {
    let first = headers.get_all("retry-after").iter().next()?;
    let trimmed = java_trim_bytes(first.as_bytes());
    Some(BTreeMap::from([(
        "retry-after".to_string(),
        latin1_bytes(trimmed),
    )]))
}

fn filter_allowed_response_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut filtered = BTreeMap::new();
    for name in headers.keys() {
        let key = name.as_str().to_ascii_lowercase();
        if !ALLOWED_RESPONSE_HEADERS.contains(&key.as_str()) {
            continue;
        }
        if let Some(value) = headers.get(name) {
            // First value wins; D10 lowercases the key and preserves the value.
            filtered
                .entry(key)
                .or_insert_with(|| latin1_header_value(value));
        }
    }
    filtered
}

/// The first value of a control header, bound as a Latin-1 String exactly as
/// Netty/Spring would. `getFirst` is the first occurrence only.
fn header_first(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name).map(latin1_header_value)
}

/// Java's non-2xx path reads the body as a String with the declared charset
/// (default UTF-8) before `externalFailure` extracts a runtime error code.
/// `bodyToMono(String.class)` yields an empty Mono for an absent body, which
/// Java replaces with the status code.
///
/// A syntactically invalid Content-Type keeps the upstream status and retry
/// hint, as Java's `onErrorResume` does, and reports the parse failure
/// explicitly. A well-formed but unsupported charset returns `Err`: D12 makes
/// that an explicit 502 even when the body is empty, so it must not be decoded
/// with a guessed table.
fn error_body_text(
    body: &[u8],
    headers: &HeaderMap,
    upstream_status: u16,
) -> Result<String, String> {
    let content_type = header_first(headers, "content-type").filter(|value| !value.is_empty());
    let charset = match content_type.as_deref() {
        None => TextCharset::Utf8,
        Some(value) => match parse_content_type(value) {
            Err(message) => return Ok(message),
            Ok(parsed) => match parsed.charset() {
                None => TextCharset::Utf8,
                Some(label) => match TextCharset::from_label(label) {
                    Some(charset) => charset,
                    None => return Err(format!("unsupported charset '{label}'")),
                },
            },
        },
    };
    if body.is_empty() {
        Ok(upstream_status.to_string())
    } else {
        Ok(charset.decode(body))
    }
}

fn parse_raw_json(body: &[u8]) -> Result<Box<RawValue>, String> {
    let text = std::str::from_utf8(body).map_err(|error| error.to_string())?;
    RawValue::from_string(text.to_string()).map_err(|error| error.to_string())
}

fn base64_encode(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// Builds the 408 waiter-timeout envelope: status `timeout`, every payload
/// field null, no `waiterTimedOut` field.
pub fn waiter_timeout_response(execution_id: &str) -> InvocationResponse {
    InvocationResponse {
        execution_id: execution_id.to_string(),
        status: "timeout".to_string(),
        output: None,
        error: None,
        status_code: None,
        headers: None,
        encoding: None,
    }
}

/// Header names the API emits from the envelope. Kept here so the casing policy
/// is explicit: names are lowercase (D10), values are preserved.
pub fn header_name(name: &str) -> Option<HeaderName> {
    HeaderName::try_from(name.to_ascii_lowercase()).ok()
}

/// Encode an outward header value exactly as Netty's `HttpHeadersEncoder` does:
/// `setCharSequence(..., US_ASCII)` maps each UTF-16 code unit at or below U+00FF
/// to its Latin-1 byte and substitutes `?` for every larger unit (including both
/// halves of a supplementary code point). A Latin-1-decoded wire value therefore
/// round-trips to its original bytes instead of being re-encoded as UTF-8, while
/// a callback's JSON Unicode value keeps its JSON form and follows Netty on the
/// wire. Invalid header bytes (CR/LF and other controls) are refused, preserving
/// the existing skip-invalid-header policy.
pub fn header_value(value: &str) -> Option<HeaderValue> {
    let bytes: Vec<u8> = value
        .encode_utf16()
        .map(|unit| if unit > 0xFF { b'?' } else { unit as u8 })
        .collect();
    HeaderValue::from_bytes(&bytes).ok()
}

#[cfg(test)]
pub(crate) async fn dispatch_managed_attempt_for_test(
    state: &crate::AppState,
    function: &str,
    execution_id: &str,
) -> TerminalAnswer {
    let crate::registry::DispatchLookup::Available(spec, generation) =
        state.dispatch_lookup(function)
    else {
        panic!("managed test function must be registered");
    };
    dispatch(
        state.invocation(),
        AttemptContext {
            execution_id: execution_id.to_owned(),
            attempt: 1,
            spec,
            input: DispatchInput::External(Bytes::from_static(br#"{"input":1}"#)),
            idempotency_header: None,
            trace_id: None,
        },
        &FunctionGeneration::new(function, generation).unwrap(),
    )
    .await
}

#[cfg(test)]
#[path = "../tests/support/dispatch_retry_hint_matrix.rs"]
mod dispatch_retry_hint_matrix;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn function_status_accepts_only_the_inclusive_200_to_599_range() {
        for (code, expected_http, valid) in [
            (199, 200, false),
            (200, 200, true),
            (503, 503, true),
            (599, 599, true),
            (600, 200, false),
            (999, 200, false),
        ] {
            let mut answer = TerminalAnswer::success();
            answer.status_code = Some(code);
            assert_eq!(answer.http_status(), expected_http, "{code}");
            assert_eq!(answer.function_decided(), valid, "{code}");
        }
    }

    #[test]
    fn upstream_body_preserves_raw_json_in_small_and_large_envelopes() {
        let short = r#"{"a": 1.50, "città":[ ]}"#.to_owned();
        let large = format!(r#"["{}"]"#, "città-".repeat(20_000));
        for lexeme in [short, large] {
            let raw = RawValue::from_string(lexeme.clone()).unwrap();
            let body = upstream_body(
                &raw,
                Some(BTreeMap::from([("k".into(), "v".into())])),
                BTreeMap::new(),
            )
            .unwrap();
            let expected = format!(
                r#"{{"input":{},"metadata":{{"k":"v"}},"headers":{{}}}}"#,
                lexeme
            );
            assert_eq!(body, expected.into_bytes());
        }
    }

    #[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
    #[test]
    fn ordinary_pressure_keeps_local_raw_input_until_redirect() {
        let input: Arc<RawValue> = Arc::from(RawValue::from_string("[ 12, 34 ]".into()).unwrap());
        let target = crate::offload_http::pressure_target(
            &crate::config::OrdinaryOffloadConfig::default(),
            Some(&nanofaas_protocol::OffloadPolicy {
                enabled: None,
                target_url: Some("http://127.0.0.1:8080".into()),
                mode: None,
            }),
            &HeaderMap::new(),
        )
        .unwrap();
        let mut candidate = DispatchInput::PlannedOrdinaryPressure(Box::new(OrdinaryPressure {
            input: OrdinaryPressureInput::Local {
                input: Arc::clone(&input),
                metadata: Some(BTreeMap::from([("trace".into(), "fixture".into())])),
                headers: BTreeMap::new(),
            },
            forward: crate::offload_http::OrdinaryCloudForward::new(
                target,
                "echo",
                &HeaderMap::new(),
            ),
        }));

        let mut queued = candidate.clone();
        assert!(queued.resolve_ordinary_pressure(None));
        let DispatchInput::Local(queued_input) = queued else {
            panic!("a locally accepted input must remain local");
        };
        assert!(Arc::ptr_eq(&input, &queued_input));

        assert!(candidate.resolve_ordinary_pressure(Some(crate::capacity::OffloadTrigger::Depth)));
        let DispatchInput::PlannedOrdinaryCloud(body, _) = candidate else {
            panic!("a pressure refusal must select the configured target");
        };
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["input"], serde_json::json!([12, 34]));
        assert_eq!(request["metadata"]["trace"], "fixture");
    }

    /// Source-conformance probe for the pinned `RetainedInputLease` state
    /// machine: the canonical base owner starts at one reference, a retain at
    /// or above `max` throws, the base close is idempotent, and the last
    /// holder is the only one that drains the reservation. This models the
    /// class's observable transitions; it is not a Java execution.
    #[test]
    fn retained_input_reference_state_matches_the_pinned_lease() {
        let gauge = Arc::new(AtomicUsize::new(0));
        let references = InputReferences::new(2, Arc::clone(&gauge));
        assert_eq!(references.current(), 1);
        assert_eq!(gauge.load(Ordering::Relaxed), 1);

        let first = references.retain().expect("one reader below the cap");
        assert_eq!(references.current(), 2);
        assert_eq!(references.peak(), 2);
        assert_eq!(
            references.retain().expect_err("retain at max must throw"),
            InputReferenceError::Limit
        );
        assert_eq!(
            gauge.load(Ordering::Relaxed),
            2,
            "a refusal does not charge"
        );

        drop(first);
        assert_eq!(references.current(), 1);
        let retry = references.retain().expect("a released slot is reusable");
        assert_eq!(references.current(), 2);

        references.release_base();
        assert_eq!(references.current(), 1);
        references.release_base();
        assert_eq!(
            references.current(),
            1,
            "a duplicate base close must not release the physical reader"
        );
        assert_eq!(
            references.retain().expect_err("base is closed"),
            InputReferenceError::BaseReleased
        );

        drop(retry);
        assert_eq!(references.current(), 0);
        assert_eq!(gauge.load(Ordering::Relaxed), 0);
    }

    /// Java's `maxReferences` counts the base owner, so a cap of one accepts
    /// the base reservation but refuses the first physical reader.
    #[test]
    fn max_one_accepts_the_base_but_refuses_the_first_physical_reader() {
        let gauge = Arc::new(AtomicUsize::new(0));
        let references = InputReferences::new(1, Arc::clone(&gauge));
        assert_eq!(references.current(), 1);
        assert_eq!(
            references.retain().expect_err("max one leaves no room"),
            InputReferenceError::Limit
        );
        assert_eq!(gauge.load(Ordering::Relaxed), 1);

        references.release_base();
        assert_eq!(references.current(), 0);
        assert_eq!(gauge.load(Ordering::Relaxed), 0);
        assert_eq!(
            references.retain().expect_err("no reader after settlement"),
            InputReferenceError::BaseReleased
        );
        assert_eq!(gauge.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn contended_retain_release_stays_bounded_and_returns_to_zero() {
        let gauge = Arc::new(AtomicUsize::new(0));
        let references = InputReferences::new(4, Arc::clone(&gauge));
        let mut threads = Vec::new();
        for _ in 0..8 {
            let references = Arc::clone(&references);
            threads.push(std::thread::spawn(move || {
                for _ in 0..2_000 {
                    if let Ok(guard) = references.retain() {
                        std::hint::black_box(&guard);
                        drop(guard);
                    }
                }
            }));
        }
        for thread in threads {
            thread.join().expect("retain/release thread");
        }
        assert!(
            references.peak() <= 4,
            "the cap must never be exceeded under contention"
        );
        assert_eq!(references.current(), 1, "only the base owner remains");
        assert_eq!(gauge.load(Ordering::Relaxed), 1);
        references.release_base();
        assert_eq!(references.current(), 0);
        assert_eq!(gauge.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn uuid_shape_is_version_four() {
        let config = Config {
            experimental_in_memory: true,
            ..Config::default()
        };
        let shared = InvocationShared::new(config).expect("client");
        let mut ids = std::collections::HashSet::with_capacity(10_000);
        for _ in 0..10_000 {
            let id = shared.next_execution_id();
            assert_eq!(id.len(), 36);
            assert_eq!(id.as_bytes()[14], b'4');
            assert!(matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
            for (index, byte) in id.bytes().enumerate() {
                if matches!(index, 8 | 13 | 18 | 23) {
                    assert_eq!(byte, b'-', "{id}");
                } else {
                    assert!(matches!(byte, b'0'..=b'9' | b'a'..=b'f'), "{id}");
                }
            }
            assert!(ids.insert(id), "execution IDs must be unique");
        }
    }

    #[test]
    fn base64_matches_known_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(&[0xff, 0x00]), "/wA=");
    }

    #[test]
    fn rfc3339_shape() {
        let time = UNIX_EPOCH + Duration::from_secs(1_767_225_600);
        let formatted = format_rfc3339(time);
        assert_eq!(formatted, "2026-01-01T00:00:00.000000000Z");
    }

    /// A terminal status snapshot shares the retained answer instead of
    /// cloning its output, error, headers or encoding under the lock.
    #[tokio::test]
    async fn terminal_status_snapshot_shares_the_retained_answer_allocation() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .expect("client");
        let started = SystemTime::now();
        let finished = started + Duration::from_millis(1);
        let large = "snapshot-output-".repeat(65_536);
        let answer = Arc::new(TerminalAnswer {
            state: TerminalState::Success,
            output: Some(OutputValue::Json(Value::String(large.clone()))),
            error: Some(ErrorInfo {
                code: None,
                message: None,
            }),
            status_code: Some(0),
            headers: Some(BTreeMap::from([("x-test".to_string(), "v".to_string())])),
            encoding: Some("base64".to_string()),
            cold_start: true,
            init_duration_ms: Some(-1),
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: None,
            retry_hint: None,
        });
        {
            let mut inner = shared.lock_inner();
            insert_outcome(
                &mut inner,
                &shared.config,
                "snapshot".to_string(),
                RetainedOutcome {
                    answer: Arc::clone(&answer),
                    started_at: started,
                    finished_at: finished,
                    weight: outcome_weight("snapshot", &answer),
                    expires_at: Some(Instant::now() + Duration::from_secs(60)),
                    sequence: 0,
                },
            );
        }

        let snapshot = shared.status_snapshot("snapshot").expect("terminal");
        let ExecutionStatusSnapshot::Terminal {
            answer: snapshot_answer,
            ..
        } = &snapshot
        else {
            panic!("an archived outcome must be a terminal snapshot");
        };
        assert!(
            Arc::ptr_eq(snapshot_answer, &answer),
            "the snapshot must share the retained TerminalAnswer"
        );
        let (snapshot_ptr, original_ptr) =
            match (snapshot_answer.output.as_ref(), answer.output.as_ref()) {
                (
                    Some(OutputValue::Json(Value::String(snapshot_value))),
                    Some(OutputValue::Json(Value::String(original_value))),
                ) => (snapshot_value.as_ptr(), original_value.as_ptr()),
                _ => panic!("expected a text output"),
            };
        assert_eq!(
            snapshot_ptr, original_ptr,
            "the snapshot must not deep-clone a text output"
        );

        // Every archived null/sentinel and the full field set are preserved,
        // and the borrowed view serializes exactly like the owned DTO.
        let view: Value = serde_json::to_value(snapshot.view()).unwrap();
        assert_eq!(view["executionId"], "snapshot");
        assert_eq!(view["status"], "success");
        assert_eq!(view["output"], large);
        assert_eq!(
            view["error"],
            serde_json::json!({"code": null, "message": null})
        );
        assert_eq!(view["statusCode"], Value::Null);
        assert_eq!(view["coldStart"], true);
        assert_eq!(view["initDurationMs"], Value::Null);
        assert_eq!(view["headers"], serde_json::json!({"x-test": "v"}));
        assert_eq!(view["encoding"], "base64");
        assert!(view["startedAt"].is_string());
        assert!(view["finishedAt"].is_string());
        let owned = shared.status("snapshot").expect("owned status");
        assert_eq!(
            serde_json::to_vec(&snapshot.view()).unwrap(),
            serde_json::to_vec(&owned).unwrap(),
            "the borrowed view must keep the owned status wire bytes"
        );
    }

    /// Live status is snapshotted without entering the delivery cache and
    /// changes when the execution reaches its terminal outcome.
    #[tokio::test]
    async fn status_snapshot_follows_live_then_terminal_state() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .expect("client");
        let (waiter, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "live-then-terminal",
            "fn",
            1,
            0,
            SystemTime::now(),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Notify::new()),
            waiter,
        ));
        let queued = shared.status_snapshot("live-then-terminal").unwrap();
        let queued: Value = serde_json::to_value(queued.view()).unwrap();
        assert_eq!(queued["status"], "queued");
        assert_eq!(queued["finishedAt"], Value::Null);
        assert_eq!(queued["output"], Value::Null);

        assert!(matches!(
            shared.begin_attempt("live-then-terminal", 1),
            AttemptStart::Started(_)
        ));
        let running = shared.status_snapshot("live-then-terminal").unwrap();
        let running: Value = serde_json::to_value(running.view()).unwrap();
        assert_eq!(running["status"], "running");

        let _ = shared.complete_task("live-then-terminal", None, &TerminalAnswer::success());
        let terminal = shared.status_snapshot("live-then-terminal").unwrap();
        assert!(matches!(terminal, ExecutionStatusSnapshot::Terminal { .. }));
        let terminal: Value = serde_json::to_value(terminal.view()).unwrap();
        assert_eq!(terminal["status"], "success");
        assert!(terminal["finishedAt"].is_string());
    }

    #[cfg(any(
        offload_one_shot,
        feature = "ordinary-offload-preview",
        all(unix, feature = "forecasting", offload_profiles)
    ))]
    #[tokio::test]
    async fn waiter_timeout_reads_the_confirmed_node_after_terminal_settlement() {
        for outcome_bytes in [1, Config::default().outcome_bytes] {
            let shared = InvocationShared::new(Config {
                experimental_in_memory: true,
                outcome_bytes,
                ..Config::default()
            })
            .unwrap();
            let (waiter, _receiver) = oneshot::channel();
            assert!(shared.publish_live(
                "settling",
                "fn",
                1,
                0,
                SystemTime::now(),
                Arc::new(AtomicBool::new(false)),
                Arc::new(Notify::new()),
                waiter,
            ));
            let mut answer = TerminalAnswer::success();
            answer.attribute_execution_node("worker-a");
            assert!(shared.complete_task("settling", Some(2), &answer).is_none());
            assert!(shared.waiter_execution_node("settling").is_none());
            assert!(shared.complete_task("settling", Some(1), &answer).is_some());
            assert_eq!(
                shared.waiter_execution_node("settling").as_deref(),
                Some("worker-a")
            );

            shared.remove_completed("settling");
            assert_eq!(shared.snapshot().live, 0);
            let expected = (outcome_bytes > 1).then_some("worker-a");
            assert_eq!(
                shared.waiter_execution_node("settling").as_deref(),
                expected
            );
            if let Some(outcome) = shared.lock_inner().outcomes.get_mut("settling") {
                outcome.expires_at = Some(Instant::now());
            }
            assert!(shared.waiter_execution_node("settling").is_none());
        }
    }

    /// A settled record whose outcome was evicted or declined is not revived
    /// as a live "running" status while its transport drains.
    #[tokio::test]
    async fn status_snapshot_does_not_revive_a_completed_record_without_outcome() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .expect("client");
        let (waiter, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "draining",
            "fn",
            1,
            0,
            SystemTime::now(),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Notify::new()),
            waiter,
        ));
        let _ = shared.complete_task("draining", None, &TerminalAnswer::success());
        assert_eq!(
            shared.snapshot().outcomes,
            1,
            "the fixture must archive an outcome first"
        );
        {
            let mut inner = shared.lock_inner();
            inner.outcomes.remove("draining");
            inner.outcome_order.clear();
        }
        assert!(
            shared.status_snapshot("draining").is_none(),
            "a completed draining record without an outcome has no public status"
        );
        assert!(shared.status("draining").is_none());
    }

    /// Expiry removes the outcome before the snapshot is built; no cached or
    /// stale lifecycle state can survive the sweep.
    #[tokio::test]
    async fn status_snapshot_does_not_return_an_expired_outcome() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .expect("client");
        let now = SystemTime::now();
        let answer = Arc::new(TerminalAnswer::success());
        {
            let mut inner = shared.lock_inner();
            insert_outcome(
                &mut inner,
                &shared.config,
                "expired-snapshot".to_string(),
                RetainedOutcome {
                    answer,
                    started_at: now,
                    finished_at: now,
                    weight: 1,
                    expires_at: Some(Instant::now() - Duration::from_secs(1)),
                    sequence: 0,
                },
            );
        }
        assert!(shared.status_snapshot("expired-snapshot").is_none());
    }

    #[test]
    fn outcome_weight_prices_the_rust_record_and_duplicate_id() {
        let id = "01234567-89ab-4cde-8f01-23456789abcd";
        let answer = TerminalAnswer::success();
        let weight = outcome_weight(id, &answer);
        let record = std::mem::size_of::<RetainedOutcome>();
        assert!(
            weight
                >= record
                    + OUTCOME_MAP_SLOT_BYTES
                    + OUTCOME_ORDER_SLOT_BYTES
                    + 2 * string_bytes(id),
            "weight {weight} must include the record, map slot, order slot and duplicated id"
        );
        assert!(
            weight > 116,
            "the Java 116-byte compact outcome underestimates the Rust record"
        );

        let error = TerminalAnswer::error("EXECUTION_EXPIRED", "message".to_string(), None);
        assert!(
            outcome_weight(id, &error) > weight,
            "error strings must add to the retained weight"
        );
    }

    #[tokio::test]
    async fn attach_does_not_abort_an_already_published_execution() {
        let config = Config {
            experimental_in_memory: true,
            ..Config::default()
        };
        let shared = InvocationShared::new(config).expect("client");
        let started = SystemTime::now();
        let (waiter, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "race",
            "fn",
            1,
            0,
            started,
            Arc::new(AtomicBool::new(false)),
            Arc::new(Notify::new()),
            waiter,
        ));
        shared.complete_task("race", None, &TerminalAnswer::success());

        let (done_tx, done_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            let _ = done_tx.send(());
        });
        shared.attach_task("race", task);
        let completed = tokio::time::timeout(Duration::from_secs(1), done_rx)
            .await
            .expect("attachment must not block");
        assert!(
            completed.is_ok(),
            "attach aborted an execution that had already published its result"
        );
    }

    #[tokio::test]
    async fn attach_aborts_a_task_after_shutdown_drained_its_record() {
        let config = Config {
            experimental_in_memory: true,
            ..Config::default()
        };
        let shared = InvocationShared::new(config).expect("client");
        let (waiter, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "closed",
            "fn",
            1,
            0,
            SystemTime::now(),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Notify::new()),
            waiter,
        ));
        shared.begin_shutdown();

        let (done_tx, done_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            let _ = done_tx.send(());
        });
        shared.attach_task("closed", task);
        let completed = tokio::time::timeout(Duration::from_secs(1), done_rx)
            .await
            .expect("attachment must not block");
        assert!(
            completed.is_err(),
            "a task attached after shutdown must be cancelled"
        );
    }

    #[tokio::test]
    async fn administrative_expiration_uses_the_bounded_retention_path() {
        let success_answer = TerminalAnswer::success();
        let expiry_answer = TerminalAnswer::error(
            "EXECUTION_EXPIRED",
            "Execution exceeded its maximum lifetime before a dispatch outcome arrived".into(),
            None,
        );
        let success_weight = outcome_weight("success-id", &success_answer);
        let expiry_weight = outcome_weight("expired-id", &expiry_answer);
        let cap = success_weight + expiry_weight - 1;
        let capacity = Arc::new(CapacityRegistry::with_profile(
            crate::config::MetricsProfile::Advanced,
        ));
        let shared = InvocationShared::with_capacity(
            Config {
                experimental_in_memory: true,
                outcome_bytes: cap,
                max_lifetime: Duration::from_millis(50),
                sync_outcome_ttl: Duration::from_secs(60),
                ..Config::default()
            },
            Arc::new(AllowAllGenerations),
            capacity,
        )
        .expect("client");
        shared.capacity().install_generation(
            "fn",
            FunctionGeneration::new("fn", 1).expect("valid generation"),
            1,
            i32::MAX,
        );

        let now = SystemTime::now();
        {
            let mut inner = shared.lock_inner();
            insert_outcome(
                &mut inner,
                &shared.config,
                "success-id".to_string(),
                RetainedOutcome {
                    answer: Arc::new(success_answer),
                    started_at: now,
                    finished_at: now,
                    weight: success_weight,
                    expires_at: Some(Instant::now() + Duration::from_secs(60)),
                    sequence: 0,
                },
            );
            inner.live.insert(
                "expired-id".to_string(),
                LiveExecution {
                    status: "running",
                    name: "fn".to_string(),
                    generation: 1,
                    max_retries: 0,
                    started_at: now - Duration::from_secs(1),
                    admitted_at: Instant::now() - Duration::from_secs(1),
                    kind: InvocationKind::Sync,
                    attempt_enqueued_at: Instant::now() - Duration::from_secs(1),
                    attempt_started_at: None,
                    attempt: 1,
                    completed: false,
                    logical_released: Arc::new(AtomicBool::new(false)),
                    input_references: InputReferences::new(
                        shared.config.max_input_references,
                        Arc::clone(&shared.input_references_gauge),
                    ),
                    idempotency_key: None,
                    readable: false,
                    queued: false,
                    retry_queued_input: None,
                    waiters: Vec::new(),
                    task: None,
                    retry_due: None,
                    retry_answer: None,
                    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
                    last_execution_node: None,
                    retry_wake: Arc::new(Notify::new()),
                    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
                    ownership: None,
                    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
                    grant_tx: None,
                    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
                    queue_size: 0,
                },
            );
        }

        shared.sweep();
        shared.sweep();

        let counters = shared.capacity().application_metric_snapshot()["fn"];
        assert_eq!(
            counters.error, 1,
            "administrative expiry counts one EXECUTION_EXPIRED error"
        );
        assert_eq!(counters.success, 0);
        assert_eq!(
            counters.cold_start, 0,
            "administrative expiry never dispatched"
        );
        assert_eq!(
            counters.warm_start, 0,
            "administrative expiry never dispatched"
        );
        let timers = shared
            .capacity()
            .function_timer_snapshot("fn")
            .expect("current timer owner");
        assert_eq!(timers.e2e.count, 1, "terminal e2e fires with no waiter");
        assert_eq!(timers.latency.count, 0, "NO_ATTEMPT skips service latency");
        let detailed = timers.detailed.as_ref().expect("detailed timers");
        assert_eq!(detailed.queue_wait.count, 0, "NO_ATTEMPT skips queue wait");
        assert_eq!(
            detailed.init.count, 0,
            "administrative expiry never sampled init"
        );
        let completion = &detailed.completion;
        assert_eq!(
            completion[TimerPath::Sync.index()][TimerOutcome::Error.index()].count,
            1,
            "EXECUTION_EXPIRED classifies as error"
        );

        let inner = shared.lock_inner();
        assert!(inner.live.is_empty());
        assert_eq!(inner.outcomes.len(), 1);
        assert!(inner.outcomes.contains_key("expired-id"));
        assert!(!inner.outcomes.contains_key("success-id"));
        assert_eq!(inner.outcome_bytes, expiry_weight);
        assert!(inner.outcome_bytes <= cap);
        assert_eq!(
            inner.outcomes["expired-id"].answer.state,
            TerminalState::Error
        );
        assert!(
            inner.outcome_order.len() <= inner.outcomes.len().saturating_mul(2) + 64,
            "the expiration insertion must keep the order index bounded"
        );
    }

    /// `InvocationController.parseDispatchAttempt` uses `Integer.parseInt`
    /// without trim. These are parser-level observations; the HTTP transport
    /// removes wire OWS before the controller sees the value.
    #[test]
    fn dispatch_attempt_parsing_matches_java_integer_semantics() {
        assert_eq!(parse_dispatch_attempt(None), None);
        assert_eq!(parse_dispatch_attempt(Some("")), None);
        assert_eq!(parse_dispatch_attempt(Some("   ")), None);
        assert_eq!(parse_dispatch_attempt(Some("0")), None);
        assert_eq!(parse_dispatch_attempt(Some("-1")), None);
        assert_eq!(parse_dispatch_attempt(Some("not-an-int")), None);
        assert_eq!(parse_dispatch_attempt(Some("2147483648")), None);
        assert_eq!(parse_dispatch_attempt(Some(" 1")), None);
        assert_eq!(parse_dispatch_attempt(Some("1 ")), None);
        assert_eq!(parse_dispatch_attempt(Some("+1")), Some(1));
        assert_eq!(parse_dispatch_attempt(Some("01")), Some(1));
        assert_eq!(parse_dispatch_attempt(Some("1")), Some(1));
        assert_eq!(
            parse_dispatch_attempt(Some("2147483647")),
            Some(2_147_483_647)
        );
    }

    #[test]
    fn retry_after_accepts_http_dates_and_rejects_ambiguous_values() {
        let wall = httpdate::parse_http_date("Thu, 24 Sep 2026 12:00:00 GMT").unwrap();
        let now = Instant::now();
        let after_one_second = Some(RetryHint::At(now + Duration::from_secs(1)));
        let parse = |values: &[&'static str]| {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append("retry-after", HeaderValue::from_static(value));
            }
            parse_retry_after(&headers, wall, now)
        };
        for values in [
            &["1"][..],
            &[" 1 ", "1"],
            &["Thu, 24 Sep 2026 12:00:01 GMT"],
            &["Thursday, 24-Sep-26 12:00:01 GMT"],
            &["Thu Sep 24 12:00:01 2026"],
        ] {
            assert_eq!(parse(values), after_one_second, "{values:?}");
        }
        for values in [
            &[][..],
            &["1", "2"],
            &["1", "Thu, 24 Sep 2026 12:00:01 GMT"],
            &["1, 2"],
            &["-1"],
            &[""],
            &["  "],
            &["+1"],
            &["1.5"],
            &["not-a-date"],
        ] {
            assert_eq!(parse(values), None, "{values:?}");
        }
        assert_eq!(parse(&["0"]), Some(RetryHint::At(now)));
        assert_eq!(
            parse(&["Thu, 24 Sep 2026 11:59:59 GMT"]),
            Some(RetryHint::At(now))
        );
        assert_eq!(
            parse(&["999999999999999999999999999999"]),
            Some(RetryHint::Never)
        );
    }

    #[test]
    fn caller_timeout_binds_the_first_repeated_value_and_empty_is_absent() {
        let mut headers = HeaderMap::new();
        assert_eq!(caller_timeout_ms(&headers), Ok(None));
        headers.append(
            HeaderName::from_static("x-timeout-ms"),
            HeaderValue::from_static(""),
        );
        assert_eq!(caller_timeout_ms(&headers), Ok(None));

        headers.clear();
        headers.append(
            HeaderName::from_static("x-timeout-ms"),
            HeaderValue::from_static("50"),
        );
        headers.append(
            HeaderName::from_static("x-timeout-ms"),
            HeaderValue::from_static("100"),
        );
        assert_eq!(caller_timeout_ms(&headers), Ok(Some(50)));

        headers.clear();
        headers.append(
            HeaderName::from_static("x-timeout-ms"),
            HeaderValue::from_static("invalid"),
        );
        assert_eq!(
            caller_timeout_ms(&headers),
            Err(TimeoutHeaderError::Conversion)
        );
    }

    #[test]
    fn latin1_header_values_round_trip_to_the_original_wire_bytes() {
        let value = HeaderValue::from_bytes(&[0xC3, 0xA9]).expect("obs-text header");
        assert_eq!(latin1_header_value(&value), "\u{00C3}\u{00A9}");
        let outward = header_value("\u{00C3}\u{00A9}").expect("outward header");
        assert_eq!(outward.as_bytes(), &[0xC3, 0xA9]);
        // Netty substitutes '?' for every UTF-16 code unit above U+00FF, so the
        // emoji contributes two substitution bytes.
        let outward = header_value("\"€😀\"").expect("unicode header");
        assert_eq!(outward.as_bytes(), b"\"???\"");
    }

    #[test]
    fn repeated_string_header_joins_with_a_comma() {
        let mut headers = HeaderMap::new();
        headers.append(
            HeaderName::from_static("x-trace-id"),
            HeaderValue::from_static("alpha"),
        );
        headers.append(
            HeaderName::from_static("x-trace-id"),
            HeaderValue::from_static("beta"),
        );
        assert_eq!(
            spring_string_header(&headers, "x-trace-id").as_deref(),
            Some("alpha,beta")
        );
        assert_eq!(trace_id(&headers).as_deref(), Some("alpha,beta"));
    }

    #[test]
    fn response_header_policy_filters_and_keeps_first_case_insensitive_value() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("CONTENT-DISPOSITION", "attachment"),
            ("Content-Type", "application/pdf"),
            ("content-type", "text/plain"),
            ("Location", "/somewhere"),
            ("X-Execution-Id", "other-execution"),
            ("X-Cold-Start", "true"),
            ("X-Random-Custom", "ignored"),
        ] {
            headers.append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_static(value),
            );
        }
        assert_eq!(
            filter_allowed_response_headers(&headers),
            BTreeMap::from([
                ("content-disposition".into(), "attachment".into()),
                ("content-type".into(), "application/pdf".into()),
                ("location".into(), "/somewhere".into()),
            ])
        );
        assert!(filter_allowed_response_headers(&HeaderMap::new()).is_empty());
    }

    #[test]
    fn allowed_response_headers_keep_the_first_latin1_value() {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("etag"),
            HeaderValue::from_bytes(b"\"\xC3\xA9\"").expect("obs-text etag"),
        );
        headers.append(
            HeaderName::from_static("etag"),
            HeaderValue::from_static("\"second\""),
        );
        let filtered = filter_allowed_response_headers(&headers);
        assert_eq!(
            filtered.get("etag").map(String::as_str),
            Some("\"\u{00C3}\u{00A9}\"")
        );
    }

    #[test]
    fn caller_header_forwarding_keeps_latin1_first_value_and_strips_hop_by_hop() {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("x-review"),
            HeaderValue::from_bytes(&[0xC3, 0xA9]).expect("obs-text caller header"),
        );
        headers.append(
            HeaderName::from_static("x-review"),
            HeaderValue::from_static("second"),
        );
        headers.insert(
            HeaderName::from_static("connection"),
            HeaderValue::from_static("X-Hop-Data"),
        );
        headers.insert(
            HeaderName::from_static("x-hop-data"),
            HeaderValue::from_static("secret"),
        );
        let forwarded = filtered_caller_headers(&headers);
        assert_eq!(
            forwarded.get("x-review").map(String::as_str),
            Some("\u{00C3}\u{00A9}")
        );
        assert!(!forwarded.contains_key("x-hop-data"));
        assert!(!forwarded.contains_key("connection"));
    }

    #[tokio::test]
    async fn replacing_admission_limits_preserves_existing_reservations() {
        let shared = InvocationShared::new(Config::default()).expect("client");
        let first = shared.admit_execution("first", 1, 7).unwrap();
        let second = shared.admit_execution("second", 1, 7).unwrap();
        let waiter_first = shared.reserve_waiter("first").unwrap();
        let waiter_second = shared.reserve_waiter("second").unwrap();

        shared.lock_inner().limits = InvocationLimits {
            #[cfg(feature = "runtime-config")]
            rate_max_per_second: 1,
            executions_global: 1,
            executions_per_function: 1,
            input_bytes_global: 5,
            input_bytes_per_function: 5,
            waiters_global: 1,
            waiters_per_function: 1,
        };

        let snapshot = shared.snapshot();
        assert_eq!(snapshot.executions_global, 2);
        assert_eq!(snapshot.input_bytes_global, 14);
        assert_eq!(snapshot.waiters_global, 2);
        assert!(matches!(
            shared.admit_execution("third", 1, 1),
            Err(AdmissionError::Execution)
        ));
        assert!(matches!(
            shared.reserve_waiter("third"),
            Err(AdmissionError::Waiter)
        ));

        drop(first);
        drop(waiter_first);
        assert!(matches!(
            shared.admit_execution("third", 1, 1),
            Err(AdmissionError::Execution)
        ));
        assert!(matches!(
            shared.reserve_waiter("third"),
            Err(AdmissionError::Waiter)
        ));
        shared.lock_inner().limits.executions_global = 2;
        assert!(matches!(
            shared.admit_execution("third", 1, 1),
            Err(AdmissionError::Input)
        ));

        drop(second);
        drop(waiter_second);
        assert!(shared.admit_execution("third", 1, 5).is_ok());
        assert!(shared.reserve_waiter("third").is_ok());
    }

    /// A callback selects the outcome and keeps the live record; the transport
    /// answer cannot replace it; a duplicate callback is idempotent.
    #[tokio::test]
    async fn callback_selection_is_single_and_survives_the_transport_answer() {
        let config = Config {
            experimental_in_memory: true,
            ..Config::default()
        };
        let shared = InvocationShared::new(config).expect("client");
        let (waiter, receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "cb",
            "fn",
            1,
            0,
            SystemTime::now(),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Notify::new()),
            waiter,
        ));
        assert!(matches!(
            shared.begin_attempt("cb", 1),
            AttemptStart::Started(_)
        ));

        let callback = TerminalAnswer {
            state: TerminalState::Success,
            output: Some(OutputValue::Json(Value::String("callback".to_string()))),
            error: None,
            status_code: Some(201),
            headers: Some(BTreeMap::from([("location".to_string(), "/x".to_string())])),
            encoding: Some("base64".to_string()),
            cold_start: false,
            init_duration_ms: None,
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: None,
            retry_hint: None,
        };
        let callback = Arc::new(callback);
        let selected = shared
            .complete_callback("cb", Some(1), &callback)
            .into_iter()
            .next()
            .expect("first callback selects the outcome");
        assert!(selected.send(Arc::clone(&callback)).is_ok());
        assert!(receiver.await.is_ok(), "the waiter must be notified");

        assert_eq!(shared.status("cb").unwrap().status, "success");
        assert!(shared.status("cb").unwrap().output.is_none());
        assert_eq!(shared.snapshot().live, 0);
        assert_eq!(
            shared
                .snapshot()
                .concurrency_by_generation
                .get(&1u64)
                .copied(),
            None,
            "no concurrency was acquired by this fixture"
        );

        assert!(
            shared
                .complete_callback("cb", Some(1), &Arc::new(TerminalAnswer::success()))
                .is_empty()
        );
        assert!(
            shared
                .complete_callback("cb", Some(2), &Arc::new(TerminalAnswer::success()))
                .is_empty()
        );

        // The transport answer is the physical drain: it removes the record
        // without replacing the callback outcome.
        assert!(
            shared
                .complete_task("cb", None, &TerminalAnswer::success())
                .is_none()
        );
        assert_eq!(shared.status("cb").unwrap().status, "success");
        assert!(shared.snapshot().live == 0);
    }

    /// A callback that wins before dispatch starts releases the logical
    /// execution reservation once; the input and concurrency remain owned until
    /// the abandoned attempt's ownership guard drops.
    #[tokio::test]
    async fn callback_before_dispatch_releases_each_reservation_once() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .expect("client");
        let ownership = shared
            .admit_execution("fn", 1, 65)
            .expect("execution admitted");
        let slot = shared.try_concurrency_direct("fn", 4).expect("concurrency");
        let physical_generation = slot.generation().id;

        let (waiter, receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "prestart",
            "fn",
            1,
            0,
            SystemTime::now(),
            ownership.logical_released(),
            Arc::new(Notify::new()),
            waiter,
        ));
        let answer = Arc::new(TerminalAnswer::success());
        let selected = shared
            .complete_callback("prestart", Some(1), &answer)
            .into_iter()
            .next()
            .expect("callback selects before dispatch");
        assert!(selected.send(Arc::clone(&answer)).is_ok());
        assert!(receiver.await.is_ok());

        let settled = shared.snapshot();
        assert_eq!(settled.executions_global, 0, "logical execution released");
        assert_eq!(settled.input_bytes_global, 65, "physical input still owned");
        assert_eq!(
            settled
                .concurrency_by_generation
                .get(&physical_generation)
                .copied(),
            Some(1),
            "physical concurrency still owned"
        );
        assert_eq!(settled.live, 0);

        shared.remove_completed("prestart");
        drop(ownership);
        let input_released = shared.snapshot();
        assert_eq!(input_released.executions_global, 0);
        assert_eq!(input_released.input_bytes_global, 0);
        assert_eq!(
            input_released
                .concurrency_by_generation
                .get(&physical_generation)
                .copied(),
            Some(1),
            "the physical lease is released only by its attempt guard"
        );
        drop(slot);
        let drained = shared.snapshot();
        assert!(drained.concurrency_by_generation.is_empty());
    }

    /// Administrative expiry is a logical settlement: the execution admission
    /// is released and the waiter notified, while the physical input and
    /// concurrency remain owned until the ownership guard drops.
    #[tokio::test]
    async fn administrative_expiry_releases_logical_execution_before_physical_ownership() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            max_lifetime: Duration::from_millis(50),
            ..Config::default()
        })
        .expect("client");
        let ownership = shared
            .admit_execution("fn", 1, 65)
            .expect("execution admitted");
        let slot = shared.try_concurrency_direct("fn", 4).expect("concurrency");
        let physical_generation = slot.generation().id;

        let (waiter, receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "expired",
            "fn",
            1,
            0,
            SystemTime::now(),
            ownership.logical_released(),
            Arc::new(Notify::new()),
            waiter,
        ));
        shared
            .lock_inner()
            .live
            .get_mut("expired")
            .unwrap()
            .admitted_at = Instant::now() - Duration::from_secs(1);
        shared.sweep();

        let settled = shared.snapshot();
        assert_eq!(settled.executions_global, 0, "logical execution released");
        assert_eq!(settled.input_bytes_global, 65, "physical input still owned");
        assert_eq!(
            settled
                .concurrency_by_generation
                .get(&physical_generation)
                .copied(),
            Some(1),
            "physical concurrency still owned"
        );
        assert_eq!(settled.live, 0);
        assert_eq!(settled.outcomes, 1);
        assert!(
            receiver.await.is_ok(),
            "expiry must notify the waiting caller"
        );

        drop(ownership);
        let input_released = shared.snapshot();
        assert_eq!(input_released.executions_global, 0);
        assert_eq!(input_released.input_bytes_global, 0);
        assert_eq!(
            input_released
                .concurrency_by_generation
                .get(&physical_generation)
                .copied(),
            Some(1),
            "the expired attempt's physical lease is released by its own guard"
        );
        drop(slot);
        let drained = shared.snapshot();
        assert!(drained.concurrency_by_generation.is_empty());
    }

    /// `AttemptCompletion.startsBeforeExpiry` is strict: a due time equal to
    /// the monotonic lifetime boundary does not start a new attempt.
    #[test]
    fn retry_due_at_the_lifetime_boundary_is_not_scheduled() {
        let admitted_at = Instant::now();
        let lifetime = Duration::from_secs(60);
        assert!(retry_fits_lifetime(
            Some(admitted_at + lifetime - Duration::from_nanos(1)),
            admitted_at,
            lifetime
        ));
        assert!(
            !retry_fits_lifetime(Some(admitted_at + lifetime), admitted_at, lifetime),
            "due == lifetime must not schedule an attempt"
        );
        assert!(!retry_fits_lifetime(None, admitted_at, lifetime));
    }

    #[test]
    fn lifetime_and_retention_keep_sub_millisecond_precision() {
        let base = Instant::now();
        let lifetime = Duration::from_nanos(1_000_001);
        assert!(!lifetime_elapsed(
            base,
            base + Duration::from_nanos(1_000_000),
            lifetime
        ));
        assert!(lifetime_elapsed(
            base,
            base + Duration::from_nanos(1_000_001),
            lifetime
        ));

        let config = Config {
            sync_outcome_ttl: Duration::from_nanos(1_500_000),
            ttl: Duration::from_nanos(2_500_000),
            ..Config::default()
        };
        assert_eq!(
            outcome_retention(false, &config),
            Duration::from_nanos(1_500_000)
        );
        assert_eq!(
            outcome_retention(true, &config),
            Duration::from_nanos(2_500_000)
        );
    }

    #[test]
    fn configured_sub_millisecond_retry_durations_are_preserved() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            retry_initial_backoff: Duration::from_nanos(500),
            retry_max_backoff: Duration::from_nanos(1_000),
            ..Config::default()
        })
        .expect("client");
        assert_eq!(shared.backoff.initial(), Duration::from_nanos(500));
        assert_eq!(shared.backoff.maximum(), Duration::from_nanos(1_000));
    }

    #[test]
    fn sweep_expires_at_the_exact_sub_millisecond_boundary() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .expect("client");
        let settled = Instant::now();
        let ttl = Duration::from_nanos(1_500_000);
        let answer = Arc::new(TerminalAnswer::error("E_TEST", "x".to_string(), None));
        let weight = outcome_weight("precise", &answer);
        {
            let mut inner = shared.lock_inner();
            insert_outcome(
                &mut inner,
                &shared.config,
                "precise".to_string(),
                RetainedOutcome {
                    answer,
                    started_at: SystemTime::now(),
                    finished_at: SystemTime::now(),
                    weight,
                    expires_at: expiry_deadline(settled, ttl),
                    sequence: 0,
                },
            );
        }
        shared.sweep_at(settled + Duration::from_nanos(1_499_999));
        assert_eq!(shared.snapshot().outcomes, 1);
        shared.sweep_at(settled + ttl);
        assert_eq!(shared.snapshot().outcomes, 0);
    }

    #[test]
    fn outcome_retention_is_capped_at_the_caffeine_variable_horizon() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .expect("client");
        let settled = Instant::now();
        let answer = Arc::new(TerminalAnswer::error("E_TEST", "x".to_string(), None));
        let weight = outcome_weight("capped", &answer);
        let capped = crate::caffeine_expiry::MAXIMUM_VARIABLE_EXPIRY;
        let capped_deadline = settled
            .checked_add(capped)
            .expect("the Caffeine horizon is representable");
        let expires_at = expiry_deadline(settled, Duration::from_secs(u64::MAX));
        assert_eq!(expires_at, Some(capped_deadline));
        {
            let mut inner = shared.lock_inner();
            insert_outcome(
                &mut inner,
                &shared.config,
                "capped".to_string(),
                RetainedOutcome {
                    answer,
                    started_at: SystemTime::now(),
                    finished_at: SystemTime::now(),
                    weight,
                    expires_at,
                    sequence: 0,
                },
            );
        }
        shared.sweep_at(
            capped_deadline
                .checked_sub(Duration::from_nanos(1))
                .expect("the horizon boundary is representable"),
        );
        assert_eq!(shared.snapshot().outcomes, 1);
        shared.sweep_at(capped_deadline);
        assert_eq!(shared.snapshot().outcomes, 0);
        // The in-flight lifetime uses fixed `expireAfterWrite`, not the
        // variable-expiry horizon, and remains unbounded here.
        assert!(retry_fits_lifetime(
            Some(settled),
            settled,
            Duration::from_secs(u64::MAX)
        ));
    }

    /// Administrative expiry retires a waiting retry: the logical execution is
    /// released, the retry job is reclaimed and the caller receives
    /// EXECUTION_EXPIRED instead of a stale failed attempt.
    #[tokio::test]
    async fn administrative_expiry_retires_a_waiting_retry() {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            max_lifetime: Duration::from_millis(50),
            retry_initial_backoff: Duration::from_secs(60),
            retry_max_backoff: Duration::from_secs(60),
            ..Config::default()
        })
        .expect("client");
        let (waiter, receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "retry-expired",
            "fn",
            1,
            1,
            SystemTime::now(),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Notify::new()),
            waiter,
        ));
        {
            let mut inner = shared.lock_inner();
            let record = inner.live.get_mut("retry-expired").unwrap();
            record.attempt = 2;
            record.retry_due = Some(Instant::now() + Duration::from_secs(30));
            record.retry_answer = Some(Arc::new(TerminalAnswer::error(
                "RETRY_ME",
                "first".to_string(),
                Some(503),
            )));
            record.admitted_at = Instant::now() - Duration::from_secs(1);
            inner.retry_jobs = 1;
        }
        shared.sweep();

        {
            let inner = shared.lock_inner();
            assert!(inner.live.is_empty());
            assert_eq!(
                inner.retry_jobs, 0,
                "the waiting retry slot was not reclaimed"
            );
            assert_eq!(
                inner.outcomes["retry-expired"]
                    .answer
                    .error
                    .as_ref()
                    .unwrap()
                    .code
                    .as_deref(),
                Some("EXECUTION_EXPIRED")
            );
        }
        let answer = receiver.await.expect("expiry must notify the caller");
        assert_eq!(answer.state, TerminalState::Error);
    }

    /// D17: the initial attempt acquires by name from the current physical
    /// capacity, even after DELETE/recreate. The logical generation stays the
    /// one read by the caller, and a retry carrying it cannot attach to the
    /// replacement generation.
    #[tokio::test]
    async fn direct_admission_uses_current_name_capacity_but_retries_stay_fenced() {
        let capacity = Arc::new(CapacityRegistry::new());
        let shared = InvocationShared::with_capacity(
            Config {
                experimental_in_memory: true,
                ..Config::default()
            },
            capacity.clone(),
            Arc::clone(&capacity),
        )
        .expect("client");

        let original = capacity.register("fn", 1).expect("lifecycle registration");
        let mut first = shared
            .try_concurrency_direct("fn", 1)
            .expect("initial name-based admission");
        assert_eq!(first.generation(), &original);

        // DELETE retires the generation while the first attempt still owns it;
        // recreate installs a replacement identity and drains the old one.
        capacity.remove("fn");
        let replacement = capacity.register("fn", 1).expect("re-registration");
        assert_ne!(original, replacement);

        assert!(
            !shared.generation_is_current("fn", original.id),
            "a retry must not attach to the retired logical generation"
        );
        assert!(shared.generation_is_current("fn", replacement.id));
        assert!(
            shared
                .try_concurrency_generation("fn", original.id)
                .is_err(),
            "retry admission by the old identity must be refused"
        );

        let mut second = shared
            .try_concurrency_direct("fn", 1)
            .expect("name-based admission uses the replacement capacity");
        assert_eq!(second.generation(), &replacement);

        first.release();
        second.release();
    }

    #[test]
    fn direct_retry_preparation_counts_enqueue_and_retry_once() {
        let capacity = Arc::new(CapacityRegistry::new());
        let shared = InvocationShared::with_capacity(
            Config {
                experimental_in_memory: true,
                ..Config::default()
            },
            capacity.clone(),
            Arc::clone(&capacity),
        )
        .expect("client");
        let generation = capacity.register("fn", 1).expect("lifecycle registration");
        let ownership = Arc::new(
            shared
                .admit_execution("fn", generation.id, 0)
                .expect("admission"),
        );
        let (waiter, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "retry",
            "fn",
            generation.id,
            1,
            SystemTime::now(),
            ownership.logical_released(),
            Arc::new(Notify::new()),
            waiter,
        ));
        let AttemptStart::Started(physical_reader) = shared.begin_attempt("retry", 1) else {
            panic!("the initial attempt must start");
        };
        assert!(
            shared.lock_inner().live["retry"]
                .attempt_started_at
                .is_some()
        );
        let answer = Arc::new(TerminalAnswer::error(
            "BOOM",
            "failure".to_string(),
            Some(502),
        ));
        assert!(
            shared
                .complete_callback("retry", Some(1), &answer)
                .is_empty(),
            "a prepared retry does not settle the caller"
        );
        {
            let inner = shared.lock_inner();
            let retry = &inner.live["retry"];
            assert_eq!(retry.attempt, 2);
            assert_eq!(retry.status, "queued");
            assert!(retry.attempt_started_at.is_none());
        }
        let counters = capacity.application_metric_snapshot()["fn"];
        assert_eq!(
            counters.enqueue, 1,
            "direct retry acceptance is its enqueue"
        );
        assert_eq!(counters.retry, 1, "one prepared retry observation");
        assert_eq!(counters.queue_rejected, 0);
        assert_eq!(counters.dispatch, 0, "preparation does not dispatch");

        // A duplicate callback is ignored; no second retry observation.
        let _ = shared.complete_callback("retry", Some(1), &answer);
        let counters = capacity.application_metric_snapshot()["fn"];
        assert_eq!(counters.retry, 1);
        assert_eq!(counters.enqueue, 1);
        drop(physical_reader);
        drop(ownership);
    }

    #[test]
    fn saturated_direct_retry_counts_retry_and_queue_rejection() {
        let capacity = Arc::new(CapacityRegistry::new());
        let shared = InvocationShared::with_capacity(
            Config {
                experimental_in_memory: true,
                retry_max_outstanding: 1,
                ..Config::default()
            },
            capacity.clone(),
            Arc::clone(&capacity),
        )
        .expect("client");
        let generation = capacity.register("fn", 2).expect("lifecycle registration");
        let answer = Arc::new(TerminalAnswer::error(
            "BOOM",
            "failure".to_string(),
            Some(502),
        ));
        let mut ownership = Vec::new();
        for id in ["first", "second"] {
            let owner = Arc::new(
                shared
                    .admit_execution("fn", generation.id, 0)
                    .expect("admission"),
            );
            let (waiter, _receiver) = oneshot::channel();
            assert!(shared.publish_live(
                id,
                "fn",
                generation.id,
                1,
                SystemTime::now(),
                owner.logical_released(),
                Arc::new(Notify::new()),
                waiter,
            ));
            let _ = shared.complete_callback(id, Some(1), &answer);
            ownership.push(owner);
        }
        let counters = capacity.application_metric_snapshot()["fn"];
        assert_eq!(counters.enqueue, 1, "only the first retry has a slot");
        assert_eq!(
            counters.queue_rejected, 1,
            "the saturated publication is a false return"
        );
        assert_eq!(counters.retry, 2, "both preparations notified retried");
        assert_eq!(
            counters.error, 1,
            "only the saturated publication concludes with the preceding error"
        );
        assert_eq!(counters.success, 0);
        assert_eq!(counters.cold_start, 0);
        assert_eq!(counters.warm_start, 0);
        drop(ownership);
    }

    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    #[test]
    fn profile_refused_retry_counts_retry_and_queue_rejection_without_enqueue() {
        let capacity = Arc::new(CapacityRegistry::new());
        let shared = InvocationShared::with_capacity(
            Config {
                experimental_in_memory: true,
                admission_profile: crate::config::AdmissionProfile::Direct,
                async_enabled: false,
                ..Config::default()
            },
            capacity.clone(),
            Arc::clone(&capacity),
        )
        .expect("client");
        let generation = capacity.register("fn", 1).expect("lifecycle registration");
        let ownership = Arc::new(
            shared
                .admit_execution("fn", generation.id, 0)
                .expect("admission"),
        );
        let (waiter, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "profile",
            "fn",
            generation.id,
            1,
            SystemTime::now(),
            ownership.logical_released(),
            Arc::new(Notify::new()),
            waiter,
        ));
        let answer = Arc::new(TerminalAnswer::error(
            "BOOM",
            "failure".to_string(),
            Some(502),
        ));
        let _ = shared.complete_callback("profile", Some(1), &answer);
        let counters = capacity.application_metric_snapshot()["fn"];
        assert_eq!(counters.retry, 1, "prepared before the publication refusal");
        assert_eq!(counters.queue_rejected, 1, "the publication returned false");
        assert_eq!(counters.enqueue, 0);
        assert_eq!(
            counters.error, 1,
            "a refused retry records the preceding failure once"
        );
        assert_eq!(counters.success, 0);
        assert_eq!(
            counters.cold_start, 0,
            "the refused publication never dispatched"
        );
        assert_eq!(
            counters.warm_start, 0,
            "the refused publication never dispatched"
        );
        drop(ownership);
    }

    #[test]
    fn stale_generation_retry_counts_rejection_but_not_retry() {
        let capacity = Arc::new(CapacityRegistry::new());
        let shared = InvocationShared::with_capacity(
            Config {
                experimental_in_memory: true,
                ..Config::default()
            },
            capacity.clone(),
            Arc::clone(&capacity),
        )
        .expect("client");
        let original = capacity.register("fn", 1).expect("lifecycle registration");
        let ownership = Arc::new(
            shared
                .admit_execution("fn", original.id, 0)
                .expect("admission"),
        );
        let (waiter, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            "stale",
            "fn",
            original.id,
            1,
            SystemTime::now(),
            ownership.logical_released(),
            Arc::new(Notify::new()),
            waiter,
        ));

        capacity.remove("fn");
        capacity.register("fn", 1).expect("replacement");
        let answer = Arc::new(TerminalAnswer::error(
            "BOOM",
            "failure".to_string(),
            Some(502),
        ));
        let _ = shared.complete_callback("stale", Some(1), &answer);
        let counters = capacity.application_metric_snapshot()["fn"];
        assert_eq!(
            counters.retry, 0,
            "the notification generation check failed"
        );
        assert_eq!(
            counters.queue_rejected, 1,
            "the false publication is name-scoped to the replacement"
        );
        assert_eq!(counters.enqueue, 0);
        assert_eq!(
            counters.error, 0,
            "the active outcome is generation-fenced from the replacement"
        );
        assert_eq!(counters.success, 0);
        assert_eq!(counters.cold_start, 0);
        assert_eq!(counters.warm_start, 0);
        drop(ownership);
    }

    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    #[test]
    fn d18_queued_retry_retain_failure_concludes_with_the_preceding_answer() {
        // The queued D18 state is forced: a queued record at the reader cap
        // with its previous physical transport still holding the second
        // reader. A legal queued admission needs a third reader for the first
        // physical attempt, so this branch is defensive, but it must never
        // strand the record in QUEUED.
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            max_input_references: 2,
            retry_initial_backoff: Duration::from_millis(10),
            retry_max_backoff: Duration::from_millis(10),
            ..Config::default()
        })
        .expect("client");
        let ownership = Arc::new(shared.admit_execution("fn", 1, 0).expect("admission"));
        // Base owner plus one reader, as if the previous transport still held
        // its physical input.
        let physical = ownership.retain_queued_input().expect("second reader");
        let (grant_tx, _grant_rx) = mpsc::channel(2);
        shared
            .insert_live_queued(
                "d18",
                "fn",
                1,
                1,
                SystemTime::now(),
                ownership.logical_released(),
                ownership.input_references(),
                Arc::new(Notify::new()),
                None,
                true,
                None,
                None,
                Arc::downgrade(&ownership),
                grant_tx,
                100,
                InvocationKind::Async,
            )
            .expect("queued record");
        shared.capacity().install_generation(
            "fn",
            FunctionGeneration::new("fn", 1).expect("valid generation"),
            1,
            i32::MAX,
        );

        let answer = Arc::new(TerminalAnswer::error(
            "PRECEDING",
            "old failure".to_string(),
            Some(502),
        ));
        let conclusion = shared.conclude_attempt("d18", Some(1), &answer);
        assert!(
            matches!(conclusion, AttemptConclusion::Terminal { .. }),
            "a retry retain refusal must conclude, not prepare a ticket"
        );
        let counters = shared.capacity().application_metric_snapshot()["fn"];
        assert_eq!(
            counters.error, 1,
            "approved D18 concludes with the preceding failure once"
        );
        assert_eq!(counters.success, 0);
        assert_eq!(
            counters.cold_start, 0,
            "D18 never dispatched the next attempt"
        );
        assert_eq!(
            counters.warm_start, 0,
            "D18 never dispatched the next attempt"
        );

        let snapshot = shared.status_snapshot("d18").expect("terminal status");
        let ExecutionStatusSnapshot::Terminal { answer, .. } = snapshot else {
            panic!("the record must be terminal");
        };
        assert_eq!(answer.state, TerminalState::Error);
        assert_eq!(
            answer
                .error
                .as_ref()
                .and_then(|error| error.code.as_deref()),
            Some("PRECEDING")
        );
        {
            let inner = shared.lock_inner();
            let record = inner.live.get("d18").expect("completed record retained");
            assert!(record.completed);
            assert!(record.retry_due.is_none());
            assert!(record.retry_queued_input.is_none());
            assert_eq!(inner.retry_jobs, 0);
        }

        drop(physical);
        drop(ownership);
        let drained = shared.snapshot();
        assert_eq!(drained.executions_global, 0);
        assert_eq!(drained.input_references, 0);
    }
}

#[cfg(test)]
#[path = "../tests/support/invocation_review.rs"]
mod independent_review;

#[cfg(test)]
#[path = "../tests/support/outcome_counter_admin_root_review.rs"]
mod outcome_counter_admin_root_review;
