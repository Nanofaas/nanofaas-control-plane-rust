//! Bounded invocation admission, detached EXTERNAL dispatch, and outcome
//! retention for the experimental M1 slice.
//!
//! The caller's wait is independent from the execution it admitted: a waiter
//! timeout returns 408 without cancelling the detached dispatch, and the
//! admission permits and retained input bytes stay owned by that dispatch until
//! it finishes.

use crate::config::Config;
use crate::registry::DispatchSpec;
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use nanofaas_protocol::{ErrorInfo, ExecutionStatus, InvocationResponse, OutputValue};
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserializer, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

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

#[derive(Debug, Clone)]
pub struct TerminalAnswer {
    pub state: TerminalState,
    pub output: Option<OutputValue>,
    pub error: Option<ErrorInfo>,
    pub status_code: Option<u16>,
    pub headers: Option<BTreeMap<String, String>>,
    pub encoding: Option<String>,
    pub cold_start: bool,
    pub init_duration_ms: Option<i64>,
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
        }
    }

    fn error(code: &str, message: String, status_code: Option<u16>) -> Self {
        Self {
            state: TerminalState::Error,
            output: None,
            error: Some(ErrorInfo {
                code: code.to_string(),
                message,
            }),
            status_code,
            headers: None,
            encoding: None,
            cold_start: false,
            init_duration_ms: None,
        }
    }

    /// The public envelope for this terminal answer.
    pub fn invocation_response(&self, execution_id: &str) -> InvocationResponse {
        InvocationResponse {
            execution_id: execution_id.to_string(),
            status: self.state.as_str().to_string(),
            output: self.output.clone(),
            error: self.error.clone(),
            status_code: self.status_code,
            headers: self.headers.clone(),
            encoding: self.encoding.clone(),
        }
    }

    /// The HTTP status Java's `InvocationController.toResponse` chooses.
    pub fn http_status(&self) -> u16 {
        let valid = self
            .status_code
            .is_some_and(|code| (200..=599).contains(&code));
        if valid {
            self.status_code.unwrap_or(200)
        } else {
            200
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

    /// A keyless synchronous execution's archived status is compact: the caller
    /// already received the payload on its own connection. Only the error, if
    /// any, remains heap-backed.
    fn compact_for_keyless(&self) -> Self {
        Self {
            state: self.state,
            output: None,
            error: self.error.clone(),
            status_code: None,
            headers: None,
            encoding: None,
            cold_start: self.cold_start,
            init_duration_ms: self.init_duration_ms,
        }
    }

    /// Only error strings remain heap-backed in an M1 compact outcome.
    /// Keyed outcome retention in M2 will need its own payload accounting.
    fn compact_heap_weight(&self) -> usize {
        debug_assert!(self.output.is_none() && self.headers.is_none() && self.encoding.is_none());
        self.error.as_ref().map_or(0, |error| {
            OUTCOME_ERROR_OVERHEAD_BYTES
                .saturating_add(owned_string_bytes(&error.code))
                .saturating_add(owned_string_bytes(&error.message))
        })
    }
}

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
        .saturating_add(answer.compact_heap_weight())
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

/// Lowercases every header name, keeps the first value, and strips hop-by-hop
/// headers, connection nominations and every header the control plane binds.
pub fn filtered_caller_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    let nominated = connection_nominated_headers(headers);
    let mut filtered = BTreeMap::new();
    for name in headers.keys() {
        let key = name.as_str().to_ascii_lowercase();
        if key.starts_with("x-nanofaas-offload-") || key == "x-nanofaas-execution-node" {
            continue;
        }
        if EXCLUDED_REQUEST_HEADERS.contains(&key.as_str()) || nominated.contains(&key) {
            continue;
        }
        if let Some(value) = headers.get(name).and_then(|value| value.to_str().ok()) {
            filtered.entry(key).or_insert_with(|| value.to_string());
        }
    }
    filtered
}

/// The union of every `Connection` occurrence's nominations, lowercased. RFC
/// 9110 permits the field to be sent more than once; every value is consulted.
fn connection_nominated_headers(headers: &HeaderMap) -> BTreeSet<String> {
    let mut nominated = BTreeSet::new();
    for value in headers.get_all("connection").iter() {
        let Ok(value) = value.to_str() else {
            continue;
        };
        for token in value.split(',') {
            let token = token.trim().to_ascii_lowercase();
            if !token.is_empty() {
                nominated.insert(token);
            }
        }
    }
    nominated
}

/// The caller's `X-Trace-Id`, if supplied.
pub fn trace_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-trace-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

/// Whether an `Idempotency-Key` header is present, even if empty. M1 refuses any
/// presence with 501 rather than silently ignoring it.
pub fn has_idempotency_key(headers: &HeaderMap) -> bool {
    headers.contains_key("idempotency-key")
}

/// Parses `X-Timeout-Ms`, enforcing the documented 1..=300000 range.
pub fn caller_timeout_ms(headers: &HeaderMap) -> Result<Option<u64>, &'static str> {
    let Some(value) = headers.get("x-timeout-ms") else {
        return Ok(None);
    };
    let Ok(value) = value.to_str() else {
        return Err("X-Timeout-Ms must be an integer");
    };
    let Ok(parsed) = value.trim().parse::<i64>() else {
        return Err("X-Timeout-Ms must be an integer");
    };
    if parsed < 1 {
        return Err("X-Timeout-Ms must be at least 1");
    }
    if parsed > 300_000 {
        return Err("X-Timeout-Ms must be at most 300000");
    }
    Ok(Some(parsed as u64))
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
}

impl AdmissionError {
    pub fn quota_resource(self) -> Option<&'static str> {
        match self {
            Self::Execution => Some("execution"),
            Self::Input => Some("input"),
            Self::Waiter => Some("waiter"),
            Self::Saturated | Self::Closed => None,
        }
    }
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
}

#[derive(Debug)]
struct LiveExecution {
    status: &'static str,
    started_at: SystemTime,
    admitted_at: Instant,
    task: Option<JoinHandle<()>>,
}

#[derive(Debug)]
struct RetainedOutcome {
    answer: TerminalAnswer,
    started_at: SystemTime,
    finished_at: SystemTime,
    weight: usize,
    expires_at: Instant,
    sequence: u64,
}

#[derive(Debug, Default)]
struct InvocationInner {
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
    concurrency_by_generation: HashMap<u64, usize>,
    next_outcome_sequence: u64,
}

struct ClientPool {
    client: reqwest::Client,
    hosts: BTreeSet<String>,
}

pub struct InvocationShared {
    config: Config,
    inner: Mutex<InvocationInner>,
    pool: Mutex<ClientPool>,
    next_execution_id: AtomicU64,
    closed: AtomicBool,
}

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

impl InvocationShared {
    pub fn new(config: Config) -> Result<Arc<Self>, ClientBuildError> {
        let client = build_client(&config).map_err(|_| ClientBuildError)?;
        Ok(Arc::new(Self {
            config,
            inner: Mutex::new(InvocationInner::default()),
            pool: Mutex::new(ClientPool {
                client,
                hosts: BTreeSet::new(),
            }),
            next_execution_id: AtomicU64::new(1),
            closed: AtomicBool::new(false),
        }))
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    fn lock_inner(&self) -> MutexGuard<'_, InvocationInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn lock_pool(&self) -> MutexGuard<'_, ClientPool> {
        self.pool
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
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
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        format!(
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            bytes[0],
            bytes[1],
            bytes[2],
            bytes[3],
            bytes[4],
            bytes[5],
            bytes[6],
            bytes[7],
            bytes[8],
            bytes[9],
            bytes[10],
            bytes[11],
            bytes[12],
            bytes[13],
            bytes[14],
            bytes[15],
        )
    }

    pub fn reserve_waiter(self: &Arc<Self>, name: &str) -> Result<WaiterGuard, AdmissionError> {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            return Err(AdmissionError::Closed);
        }
        let global = inner.waiters_global;
        let per_function = inner.waiters_by_name.get(name).copied().unwrap_or(0);
        if global >= self.config.waiters_global || per_function >= self.config.waiters_per_function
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

    /// Reserves the logical execution and its retained input bytes atomically.
    pub fn admit_execution(
        self: &Arc<Self>,
        name: &str,
        generation: u64,
        input_bytes: usize,
    ) -> Result<ExecutionOwnership, AdmissionError> {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            return Err(AdmissionError::Closed);
        }
        let executions_global = inner.executions_global;
        let executions_for_function = inner.executions_by_name.get(name).copied().unwrap_or(0);
        if executions_global >= self.config.executions_global
            || executions_for_function >= self.config.executions_per_function
        {
            return Err(AdmissionError::Execution);
        }
        let input_global = inner.input_bytes_global;
        let input_for_function = inner.input_bytes_by_name.get(name).copied().unwrap_or(0);
        if input_global.saturating_add(input_bytes) > self.config.input_bytes_global
            || input_for_function.saturating_add(input_bytes) > self.config.input_bytes_per_function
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
            generation,
            input_bytes,
            concurrency: false,
        })
    }

    /// Publishes a live record before the detached dispatch is spawned.
    fn publish_live(&self, execution_id: &str, started_at: SystemTime) -> bool {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) {
            return false;
        }
        inner.live.insert(
            execution_id.to_string(),
            LiveExecution {
                status: "queued",
                started_at,
                admitted_at: Instant::now(),
                task: None,
            },
        );
        true
    }

    /// Attaches the detached task to its live record.
    ///
    /// A missing record can mean the task already published its terminal answer
    /// before this attachment ran. Dropping the handle detaches the task without
    /// aborting it, so a completing execution still delivers its result. During
    /// shutdown the record is removed before attachment; the closed flag then
    /// aborts the task so its ownership is released.
    fn attach_task(&self, execution_id: &str, task: JoinHandle<()>) -> bool {
        let mut inner = self.lock_inner();
        if let Some(record) = inner.live.get_mut(execution_id) {
            record.task = Some(task);
            return true;
        }
        if self.closed.load(Ordering::SeqCst) {
            task.abort();
        }
        false
    }

    fn mark_running(&self, execution_id: &str) -> bool {
        let mut inner = self.lock_inner();
        if let Some(record) = inner.live.get_mut(execution_id)
            && !self.closed.load(Ordering::SeqCst)
        {
            record.status = "running";
            return true;
        }
        false
    }

    /// Publishes the terminal answer, then lets the waiter observe it. The store
    /// update happens before the waiter is signalled, so a successful synchronous
    /// response is immediately visible as terminal to `GET /v1/executions/{id}`.
    fn publish_terminal(
        &self,
        execution_id: &str,
        answer: &TerminalAnswer,
        started_at: SystemTime,
        finished_at: SystemTime,
    ) -> bool {
        let mut inner = self.lock_inner();
        if self.closed.load(Ordering::SeqCst) || inner.live.remove(execution_id).is_none() {
            // Expiry, another terminal publisher, or shutdown already won.
            return false;
        }
        let compact = answer.compact_for_keyless();
        let weight = outcome_weight(execution_id, &compact);
        if weight > self.config.outcome_bytes {
            return true;
        }
        let sequence = inner.next_outcome_sequence;
        inner.next_outcome_sequence = inner.next_outcome_sequence.wrapping_add(1);
        insert_outcome(
            &mut inner,
            &self.config,
            execution_id.to_string(),
            RetainedOutcome {
                answer: compact,
                started_at,
                finished_at,
                weight,
                expires_at: Instant::now() + Duration::from_millis(self.config.sync_outcome_ttl_ms),
                sequence,
            },
        );
        true
    }

    /// Removes expired outcomes and administratively expires stuck live records.
    fn sweep(&self) {
        let now = Instant::now();
        let max_lifetime = Duration::from_millis(self.config.max_lifetime_ms);
        let mut inner = self.lock_inner();
        let expired_outcomes: Vec<String> = inner
            .outcomes
            .iter()
            .filter(|(_, outcome)| outcome.expires_at <= now)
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
            .filter(|(_, record)| now.saturating_duration_since(record.admitted_at) >= max_lifetime)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired_live {
            if let Some(mut record) = inner.live.remove(&id) {
                if let Some(task) = record.task.take() {
                    task.abort();
                }
                let answer = TerminalAnswer {
                    state: TerminalState::Timeout,
                    output: None,
                    error: Some(ErrorInfo {
                        code: "EXECUTION_EXPIRED".to_string(),
                        message: "Execution exceeded its maximum lifetime".to_string(),
                    }),
                    status_code: None,
                    headers: None,
                    encoding: None,
                    cold_start: false,
                    init_duration_ms: None,
                };
                let weight = outcome_weight(&id, &answer);
                if weight > self.config.outcome_bytes {
                    continue;
                }
                let sequence = inner.next_outcome_sequence;
                inner.next_outcome_sequence = inner.next_outcome_sequence.wrapping_add(1);
                insert_outcome(
                    &mut inner,
                    &self.config,
                    id,
                    RetainedOutcome {
                        answer,
                        started_at: record.started_at,
                        finished_at: now_system,
                        weight,
                        expires_at: now + Duration::from_millis(self.config.sync_outcome_ttl_ms),
                        sequence,
                    },
                );
            }
        }
        compact_outcome_order(&mut inner);
    }

    pub fn status(&self, execution_id: &str) -> Option<ExecutionStatus> {
        self.sweep();
        let inner = self.lock_inner();
        if let Some(record) = inner.live.get(execution_id) {
            return Some(ExecutionStatus {
                execution_id: execution_id.to_string(),
                status: record.status.to_string(),
                started_at: Some(format_rfc3339(record.started_at)),
                finished_at: None,
                output: None,
                error: None,
                cold_start: false,
                init_duration_ms: None,
                status_code: None,
                headers: None,
                encoding: None,
            });
        }
        inner
            .outcomes
            .get(execution_id)
            .map(|outcome| ExecutionStatus {
                execution_id: execution_id.to_string(),
                status: outcome.answer.state.as_str().to_string(),
                started_at: Some(format_rfc3339(outcome.started_at)),
                finished_at: Some(format_rfc3339(outcome.finished_at)),
                output: outcome.answer.output.clone(),
                error: outcome.answer.error.clone(),
                cold_start: outcome.answer.cold_start,
                init_duration_ms: outcome.answer.init_duration_ms,
                status_code: outcome.answer.status_code,
                headers: outcome.answer.headers.clone(),
                encoding: outcome.answer.encoding.clone(),
            })
    }

    pub(crate) fn sweep_now(&self) {
        self.sweep();
    }

    /// Observation-only counters. A snapshot does not run retention maintenance:
    /// status reads and the background sweep do, so a metrics scrape cannot
    /// silently repair an expired outcome or a stuck live record.
    pub fn snapshot(&self) -> InvocationSnapshot {
        let inner = self.lock_inner();
        InvocationSnapshot {
            live: inner.live.len(),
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
            concurrency_by_generation: inner
                .concurrency_by_generation
                .iter()
                .map(|(generation, count)| (*generation, *count))
                .collect(),
            outcomes: inner.outcomes.len(),
            outcome_bytes: inner.outcome_bytes,
            outcome_order_len: inner.outcome_order.len(),
        }
    }

    /// Spawns the detached execution. The ownership guard is moved into the task
    /// so the admission permits and input bytes live until dispatch finishes.
    pub(crate) fn spawn_execution(
        self: &Arc<Self>,
        context: ExecutionContext,
        mut ownership: ExecutionOwnership,
        waiter: oneshot::Sender<TerminalAnswer>,
    ) -> Result<(), AdmissionError> {
        let execution_id = context.execution_id.clone();
        let generation = context.generation;
        let started_at = context.started_at;
        let concurrency = context.dispatch.concurrency;
        if !self.publish_live(&execution_id, started_at) {
            return Err(AdmissionError::Closed);
        }
        match self.try_concurrency(generation, concurrency) {
            Ok(()) => ownership.concurrency = true,
            Err(error) => {
                let mut inner = self.lock_inner();
                inner.live.remove(&execution_id);
                return Err(error);
            }
        }
        let shared = Arc::clone(self);
        let task_execution_id = execution_id.clone();
        // Attach ownership before allowing any upstream I/O. Otherwise expiry
        // can remove a record before its cancellation handle has been installed.
        let (start_tx, start_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            if start_rx.await.is_err() || !shared.mark_running(&task_execution_id) {
                return;
            }
            let answer = dispatch(&shared, context).await;
            let published =
                shared.publish_terminal(&task_execution_id, &answer, started_at, SystemTime::now());
            drop(ownership);
            if published {
                let _ = waiter.send(answer);
            }
        });
        if !self.attach_task(&execution_id, task) {
            return Err(AdmissionError::Closed);
        }
        start_tx.send(()).map_err(|_| AdmissionError::Closed)
    }

    fn try_concurrency(&self, generation: u64, concurrency: i32) -> Result<(), AdmissionError> {
        let mut inner = self.lock_inner();
        let in_flight = inner
            .concurrency_by_generation
            .get(&generation)
            .copied()
            .unwrap_or(0);
        if in_flight >= concurrency.max(1) as usize {
            return Err(AdmissionError::Saturated);
        }
        inner
            .concurrency_by_generation
            .insert(generation, in_flight + 1);
        Ok(())
    }

    /// Cancels every owned execution and drops retained state. Callers waiting
    /// on a detached execution are released by the connection shutdown that
    /// follows within the configured drain deadline.
    pub fn begin_shutdown(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let mut inner = self.lock_inner();
        let live: Vec<LiveExecution> = inner.live.drain().map(|(_, record)| record).collect();
        for mut record in live {
            if let Some(task) = record.task.take() {
                task.abort();
            }
        }
        inner.outcomes.clear();
        inner.outcome_order.clear();
        inner.outcome_bytes = 0;
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Returns a client clone whose pool set is bounded by the configured host
    /// count. A new host beyond the ceiling rotates the client, dropping the old
    /// pool once in-flight clones finish.
    fn client_for(&self, endpoint: &str) -> reqwest::Client {
        let host = host_key(endpoint);
        let mut pool = self.lock_pool();
        if pool.hosts.contains(&host) {
            return pool.client.clone();
        }
        if pool.hosts.len() >= self.config.http_pool_max_hosts {
            pool.client = build_client(&self.config).expect("HTTP client rebuild");
            pool.hosts.clear();
        }
        pool.hosts.insert(host);
        pool.client.clone()
    }
}

#[derive(Debug)]
pub struct ExecutionContext {
    pub execution_id: String,
    /// Only the fields the dispatcher reads; the full registered response is not
    /// cloned into every invocation.
    pub dispatch: DispatchSpec,
    pub generation: u64,
    pub body: Vec<u8>,
    pub trace_id: Option<String>,
    pub started_at: SystemTime,
}

/// Releases the execution/input reservation and the concurrency slot exactly
/// once, when the detached dispatch ends.
#[derive(Debug)]
pub struct ExecutionOwnership {
    shared: Arc<InvocationShared>,
    name: String,
    generation: u64,
    input_bytes: usize,
    concurrency: bool,
}

impl Drop for ExecutionOwnership {
    fn drop(&mut self) {
        let mut inner = self.shared.lock_inner();
        inner.executions_global = inner.executions_global.saturating_sub(1);
        subtract_or_remove(&mut inner.executions_by_name, &self.name, 1);
        inner.input_bytes_global = inner.input_bytes_global.saturating_sub(self.input_bytes);
        subtract_or_remove(&mut inner.input_bytes_by_name, &self.name, self.input_bytes);
        if self.concurrency {
            subtract_or_remove(&mut inner.concurrency_by_generation, &self.generation, 1);
        }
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

fn build_client(config: &Config) -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .pool_idle_timeout(Duration::from_millis(config.http_pool_idle_timeout_ms))
        .pool_max_idle_per_host(config.http_pool_max_idle_per_host)
        .build()
}

fn host_key(endpoint: &str) -> String {
    let rest = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, rest)| rest);
    let authority = rest
        .split(['/', '?', '#'])
        .next()
        .unwrap_or(rest)
        .rsplit('@')
        .next()
        .unwrap_or(rest);
    authority.to_ascii_lowercase()
}

/// The owned dispatch input. Taking it by value lets the request body move into
/// reqwest instead of being cloned out of the execution context.
struct DispatchRequest {
    execution_id: String,
    spec: DispatchSpec,
    body: Vec<u8>,
    trace_id: Option<String>,
}

async fn dispatch(shared: &Arc<InvocationShared>, context: ExecutionContext) -> TerminalAnswer {
    let timeout_ms = context.dispatch.timeout_ms.max(1);
    let timeout = Duration::from_millis(timeout_ms as u64);
    let request = DispatchRequest {
        execution_id: context.execution_id,
        spec: context.dispatch,
        body: context.body,
        trace_id: context.trace_id,
    };
    match tokio::time::timeout(timeout, dispatch_attempt(shared, request)).await {
        Err(_) => TerminalAnswer::error(
            "EXTERNAL_TIMEOUT",
            format!("External request timed out after {timeout_ms}ms"),
            Some(504),
        ),
        Ok(Ok(answer)) => answer,
        Ok(Err(message)) => TerminalAnswer::error("EXTERNAL_ERROR", message, Some(502)),
    }
}

async fn dispatch_attempt(
    shared: &Arc<InvocationShared>,
    request: DispatchRequest,
) -> Result<TerminalAnswer, String> {
    let DispatchRequest {
        execution_id,
        spec,
        body,
        trace_id,
    } = request;
    let Some(endpoint) = spec
        .endpoint_url
        .as_deref()
        .filter(|endpoint| !endpoint.trim().is_empty())
    else {
        return Ok(TerminalAnswer::error(
            "EXTERNAL_ENDPOINT_MISSING",
            "endpointUrl is required for EXTERNAL mode".to_string(),
            None,
        ));
    };

    let client = shared.client_for(endpoint);
    let mut builder = client
        .post(endpoint)
        .header("x-execution-id", execution_id.as_str())
        .header("x-dispatch-attempt", "1")
        .header("content-type", "application/json");
    if let Some(trace_id) = trace_id {
        builder = builder.header("x-trace-id", trace_id);
    }

    let response = builder
        .body(body)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let cold_start = header_first(&headers, "x-cold-start")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    let init_duration_ms =
        header_first(&headers, "x-init-duration-ms").and_then(|value| value.parse::<i64>().ok());
    let body = read_response_body(response, shared.config.max_response_body_bytes).await?;

    let marked = header_first(&headers, "x-nanofaas-function-status")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));

    if marked {
        if (200..=599).contains(&status) {
            return marked_answer(status, &body, &headers, cold_start, init_duration_ms);
        }
        // A marker-bearing response outside [200,599] is a platform error, not a
        // passthrough; fall through to the external-failure path.
        return Ok(external_failure(
            status,
            &body,
            &headers,
            cold_start,
            init_duration_ms,
        ));
    }
    if (200..=299).contains(&status) {
        return unmarked_success(&body, &headers, cold_start, init_duration_ms);
    }
    Ok(external_failure(
        status,
        &body,
        &headers,
        cold_start,
        init_duration_ms,
    ))
}

async fn read_response_body(
    mut response: reqwest::Response,
    cap: usize,
) -> Result<Vec<u8>, String> {
    if let Some(length) = response.content_length()
        && length > cap as u64
    {
        return Err(format!("upstream response body exceeded {cap} bytes"));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| error.to_string())? {
        if body.len().saturating_add(chunk.len()) > cap {
            return Err(format!("upstream response body exceeded {cap} bytes"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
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
    let encoding = header_first(headers, "x-nanofaas-encoding").map(str::to_string);
    Ok(TerminalAnswer {
        state: TerminalState::Success,
        output,
        error: None,
        status_code: Some(status),
        headers: Some(filter_allowed_response_headers(headers)),
        encoding,
        cold_start,
        init_duration_ms,
    })
}

fn unmarked_success(
    body: &[u8],
    headers: &HeaderMap,
    cold_start: bool,
    init_duration_ms: Option<i64>,
) -> Result<TerminalAnswer, String> {
    let mut answer = TerminalAnswer::success();
    answer.cold_start = cold_start;
    answer.init_duration_ms = init_duration_ms;
    // An absent body is the only "no output" case for an unmarked answer: a
    // body made of JSON whitespace is still bytes the function chose to send.
    if body.is_empty() {
        return Ok(answer);
    }
    let content_type = header_first(headers, "content-type").map(str::to_string);
    if let Some(content_type) = &content_type {
        if is_json_media_type(content_type) {
            answer.output = Some(OutputValue::Raw(Arc::from(parse_raw_json(body)?)));
            return Ok(answer);
        }
        if is_text_plain_media_type(content_type) {
            let text = String::from_utf8(body.to_vec()).map_err(|error| error.to_string())?;
            answer.output = Some(OutputValue::Json(Value::String(text)));
            return Ok(answer);
        }
    }
    answer.output = Some(OutputValue::Json(Value::String(base64_encode(body))));
    answer.encoding = Some("base64".to_string());
    answer.headers = content_type
        .map(|content_type| BTreeMap::from([("content-type".to_string(), content_type)]));
    Ok(answer)
}

fn external_failure(
    upstream_status: u16,
    body: &[u8],
    headers: &HeaderMap,
    cold_start: bool,
    init_duration_ms: Option<i64>,
) -> TerminalAnswer {
    let status = match upstream_status {
        429 | 503 | 504 => upstream_status,
        _ => 502,
    };
    let mut code = "EXTERNAL_ERROR".to_string();
    let mut message = String::from_utf8_lossy(body).into_owned();
    if message.is_empty() {
        message = upstream_status.to_string();
    }
    if let Ok(value) = serde_json::from_slice::<Value>(body)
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
    let retry_headers = if matches!(upstream_status, 429 | 503) {
        retry_after_headers(headers)
    } else {
        None
    };
    TerminalAnswer {
        state: TerminalState::Error,
        output: None,
        error: Some(ErrorInfo { code, message }),
        status_code: Some(status),
        headers: retry_headers,
        encoding: None,
        cold_start,
        init_duration_ms,
    }
}

fn retry_after_headers(headers: &HeaderMap) -> Option<BTreeMap<String, String>> {
    let values: Vec<&str> = headers
        .get_all("retry-after")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect();
    let first = values.first()?.trim();
    if first.is_empty() || values.iter().any(|value| value.trim() != first) {
        return None;
    }
    if !first.chars().all(|character| character.is_ascii_digit()) {
        // HTTP-date retry hints are not needed by the frozen fixtures; an
        // unparseable value is ignored rather than emitted as a wrong hint.
        return None;
    }
    Some(BTreeMap::from([(
        "retry-after".to_string(),
        first.to_string(),
    )]))
}

fn filter_allowed_response_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut filtered = BTreeMap::new();
    for name in headers.keys() {
        let key = name.as_str().to_ascii_lowercase();
        if !ALLOWED_RESPONSE_HEADERS.contains(&key.as_str()) {
            continue;
        }
        if let Some(value) = headers.get(name).and_then(|value| value.to_str().ok()) {
            // First value wins; D10 lowercases the key.
            filtered.entry(key).or_insert_with(|| value.to_string());
        }
    }
    filtered
}

fn header_first<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

fn is_json_media_type(content_type: &str) -> bool {
    let media_type = content_type
        .split(';')
        .next()
        .unwrap_or(content_type)
        .trim()
        .to_ascii_lowercase();
    let Some((kind, subtype)) = media_type.split_once('/') else {
        return false;
    };
    (kind == "application" && subtype == "json") || subtype.ends_with("+json")
}

fn is_text_plain_media_type(content_type: &str) -> bool {
    let media_type = content_type
        .split(';')
        .next()
        .unwrap_or(content_type)
        .trim()
        .to_ascii_lowercase();
    matches!(media_type.split_once('/'), Some(("text", "plain")))
}

fn parse_raw_json(body: &[u8]) -> Result<Box<RawValue>, String> {
    let text = std::str::from_utf8(body).map_err(|error| error.to_string())?;
    RawValue::from_string(text.to_string()).map_err(|error| error.to_string())
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let first = chunk[0];
        let second = chunk.get(1).copied().unwrap_or(0);
        let third = chunk.get(2).copied().unwrap_or(0);
        encoded.push(TABLE[(first >> 2) as usize] as char);
        encoded.push(TABLE[(((first & 0x03) << 4) | (second >> 4)) as usize] as char);
        if chunk.len() > 1 {
            encoded.push(TABLE[(((second & 0x0f) << 2) | (third >> 6)) as usize] as char);
        } else {
            encoded.push('=');
        }
        if chunk.len() > 2 {
            encoded.push(TABLE[(third & 0x3f) as usize] as char);
        } else {
            encoded.push('=');
        }
    }
    encoded
}

fn format_rfc3339(time: SystemTime) -> String {
    let duration = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = duration.as_secs() as i64;
    let nanos = duration.subsec_nanos();
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{nanos:09}Z")
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let shifted = days + 719_468;
    let era = if shifted >= 0 {
        shifted
    } else {
        shifted - 146_096
    } / 146_097;
    let day_of_era = shifted - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_prime + 2) / 5 + 1) as u32;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    } as u32;
    let year = if month <= 2 { year + 1 } else { year };
    (year, month, day)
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

pub fn header_value(value: &str) -> Option<HeaderValue> {
    HeaderValue::try_from(value).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_shape_is_version_four() {
        let config = Config {
            experimental_in_memory: true,
            ..Config::default()
        };
        let shared = InvocationShared::new(config).expect("client");
        let id = shared.next_execution_id();
        assert_eq!(id.len(), 36);
        assert_eq!(id.as_bytes()[14], b'4');
        assert!(matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
        assert_ne!(id, shared.next_execution_id());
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
        assert!(shared.publish_live("race", started));
        shared.publish_terminal(
            "race",
            &TerminalAnswer::success(),
            started,
            SystemTime::now(),
        );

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
        assert!(shared.publish_live("closed", SystemTime::now()));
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
        let timeout_answer = TerminalAnswer {
            state: TerminalState::Timeout,
            output: None,
            error: Some(ErrorInfo {
                code: "EXECUTION_EXPIRED".to_string(),
                message: "Execution exceeded its maximum lifetime".to_string(),
            }),
            status_code: None,
            headers: None,
            encoding: None,
            cold_start: false,
            init_duration_ms: None,
        };
        let success_weight = outcome_weight("success-id", &success_answer);
        let timeout_weight = outcome_weight("expired-id", &timeout_answer);
        let cap = success_weight + timeout_weight - 1;
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            outcome_bytes: cap,
            max_lifetime_ms: 50,
            sync_outcome_ttl_ms: 60_000,
            ..Config::default()
        })
        .expect("client");

        let now = SystemTime::now();
        {
            let mut inner = shared.lock_inner();
            insert_outcome(
                &mut inner,
                &shared.config,
                "success-id".to_string(),
                RetainedOutcome {
                    answer: success_answer,
                    started_at: now,
                    finished_at: now,
                    weight: success_weight,
                    expires_at: Instant::now() + Duration::from_secs(60),
                    sequence: 0,
                },
            );
            inner.live.insert(
                "expired-id".to_string(),
                LiveExecution {
                    status: "running",
                    started_at: now - Duration::from_secs(1),
                    admitted_at: Instant::now() - Duration::from_secs(1),
                    task: None,
                },
            );
        }

        shared.sweep();

        let inner = shared.lock_inner();
        assert!(inner.live.is_empty());
        assert_eq!(inner.outcomes.len(), 1);
        assert!(inner.outcomes.contains_key("expired-id"));
        assert!(!inner.outcomes.contains_key("success-id"));
        assert_eq!(inner.outcome_bytes, timeout_weight);
        assert!(inner.outcome_bytes <= cap);
        assert_eq!(
            inner.outcomes["expired-id"].answer.state,
            TerminalState::Timeout
        );
        assert!(
            inner.outcome_order.len() <= inner.outcomes.len().saturating_mul(2) + 64,
            "the expiration insertion must keep the order index bounded"
        );
    }
}

#[cfg(test)]
#[path = "../tests/support/invocation_review.rs"]
mod independent_review;
