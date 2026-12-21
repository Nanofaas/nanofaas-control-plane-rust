//! Optional administrative configuration transactions. The worker serializes
//! accepted changes. Invocation and scheduler state stay with their owners.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use axum::extract::{DefaultBodyLimit, Path, State, rejection::JsonRejection};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;

use super::api::{METRIC_NAMESPACES, MetricsSnapshot, NamespaceUpdates};
use super::server::AdmissionLimits;
use nanofaas_core_api::scheduling::StrategyKind;
use nanofaas_execution_runtime::timer::{TimerState, wall_clock_millis};

/// Bind the selected configuration namespaces to their active process owners.
pub trait Backend: Send + Sync + 'static {
    type Update: Send;
    fn namespace(&self, name: &str) -> Option<Value>;
    fn validate(&self, name: &str, values: &Map<String, Value>)
    -> Result<Self::Update, Validation>;
    fn apply(
        &self,
        update: Self::Update,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
    fn timestamp(&self) -> String;
    fn change_id(&self) -> String;
}

const ADMISSION: usize = 2;

pub struct RuntimeConfig<B: Backend> {
    current: Arc<RuntimeState<B>>,
    sender: Mutex<Option<mpsc::Sender<Change>>>,
    admission: Arc<Semaphore>,
    worker: AsyncMutex<Option<JoinHandle<()>>>,
}

struct RuntimeState<B: Backend> {
    transaction: AsyncMutex<()>,
    metrics: Mutex<Metrics>,
    backend: B,
}

struct Metrics {
    revision: i64,
    updates: NamespaceUpdates,
    timer: TimerState,
}

struct Change {
    namespace: String,
    expected_revision: i64,
    values: Map<String, Value>,
    result: oneshot::Sender<Response>,
    permit: OwnedSemaphorePermit,
}

impl<B: Backend> RuntimeConfig<B> {
    pub fn start(backend: B) -> Arc<Self> {
        let current = Arc::new(RuntimeState {
            transaction: AsyncMutex::new(()),
            metrics: Mutex::new(Metrics {
                revision: 0,
                updates: [[0; 2]; METRIC_NAMESPACES.len()],
                timer: TimerState::new(wall_clock_millis(), false),
            }),
            backend,
        });
        let (sender, mut receiver) = mpsc::channel::<Change>(ADMISSION);
        let state = Arc::clone(&current);
        let worker = tokio::spawn(async move {
            while let Some(change) = receiver.recv().await {
                let response = state
                    .apply(change.expected_revision, &change.namespace, &change.values)
                    .await;
                drop(change.permit);
                let _ = change.result.send(response);
            }
        });
        Arc::new(Self {
            current,
            sender: Mutex::new(Some(sender)),
            admission: Arc::new(Semaphore::new(ADMISSION)),
            worker: AsyncMutex::new(Some(worker)),
        })
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        let mut metrics = self.current.metrics();
        MetricsSnapshot {
            revision: metrics.revision,
            updates: metrics.updates,
            timer: metrics.timer.snapshot(wall_clock_millis()),
        }
    }

    pub fn begin_shutdown(&self) {
        self.admission.close();
        self.sender
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
    }

    pub async fn join_shutdown(&self) -> Result<(), String> {
        self.begin_shutdown();
        let mut worker = self.worker.lock().await;
        let Some(handle) = worker.as_mut() else {
            return Ok(());
        };
        let result = handle.await.map_err(|error| error.to_string());
        worker.take();
        result
    }

    pub async fn submit(
        &self,
        namespace: String,
        expected_revision: i64,
        values: Map<String, Value>,
    ) -> Response {
        let Ok(permit) = Arc::clone(&self.admission).try_acquire_owned() else {
            return busy();
        };
        let (result, completed) = oneshot::channel();
        let change = Change {
            namespace,
            expected_revision,
            values,
            result,
            permit,
        };
        {
            let sender = self
                .sender
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if !sender
                .as_ref()
                .is_some_and(|sender| sender.try_send(change).is_ok())
            {
                return busy();
            }
        }
        completed
            .await
            .unwrap_or_else(|_| unavailable("runtime-config worker stopped"))
    }
}

#[cfg(any(test, feature = "test-support"))]
impl<B: Backend> RuntimeConfig<B> {
    pub async fn lock_transaction(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.current.transaction.lock().await
    }
    pub fn available_permits(&self) -> usize {
        self.admission.available_permits()
    }
    pub fn set_revision(&self, revision: i64) {
        self.current.metrics().revision = revision;
    }
    pub fn test_snapshot(&self, revision: i64) -> Value {
        self.current.snapshot(revision)
    }
}

#[derive(Debug)]
pub enum Validation {
    Unknown,
    Invalid(Vec<String>),
}

impl<B: Backend> RuntimeState<B> {
    fn metrics(&self) -> std::sync::MutexGuard<'_, Metrics> {
        self.metrics
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn snapshot(&self, revision: i64) -> Value {
        let namespaces: Map<String, Value> = METRIC_NAMESPACES
            .iter()
            .filter_map(|&name| {
                self.backend
                    .namespace(name)
                    .map(|value| (name.into(), value))
            })
            .collect();
        json!({"revision": revision, "namespaces": namespaces})
    }

    async fn apply(&self, expected: i64, namespace: &str, values: &Map<String, Value>) -> Response {
        let _transaction = self.transaction.lock().await;
        let revision = self.metrics().revision;
        if expected != revision {
            return (StatusCode::CONFLICT, Json(json!({
                "error": "RUNTIME_CONFIG_REVISION_CONFLICT",
                "message": format!("Revision mismatch: expected {expected} but current is {revision}"),
                "currentRevision": revision,
            }))).into_response();
        }
        // Resolve the slot before the owner can commit. A backend cannot publish
        // changes for a namespace absent from the composed snapshot.
        let Some(namespace_index) = namespace_slot(namespace) else {
            return validation_error(Validation::Unknown);
        };
        let update = match self.backend.validate(namespace, values) {
            Ok(update) => update,
            Err(error) => return validation_error(error),
        };
        let Some(next) = revision.checked_add(1) else {
            return unavailable("runtime-config revision exhausted");
        };
        let started = Instant::now();
        let applied: Result<(), String> = self.backend.apply(update).await;
        {
            let mut metrics = self.metrics();
            let slot = &mut metrics.updates[namespace_index][usize::from(applied.is_err())];
            *slot = slot.saturating_add(1);
            let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            metrics.timer.record(elapsed, wall_clock_millis());
            if applied.is_ok() {
                metrics.revision = next;
            }
        }
        if let Err(detail) = applied {
            return unavailable(&detail);
        }
        Json(json!({
            "revision": next,
            "effectiveConfig": self.snapshot(next),
            "appliedAt": self.backend.timestamp(),
            "changeId": self.backend.change_id(),
            "warnings": [],
        }))
        .into_response()
    }
}

#[cfg(feature = "sync-queue")]
pub struct SyncSettings {
    pub enabled: bool,
    pub admission_enabled: bool,
    pub max_estimated_wait_nanos: i128,
    pub max_queue_wait_nanos: i128,
    pub retry_after_seconds: i32,
}
#[cfg(feature = "sync-queue")]
pub fn validate_sync_queue(
    mut settings: SyncSettings,
    values: &Map<String, Value>,
    positive_json_integer: fn(&Value) -> Option<i64>,
    parse_nanos: fn(&str) -> Option<i128>,
) -> Result<SyncSettings, &'static str> {
    const INVALID: &str = "invalid type or non-positive value";
    let duration = |value: &Value| value.as_str().and_then(parse_nanos).ok_or(INVALID);
    for (name, value) in values {
        match name.as_str() {
            "enabled" => settings.enabled = value.as_bool().ok_or(INVALID)?,
            "admissionEnabled" => settings.admission_enabled = value.as_bool().ok_or(INVALID)?,
            "maxEstimatedWait" => settings.max_estimated_wait_nanos = duration(value)?,
            "maxQueueWait" => settings.max_queue_wait_nanos = duration(value)?,
            "retryAfterSeconds" => {
                settings.retry_after_seconds = positive_json_integer(value)
                    .and_then(|seconds| i32::try_from(seconds).ok())
                    .ok_or(INVALID)?;
            }
            _ => return Err("unknown field"),
        }
    }
    if settings.max_estimated_wait_nanos <= 0
        || settings.max_queue_wait_nanos < settings.max_estimated_wait_nanos
        || settings.retry_after_seconds <= 0
    {
        return Err(INVALID);
    }
    Ok(settings)
}

#[cfg(feature = "sync-queue")]
pub fn sync_queue_json(settings: SyncSettings) -> Value {
    json!({
        "enabled": settings.enabled,
        "admissionEnabled": settings.admission_enabled,
        "maxEstimatedWait": sync_duration_text(settings.max_estimated_wait_nanos),
        "maxQueueWait": sync_duration_text(settings.max_queue_wait_nanos),
        "retryAfterSeconds": settings.retry_after_seconds,
    })
}

#[cfg(feature = "sync-queue")]
fn sync_duration_text(nanos: i128) -> String {
    use std::fmt::Write;

    let total_seconds = nanos / 1_000_000_000;
    let fraction = (nanos % 1_000_000_000).abs();
    let hours = total_seconds / 3_600;
    let minutes = (total_seconds / 60) % 60;
    let seconds = total_seconds % 60;
    let mut text = String::from("PT");
    if hours != 0 {
        let _ = write!(text, "{hours}H");
    }
    if minutes != 0 {
        let _ = write!(text, "{minutes}M");
    }
    if fraction != 0 {
        if nanos < 0 && seconds == 0 {
            text.push('-');
        }
        let fraction = format!("{fraction:09}");
        let _ = write!(text, "{seconds}.{}S", fraction.trim_end_matches('0'));
    } else if seconds != 0 || nanos == 0 {
        let _ = write!(text, "{seconds}S");
    }
    text
}

pub fn scheduler_target(
    values: &Map<String, Value>,
    available: &[StrategyKind],
) -> Result<StrategyKind, &'static str> {
    let Some(value) = values.get("strategy").filter(|_| values.len() == 1) else {
        return Err("patch must contain exactly one field: strategy");
    };
    let Some(strategy) = value
        .as_str()
        .filter(|value| !nanofaas_core_api::java_text::java_is_blank(value))
    else {
        return Err("strategy must be a non-blank string");
    };
    available
        .iter()
        .copied()
        .find(|candidate| candidate.id() == strategy)
        .ok_or("strategy must be one of the available strategies")
}

pub fn limits_json(limits: AdmissionLimits) -> Value {
    Value::Object(
        super::server::ADMISSION_LIMIT_KEYS
            .into_iter()
            .zip([
                json!(limits.rate_max_per_second),
                json!(limits.executions_global),
                json!(limits.executions_per_function),
                json!(limits.input_bytes_global),
                json!(limits.input_bytes_per_function),
                json!(limits.waiters_global),
                json!(limits.waiters_per_function),
            ])
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

pub fn routes<B: Backend, S: Clone + Send + Sync + 'static>(
    admin: Arc<RuntimeConfig<B>>,
    body_limit: usize,
) -> Router<S> {
    Router::new()
        .route("/v1/admin/runtime-config", get(get_snapshot::<B>))
        .route(
            "/v1/admin/runtime-config/{namespace}",
            get(get_namespace::<B>).patch(patch::<B>),
        )
        .route(
            "/v1/admin/runtime-config/{namespace}/validate",
            post(validate::<B>),
        )
        .layer(DefaultBodyLimit::max(body_limit))
        .with_state(admin)
}

async fn get_snapshot<B: Backend>(State(admin): State<Arc<RuntimeConfig<B>>>) -> Json<Value> {
    let _transaction = admin.current.transaction.lock().await;
    let revision = admin.current.metrics().revision;
    Json(admin.current.snapshot(revision))
}

fn namespace_slot(namespace: &str) -> Option<usize> {
    METRIC_NAMESPACES.iter().position(|&name| name == namespace)
}

async fn get_namespace<B: Backend>(
    State(admin): State<Arc<RuntimeConfig<B>>>,
    Path(namespace): Path<String>,
) -> Response {
    let _transaction = admin.current.transaction.lock().await;
    match namespace_slot(&namespace).and_then(|_| admin.current.backend.namespace(&namespace)) {
        Some(snapshot) => Json(snapshot).into_response(),
        None => validation_error(Validation::Unknown),
    }
}

async fn validate<B: Backend>(
    State(admin): State<Arc<RuntimeConfig<B>>>,
    Path(namespace): Path<String>,
    body: Result<Json<Map<String, Value>>, JsonRejection>,
) -> Response {
    let Json(values) = match body {
        Ok(values) => values,
        Err(error) => return invalid_body(error),
    };
    let _transaction = admin.current.transaction.lock().await;
    if namespace_slot(&namespace).is_none() {
        return validation_error(Validation::Unknown);
    }
    match admin.current.backend.validate(&namespace, &values) {
        Ok(_) => Json(json!({"valid": true})).into_response(),
        Err(error) => validation_error(error),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PatchRequest {
    expected_revision: Option<i64>,
    values: Option<Map<String, Value>>,
}

async fn patch<B: Backend>(
    State(admin): State<Arc<RuntimeConfig<B>>>,
    Path(namespace): Path<String>,
    body: Result<Json<PatchRequest>, JsonRejection>,
) -> Response {
    let Json(request) = match body {
        Ok(request) => request,
        Err(error) => return invalid_body(error),
    };
    let (Some(revision), Some(values)) = (request.expected_revision, request.values) else {
        return invalid_request("expectedRevision and values are required");
    };
    admin.submit(namespace, revision, values).await
}

fn invalid_body(error: JsonRejection) -> Response {
    match error.status() {
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => {
            invalid_request("Invalid runtime-config body")
        }
        _ => error.into_response(),
    }
}

fn invalid_request(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": "INVALID_RUNTIME_CONFIG_REQUEST", "message": message
        })),
    )
        .into_response()
}

fn validation_error(error: Validation) -> Response {
    match error {
        Validation::Unknown => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": "RUNTIME_CONFIG_NAMESPACE_NOT_FOUND",
                "message": "Runtime configuration namespace not found"
            })),
        )
            .into_response(),
        Validation::Invalid(errors) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({
                "error": "RUNTIME_CONFIG_VALIDATION_FAILED",
                "message": "Runtime configuration validation failed",
                "errors": errors
            })),
        )
            .into_response(),
    }
}

fn unavailable(detail: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "error": "RUNTIME_CONFIG_APPLY_FAILED",
            "message": "Apply failed; not committed",
            "detail": detail
        })),
    )
        .into_response()
}

fn busy() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "error": "RUNTIME_CONFIG_BUSY",
            "message": "Admin runtime-config is busy processing another change; retry shortly"
        })),
    )
        .into_response()
}
