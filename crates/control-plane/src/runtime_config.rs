//! Optional administrative configuration transactions. The worker serializes
//! accepted changes. Invocation and scheduler state stay with their owners.

use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

use axum::extract::{DefaultBodyLimit, Path, State, rejection::JsonRejection};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::invocation::{InvocationLimits, InvocationShared};
use crate::spring_number::positive_json_integer;
#[cfg(feature = "sync-queue")]
use crate::sync_queue_api::SyncQueueRuntimeSettings;
use crate::timer::{TimerSnapshot, TimerState, wall_clock_millis};
use crate::utc_time::format_rfc3339;
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
use crate::{execution_runtime_api::StrategyKind, queue::QueueRuntime};
#[cfg(feature = "forecasting")]
use crate::{forecast_selection::ForecastSelection, forecasting::Forecasting};

const CONTROL_PLANE: &str = "control-plane";
#[cfg(feature = "sync-queue")]
const SYNC_QUEUE: &str = "sync-queue";
pub(crate) const METRIC_NAMESPACES: &[&str] = &[
    CONTROL_PLANE,
    "scheduler",
    #[cfg(feature = "sync-queue")]
    SYNC_QUEUE,
    #[cfg(feature = "forecasting")]
    "forecasting",
];
type NamespaceUpdates = [[u64; 2]; METRIC_NAMESPACES.len()];
const ADMISSION: usize = 2;

pub(crate) struct RuntimeConfig {
    current: Arc<RuntimeState>,
    sender: Mutex<Option<mpsc::Sender<Change>>>,
    admission: Arc<Semaphore>,
    worker: AsyncMutex<Option<JoinHandle<()>>>,
}

struct RuntimeState {
    transaction: AsyncMutex<()>,
    metrics: Mutex<Metrics>,
    invocation: Arc<InvocationShared>,
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    scheduler: Arc<QueueRuntime>,
    #[cfg(feature = "forecasting")]
    forecasting: Option<Arc<Forecasting>>,
}

struct Metrics {
    revision: i64,
    updates: NamespaceUpdates,
    timer: TimerState,
}

pub(crate) struct MetricsSnapshot {
    pub(crate) revision: i64,
    pub(crate) updates: NamespaceUpdates,
    pub(crate) timer: TimerSnapshot,
}

impl MetricsSnapshot {
    pub(crate) const EMPTY: Self = Self {
        revision: 0,
        updates: [[0; 2]; METRIC_NAMESPACES.len()],
        timer: TimerSnapshot {
            count: 0,
            sum_nanos: 0,
            max_nanos: 0,
            buckets: None,
        },
    };
}

struct Change {
    namespace: String,
    expected_revision: i64,
    values: Map<String, Value>,
    result: oneshot::Sender<Response>,
    permit: OwnedSemaphorePermit,
}

impl RuntimeConfig {
    pub(crate) fn start(
        invocation: Arc<InvocationShared>,
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))] scheduler: Arc<QueueRuntime>,
        #[cfg(feature = "forecasting")] forecasting: Option<Arc<Forecasting>>,
    ) -> Arc<Self> {
        let current = Arc::new(RuntimeState {
            transaction: AsyncMutex::new(()),
            metrics: Mutex::new(Metrics {
                revision: 0,
                updates: [[0; 2]; METRIC_NAMESPACES.len()],
                timer: TimerState::new(wall_clock_millis(), false),
            }),
            invocation,
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            scheduler,
            #[cfg(feature = "forecasting")]
            forecasting,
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

    pub(crate) fn metrics(&self) -> MetricsSnapshot {
        let mut metrics = self.current.metrics();
        MetricsSnapshot {
            revision: metrics.revision,
            updates: metrics.updates,
            timer: metrics.timer.snapshot(wall_clock_millis()),
        }
    }

    pub(crate) fn begin_shutdown(&self) {
        self.admission.close();
        self.sender
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
    }

    pub(crate) async fn join_shutdown(&self) -> Result<(), String> {
        self.begin_shutdown();
        let mut worker = self.worker.lock().await;
        let Some(handle) = worker.as_mut() else {
            return Ok(());
        };
        let result = handle.await.map_err(|error| error.to_string());
        worker.take();
        result
    }

    async fn submit(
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

enum Update {
    Limits(InvocationLimits),
    #[cfg(feature = "sync-queue")]
    SyncQueue(SyncQueueRuntimeSettings),
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    Scheduler(StrategyKind),
    #[cfg(feature = "forecasting")]
    Forecasting(ForecastSelection),
}

enum Validation {
    Unknown,
    Invalid(Vec<String>),
}

impl RuntimeState {
    fn metrics(&self) -> std::sync::MutexGuard<'_, Metrics> {
        self.metrics
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn namespace(&self, namespace: &str) -> Option<Value> {
        match namespace {
            CONTROL_PLANE => Some(limits_json(self.invocation.admission_limits())),
            #[cfg(feature = "sync-queue")]
            SYNC_QUEUE => self
                .scheduler
                .sync_module()
                .map(|module| sync_queue_json(module.runtime_snapshot())),
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            "scheduler" => Some(json!({
                "strategy": self.scheduler.active_strategy_id(),
                "available": self.scheduler.registered_strategy_ids().iter().map(|strategy| strategy.id()).collect::<Vec<_>>(),
                "persistence": "restart",
            })),
            #[cfg(feature = "forecasting")]
            "forecasting" => self
                .forecasting
                .as_ref()
                .map(|forecast| forecast.selection_snapshot()),
            _ => None,
        }
    }

    fn snapshot(&self, revision: i64) -> Value {
        let namespaces: Map<String, Value> = METRIC_NAMESPACES
            .iter()
            .filter_map(|&name| self.namespace(name).map(|value| (name.into(), value)))
            .collect();
        json!({"revision": revision, "namespaces": namespaces})
    }

    fn validate(&self, namespace: &str, values: &Map<String, Value>) -> Result<Update, Validation> {
        match namespace {
            CONTROL_PLANE => validate_limits(self.invocation.admission_limits(), values)
                .map(Update::Limits)
                .map_err(Validation::Invalid),
            #[cfg(feature = "sync-queue")]
            SYNC_QUEUE => validate_sync_queue(
                self.scheduler
                    .sync_module()
                    .ok_or(Validation::Unknown)?
                    .runtime_snapshot(),
                values,
            )
            .map(Update::SyncQueue)
            .map_err(|detail| {
                Validation::Invalid(vec![format!("Invalid sync-queue values: {detail}")])
            }),
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            "scheduler" => scheduler_target(values, self.scheduler.registered_strategy_ids())
                .map(Update::Scheduler)
                .map_err(|error| Validation::Invalid(vec![error.into()])),
            #[cfg(feature = "forecasting")]
            "forecasting" => self
                .forecasting
                .as_ref()
                .ok_or(Validation::Unknown)?
                .validate_selection(values)
                .map(Update::Forecasting)
                .map_err(Validation::Invalid),
            _ => Err(Validation::Unknown),
        }
    }

    async fn apply(&self, expected: i64, namespace: &str, values: &Map<String, Value>) -> Response {
        let _transaction = self.transaction.lock().await;
        let revision = self.metrics().revision;
        if expected != revision {
            return (StatusCode::CONFLICT, Json(json!({
                "error": format!("Revision mismatch: expected {expected} but current is {revision}"),
                "currentRevision": revision,
            }))).into_response();
        }
        let update = match self.validate(namespace, values) {
            Ok(update) => update,
            Err(error) => return validation_error(error),
        };
        let Some(next) = revision.checked_add(1) else {
            return unavailable("runtime-config revision exhausted");
        };
        let started = Instant::now();
        let applied: Result<(), String> = match update {
            Update::Limits(limits) => {
                self.invocation.replace_admission_limits(limits);
                Ok(())
            }
            #[cfg(feature = "sync-queue")]
            Update::SyncQueue(settings) => {
                self.scheduler
                    .sync_module()
                    .expect("validated sync-queue namespace has an owner")
                    .replace_runtime_settings(settings);
                Ok(())
            }
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            Update::Scheduler(target) => {
                let queue = Arc::clone(&self.scheduler);
                tokio::task::spawn_blocking(move || queue.switch_strategy(target))
                    .await
                    .unwrap_or_else(|_| Err("scheduler switch task failed".to_owned()))
            }
            #[cfg(feature = "forecasting")]
            Update::Forecasting(selected) => {
                self.forecasting
                    .as_ref()
                    .expect("validated forecasting namespace has an owner")
                    .replace_selection(selected);
                Ok(())
            }
        };
        {
            let mut metrics = self.metrics();
            let namespace = METRIC_NAMESPACES
                .iter()
                .position(|&name| name == namespace)
                .expect("validated namespace has a metric slot");
            let slot = &mut metrics.updates[namespace][usize::from(applied.is_err())];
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
            "appliedAt": format_rfc3339(SystemTime::now()),
            "changeId": crate::generation::format_uuid_v4(rand::random()),
            "warnings": [],
        }))
        .into_response()
    }
}

#[cfg(feature = "sync-queue")]
fn validate_sync_queue(
    mut settings: SyncQueueRuntimeSettings,
    values: &Map<String, Value>,
) -> Result<SyncQueueRuntimeSettings, &'static str> {
    const INVALID: &str = "invalid type or non-positive value";
    let duration = |value: &Value| {
        value
            .as_str()
            .and_then(nanofaas_protocol::java_duration::parse_nanos)
            .ok_or(INVALID)
    };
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
fn sync_queue_json(settings: SyncQueueRuntimeSettings) -> Value {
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

#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
fn scheduler_target(
    values: &Map<String, Value>,
    available: &[StrategyKind],
) -> Result<StrategyKind, &'static str> {
    let Some(value) = values.get("strategy").filter(|_| values.len() == 1) else {
        return Err("patch must contain exactly one field: strategy");
    };
    let Some(strategy) = value
        .as_str()
        .filter(|value| !crate::java_text::java_is_blank(value))
    else {
        return Err("strategy must be a non-blank string");
    };
    available
        .iter()
        .copied()
        .find(|candidate| candidate.id() == strategy)
        .ok_or("strategy must be one of the available strategies")
}

const LIMIT_KEYS: [&str; 7] = [
    "rateMaxPerSecond",
    "maxExecutionsGlobal",
    "maxExecutionsPerFunction",
    "maxCanonicalInputBytesGlobal",
    "maxCanonicalInputBytesPerFunction",
    "maxWaitersGlobal",
    "maxWaitersPerFunction",
];

fn limits_json(limits: InvocationLimits) -> Value {
    Value::Object(
        LIMIT_KEYS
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

fn validate_limits(
    mut limits: InvocationLimits,
    values: &Map<String, Value>,
) -> Result<InvocationLimits, Vec<String>> {
    if values.is_empty() {
        return Err(vec!["control-plane patch must not be empty".into()]);
    }
    if values.keys().any(|key| !LIMIT_KEYS.contains(&key.as_str())) {
        return Err(vec!["control-plane patch contains unsupported keys".into()]);
    }
    let mut errors = Vec::new();
    if let Some(value) = values.get(LIMIT_KEYS[0]) {
        if let Some(rate) = positive_json_integer(value).and_then(|value| i32::try_from(value).ok())
        {
            limits.rate_max_per_second = rate;
        } else {
            errors.push("rateMaxPerSecond must be a positive integer".into());
        }
    }
    for (field, key) in [
        &mut limits.executions_global,
        &mut limits.executions_per_function,
        &mut limits.input_bytes_global,
        &mut limits.input_bytes_per_function,
        &mut limits.waiters_global,
        &mut limits.waiters_per_function,
    ]
    .into_iter()
    .zip(&LIMIT_KEYS[1..])
    {
        if let Some(value) = values.get(*key) {
            if let Some(value) =
                positive_json_integer(value).and_then(|value| usize::try_from(value).ok())
            {
                *field = value;
            } else {
                errors.push(format!("{key} must be a positive integer"));
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    for ((global, per_function), keys) in [
        (limits.executions_global, limits.executions_per_function),
        (limits.input_bytes_global, limits.input_bytes_per_function),
        (limits.waiters_global, limits.waiters_per_function),
    ]
    .into_iter()
    .zip(LIMIT_KEYS[1..].as_chunks::<2>().0)
    {
        if per_function > global {
            errors.push(format!("{} must not exceed {}", keys[1], keys[0]));
        }
    }
    if errors.is_empty() {
        Ok(limits)
    } else {
        Err(errors)
    }
}

pub(crate) fn routes<S: Clone + Send + Sync + 'static>(
    admin: Arc<RuntimeConfig>,
    body_limit: usize,
) -> Router<S> {
    Router::new()
        .route("/v1/admin/runtime-config", get(get_snapshot))
        .route(
            "/v1/admin/runtime-config/{namespace}",
            get(get_namespace).patch(patch),
        )
        .route(
            "/v1/admin/runtime-config/{namespace}/validate",
            post(validate),
        )
        .layer(DefaultBodyLimit::max(body_limit))
        .with_state(admin)
}

async fn get_snapshot(State(admin): State<Arc<RuntimeConfig>>) -> Json<Value> {
    let _transaction = admin.current.transaction.lock().await;
    let revision = admin.current.metrics().revision;
    Json(admin.current.snapshot(revision))
}

async fn get_namespace(
    State(admin): State<Arc<RuntimeConfig>>,
    Path(namespace): Path<String>,
) -> Response {
    let _transaction = admin.current.transaction.lock().await;
    match admin.current.namespace(&namespace) {
        Some(snapshot) => Json(snapshot).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn validate(
    State(admin): State<Arc<RuntimeConfig>>,
    Path(namespace): Path<String>,
    body: Result<Json<Map<String, Value>>, JsonRejection>,
) -> Response {
    let Json(values) = match body {
        Ok(values) => values,
        Err(error) => return invalid_body(error),
    };
    let _transaction = admin.current.transaction.lock().await;
    match admin.current.validate(&namespace, &values) {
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

async fn patch(
    State(admin): State<Arc<RuntimeConfig>>,
    Path(namespace): Path<String>,
    body: Result<Json<PatchRequest>, JsonRejection>,
) -> Response {
    let Json(request) = match body {
        Ok(request) => request,
        Err(error) => return invalid_body(error),
    };
    let (Some(revision), Some(values)) = (request.expected_revision, request.values) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "expectedRevision and values are required"})),
        )
            .into_response();
    };
    admin.submit(namespace, revision, values).await
}

fn invalid_body(error: JsonRejection) -> Response {
    if error.status() == StatusCode::UNPROCESSABLE_ENTITY {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid runtime-config body"})),
        )
            .into_response()
    } else {
        error.into_response()
    }
}

fn validation_error(error: Validation) -> Response {
    match error {
        Validation::Unknown => StatusCode::NOT_FOUND.into_response(),
        Validation::Invalid(errors) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"errors": errors})),
        )
            .into_response(),
    }
}

fn unavailable(detail: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error": "Apply failed; not committed", "detail": detail})),
    )
        .into_response()
}

fn busy() -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error": "Admin runtime-config is busy processing another change; retry shortly"}))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AppState, Config};
    use std::time::Duration;

    #[tokio::test]
    async fn two_changes_are_admitted_and_a_disconnected_waiter_does_not_cancel_its_change() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            runtime_config_enabled: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let admin = state.runtime_config().unwrap();
        let gate = admin.current.transaction.lock().await;
        let submit = |rate| {
            let admin = Arc::clone(admin);
            tokio::spawn(async move {
                admin
                    .submit(
                        CONTROL_PLANE.into(),
                        0,
                        Map::from_iter([("rateMaxPerSecond".into(), json!(rate))]),
                    )
                    .await
            })
        };
        let first = submit(42);
        wait_for_permits(admin, 1).await;
        let second = submit(43);
        wait_for_permits(admin, 0).await;
        assert_eq!(
            submit(44).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        first.abort();
        drop(gate);

        let second = tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.status(), StatusCode::CONFLICT);
        assert_eq!(
            state.invocation().admission_limits().rate_max_per_second,
            42
        );
        assert_eq!(admin.metrics().revision, 1);

        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }

    #[cfg(all(feature = "async-queue", feature = "sync-queue"))]
    #[tokio::test]
    async fn revision_exhaustion_refuses_scheduler_before_switch_or_timing() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            runtime_config_enabled: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let admin = state.runtime_config().unwrap();
        admin.current.metrics().revision = i64::MAX;
        let snapshot = admin.current.snapshot(i64::MAX);
        let initial = state.queue().active_strategy_id();
        let target = if initial == "per-function" {
            "shared-queue"
        } else {
            "per-function"
        };
        assert_eq!(
            admin.current.namespace("scheduler").unwrap()["strategy"],
            initial
        );
        let response = admin
            .submit(
                "scheduler".to_owned(),
                i64::MAX,
                Map::from_iter([("strategy".to_owned(), json!(target))]),
            )
            .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let metrics = admin.metrics();
        assert_eq!(metrics.revision, i64::MAX);
        assert_eq!(metrics.timer.count, 0);
        let scheduler_slot = METRIC_NAMESPACES
            .iter()
            .position(|&n| n == "scheduler")
            .unwrap();
        assert_eq!(metrics.updates[scheduler_slot], [0, 0]);
        assert_eq!(admin.current.snapshot(metrics.revision), snapshot);
        assert_eq!(state.queue().active_strategy_id(), initial);
        assert_eq!(state.queue().switch_counts(), [0, 0, 0]);

        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }

    #[cfg(all(feature = "async-queue", feature = "sync-queue"))]
    fn scheduler_patch() -> axum::extract::Request {
        axum::http::Request::patch("/v1/admin/runtime-config/scheduler")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(
                r#"{"expectedRevision":0,"values":{"strategy":"shared-queue"}}"#,
            ))
            .unwrap()
    }

    #[cfg(all(feature = "async-queue", feature = "sync-queue"))]
    async fn response_json(response: Response) -> Value {
        let body = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[cfg(all(feature = "async-queue", feature = "sync-queue"))]
    #[tokio::test]
    async fn scheduler_patch_waits_for_the_engine_to_activate() {
        use std::{
            future::{Future, poll_fn},
            task::Poll,
        };
        use tower::ServiceExt;

        let state = AppState::new(Config {
            experimental_in_memory: true,
            runtime_config_enabled: true,
            initial_strategy: "per-function".into(),
            ..Config::default()
        })
        .await
        .unwrap();
        let admin = state.runtime_config().unwrap();
        let (entered_tx, entered) = oneshot::channel();
        let (release, gate) = oneshot::channel::<()>();
        let engine = state.queue().engine_for_test();
        *engine.before_switch.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = gate.blocking_recv();
        }));

        let app = crate::api::router(state.clone());
        let mut patch = std::pin::pin!(app.oneshot(scheduler_patch()));
        assert!(
            poll_fn(|cx| Poll::Ready(patch.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        tokio::time::timeout(Duration::from_secs(3), entered)
            .await
            .unwrap()
            .unwrap();
        // Poll the real router again with the switch held before the engine gate.
        assert!(
            poll_fn(|cx| Poll::Ready(patch.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(engine.active_strategy().id(), "per-function");
        assert_eq!(engine.active_epoch(), 0);
        assert_eq!(admin.metrics().revision, 0);

        release.send(()).unwrap();
        let response = tokio::time::timeout(Duration::from_secs(3), patch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response_json(response).await;
        assert_eq!(body["revision"], 1);
        assert_eq!(
            body["effectiveConfig"]["namespaces"]["scheduler"]["strategy"],
            "shared-queue"
        );
        assert_eq!(engine.active_strategy().id(), "shared-queue");
        assert_eq!(engine.active_epoch(), 1);
        assert_eq!(admin.metrics().revision, 1);
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }

    #[cfg(all(feature = "async-queue", feature = "sync-queue"))]
    #[tokio::test]
    async fn scheduler_patch_reports_real_engine_refusal_without_publishing() {
        use crate::config::{AdmissionProfile, SyncQueueConfig};
        use crate::execution_runtime_api::MAX_SWITCH_REBUILD_TICKETS;
        use crate::queue::QueuedTicket;
        use tower::ServiceExt;

        let count = MAX_SWITCH_REBUILD_TICKETS + 1;
        let state = AppState::new(Config {
            experimental_in_memory: true,
            runtime_config_enabled: true,
            initial_strategy: "per-function".into(),
            admission_profile: AdmissionProfile::SyncQueue,
            sync_queue: SyncQueueConfig {
                max_depth: i32::try_from(count).unwrap(),
                ..SyncQueueConfig::default()
            },
            executions_global: count,
            executions_per_function: count,
            ..Config::default()
        })
        .await
        .unwrap();
        let admin = state.runtime_config().unwrap();
        let queue = state.queue();
        let engine = queue.engine_for_test();
        let shared = state.invocation();
        let generation = shared.capacity().register("held", 1).unwrap();
        let (grant, _receiver) = tokio::sync::mpsc::channel(1);
        let not_before = Instant::now() + Duration::from_secs(60);
        for id in 0..count {
            let owner = Arc::new(shared.admit_execution("held", generation.id, 0).unwrap());
            let ticket =
                QueuedTicket::new(owner.retain_queued_input().unwrap(), owner, grant.clone());
            assert!(
                queue
                    .enqueue(
                        &format!("held-{id}"),
                        1,
                        generation.clone(),
                        not_before,
                        ticket,
                        count
                    )
                    .is_ok()
            );
        }
        assert_eq!(queue.reserved_total(), count);
        let snapshot = admin.current.snapshot(0);

        let response = crate::api::router(state.clone())
            .oneshot(scheduler_patch())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response_json(response).await,
            json!({
                "error": "Apply failed; not committed",
                "detail": "too much reserved work to switch scheduler",
            })
        );
        assert_eq!(admin.metrics().revision, 0);
        assert_eq!(admin.current.snapshot(0), snapshot);
        assert_eq!(engine.active_epoch(), 0);
        assert_eq!(queue.switch_counts(), [0, 0, 1]);
        assert_eq!(queue.reserved_total(), count);
        assert_eq!(queue.snapshot().pending, count);

        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }

    async fn wait_for_permits(admin: &RuntimeConfig, count: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while admin.admission.available_permits() != count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
