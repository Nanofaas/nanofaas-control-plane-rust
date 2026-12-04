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

use crate::invocation::{InvocationLimits, InvocationShared, format_rfc3339};
use crate::spring_number::positive_json_integer;
use crate::timer::{TimerSnapshot, TimerState, wall_clock_millis};
#[cfg(feature = "forecasting")]
use crate::{forecast_selection::ForecastSelection, forecasting::Forecasting};
#[cfg(any(feature = "async-queue", feature = "sync-queue"))]
use crate::{queue::QueueRuntime, scheduler_engine::StrategyKind};

const CONTROL_PLANE: &str = "control-plane";
pub(crate) const METRIC_NAMESPACES: &[&str] = &[
    CONTROL_PLANE,
    "scheduler",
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
