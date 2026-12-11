//! Serial concurrency governor. It samples registry, timers and reservations,
//! then publishes decisions through the generation-owned capacity registry.

use nanofaas_protocol::ConcurrencyControlMode;

use crate::capacity::CapacityRegistry;
use crate::concurrency_control::allocate;
use crate::concurrency_control::api::Demand;
use crate::queue::QueueRuntime;
use crate::registry::{ControlSnapshot, Registry};
use std::collections::HashMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Mutex as TokioMutex;
use tokio::task::{AbortHandle, JoinHandle, JoinSet};
use tokio::time::{MissedTickBehavior, timeout};

const MAX_REPLICA_OBSERVATIONS: usize = 8;
const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(1);

/// One serial fixed-rate governor owner. The task holds only registry,
/// capacity and queue leaves plus a bounded replica observation callback.
pub(crate) struct ConcurrencyGovernor {
    handle: TokioMutex<Option<JoinHandle<()>>>,
    abort_handle: AbortHandle,
    closed: Arc<AtomicBool>,
}

impl ConcurrencyGovernor {
    pub(crate) fn start<F>(
        registry: Arc<Mutex<Registry>>,
        capacity: Arc<CapacityRegistry>,
        queue: Arc<QueueRuntime>,
        poll_interval: Duration,
        default_target: i32,
        total_budget: i32,
        observe_replicas: impl Fn(String, u64) -> F + Send + 'static,
    ) -> Result<Arc<Self>, String>
    where
        F: Future<Output = Option<i32>> + Send + 'static,
    {
        let closed = Arc::new(AtomicBool::new(false));
        let task_closed = Arc::clone(&closed);
        let interval = if poll_interval.is_zero() {
            Duration::from_millis(5_000)
        } else {
            poll_interval
        };
        let handle = catch_unwind(AssertUnwindSafe(|| {
            tokio::spawn(run_governor(
                registry,
                capacity,
                queue,
                interval,
                default_target,
                total_budget,
                task_closed,
                observe_replicas,
            ))
        }))
        .map_err(|_| "failed to spawn the concurrency governor task".to_string())?;
        let abort_handle = handle.abort_handle();
        Ok(Arc::new(Self {
            handle: TokioMutex::new(Some(handle)),
            abort_handle,
            closed,
        }))
    }

    /// Stops future cycles without awaiting. The handle remains owned for a
    /// later cancellation-safe close/join.
    pub(crate) fn abort(&self) {
        self.closed.store(true, Ordering::Release);
        self.abort_handle.abort();
    }

    /// Cancellation-safe close: the JoinHandle remains in the mutex until the
    /// await has actually completed. A cancelled close therefore leaves the
    /// same owner reachable through the AppState field.
    pub(crate) async fn close(&self) -> Result<(), String> {
        self.closed.store(true, Ordering::Release);
        let mut handle = self.handle.lock().await;
        let Some(join) = handle.as_mut() else {
            return Ok(());
        };
        join.abort();
        let result = (&mut *join).await;
        handle.take();
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }
}

impl Drop for ConcurrencyGovernor {
    fn drop(&mut self) {
        self.abort();
    }
}

async fn run_governor<F>(
    registry: Arc<Mutex<Registry>>,
    capacity: Arc<CapacityRegistry>,
    queue: Arc<QueueRuntime>,
    interval: Duration,
    default_target: i32,
    total_budget: i32,
    closed: Arc<AtomicBool>,
    observe_replicas: impl Fn(String, u64) -> F,
) where
    F: Future<Output = Option<i32>> + Send + 'static,
{
    // Java scheduleAtFixedRate starts after one full interval. The caller has
    // already applied TimeUnit.MILLISECONDS saturation to Long.MAX_VALUE nanos;
    // if a Tokio deadline still cannot represent that saturated period, park
    // until the owner aborts/closes rather than panicking or shortening it.
    let start = tokio::time::Instant::now().checked_add(interval);
    let Some(start) = start else {
        std::future::pending::<()>().await;
        return;
    };
    let mut ticker = tokio::time::interval_at(start, interval);
    // Burst preserves Java's fixed-rate catch-up semantics when a cycle
    // overruns the period.
    ticker.set_missed_tick_behavior(MissedTickBehavior::Burst);
    loop {
        ticker.tick().await;
        if closed.load(Ordering::Acquire) {
            break;
        }
        let snapshots = registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .control_snapshot();
        let mut targets = snapshots
            .iter()
            .filter(|snapshot| needs_replica_observation(snapshot));
        let mut observations = HashMap::new();
        let mut probes = JoinSet::new();
        loop {
            for target in targets
                .by_ref()
                .take(MAX_REPLICA_OBSERVATIONS - probes.len())
            {
                let generation = target.generation;
                let read = observe_replicas(target.name.clone(), generation);
                probes.spawn(async move { (generation, timeout(OBSERVATION_TIMEOUT, read).await) });
            }
            match probes.join_next().await {
                Some(Ok((generation, Ok(Some(ready))))) => {
                    observations.insert(generation, ready);
                }
                Some(_) => {}
                None => break,
            }
        }
        // Capacity writes keep their generation fence independently of the
        // observation, which can finish after the registration is retired.
        let _ = catch_unwind(AssertUnwindSafe(|| {
            govern_once(
                snapshots,
                observations,
                &capacity,
                &queue,
                default_target,
                total_budget,
                crate::timer::wall_clock_millis,
            );
        }));
    }
}

fn mode_of(snapshot: &ControlSnapshot) -> ConcurrencyControlMode {
    snapshot
        .control
        .as_ref()
        .and_then(|control| control.mode)
        .unwrap_or(ConcurrencyControlMode::Fixed)
}

fn needs_replica_observation(snapshot: &ControlSnapshot) -> bool {
    snapshot.managed
        && matches!(
            mode_of(snapshot),
            ConcurrencyControlMode::Fixed
                | ConcurrencyControlMode::StaticPerPod
                | ConcurrencyControlMode::AdaptivePerPod
        )
}

pub(super) fn govern_once(
    snapshots: Vec<ControlSnapshot>,
    observations: HashMap<u64, i32>,
    capacity: &CapacityRegistry,
    queue: &QueueRuntime,
    default_target: i32,
    total_budget: i32,
    clock_millis: impl FnOnce() -> i64,
) {
    // One maintained engine reservation map per cycle, not a per-function
    // backlog scan. queueDepth includes pending, claimed and submitting.
    let reserved = queue.reserved_counts();
    let now_epoch_ms = clock_millis();
    let mut budgeted: Vec<(String, u64, Demand)> = Vec::new();

    for snapshot in snapshots {
        let mode = mode_of(&snapshot);
        let ready_replicas = if needs_replica_observation(&snapshot) {
            let Some(ready) = observations.get(&snapshot.generation) else {
                continue;
            };
            *ready
        } else {
            1
        };
        let control = snapshot.control.as_ref();
        match mode {
            ConcurrencyControlMode::Fixed => {
                if let Some(opened) = capacity.controller_fixed(
                    &snapshot.name,
                    snapshot.generation,
                    snapshot.concurrency,
                ) {
                    notify_if_opened(capacity, &snapshot.name, opened);
                }
            }
            ConcurrencyControlMode::StaticPerPod => {
                if let Some(opened) = capacity.controller_static(
                    &snapshot.name,
                    snapshot.generation,
                    snapshot.concurrency,
                    control,
                    ready_replicas,
                ) {
                    notify_if_opened(capacity, &snapshot.name, opened);
                }
            }
            ConcurrencyControlMode::AdaptivePerPod => {
                let Some(metric) = capacity.metric_snapshot(&snapshot.name, snapshot.generation)
                else {
                    continue;
                };
                if let Some(opened) = capacity.controller_adaptive(
                    &snapshot.name,
                    snapshot.generation,
                    snapshot.concurrency,
                    control,
                    default_target,
                    ready_replicas,
                    metric.service.count as i64,
                    metric.service.total_millis,
                    now_epoch_ms,
                ) {
                    notify_if_opened(capacity, &snapshot.name, opened);
                }
            }
            ConcurrencyControlMode::Budgeted => {
                let Some(metric) = capacity.metric_snapshot(&snapshot.name, snapshot.generation)
                else {
                    continue;
                };
                if let Some(demand) = capacity.controller_budgeted_demand(
                    &snapshot.name,
                    snapshot.generation,
                    snapshot.concurrency,
                    control,
                    metric.in_flight,
                    metric.service.count as i64,
                    metric.service.total_millis,
                    now_epoch_ms,
                ) {
                    budgeted.push((snapshot.name, snapshot.generation, demand));
                }
            }
            ConcurrencyControlMode::Sojourn => {
                let Some(metric) = capacity.metric_snapshot(&snapshot.name, snapshot.generation)
                else {
                    continue;
                };
                let queue_depth = reserved
                    .get(&snapshot.name)
                    .copied()
                    .map_or(0, |depth| i32::try_from(depth).unwrap_or(i32::MAX));
                if let Some(opened) = capacity.controller_sojourn(
                    &snapshot.name,
                    snapshot.generation,
                    snapshot.concurrency,
                    control,
                    snapshot.queue_size,
                    metric.in_flight,
                    metric.end_to_end.count as i64,
                    metric.end_to_end.total_millis,
                    metric.service.count as i64,
                    metric.service.total_millis,
                    queue_depth,
                    now_epoch_ms,
                ) {
                    notify_if_opened(capacity, &snapshot.name, opened);
                }
            }
        }
    }

    if budgeted.is_empty() {
        return;
    }
    let demands: Vec<Demand> = budgeted.iter().map(|(_, _, demand)| *demand).collect();
    let grants = allocate(&demands, total_budget);
    for ((name, generation, _), grant) in budgeted.iter().zip(grants) {
        if let Some(opened) = capacity.controller_budgeted_grant(name, *generation, grant) {
            notify_if_opened(capacity, name, opened);
        }
    }
}

fn notify_if_opened(capacity: &CapacityRegistry, function: &str, opened: bool) {
    if opened {
        capacity.notify_capacity_available(function);
    }
}
