//! Serial concurrency governor. It samples registry, timers and reservations,
//! then publishes decisions through the generation-owned capacity registry.

use super::{
    allocate,
    api::{ControlSnapshot, Demand},
};
use nanofaas_protocol::ConcurrencyControlMode;
use std::collections::HashMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Mutex as TokioMutex;
use tokio::task::{AbortHandle, JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout};

pub trait Catalog: Send + Sync + 'static {
    fn snapshots(&self) -> Vec<ControlSnapshot>;
    fn now_millis(&self) -> i64;
}
pub trait Reservations: Send + Sync + 'static {
    fn counts(&self) -> HashMap<String, usize>;
}

/// All writes are fenced by the observed generation. A true result
/// indicates that admission was reopened and the queue must be woken.
pub trait Capacity: Send + Sync + 'static {
    fn fixed(&self, s: &ControlSnapshot) -> Option<bool>;
    fn per_pod(&self, s: &ControlSnapshot, ready: i32) -> Option<bool>;
    fn adaptive(&self, s: &ControlSnapshot, ready: i32, target: i32, now: i64) -> Option<bool>;
    fn demand(&self, s: &ControlSnapshot, now: i64) -> Option<Demand>;
    fn sojourn(&self, s: &ControlSnapshot, depth: i32, now: i64) -> Option<bool>;
    fn grant(&self, name: &str, generation: u64, grant: i32) -> Option<bool>;
    fn notify_capacity_available(&self, name: &str);
}

const MAX_REPLICA_OBSERVATIONS: usize = 8;
const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(1);

/// One serial governor owner. The task holds only registry,
/// capacity and queue leaves plus a bounded replica observation callback.
pub struct ConcurrencyGovernor {
    handle: TokioMutex<Option<JoinHandle<()>>>,
    abort_handle: AbortHandle,
    closed: Arc<AtomicBool>,
}

impl ConcurrencyGovernor {
    pub fn start<F>(
        registry: Arc<impl Catalog>,
        capacity: Arc<impl Capacity>,
        queue: Arc<impl Reservations>,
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
    pub fn abort(&self) {
        self.closed.store(true, Ordering::Release);
        self.abort_handle.abort();
    }

    /// Cancellation-safe close: the JoinHandle remains in the mutex until the
    /// await has actually completed. A cancelled close therefore leaves the
    /// same owner reachable through the AppState field.
    pub async fn close(&self) -> Result<(), String> {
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
    registry: Arc<impl Catalog>,
    capacity: Arc<impl Capacity>,
    queue: Arc<impl Reservations>,
    interval: Duration,
    default_target: i32,
    total_budget: i32,
    closed: Arc<AtomicBool>,
    observe_replicas: impl Fn(String, u64) -> F,
) where
    F: Future<Output = Option<i32>> + Send + 'static,
{
    // Counted from here, so that moving the system clock changes neither a rate nor a cooldown.
    let (started, started_epoch_ms) = (Instant::now(), registry.now_millis());
    loop {
        // Never sooner after a slow cycle: two readings close together say little about the load.
        sleep(interval).await;
        if closed.load(Ordering::Acquire) {
            break;
        }
        let snapshots = registry.snapshots();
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
                capacity.as_ref(),
                queue.as_ref(),
                default_target,
                total_budget,
                || started_epoch_ms + started.elapsed().as_millis() as i64,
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

pub fn govern_once(
    snapshots: Vec<ControlSnapshot>,
    observations: HashMap<u64, i32>,
    capacity: &impl Capacity,
    queue: &impl Reservations,
    default_target: i32,
    total_budget: i32,
    clock_millis: impl FnOnce() -> i64,
) {
    // One maintained engine reservation map per cycle, not a per-function
    // backlog scan. queueDepth includes pending, claimed and submitting.
    let reserved = queue.counts();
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
        let opened = match mode {
            ConcurrencyControlMode::Fixed => capacity.fixed(&snapshot),
            ConcurrencyControlMode::StaticPerPod => capacity.per_pod(&snapshot, ready_replicas),
            ConcurrencyControlMode::AdaptivePerPod => {
                capacity.adaptive(&snapshot, ready_replicas, default_target, now_epoch_ms)
            }
            ConcurrencyControlMode::Budgeted => {
                if let Some(demand) = capacity.demand(&snapshot, now_epoch_ms) {
                    budgeted.push((snapshot.name, snapshot.generation, demand));
                }
                continue;
            }
            ConcurrencyControlMode::Sojourn => {
                let depth = reserved
                    .get(&snapshot.name)
                    .copied()
                    .map_or(0, |depth| i32::try_from(depth).unwrap_or(i32::MAX));
                capacity.sojourn(&snapshot, depth, now_epoch_ms)
            }
        };
        if let Some(opened) = opened {
            notify_if_opened(capacity, &snapshot.name, opened);
        }
    }

    if budgeted.is_empty() {
        return;
    }
    let demands: Vec<Demand> = budgeted.iter().map(|(_, _, demand)| *demand).collect();
    let grants = allocate(&demands, total_budget);
    for ((name, generation, _), grant) in budgeted.iter().zip(grants) {
        if let Some(opened) = capacity.grant(name, *generation, grant) {
            notify_if_opened(capacity, name, opened);
        }
    }
}

fn notify_if_opened(capacity: &impl Capacity, function: &str, opened: bool) {
    if opened {
        capacity.notify_capacity_available(function);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    const PERIOD: Duration = Duration::from_secs(5);

    /// One managed function, on a system clock that stands still.
    #[derive(Default)]
    struct Host {
        governed: Mutex<Vec<(Instant, i64)>>,
    }

    impl Catalog for Host {
        fn snapshots(&self) -> Vec<ControlSnapshot> {
            let control = serde_json::from_value(serde_json::json!({"mode": "ADAPTIVE_PER_POD"}));
            vec![ControlSnapshot {
                generation: 1,
                name: "echo".into(),
                managed: true,
                concurrency: 4,
                queue_size: 10,
                control: Some(control.unwrap()),
            }]
        }
        fn now_millis(&self) -> i64 {
            1_700_000_000_000
        }
    }

    impl Reservations for Host {
        fn counts(&self) -> HashMap<String, usize> {
            HashMap::new()
        }
    }

    impl Capacity for Host {
        fn fixed(&self, _: &ControlSnapshot) -> Option<bool> {
            None
        }
        fn per_pod(&self, _: &ControlSnapshot, _: i32) -> Option<bool> {
            None
        }
        fn adaptive(&self, _: &ControlSnapshot, _: i32, _: i32, now: i64) -> Option<bool> {
            self.governed.lock().unwrap().push((Instant::now(), now));
            None
        }
        fn demand(&self, _: &ControlSnapshot, _: i64) -> Option<Demand> {
            None
        }
        fn sojourn(&self, _: &ControlSnapshot, _: i32, _: i64) -> Option<bool> {
            None
        }
        fn grant(&self, _: &str, _: u64, _: i32) -> Option<bool> {
            None
        }
        fn notify_capacity_available(&self, _: &str) {}
    }

    /// When each cycle read the timers, and what the clock of the cycle said.
    async fn govern(
        observation_takes: Duration,
        cycles: u32,
        period: Duration,
    ) -> Vec<(Instant, i64)> {
        let host = Arc::new(Host::default());
        let governor = ConcurrencyGovernor::start(
            Arc::clone(&host),
            Arc::clone(&host),
            Arc::clone(&host),
            period,
            2,
            64,
            move |_, _| async move {
                sleep(observation_takes).await;
                Some(1)
            },
        )
        .unwrap();
        sleep((period + observation_takes) * cycles + Duration::from_millis(1)).await;
        governor.close().await.unwrap();
        host.governed.lock().unwrap().clone()
    }

    #[tokio::test(start_paused = true)]
    async fn the_next_cycle_waits_a_whole_interval_after_a_slow_one() {
        let period = Duration::from_millis(300);
        let governed = govern(Duration::from_millis(900), 3, period).await;

        assert_eq!(governed.len(), 3, "{governed:?}");
        assert_eq!(governed[1].0 - governed[0].0, Duration::from_millis(1200));
    }

    #[tokio::test(start_paused = true)]
    async fn moving_the_system_clock_changes_neither_rates_nor_cooldowns() {
        let governed = govern(Duration::ZERO, 3, PERIOD).await;

        let clock: Vec<_> = governed
            .iter()
            .map(|(_, now)| now - 1_700_000_000_000)
            .collect();
        assert_eq!(clock, [5_000, 10_000, 15_000]);
    }
}
