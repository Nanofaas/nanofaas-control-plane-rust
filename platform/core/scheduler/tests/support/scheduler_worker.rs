//! Focused tests for the private, test-only owned Tokio scheduler worker.
//!
//! Included from `lib.rs` under `#[cfg(test)]`. Tests use a real capacity registry,
//! a real Tokio run loop and paused time; waits are bounded yields or channels, not
//! sleeps. No production route, configuration or feature is exercised.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::execution_runtime_api::{FunctionGeneration, SchedulingTicket, TicketId};
use crate::pending_work::PendingEntry;
use crate::scheduler_engine::{
    EngineDispatch, LifecycleError, LifecycleFailure, SchedulerEngine, StrategyKind, SubmitFailure,
};
use crate::scheduler_worker::{SchedulerWorker, WorkerError};

const STRATEGIES: [StrategyKind; 2] = [StrategyKind::PerFunction, StrategyKind::SharedQueue];

#[derive(Debug)]
struct Payload {
    drops: Arc<AtomicUsize>,
}

impl Payload {
    fn new(drops: Arc<AtomicUsize>) -> Self {
        Self { drops }
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

type SubmitHook = Arc<dyn Fn(&SchedulingTicket, Arc<Payload>) + Send + Sync>;

struct Dispatch {
    capacity: Arc<CapacityRegistry>,
    engine: Arc<OnceLock<Weak<SchedulerEngine<Payload>>>>,
    submitted: Arc<AtomicUsize>,
    expired: Arc<AtomicUsize>,
    removed: Arc<AtomicUsize>,
    rejected: Arc<AtomicUsize>,
    acquires: Arc<AtomicUsize>,
    held: Arc<Mutex<Vec<DispatchLease>>>,
    fail_acquire_remaining: Arc<AtomicUsize>,
    panic_acquire_remaining: Arc<AtomicUsize>,
    submit_hook: Mutex<Option<SubmitHook>>,
}

impl Dispatch {
    fn new(capacity: Arc<CapacityRegistry>) -> Self {
        Self {
            capacity,
            engine: Arc::new(OnceLock::new()),
            submitted: Arc::new(AtomicUsize::new(0)),
            expired: Arc::new(AtomicUsize::new(0)),
            removed: Arc::new(AtomicUsize::new(0)),
            rejected: Arc::new(AtomicUsize::new(0)),
            acquires: Arc::new(AtomicUsize::new(0)),
            held: Arc::new(Mutex::new(Vec::new())),
            fail_acquire_remaining: Arc::new(AtomicUsize::new(0)),
            panic_acquire_remaining: Arc::new(AtomicUsize::new(0)),
            submit_hook: Mutex::new(None),
        }
    }

    fn set_engine(&self, engine: &Arc<SchedulerEngine<Payload>>) {
        let _ = self.engine.set(Arc::downgrade(engine));
    }

    fn set_submit_hook(&self, hook: SubmitHook) {
        *self.submit_hook.lock().expect("submit hook lock") = Some(hook);
    }

    fn take_held_leases(&self) -> Vec<DispatchLease> {
        std::mem::take(&mut *self.held.lock().expect("held lease lock"))
    }
}

impl EngineDispatch<Payload, DispatchLease> for Arc<Dispatch> {
    fn try_acquire(
        &self,
        ticket: &SchedulingTicket,
    ) -> Result<Option<DispatchLease>, LifecycleError> {
        self.acquires.fetch_add(1, Ordering::SeqCst);
        if self
            .panic_acquire_remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            panic!("injected acquire callout panic");
        }
        if self
            .fail_acquire_remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(Box::new(LifecycleFailure(
                "injected acquire failure".to_owned(),
            )));
        }

        let engine = Arc::clone(&self.engine);
        let lease = self.capacity.try_acquire(&ticket.generation, move || {
            if let Some(engine) = engine.get().and_then(Weak::upgrade) {
                engine.signal();
            }
        });
        Ok(lease)
    }

    fn submit(
        &self,
        ticket: &SchedulingTicket,
        task: Arc<Payload>,
        lease: DispatchLease,
    ) -> Result<(), SubmitFailure<Payload>> {
        let hook = self.submit_hook.lock().expect("submit hook lock").clone();
        if let Some(hook) = hook {
            hook(ticket, Arc::clone(&task));
        }
        self.submitted.fetch_add(1, Ordering::SeqCst);
        self.held.lock().expect("held lease lock").push(lease);
        Ok(())
    }

    fn expired(&self, _: &SchedulingTicket, _: Arc<Payload>) {
        self.expired.fetch_add(1, Ordering::SeqCst);
    }

    fn removed(&self, _: &SchedulingTicket, _: Arc<Payload>) {
        self.removed.fetch_add(1, Ordering::SeqCst);
    }

    fn rejected(&self, _: &SchedulingTicket, _: Arc<Payload>, _: &LifecycleError) {
        self.rejected.fetch_add(1, Ordering::SeqCst);
    }
}

struct Harness {
    capacity: Arc<CapacityRegistry>,
    dispatch: Arc<Dispatch>,
    engine: Arc<SchedulerEngine<Payload>>,
    drops: Arc<AtomicUsize>,
}

impl Harness {
    fn new(strategy: StrategyKind, max_pending: usize) -> Self {
        let capacity = Arc::new(CapacityRegistry::new());
        let dispatch = Arc::new(Dispatch::new(Arc::clone(&capacity)));
        let engine = Arc::new(SchedulerEngine::new(
            max_pending,
            strategy,
            Arc::clone(&capacity),
            Box::new(Arc::clone(&dispatch)),
            Arc::new(|| tokio::time::Instant::now().into_std()),
        ));
        dispatch.set_engine(&engine);
        Self {
            capacity,
            dispatch,
            engine,
            drops: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn register(&self, function: &str, concurrency: i32) -> FunctionGeneration {
        self.capacity
            .register(function, concurrency)
            .expect("register")
    }

    fn ticket(
        &self,
        execution_id: &str,
        generation: &FunctionGeneration,
        sequence: i64,
        not_before: std::time::Instant,
        deadline: Option<std::time::Instant>,
    ) -> SchedulingTicket {
        SchedulingTicket::new(
            TicketId::new(execution_id, 1).expect("ticket id"),
            generation.clone(),
            sequence,
            tokio::time::Instant::now().into_std(),
            not_before,
            deadline,
        )
        .expect("ticket")
    }

    fn payload(&self) -> Arc<Payload> {
        Arc::new(Payload::new(Arc::clone(&self.drops)))
    }

    // The rejected owned entry is returned unchanged, matching the engine contract.
    #[allow(clippy::result_large_err)]
    fn enqueue(
        &self,
        ticket: SchedulingTicket,
        _payload_id: u32,
    ) -> Result<(), PendingEntry<Arc<Payload>>> {
        self.engine
            .enqueue(PendingEntry::new(ticket, self.payload()), 10_000)
            .map(drop)
    }

    fn worker(&self) -> SchedulerWorker<Payload> {
        SchedulerWorker::start(Arc::clone(&self.engine)).expect("worker start")
    }
}

/// Bounded cooperative wait. The worker runs its pass synchronously before parking, so
/// observing `pass_count` means the pass completed. No real time passes here.
async fn yield_until(mut condition: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition not reached within bounded yields");
}

#[tokio::test(start_paused = true)]
async fn enqueue_wakes_an_empty_worker_loop() {
    for strategy in STRATEGIES {
        let harness = Harness::new(strategy, 16);
        let generation = harness.register("echo", 8);
        let mut worker = harness.worker();
        yield_until(|| harness.engine.observations.pass_count() >= 1).await;

        // The first empty pass parks for 500 ms. Advance most of it, then enqueue:
        // the accepted enqueue wake must dispatch before the fallback bound.
        tokio::time::advance(Duration::from_millis(499)).await;
        yield_until(|| harness.engine.observations.pass_count() >= 1).await;
        let now = tokio::time::Instant::now().into_std();
        harness
            .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
            .expect("admitted");
        yield_until(|| harness.dispatch.submitted.load(Ordering::SeqCst) == 1).await;
        assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 1);

        worker.close().await.expect("close");
        drop(harness.dispatch.take_held_leases());
    }
}

#[tokio::test(start_paused = true)]
async fn held_capacity_release_wakes_before_the_fallback_bound() {
    let harness = Harness::new(StrategyKind::SharedQueue, 16);
    let generation = harness.register("echo", 1);
    let weak_engine = Arc::downgrade(&harness.engine);
    let mut external = harness
        .capacity
        .try_acquire(&generation, move || {
            if let Some(engine) = weak_engine.upgrade() {
                engine.signal();
            }
        })
        .expect("external lease fills capacity");
    let now = tokio::time::Instant::now().into_std();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    tokio::time::advance(Duration::from_millis(49)).await;
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;

    external.release();
    yield_until(|| harness.dispatch.submitted.load(Ordering::SeqCst) == 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 1);

    worker.close().await.expect("close");
    drop(harness.dispatch.take_held_leases());
}

#[tokio::test(start_paused = true)]
async fn silent_capacity_change_is_re_examined_after_the_fallback_bound() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 1);
    let mut external = harness
        .capacity
        .try_acquire(&generation, || {})
        .expect("external lease fills capacity");
    let now = tokio::time::Instant::now().into_std();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    tokio::time::advance(Duration::from_millis(49)).await;
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;

    // Release capacity without a wake. The 50 ms fallback must re-examine capacity.
    external.release();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 0);
    tokio::time::advance(Duration::from_millis(1)).await;
    yield_until(|| harness.dispatch.submitted.load(Ordering::SeqCst) == 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 1);

    worker.close().await.expect("close");
    drop(harness.dispatch.take_held_leases());
}

#[tokio::test(start_paused = true)]
async fn notification_during_pass_is_not_lost_before_the_park() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let weak_engine = Arc::downgrade(&harness.engine);
    let listener_generation = generation.clone();
    let drops = Arc::clone(&harness.drops);
    let sequence = Arc::new(AtomicU64::new(0));
    let listener_sequence = Arc::clone(&sequence);
    harness.engine.add_drain_listener(Arc::new(move |_| {
        let Some(engine) = weak_engine.upgrade() else {
            return;
        };
        let sequence = listener_sequence.fetch_add(1, Ordering::SeqCst);
        let now = tokio::time::Instant::now().into_std();
        let ticket = SchedulingTicket::new(
            TicketId::new(format!("drain-{sequence}"), 1).expect("ticket id"),
            listener_generation.clone(),
            sequence as i64,
            now,
            now,
            None,
        )
        .expect("ticket");
        let _ = engine.enqueue(
            PendingEntry::new(ticket, Arc::new(Payload::new(Arc::clone(&drops)))),
            10_000,
        );
    }));
    harness.engine.mark_draining("echo");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    // The drain listener enqueued during the pass, changing the wake sequence. The
    // worker must yield and process it instead of parking for the empty-queue bound.
    yield_until(|| harness.dispatch.submitted.load(Ordering::SeqCst) == 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 1);

    worker.close().await.expect("close");
}

#[tokio::test(start_paused = true)]
async fn delayed_ticket_wakes_at_its_boundary() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = tokio::time::Instant::now().into_std();
    let due = now + Duration::from_millis(20);
    harness
        .enqueue(harness.ticket("e1", &generation, 0, due, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    tokio::time::advance(Duration::from_millis(19)).await;
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 0);

    tokio::time::advance(Duration::from_millis(1)).await;
    yield_until(|| harness.dispatch.submitted.load(Ordering::SeqCst) == 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 1);

    worker.close().await.expect("close");
    drop(harness.dispatch.take_held_leases());
}

#[tokio::test(start_paused = true)]
async fn expired_ticket_wakes_at_its_deadline() {
    let harness = Harness::new(StrategyKind::SharedQueue, 16);
    let generation = harness.register("echo", 8);
    let now = tokio::time::Instant::now().into_std();
    let deadline = now + Duration::from_millis(20);
    harness
        .enqueue(
            harness.ticket("e1", &generation, 0, deadline, Some(deadline)),
            1,
        )
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    tokio::time::advance(Duration::from_millis(19)).await;
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    assert_eq!(harness.dispatch.expired.load(Ordering::SeqCst), 0);

    tokio::time::advance(Duration::from_millis(1)).await;
    yield_until(|| harness.dispatch.expired.load(Ordering::SeqCst) == 1).await;
    assert_eq!(harness.dispatch.expired.load(Ordering::SeqCst), 1);
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 0);

    worker.close().await.expect("close");
}

#[tokio::test(start_paused = true)]
async fn recoverable_acquire_error_uses_bounded_backoff_without_busy_spin() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    harness
        .dispatch
        .fail_acquire_remaining
        .store(usize::MAX, Ordering::SeqCst);
    let now = tokio::time::Instant::now().into_std();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    assert_eq!(harness.dispatch.acquires.load(Ordering::SeqCst), 1);

    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(harness.dispatch.acquires.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_millis(49)).await;
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(harness.dispatch.acquires.load(Ordering::SeqCst), 1);

    tokio::time::advance(Duration::from_millis(1)).await;
    yield_until(|| harness.engine.observations.pass_count() >= 2).await;
    assert_eq!(harness.dispatch.acquires.load(Ordering::SeqCst), 2);

    worker.close().await.expect("close");
}

#[tokio::test(start_paused = true)]
async fn signal_ends_error_backoff_early() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    harness
        .dispatch
        .fail_acquire_remaining
        .store(1, Ordering::SeqCst);
    let now = tokio::time::Instant::now().into_std();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    assert_eq!(harness.dispatch.acquires.load(Ordering::SeqCst), 1);

    harness.engine.signal();
    yield_until(|| harness.dispatch.submitted.load(Ordering::SeqCst) == 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 1);

    worker.close().await.expect("close");
    drop(harness.dispatch.take_held_leases());
}

#[tokio::test(start_paused = true)]
async fn panicking_callout_is_caught_and_backoff_continues() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    harness
        .dispatch
        .panic_acquire_remaining
        .store(1, Ordering::SeqCst);
    let now = tokio::time::Instant::now().into_std();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    assert_eq!(harness.dispatch.acquires.load(Ordering::SeqCst), 1);
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 0);

    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(harness.dispatch.acquires.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_millis(50)).await;
    yield_until(|| harness.dispatch.submitted.load(Ordering::SeqCst) == 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 1);

    worker.close().await.expect("close");
    drop(harness.dispatch.take_held_leases());
}

#[tokio::test(start_paused = true)]
async fn continuously_productive_queue_does_not_starve_close() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 1_000);
    let weak_engine = Arc::downgrade(&harness.engine);
    let hook_generation = generation.clone();
    let drops = Arc::clone(&harness.drops);
    let sequence = Arc::new(AtomicU64::new(0));
    let hook_sequence = Arc::clone(&sequence);
    harness.dispatch.set_submit_hook(Arc::new(move |_, _| {
        let Some(engine) = weak_engine.upgrade() else {
            return;
        };
        let sequence = hook_sequence.fetch_add(1, Ordering::SeqCst);
        let now = tokio::time::Instant::now().into_std();
        let ticket = SchedulingTicket::new(
            TicketId::new(format!("more-{sequence}"), 1).expect("ticket id"),
            hook_generation.clone(),
            sequence as i64,
            now,
            now,
            None,
        )
        .expect("ticket");
        let _ = engine.enqueue(
            PendingEntry::new(ticket, Arc::new(Payload::new(Arc::clone(&drops)))),
            10_000,
        );
    }));
    let now = tokio::time::Instant::now().into_std();
    harness
        .enqueue(harness.ticket("seed", &generation, 0, now, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 3).await;
    assert!(harness.dispatch.submitted.load(Ordering::SeqCst) >= 1);

    // Close must complete even though every submit keeps the queue productive.
    let (sender, mut receiver) = tokio::sync::oneshot::channel();
    let close_task = tokio::spawn(async move {
        let result = worker.close().await;
        let _ = sender.send(result);
    });
    for _ in 0..10_000 {
        match receiver.try_recv() {
            Ok(result) => {
                result.expect("close");
                close_task.await.expect("close task");
                return;
            }
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                tokio::task::yield_now().await;
            }
            Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                panic!("close task ended without a result");
            }
        }
    }
    panic!("close starved by continuously ready work");
}

#[tokio::test(start_paused = true)]
async fn duplicate_start_is_refused_and_restart_after_joined_close_succeeds() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let mut worker = harness.worker();
    assert!(worker.is_running());
    assert!(matches!(
        SchedulerWorker::start(Arc::clone(&harness.engine)),
        Err(WorkerError::AlreadyRunning)
    ));

    worker.close().await.expect("close");
    let mut restarted = SchedulerWorker::start(Arc::clone(&harness.engine)).expect("restart");
    restarted.close().await.expect("close restarted");
}

#[tokio::test(start_paused = true)]
async fn close_retains_queue_entries_and_restart_dispatches_them() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 1);
    let mut external = harness
        .capacity
        .try_acquire(&generation, || {})
        .expect("external lease fills capacity");
    let now = tokio::time::Instant::now().into_std();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    worker.close().await.expect("close");
    assert_eq!(harness.engine.reserved_count_total(), 1);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);

    external.release();
    let mut restarted = SchedulerWorker::start(Arc::clone(&harness.engine)).expect("restart");
    yield_until(|| harness.dispatch.submitted.load(Ordering::SeqCst) == 1).await;
    assert_eq!(harness.dispatch.submitted.load(Ordering::SeqCst), 1);

    restarted.close().await.expect("close restarted");
    drop(harness.dispatch.take_held_leases());
}

#[tokio::test(start_paused = true)]
async fn dispose_permanently_refuses_restart() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 1);
    let mut external = harness
        .capacity
        .try_acquire(&generation, || {})
        .expect("external lease fills capacity");
    let now = tokio::time::Instant::now().into_std();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("admitted");

    let mut worker = harness.worker();
    yield_until(|| harness.engine.observations.pass_count() >= 1).await;
    harness.engine.dispose();
    worker.close().await.expect("close");
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert!(matches!(
        SchedulerWorker::start(Arc::clone(&harness.engine)),
        Err(WorkerError::Disposed)
    ));

    external.release();
}

#[tokio::test(start_paused = true)]
async fn abort_before_first_poll_clears_the_single_worker_flag() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let worker = harness.worker();
    drop(worker);

    let control = harness.engine.worker_control();
    yield_until(|| !control.is_running()).await;
    let mut recovered = SchedulerWorker::start(Arc::clone(&harness.engine)).expect("recover");
    assert!(matches!(
        SchedulerWorker::start(Arc::clone(&harness.engine)),
        Err(WorkerError::AlreadyRunning)
    ));
    recovered.close().await.expect("close");
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_pending_close_then_dropping_the_owner_recovers_single_ownership() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let mut worker = harness.worker();

    // The worker task has not been polled yet, so close's join is pending. The
    // immediate branch wins and drops the close future; the owned handle remains.
    tokio::select! {
        biased;
        _ = worker.close() => panic!("close completed before it could be cancelled"),
        _ = async {} => {}
    }

    drop(worker);
    let control = harness.engine.worker_control();
    yield_until(|| !control.is_running()).await;
    let mut recovered = SchedulerWorker::start(Arc::clone(&harness.engine)).expect("recover");
    recovered.close().await.expect("close");
}

#[tokio::test(start_paused = true)]
async fn dropped_owner_does_not_retain_engine_payload_or_external_lease() {
    let drops = Arc::new(AtomicUsize::new(0));
    let capacity = Arc::new(CapacityRegistry::new());
    let dispatch = Arc::new(Dispatch::new(Arc::clone(&capacity)));
    let weak_engine;
    {
        let engine = Arc::new(SchedulerEngine::new(
            16,
            StrategyKind::PerFunction,
            Arc::clone(&capacity),
            Box::new(Arc::clone(&dispatch)),
            Arc::new(|| tokio::time::Instant::now().into_std()),
        ));
        dispatch.set_engine(&engine);
        let generation = capacity.register("echo", 1).expect("register");
        let external = capacity
            .try_acquire(&generation, || {})
            .expect("external lease fills capacity");
        let now = tokio::time::Instant::now().into_std();
        let ticket = SchedulingTicket::new(
            TicketId::new("e1", 1).expect("ticket id"),
            generation,
            0,
            now,
            now,
            None,
        )
        .expect("ticket");
        engine
            .enqueue(
                PendingEntry::new(ticket, Arc::new(Payload::new(Arc::clone(&drops)))),
                16,
            )
            .expect("admitted");

        let worker = SchedulerWorker::start(Arc::clone(&engine)).expect("start");
        yield_until(|| engine.observations.pass_count() >= 1).await;
        drop(worker);
        let control = engine.worker_control();
        yield_until(|| !control.is_running()).await;

        weak_engine = Arc::downgrade(&engine);
        drop(external);
        assert_eq!(capacity.in_flight("echo"), 0);
        drop(engine);
    }
    drop(dispatch);
    assert!(weak_engine.upgrade().is_none());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    drop(capacity);
}

#[tokio::test(start_paused = true)]
async fn dropped_owner_does_not_retain_a_submitted_lease() {
    let capacity = Arc::new(CapacityRegistry::new());
    let dispatch = Arc::new(Dispatch::new(Arc::clone(&capacity)));
    let engine = Arc::new(SchedulerEngine::new(
        16,
        StrategyKind::PerFunction,
        Arc::clone(&capacity),
        Box::new(Arc::clone(&dispatch)),
        Arc::new(|| tokio::time::Instant::now().into_std()),
    ));
    dispatch.set_engine(&engine);
    let generation = capacity.register("echo", 2).expect("register");
    let now = tokio::time::Instant::now().into_std();
    engine
        .enqueue(
            PendingEntry::new(
                SchedulingTicket::new(
                    TicketId::new("e1", 1).expect("ticket id"),
                    generation,
                    0,
                    now,
                    now,
                    None,
                )
                .expect("ticket"),
                Arc::new(Payload::new(Arc::new(AtomicUsize::new(0)))),
            ),
            16,
        )
        .expect("admitted");

    let worker = SchedulerWorker::start(Arc::clone(&engine)).expect("start");
    yield_until(|| dispatch.submitted.load(Ordering::SeqCst) == 1).await;
    assert_eq!(capacity.in_flight("echo"), 1);

    let weak_engine = Arc::downgrade(&engine);
    drop(worker);
    yield_until(|| !engine.worker_control().is_running()).await;
    drop(engine);
    assert!(weak_engine.upgrade().is_none());
    assert_eq!(capacity.in_flight("echo"), 1);

    drop(dispatch);
    assert_eq!(capacity.in_flight("echo"), 0);
}
