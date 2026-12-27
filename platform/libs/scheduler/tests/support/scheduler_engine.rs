//! Behavioral tests for the private, test-only scheduler engine admission/pass/lifecycle
//! foundation.
//!
//! Included from `lib.rs` under `#[cfg(test)]`. The engine has no worker thread; these
//! tests drive `pass()` directly, use a controlled monotonic clock, and use a real
//! capacity registry with a recording lifecycle seam. No blind sleeps: the only threads
//! are bounded reentry checks with channel timeouts.

use std::collections::{BTreeMap, HashMap};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::execution_runtime_api::{FunctionGeneration, SchedulingTicket, TicketId};
use crate::pending_work::PendingEntry;
use crate::scheduler_engine::{
    CAPACITY_BLOCKED_AWAIT_MS, EMPTY_QUEUE_AWAIT_MS, EngineDispatch, EngineQueueSnapshot,
    LifecycleError, LifecycleFailure, SchedulerEngine, StrategyKind, SubmitFailure,
};

const STRATEGIES: [StrategyKind; 2] = [StrategyKind::PerFunction, StrategyKind::SharedQueue];

/// A deliberately non-Clone payload whose destruction is observable through `Drop` and
/// `Weak` upgrade failure.
#[derive(Debug)]
struct Payload {
    id: u32,
    drops: Arc<AtomicUsize>,
}

impl Payload {
    fn new(id: u32, drops: Arc<AtomicUsize>) -> Self {
        Self { id, drops }
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    Acquire {
        ticket: TicketId,
        function: String,
    },
    Submit {
        ticket: TicketId,
        function: String,
        payload: u32,
    },
    Expired {
        ticket: TicketId,
        function: String,
        payload: u32,
    },
    Removed {
        ticket: TicketId,
        function: String,
        payload: u32,
    },
    Rejected {
        ticket: TicketId,
        function: String,
        payload: u32,
        error: String,
    },
    LeaseReleased {
        ticket: TicketId,
    },
}

enum AcquireAction {
    Grant,
    Deny,
    Fail(String),
    Panic,
}

enum SubmitAction {
    Accept,
    Reject(String),
    Panic,
}

type AcquireHook = Arc<dyn Fn(&SchedulingTicket) -> AcquireAction + Send + Sync>;
type SubmitHook = Arc<dyn Fn(&SchedulingTicket, Arc<Payload>) -> SubmitAction + Send + Sync>;
type RejectedHook = Arc<dyn Fn(&SchedulingTicket, Arc<Payload>, &LifecycleError) + Send + Sync>;

/// Recording lifecycle seam over the real capacity registry. Hooks are test-controlled;
/// the default acquisition takes a real generation-bound lease.
struct TestDispatch {
    capacity: Arc<CapacityRegistry>,
    engine: Arc<OnceLock<std::sync::Weak<SchedulerEngine<Payload>>>>,
    events: Arc<Mutex<Vec<Event>>>,
    released: Arc<AtomicUsize>,
    held: Arc<Mutex<Vec<DispatchLease>>>,
    acquire_hook: Mutex<Option<AcquireHook>>,
    after_acquire: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    submit_hook: Mutex<Option<SubmitHook>>,
    rejected_hook: Mutex<Option<RejectedHook>>,
    after_removed: OnceLock<fn()>,
}

impl TestDispatch {
    fn new(capacity: Arc<CapacityRegistry>) -> Self {
        Self {
            capacity,
            engine: Arc::new(OnceLock::new()),
            events: Arc::new(Mutex::new(Vec::new())),
            released: Arc::new(AtomicUsize::new(0)),
            held: Arc::new(Mutex::new(Vec::new())),
            acquire_hook: Mutex::new(None),
            after_acquire: Mutex::new(None),
            submit_hook: Mutex::new(None),
            rejected_hook: Mutex::new(None),
            after_removed: OnceLock::new(),
        }
    }

    fn set_engine(&self, engine: &Arc<SchedulerEngine<Payload>>) {
        let _ = self.engine.set(Arc::downgrade(engine));
    }

    fn set_acquire_hook(&self, hook: AcquireHook) {
        *self.acquire_hook.lock().expect("acquire hook lock") = Some(hook);
    }

    fn set_submit_hook(&self, hook: SubmitHook) {
        *self.submit_hook.lock().expect("submit hook lock") = Some(hook);
    }

    fn set_rejected_hook(&self, hook: RejectedHook) {
        *self.rejected_hook.lock().expect("rejected hook lock") = Some(hook);
    }

    fn events(&self) -> Vec<Event> {
        self.events.lock().expect("events lock").clone()
    }

    fn released_count(&self) -> usize {
        self.released.load(Ordering::SeqCst)
    }

    fn take_held_leases(&self) -> Vec<DispatchLease> {
        std::mem::take(&mut *self.held.lock().expect("held lease lock"))
    }

    fn held_lease_count(&self) -> usize {
        self.held.lock().expect("held lease lock").len()
    }
}

impl EngineDispatch<Payload, DispatchLease> for Arc<TestDispatch> {
    fn try_acquire(
        &self,
        ticket: &SchedulingTicket,
    ) -> Result<Option<DispatchLease>, LifecycleError> {
        self.events
            .lock()
            .expect("events lock")
            .push(Event::Acquire {
                ticket: ticket.id.clone(),
                function: ticket.generation.function.clone(),
            });
        let hook = self.acquire_hook.lock().expect("acquire hook lock").clone();
        let action = hook.map_or(AcquireAction::Grant, |hook| hook(ticket));
        match action {
            AcquireAction::Grant => {
                let events = Arc::clone(&self.events);
                let released = Arc::clone(&self.released);
                let engine = Arc::clone(&self.engine);
                let id = ticket.id.clone();
                let lease = self.capacity.try_acquire(&ticket.generation, move || {
                    released.fetch_add(1, Ordering::SeqCst);
                    events
                        .lock()
                        .expect("events lock")
                        .push(Event::LeaseReleased { ticket: id });
                    if let Some(engine) = engine.get().and_then(std::sync::Weak::upgrade) {
                        engine.signal();
                    }
                });
                if lease.is_some() {
                    let after_acquire = self
                        .after_acquire
                        .lock()
                        .expect("after-acquire lock")
                        .take();
                    if let Some(after_acquire) = after_acquire {
                        after_acquire();
                    }
                }
                Ok(lease)
            }
            AcquireAction::Deny => Ok(None),
            AcquireAction::Fail(message) => Err(Box::new(LifecycleFailure(message))),
            AcquireAction::Panic => panic!("injected acquire panic"),
        }
    }

    fn submit(
        &self,
        ticket: &SchedulingTicket,
        task: Arc<Payload>,
        lease: DispatchLease,
    ) -> Result<(), SubmitFailure<Payload>> {
        let hook = self.submit_hook.lock().expect("submit hook lock").clone();
        let action = hook.map_or(SubmitAction::Accept, |hook| hook(ticket, Arc::clone(&task)));
        match action {
            SubmitAction::Accept => {
                self.events
                    .lock()
                    .expect("events lock")
                    .push(Event::Submit {
                        ticket: ticket.id.clone(),
                        function: ticket.generation.function.clone(),
                        payload: task.id,
                    });
                self.held.lock().expect("held lease lock").push(lease);
                Ok(())
            }
            SubmitAction::Reject(message) => Err(SubmitFailure {
                task,
                lease,
                error: Box::new(LifecycleFailure(message)),
            }),
            SubmitAction::Panic => panic!("injected submit panic"),
        }
    }

    fn expired(&self, ticket: &SchedulingTicket, task: Arc<Payload>) {
        self.events
            .lock()
            .expect("events lock")
            .push(Event::Expired {
                ticket: ticket.id.clone(),
                function: ticket.generation.function.clone(),
                payload: task.id,
            });
    }

    fn removed(&self, ticket: &SchedulingTicket, task: Arc<Payload>) {
        self.events
            .lock()
            .expect("events lock")
            .push(Event::Removed {
                ticket: ticket.id.clone(),
                function: ticket.generation.function.clone(),
                payload: task.id,
            });
        if let Some(after_removed) = self.after_removed.get() {
            after_removed();
        }
    }

    fn rejected(&self, ticket: &SchedulingTicket, task: Arc<Payload>, error: &LifecycleError) {
        self.events
            .lock()
            .expect("events lock")
            .push(Event::Rejected {
                ticket: ticket.id.clone(),
                function: ticket.generation.function.clone(),
                payload: task.id,
                error: error.to_string(),
            });
        let hook = self
            .rejected_hook
            .lock()
            .expect("rejected hook lock")
            .clone();
        if let Some(hook) = hook {
            hook(ticket, task, error);
        }
    }
}

/// Controlled monotonic clock. The engine's `now` closure is lock-free so it can be
/// called while the engine gate is held.
struct TestClock {
    base: Instant,
    offset: Arc<AtomicU64>,
}

impl TestClock {
    fn new() -> Self {
        Self {
            base: Instant::now(),
            offset: Arc::new(AtomicU64::new(0)),
        }
    }

    fn now(&self) -> Instant {
        self.base + Duration::from_nanos(self.offset.load(Ordering::SeqCst))
    }

    fn set_offset(&self, offset: Duration) {
        self.offset
            .store(offset.as_nanos() as u64, Ordering::SeqCst);
    }

    fn advance(&self, delta: Duration) {
        self.offset
            .fetch_add(delta.as_nanos() as u64, Ordering::SeqCst);
    }

    fn now_fn(&self) -> Arc<dyn Fn() -> Instant + Send + Sync> {
        let base = self.base;
        let offset = Arc::clone(&self.offset);
        Arc::new(move || base + Duration::from_nanos(offset.load(Ordering::SeqCst)))
    }
}

struct Harness {
    capacity: Arc<CapacityRegistry>,
    clock: TestClock,
    dispatch: Arc<TestDispatch>,
    engine: Arc<SchedulerEngine<Payload>>,
    drops: Arc<AtomicUsize>,
}

impl Harness {
    fn new(strategy: StrategyKind, max_pending: usize) -> Self {
        let capacity = Arc::new(CapacityRegistry::new());
        let clock = TestClock::new();
        let dispatch = Arc::new(TestDispatch::new(Arc::clone(&capacity)));
        let engine = Arc::new(SchedulerEngine::new(
            max_pending,
            strategy,
            Arc::clone(&capacity),
            Box::new(Arc::clone(&dispatch)),
            clock.now_fn(),
        ));
        dispatch.set_engine(&engine);
        Self {
            capacity,
            clock,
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
        not_before: Instant,
        deadline: Option<Instant>,
    ) -> SchedulingTicket {
        SchedulingTicket::new(
            TicketId::new(execution_id, 1).expect("ticket id"),
            generation.clone(),
            sequence,
            self.clock.now(),
            not_before,
            deadline,
        )
        .expect("ticket")
    }

    fn payload(&self, id: u32) -> Arc<Payload> {
        Arc::new(Payload::new(id, Arc::clone(&self.drops)))
    }

    #[allow(clippy::result_large_err)]
    fn enqueue(
        &self,
        ticket: SchedulingTicket,
        payload_id: u32,
    ) -> Result<(), PendingEntry<Arc<Payload>>> {
        self.enqueue_cap(ticket, payload_id, 10_000)
    }

    #[allow(clippy::result_large_err)]
    fn enqueue_cap(
        &self,
        ticket: SchedulingTicket,
        payload_id: u32,
        cap: usize,
    ) -> Result<(), PendingEntry<Arc<Payload>>> {
        self.engine
            .enqueue(PendingEntry::new(ticket, self.payload(payload_id)), cap)
            .map(drop)
    }

    fn pass(&self) -> Result<u64, LifecycleError> {
        self.engine.pass()
    }

    fn events(&self) -> Vec<Event> {
        self.dispatch.events()
    }

    fn submitted_ids(&self) -> Vec<String> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Submit { ticket, .. } => Some(ticket.execution_id),
                _ => None,
            })
            .collect()
    }

    fn removed_ids(&self) -> Vec<String> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Removed { ticket, .. } => Some(ticket.execution_id),
                _ => None,
            })
            .collect()
    }

    fn expired_ids(&self) -> Vec<String> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Expired { ticket, .. } => Some(ticket.execution_id),
                _ => None,
            })
            .collect()
    }

    fn rejected_ids(&self) -> Vec<String> {
        self.events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Rejected { ticket, .. } => Some(ticket.execution_id),
                _ => None,
            })
            .collect()
    }

    fn acquire_calls(&self) -> usize {
        self.events()
            .iter()
            .filter(|event| matches!(event, Event::Acquire { .. }))
            .count()
    }

    fn acquire_calls_for(&self, function: &str) -> usize {
        self.events()
            .iter()
            .filter(|event| match event {
                Event::Acquire { function: name, .. } => name == function,
                _ => false,
            })
            .count()
    }
}

#[test]
fn one_selection_per_pass_for_both_strategies() {
    for strategy in STRATEGIES {
        let harness = Harness::new(strategy, 16);
        let generation = harness.register("echo", 8);
        let now = harness.clock.now();
        harness
            .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
            .expect("e1 admitted");
        harness
            .enqueue(harness.ticket("e2", &generation, 1, now, None), 2)
            .expect("e2 admitted");

        assert_eq!(harness.pass().expect("first pass"), 0);
        assert_eq!(harness.submitted_ids(), vec!["e1"]);
        assert_eq!(harness.engine.snapshot_queues().pending, 1);

        assert_eq!(harness.pass().expect("second pass"), 0);
        assert_eq!(harness.submitted_ids(), vec!["e1", "e2"]);
        assert_eq!(harness.engine.snapshot_queues().pending, 0);
    }
}

#[test]
fn both_strategy_ordering_contracts_are_unchanged() {
    let per_function = Harness::new(StrategyKind::PerFunction, 16);
    let a = per_function.register("a", 8);
    let b = per_function.register("b", 8);
    let now = per_function.clock.now();
    per_function
        .enqueue(per_function.ticket("a1", &a, 0, now, None), 1)
        .expect("a1");
    per_function
        .enqueue(per_function.ticket("a2", &a, 1, now, None), 2)
        .expect("a2");
    per_function
        .enqueue(per_function.ticket("a3", &a, 2, now, None), 3)
        .expect("a3");
    per_function
        .enqueue(per_function.ticket("b1", &b, 3, now, None), 4)
        .expect("b1");
    for _ in 0..4 {
        per_function.pass().expect("per-function pass");
    }
    assert_eq!(per_function.submitted_ids(), vec!["a1", "a2", "b1", "a3"]);

    let shared = Harness::new(StrategyKind::SharedQueue, 16);
    let a = shared.register("a", 8);
    let b = shared.register("b", 8);
    let now = shared.clock.now();
    shared
        .enqueue(shared.ticket("a1", &a, 0, now, None), 1)
        .expect("a1");
    shared
        .enqueue(shared.ticket("a2", &a, 1, now, None), 2)
        .expect("a2");
    shared
        .enqueue(shared.ticket("a3", &a, 2, now, None), 3)
        .expect("a3");
    shared
        .enqueue(shared.ticket("b1", &b, 3, now, None), 4)
        .expect("b1");
    for _ in 0..4 {
        shared.pass().expect("shared pass");
    }
    assert_eq!(shared.submitted_ids(), vec!["a1", "a2", "a3", "b1"]);
}

#[test]
fn delayed_tickets_stay_out_of_the_ready_index_and_promote_when_due() {
    for strategy in STRATEGIES {
        let harness = Harness::new(strategy, 16);
        let generation = harness.register("echo", 8);
        let now = harness.clock.now();
        let due = now + Duration::from_millis(10);
        harness
            .enqueue(harness.ticket("e1", &generation, 0, due, None), 1)
            .expect("future ticket");

        assert_eq!(harness.engine.index_size(), 0);
        assert_eq!(harness.engine.metadata_counts().delayed, 1);
        assert_eq!(harness.engine.snapshot_queues().pending, 1);
        assert_eq!(harness.engine.snapshot_queues().delayed, 1);

        assert_eq!(harness.pass().expect("pass before due"), 10);
        assert!(harness.submitted_ids().is_empty());

        harness.clock.advance(Duration::from_millis(9));
        assert_eq!(harness.pass().expect("pass one millisecond early"), 1);
        assert!(harness.submitted_ids().is_empty());

        harness.clock.advance(Duration::from_millis(1));
        assert_eq!(harness.pass().expect("pass at due"), 0);
        assert_eq!(harness.submitted_ids(), vec!["e1"]);
        assert_eq!(harness.engine.metadata_counts().delayed, 0);
    }
}

#[tokio::test]
async fn repeated_worker_wakes_dispatch_one_eligible_delayed_ticket() {
    async fn wait_for_pass_after(engine: &SchedulerEngine<Payload>, previous: u64) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while engine.observations.pass_count() <= previous {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("worker must complete a pass after the signal");
    }

    let harness = Harness::new(StrategyKind::PerFunction, 2);
    let generation = harness.register("echo", 1);
    let delay = Duration::from_secs(1);
    let due = harness.clock.now() + delay;
    harness
        .enqueue(harness.ticket("delayed", &generation, 0, due, None), 1)
        .unwrap();
    let mut worker =
        crate::scheduler_worker::SchedulerWorker::start(Arc::clone(&harness.engine)).unwrap();
    wait_for_pass_after(&harness.engine, 0).await;
    assert!(harness.events().is_empty());
    assert_eq!(harness.engine.reserved_count_total(), 1);
    assert_eq!(harness.engine.metadata_counts().delayed, 1);

    // Both signals arrive before the current-thread worker can run again.
    let before_due = harness.engine.observations.pass_count();
    harness.clock.advance(delay);
    harness.engine.signal();
    harness.engine.signal();
    wait_for_pass_after(&harness.engine, before_due).await;
    assert_eq!(harness.submitted_ids(), ["delayed"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);

    let leases = harness.dispatch.take_held_leases();
    assert_eq!(leases.len(), 1);
    drop(leases);

    let after_submit = harness.engine.observations.pass_count();
    harness.engine.signal();
    wait_for_pass_after(&harness.engine, after_submit).await;
    worker.close().await.unwrap();
    let events = harness.events();
    assert!(matches!(
        events.as_slice(),
        [
            Event::Acquire { .. },
            Event::Submit { .. },
            Event::LeaseReleased { .. }
        ]
    ));
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.drops.load(Ordering::SeqCst), 1);
    assert_eq!(harness.engine.metadata_counts().delayed, 0);
}

#[test]
fn promotes_at_most_64_delayed_tickets_per_pass() {
    for strategy in STRATEGIES {
        let harness = Harness::new(strategy, 200);
        let generation = harness.register("echo", 200);
        let now = harness.clock.now();
        let due = now + Duration::from_secs(1);
        for index in 0_i64..65 {
            harness
                .enqueue(
                    harness.ticket(&format!("e{index}"), &generation, index, due, None),
                    index as u32,
                )
                .expect("future ticket");
        }
        assert_eq!(harness.engine.metadata_counts().delayed, 65);

        harness.clock.advance(Duration::from_secs(1));
        assert_eq!(harness.pass().expect("first promotion pass"), 0);
        assert_eq!(harness.engine.metadata_counts().delayed, 1);
        assert_eq!(harness.engine.index_size(), 63);
        assert_eq!(harness.submitted_ids().len(), 1);

        for _ in 0..100 {
            harness.pass().expect("drain pass");
        }
        assert_eq!(harness.submitted_ids().len(), 65);
        assert_eq!(harness.engine.metadata_counts().delayed, 0);
        assert_eq!(harness.engine.metadata_counts().index, 0);
        assert_eq!(harness.engine.snapshot_queues().pending, 0);
    }
}

#[test]
fn reaps_at_most_64_deadlines_per_pass() {
    for strategy in STRATEGIES {
        let harness = Harness::new(strategy, 200);
        let generation = harness.register("echo", 200);
        let now = harness.clock.now();
        let due = now + Duration::from_secs(1);
        for index in 0_i64..65 {
            harness
                .enqueue(
                    harness.ticket(&format!("e{index}"), &generation, index, due, Some(due)),
                    index as u32,
                )
                .expect("expiring ticket");
        }

        harness.clock.advance(Duration::from_secs(1));
        assert_eq!(harness.pass().expect("first reap pass"), 0);
        assert_eq!(harness.expired_ids().len(), 64);
        assert_eq!(harness.engine.snapshot_queues().pending, 1);
        assert!(harness.submitted_ids().is_empty());

        assert_eq!(harness.pass().expect("second reap pass"), 0);
        assert_eq!(harness.expired_ids().len(), 65);
        assert_eq!(harness.engine.snapshot_queues().pending, 0);
        assert!(harness.submitted_ids().is_empty());
    }
}

#[test]
fn expiry_at_the_eligibility_boundary_wins() {
    for strategy in STRATEGIES {
        let harness = Harness::new(strategy, 16);
        let generation = harness.register("echo", 8);
        let now = harness.clock.now();
        harness
            .enqueue(harness.ticket("e1", &generation, 0, now, Some(now)), 1)
            .expect("ticket expiring exactly now");

        assert_eq!(harness.pass().expect("pass"), 0);
        assert_eq!(harness.expired_ids(), vec!["e1"]);
        assert!(harness.submitted_ids().is_empty());
        assert_eq!(harness.engine.metadata_counts().deadlines, 0);
    }
}

#[test]
fn global_and_per_function_caps_refuse_with_the_owned_entry() {
    let harness = Harness::new(StrategyKind::PerFunction, 2);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("e1");
    harness
        .enqueue(harness.ticket("e2", &generation, 1, now, None), 2)
        .expect("e2");
    let rejected = harness
        .enqueue_cap(harness.ticket("e3", &generation, 2, now, None), 3, 7)
        .expect_err("global cap must refuse");
    assert_eq!(rejected.payload.id, 3);
    assert_eq!(harness.engine.reserved_count_total(), 2);
    // The latest admission attempt records its cap even when the store is full.
    assert_eq!(harness.engine.queue_cap("echo"), Some(7));

    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let first = harness.register("echo", 8);
    harness
        .enqueue_cap(harness.ticket("a", &first, 0, now, None), 1, 1)
        .expect("first echo ticket");
    let rejected = harness
        .enqueue_cap(harness.ticket("b", &first, 1, now, None), 2, 1)
        .expect_err("per-function cap must refuse");
    assert_eq!(rejected.payload.id, 2);
    assert_eq!(harness.engine.queue_cap("echo"), Some(1));

    // A retired generation's reservation still counts against the name cap.
    harness.capacity.remove("echo");
    let replacement = harness.register("echo", 8);
    assert_ne!(first, replacement);
    let rejected = harness
        .enqueue_cap(harness.ticket("c", &replacement, 2, now, None), 3, 1)
        .expect_err("old generation reservation must count");
    assert_eq!(rejected.payload.id, 3);

    let other = harness.register("other", 8);
    harness
        .enqueue_cap(harness.ticket("d", &other, 3, now, None), 4, 1)
        .expect("other function admitted");
    assert_eq!(harness.engine.queue_cap("other"), Some(1));
}

#[test]
fn stale_generation_and_disposed_engine_refuse_before_cap_metadata() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let old = harness.register("echo", 8);
    harness.capacity.remove("echo");
    let new = harness.register("echo", 8);
    assert_ne!(old, new);
    let now = harness.clock.now();

    let rejected = harness
        .enqueue(harness.ticket("old", &old, 0, now, None), 1)
        .expect_err("retired generation must be refused");
    assert_eq!(rejected.payload.id, 1);
    assert_eq!(harness.engine.queue_cap("echo"), None);
    assert_eq!(harness.engine.reserved_count_total(), 0);

    harness
        .enqueue(harness.ticket("new", &new, 1, now, None), 2)
        .expect("active generation admitted");
    assert_eq!(harness.engine.queue_cap("echo"), Some(10_000));

    harness.engine.dispose();
    let rejected = harness
        .enqueue(harness.ticket("after", &new, 2, now, None), 3)
        .expect_err("disposed engine must refuse admission");
    assert_eq!(rejected.payload.id, 3);
    assert_eq!(harness.engine.queue_cap("echo"), None);
}

#[test]
fn real_registry_lease_blocks_until_signal_and_release_returns_capacity() {
    let harness = Harness::new(StrategyKind::SharedQueue, 16);
    let generation = harness.register("echo", 1);
    let now = harness.clock.now();
    let engine = Arc::clone(&harness.engine);
    let mut external = harness
        .capacity
        .try_acquire(&generation, move || engine.signal())
        .expect("external lease fills the only slot");

    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");

    // The readiness observation is capacity-based, so a full generation is not
    // selected and no acquisition is attempted.
    assert_eq!(
        harness.pass().expect("full-capacity pass"),
        CAPACITY_BLOCKED_AWAIT_MS
    );
    assert_eq!(harness.acquire_calls(), 0);
    assert!(harness.submitted_ids().is_empty());
    assert_eq!(harness.engine.snapshot_queues().pending, 1);
    assert_eq!(
        harness.pass().expect("full-capacity pass again"),
        CAPACITY_BLOCKED_AWAIT_MS
    );
    assert_eq!(harness.acquire_calls(), 0);

    external.release();
    assert_eq!(harness.pass().expect("pass after release"), 0);
    assert_eq!(harness.acquire_calls(), 1);
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.engine.snapshot_queues().pending, 0);
    assert_eq!(harness.capacity.in_flight("echo"), 1);

    let held = harness.dispatch.take_held_leases();
    assert_eq!(held.len(), 1);
    drop(held);
    assert_eq!(harness.capacity.in_flight("echo"), 0);
}

#[test]
fn acquisition_failure_yields_other_runnable_generation_then_falls_back() {
    let harness = Harness::new(StrategyKind::SharedQueue, 16);
    let failing = harness.register("failing", 8);
    let ok = harness.register("ok", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("f1", &failing, 0, now, None), 1)
        .expect("failing ticket");
    harness
        .enqueue(harness.ticket("o1", &ok, 1, now, None), 2)
        .expect("ok ticket");
    harness.dispatch.set_acquire_hook(Arc::new(|ticket| {
        if ticket.generation.function == "failing" {
            AcquireAction::Fail("injected".to_owned())
        } else {
            AcquireAction::Grant
        }
    }));

    let error = harness.pass().expect_err("failing acquisition propagates");
    assert_eq!(error.to_string(), "injected");
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.reserved_count_for("failing"), 1);

    harness.pass().expect("yielded pass");
    assert_eq!(harness.submitted_ids(), vec!["o1"]);

    assert!(harness.pass().is_err());
    assert_eq!(harness.acquire_calls_for("failing"), 2);
    assert_eq!(harness.acquire_calls_for("ok"), 1);
}

#[test]
fn acquisition_failure_with_nothing_else_runnable_is_retried_next_pass() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    harness
        .dispatch
        .set_acquire_hook(Arc::new(|_| AcquireAction::Fail("injected".to_owned())));

    assert!(harness.pass().is_err());
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.reserved_count_total(), 1);

    harness
        .dispatch
        .set_acquire_hook(Arc::new(|_| AcquireAction::Grant));
    harness.pass().expect("fallback pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
}

#[test]
fn panicking_acquisition_aborts_the_claim_and_yields() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    harness
        .dispatch
        .set_acquire_hook(Arc::new(|_| AcquireAction::Panic));

    let result = catch_unwind(AssertUnwindSafe(|| harness.pass()));
    assert!(result.is_err());
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.reserved_count_total(), 1);

    harness
        .dispatch
        .set_acquire_hook(Arc::new(|_| AcquireAction::Grant));
    harness.pass().expect("pass after panic");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
}

#[test]
fn removal_during_lease_acquisition_releases_the_lease_without_submit() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    let engine = Arc::downgrade(&harness.engine);
    harness.dispatch.set_acquire_hook(Arc::new(move |ticket| {
        if let Some(engine) = engine.upgrade() {
            engine.remove(&ticket.id);
        }
        AcquireAction::Grant
    }));

    harness.pass().expect("pass");
    assert_eq!(harness.removed_ids(), vec!["e1"]);
    assert!(harness.submitted_ids().is_empty());
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.metadata_counts().tracked_executions, 0);
}

#[test]
fn remove_all_for_during_acquisition_settles_the_claim_and_clears_the_cap() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue_cap(harness.ticket("e1", &generation, 0, now, None), 1, 5)
        .expect("ticket admitted");
    let engine = Arc::downgrade(&harness.engine);
    harness.dispatch.set_acquire_hook(Arc::new(move |_| {
        if let Some(engine) = engine.upgrade() {
            engine.remove_all_for("echo");
        }
        AcquireAction::Grant
    }));

    harness.pass().expect("pass");
    assert_eq!(harness.removed_ids(), vec!["e1"]);
    assert!(harness.submitted_ids().is_empty());
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.queue_cap("echo"), None);
    assert_eq!(harness.dispatch.released_count(), 1);
}

#[test]
fn submit_failure_releases_the_lease_before_rejection_and_finishes_the_reservation() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    let deadline = now + Duration::from_secs(1);
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, Some(deadline)), 1)
        .expect("ticket admitted");
    let released = Arc::clone(&harness.dispatch.released);
    harness.dispatch.set_submit_hook(Arc::new(|_, _| {
        SubmitAction::Reject("transport gone".to_owned())
    }));
    harness.dispatch.set_rejected_hook(Arc::new(move |_, _, _| {
        assert_eq!(
            released.load(Ordering::SeqCst),
            1,
            "the lease must be released before rejected"
        );
    }));

    harness.pass().expect("pass");
    assert_eq!(harness.rejected_ids(), vec!["e1"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);
    assert_eq!(harness.engine.metadata_counts().index, 0);
    assert_eq!(harness.engine.metadata_counts().deadlines, 0);
    assert_eq!(harness.engine.metadata_counts().tracked_executions, 0);
    assert_eq!(harness.dispatch.released_count(), 1);
    assert!(harness.submitted_ids().is_empty());

    harness.engine.signal();
    harness.pass().expect("pass after a second notification");
    harness.clock.advance(Duration::from_secs(1));
    harness.pass().expect("pass at the old deadline");
    assert!(matches!(
        harness.events().as_slice(),
        [
            Event::Acquire { .. },
            Event::LeaseReleased { .. },
            Event::Rejected { .. }
        ]
    ));
    assert_eq!(harness.drops.load(Ordering::SeqCst), 1);
}

#[test]
fn submit_panic_releases_the_lease_and_finishes_the_reservation() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    harness
        .dispatch
        .set_submit_hook(Arc::new(|_, _| SubmitAction::Panic));

    let result = catch_unwind(AssertUnwindSafe(|| harness.pass()));
    assert!(result.is_err());
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);

    harness
        .dispatch
        .set_submit_hook(Arc::new(|_, _| SubmitAction::Accept));
    harness
        .enqueue(
            harness.ticket("e1", &generation, 1, harness.clock.now(), None),
            2,
        )
        .expect("engine remains usable");
    harness.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
}

#[test]
fn rejection_cleanup_panic_still_finishes_the_reservation() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    harness.dispatch.set_submit_hook(Arc::new(|_, _| {
        SubmitAction::Reject("transport gone".to_owned())
    }));
    harness
        .dispatch
        .set_rejected_hook(Arc::new(|_, _, _| panic!("listener unhappy")));

    let result = catch_unwind(AssertUnwindSafe(|| harness.pass()));
    assert!(result.is_err());
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);
    assert_eq!(harness.engine.metadata_counts().index, 0);
    assert_eq!(harness.engine.metadata_counts().tracked_executions, 0);
}

#[test]
fn terminal_removal_during_submit_finds_the_published_retry_and_leaves_submitting() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("first attempt admitted");
    let engine = Arc::downgrade(&harness.engine);
    let retry_generation = generation.clone();
    let drops = Arc::clone(&harness.drops);
    harness.dispatch.set_submit_hook(Arc::new(move |ticket, _| {
        let Some(engine) = engine.upgrade() else {
            return SubmitAction::Accept;
        };
        let retry = SchedulingTicket::new(
            TicketId::new(ticket.id.execution_id.clone(), 2).expect("retry id"),
            retry_generation.clone(),
            ticket.sequence + 1,
            now,
            now,
            None,
        )
        .expect("retry ticket");
        engine
            .enqueue(
                PendingEntry::new(retry, Arc::new(Payload::new(99, Arc::clone(&drops)))),
                10_000,
            )
            .expect("retry admitted while first submit is in flight");
        engine.remove_execution(&ticket.id.execution_id);
        SubmitAction::Accept
    }));

    harness.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.removed_ids(), vec!["e1"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);
    assert_eq!(harness.engine.snapshot_queues().pending, 0);
    assert_eq!(harness.engine.metadata_counts().tracked_executions, 0);

    let event_count = harness.events().len();
    harness.engine.remove_execution("e1");
    assert_eq!(harness.events().len(), event_count);
}

#[test]
fn terminal_removal_after_submit_still_finds_the_delayed_retry() {
    let harness = Harness::new(StrategyKind::PerFunction, 3);
    let generation = harness.register("echo", 2);
    let now = harness.clock.now();
    let delay = Duration::from_secs(1);
    harness
        .enqueue(harness.ticket("exec", &generation, 0, now, None), 1)
        .unwrap();
    let retry = SchedulingTicket::new(
        TicketId::new("exec", 2).unwrap(),
        generation,
        1,
        now,
        now + delay,
        None,
    )
    .unwrap();
    let engine = Arc::downgrade(&harness.engine);
    let drops = Arc::clone(&harness.drops);
    harness.dispatch.set_submit_hook(Arc::new(move |_, _| {
        let engine = engine.upgrade().unwrap();
        engine
            .enqueue(
                PendingEntry::new(retry.clone(), Arc::new(Payload::new(2, Arc::clone(&drops)))),
                3,
            )
            .unwrap();
        assert!(
            engine
                .enqueue(
                    PendingEntry::new(retry.clone(), Arc::new(Payload::new(3, Arc::clone(&drops)))),
                    3,
                )
                .is_err()
        );
        SubmitAction::Accept
    }));

    harness.pass().expect("original submit completes");
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);
    assert_eq!(harness.engine.reserved_count_total(), 1);
    assert_eq!(harness.engine.metadata_counts().delayed, 1);
    harness.engine.remove_execution("exec");
    harness.clock.advance(delay);
    harness.pass().expect("the cancelled retry is now due");
    assert_eq!(harness.submitted_ids(), ["exec"]);
    assert!(harness.events().iter().any(|event| matches!(
        event, Event::Removed { ticket, payload: 2, .. } if ticket.attempt == 2
    )));
    assert_eq!(harness.removed_ids(), ["exec"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.metadata_counts().tracked_executions, 0);
    assert_eq!(harness.drops.load(Ordering::SeqCst), 3);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn removed_generation_keeps_submitting_reservation_until_its_callback_returns() {
    for strategy in [StrategyKind::PerFunction, StrategyKind::SharedQueue] {
        let harness = Harness::new(strategy, 8);
        let old = harness.register("echo", 1);
        let now = harness.clock.now();
        harness
            .enqueue_cap(harness.ticket("old", &old, 0, now, None), 1, 1)
            .unwrap();
        let engine = Arc::downgrade(&harness.engine);
        let capacity = Arc::clone(&harness.capacity);
        let drops = Arc::clone(&harness.drops);
        harness.dispatch.set_submit_hook(Arc::new(move |ticket, _| {
            let engine = engine.upgrade().unwrap();
            capacity.retire_generation(&ticket.generation);
            engine.remove_inactive_for("echo");
            let replacement = capacity.register("echo", 1).unwrap();
            assert_ne!(replacement, ticket.generation);
            assert_eq!(engine.snapshot_queues().submitting, 1);
            let candidate = SchedulingTicket::new(
                TicketId::new("new", 1).unwrap(),
                replacement,
                1,
                now,
                now,
                None,
            )
            .unwrap();
            assert!(
                engine
                    .enqueue(
                        PendingEntry::new(candidate, Arc::new(Payload::new(2, Arc::clone(&drops)))),
                        1,
                    )
                    .is_err()
            );
            assert_eq!(engine.reserved_count_for("echo"), 1);
            SubmitAction::Accept
        }));

        harness
            .pass()
            .expect("the old submit completes after retirement");
        assert_eq!(harness.submitted_ids(), ["old"]);
        assert!(harness.removed_ids().is_empty());
        assert_eq!(harness.engine.reserved_count_for("echo"), 0);
        let replacement = harness.capacity.active_generation("echo").unwrap();
        assert_ne!(replacement, old);
        harness
            .enqueue_cap(harness.ticket("new", &replacement, 1, now, None), 2, 1)
            .unwrap();
        drop(harness.dispatch.take_held_leases());
        harness.engine.dispose();
        assert_eq!(harness.engine.reserved_count_total(), 0);
    }
}

#[test]
fn remove_refuses_a_submitting_ticket() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    let engine = Arc::downgrade(&harness.engine);
    harness.dispatch.set_submit_hook(Arc::new(move |ticket, _| {
        if let Some(engine) = engine.upgrade() {
            engine.remove(&ticket.id);
        }
        SubmitAction::Accept
    }));

    harness.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert!(harness.removed_ids().is_empty());
    assert_eq!(harness.engine.reserved_count_total(), 0);
}

#[test]
fn remove_all_for_drops_only_that_function_and_clears_its_cap() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let echo = harness.register("echo", 8);
    let mail = harness.register("mail", 8);
    let now = harness.clock.now();
    harness
        .enqueue_cap(harness.ticket("echo-1", &echo, 0, now, None), 1, 5)
        .expect("echo ticket");
    harness
        .enqueue_cap(harness.ticket("mail-1", &mail, 1, now, None), 2, 5)
        .expect("mail ticket");

    harness.engine.remove_all_for("echo");
    assert_eq!(harness.removed_ids(), vec!["echo-1"]);
    assert_eq!(harness.engine.queue_cap("echo"), None);
    assert_eq!(harness.engine.queue_cap("mail"), Some(5));
    harness.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["mail-1"]);
}

#[test]
fn remove_all_for_scan_races_admission_without_losing_or_panicking() {
    let harness = Arc::new(Harness::new(StrategyKind::PerFunction, 50_000));
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    let running = Arc::new(AtomicBool::new(true));
    let admitted = Arc::new(AtomicUsize::new(0));
    let engine = Arc::clone(&harness.engine);
    let stop = Arc::clone(&running);
    let count = Arc::clone(&admitted);
    let ticket_generation = generation.clone();
    let (started_sender, started_receiver) = mpsc::channel();
    let admitter = std::thread::spawn(move || {
        let mut index = 0_u64;
        while stop.load(Ordering::SeqCst) {
            let ticket = SchedulingTicket::new(
                TicketId::new(format!("race-{index}"), 1).expect("race ticket id"),
                ticket_generation.clone(),
                index as i64,
                now,
                now,
                None,
            )
            .expect("race ticket");
            let payload = Arc::new(Payload::new(index as u32, Arc::new(AtomicUsize::new(0))));
            if engine
                .enqueue(PendingEntry::new(ticket, payload), 50_000)
                .is_ok()
            {
                count.fetch_add(1, Ordering::SeqCst);
                let _ = started_sender.send(());
            }
            index += 1;
        }
    });

    started_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("admitter must actually admit before the drain scan");
    for _ in 0..50 {
        harness.engine.remove_all_for("echo");
    }
    running.store(false, Ordering::SeqCst);
    admitter.join().expect("admitter must not panic");
    assert!(admitted.load(Ordering::SeqCst) > 0);
    harness.engine.remove_all_for("echo");
    assert_eq!(harness.engine.reserved_count_total(), 0);
}

#[test]
fn drain_listener_fires_once_at_zero_and_clear_draining_cancels() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    let fired = Arc::new(Mutex::new(Vec::new()));
    let listener_sink = Arc::clone(&fired);
    harness.engine.add_drain_listener(Arc::new(move |name| {
        listener_sink
            .lock()
            .expect("fired lock")
            .push(name.to_owned());
    }));

    let ticket = harness.ticket("e1", &generation, 0, now, None);
    let ticket_id = ticket.id.clone();
    harness
        .dispatch
        .set_acquire_hook(Arc::new(|_| AcquireAction::Deny));
    harness.enqueue(ticket, 1).expect("ticket admitted");

    harness.engine.mark_draining("echo");
    harness.pass().expect("denied pass");
    assert!(fired.lock().expect("fired lock").is_empty());

    harness.engine.remove(&ticket_id);
    harness.pass().expect("drain pass");
    assert_eq!(*fired.lock().expect("fired lock"), vec!["echo"]);

    harness.pass().expect("repeat pass");
    assert_eq!(*fired.lock().expect("fired lock"), vec!["echo"]);

    harness.engine.mark_draining("echo");
    harness.engine.clear_draining("echo");
    harness.pass().expect("cleared pass");
    assert_eq!(*fired.lock().expect("fired lock"), vec!["echo"]);

    // Re-registration: clear_draining cancels the old drain before the replacement settles.
    harness.engine.mark_draining("echo");
    harness.engine.clear_draining("echo");
    harness.capacity.remove("echo");
    let replacement = harness.register("echo", 8);
    let replacement_ticket = harness.ticket("e2", &replacement, 2, now, None);
    let replacement_id = replacement_ticket.id.clone();
    harness
        .enqueue(replacement_ticket, 2)
        .expect("replacement admitted");
    harness.engine.remove(&replacement_id);
    harness.pass().expect("replacement drain pass");
    assert_eq!(*fired.lock().expect("fired lock"), vec!["echo"]);
}

#[test]
fn drain_listener_reentry_runs_outside_the_gate() {
    let harness = Arc::new(Harness::new(StrategyKind::PerFunction, 16));
    harness.register("echo", 8);
    let (sender, receiver) = mpsc::channel();
    let engine = Arc::downgrade(&harness.engine);
    harness.engine.add_drain_listener(Arc::new(move |_| {
        if let Some(engine) = engine.upgrade() {
            engine.signal();
        }
        let _ = sender.send("reentered");
    }));
    harness.engine.mark_draining("echo");

    let pass_harness = Arc::clone(&harness);
    let pass_thread = std::thread::spawn(move || pass_harness.pass());
    let message = receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("drain listener reentry timed out");
    assert_eq!(message, "reentered");
    pass_thread
        .join()
        .expect("pass thread")
        .expect("pass result");
}

#[test]
fn submit_callback_reentry_runs_outside_the_gate() {
    let harness = Arc::new(Harness::new(StrategyKind::PerFunction, 16));
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    let (sender, receiver) = mpsc::channel();
    let engine = Arc::downgrade(&harness.engine);
    harness.dispatch.set_submit_hook(Arc::new(move |ticket, _| {
        if let Some(engine) = engine.upgrade() {
            engine.signal();
            engine.remove(&ticket.id);
        }
        let _ = sender.send("reentered");
        SubmitAction::Accept
    }));

    let pass_harness = Arc::clone(&harness);
    let pass_thread = std::thread::spawn(move || pass_harness.pass());
    let message = receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("submit callback reentry timed out");
    assert_eq!(message, "reentered");
    pass_thread
        .join()
        .expect("pass thread")
        .expect("pass result");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
}

#[test]
fn dispose_refuses_future_admission_and_removes_pending_and_claimed() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("e1");
    harness
        .enqueue(harness.ticket("e2", &generation, 1, now, None), 2)
        .expect("e2");
    let engine = Arc::downgrade(&harness.engine);
    harness.dispatch.set_acquire_hook(Arc::new(move |_| {
        if let Some(engine) = engine.upgrade() {
            engine.dispose();
        }
        AcquireAction::Deny
    }));

    harness.pass().expect("dispose pass");
    assert_eq!(harness.removed_ids(), vec!["e1", "e2"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.metadata_counts().index, 0);
    assert_eq!(harness.engine.queue_cap("echo"), None);

    let rejected = harness
        .enqueue(harness.ticket("e3", &generation, 2, now, None), 3)
        .expect_err("disposed engine must refuse admission");
    assert_eq!(rejected.payload.id, 3);

    harness.engine.dispose();
    assert_eq!(harness.removed_ids(), vec!["e1", "e2"]);
}

#[test]
fn dispose_drains_all_delayed_work_when_removal_callbacks_panic() {
    let harness = Harness::new(StrategyKind::PerFunction, 2);
    let generation = harness.register("echo", 1);
    let now = harness.clock.now();
    let due = now + Duration::from_secs(1);
    let deadline = now + Duration::from_secs(2);
    for (sequence, id, payload) in [(0, "e1", 1), (1, "e2", 2)] {
        let ticket = harness.ticket(id, &generation, sequence, due, Some(deadline));
        harness.enqueue(ticket, payload).expect("delayed admission");
    }
    assert_eq!(harness.engine.reserved_count_total(), 2);
    assert_eq!(harness.engine.metadata_counts().delayed, 2);
    assert_eq!(harness.drops.load(Ordering::SeqCst), 0);
    harness
        .dispatch
        .after_removed
        .set(|| panic!("removal callback failed"))
        .unwrap();

    let panic = catch_unwind(AssertUnwindSafe(|| harness.engine.dispose())).unwrap_err();
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"removal callback failed")
    );
    assert!(harness.engine.is_disposed());
    let mut removed = harness.removed_ids();
    removed.sort();
    assert_eq!(removed, ["e1", "e2"]);
    assert!(harness.submitted_ids().is_empty());
    assert_eq!(harness.drops.load(Ordering::SeqCst), 2);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    let metadata = harness.engine.metadata_counts();
    assert_eq!(metadata.delayed, 0);
    assert_eq!(metadata.deadlines, 0);
    assert_eq!(metadata.tracked_executions, 0);

    harness.engine.dispose();
    assert_eq!(harness.removed_ids().len(), 2);
    assert_eq!(harness.drops.load(Ordering::SeqCst), 2);
    assert!(
        harness
            .enqueue(harness.ticket("late", &generation, 2, due, None), 3)
            .is_err()
    );
}

#[test]
fn dispose_leaves_a_submitting_ticket_to_the_lifecycle() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("e1");
    harness
        .enqueue(harness.ticket("e2", &generation, 1, now, None), 2)
        .expect("e2");
    let engine = Arc::downgrade(&harness.engine);
    harness.dispatch.set_submit_hook(Arc::new(move |_, _| {
        if let Some(engine) = engine.upgrade() {
            engine.dispose();
        }
        SubmitAction::Accept
    }));

    harness.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.removed_ids(), vec!["e2"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);
}

#[test]
fn snapshots_and_reservations_are_exact_during_claim_and_submit() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    let due = now + Duration::from_secs(1);
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("e1");
    harness
        .enqueue(harness.ticket("e2", &generation, 1, due, None), 2)
        .expect("e2");

    let claim_snapshot: Arc<Mutex<Option<EngineQueueSnapshot>>> = Arc::new(Mutex::new(None));
    let claim_sink = Arc::clone(&claim_snapshot);
    let engine = Arc::downgrade(&harness.engine);
    harness.dispatch.set_acquire_hook(Arc::new(move |_| {
        let Some(engine) = engine.upgrade() else {
            return AcquireAction::Grant;
        };
        let snapshot = engine.snapshot_queues();
        assert_eq!(snapshot.pending, 1);
        assert_eq!(snapshot.claimed, 1);
        assert_eq!(snapshot.delayed, 1);
        assert_eq!(snapshot.per_generation.values().sum::<usize>(), 1);
        assert_eq!(engine.reserved_count_for("echo"), 2);
        *claim_sink.lock().expect("claim snapshot lock") = Some(snapshot);
        AcquireAction::Grant
    }));

    let submit_snapshot: Arc<Mutex<Option<EngineQueueSnapshot>>> = Arc::new(Mutex::new(None));
    let submit_sink = Arc::clone(&submit_snapshot);
    let engine = Arc::downgrade(&harness.engine);
    harness.dispatch.set_submit_hook(Arc::new(move |_, _| {
        let Some(engine) = engine.upgrade() else {
            return SubmitAction::Accept;
        };
        let snapshot = engine.snapshot_queues();
        assert_eq!(snapshot.pending, 1);
        assert_eq!(snapshot.claimed, 0);
        assert_eq!(snapshot.submitting, 1);
        assert_eq!(snapshot.delayed, 1);
        assert_eq!(engine.reserved_count_for("echo"), 2);
        *submit_sink.lock().expect("submit snapshot lock") = Some(snapshot);
        SubmitAction::Accept
    }));

    harness.pass().expect("pass");
    assert_eq!(
        claim_snapshot
            .lock()
            .expect("claim snapshot lock")
            .clone()
            .expect("claim snapshot"),
        EngineQueueSnapshot {
            pending: 1,
            claimed: 1,
            submitting: 0,
            delayed: 1,
            per_generation: HashMap::from([(generation.clone(), 1)]),
        }
    );
    assert_eq!(
        submit_snapshot
            .lock()
            .expect("submit snapshot lock")
            .clone()
            .expect("submit snapshot"),
        EngineQueueSnapshot {
            pending: 1,
            claimed: 0,
            submitting: 1,
            delayed: 1,
            per_generation: HashMap::from([(generation.clone(), 1)]),
        }
    );
    assert_eq!(harness.engine.reserved_count_for("echo"), 1);
}

#[test]
fn reservation_survives_claim_and_submitting_for_the_global_cap() {
    let harness = Harness::new(StrategyKind::PerFunction, 1);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    let engine = Arc::downgrade(&harness.engine);
    let other_generation = generation.clone();
    let drops = Arc::clone(&harness.drops);
    harness.dispatch.set_submit_hook(Arc::new(move |_, _| {
        let Some(engine) = engine.upgrade() else {
            return SubmitAction::Accept;
        };
        let other = SchedulingTicket::new(
            TicketId::new("e2", 1).expect("other ticket id"),
            other_generation.clone(),
            1,
            now,
            now,
            None,
        )
        .expect("other ticket");
        let rejected = engine.enqueue(
            PendingEntry::new(other, Arc::new(Payload::new(2, Arc::clone(&drops)))),
            10_000,
        );
        assert!(
            rejected.is_err(),
            "submitting reservation must still bound the store"
        );
        SubmitAction::Accept
    }));

    harness.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
}

#[test]
fn overlapping_submit_callbacks_keep_both_reservations_until_each_settles() {
    let harness = Harness::new(StrategyKind::PerFunction, 2);
    let generation = harness.register("echo", 2);
    let now = harness.clock.now();
    for (sequence, id, payload) in [(0, "outer", 1), (1, "inner", 2)] {
        let ticket = harness.ticket(id, &generation, sequence, now, None);
        harness.enqueue_cap(ticket, payload, 2).unwrap();
    }
    let engine = Arc::downgrade(&harness.engine);
    let third = harness.ticket("next", &generation, 2, now, None);
    let drops = Arc::clone(&harness.drops);
    harness.dispatch.set_submit_hook(Arc::new(move |ticket, _| {
        let engine = engine.upgrade().expect("engine lives through both submits");
        if ticket.id.execution_id == "outer" {
            assert_eq!(engine.snapshot_queues().submitting, 1);
            assert_eq!(engine.reserved_count_total(), 2);
            engine
                .pass()
                .expect("nested pass completes the other ticket");
            assert_eq!(engine.snapshot_queues().submitting, 1);
            assert_eq!(engine.reserved_count_total(), 1);
        } else {
            assert_eq!(ticket.id.execution_id, "inner");
            assert_eq!(engine.snapshot_queues().submitting, 2);
            assert_eq!(engine.reserved_count_for("echo"), 2);
            let payload = Arc::new(Payload::new(3, Arc::clone(&drops)));
            let refused = engine
                .enqueue(PendingEntry::new(third.clone(), payload), 2)
                .expect_err("neither in-progress submit may free a reservation");
            assert_eq!(refused.ticket.id, third.id);
        }
        SubmitAction::Reject("injected submission refusal".into())
    }));

    harness.pass().expect("outer pass");
    assert_eq!(harness.rejected_ids(), ["inner", "outer"]);
    assert!(harness.submitted_ids().is_empty());
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.capacity.in_flight("echo"), 0);
    assert_eq!(harness.drops.load(Ordering::SeqCst), 3);
    let next = harness.ticket("next", &generation, 2, now, None);
    harness
        .enqueue_cap(next, 3, 2)
        .expect("a new admission has room");
    harness.engine.dispose();
    assert_eq!(harness.drops.load(Ordering::SeqCst), 4);
}

#[test]
fn lowering_capacity_after_acquire_keeps_the_lease_and_blocks_later_work() {
    let harness = Harness::new(StrategyKind::PerFunction, 2);
    let generation = harness.register("echo", 1);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("first", &generation, 0, now, None), 1)
        .unwrap();
    let capacity = Arc::clone(&harness.capacity);
    *harness.dispatch.after_acquire.lock().unwrap() = Some(Box::new(move || {
        assert_eq!(capacity.in_flight("echo"), 1);
        capacity.set_effective_concurrency("echo", 0);
    }));

    harness.pass().expect("the already acquired lease survives");
    assert_eq!(harness.submitted_ids(), ["first"]);
    assert_eq!(harness.capacity.effective_concurrency("echo"), 0);
    assert_eq!(harness.capacity.in_flight("echo"), 1);
    harness
        .enqueue(harness.ticket("second", &generation, 1, now, None), 2)
        .unwrap();
    harness.pass().expect("a new lease is blocked");
    assert_eq!(harness.submitted_ids(), ["first"]);
    assert_eq!(harness.engine.reserved_count_total(), 1);

    drop(harness.dispatch.take_held_leases());
    assert_eq!(harness.capacity.in_flight("echo"), 0);
    harness
        .pass()
        .expect("release alone does not reopen capacity");
    assert_eq!(harness.submitted_ids(), ["first"]);
    assert_eq!(harness.engine.reserved_count_total(), 1);

    harness.capacity.set_effective_concurrency("echo", 1);
    harness.engine.signal();
    harness.pass().expect("raising capacity reopens the queue");
    assert_eq!(harness.submitted_ids(), ["first", "second"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    drop(harness.dispatch.take_held_leases());
    assert_eq!(harness.capacity.in_flight("echo"), 0);
    assert_eq!(harness.dispatch.released_count(), 2);
}

#[test]
fn successful_submit_retains_its_lease_beyond_reservation_release() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 2);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");

    harness.pass().expect("pass");
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.dispatch.released_count(), 0);
    assert_eq!(harness.dispatch.held_lease_count(), 1);
    assert_eq!(harness.capacity.in_flight("echo"), 1);

    let held = harness.dispatch.take_held_leases();
    assert_eq!(held.len(), 1);
    drop(held);
    assert_eq!(harness.capacity.in_flight("echo"), 0);
    assert_eq!(harness.dispatch.released_count(), 1);
}

#[test]
fn idle_budget_uses_safety_bounds_and_rounds_up_sub_millisecond_events() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    assert_eq!(harness.engine.idle_budget_ms(), EMPTY_QUEUE_AWAIT_MS);

    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("ready", &generation, 0, now, None), 1)
        .expect("ready ticket");
    assert_eq!(harness.engine.idle_budget_ms(), CAPACITY_BLOCKED_AWAIT_MS);

    let ready = TicketId::new("ready", 1).unwrap();
    harness.engine.remove(&ready);
    let far = now + Duration::from_secs(365 * 24 * 3600);
    harness
        .enqueue(harness.ticket("far", &generation, 1, far, None), 2)
        .expect("far ticket");
    assert_eq!(harness.engine.metadata_counts().delayed, 1);
    assert_eq!(harness.engine.idle_budget_ms(), CAPACITY_BLOCKED_AWAIT_MS);

    let deadline = now + Duration::from_millis(20);
    harness
        .enqueue(
            harness.ticket("deadline", &generation, 2, far, Some(deadline)),
            3,
        )
        .expect("deadline ticket");
    assert_eq!(harness.engine.idle_budget_ms(), 20);

    let sub_millisecond = now + Duration::from_nanos(1);
    harness
        .enqueue(
            harness.ticket("sub", &generation, 3, sub_millisecond, None),
            4,
        )
        .expect("sub-millisecond ticket");
    assert_eq!(harness.engine.idle_budget_ms(), 1);

    harness.clock.advance(Duration::from_nanos(1));
    assert_eq!(harness.engine.idle_budget_ms(), 0);
}

#[test]
fn backward_clock_during_acquisition_returns_the_ticket_to_the_delayed_set() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    harness.clock.set_offset(Duration::from_secs(1000));
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    let offset = Arc::clone(&harness.clock.offset);
    harness.dispatch.set_acquire_hook(Arc::new(move |_| {
        offset.store(Duration::from_secs(900).as_nanos() as u64, Ordering::SeqCst);
        AcquireAction::Grant
    }));

    assert_eq!(harness.pass().expect("backward-clock pass"), 0);
    assert!(harness.submitted_ids().is_empty());
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);
    assert_eq!(harness.engine.metadata_counts().index, 0);
    assert_eq!(harness.engine.metadata_counts().delayed, 1);

    // The rewind hook only applies to the acquisition that must be rejected; restore a
    // normal grant before retrying the now-eligible ticket.
    harness
        .dispatch
        .set_acquire_hook(Arc::new(|_| AcquireAction::Grant));
    harness.clock.set_offset(Duration::from_secs(1000));
    assert_eq!(harness.pass().expect("restored-clock pass"), 0);
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
}

#[test]
fn removed_far_future_work_leaves_no_index_or_payload_retention() {
    let harness = Harness::new(StrategyKind::PerFunction, 64);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    let far = now + Duration::from_secs(86_400);
    let mut weak = Vec::new();
    for index in 0_i64..100 {
        let ticket = harness.ticket(&format!("e{index}"), &generation, index, far, None);
        let ticket_id = ticket.id.clone();
        let payload = harness.payload(index as u32);
        weak.push(Arc::downgrade(&payload));
        harness
            .engine
            .enqueue(PendingEntry::new(ticket, payload), 10_000)
            .expect("ticket admitted");
        harness.engine.remove(&ticket_id);
        assert_eq!(harness.engine.metadata_counts().index, 0);
        assert_eq!(harness.engine.metadata_counts().delayed, 0);
        assert_eq!(harness.engine.metadata_counts().deadlines, 0);
        assert_eq!(harness.engine.metadata_counts().tracked_executions, 0);
        assert_eq!(harness.engine.snapshot_queues().pending, 0);
    }
    assert_eq!(harness.drops.load(Ordering::SeqCst), 100);
    assert!(weak.iter().all(|weak| weak.upgrade().is_none()));
}

#[test]
fn each_settlement_removes_the_terminal_lookup_and_cannot_release_twice() {
    for path in [
        "ticket",
        "function",
        "execution",
        "expiry",
        "submit",
        "dispose",
    ] {
        let harness = Harness::new(StrategyKind::PerFunction, 1);
        let generation = harness.register("echo", 1);
        let now = harness.clock.now();
        let due = now + Duration::from_secs(1);
        let ticket = harness.ticket(
            "finished",
            &generation,
            0,
            if path == "submit" { now } else { due },
            Some(due),
        );
        harness.enqueue(ticket.clone(), 1).expect("admitted");
        assert_eq!(harness.engine.metadata_counts().tracked_executions, 1);
        assert_eq!(harness.engine.reserved_count_total(), 1);

        let settle = || match path {
            "ticket" => {
                harness.engine.remove(&ticket.id);
            }
            "function" => harness.engine.remove_all_for("echo"),
            "execution" => harness.engine.remove_execution("finished"),
            "expiry" => {
                harness.clock.set_offset(Duration::from_secs(1));
                harness.pass().expect("expiry pass");
            }
            "submit" => {
                harness.pass().expect("submit pass");
            }
            "dispose" => harness.engine.dispose(),
            _ => unreachable!(),
        };
        settle();
        assert_eq!(harness.engine.reserved_count_total(), 0, "{path}");
        assert_eq!(
            harness.engine.metadata_counts(),
            Default::default(),
            "{path}"
        );
        assert_eq!(harness.drops.load(Ordering::SeqCst), 1, "{path}");
        let events = harness.events();
        settle();
        harness.engine.remove_execution("finished");
        assert_eq!(harness.events(), events, "{path}");
        drop(harness.dispatch.take_held_leases());
    }
}

#[test]
fn settling_a_ticket_without_a_deadline_preserves_the_next_deadline() {
    let harness = Harness::new(StrategyKind::PerFunction, 4);
    let ready = harness.register("ready", 2);
    let blocked = harness.register("blocked", 1);
    harness.capacity.set_effective_concurrency("blocked", 0);
    let now = harness.clock.now();
    let wait = Duration::from_secs(1);
    let deadline = now + wait;
    for (id, generation, sequence, queue_deadline) in [
        ("due", &blocked, 0, Some(deadline)),
        ("submit", &ready, 1, None),
        ("remove", &ready, 2, None),
    ] {
        harness
            .enqueue(
                harness.ticket(id, generation, sequence, now, queue_deadline),
                sequence as u32,
            )
            .unwrap();
    }

    harness.pass().expect("submit without a deadline");
    assert_eq!(harness.submitted_ids(), vec!["submit"]);
    assert_eq!(harness.engine.metadata_counts().deadlines, 1);
    harness.engine.remove(&TicketId::new("remove", 1).unwrap());
    assert_eq!(harness.removed_ids(), vec!["remove"]);
    assert_eq!(harness.engine.metadata_counts().deadlines, 1);
    assert_eq!(harness.engine.reserved_count_total(), 1);

    harness.clock.advance(wait);
    harness.pass().expect("expiry remains registered");
    assert_eq!(harness.expired_ids(), vec!["due"]);
    assert_eq!(harness.engine.metadata_counts(), Default::default());
    assert_eq!(harness.engine.reserved_count_total(), 0);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn pending_snapshot_preserves_stable_equal_sequence_order() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("z", &generation, 5, now, None), 1)
        .expect("z");
    harness
        .enqueue(harness.ticket("a", &generation, 5, now, None), 2)
        .expect("a");

    let ids: Vec<String> = harness
        .engine
        .pending_ticket_ids()
        .into_iter()
        .map(|ticket| ticket.execution_id)
        .collect();
    assert_eq!(ids, vec!["z", "a"]);
}

#[test]
fn conformance_no_loss_denied_then_granted_for_both_strategies() {
    for strategy in STRATEGIES {
        const COUNT: usize = 70;
        let harness = Harness::new(strategy, COUNT);
        let generation = harness.register("echo", COUNT as i32);
        let now = harness.clock.now();
        let admitted: Vec<_> = (0..COUNT).map(|index| format!("e{index}")).collect();
        for (index, id) in admitted.iter().enumerate() {
            harness
                .enqueue(
                    harness.ticket(id, &generation, index as i64, now, None),
                    index as u32,
                )
                .expect("ticket admitted");
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let call_count = Arc::clone(&calls);
        harness.dispatch.set_acquire_hook(Arc::new(move |_| {
            if call_count.fetch_add(1, Ordering::SeqCst) == 0 {
                AcquireAction::Deny
            } else {
                AcquireAction::Grant
            }
        }));

        harness.pass().expect("denied pass");
        assert!(harness.submitted_ids().is_empty());
        assert_eq!(harness.engine.snapshot_queues().pending, COUNT);

        harness.engine.signal();
        for _ in &admitted {
            harness.pass().expect("granted pass");
        }
        assert_eq!(harness.submitted_ids(), admitted);
        assert_eq!(harness.engine.snapshot_queues().pending, 0);
        assert_eq!(harness.engine.reserved_count_total(), 0);
        drop(harness.dispatch.take_held_leases());
    }
}

#[test]
fn concurrent_admissions_share_the_last_slot_under_both_policies() {
    for strategy in STRATEGIES {
        let harness = Harness::new(strategy, 16);
        let generation = harness.register("echo", 2);
        let now = harness.clock.now();
        let start = std::sync::Barrier::new(2);
        let accepted: Vec<_> = std::thread::scope(|scope| {
            let workers: Vec<_> = ["first", "second"]
                .into_iter()
                .enumerate()
                .map(|(index, id)| {
                    let ticket = harness.ticket(id, &generation, index as i64, now, None);
                    let harness = &harness;
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        harness
                            .enqueue_cap(ticket, index as u32, 1)
                            .ok()
                            .map(|()| id)
                    })
                })
                .collect();
            workers
                .into_iter()
                .filter_map(|worker| worker.join().unwrap())
                .collect()
        });
        assert_eq!(accepted.len(), 1);
        assert_eq!(harness.engine.reserved_count_for("echo"), 1);
        harness.pass().expect("dispatch the admitted ticket");
        assert_eq!(harness.submitted_ids(), accepted);
        assert_eq!(harness.engine.reserved_count_total(), 0);
        drop(harness.dispatch.take_held_leases());
    }
}

#[test]
fn seeded_scheduler_operations_preserve_work_and_release_each_ticket_once() {
    const CAP: usize = 64;
    let harness = Harness::new(StrategyKind::PerFunction, CAP);
    let generations = [harness.register("echo", 1), harness.register("other", 1)];
    let mut enabled = [true, true];
    let mut active = StrategyKind::PerFunction;
    let mut model = BTreeMap::<String, (SchedulingTicket, usize)>::new();
    let mut seed = 208_u64;
    let mut seen = 0;
    let mut admitted = 0;
    let mut totals = [0; 3];

    for step in 0..10_000 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let now = harness.clock.now();
        let index = ((seed >> 8) % 2) as usize;
        let mut expected = [0; 3];
        let mut removal = None;
        match seed % 7 {
            0 | 1 => {
                let id = format!("model-{step}");
                let not_before = now + Duration::from_secs((seed >> 12) % 4);
                let deadline = (seed >> 24)
                    .is_multiple_of(3)
                    .then(|| now + Duration::from_secs((seed >> 32) % 6));
                let ticket = harness.ticket(&id, &generations[index], step, not_before, deadline);
                let accepted = model.len() < CAP;
                assert_eq!(
                    harness.enqueue(ticket.clone(), step as u32).is_ok(),
                    accepted,
                    "admission at step {step}"
                );
                if accepted {
                    model.insert(id, (ticket, index));
                    admitted += 1;
                }
            }
            2 => {
                if index == 0 && !model.is_empty() {
                    let chosen = (seed >> 16) as usize % model.len();
                    let (id, (ticket, _)) = model.iter().nth(chosen).unwrap();
                    removal = Some(id.clone());
                    expected[2] = 1;
                    harness.engine.remove(&ticket.id);
                    harness.engine.remove(&ticket.id);
                } else {
                    harness.engine.remove(&TicketId::new("unknown", 1).unwrap());
                }
            }
            3 => {
                for (ticket, function) in model.values() {
                    if ticket
                        .queue_deadline
                        .is_some_and(|deadline| deadline <= now)
                    {
                        expected[1] += 1;
                    } else if enabled[*function] && ticket.not_before <= now {
                        expected[0] = 1;
                    }
                }
                harness.pass().expect("manual scheduler pass");
            }
            4 => harness
                .clock
                .advance(Duration::from_secs(1 + (seed >> 16) % 5)),
            5 => {
                let strategy = STRATEGIES[index];
                harness.engine.switch_to(strategy).expect("bounded switch");
                active = strategy;
            }
            6 => {
                enabled[index] = !enabled[index];
                harness.capacity.set_effective_concurrency(
                    &generations[index].function,
                    i32::from(enabled[index]),
                );
                harness.engine.signal();
            }
            _ => unreachable!(),
        }

        let mut observed = [0; 3];
        {
            let events = harness.dispatch.events.lock().unwrap();
            for event in &events[seen..] {
                let (ticket, kind) = match event {
                    Event::Submit { ticket, .. } => (ticket, 0),
                    Event::Expired { ticket, .. } => (ticket, 1),
                    Event::Removed { ticket, .. } => (ticket, 2),
                    Event::Acquire { .. } | Event::LeaseReleased { .. } => continue,
                    Event::Rejected { .. } => panic!("unexpected rejection at step {step}"),
                };
                let (pending, function) = model
                    .remove(&ticket.execution_id)
                    .unwrap_or_else(|| panic!("unexpected or duplicate {ticket:?} at step {step}"));
                assert_eq!(*ticket, pending.id);
                let expired = pending
                    .queue_deadline
                    .is_some_and(|deadline| deadline <= now);
                match kind {
                    0 => assert!(enabled[function] && !expired && pending.not_before <= now),
                    1 => assert!(expired),
                    2 => assert_eq!(removal.as_ref(), Some(&ticket.execution_id)),
                    _ => unreachable!(),
                }
                observed[kind] += 1;
                totals[kind] += 1;
            }
            seen = events.len();
        }
        assert_eq!(observed, expected, "events at step {step}");
        assert_eq!(harness.dispatch.held_lease_count(), expected[0]);
        drop(harness.dispatch.take_held_leases());
        assert_eq!(harness.engine.active_strategy(), active);
        assert_eq!(
            harness.engine.reserved_count_total(),
            model.len(),
            "step {step}"
        );
        for (index, generation) in generations.iter().enumerate() {
            let reserved = model
                .values()
                .filter(|(_, function)| *function == index)
                .count();
            assert_eq!(
                harness.engine.reserved_count_for(&generation.function),
                reserved
            );
            assert_eq!(harness.capacity.in_flight(&generation.function), 0);
        }
        let snapshot = harness.engine.snapshot_queues();
        assert_eq!(
            (snapshot.pending, snapshot.claimed, snapshot.submitting),
            (model.len(), 0, 0)
        );
        assert_eq!(
            harness.engine.metadata_counts().tracked_executions,
            model.len()
        );
        assert_eq!(admitted, model.len() + totals.iter().sum::<usize>());
    }

    assert!(totals.into_iter().all(|count| count > 0));
    harness.engine.dispose();
    assert_eq!(harness.engine.metadata_counts(), Default::default());
    assert_eq!(harness.engine.reserved_count_total(), 0);
}

#[test]
fn duplicate_admission_returns_the_new_entry_and_preserves_the_existing_payload() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    let ticket = harness.ticket("e1", &generation, 0, now, None);
    harness.enqueue(ticket.clone(), 1).expect("first admission");
    let rejected = harness
        .enqueue(ticket, 2)
        .expect_err("duplicate admission refused");
    assert_eq!(rejected.payload.id, 2);
    assert_eq!(harness.engine.reserved_count_total(), 1);

    harness.pass().expect("pass");
    let submitted_payload = harness.events().into_iter().find_map(|event| match event {
        Event::Submit { payload, .. } => Some(payload),
        _ => None,
    });
    assert_eq!(submitted_payload, Some(1));
}

#[test]
fn a_denied_generation_is_skipped_by_further_passes_until_signalled() {
    let harness = Harness::new(StrategyKind::SharedQueue, 16);
    let generation = harness.register("echo", 8);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    let calls = Arc::new(AtomicUsize::new(0));
    let call_count = Arc::clone(&calls);
    harness.dispatch.set_acquire_hook(Arc::new(move |_| {
        if call_count.fetch_add(1, Ordering::SeqCst) == 0 {
            AcquireAction::Deny
        } else {
            AcquireAction::Grant
        }
    }));

    assert_eq!(harness.pass().expect("denied pass"), 0);
    assert_eq!(harness.acquire_calls(), 1);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);

    // The generation is blocked: a further pass scans but does not attempt acquisition.
    assert_eq!(
        harness.pass().expect("blocked pass"),
        CAPACITY_BLOCKED_AWAIT_MS
    );
    assert_eq!(harness.acquire_calls(), 1);

    harness.engine.signal();
    assert_eq!(harness.pass().expect("signalled pass"), 0);
    assert_eq!(harness.acquire_calls(), 2);
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
}

#[test]
fn capacity_listener_and_engine_gate_do_not_invert_lock_order() {
    let harness = Arc::new(Harness::new(StrategyKind::PerFunction, 16));
    let generation = harness.register("echo", 2);
    let now = harness.clock.now();
    harness
        .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
        .expect("ticket admitted");
    let engine = Arc::downgrade(&harness.engine);
    harness.capacity.add_capacity_listener(move |_| {
        if let Some(engine) = engine.upgrade() {
            engine.signal();
        }
    });

    let (mutator_done_sender, mutator_done_receiver) = mpsc::channel();
    let capacity = Arc::clone(&harness.capacity);
    let mutator = std::thread::spawn(move || {
        for _ in 0..200 {
            capacity.set_effective_concurrency("echo", 0);
            capacity.set_effective_concurrency("echo", 1);
        }
        let _ = mutator_done_sender.send(());
    });

    let (pass_done_sender, pass_done_receiver) = mpsc::channel();
    let pass_engine = Arc::clone(&harness.engine);
    let passer = std::thread::spawn(move || {
        for _ in 0..200 {
            let _ = pass_engine.pass();
        }
        let _ = pass_done_sender.send(());
    });

    mutator_done_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("capacity mutator deadlocked against the engine gate");
    pass_done_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("engine pass deadlocked against the capacity registry");
    mutator.join().expect("mutator");
    passer.join().expect("passer");
}

#[test]
fn fixture_hooks_do_not_keep_the_engine_alive() {
    let weak_engine;
    {
        let harness = Harness::new(StrategyKind::PerFunction, 16);
        let generation = harness.register("echo", 8);
        let now = harness.clock.now();
        harness
            .enqueue(harness.ticket("e1", &generation, 0, now, None), 1)
            .expect("ticket admitted");
        let engine = Arc::downgrade(&harness.engine);
        harness.dispatch.set_submit_hook(Arc::new(move |ticket, _| {
            if let Some(engine) = engine.upgrade() {
                engine.remove(&ticket.id);
            }
            SubmitAction::Accept
        }));
        harness.pass().expect("pass");
        weak_engine = Arc::downgrade(&harness.engine);
        assert!(weak_engine.upgrade().is_some());
    }
    assert!(
        weak_engine.upgrade().is_none(),
        "a test hook must not keep the engine alive"
    );
}

#[test]
fn admission_contention_is_not_queue_residence() {
    // Hold the producer between reading the eligibility time and acquiring
    // the gate. Advance the test clock while admission is still outstanding.
    let harness = Harness::new(StrategyKind::SharedQueue, 8);
    let generation = harness.register("contended", 1);
    let before = harness.clock.now();
    let ticket = harness.ticket("delayed", &generation, 1, before, None);
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let producer = Arc::clone(&barrier);
    let reads = AtomicUsize::new(0);
    let now = harness.clock.now_fn();
    let engine = SchedulerEngine::new(
        8,
        StrategyKind::SharedQueue,
        Arc::clone(&harness.capacity),
        Box::new(Arc::clone(&harness.dispatch)),
        Arc::new(move || {
            let time = now();
            if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                producer.wait();
                producer.wait();
            }
            time
        }),
    );
    let entry = PendingEntry::new(ticket, harness.payload(1));
    std::thread::scope(|scope| {
        let handle = scope.spawn(|| engine.enqueue_observed(entry, 1).ok().unwrap());
        barrier.wait();
        harness.clock.advance(Duration::from_secs(2));
        barrier.wait();
        let (ticket, accepted_at) = handle.join().unwrap();
        assert_eq!(ticket.enqueued_at, before);
        assert_eq!(accepted_at, harness.clock.now());
    });
}
