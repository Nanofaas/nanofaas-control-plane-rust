//! Focused tests for private, test-only hot scheduler switching (M3 Task 3a4).
//!
//! Included from `lib.rs` under `#[cfg(test)]`. The tests use the real engine gate,
//! the real pending store, real capacity generations/leases and the accepted indexes.
//! Switch timing is driven by the engine's injected clock; worker stress uses Tokio
//! paused time and bounded yields. No sleeps, HTTP, runtime configuration or remote
//! execution is involved.

use std::collections::HashSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak, mpsc};
use std::time::{Duration, Instant};

use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::execution_runtime_api::{FunctionGeneration, SchedulingTicket, TicketId};
use crate::pending_work::PendingEntry;
use crate::scheduler_engine::{
    EngineDispatch, LifecycleError, LifecycleFailure, SchedulerEngine, StrategyKind, SubmitFailure,
    SwitchError, SwitchObserver, SwitchOutcome,
};
use crate::scheduler_worker::{SchedulerWorker, WorkerError};

fn opposite(strategy: StrategyKind) -> StrategyKind {
    match strategy {
        StrategyKind::PerFunction => StrategyKind::SharedQueue,
        StrategyKind::SharedQueue => StrategyKind::PerFunction,
        StrategyKind::External(_) => unreachable!("fixture covers the two official strategies"),
    }
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    Acquire(TicketId),
    Submit(TicketId),
    Expired(TicketId),
    Removed(TicketId),
    Released(TicketId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AcquireAction {
    Grant,
    Deny,
    Fail,
    Panic,
}

type AcquireHook = Arc<dyn Fn(&SchedulingTicket) -> AcquireAction + Send + Sync>;
type SubmitHook = Arc<dyn Fn(&SchedulingTicket, Arc<Payload>) + Send + Sync>;
type SwitchCallResult = Arc<Mutex<Option<Result<SwitchOutcome, SwitchError>>>>;

struct Dispatch {
    capacity: Arc<CapacityRegistry>,
    engine: Arc<OnceLock<Weak<SchedulerEngine<Payload>>>>,
    events: Arc<Mutex<Vec<Event>>>,
    submitted: Arc<AtomicUsize>,
    released: Arc<AtomicUsize>,
    held: Arc<Mutex<Vec<DispatchLease>>>,
    acquire_hook: Mutex<Option<AcquireHook>>,
    submit_hook: Mutex<Option<SubmitHook>>,
}

impl Dispatch {
    fn new(capacity: Arc<CapacityRegistry>) -> Self {
        Self {
            capacity,
            engine: Arc::new(OnceLock::new()),
            events: Arc::new(Mutex::new(Vec::new())),
            submitted: Arc::new(AtomicUsize::new(0)),
            released: Arc::new(AtomicUsize::new(0)),
            held: Arc::new(Mutex::new(Vec::new())),
            acquire_hook: Mutex::new(None),
            submit_hook: Mutex::new(None),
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

    fn events(&self) -> Vec<Event> {
        self.events.lock().expect("events lock").clone()
    }

    fn submitted_count(&self) -> usize {
        self.submitted.load(Ordering::SeqCst)
    }

    fn released_count(&self) -> usize {
        self.released.load(Ordering::SeqCst)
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
        self.events
            .lock()
            .expect("events lock")
            .push(Event::Acquire(ticket.id.clone()));
        let hook = self.acquire_hook.lock().expect("acquire hook lock").clone();
        match hook.map_or(AcquireAction::Grant, |hook| hook(ticket)) {
            AcquireAction::Grant => {
                let engine = Arc::clone(&self.engine);
                let events = Arc::clone(&self.events);
                let released = Arc::clone(&self.released);
                let id = ticket.id.clone();
                let lease = self.capacity.try_acquire(&ticket.generation, move || {
                    released.fetch_add(1, Ordering::SeqCst);
                    events
                        .lock()
                        .expect("events lock")
                        .push(Event::Released(id));
                    if let Some(engine) = engine.get().and_then(Weak::upgrade) {
                        engine.signal();
                    }
                });
                Ok(lease)
            }
            AcquireAction::Deny => Ok(None),
            AcquireAction::Fail => Err(Box::new(LifecycleFailure(
                "injected acquire failure".to_owned(),
            ))),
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
        if let Some(hook) = hook {
            hook(ticket, Arc::clone(&task));
        }
        self.events
            .lock()
            .expect("events lock")
            .push(Event::Submit(ticket.id.clone()));
        self.submitted.fetch_add(1, Ordering::SeqCst);
        self.held.lock().expect("held lease lock").push(lease);
        Ok(())
    }

    fn expired(&self, ticket: &SchedulingTicket, _: Arc<Payload>) {
        self.events
            .lock()
            .expect("events lock")
            .push(Event::Expired(ticket.id.clone()));
    }

    fn removed(&self, ticket: &SchedulingTicket, _: Arc<Payload>) {
        self.events
            .lock()
            .expect("events lock")
            .push(Event::Removed(ticket.id.clone()));
    }

    fn rejected(&self, _: &SchedulingTicket, _: Arc<Payload>, _: &LifecycleError) {}
}

struct Harness {
    capacity: Arc<CapacityRegistry>,
    dispatch: Arc<Dispatch>,
    engine: Arc<SchedulerEngine<Payload>>,
    drops: Arc<AtomicUsize>,
    base: Instant,
    offset: Option<Arc<AtomicU64>>,
}

impl Harness {
    fn new(strategy: StrategyKind, max_pending: usize) -> Self {
        let base = Instant::now();
        let clock: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new(move || base);
        Self::with_clock(strategy, max_pending, base, clock, None)
    }

    fn manual(strategy: StrategyKind, max_pending: usize) -> Self {
        let base = Instant::now();
        let offset = Arc::new(AtomicU64::new(0));
        let reader = Arc::clone(&offset);
        let clock: Arc<dyn Fn() -> Instant + Send + Sync> =
            Arc::new(move || base + Duration::from_nanos(reader.load(Ordering::SeqCst)));
        Self::with_clock(strategy, max_pending, base, clock, Some(offset))
    }

    fn stepping(strategy: StrategyKind, max_pending: usize, step: Duration) -> Self {
        let base = Instant::now();
        let offset = Arc::new(AtomicU64::new(0));
        let reader = Arc::clone(&offset);
        let step_nanos = step.as_nanos() as u64;
        let clock: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new(move || {
            let elapsed = reader.fetch_add(step_nanos, Ordering::SeqCst);
            base + Duration::from_nanos(elapsed)
        });
        Self::with_clock(strategy, max_pending, base, clock, Some(offset))
    }

    fn with_clock(
        strategy: StrategyKind,
        max_pending: usize,
        base: Instant,
        clock: Arc<dyn Fn() -> Instant + Send + Sync>,
        offset: Option<Arc<AtomicU64>>,
    ) -> Self {
        let capacity = Arc::new(CapacityRegistry::new());
        let dispatch = Arc::new(Dispatch::new(Arc::clone(&capacity)));
        let engine = Arc::new(SchedulerEngine::new(
            max_pending,
            strategy,
            Arc::clone(&capacity),
            Box::new(Arc::clone(&dispatch)),
            Arc::clone(&clock),
        ));
        dispatch.set_engine(&engine);
        Self {
            capacity,
            dispatch,
            engine,
            drops: Arc::new(AtomicUsize::new(0)),
            base,
            offset,
        }
    }

    fn advance(&self, duration: Duration) {
        self.offset
            .as_ref()
            .expect("manual clock")
            .fetch_add(duration.as_nanos() as u64, Ordering::SeqCst);
    }

    fn offset_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(self.offset.as_ref().expect("manual clock"))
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
        self.ticket_attempt(execution_id, 1, generation, sequence, not_before, deadline)
    }

    fn ticket_attempt(
        &self,
        execution_id: &str,
        attempt: i32,
        generation: &FunctionGeneration,
        sequence: i64,
        not_before: Instant,
        deadline: Option<Instant>,
    ) -> SchedulingTicket {
        SchedulingTicket::new(
            TicketId::new(execution_id, attempt).expect("ticket id"),
            generation.clone(),
            sequence,
            self.base,
            not_before,
            deadline,
        )
        .expect("ticket")
    }

    // The rejected owned entry is returned unchanged, matching the engine contract.
    #[allow(clippy::result_large_err)]
    fn enqueue(&self, ticket: SchedulingTicket) -> Result<(), PendingEntry<Arc<Payload>>> {
        self.engine
            .enqueue(
                PendingEntry::new(ticket, Arc::new(Payload::new(Arc::clone(&self.drops)))),
                100_000,
            )
            .map(drop)
    }

    fn switch(&self, target: StrategyKind) -> Result<SwitchOutcome, SwitchError> {
        self.engine.switch_to(target)
    }

    fn switch_counts(&self) -> [u64; 3] {
        self.engine.switch_counts()
    }

    fn set_observer(&self, observer: SwitchObserver) {
        self.engine.set_switch_observer(observer);
    }

    fn weak_engine(&self) -> Weak<SchedulerEngine<Payload>> {
        Arc::downgrade(&self.engine)
    }

    fn set_acquire_hook(&self, hook: AcquireHook) {
        self.dispatch.set_acquire_hook(hook);
    }

    fn set_submit_hook(&self, hook: SubmitHook) {
        self.dispatch.set_submit_hook(hook);
    }

    fn submitted_ids(&self) -> Vec<String> {
        self.dispatch
            .events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Submit(ticket) => Some(ticket.execution_id),
                _ => None,
            })
            .collect()
    }

    fn expired_ids(&self) -> Vec<String> {
        self.dispatch
            .events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Expired(ticket) => Some(ticket.execution_id),
                _ => None,
            })
            .collect()
    }

    fn removed_ids(&self) -> Vec<String> {
        self.dispatch
            .events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Removed(ticket) => Some(ticket.execution_id),
                _ => None,
            })
            .collect()
    }
}

fn enqueue_many(harness: &Harness, generation: &FunctionGeneration, count: usize) {
    let now = harness.base;
    for sequence in 0..count {
        let ticket = harness.ticket(
            &format!("e{sequence}"),
            generation,
            sequence as i64,
            now,
            None,
        );
        harness.enqueue(ticket).expect("admitted");
    }
}

#[test]
fn switching_both_directions_preserves_ready_delayed_and_equal_deadline_order() {
    for initial in [StrategyKind::PerFunction, StrategyKind::SharedQueue] {
        let other = opposite(initial);
        let harness = Harness::manual(initial, 64);
        let generation = harness.register("echo", 8);
        let now = harness.base;
        let late = harness.ticket("late", &generation, 0, now + Duration::from_secs(1), None);
        let d1 = harness.ticket(
            "d1",
            &generation,
            1,
            now,
            Some(now - Duration::from_secs(1)),
        );
        let d2 = harness.ticket(
            "d2",
            &generation,
            2,
            now,
            Some(now - Duration::from_secs(1)),
        );
        let e3 = harness.ticket("e3", &generation, 3, now, None);
        let e4 = harness.ticket("e4", &generation, 4, now, None);
        for ticket in [late, d1, d2, e3, e4] {
            harness.enqueue(ticket).expect("admitted");
        }

        assert_eq!(harness.engine.active_strategy(), initial);
        assert_eq!(harness.switch(other), Ok(SwitchOutcome::Committed));
        assert_eq!(harness.engine.active_strategy(), other);
        assert_eq!(harness.engine.index_size(), 4);
        assert_eq!(harness.engine.metadata_counts().delayed, 1);
        assert_eq!(harness.engine.reserved_count_total(), 5);

        harness.engine.pass().expect("pass");
        assert_eq!(harness.expired_ids(), vec!["d1", "d2"]);
        assert_eq!(harness.submitted_ids(), vec!["e3"]);

        assert_eq!(harness.switch(initial), Ok(SwitchOutcome::Committed));
        assert_eq!(harness.engine.active_strategy(), initial);
        assert_eq!(harness.engine.index_size(), 1);
        assert_eq!(harness.engine.metadata_counts().delayed, 1);

        harness.engine.pass().expect("pass");
        assert_eq!(harness.submitted_ids(), vec!["e3", "e4"]);

        harness.advance(Duration::from_secs(1));
        harness.engine.pass().expect("pass");
        assert_eq!(harness.submitted_ids(), vec!["e3", "e4", "late"]);
        assert_eq!(harness.engine.reserved_count_total(), 0);
        drop(harness.dispatch.take_held_leases());
    }
}

#[test]
fn due_but_unpromoted_delayed_tickets_are_excluded_by_delayed_membership() {
    let harness = Harness::manual(StrategyKind::PerFunction, 128);
    let generation = harness.register("echo", 128);
    let now = harness.base;
    for sequence in 0..65 {
        let ticket = harness.ticket(
            &format!("late-{sequence}"),
            &generation,
            sequence,
            now + Duration::from_secs(1),
            None,
        );
        harness.enqueue(ticket).expect("admitted");
    }
    assert_eq!(harness.engine.index_size(), 0);
    assert_eq!(harness.engine.metadata_counts().delayed, 65);

    // Every ticket is now due, but none has been promoted by a pass. The switch must
    // use actual delayed-set membership, not `notBefore > now`, or all 65 would become
    // ready at once and bypass the bounded promotion batch.
    harness.advance(Duration::from_secs(1));
    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Ok(SwitchOutcome::Committed)
    );
    assert_eq!(harness.engine.index_size(), 0);
    assert_eq!(harness.engine.metadata_counts().delayed, 65);
    assert_eq!(harness.engine.reserved_count_total(), 65);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.engine.index_size(), 63);
    assert_eq!(harness.engine.metadata_counts().delayed, 1);
    assert_eq!(harness.submitted_ids().len(), 1);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.engine.metadata_counts().delayed, 0);
    assert_eq!(harness.submitted_ids().len(), 2);
    assert_eq!(harness.engine.index_size(), 63);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn switch_during_acquire_returns_the_claim_to_the_new_index_once_and_releases_the_lease() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let e1 = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(e1).expect("admitted");

    let weak_engine = harness.weak_engine();
    let switched = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&switched);
    harness.set_acquire_hook(Arc::new(move |_| {
        if !flag.swap(true, Ordering::SeqCst) {
            let engine = weak_engine.upgrade().expect("engine alive");
            assert_eq!(
                engine.switch_to(StrategyKind::SharedQueue),
                Ok(SwitchOutcome::Committed)
            );
        }
        AcquireAction::Grant
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    assert_eq!(harness.dispatch.submitted_count(), 0);
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.capacity.in_flight("echo"), 0);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.index_size(), 1);
    assert_eq!(harness.drops.load(Ordering::SeqCst), 0);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.capacity.in_flight("echo"), 1);
    assert_eq!(harness.engine.index_size(), 0);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.drops.load(Ordering::SeqCst), 1);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn switch_during_acquire_deny_restores_to_the_new_index_and_blocks_until_signal() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let ticket = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    let switched = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&switched);
    harness.set_acquire_hook(Arc::new(move |_| {
        if flag.swap(true, Ordering::SeqCst) {
            return AcquireAction::Grant;
        }
        let engine = weak_engine.upgrade().expect("engine alive");
        assert_eq!(
            engine.switch_to(StrategyKind::SharedQueue),
            Ok(SwitchOutcome::Committed)
        );
        AcquireAction::Deny
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.index_size(), 1);
    assert_eq!(harness.capacity.in_flight("echo"), 0);
    assert_eq!(harness.dispatch.submitted_count(), 0);

    harness.engine.signal();
    harness.engine.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.capacity.in_flight("echo"), 1);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn switch_during_acquire_error_restores_the_ticket_exactly_once() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let ticket = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    let switched = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&switched);
    harness.set_acquire_hook(Arc::new(move |_| {
        if flag.swap(true, Ordering::SeqCst) {
            return AcquireAction::Grant;
        }
        let engine = weak_engine.upgrade().expect("engine alive");
        assert_eq!(
            engine.switch_to(StrategyKind::SharedQueue),
            Ok(SwitchOutcome::Committed)
        );
        AcquireAction::Fail
    }));

    assert!(harness.engine.pass().is_err());
    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.index_size(), 1);
    assert_eq!(harness.capacity.in_flight("echo"), 0);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.capacity.in_flight("echo"), 1);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn switch_during_acquire_panic_restores_the_ticket_exactly_once() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let ticket = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    let switched = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&switched);
    harness.set_acquire_hook(Arc::new(move |_| {
        if flag.swap(true, Ordering::SeqCst) {
            return AcquireAction::Grant;
        }
        let engine = weak_engine.upgrade().expect("engine alive");
        assert_eq!(
            engine.switch_to(StrategyKind::SharedQueue),
            Ok(SwitchOutcome::Committed)
        );
        AcquireAction::Panic
    }));

    assert!(catch_unwind(AssertUnwindSafe(|| harness.engine.pass())).is_err());
    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.index_size(), 1);
    assert_eq!(harness.capacity.in_flight("echo"), 0);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.capacity.in_flight("echo"), 1);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn two_switches_away_and_back_invalidate_an_old_claim_even_when_the_strategy_matches() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let ticket = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    let switched = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&switched);
    harness.set_acquire_hook(Arc::new(move |_| {
        if !flag.swap(true, Ordering::SeqCst) {
            let engine = weak_engine.upgrade().expect("engine alive");
            assert_eq!(
                engine.switch_to(StrategyKind::SharedQueue),
                Ok(SwitchOutcome::Committed)
            );
            assert_eq!(
                engine.switch_to(StrategyKind::PerFunction),
                Ok(SwitchOutcome::Committed)
            );
        }
        AcquireAction::Grant
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.engine.active_strategy(), StrategyKind::PerFunction);
    assert_eq!(harness.engine.active_epoch(), 2);
    assert_eq!(harness.dispatch.submitted_count(), 0);
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.index_size(), 1);
    assert_eq!(harness.capacity.in_flight("echo"), 0);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn removal_after_switch_during_acquire_does_not_resurrect_the_ticket() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let ticket = harness.ticket("e1", &generation, 0, harness.base, None);
    let ticket_id = ticket.id.clone();
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    harness.set_acquire_hook(Arc::new(move |_| {
        let engine = weak_engine.upgrade().expect("engine alive");
        assert_eq!(
            engine.switch_to(StrategyKind::SharedQueue),
            Ok(SwitchOutcome::Committed)
        );
        engine.remove(&ticket_id);
        AcquireAction::Grant
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.dispatch.submitted_count(), 0);
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.index_size(), 0);
    assert_eq!(harness.removed_ids(), vec!["e1"]);
    assert_eq!(harness.capacity.in_flight("echo"), 0);
}

#[test]
fn disposal_after_switch_during_acquire_does_not_resurrect_the_ticket() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let ticket = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    harness.set_acquire_hook(Arc::new(move |_| {
        let engine = weak_engine.upgrade().expect("engine alive");
        assert_eq!(
            engine.switch_to(StrategyKind::SharedQueue),
            Ok(SwitchOutcome::Committed)
        );
        engine.dispose();
        AcquireAction::Grant
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.dispatch.submitted_count(), 0);
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.index_size(), 0);
    assert_eq!(harness.removed_ids(), vec!["e1"]);
    assert_eq!(harness.capacity.in_flight("echo"), 0);
}

#[test]
fn committed_submit_can_reenter_a_switch_and_publish_a_retry_without_losing_tracking() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let original = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(original).expect("admitted");

    let weak_engine = harness.weak_engine();
    let switched = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&switched);
    let retry_generation = generation.clone();
    let drops = Arc::clone(&harness.drops);
    let base = harness.base;
    harness.set_submit_hook(Arc::new(move |_, _| {
        if flag.swap(true, Ordering::SeqCst) {
            return;
        }
        let engine = weak_engine.upgrade().expect("engine alive");
        assert_eq!(engine.snapshot_queues().submitting, 1);
        assert_eq!(
            engine.switch_to(StrategyKind::SharedQueue),
            Ok(SwitchOutcome::Committed)
        );
        let retry = SchedulingTicket::new(
            TicketId::new("e1", 2).expect("retry id"),
            retry_generation.clone(),
            1,
            base,
            base,
            None,
        )
        .expect("retry ticket");
        assert!(
            engine
                .enqueue(
                    PendingEntry::new(retry, Arc::new(Payload::new(Arc::clone(&drops)))),
                    100_000,
                )
                .is_ok()
        );
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.engine.snapshot_queues().pending, 1);
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);
    assert_eq!(harness.engine.metadata_counts().tracked_executions, 1);
    assert_eq!(
        harness.engine.pending_ticket_ids(),
        vec![TicketId::new("e1", 2).expect("retry id")]
    );

    harness.engine.remove_execution("e1");
    assert_eq!(harness.removed_ids(), vec!["e1"]);
    assert_eq!(harness.engine.snapshot_queues().pending, 0);
    assert_eq!(harness.engine.metadata_counts().tracked_executions, 0);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn switch_cap_boundary_allows_exactly_10000_reserved_with_a_claim() {
    let harness = Harness::new(StrategyKind::PerFunction, 10_000);
    let generation = harness.register("echo", 20_000);
    enqueue_many(&harness, &generation, 10_000);

    let weak_engine = harness.weak_engine();
    let switched = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&switched);
    let result: SwitchCallResult = Arc::new(Mutex::new(None));
    let recorded = Arc::clone(&result);
    harness.set_acquire_hook(Arc::new(move |_| {
        if !flag.swap(true, Ordering::SeqCst) {
            let engine = weak_engine.upgrade().expect("engine alive");
            assert_eq!(engine.snapshot_queues().claimed, 1);
            *recorded.lock().expect("switch result lock") =
                Some(engine.switch_to(StrategyKind::SharedQueue));
        }
        AcquireAction::Grant
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(
        result.lock().expect("switch result lock").take(),
        Some(Ok(SwitchOutcome::Committed))
    );
    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    assert_eq!(harness.engine.reserved_count_total(), 10_000);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.capacity.in_flight("echo"), 0);
}

#[test]
fn switch_cap_boundary_allows_exactly_10000_reserved_with_a_submitting_ticket() {
    let harness = Harness::new(StrategyKind::PerFunction, 10_000);
    let generation = harness.register("echo", 20_000);
    enqueue_many(&harness, &generation, 10_000);

    let weak_engine = harness.weak_engine();
    let switched = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&switched);
    let result: SwitchCallResult = Arc::new(Mutex::new(None));
    let recorded = Arc::clone(&result);
    harness.set_submit_hook(Arc::new(move |_, _| {
        if !flag.swap(true, Ordering::SeqCst) {
            let engine = weak_engine.upgrade().expect("engine alive");
            assert_eq!(engine.snapshot_queues().submitting, 1);
            assert_eq!(engine.reserved_count_total(), 10_000);
            *recorded.lock().expect("switch result lock") =
                Some(engine.switch_to(StrategyKind::SharedQueue));
        }
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(
        result.lock().expect("switch result lock").take(),
        Some(Ok(SwitchOutcome::Committed))
    );
    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    assert_eq!(harness.engine.reserved_count_total(), 9_999);
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);
    assert_eq!(harness.submitted_ids(), vec!["e0"]);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn switch_outcome_cells_are_lazy_and_count_committed_noop() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    assert_eq!(
        harness.switch_counts(),
        [0, 0, 0],
        "no outcome series before a switch"
    );
    assert_eq!(
        harness.switch(StrategyKind::PerFunction),
        Ok(SwitchOutcome::Noop)
    );
    assert_eq!(harness.switch_counts(), [0, 1, 0]);
    let before_commit = harness.engine.switch_timer_snapshot();
    assert_eq!(before_commit.count, 1);
    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Ok(SwitchOutcome::Committed)
    );
    assert_eq!(harness.switch_counts(), [1, 1, 0]);
    assert_eq!(
        before_commit.count, 1,
        "the earlier switch snapshot is detached"
    );
    let timer = harness.engine.switch_timer_snapshot();
    assert_eq!(
        timer.count, 2,
        "the authoritative switch timer records committed and noop"
    );
}

#[test]
fn switch_refuses_10001_reserved_and_the_old_strategy_still_dispatches() {
    let harness = Harness::new(StrategyKind::PerFunction, 10_001);
    let generation = harness.register("echo", 20_000);
    enqueue_many(&harness, &generation, 10_001);
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&outcomes);
    harness.set_observer(Arc::new(move |_, outcome, _| {
        recorded.lock().expect("outcome lock").push(outcome);
    }));

    // Same strategy bypasses the cap and rebuild entirely, even over the cap.
    assert_eq!(
        harness.switch(StrategyKind::PerFunction),
        Ok(SwitchOutcome::Noop)
    );
    assert_eq!(harness.engine.active_strategy(), StrategyKind::PerFunction);
    assert_eq!(harness.engine.reserved_count_total(), 10_001);
    assert_eq!(harness.engine.index_size(), 10_001);

    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Err(SwitchError::TemporaryCap)
    );
    assert_eq!(harness.engine.active_strategy(), StrategyKind::PerFunction);
    assert_eq!(harness.engine.reserved_count_total(), 10_001);
    assert_eq!(harness.engine.index_size(), 10_001);
    assert_eq!(
        *outcomes.lock().expect("outcome lock"),
        vec![SwitchOutcome::Noop, SwitchOutcome::Refused]
    );
    assert_eq!(harness.switch_counts(), [0, 1, 1]);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e0"]);
    assert_eq!(harness.engine.reserved_count_total(), 10_000);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn switch_timeout_leaves_the_old_strategy_and_queue_whole() {
    let harness = Harness::stepping(StrategyKind::PerFunction, 16, Duration::from_millis(30));
    let generation = harness.register("echo", 16);
    for sequence in 0..3 {
        let ticket = harness.ticket(
            &format!("e{sequence}"),
            &generation,
            sequence,
            harness.base,
            None,
        );
        harness.enqueue(ticket).expect("admitted");
    }
    let wait = Duration::from_secs(10);
    let delayed = harness.ticket("late", &generation, 3, harness.base + wait, None);
    harness.enqueue(delayed).expect("admitted delayed work");
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&outcomes);
    harness.set_observer(Arc::new(move |_, outcome, _| {
        recorded.lock().expect("outcome lock").push(outcome);
    }));

    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Err(SwitchError::Timeout)
    );
    assert_eq!(harness.engine.active_strategy(), StrategyKind::PerFunction);
    assert_eq!(harness.engine.reserved_count_total(), 4);
    assert_eq!(harness.engine.index_size(), 3);
    assert_eq!(harness.engine.metadata_counts().delayed, 1);
    assert_eq!(
        *outcomes.lock().expect("outcome lock"),
        vec![SwitchOutcome::Refused]
    );

    for _ in 0..3 {
        harness.engine.pass().expect("pass");
    }
    assert_eq!(harness.submitted_ids(), vec!["e0", "e1", "e2"]);
    assert_eq!(harness.engine.reserved_count_total(), 1);
    assert_eq!(harness.engine.metadata_counts().delayed, 1);
    harness.advance(wait);
    harness
        .engine
        .pass()
        .expect("pass after delayed work becomes due");
    assert_eq!(harness.submitted_ids(), vec!["e0", "e1", "e2", "late"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn delayed_only_backlog_counts_against_the_switch_rebuild_cap() {
    let count = crate::scheduler_engine::MAX_SWITCH_REBUILD_TICKETS + 1;
    let harness = Harness::manual(StrategyKind::PerFunction, count);
    let generation = harness.register("echo", 1);
    let delay = Duration::from_secs(1);
    for sequence in 0..count {
        let ticket = harness.ticket(
            &format!("late-{sequence}"),
            &generation,
            sequence as i64,
            harness.base + delay,
            None,
        );
        harness.enqueue(ticket).expect("admitted");
    }
    assert_eq!(harness.engine.index_size(), 0);
    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Err(SwitchError::TemporaryCap)
    );
    assert_eq!(harness.engine.active_strategy(), StrategyKind::PerFunction);
    assert_eq!(harness.engine.index_size(), 0);
    assert_eq!(harness.engine.metadata_counts().delayed, count);
    assert_eq!(harness.engine.reserved_count_total(), count);

    harness.advance(delay);
    harness
        .engine
        .pass()
        .expect("pass under the original strategy");
    assert_eq!(harness.submitted_ids(), vec!["late-0"]);
    assert_eq!(harness.engine.reserved_count_total(), count - 1);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn clock_correction_during_a_switched_claim_preserves_its_due_time() {
    let harness = Harness::manual(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 1);
    let delay = Duration::from_secs(1);
    let ticket = harness.ticket("claim", &generation, 0, harness.base + delay, None);
    harness.advance(delay);
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    let offset = harness.offset_handle();
    let switched = AtomicBool::new(false);
    harness.set_acquire_hook(Arc::new(move |_| {
        if !switched.swap(true, Ordering::SeqCst) {
            let engine = weak_engine.upgrade().expect("engine alive");
            assert_eq!(
                engine.switch_to(StrategyKind::SharedQueue),
                Ok(SwitchOutcome::Committed)
            );
            offset.store(0, Ordering::SeqCst);
        }
        AcquireAction::Grant
    }));

    harness.engine.pass().expect("pass with a clock correction");
    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    assert_eq!(harness.engine.index_size(), 0);
    assert_eq!(harness.engine.metadata_counts().delayed, 1);
    assert_eq!(harness.engine.reserved_count_total(), 1);
    assert_eq!(harness.dispatch.released_count(), 1);

    harness.advance(delay - Duration::from_nanos(1));
    harness
        .engine
        .pass()
        .expect("still before the original due time");
    assert!(harness.submitted_ids().is_empty());
    harness.advance(Duration::from_nanos(1));
    harness.engine.pass().expect("original due time");
    assert_eq!(harness.submitted_ids(), vec!["claim"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn enqueue_and_expiry_racing_a_switch_keep_each_ticket_exactly_once() {
    let base = Instant::now();
    let reads_until_pause = Arc::new(AtomicUsize::new(0));
    let pause = Arc::clone(&reads_until_pause);
    let (entered_tx, entered) = mpsc::channel();
    let (racer_tx, racer) = mpsc::channel();
    let racer = Mutex::new(racer);
    let clock: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new(move || {
        if pause.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)) == Ok(1) {
            entered_tx.send(()).unwrap();
            racer
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
        }
        base
    });
    let harness = Harness::with_clock(StrategyKind::PerFunction, 16, base, clock, None);
    let generation = harness.register("echo", 3);
    for (id, sequence, deadline) in [("due", 0, Some(base)), ("ready", 1, None)] {
        harness
            .enqueue(harness.ticket(id, &generation, sequence, base, deadline))
            .expect("admitted");
    }

    let late = harness.ticket("late", &generation, 2, base, None);
    // Skip the switch's start timestamp, the rebuild deadline and the
    // first candidate entry. Pause on the second entry under the gate.
    reads_until_pause.store(4, Ordering::SeqCst);
    std::thread::scope(|scope| {
        let switcher = scope.spawn(|| harness.switch(StrategyKind::SharedQueue));
        entered
            .recv_timeout(Duration::from_secs(3))
            .expect("rebuild entered");
        let concurrent = scope.spawn(|| {
            racer_tx.send(()).unwrap();
            harness.enqueue(late).expect("admitted during the switch");
            harness.engine.pass().expect("concurrent pass");
        });
        assert_eq!(switcher.join().unwrap(), Ok(SwitchOutcome::Committed));
        concurrent.join().unwrap();
    });

    assert_eq!(harness.engine.active_strategy(), StrategyKind::SharedQueue);
    harness.engine.pass().expect("drain remaining work");
    harness
        .engine
        .pass()
        .expect("idle pass must not repeat notifications");
    let mut dispatched = harness.submitted_ids();
    dispatched.sort_unstable();
    assert_eq!(dispatched, vec!["late", "ready"]);
    assert_eq!(harness.expired_ids(), vec!["due"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn committed_switch_clears_blocked_generations_without_a_capacity_signal() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 2);
    let ticket = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(ticket).expect("admitted");

    // Readiness accepts the generation, but the authoritative acquisition denies it:
    // this is the only path that populates the engine's blocked set.
    let denied = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&denied);
    harness.set_acquire_hook(Arc::new(move |_| {
        if flag.swap(true, Ordering::SeqCst) {
            AcquireAction::Grant
        } else {
            AcquireAction::Deny
        }
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.dispatch.submitted_count(), 0);
    harness.engine.pass().expect("pass");
    assert_eq!(
        harness.dispatch.submitted_count(),
        0,
        "blocked generation must stay blocked until a wake"
    );

    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Ok(SwitchOutcome::Committed)
    );
    harness.engine.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e1"]);
    assert_eq!(harness.capacity.in_flight("echo"), 1);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn refused_switch_clears_blocked_generations_without_a_capacity_signal() {
    let harness = Harness::stepping(StrategyKind::PerFunction, 16, Duration::from_millis(30));
    let generation = harness.register("echo", 2);
    for sequence in 0..2 {
        let ticket = harness.ticket(
            &format!("e{sequence}"),
            &generation,
            sequence,
            harness.base,
            None,
        );
        harness.enqueue(ticket).expect("admitted");
    }
    let denied = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&denied);
    harness.set_acquire_hook(Arc::new(move |_| {
        if flag.swap(true, Ordering::SeqCst) {
            AcquireAction::Grant
        } else {
            AcquireAction::Deny
        }
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.dispatch.submitted_count(), 0);
    harness.engine.pass().expect("pass");
    assert_eq!(harness.dispatch.submitted_count(), 0);

    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Err(SwitchError::Timeout)
    );
    harness.engine.pass().expect("pass");
    assert_eq!(harness.submitted_ids(), vec!["e0"]);
    assert_eq!(harness.capacity.in_flight("echo"), 1);
    drop(harness.dispatch.take_held_leases());
}

#[test]
fn observer_panic_and_reentry_do_not_change_the_reported_switch_outcome() {
    let harness = Harness::new(StrategyKind::PerFunction, 16);
    let generation = harness.register("echo", 4);
    let ticket = harness.ticket("e1", &generation, 0, harness.base, None);
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let reentered = Arc::new(AtomicBool::new(false));
    let recorded = Arc::clone(&outcomes);
    let flag = Arc::clone(&reentered);
    harness.set_observer(Arc::new(move |_, outcome, _| {
        recorded.lock().expect("outcome lock").push(outcome);
        if !flag.swap(true, Ordering::SeqCst) {
            let engine = weak_engine.upgrade().expect("engine alive");
            assert_eq!(
                engine.switch_to(StrategyKind::PerFunction),
                Ok(SwitchOutcome::Committed)
            );
            panic!("injected observer panic");
        }
    }));

    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Ok(SwitchOutcome::Committed)
    );
    let recorded_outcomes = outcomes.lock().expect("outcome lock").clone();
    assert_eq!(recorded_outcomes[0], SwitchOutcome::Committed);
    assert_eq!(recorded_outcomes.len(), 2);
    // The nested switch from the observer ran and changed the active strategy; the
    // outer call still reports its own committed outcome after the observer panic.
    assert_eq!(harness.engine.active_strategy(), StrategyKind::PerFunction);
}

#[test]
fn expired_ready_burst_is_still_reaped_after_a_switch_rebuild() {
    let harness = Harness::manual(StrategyKind::PerFunction, 100);
    let generation = harness.register("expiry", 100);
    let now = harness.base;
    let deadline = now + Duration::from_secs(1);
    for sequence in 0..65 {
        let ticket = harness.ticket(
            &format!("ready-{sequence}"),
            &generation,
            sequence,
            now,
            Some(deadline),
        );
        harness.enqueue(ticket).expect("admitted");
    }
    harness.advance(Duration::from_secs(1));
    assert_eq!(
        harness.switch(StrategyKind::SharedQueue),
        Ok(SwitchOutcome::Committed)
    );
    assert_eq!(harness.engine.index_size(), 65);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.expired_ids().len(), 64);
    assert_eq!(harness.dispatch.submitted_count(), 0);
    assert_eq!(harness.engine.reserved_count_total(), 1);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.expired_ids().len(), 65);
    assert_eq!(harness.dispatch.submitted_count(), 0);
    assert_eq!(harness.engine.reserved_count_total(), 0);
    assert_eq!(harness.engine.metadata_counts().index, 0);
    assert_eq!(harness.engine.metadata_counts().deadlines, 0);
}

#[test]
fn deadline_crossed_during_acquisition_after_switch_is_not_committed() {
    let harness = Harness::manual(StrategyKind::PerFunction, 16);
    let generation = harness.register("crossing", 4);
    let now = harness.base;
    let deadline = now + Duration::from_secs(1);
    let ticket = harness.ticket("crossing", &generation, 0, now, Some(deadline));
    harness.enqueue(ticket).expect("admitted");

    let weak_engine = harness.weak_engine();
    let offset = harness.offset_handle();
    harness.set_acquire_hook(Arc::new(move |_| {
        let engine = weak_engine.upgrade().expect("engine alive");
        assert_eq!(
            engine.switch_to(StrategyKind::SharedQueue),
            Ok(SwitchOutcome::Committed)
        );
        offset.fetch_add(Duration::from_secs(2).as_nanos() as u64, Ordering::SeqCst);
        AcquireAction::Grant
    }));

    harness.engine.pass().expect("pass");
    assert_eq!(harness.dispatch.submitted_count(), 0);
    assert_eq!(harness.dispatch.released_count(), 1);
    assert_eq!(harness.capacity.in_flight("crossing"), 0);
    assert_eq!(harness.engine.reserved_count_total(), 1);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);

    harness.engine.pass().expect("pass");
    assert_eq!(harness.expired_ids(), vec!["crossing"]);
    assert_eq!(harness.engine.reserved_count_total(), 0);
}

#[tokio::test(start_paused = true)]
async fn worker_switch_stress_is_bounded_and_leaves_no_duplicate_dispatch() {
    let base = tokio::time::Instant::now().into_std();
    let clock: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new(move || base);
    let harness = Harness::with_clock(StrategyKind::PerFunction, 64, base, clock, None);
    let generation = harness.register("echo", 100);
    for sequence in 0..20 {
        let ticket = harness.ticket(&format!("w{sequence}"), &generation, sequence, base, None);
        harness.enqueue(ticket).expect("admitted");
    }

    let weak_engine = harness.weak_engine();
    let toggled = Arc::new(AtomicUsize::new(0));
    let next = Arc::clone(&toggled);
    harness.set_submit_hook(Arc::new(move |_, _| {
        let engine = weak_engine.upgrade().expect("engine alive");
        let target = if next.fetch_add(1, Ordering::SeqCst).is_multiple_of(2) {
            StrategyKind::SharedQueue
        } else {
            StrategyKind::PerFunction
        };
        assert_eq!(engine.switch_to(target), Ok(SwitchOutcome::Committed));
    }));

    let mut worker = SchedulerWorker::start(Arc::clone(&harness.engine)).expect("worker start");
    assert!(matches!(
        SchedulerWorker::start(Arc::clone(&harness.engine)),
        Err(WorkerError::AlreadyRunning)
    ));
    // Same-strategy NOOP must not spawn or restart the owned worker.
    assert_eq!(
        harness.switch(StrategyKind::PerFunction),
        Ok(SwitchOutcome::Noop)
    );

    yield_until(|| harness.dispatch.submitted_count() >= 20).await;
    let submitted = harness.submitted_ids();
    assert_eq!(submitted.len(), 20);
    assert_eq!(submitted.iter().collect::<HashSet<_>>().len(), 20);
    assert_eq!(harness.engine.snapshot_queues().pending, 0);
    assert_eq!(harness.engine.snapshot_queues().claimed, 0);
    assert_eq!(harness.engine.snapshot_queues().submitting, 0);

    worker.close().await.expect("close");
    assert!(!worker.is_running());
    drop(harness.dispatch.take_held_leases());
}

/// Bounded cooperative wait for the synchronous worker loop. Paused time means no
/// real sleep is involved.
async fn yield_until(mut condition: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition not reached within bounded yields");
}
