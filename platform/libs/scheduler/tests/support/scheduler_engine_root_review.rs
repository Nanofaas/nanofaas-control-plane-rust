//! Independent regressions for Java issue #291 and deadline crossing during acquire.
use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::execution_runtime_api::{SchedulingTicket, TicketId};
use crate::pending_work::PendingEntry;
use crate::scheduler_engine::{
    EngineDispatch, LifecycleError, SchedulerEngine, StrategyKind, SubmitFailure,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
struct Events {
    expired: usize,
    submitted: usize,
    rejected: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Failure {
    None,
    ExpiredNotification,
    Submit,
    LeaseRelease,
}

struct Dispatch {
    capacity: Arc<CapacityRegistry>,
    events: Arc<Mutex<Events>>,
    clock: Arc<AtomicU64>,
    cross_deadline: bool,
    failure: Failure,
}

impl EngineDispatch<(), DispatchLease> for Dispatch {
    fn try_acquire(
        &self,
        ticket: &SchedulingTicket,
    ) -> Result<Option<DispatchLease>, LifecycleError> {
        if self.cross_deadline {
            self.clock.store(1_000_000_000, Ordering::SeqCst);
        }
        let failure = self.failure;
        Ok(self.capacity.try_acquire(&ticket.generation, move || {
            assert!(
                failure != Failure::LeaseRelease,
                "injected release notification panic"
            );
        }))
    }
    fn submit(
        &self,
        _: &SchedulingTicket,
        task: Arc<()>,
        lease: DispatchLease,
    ) -> Result<(), SubmitFailure<()>> {
        assert!(self.failure != Failure::Submit, "injected submit panic");
        if self.failure == Failure::LeaseRelease {
            return Err(SubmitFailure {
                task,
                lease,
                error: Box::new(std::io::Error::other("submit refused")),
            });
        }
        self.events.lock().unwrap().submitted += 1;
        drop(lease);
        Ok(())
    }
    fn expired(&self, _: &SchedulingTicket, _: Arc<()>) {
        self.events.lock().unwrap().expired += 1;
        assert!(
            self.failure != Failure::ExpiredNotification,
            "injected expiry notification panic"
        );
    }
    fn removed(&self, _: &SchedulingTicket, _: Arc<()>) {}
    fn rejected(&self, ticket: &SchedulingTicket, _: Arc<()>, _: &LifecycleError) {
        assert_eq!(self.capacity.in_flight(&ticket.generation.function), 0);
        self.events.lock().unwrap().rejected += 1;
    }
}

#[test]
fn expired_ready_burst_never_escapes_the_bounded_reap_to_dispatch() {
    for strategy in [StrategyKind::PerFunction, StrategyKind::SharedQueue] {
        let capacity = Arc::new(CapacityRegistry::new());
        let generation = capacity.register("expiry", 100).unwrap();
        let now = Instant::now();
        let deadline = now + Duration::from_secs(1);
        let clock = Arc::new(AtomicU64::new(0));
        let events = Arc::new(Mutex::new(Events::default()));
        let engine_clock = Arc::clone(&clock);
        let engine = SchedulerEngine::new(
            100,
            strategy,
            Arc::clone(&capacity),
            Box::new(Dispatch {
                capacity: Arc::clone(&capacity),
                events: Arc::clone(&events),
                clock: Arc::clone(&clock),
                cross_deadline: false,
                failure: Failure::None,
            }),
            Arc::new(move || now + Duration::from_nanos(engine_clock.load(Ordering::SeqCst))),
        );
        for sequence in 0..65 {
            let ticket = SchedulingTicket::new(
                TicketId::new(format!("ready-{sequence}"), 1).unwrap(),
                generation.clone(),
                sequence,
                now,
                now,
                Some(deadline),
            )
            .unwrap();
            assert!(
                engine
                    .enqueue(PendingEntry::new(ticket, Arc::new(())), 100)
                    .is_ok()
            );
        }
        // All 65 have already entered the READY index, unlike Java's delayed-batch regression.
        clock.store(1_000_000_000, Ordering::SeqCst);
        engine.pass().unwrap();
        assert_eq!(
            events.lock().unwrap().expired,
            64,
            "bounded reap: {strategy:?}"
        );
        assert_eq!(
            events.lock().unwrap().submitted,
            0,
            "expired ticket dispatched: {strategy:?}"
        );
        assert_eq!(engine.reserved_count_total(), 1);
        engine.pass().unwrap();
        assert_eq!(events.lock().unwrap().expired, 65);
        assert_eq!(events.lock().unwrap().submitted, 0);
        assert_eq!(engine.reserved_count_total(), 0);
        let metadata = engine.metadata_counts();
        assert_eq!(
            (
                metadata.index,
                metadata.delayed,
                metadata.deadlines,
                metadata.tracked_executions
            ),
            (0, 0, 0, 0)
        );
        assert_eq!(capacity.in_flight("expiry"), 0);
    }
}

#[test]
fn deadline_reached_during_acquisition_is_not_committed_to_dispatch() {
    for strategy in [StrategyKind::PerFunction, StrategyKind::SharedQueue] {
        let capacity = Arc::new(CapacityRegistry::new());
        let generation = capacity.register("crossing", 1).unwrap();
        let now = Instant::now();
        let deadline = now + Duration::from_secs(1);
        let clock = Arc::new(AtomicU64::new(0));
        let events = Arc::new(Mutex::new(Events::default()));
        let engine_clock = Arc::clone(&clock);
        let engine = SchedulerEngine::new(
            4,
            strategy,
            Arc::clone(&capacity),
            Box::new(Dispatch {
                capacity: Arc::clone(&capacity),
                events: Arc::clone(&events),
                clock: Arc::clone(&clock),
                cross_deadline: true,
                failure: Failure::None,
            }),
            Arc::new(move || now + Duration::from_nanos(engine_clock.load(Ordering::SeqCst))),
        );
        let ticket = SchedulingTicket::new(
            TicketId::new("crossing", 1).unwrap(),
            generation,
            0,
            now,
            now,
            Some(deadline),
        )
        .unwrap();
        assert!(
            engine
                .enqueue(PendingEntry::new(ticket, Arc::new(())), 4)
                .is_ok()
        );
        engine.pass().unwrap();
        assert_eq!(
            events.lock().unwrap().submitted,
            0,
            "deadline crossed before commit: {strategy:?}"
        );
        assert_eq!(
            capacity.in_flight("crossing"),
            0,
            "provisional lease must be returned"
        );
        // Either immediate expiry or deferral to the next bounded reap is acceptable.
        engine.pass().unwrap();
        assert_eq!(events.lock().unwrap().expired, 1);
        assert_eq!(engine.reserved_count_total(), 0);
    }
}

#[test]
fn expired_callback_panic_neither_strands_selected_claim_nor_skips_other_expiries() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let capacity = Arc::new(CapacityRegistry::new());
    let generation = capacity.register("expiry", 4).unwrap();
    let now = Instant::now();
    let clock = Arc::new(AtomicU64::new(0));
    let events = Arc::new(Mutex::new(Events::default()));
    let engine_clock = Arc::clone(&clock);
    let engine = SchedulerEngine::new(
        4,
        StrategyKind::PerFunction,
        Arc::clone(&capacity),
        Box::new(Dispatch {
            capacity: Arc::clone(&capacity),
            events: Arc::clone(&events),
            clock: Arc::clone(&clock),
            cross_deadline: false,
            failure: Failure::ExpiredNotification,
        }),
        Arc::new(move || now + Duration::from_nanos(engine_clock.load(Ordering::SeqCst))),
    );
    for sequence in 0..3 {
        let deadline = (sequence < 2).then_some(now + Duration::from_secs(1));
        let ticket = SchedulingTicket::new(
            TicketId::new(format!("work-{sequence}"), 1).unwrap(),
            generation.clone(),
            sequence,
            now,
            now,
            deadline,
        )
        .unwrap();
        assert!(
            engine
                .enqueue(PendingEntry::new(ticket, Arc::new(())), 4)
                .is_ok()
        );
    }
    clock.store(1_000_000_000, Ordering::SeqCst);
    assert!(catch_unwind(AssertUnwindSafe(|| engine.pass())).is_err());
    assert_eq!(
        engine.snapshot_queues().claimed,
        0,
        "claim selected before expiry notifications must be rolled back"
    );
    assert_eq!(
        events.lock().unwrap().expired,
        2,
        "one failing callback must not skip the rest of the batch"
    );
    engine.pass().unwrap();
    assert_eq!(events.lock().unwrap().submitted, 1);
    assert_eq!(engine.reserved_count_total(), 0);
}

fn check_rejection_after_panic(failure: Failure) {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let capacity = Arc::new(CapacityRegistry::new());
    let generation = capacity.register("failure", 1).unwrap();
    let now = Instant::now();
    let clock = Arc::new(AtomicU64::new(0));
    let events = Arc::new(Mutex::new(Events::default()));
    let engine = SchedulerEngine::new(
        4,
        StrategyKind::PerFunction,
        Arc::clone(&capacity),
        Box::new(Dispatch {
            capacity: Arc::clone(&capacity),
            events: Arc::clone(&events),
            clock,
            cross_deadline: false,
            failure,
        }),
        Arc::new(move || now),
    );
    let ticket = SchedulingTicket::new(
        TicketId::new("failed", 1).unwrap(),
        generation,
        0,
        now,
        now,
        None,
    )
    .unwrap();
    assert!(
        engine
            .enqueue(PendingEntry::new(ticket, Arc::new(())), 4)
            .is_ok()
    );
    assert!(catch_unwind(AssertUnwindSafe(|| engine.pass())).is_err());
    assert_eq!(engine.reserved_count_total(), 0);
    assert_eq!(capacity.in_flight("failure"), 0);
    assert_eq!(
        events.lock().unwrap().rejected,
        1,
        "logical lifecycle must be notified even on unwind"
    );
}

#[test]
fn panicking_submit_still_notifies_rejection_after_slot_release() {
    check_rejection_after_panic(Failure::Submit);
}

#[test]
fn panicking_lease_release_still_notifies_rejection_after_slot_release() {
    check_rejection_after_panic(Failure::LeaseRelease);
}

#[test]
fn inactive_function_cleanup_releases_old_queue_cap_and_keeps_replacement_cap() {
    let capacity = Arc::new(CapacityRegistry::new());
    let old = capacity.register("cap-cleanup", 1).unwrap();
    let now = Instant::now();
    let engine = SchedulerEngine::new(
        16,
        StrategyKind::PerFunction,
        Arc::clone(&capacity),
        Box::new(Dispatch {
            capacity: Arc::clone(&capacity),
            events: Arc::new(Mutex::new(Events::default())),
            clock: Arc::new(AtomicU64::new(0)),
            cross_deadline: false,
            failure: Failure::None,
        }),
        Arc::new(move || now),
    );
    let old_ticket = SchedulingTicket::new(
        TicketId::new("old-cap-ticket", 1).unwrap(),
        old.clone(),
        0,
        now,
        now,
        None,
    )
    .unwrap();
    assert!(
        engine
            .enqueue(PendingEntry::new(old_ticket, Arc::new(())), 7)
            .is_ok()
    );
    capacity.retire_generation(&old);
    engine.remove_inactive_for("cap-cleanup");
    assert_eq!(
        engine.queue_cap("cap-cleanup"),
        None,
        "deleting function names must not retain one cap entry per historical name"
    );
    let current = capacity.register("cap-cleanup", 1).unwrap();
    let new_ticket = SchedulingTicket::new(
        TicketId::new("new-cap-ticket", 1).unwrap(),
        current,
        1,
        now,
        now,
        None,
    )
    .unwrap();
    assert!(
        engine
            .enqueue(PendingEntry::new(new_ticket, Arc::new(())), 3)
            .is_ok()
    );
    engine.remove_inactive_for("cap-cleanup");
    assert_eq!(engine.queue_cap("cap-cleanup"), Some(3));
    assert_eq!(engine.reserved_count_for("cap-cleanup"), 1);
}
