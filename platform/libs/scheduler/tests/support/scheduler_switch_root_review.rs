//! Independent switch ownership and delayed-index regressions.
use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::execution_runtime_api::{FunctionGeneration, SchedulingTicket, TicketId};
use crate::pending_work::PendingEntry;
use crate::scheduler_engine::{
    EngineDispatch, LifecycleError, SchedulerEngine, StrategyKind, SubmitFailure, SwitchError,
    SwitchOutcome,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::time::{Duration, Instant};

type AcquireHook = Arc<dyn Fn() -> Result<bool, LifecycleError> + Send + Sync>;
struct Dispatch {
    capacity: Arc<CapacityRegistry>,
    submitted: AtomicUsize,
    acquire: Mutex<Option<AcquireHook>>,
}
impl EngineDispatch<(), DispatchLease> for Arc<Dispatch> {
    fn try_acquire(
        &self,
        ticket: &SchedulingTicket,
    ) -> Result<Option<DispatchLease>, LifecycleError> {
        let hook = self.acquire.lock().unwrap().clone();
        if let Some(hook) = hook
            && !hook()?
        {
            return Ok(None);
        }
        Ok(self.capacity.try_acquire(&ticket.generation, || {}))
    }
    fn submit(
        &self,
        _: &SchedulingTicket,
        _: Arc<()>,
        lease: DispatchLease,
    ) -> Result<(), SubmitFailure<()>> {
        self.submitted.fetch_add(1, Ordering::SeqCst);
        drop(lease);
        Ok(())
    }
    fn expired(&self, _: &SchedulingTicket, _: Arc<()>) {}
    fn removed(&self, _: &SchedulingTicket, _: Arc<()>) {}
    fn rejected(&self, _: &SchedulingTicket, _: Arc<()>, _: &LifecycleError) {}
}
struct Harness {
    engine: Arc<SchedulerEngine<()>>,
    dispatch: Arc<Dispatch>,
    generation: FunctionGeneration,
    base: Instant,
}
impl Harness {
    fn new(strategy: StrategyKind) -> Self {
        let capacity = Arc::new(CapacityRegistry::new());
        let generation = capacity.register("switch", 1).unwrap();
        let dispatch = Arc::new(Dispatch {
            capacity: Arc::clone(&capacity),
            submitted: AtomicUsize::new(0),
            acquire: Mutex::new(None),
        });
        let base = Instant::now();
        let engine = Arc::new(SchedulerEngine::new(
            20_000,
            strategy,
            capacity,
            Box::new(Arc::clone(&dispatch)),
            Arc::new(move || base),
        ));
        Self {
            engine,
            dispatch,
            generation,
            base,
        }
    }
    fn add(&self, sequence: i64, not_before: Instant) {
        let ticket = SchedulingTicket::new(
            TicketId::new(format!("work-{sequence}"), 1).unwrap(),
            self.generation.clone(),
            sequence,
            self.base,
            not_before,
            None,
        )
        .unwrap();
        assert!(
            self.engine
                .enqueue(PendingEntry::new(ticket, Arc::new(())), 20_000)
                .is_ok()
        );
    }
}
fn other(strategy: StrategyKind) -> StrategyKind {
    match strategy {
        StrategyKind::PerFunction => StrategyKind::SharedQueue,
        StrategyKind::SharedQueue => StrategyKind::PerFunction,
        StrategyKind::External(_) => unreachable!("fixture covers the two official strategies"),
    }
}

#[test]
fn switch_cap_counts_a_claim_even_when_pending_alone_fits() {
    for strategy in [StrategyKind::PerFunction, StrategyKind::SharedQueue] {
        let h = Harness::new(strategy);
        for sequence in 0..10_001 {
            h.add(sequence, h.base);
        }
        let checked = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&checked);
        let weak = Arc::downgrade(&h.engine);
        *h.dispatch.acquire.lock().unwrap() = Some(Arc::new(move || {
            let engine = weak.upgrade().unwrap();
            assert_eq!(engine.snapshot_queues().pending, 10_000);
            assert_eq!(engine.snapshot_queues().claimed, 1);
            assert_eq!(
                engine.switch_to(other(strategy)),
                Err(SwitchError::TemporaryCap)
            );
            seen.store(true, Ordering::SeqCst);
            Ok(false)
        }));
        h.engine.pass().unwrap();
        assert!(checked.load(Ordering::SeqCst));
        assert_eq!(h.engine.active_strategy(), strategy);
        assert_eq!(h.engine.reserved_count_total(), 10_001);
    }
}

#[test]
fn replacing_observer_drops_its_capture_outside_all_observer_locks() {
    struct Reenter {
        engine: Weak<SchedulerEngine<()>>,
        done: mpsc::Sender<()>,
    }
    impl Drop for Reenter {
        fn drop(&mut self) {
            self.engine
                .upgrade()
                .unwrap()
                .set_switch_observer(Arc::new(|_, _, _| {}));
            self.done.send(()).unwrap();
        }
    }
    let h = Harness::new(StrategyKind::PerFunction);
    let (done, receiver) = mpsc::channel();
    let capture = Reenter {
        engine: Arc::downgrade(&h.engine),
        done,
    };
    h.engine.set_switch_observer(Arc::new(move |_, _, _| {
        let _ = &capture;
    }));
    let engine = Arc::clone(&h.engine);
    let replacement =
        std::thread::spawn(move || engine.set_switch_observer(Arc::new(|_, _, _| {})));
    receiver
        .recv_timeout(Duration::from_secs(2))
        .expect("observer destructor reentry deadlocked");
    replacement.join().unwrap();
}

#[test]
fn noop_during_acquisition_does_not_invalidate_the_claim() {
    for strategy in [StrategyKind::PerFunction, StrategyKind::SharedQueue] {
        let h = Harness::new(strategy);
        h.add(0, h.base);
        let epoch = h.engine.active_epoch();
        let weak = Arc::downgrade(&h.engine);
        *h.dispatch.acquire.lock().unwrap() = Some(Arc::new(move || {
            assert_eq!(
                weak.upgrade().unwrap().switch_to(strategy),
                Ok(SwitchOutcome::Noop)
            );
            Ok(true)
        }));
        h.engine.pass().unwrap();
        assert_eq!(h.engine.active_epoch(), epoch);
        assert_eq!(h.dispatch.submitted.load(Ordering::SeqCst), 1);
        assert_eq!(h.engine.reserved_count_total(), 0);
    }
}

#[test]
fn self_replacing_observer_destructor_panic_cannot_fail_a_committed_switch() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    struct PanicOnDrop(Arc<AtomicBool>);
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
            panic!("injected observer capture destructor panic");
        }
    }
    let h = Harness::new(StrategyKind::PerFunction);
    let dropped = Arc::new(AtomicBool::new(false));
    let capture = PanicOnDrop(Arc::clone(&dropped));
    let weak = Arc::downgrade(&h.engine);
    h.engine.set_switch_observer(Arc::new(move |_, _, _| {
        let _ = &capture;
        // The executing observer now owns its last Arc; its captures drop when
        // notification completes, which must remain inside best-effort observation.
        weak.upgrade()
            .unwrap()
            .set_switch_observer(Arc::new(|_, _, _| {}));
    }));
    let result = catch_unwind(AssertUnwindSafe(|| {
        h.engine.switch_to(StrategyKind::SharedQueue)
    }));
    assert!(dropped.load(Ordering::SeqCst));
    assert!(
        matches!(result, Ok(Ok(SwitchOutcome::Committed))),
        "observer cleanup escaped after commit"
    );
    assert_eq!(h.engine.active_strategy(), StrategyKind::SharedQueue);
}
