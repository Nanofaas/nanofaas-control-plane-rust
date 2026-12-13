//! Independent ownership regressions: cancelled close must retain its join handle.
use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::execution_runtime_api::{SchedulingTicket, TicketId};
use crate::pending_work::PendingEntry;
use crate::scheduler_engine::{
    EngineDispatch, LifecycleError, SchedulerEngine, StrategyKind, SubmitFailure,
};
use crate::scheduler_worker::SchedulerWorker;
use std::future::{Future, poll_fn};
use std::sync::Arc;
use std::task::Poll;
use std::time::Instant;

struct Dispatch(Arc<CapacityRegistry>);
impl EngineDispatch<(), DispatchLease> for Dispatch {
    fn try_acquire(
        &self,
        ticket: &SchedulingTicket,
    ) -> Result<Option<DispatchLease>, LifecycleError> {
        Ok(self.0.try_acquire(&ticket.generation, || {}))
    }
    fn submit(
        &self,
        _: &SchedulingTicket,
        _: Arc<()>,
        lease: DispatchLease,
    ) -> Result<(), SubmitFailure<()>> {
        drop(lease);
        Ok(())
    }
    fn expired(&self, _: &SchedulingTicket, _: Arc<()>) {}
    fn removed(&self, _: &SchedulingTicket, _: Arc<()>) {}
    fn rejected(&self, _: &SchedulingTicket, _: Arc<()>, _: &LifecycleError) {}
}
fn engine() -> Arc<SchedulerEngine<()>> {
    let capacity = Arc::new(CapacityRegistry::new());
    Arc::new(SchedulerEngine::new(
        8,
        StrategyKind::PerFunction,
        Arc::clone(&capacity),
        Box::new(Dispatch(capacity)),
        Arc::new(Instant::now),
    ))
}

#[tokio::test]
async fn cancelled_close_still_waits_for_the_original_task_on_retry() {
    let engine = engine();
    let mut worker = SchedulerWorker::start(Arc::clone(&engine)).unwrap();
    // Current-thread runtime: the spawned worker has not been polled yet. Polling
    // close manually once must request stop but cannot already certify its join.
    let mut first_close = Box::pin(worker.close());
    poll_fn(|cx| {
        assert!(first_close.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(first_close);
    let mut second_close = Box::pin(worker.close());
    poll_fn(|cx| {
        assert!(
            second_close.as_mut().poll(cx).is_pending(),
            "cancelled close lost ownership of the original JoinHandle"
        );
        Poll::Ready(())
    })
    .await;
    second_close.await.unwrap();
    let mut restarted = SchedulerWorker::start(engine).unwrap();
    restarted.close().await.unwrap();
}

#[tokio::test]
async fn dropping_worker_before_first_poll_releases_engine_and_queued_payload() {
    let capacity = Arc::new(CapacityRegistry::new());
    let generation = capacity.register("pending", 1).unwrap();
    let now = Instant::now();
    let engine = Arc::new(SchedulerEngine::new(
        8,
        StrategyKind::PerFunction,
        Arc::clone(&capacity),
        Box::new(Dispatch(capacity)),
        Arc::new(move || now),
    ));
    let payload = Arc::new(());
    let weak_payload = Arc::downgrade(&payload);
    let ticket = SchedulingTicket::new(
        TicketId::new("pending", 1).unwrap(),
        generation,
        0,
        now,
        now,
        None,
    )
    .unwrap();
    assert!(
        engine
            .enqueue(PendingEntry::new(ticket, payload), 8)
            .is_ok()
    );
    let weak_engine = Arc::downgrade(&engine);
    let worker = SchedulerWorker::start(Arc::clone(&engine)).unwrap();
    drop(worker);
    drop(engine);
    // Cancellation is processed by the runtime, not synchronously by abort().
    for _ in 0..16 {
        tokio::task::yield_now().await;
        if weak_engine.upgrade().is_none() {
            break;
        }
    }
    assert!(weak_engine.upgrade().is_none());
    assert!(weak_payload.upgrade().is_none());
}

#[tokio::test]
async fn dropping_a_closed_owner_does_not_stop_a_restarted_worker() {
    let engine = engine();
    let mut previous = SchedulerWorker::start(Arc::clone(&engine)).unwrap();
    previous.close().await.unwrap();
    let mut current = SchedulerWorker::start(engine).unwrap();
    drop(previous);
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        current.is_running(),
        "the closed owner's Drop stopped the next run"
    );
    current.close().await.unwrap();
}

#[tokio::test]
async fn closing_an_already_closed_owner_does_not_stop_a_restarted_worker() {
    let engine = engine();
    let mut previous = SchedulerWorker::start(Arc::clone(&engine)).unwrap();
    previous.close().await.unwrap();
    let mut current = SchedulerWorker::start(engine).unwrap();
    previous.close().await.unwrap();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        current.is_running(),
        "idempotent close of an old owner stopped the next run"
    );
    current.close().await.unwrap();
}

async fn stale_finished_owner_cannot_stop_next_run(close_again: bool) {
    let engine = engine();
    let mut previous = SchedulerWorker::start(Arc::clone(&engine)).unwrap();
    let mut cancelled = Box::pin(previous.close());
    poll_fn(|cx| {
        assert!(cancelled.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(cancelled);
    // The old task exits, but the cancelled close still owns its completed handle.
    for _ in 0..16 {
        tokio::task::yield_now().await;
        if !previous.is_running() {
            break;
        }
    }
    assert!(!previous.is_running());
    let mut current = SchedulerWorker::start(engine).unwrap();
    if close_again {
        previous.close().await.unwrap();
    }
    drop(previous);
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        current.is_running(),
        "a finished stale run owner stopped its replacement"
    );
    current.close().await.unwrap();
}

#[tokio::test]
async fn dropping_a_finished_owner_after_cancelled_close_preserves_replacement() {
    stale_finished_owner_cannot_stop_next_run(false).await;
}

#[tokio::test]
async fn retrying_cancelled_close_after_restart_preserves_replacement() {
    stale_finished_owner_cannot_stop_next_run(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_signal_inside_a_failed_pass_does_not_skip_error_backoff() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{OnceLock, Weak};
    struct Failing {
        engine: Arc<OnceLock<Weak<SchedulerEngine<()>>>>,
        attempts: Arc<AtomicUsize>,
    }
    impl EngineDispatch<(), DispatchLease> for Failing {
        fn try_acquire(
            &self,
            _: &SchedulingTicket,
        ) -> Result<Option<DispatchLease>, LifecycleError> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            // Bound this test even if every self-notification bypasses the backoff.
            if attempt < 3 {
                self.engine.get().unwrap().upgrade().unwrap().signal();
            }
            Err(Box::new(std::io::Error::other("acquisition failed")))
        }
        fn submit(
            &self,
            _: &SchedulingTicket,
            _: Arc<()>,
            _: DispatchLease,
        ) -> Result<(), SubmitFailure<()>> {
            unreachable!()
        }
        fn expired(&self, _: &SchedulingTicket, _: Arc<()>) {}
        fn removed(&self, _: &SchedulingTicket, _: Arc<()>) {}
        fn rejected(&self, _: &SchedulingTicket, _: Arc<()>, _: &LifecycleError) {}
    }
    let capacity = Arc::new(CapacityRegistry::new());
    let generation = capacity.register("failure", 1).unwrap();
    let now = Instant::now();
    let slot = Arc::new(OnceLock::new());
    let attempts = Arc::new(AtomicUsize::new(0));
    let engine = Arc::new(SchedulerEngine::new(
        8,
        StrategyKind::PerFunction,
        capacity,
        Box::new(Failing {
            engine: Arc::clone(&slot),
            attempts: Arc::clone(&attempts),
        }),
        Arc::new(move || now),
    ));
    slot.set(Arc::downgrade(&engine)).unwrap();
    let ticket = SchedulingTicket::new(
        TicketId::new("failure", 1).unwrap(),
        generation,
        0,
        now,
        now,
        None,
    )
    .unwrap();
    assert!(
        engine
            .enqueue(PendingEntry::new(ticket, Arc::new(())), 8)
            .is_ok()
    );
    let mut worker = SchedulerWorker::start(engine).unwrap();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "a failed pass must observe the backoff wake sequence after the failure"
    );
    worker.close().await.unwrap();
}

#[test]
fn spawn_without_a_runtime_does_not_strand_single_worker_ownership() {
    use crate::scheduler_worker::WorkerError;
    let engine = engine();
    for _ in 0..2 {
        assert!(matches!(
            SchedulerWorker::start(Arc::clone(&engine)),
            Err(WorkerError::SpawnFailed)
        ));
        assert!(!engine.worker_control().is_running());
    }
}
