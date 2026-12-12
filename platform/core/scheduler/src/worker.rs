//! Private owned Tokio worker shared by the queue modules.
//!
//! The caller owns the JoinHandle; the engine owns only wake/single-worker control.
//! Close cancels only its owned task and joins it. Cancellation takes effect at an
//! await/yield boundary, after the synchronous pass has settled its claims. Pending
//! queue entries survive close. Dispose permanently rejects work and wakes the loop.
//! Drop requests cancellation without claiming a completed join. Cancelling a close
//! future leaves its handle owned, so retrying close still awaits the same task.
//! An old owner can never stop a replacement run through shared stop state.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use tokio::sync::Notify;

pub const CAPACITY_BLOCKED_AWAIT_MS: u64 = 50;

/// A completed pass returns its idle budget in milliseconds. Errors use the
/// same bounded backoff as a panicking dispatch callback.
pub trait WorkerEngine: Send + Sync + 'static {
    fn is_disposed(&self) -> bool;
    fn worker_control(&self) -> Arc<WorkerControl>;
    fn pass(&self) -> Option<u64>;
    fn clear_blocked(&self);
}

/// Shared wake/running control for the one caller-owned worker of this engine.
/// The engine owns this control but never the worker's `JoinHandle`; the worker task
/// owns an `Arc<SchedulerEngine>` and clears `running` when it actually exits.
pub struct WorkerControl {
    notify: Notify,
    sequence: AtomicU64,
    running: AtomicBool,
}

impl WorkerControl {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            notify: Notify::new(),
            sequence: AtomicU64::new(0),
            running: AtomicBool::new(false),
        })
    }

    /// Advance the monotonic wake sequence and wake a registered parker.
    pub fn wake(&self) {
        self.sequence.fetch_add(1, AtomicOrdering::SeqCst);
        self.notify.notify_waiters();
    }

    pub fn sequence(&self) -> u64 {
        self.sequence.load(AtomicOrdering::SeqCst)
    }

    fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    /// Claims single-worker ownership. Fails while a previous run has not actually
    /// exited, including while a close is awaiting its join.
    fn try_begin(&self) -> bool {
        self.running
            .compare_exchange(false, true, AtomicOrdering::SeqCst, AtomicOrdering::SeqCst)
            .is_ok()
    }

    /// Called only when the worker task future is dropped, so `running` stays set until
    /// the old run actually exits.
    fn finish(&self) {
        self.running.store(false, AtomicOrdering::SeqCst);
    }

    pub fn is_running(&self) -> bool {
        self.running.load(AtomicOrdering::SeqCst)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum WorkerError {
    AlreadyRunning,
    Disposed,
    SpawnFailed,
    Join(String),
}

pub struct SchedulerWorker<T: WorkerEngine> {
    // Keep the engine and its queued work alive for the lifetime of this owner,
    // including after close; there is no reverse engine -> handle ownership edge.
    _engine: Arc<T>,
    handle: Option<JoinHandle<()>>,
}

impl<T: WorkerEngine> SchedulerWorker<T> {
    pub fn start(engine: Arc<T>) -> Result<Self, WorkerError> {
        if engine.is_disposed() {
            return Err(WorkerError::Disposed);
        }
        let control = engine.worker_control();
        if !control.try_begin() {
            return Err(WorkerError::AlreadyRunning);
        }
        // Construct before spawn so spawn failure and abort-before-first-poll both
        // release single-worker ownership when the future/guard is dropped.
        let guard = RunningGuard {
            control: Arc::clone(&control),
        };
        let task_engine = Arc::clone(&engine);
        match catch_unwind(AssertUnwindSafe(|| {
            tokio::spawn(run_worker(task_engine, control, guard))
        })) {
            Ok(handle) => Ok(Self {
                _engine: engine,
                handle: Some(handle),
            }),
            Err(_) => Err(WorkerError::SpawnFailed),
        }
    }

    pub async fn close(&mut self) -> Result<(), WorkerError> {
        let Some(handle) = self.handle.as_mut() else {
            return Ok(());
        };
        // Target this run, even if it already ended and another run has started.
        // Keep the handle in self until the await completes: close is cancellation-safe.
        handle.abort();
        let result = (&mut *handle).await;
        self.handle = None;
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(WorkerError::Join(error.to_string())),
        }
    }

    pub fn is_running(&self) -> bool {
        self.handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
    }
}

impl<T: WorkerEngine> Drop for SchedulerWorker<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.as_ref() {
            handle.abort();
        }
    }
}

struct RunningGuard {
    control: Arc<WorkerControl>,
}

impl Drop for RunningGuard {
    fn drop(&mut self) {
        self.control.finish();
    }
}

async fn run_worker<T: WorkerEngine>(
    engine: Arc<T>,
    control: Arc<WorkerControl>,
    guard: RunningGuard,
) {
    loop {
        if engine.is_disposed() {
            break;
        }
        // Observing before the pass plus rechecking after notification registration
        // closes the pass-to-park gap without holding any mutex across an await.
        let mut observed = control.sequence();
        let budget = match catch_unwind(AssertUnwindSafe(|| engine.pass())) {
            Ok(Some(budget)) => budget,
            Ok(None) | Err(_) => {
                // Ignore wakes generated by the failed pass itself. Later signals can
                // still end backoff early, matching the Java error-loop observation.
                observed = control.sequence();
                CAPACITY_BLOCKED_AWAIT_MS
            }
        };
        if engine.is_disposed() {
            break;
        }
        if budget == 0 {
            tokio::task::yield_now().await;
            continue;
        }

        let notified = control.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();
        if control.sequence() != observed {
            tokio::task::yield_now().await;
            continue;
        }
        tokio::select! {
            _ = notified.as_mut() => {}
            _ = tokio::time::sleep(Duration::from_millis(budget)) => {
                engine.clear_blocked();
            }
        }
    }
    drop(guard);
}
