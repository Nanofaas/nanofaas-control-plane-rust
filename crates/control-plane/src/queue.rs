//! The first usable async-queue module.
//!
//! One bounded `SchedulerEngine` and one caller-owned `SchedulerWorker` are
//! shared by every queued execution. The engine owns ordering and reservation
//! only. A `QueuedTicket` carries the queued input reader retained before
//! publication, a clone of the execution's physical ownership and the grant
//! sender of its one coordinator.
//!
//! `QueueDispatch::submit` runs after the engine committed the ticket and
//! acquired its capacity lease. It opens the physical reader under the record
//! monitor before releasing the queued reader, then sends both the lease and
//! the physical reader to the coordinator. A grant therefore never carries an
//! unguarded attempt, and the bounded grant channel is sized from the existing
//! canonical reader cap: every buffered grant owns one counted reader, so the
//! channel cannot fill on a legal admission.
//!
//! The engine lifecycle callouts (`expired`, `removed`, `rejected`) run outside
//! the engine gate and outside the invocation lock. They release the queued
//! reader first, then settle a still-current attempt once.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Instant;

use tokio::sync::mpsc;

use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::invocation::{
    ExecutionOwnership, InputReferenceGuard, InvocationShared, PreparedQueuedAttempt,
    TerminalAnswer,
};
use crate::pending_work::PendingEntry;
use crate::scheduler::{FunctionGeneration, SchedulingTicket, TicketId};
use crate::scheduler_engine::{
    EngineDispatch, EngineQueueSnapshot, LifecycleError, LifecycleFailure, SchedulerEngine,
    StrategyKind, SubmitFailure, WorkerControl,
};
use crate::scheduler_worker::{SchedulerWorker, WorkerError};

/// Java `SchedulerConfiguration.DEFAULT_MAX_PENDING`: an engine-wide backstop,
/// not a tunable per-function policy.
pub(crate) const DEFAULT_MAX_PENDING: usize = 10_000;

/// Public queue observation. Counts are taken under the engine gate; they are
/// an exact native observation, not Java's advisory lock-free fast path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueueSnapshot {
    pub pending: usize,
    pub claimed: usize,
    pub submitting: usize,
    pub delayed: usize,
}

#[derive(Debug)]
pub(crate) enum QueueError {
    Worker(WorkerError),
}

impl std::fmt::Display for QueueError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Worker(error) => write!(formatter, "scheduler worker failed to start: {error:?}"),
        }
    }
}

/// One committed attempt, delivered from the engine worker to the execution's
/// coordinator. The capacity lease and the physical reader are owned here.
pub(crate) struct QueuedGrant {
    pub(crate) attempt: i32,
    pub(crate) lease: DispatchLease,
    pub(crate) physical_input: InputReferenceGuard,
    /// Keeps the execution's input-byte reservation charged until this grant
    /// (and its physical reader) is dropped. Declared last so the physical
    /// guard drops first.
    pub(crate) ownership: Arc<ExecutionOwnership>,
}

/// The engine's owned payload for one ticket.
///
/// The queued reader is retained before publication. `submit` takes it out and
/// releases it only after the physical reader is open, exactly as
/// `AttemptCoordinator.dispatchInternal` does. The ownership clone keeps the
/// canonical input reservation alive even if the coordinator has already
/// exited; the last clone releases it outside every engine and invocation lock.
pub(crate) struct QueuedTicket {
    queued_input: Mutex<Option<InputReferenceGuard>>,
    /// Keeps the execution's physical ownership alive until the engine drops
    /// the ticket, even if the coordinator has already exited. It is held, not
    /// read.
    _ownership: Arc<ExecutionOwnership>,
    grant_tx: mpsc::Sender<QueuedGrant>,
}

impl QueuedTicket {
    pub(crate) fn new(
        queued_input: InputReferenceGuard,
        ownership: Arc<ExecutionOwnership>,
        grant_tx: mpsc::Sender<QueuedGrant>,
    ) -> Self {
        Self {
            queued_input: Mutex::new(Some(queued_input)),
            _ownership: ownership,
            grant_tx,
        }
    }

    /// Takes the queued reader out of the payload. The caller releases it, or
    /// transfers it to the physical exchange. Repeated calls return `None`.
    pub(crate) fn take_queued_input(&self) -> Option<InputReferenceGuard> {
        self.queued_input
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }

    /// The ownership clone carried by a dispatched grant, so the input-byte
    /// reservation outlives the engine ticket and the coordinator.
    pub(crate) fn ownership_clone(&self) -> Arc<ExecutionOwnership> {
        Arc::clone(&self._ownership)
    }
}

/// The engine adapter. It holds only weak/leaf references: capacity is a
/// registry leaf read, and the invocation shared is weak so a ticket cannot
/// keep its own owner alive.
struct QueueDispatch {
    capacity: Arc<CapacityRegistry>,
    shared: Weak<InvocationShared>,
    control: Arc<OnceLock<Arc<WorkerControl>>>,
}

impl QueueDispatch {
    fn conclude(
        &self,
        ticket: &SchedulingTicket,
        task: &QueuedTicket,
        answer: Arc<TerminalAnswer>,
    ) {
        drop(task.take_queued_input());
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        let waiters =
            shared.conclude_queued_terminal(&ticket.id.execution_id, ticket.id.attempt, &answer);
        for waiter in waiters {
            let _ = waiter.send(Arc::clone(&answer));
        }
    }
}

impl EngineDispatch<QueuedTicket> for QueueDispatch {
    fn try_acquire(
        &self,
        ticket: &SchedulingTicket,
    ) -> Result<Option<DispatchLease>, LifecycleError> {
        let control = self.control.get().cloned();
        // The release callback wakes the worker so a capacity opening is
        // observed without a timer. It never takes the engine gate.
        Ok(self.capacity.try_acquire(&ticket.generation, move || {
            if let Some(control) = control {
                control.wake();
            }
        }))
    }

    fn submit(
        &self,
        ticket: &SchedulingTicket,
        task: Arc<QueuedTicket>,
        lease: DispatchLease,
    ) -> Result<(), SubmitFailure<QueuedTicket>> {
        let Some(shared) = self.shared.upgrade() else {
            // No execution owner remains: nothing can consume a grant. The
            // engine drops the payload and its ownership clone.
            drop(lease);
            return Ok(());
        };
        match shared.prepare_queued_attempt(&ticket.id.execution_id, ticket.id.attempt, &task) {
            PreparedQueuedAttempt::Stale => {
                // The record settled, advanced or expired after the engine
                // committed this ticket. The queued reader was released by
                // `prepare_queued_attempt`; the lease is not needed.
                drop(lease);
                Ok(())
            }
            PreparedQueuedAttempt::Refused(error) => {
                drop(lease);
                let answer = Arc::new(TerminalAnswer::error(
                    "INPUT_CAPACITY_EXHAUSTED",
                    error.message().to_string(),
                    None,
                ));
                // Java `failInputPreparation` completes through the shared
                // attempt-completion path, so the retry policy sees this warm
                // refusal exactly like any other failed attempt.
                let waiters = shared.complete_callback(
                    &ticket.id.execution_id,
                    Some(ticket.id.attempt),
                    &answer,
                );
                for waiter in waiters {
                    let _ = waiter.send(Arc::clone(&answer));
                }
                Ok(())
            }
            PreparedQueuedAttempt::Grant(physical_input) => {
                let ownership = task.ownership_clone();
                match task.grant_tx.try_send(QueuedGrant {
                    attempt: ticket.id.attempt,
                    lease,
                    physical_input,
                    ownership,
                }) {
                    Ok(()) => Ok(()),
                    Err(mpsc::error::TrySendError::Closed(grant)) => {
                        // The coordinator already exited. Release the physical
                        // reader, lease and ownership clone outside every lock.
                        drop(grant.physical_input);
                        drop(grant.lease);
                        drop(grant.ownership);
                        Ok(())
                    }
                    Err(mpsc::error::TrySendError::Full(grant)) => {
                        // Unreachable on a legal admission: every buffered grant
                        // owns one counted reader and the channel capacity equals
                        // the reader cap. Fail closed instead of stranding an
                        // unguarded grant.
                        drop(grant.physical_input);
                        drop(grant.ownership);
                        Err(SubmitFailure {
                            task,
                            lease: grant.lease,
                            error: Box::new(LifecycleFailure(
                                "queue grant channel full".to_string(),
                            )),
                        })
                    }
                }
            }
        }
    }

    fn expired(&self, ticket: &SchedulingTicket, task: Arc<QueuedTicket>) {
        // This build never sets a queue deadline; the callback is implemented
        // for the engine contract and settles once if it ever fires.
        self.conclude(
            ticket,
            &task,
            Arc::new(TerminalAnswer::error(
                "QUEUE_TIMEOUT",
                "Queue wait exceeded".to_string(),
                None,
            )),
        );
    }

    fn removed(&self, ticket: &SchedulingTicket, task: Arc<QueuedTicket>) {
        let message = format!(
            "Function '{}' was removed before queued execution could run",
            ticket.generation.function
        );
        self.conclude(
            ticket,
            &task,
            Arc::new(TerminalAnswer::error("FUNCTION_REMOVED", message, None)),
        );
    }

    fn rejected(&self, ticket: &SchedulingTicket, task: Arc<QueuedTicket>, error: &LifecycleError) {
        self.conclude(
            ticket,
            &task,
            Arc::new(TerminalAnswer::error(
                "DISPATCH_REJECTED",
                error.to_string(),
                None,
            )),
        );
    }
}

/// The module-owned engine and its one worker. `AppState` owns this strongly;
/// `InvocationShared` keeps only a weak edge so no ownership cycle can form.
pub(crate) struct QueueRuntime {
    engine: Arc<SchedulerEngine<QueuedTicket>>,
    worker: tokio::sync::Mutex<Option<SchedulerWorker<QueuedTicket>>>,
    sequence: AtomicI64,
}

impl QueueRuntime {
    pub(crate) fn start(
        shared: &Arc<InvocationShared>,
        capacity: Arc<CapacityRegistry>,
    ) -> Result<Arc<Self>, QueueError> {
        let control: Arc<OnceLock<Arc<WorkerControl>>> = Arc::new(OnceLock::new());
        let dispatch = Box::new(QueueDispatch {
            capacity: Arc::clone(&capacity),
            shared: Arc::downgrade(shared),
            control: Arc::clone(&control),
        });
        let engine_capacity = Arc::clone(&capacity);
        let engine = Arc::new(SchedulerEngine::new(
            DEFAULT_MAX_PENDING,
            // The async-only artifact registers only the per-function strategy.
            StrategyKind::PerFunction,
            engine_capacity,
            dispatch,
            Arc::new(Instant::now),
        ));
        let _ = control.set(engine.worker_control());
        // A capacity opening (a release or a PATCH that raises concurrency)
        // must end the blocked-generation park immediately, not wait for the
        // 50 ms safety timer. The weak engine reference avoids a capacity ->
        // engine -> capacity cycle.
        let weak_engine = Arc::downgrade(&engine);
        capacity.add_capacity_listener(move |_function| {
            if let Some(engine) = weak_engine.upgrade() {
                engine.signal();
            }
        });
        let worker = SchedulerWorker::start(Arc::clone(&engine)).map_err(QueueError::Worker)?;
        let runtime = Arc::new(Self {
            engine,
            worker: tokio::sync::Mutex::new(Some(worker)),
            sequence: AtomicI64::new(0),
        });
        shared.install_queue_runtime(Arc::downgrade(&runtime));
        Ok(runtime)
    }

    /// Admits one ticket into the engine. On refusal the still-owned queued
    /// reader is returned to the caller for rollback.
    pub(crate) fn enqueue(
        &self,
        execution_id: &str,
        attempt: i32,
        generation: FunctionGeneration,
        not_before: Instant,
        ticket: QueuedTicket,
        per_function_cap: usize,
    ) -> Result<(), Option<InputReferenceGuard>> {
        let sequence = self.sequence.fetch_add(1, Ordering::SeqCst);
        let ticket_id = TicketId::new(execution_id, attempt)
            .expect("an admitted execution id and positive attempt are valid");
        let scheduling = SchedulingTicket::new(
            ticket_id,
            generation,
            sequence,
            Instant::now(),
            not_before,
            None,
        )
        .expect("the sequence counter is non-negative");
        match self.engine.enqueue(
            PendingEntry::new(scheduling, Arc::new(ticket)),
            per_function_cap,
        ) {
            Ok(()) => Ok(()),
            Err(entry) => {
                let guard = entry.payload.take_queued_input();
                drop(entry);
                Err(guard)
            }
        }
    }

    /// Advisory pre-admission check, matching `EngineInvocationEnqueuer.isQueueFull`.
    pub(crate) fn is_queue_full(&self, function: &str) -> bool {
        self.engine
            .queue_cap(function)
            .is_some_and(|cap| self.engine.reserved_count_for(function) >= cap)
    }

    pub(crate) fn remove_execution(&self, execution_id: &str) {
        self.engine.remove_execution(execution_id);
    }

    /// Removes exactly one pending or claimed ticket, leaving a newer attempt
    /// of the same execution intact.
    pub(crate) fn remove_ticket(&self, execution_id: &str, attempt: i32) {
        if let Ok(id) = TicketId::new(execution_id, attempt) {
            self.engine.remove(&id);
        }
    }

    /// Removes tickets of `function` whose generation is no longer active. A
    /// delayed deletion notification must not withdraw a replacement
    /// generation's queued work.
    pub(crate) fn remove_inactive_for(&self, function: &str) {
        self.engine.remove_inactive_for(function);
    }

    /// Permanent stop: removes pending work, wakes the worker and refuses all
    /// future admission. Must run after invocation admission is closed.
    pub(crate) fn dispose(&self) {
        self.engine.dispose();
    }

    /// Closes the owned worker. The worker stays in the option across a
    /// cancelled close, so a retry awaits the same task; it is never taken out
    /// of the mutex and lost.
    pub(crate) async fn close(&self) -> Result<(), WorkerError> {
        let mut worker = self.worker.lock().await;
        match worker.as_mut() {
            Some(worker) => worker.close().await,
            None => Ok(()),
        }
    }

    pub(crate) fn snapshot(&self) -> EngineQueueSnapshot {
        self.engine.snapshot_queues()
    }

    /// Maintained per-function reservation counts (pending + claimed +
    /// submitting), cloned once under the engine gate. No ticket enumeration.
    pub(crate) fn reserved_counts(&self) -> HashMap<String, usize> {
        self.engine.reserved_counts()
    }

    /// Strategies registered by this artifact. The async-only artifact registers
    /// only the per-function strategy.
    pub(crate) fn registered_strategy_ids(&self) -> &'static [StrategyKind] {
        const REGISTERED: [StrategyKind; 1] = [StrategyKind::PerFunction];
        &REGISTERED
    }

    pub(crate) fn active_strategy_id(&self) -> &'static str {
        self.engine.active_strategy().id()
    }

    pub(crate) fn public_snapshot(&self) -> QueueSnapshot {
        let snapshot = self.engine.snapshot_queues();
        QueueSnapshot {
            pending: snapshot.pending,
            claimed: snapshot.claimed,
            submitting: snapshot.submitting,
            delayed: snapshot.delayed,
        }
    }
}

#[cfg(test)]
#[path = "../tests/support/async_queue_root_review.rs"]
mod async_queue_root_review;
