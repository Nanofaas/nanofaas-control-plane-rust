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

#[cfg(feature = "sync-queue")]
use crate::capacity::SyncQueueMetric;
use crate::capacity::{CapacityRegistry, DispatchLease};
#[cfg(feature = "sync-queue")]
use crate::config::AdmissionProfile;
use crate::config::Config;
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
#[cfg(feature = "sync-queue")]
use crate::sync_queue::{self, SyncQueueModule, SyncQueueRejectReason, SyncQueueRejection};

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
    #[cfg(feature = "sync-queue")]
    Sync(String),
}

impl std::fmt::Display for QueueError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Worker(error) => write!(formatter, "scheduler worker failed to start: {error:?}"),
            #[cfg(feature = "sync-queue")]
            Self::Sync(message) => formatter.write_str(message),
        }
    }
}

/// A sync gateway refusal. `Rejected` carries a source rejection reason and
/// feeds the sync reason counters; `Refused` is a stale generation or an
/// arithmetic failure and is not counted as a sync rejection.
#[cfg(feature = "sync-queue")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncEnqueueError {
    Rejected(SyncQueueRejection),
    Refused,
}

#[cfg(feature = "sync-queue")]
impl From<SyncQueueRejection> for SyncEnqueueError {
    fn from(rejection: SyncQueueRejection) -> Self {
        Self::Rejected(rejection)
    }
}

/// Strategies registered by the actual modules.
#[cfg(all(feature = "async-queue", feature = "sync-queue"))]
const REGISTERED_STRATEGIES: [StrategyKind; 2] =
    [StrategyKind::PerFunction, StrategyKind::SharedQueue];
#[cfg(all(feature = "async-queue", not(feature = "sync-queue")))]
const REGISTERED_STRATEGIES: [StrategyKind; 1] = [StrategyKind::PerFunction];
#[cfg(all(feature = "sync-queue", not(feature = "async-queue")))]
const REGISTERED_STRATEGIES: [StrategyKind; 1] = [StrategyKind::SharedQueue];

fn strategy_from_id(id: &str) -> StrategyKind {
    if id == "shared-queue" {
        StrategyKind::SharedQueue
    } else {
        StrategyKind::PerFunction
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

/// Records one sync throughput sample when `submit` settles. Created on entry
/// and recorded on drop, so every return path (stale, refused, warm, grant
/// failure) and panic unwinding sample after the whole submit body — including
/// any retry synchronously published by a warm callback — and before the
/// engine's `finish_submit`. Only attached under immutable `SYNC_QUEUE`.
#[cfg(feature = "sync-queue")]
struct SubmitSample<'a> {
    sync: &'a SyncQueueModule,
    function: &'a str,
}

#[cfg(feature = "sync-queue")]
impl Drop for SubmitSample<'_> {
    fn drop(&mut self) {
        self.sync
            .record_dispatched(self.function, sync_queue::epoch_now());
    }
}

/// The engine adapter. It holds only weak/leaf references: capacity is a
/// registry leaf read, and the invocation shared is weak so a ticket cannot
/// keep its own owner alive.
struct QueueDispatch {
    capacity: Arc<CapacityRegistry>,
    shared: Weak<InvocationShared>,
    control: Arc<OnceLock<Arc<WorkerControl>>>,
    /// Present only in the immutable `SYNC_QUEUE` profile, where every engine
    /// ticket is sync-origin. Runtime deactivation does not change that.
    #[cfg(feature = "sync-queue")]
    sync: Option<Arc<SyncQueueModule>>,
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
        // The sample is recorded when this guard drops, after the entire submit
        // body and on every return/panic path. Physical HTTP completion and
        // callback are not the sample boundary.
        #[cfg(feature = "sync-queue")]
        let _sample = self.sync.as_deref().map(|sync| SubmitSample {
            sync,
            function: &ticket.generation.function,
        });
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
        // The sync gateway publishes `now + max-queue-wait` as the ticket
        // deadline; per-function admission has none. Settle once on expiry.
        self.conclude(
            ticket,
            &task,
            Arc::new(TerminalAnswer::timeout(
                "QUEUE_TIMEOUT",
                "Queue wait exceeded".to_string(),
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
    #[cfg(feature = "sync-queue")]
    capacity: Arc<CapacityRegistry>,
    #[cfg(feature = "sync-queue")]
    sync: Option<Arc<SyncQueueModule>>,
    #[cfg(feature = "sync-queue")]
    profile: crate::config::AdmissionProfile,
}

impl QueueRuntime {
    pub(crate) fn start(
        shared: &Arc<InvocationShared>,
        capacity: Arc<CapacityRegistry>,
        config: &Config,
    ) -> Result<Arc<Self>, QueueError> {
        #[cfg(feature = "sync-queue")]
        let sync = Some(
            SyncQueueModule::new(config, config.admission_profile)
                .map_err(|error| QueueError::Sync(error.to_string()))?,
        );
        let control: Arc<OnceLock<Arc<WorkerControl>>> = Arc::new(OnceLock::new());
        // Only the immutable `SYNC_QUEUE` profile has a production estimator
        // writer and reader; FUNCTION_QUEUE and DIRECT tickets never sample.
        #[cfg(feature = "sync-queue")]
        let observer = if config.admission_profile == AdmissionProfile::SyncQueue {
            sync.clone()
        } else {
            None
        };
        let dispatch = Box::new(QueueDispatch {
            capacity: Arc::clone(&capacity),
            shared: Arc::downgrade(shared),
            control: Arc::clone(&control),
            #[cfg(feature = "sync-queue")]
            sync: observer,
        });
        let engine_capacity = Arc::clone(&capacity);
        // The sync profile's own max-depth is the engine-wide hard reservation
        // cap; every other profile keeps the existing 10,000 backstop.
        #[cfg(feature = "sync-queue")]
        let max_pending = if config.admission_profile == AdmissionProfile::SyncQueue {
            config.sync_queue.max_depth.max(1) as usize
        } else {
            DEFAULT_MAX_PENDING
        };
        #[cfg(not(feature = "sync-queue"))]
        let max_pending = DEFAULT_MAX_PENDING;
        let initial_strategy = strategy_from_id(&config.initial_strategy);
        let engine = Arc::new(SchedulerEngine::new_with_profile(
            max_pending,
            initial_strategy,
            engine_capacity,
            dispatch,
            Arc::new(Instant::now),
            config.metrics_profile,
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
            #[cfg(feature = "sync-queue")]
            capacity,
            #[cfg(feature = "sync-queue")]
            sync,
            #[cfg(feature = "sync-queue")]
            profile: config.admission_profile,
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
        self.enqueue_ticket(
            execution_id,
            attempt,
            generation,
            not_before,
            None,
            ticket,
            per_function_cap,
        )
    }

    /// Admits one ticket with an optional queue deadline. Expiry/removal before
    /// submit is not an estimator sample; the sample is taken by the adapter's
    /// submit settlement.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn enqueue_ticket(
        &self,
        execution_id: &str,
        attempt: i32,
        generation: FunctionGeneration,
        not_before: Instant,
        queue_deadline: Option<Instant>,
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
            queue_deadline,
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

    /// Reserved tickets (pending, claimed and submitting) for the depth gauges.
    #[cfg(feature = "sync-queue")]
    pub(crate) fn reserved_total(&self) -> usize {
        self.engine.reserved_count_total()
    }

    #[cfg(feature = "sync-queue")]
    pub(crate) fn sync_enabled(&self) -> bool {
        self.sync.as_ref().is_some_and(|module| module.enabled())
    }

    #[cfg(feature = "sync-queue")]
    pub(crate) fn sync_retry_after_seconds(&self) -> i32 {
        self.sync
            .as_ref()
            .map_or(2, |module| module.retry_after_seconds())
    }

    /// Fresh sync/async gateway admission under the immutable `SYNC_QUEUE`
    /// profile. The capacity generation is resolved by name at ticket
    /// publication; a queued request never creates standalone capacity.
    #[cfg(feature = "sync-queue")]
    pub(crate) fn sync_enqueue_fresh(
        &self,
        execution_id: &str,
        attempt: i32,
        function: &str,
        queue_size: i32,
        ticket: QueuedTicket,
    ) -> Result<(), SyncEnqueueError> {
        let Some(module) = &self.sync else {
            return Err(SyncEnqueueError::Refused);
        };
        // Java captures the current identity before evaluating admission;
        // absence is reported only after the policy, and enqueue rechecks it.
        let generation = self.capacity.active_generation(function);
        let now = Instant::now();
        // Java `EngineSyncQueueGateway.doEnqueueOrThrow` computes the queue
        // deadline before evaluating admission, so an arithmetic overflow is a
        // generic failure that wins over a policy refusal.
        let Some(deadline) =
            sync_queue::queue_deadline(now, module.runtime_snapshot().max_queue_wait_nanos)
        else {
            return Err(SyncEnqueueError::Refused);
        };
        let depth = self.engine.pending_depth();
        let now_epoch = sync_queue::epoch_now();
        if let Err(reason) = module.evaluate(function, depth, now_epoch) {
            return Err(self.reject(function, reason));
        }
        let Some(generation) = generation else {
            return Err(self.reject(function, SyncQueueRejectReason::Depth));
        };
        let cap = queue_size.max(1) as usize;
        match self.enqueue_ticket(
            execution_id,
            attempt,
            generation,
            now,
            Some(deadline),
            ticket,
            cap,
        ) {
            Ok(()) => {
                self.capacity
                    .record_sync_metric(function, SyncQueueMetric::Admitted);
                Ok(())
            }
            Err(_) => Err(self.reject(function, SyncQueueRejectReason::Depth)),
        }
    }

    /// Queued retry publication. The logical generation must remain current;
    /// a delayed retry that would reach its queue deadline is refused as
    /// TIMEOUT, preserving the prior answer. Arithmetic overflow is a generic
    /// refusal, not a sync rejection.
    #[cfg(feature = "sync-queue")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn sync_enqueue_retry(
        &self,
        execution_id: &str,
        attempt: i32,
        function: &str,
        queue_size: i32,
        logical_generation: u64,
        not_before: Instant,
        ticket: QueuedTicket,
    ) -> Result<(), SyncEnqueueError> {
        let Some(module) = &self.sync else {
            return Err(SyncEnqueueError::Refused);
        };
        let Ok(generation) = FunctionGeneration::new(function, logical_generation) else {
            return Err(SyncEnqueueError::Refused);
        };
        if !self.capacity.is_active(&generation) {
            return Err(SyncEnqueueError::Refused);
        }
        let now = Instant::now();
        let Some(deadline) =
            sync_queue::queue_deadline(now, module.runtime_snapshot().max_queue_wait_nanos)
        else {
            return Err(SyncEnqueueError::Refused);
        };
        if not_before > now && not_before >= deadline {
            return Err(self.reject(function, SyncQueueRejectReason::Timeout));
        }
        let depth = self.engine.pending_depth();
        let now_epoch = sync_queue::epoch_now();
        if let Err(reason) = module.evaluate(function, depth, now_epoch) {
            return Err(self.reject(function, reason));
        }
        let cap = queue_size.max(1) as usize;
        match self.enqueue_ticket(
            execution_id,
            attempt,
            generation,
            not_before,
            Some(deadline),
            ticket,
            cap,
        ) {
            Ok(()) => {
                self.capacity
                    .record_sync_metric(function, SyncQueueMetric::Admitted);
                Ok(())
            }
            Err(_) => Err(self.reject(function, SyncQueueRejectReason::Depth)),
        }
    }

    #[cfg(feature = "sync-queue")]
    pub(crate) fn function_removed(&self, function: &str) {
        if let Some(module) = &self.sync {
            module.remove_function_state(function);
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

    /// Closes the owned worker and the sync maintenance task. Both stay in
    /// their slots across a cancelled close, so a retry awaits the same task.
    pub(crate) async fn close(&self) -> Result<(), WorkerError> {
        let mut failure = None;
        {
            let mut worker = self.worker.lock().await;
            if let Some(worker) = worker.as_mut()
                && let Err(error) = worker.close().await
            {
                failure = Some(error);
            }
        }
        #[cfg(feature = "sync-queue")]
        if let Some(sync) = &self.sync
            && let Err(message) = sync.close().await
            && failure.is_none()
        {
            failure = Some(WorkerError::Join(message));
        }
        failure.map_or(Ok(()), Err)
    }

    pub(crate) fn snapshot(&self) -> EngineQueueSnapshot {
        self.engine.snapshot_queues()
    }

    /// Maintained per-function reservation counts (pending + claimed +
    /// submitting), cloned once under the engine gate. No ticket enumeration.
    pub(crate) fn reserved_counts(&self) -> HashMap<String, usize> {
        self.engine.reserved_counts()
    }

    /// Strategies registered by the actual modules.
    pub(crate) fn registered_strategy_ids(&self) -> &'static [StrategyKind] {
        &REGISTERED_STRATEGIES
    }

    #[cfg(feature = "sync-queue")]
    fn reject(&self, function: &str, reason: SyncQueueRejectReason) -> SyncEnqueueError {
        let retry_after_seconds = self.sync_retry_after_seconds();
        self.capacity
            .record_sync_metric(function, SyncQueueMetric::Rejected(reason));
        SyncEnqueueError::Rejected(SyncQueueRejection {
            reason,
            retry_after_seconds,
        })
    }

    /// Sync depth gauge: reservations under SYNC_QUEUE, zero elsewhere.
    #[cfg(feature = "sync-queue")]
    pub(crate) fn sync_depth(&self) -> usize {
        if self.profile == AdmissionProfile::SyncQueue {
            self.reserved_total()
        } else {
            0
        }
    }

    /// Lazy switch-outcome counts: committed, noop, refused.
    pub(crate) fn switch_counts(&self) -> [u64; 3] {
        self.engine.switch_counts()
    }

    pub(crate) fn switch_timer_snapshot(&self) -> crate::timer::TimerSnapshot {
        self.engine.switch_timer_snapshot()
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn switch_strategy(&self, target: StrategyKind) -> Result<(), String> {
        self.engine
            .switch_to(target)
            .map(|_| ())
            .map_err(|error| error.to_string())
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

#[cfg(all(test, feature = "sync-queue"))]
#[path = "../tests/support/sync_submit_root_review.rs"]
mod sync_submit_root_review;
