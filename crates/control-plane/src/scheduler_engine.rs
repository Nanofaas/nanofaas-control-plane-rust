#![cfg_attr(not(test), allow(dead_code))]
//! Private scheduling engine shared by the queue modules.
//!
//! Compiled for either queue feature and for unit tests. The engine provides a
//! synchronous bounded pass and its idle budget; `scheduler_worker` owns the
//! Tokio task and its start/close lifecycle. The engine owns only wake and
//! single-worker control, never a `JoinHandle`.
//!
//! Private hot switching rebuilds a closed-enum candidate under the gate,
//! commits `(index, epoch)` atomically, and fences provisional claims.
//! Public runtime-config HTTP belongs to its separate module. The two index
//! policies are closed constructor choices, not an extensible strategy registry.
//!
//! # Lock ownership
//!
//! One `Mutex<EngineState<T>>` is the engine gate. It owns the pending-work store, the
//! selected index, the delayed/deadline sets, the per-execution ticket lookup, blocked
//! and yielding generations, per-name queue caps and the draining set. All store, index
//! and bookkeeping mutation happens under that gate.
//!
//! The only lock ever taken while holding the gate is a capacity-registry entry read
//! (`CapacityRegistry::is_active` / `can_dispatch`), used for admission and as the
//! selection runnable predicate. Capacity callbacks and capacity release callbacks fire
//! only after the registry entry lock is released, so `gate -> capacity entry` is the one
//! outward edge and it cannot close a cycle. Lease acquisition, `submit`, `expired`,
//! `removed`, `rejected`, drain listeners and switch observers all run outside the gate.
//! Owned entries and payloads are returned from the gate and dropped/callback-delivered
//! after it is released; no payload is dropped under the gate by design. A switch rebuild
//! runs under the gate without lifecycle callbacks; the superseded index owns ordering
//! metadata only and is dropped after the gate is released.
//!
//! # Ticket sequences
//!
//! Tickets arrive with their admission sequence already minted by the caller's ticket
//! source. Legal tickets therefore carry globally unique sequences, as in the source.
//! The deadline set is ordered by `(deadline, sequence)` like Java; the native key adds
//! the ticket identity as a defensive tie-break so distinct tickets are never collapsed
//! when an illegal duplicate sequence is supplied. No external compatibility claim is
//! made for duplicate ticket identities or duplicate sequences.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::error::Error;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use crate::capacity::{CapacityRegistry, DispatchLease};
use crate::config::MetricsProfile;
use crate::pending_work::{PendingEntry, PendingWorkStore};
use crate::scheduler::{
    FunctionGeneration, IndexError, PerFunctionIndex, SchedulingIndex, SchedulingTicket,
    SharedQueueIndex, TicketId,
};
use crate::timer::{TimerSnapshot, TimerState, wall_clock_millis};

/// Safety bound for an idle park with nothing pending.
pub(crate) const EMPTY_QUEUE_AWAIT_MS: u64 = 500;
/// Safety bound for an idle park with work no generation can currently take.
pub(crate) const CAPACITY_BLOCKED_AWAIT_MS: u64 = 50;
/// Queue deadlines reaped per pass, so a burst of expiries cannot starve dispatch.
const MAX_EXPIRED_PER_PASS: usize = 64;
/// Delayed tickets promoted per pass.
const MAX_PROMOTED_PER_PASS: usize = 64;
/// Total reservations one switch may rebuild, including claimed/submitting/delayed.
pub(crate) const MAX_SWITCH_REBUILD_TICKETS: usize = 10_000;
/// Monotonic budget for one rebuild, checked before each pending entry is processed.
pub(crate) const SWITCH_BUDGET_MS: u64 = 50;

/// Internal lifecycle failure. Fallible lifecycle seams use `Result` in Rust.
#[derive(Debug)]
pub(crate) struct LifecycleFailure(pub(crate) String);

impl std::fmt::Display for LifecycleFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for LifecycleFailure {}

pub(crate) type LifecycleError = Box<dyn Error + Send + Sync>;

/// A failed submit: the transport returns the task and the still-owned lease so the
/// engine can release the lease before the `rejected` notification.
pub(crate) struct SubmitFailure<T> {
    pub(crate) task: Arc<T>,
    pub(crate) lease: DispatchLease,
    pub(crate) error: LifecycleError,
}

/// Minimal lifecycle seam. Every method is called outside the engine gate.
pub(crate) trait EngineDispatch<T>: Send + Sync {
    /// Acquire the attempt's capacity lease outside the gate. `Ok(None)` means capacity
    /// is currently unavailable; `Err` is a lifecycle callout failure.
    fn try_acquire(
        &self,
        ticket: &SchedulingTicket,
    ) -> Result<Option<DispatchLease>, LifecycleError>;

    /// Hand the committed attempt and its lease to the transport. On success the
    /// transport owns the lease; on failure it returns the task and lease.
    fn submit(
        &self,
        ticket: &SchedulingTicket,
        task: Arc<T>,
        lease: DispatchLease,
    ) -> Result<(), SubmitFailure<T>>;

    /// The ticket waited past its queue deadline and was dropped before dispatch.
    fn expired(&self, ticket: &SchedulingTicket, task: Arc<T>);

    /// Admitted work the engine lost to an out-of-band removal.
    fn removed(&self, ticket: &SchedulingTicket, task: Arc<T>);

    /// A committed submit failed; the engine has already released the lease.
    fn rejected(&self, ticket: &SchedulingTicket, task: Arc<T>, error: &LifecycleError);
}

/// Closed constructor choice between the two accepted index policies. There is no string
/// parser or fallback in this increment, so an unknown name cannot reach the gate or the
/// switch observer. A future public runtime-config seam must validate before either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StrategyKind {
    PerFunction,
    SharedQueue,
}

impl StrategyKind {
    /// Java `SchedulingStrategy.id()` value used as the `scheduler_active`
    /// strategy tag.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn id(self) -> &'static str {
        match self {
            Self::PerFunction => "per-function",
            Self::SharedQueue => "shared-queue",
        }
    }
}

/// Outcome reported to the switch observer. Refused switches also return an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SwitchOutcome {
    Committed,
    Noop,
    Refused,
}

/// Pre-commit refusal reasons, mirroring the source switch exception reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SwitchError {
    Preparation,
    TemporaryCap,
    Timeout,
}

impl std::fmt::Display for SwitchError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Preparation => formatter.write_str("scheduler preparation failed"),
            Self::TemporaryCap => formatter.write_str("too much reserved work to switch scheduler"),
            Self::Timeout => formatter.write_str("scheduler preparation outran its budget"),
        }
    }
}

impl Error for SwitchError {}

/// Best-effort switch observation. Called outside the gate after the outcome is fixed.
pub(crate) type SwitchObserver = Arc<dyn Fn(StrategyKind, SwitchOutcome, Duration) + Send + Sync>;

/// Authoritative switch accounting: lazy outcome counts plus the original
/// `scheduler_switch_duration` timer. Kept separate from the observer so a
/// replaced or panicking observer cannot affect the timer.
struct SwitchMetrics {
    counts: [u64; 3],
    timer: TimerState,
}

/// Point-in-time queue population. Counts are taken under the gate; this is an exact
/// native observation, not Java's lock-free advisory fast path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EngineQueueSnapshot {
    pub(crate) pending: usize,
    pub(crate) claimed: usize,
    pub(crate) submitting: usize,
    pub(crate) delayed: usize,
    pub(crate) per_generation: HashMap<FunctionGeneration, usize>,
}

/// Retained engine bookkeeping, exposed for zero-retention tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct EngineMetadataCounts {
    pub(crate) index: usize,
    pub(crate) delayed: usize,
    pub(crate) deadlines: usize,
    pub(crate) tracked_executions: usize,
}

type DrainListener = Arc<dyn Fn(&str) + Send + Sync>;

/// Shared wake/running control for the one caller-owned worker of this engine.
/// The engine owns this control but never the worker's `JoinHandle`; the worker task
/// owns an `Arc<SchedulerEngine>` and clears `running` when it actually exits.
pub(crate) struct WorkerControl {
    notify: Notify,
    sequence: AtomicU64,
    running: AtomicBool,
}

impl WorkerControl {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            notify: Notify::new(),
            sequence: AtomicU64::new(0),
            running: AtomicBool::new(false),
        })
    }

    /// Advance the monotonic wake sequence and wake a registered parker.
    pub(crate) fn wake(&self) {
        self.sequence.fetch_add(1, AtomicOrdering::SeqCst);
        self.notify.notify_waiters();
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.sequence.load(AtomicOrdering::SeqCst)
    }

    pub(crate) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    /// Claims single-worker ownership. Fails while a previous run has not actually
    /// exited, including while a close is awaiting its join.
    pub(crate) fn try_begin(&self) -> bool {
        self.running
            .compare_exchange(false, true, AtomicOrdering::SeqCst, AtomicOrdering::SeqCst)
            .is_ok()
    }

    /// Called only when the worker task future is dropped, so `running` stays set until
    /// the old run actually exits.
    pub(crate) fn finish(&self) {
        self.running.store(false, AtomicOrdering::SeqCst);
    }

    pub(crate) fn is_running(&self) -> bool {
        self.running.load(AtomicOrdering::SeqCst)
    }
}

pub(crate) struct SchedulerEngine<T> {
    gate: Mutex<EngineState<T>>,
    capacity: Arc<CapacityRegistry>,
    dispatch: Box<dyn EngineDispatch<T> + Send + Sync>,
    now: Arc<dyn Fn() -> Instant + Send + Sync>,
    worker: Arc<WorkerControl>,
    switch_observer: Mutex<Option<SwitchObserver>>,
    /// Fixed lazy switch-outcome cells and the authoritative switch-duration
    /// timer. Both are updated after the gate is released, independently of the
    /// replaceable/panicking observer.
    switch_metrics: Mutex<SwitchMetrics>,
    #[cfg(test)]
    passes: AtomicU64,
    #[cfg(all(
        test,
        feature = "runtime-config",
        feature = "async-queue",
        feature = "sync-queue"
    ))]
    pub(crate) before_switch: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

struct EngineState<T> {
    store: PendingWorkStore<Arc<T>>,
    /// Active strategy, index and epoch, replaced as one value under the gate.
    active: ActiveScheduler,
    deadlines: BTreeSet<DeadlineKey>,
    delayed: BTreeSet<DelayedKey>,
    blocked: HashSet<FunctionGeneration>,
    yielding_after_throw: Option<FunctionGeneration>,
    execution_tickets: HashMap<String, HashSet<TicketId>>,
    queue_caps: HashMap<String, usize>,
    draining: HashSet<String>,
    drain_listeners: Vec<DrainListener>,
    disposed: bool,
}

enum IndexChoice {
    PerFunction(PerFunctionIndex),
    SharedQueue(SharedQueueIndex),
}

impl IndexChoice {
    fn new(strategy: StrategyKind) -> Self {
        match strategy {
            StrategyKind::PerFunction => Self::PerFunction(PerFunctionIndex::new()),
            StrategyKind::SharedQueue => Self::SharedQueue(SharedQueueIndex::new()),
        }
    }

    fn strategy(&self) -> StrategyKind {
        match self {
            Self::PerFunction(_) => StrategyKind::PerFunction,
            Self::SharedQueue(_) => StrategyKind::SharedQueue,
        }
    }

    fn add(&mut self, ticket: SchedulingTicket) -> Result<(), IndexError> {
        match self {
            Self::PerFunction(index) => index.add(ticket),
            Self::SharedQueue(index) => index.add(ticket),
        }
    }

    fn remove(&mut self, id: &TicketId) {
        match self {
            Self::PerFunction(index) => index.remove(id),
            Self::SharedQueue(index) => index.remove(id),
        }
    }

    fn select<F>(&self, now: Instant, runnable: F) -> Option<SchedulingTicket>
    where
        F: FnMut(&FunctionGeneration) -> bool,
    {
        match self {
            Self::PerFunction(index) => index.select(now, runnable),
            Self::SharedQueue(index) => index.select(now, runnable),
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::PerFunction(index) => index.size(),
            Self::SharedQueue(index) => index.size(),
        }
    }
}

/// The active policy, its index and the epoch that dates provisional claims. Replaced
/// wholesale under the gate at a switch's commit point.
struct ActiveScheduler {
    index: IndexChoice,
    epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DeadlineKey {
    deadline: Instant,
    sequence: i64,
    id: TicketId,
}

impl DeadlineKey {
    fn from_ticket(ticket: &SchedulingTicket) -> Option<Self> {
        ticket.queue_deadline.map(|deadline| Self {
            deadline,
            sequence: ticket.sequence,
            id: ticket.id.clone(),
        })
    }
}

impl PartialOrd for DeadlineKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DeadlineKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.deadline
            .cmp(&other.deadline)
            .then_with(|| self.sequence.cmp(&other.sequence))
            .then_with(|| self.id.compare_for_scheduling(&other.id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DelayedKey {
    not_before: Instant,
    sequence: i64,
    id: TicketId,
}

impl DelayedKey {
    fn from_ticket(ticket: &SchedulingTicket) -> Self {
        Self {
            not_before: ticket.not_before,
            sequence: ticket.sequence,
            id: ticket.id.clone(),
        }
    }
}

impl PartialOrd for DelayedKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DelayedKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.not_before
            .cmp(&other.not_before)
            .then_with(|| self.sequence.cmp(&other.sequence))
            .then_with(|| self.id.compare_for_scheduling(&other.id))
    }
}

/// Java `String.compareTo` compares UTF-16 code units, not Rust's UTF-8 byte order.
struct Claim {
    ticket: SchedulingTicket,
    epoch: u64,
}

/// Aborts a provisional claim and yields the next selection away from its generation
/// unless the claim was explicitly settled first. Runs on early return and on unwind.
struct ClaimGuard<'a, T: Send + Sync + 'static> {
    engine: &'a SchedulerEngine<T>,
    ticket: SchedulingTicket,
    epoch: u64,
    settled: bool,
}

impl<T: Send + Sync + 'static> Drop for ClaimGuard<'_, T> {
    fn drop(&mut self) {
        if !self.settled {
            self.engine.abort_claim_and_yield(&self.ticket, self.epoch);
        }
    }
}

/// Always finishes a committed submit, including when the transport or the rejection
/// callout unwinds.
struct FinishGuard<'a, T: Send + Sync + 'static> {
    engine: &'a SchedulerEngine<T>,
    ticket: SchedulingTicket,
}

impl<T: Send + Sync + 'static> Drop for FinishGuard<'_, T> {
    fn drop(&mut self) {
        self.engine.finish_submit(&self.ticket);
    }
}

// The private switch, drain-listener and observation methods are exercised by
// the accepted test suite and retained for the later sync/hot-switch slice.
// The async-queue feature compiles this module into production without them.
#[cfg_attr(not(test), allow(dead_code))]
impl<T> SchedulerEngine<T>
where
    T: Send + Sync + 'static,
{
    pub(crate) fn new(
        max_pending: usize,
        strategy: StrategyKind,
        capacity: Arc<CapacityRegistry>,
        dispatch: Box<dyn EngineDispatch<T> + Send + Sync>,
        now: Arc<dyn Fn() -> Instant + Send + Sync>,
    ) -> Self {
        Self::new_with_profile(
            max_pending,
            strategy,
            capacity,
            dispatch,
            now,
            MetricsProfile::Basic,
        )
    }

    pub(crate) fn new_with_profile(
        max_pending: usize,
        strategy: StrategyKind,
        capacity: Arc<CapacityRegistry>,
        dispatch: Box<dyn EngineDispatch<T> + Send + Sync>,
        now: Arc<dyn Fn() -> Instant + Send + Sync>,
        profile: MetricsProfile,
    ) -> Self {
        Self {
            gate: Mutex::new(EngineState {
                store: PendingWorkStore::new(max_pending),
                active: ActiveScheduler {
                    index: IndexChoice::new(strategy),
                    epoch: 0,
                },
                deadlines: BTreeSet::new(),
                delayed: BTreeSet::new(),
                blocked: HashSet::new(),
                yielding_after_throw: None,
                execution_tickets: HashMap::new(),
                queue_caps: HashMap::new(),
                draining: HashSet::new(),
                drain_listeners: Vec::new(),
                disposed: false,
            }),
            capacity,
            dispatch,
            now,
            worker: WorkerControl::new(),
            switch_observer: Mutex::new(None),
            switch_metrics: Mutex::new(SwitchMetrics {
                counts: [0; 3],
                timer: TimerState::new(wall_clock_millis(), profile.is_detailed()),
            }),
            #[cfg(test)]
            passes: AtomicU64::new(0),
            #[cfg(all(
                test,
                feature = "runtime-config",
                feature = "async-queue",
                feature = "sync-queue"
            ))]
            before_switch: Mutex::new(None),
        }
    }

    /// Admits one owned entry. Refuses a disposed engine or a stale generation before
    /// recording cap metadata; the latest cap is recorded even when the global or
    /// per-function cap refuses the entry. A rejected entry is returned unchanged.
    // The rejected owned entry is returned unchanged so the caller can clean up outside
    // the gate; boxing it would add an allocation and hide that ownership transfer.
    #[allow(clippy::result_large_err)]
    pub(crate) fn enqueue(
        &self,
        entry: PendingEntry<Arc<T>>,
        per_function_cap: usize,
    ) -> Result<SchedulingTicket, PendingEntry<Arc<T>>> {
        assert!(per_function_cap > 0, "perFunctionCap must be positive");
        let now = (self.now)();
        let accepted = {
            let mut state = self.lock();
            let generation = entry.ticket.generation.clone();
            let function = generation.function.clone();
            if state.disposed || !self.capacity.is_active(&generation) {
                return Err(entry);
            }
            state.queue_caps.insert(function.clone(), per_function_cap);
            if state.store.reserved_count_for(&function) >= per_function_cap {
                return Err(entry);
            }
            let id = entry.ticket.id.clone();
            state.store.offer(entry)?;
            let ticket = state
                .store
                .get(&id)
                .expect("just-offered entry must be present")
                .ticket
                .clone();
            if state.index_eligible(&ticket, now).is_err() {
                let removed = state
                    .store
                    .remove(&id)
                    .expect("just-offered entry must be removable");
                // Mirror the source rollback: an index orphan with this id must not survive
                // the failed admission.
                state.retire(&ticket);
                return Err(removed);
            }
            state.track(&ticket);
            state.blocked.clear();
            ticket
        };
        self.worker.wake();
        Ok(accepted)
    }

    /// One synchronous bounded pass. Returns the idle park budget in milliseconds:
    /// 0 when the pass did work (or carried a claim), otherwise the 500/50 ms safety
    /// bound shortened by the next due deadline/delay.
    pub(crate) fn pass(&self) -> Result<u64, LifecycleError> {
        #[cfg(test)]
        self.passes.fetch_add(1, AtomicOrdering::SeqCst);
        let now = (self.now)();
        let expired;
        let promoted;
        let claim;
        {
            let mut state = self.lock();
            expired = state.reap_expired(now);
            promoted = state.promote_due(now);
            claim = state.select_and_claim(now, &self.capacity);
        }

        // The provisional claim must be guarded before any callback runs: a panicking
        // expiry notification below must not strand the selected claim.
        let mut claim_guard = claim.as_ref().map(|claim| ClaimGuard {
            engine: self,
            ticket: claim.ticket.clone(),
            epoch: claim.epoch,
            settled: false,
        });

        let had_expired = !expired.is_empty();
        let expired_panic = notify_all(expired.into_iter().map(|entry| {
            move || {
                let PendingEntry { ticket, payload } = entry;
                self.dispatch.expired(&ticket, payload);
            }
        }));
        if let Some(payload) = expired_panic {
            // `claim_guard` drops during unwinding and aborts the claim.
            resume_unwind(payload);
        }

        let budget = match claim {
            Some(claim) => {
                let guard = claim_guard.take().expect("claim guard for selected ticket");
                self.carry(claim, guard)?;
                0
            }
            None => {
                if had_expired || promoted > 0 {
                    0
                } else {
                    self.idle_budget_ms()
                }
            }
        };
        self.check_drained();
        Ok(budget)
    }

    /// Hot-switches the active index through the private engine control API.
    ///
    /// Same-strategy is a no-op that bypasses the cap and rebuild and does not wake the
    /// worker, as in the source. A committed or refused switch clears blocked generations
    /// and wakes the loop after the gate is released. Refusals leave the active pair and
    /// every reservation untouched. The observer runs outside the gate and is best-effort.
    pub(crate) fn switch_to(&self, target: StrategyKind) -> Result<SwitchOutcome, SwitchError> {
        #[cfg(all(
            test,
            feature = "runtime-config",
            feature = "async-queue",
            feature = "sync-queue"
        ))]
        {
            let before_switch = self.before_switch.lock().unwrap().take();
            if let Some(before_switch) = before_switch {
                before_switch();
            }
        }
        let started = (self.now)();
        let outcome;
        let mut refusal = None;
        let mut superseded = None;
        let mut wake = false;
        {
            let mut state = self.lock();
            if state.active.index.strategy() == target {
                outcome = SwitchOutcome::Noop;
            } else {
                match self.prepare_switch(&mut state, target) {
                    Ok(candidate) => {
                        let epoch = state.active.epoch.wrapping_add(1);
                        let previous = std::mem::replace(
                            &mut state.active,
                            ActiveScheduler {
                                index: candidate,
                                epoch,
                            },
                        );
                        state.blocked.clear();
                        superseded = Some(previous.index);
                        outcome = SwitchOutcome::Committed;
                        wake = true;
                    }
                    Err(error) => {
                        state.blocked.clear();
                        refusal = Some(error);
                        outcome = SwitchOutcome::Refused;
                        wake = true;
                    }
                }
            }
        }
        if wake {
            self.worker.wake();
        }
        // The superseded index owns ordering metadata only; dropping it outside the gate
        // keeps payload ownership out of the switch transaction.
        drop(superseded);
        let duration = (self.now)().saturating_duration_since(started);
        {
            // Same boundary as the observer: outside the gate, after the outcome
            // is fixed. A refused switch leaves active/reservations untouched.
            // The timer is authoritative independently of the observer.
            let index = match outcome {
                SwitchOutcome::Committed => 0,
                SwitchOutcome::Noop => 1,
                SwitchOutcome::Refused => 2,
            };
            let nanos = u64::try_from(duration.as_nanos())
                .unwrap_or(i64::MAX as u64)
                .min(i64::MAX as u64);
            let mut metrics = self
                .switch_metrics
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            metrics.counts[index] = metrics.counts[index].saturating_add(1);
            metrics.timer.record(nanos, wall_clock_millis());
        }
        if let Some(observer) = self.switch_observer() {
            let _ = catch_unwind(AssertUnwindSafe(move || {
                observer(target, outcome, duration)
            }));
        }
        match refusal {
            Some(error) => Err(error),
            None => Ok(outcome),
        }
    }

    /// Installs the best-effort switch observer. Replacing it is allowed; observation is
    /// never part of the switch's correctness transaction.
    pub(crate) fn set_switch_observer(&self, observer: SwitchObserver) {
        let previous = self
            .switch_observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .replace(observer);
        // Captured destructors may reenter the observer setter.
        drop(previous);
    }

    /// Lazy switch-outcome counts: committed, noop, refused. A zero cell has no
    /// exported series, matching the original observer's lazy registration.
    pub(crate) fn switch_counts(&self) -> [u64; 3] {
        self.switch_metrics
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .counts
    }

    /// Snapshot of the authoritative switch-duration timer. Scalar summary is
    /// copied; the histogram owner is cloned for rendering outside this lock.
    #[cfg_attr(
        not(any(feature = "async-queue", feature = "sync-queue")),
        allow(dead_code)
    )]
    pub(crate) fn switch_timer_snapshot(&self) -> TimerSnapshot {
        let wall_ms = wall_clock_millis();
        let mut metrics = self
            .switch_metrics
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        metrics.timer.snapshot(wall_ms)
    }

    pub(crate) fn active_strategy(&self) -> StrategyKind {
        self.lock().active.index.strategy()
    }

    pub(crate) fn active_epoch(&self) -> u64 {
        self.lock().active.epoch
    }

    fn switch_observer(&self) -> Option<SwitchObserver> {
        self.switch_observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Under the gate. Builds a candidate from pending work in stable sequence order.
    /// Claimed/submitting tickets are absent from the snapshot but still count toward the
    /// total reserved cap. Delayed tickets are excluded by their actual delayed-set
    /// membership, not by a fresh `notBefore > now` comparison, so due-but-unpromoted
    /// tickets keep the bounded promotion path. The deadline is created after the
    /// snapshot and candidate creation and checked before each entry is processed.
    fn prepare_switch(
        &self,
        state: &mut EngineState<T>,
        target: StrategyKind,
    ) -> Result<IndexChoice, SwitchError> {
        if state.store.reserved_count() > MAX_SWITCH_REBUILD_TICKETS {
            return Err(SwitchError::TemporaryCap);
        }
        let pending = state.store.snapshot_pending();
        let mut candidate = IndexChoice::new(target);
        let deadline = (self.now)() + Duration::from_millis(SWITCH_BUDGET_MS);
        for (rebuilt, entry) in pending.into_iter().enumerate() {
            if rebuilt == MAX_SWITCH_REBUILD_TICKETS {
                return Err(SwitchError::TemporaryCap);
            }
            if (self.now)() >= deadline {
                return Err(SwitchError::Timeout);
            }
            if !state
                .delayed
                .contains(&DelayedKey::from_ticket(&entry.ticket))
            {
                candidate
                    .add(entry.ticket.clone())
                    .map_err(|_| SwitchError::Preparation)?;
            }
        }
        Ok(candidate)
    }

    /// Clears blocked generations and advances the worker wake sequence. A capacity
    /// opening or any lifecycle signal may end an error backoff early.
    pub(crate) fn signal(&self) {
        {
            self.lock().blocked.clear();
        }
        self.worker.wake();
    }

    /// Fallback-timeout clearing: re-examine capacity without manufacturing a new wake.
    pub(crate) fn clear_blocked(&self) {
        self.lock().blocked.clear();
    }

    pub(crate) fn is_disposed(&self) -> bool {
        self.lock().disposed
    }

    pub(crate) fn worker_control(&self) -> Arc<WorkerControl> {
        Arc::clone(&self.worker)
    }

    /// Test observation: number of pass attempts started by the worker or caller.
    #[cfg(test)]
    pub(crate) fn pass_count(&self) -> u64 {
        self.passes.load(AtomicOrdering::SeqCst)
    }

    pub(crate) fn remove(&self, id: &TicketId) {
        let removed = {
            let mut state = self.lock();
            let removed = state.store.remove(id);
            if let Some(entry) = &removed {
                state.retire(&entry.ticket);
            }
            removed
        };
        if let Some(entry) = removed {
            self.dispatch.removed(&entry.ticket, entry.payload);
        }
    }

    pub(crate) fn remove_all_for(&self, function: &str) {
        let removed = {
            let mut state = self.lock();
            state.queue_caps.remove(function);
            let ids: Vec<TicketId> = state
                .store
                .snapshot_all()
                .iter()
                .filter(|entry| entry.ticket.generation.function == function)
                .map(|entry| entry.ticket.id.clone())
                .collect();
            let mut removed = Vec::new();
            for id in ids {
                if let Some(entry) = state.store.remove(&id) {
                    state.retire(&entry.ticket);
                    removed.push(entry);
                }
            }
            removed
        };
        let panic = notify_all(removed.into_iter().map(|entry| {
            move || {
                let PendingEntry { ticket, payload } = entry;
                self.dispatch.removed(&ticket, payload);
            }
        }));
        if let Some(payload) = panic {
            resume_unwind(payload);
        }
    }

    /// Removes pending or claimed tickets of `function` whose generation is no
    /// longer active. A delayed removal notification for an old registration
    /// must leave a replacement generation's tickets intact.
    pub(crate) fn remove_inactive_for(&self, function: &str) {
        let removed = {
            let mut state = self.lock();
            let ids: Vec<TicketId> = state
                .store
                .snapshot_all()
                .iter()
                .filter(|entry| {
                    entry.ticket.generation.function == function
                        && !self.capacity.is_active(&entry.ticket.generation)
                })
                .map(|entry| entry.ticket.id.clone())
                .collect();
            let mut removed = Vec::new();
            for id in ids {
                if let Some(entry) = state.store.remove(&id) {
                    state.retire(&entry.ticket);
                    removed.push(entry);
                }
            }
            // A function-name cap entry is historical metadata for its last
            // admission. Once no reservation of that name remains, do not keep
            // one cap per deleted incarnation; a replacement's own admission
            // records its cap again.
            if state.store.reserved_count_for(function) == 0 {
                state.queue_caps.remove(function);
            }
            removed
        };
        let panic = notify_all(removed.into_iter().map(|entry| {
            move || {
                let PendingEntry { ticket, payload } = entry;
                self.dispatch.removed(&ticket, payload);
            }
        }));
        if let Some(payload) = panic {
            resume_unwind(payload);
        }
    }

    pub(crate) fn remove_execution(&self, execution_id: &str) {
        let removed = {
            let mut state = self.lock();
            let Some(ids) = state.execution_tickets.get(execution_id).cloned() else {
                return;
            };
            let mut removed = Vec::new();
            for id in ids {
                if let Some(entry) = state.store.remove(&id) {
                    state.retire(&entry.ticket);
                    removed.push(entry);
                }
            }
            removed
        };
        let panic = notify_all(removed.into_iter().map(|entry| {
            move || {
                let PendingEntry { ticket, payload } = entry;
                self.dispatch.removed(&ticket, payload);
            }
        }));
        if let Some(payload) = panic {
            resume_unwind(payload);
        }
    }

    /// Permanently refuses future admission and removes pending/claimed work. A
    /// submitting ticket belongs to the lifecycle and is left to `finish_submit`.
    /// Dispose wakes the worker to observe permanent disposal but does not join: the caller-owned
    /// worker's `close` is what awaits the owned task.
    pub(crate) fn dispose(&self) {
        let removed = {
            let mut state = self.lock();
            state.disposed = true;
            state.queue_caps.clear();
            let ids: Vec<TicketId> = state
                .store
                .snapshot_all()
                .iter()
                .map(|entry| entry.ticket.id.clone())
                .collect();
            let mut removed = Vec::new();
            for id in ids {
                if let Some(entry) = state.store.remove(&id) {
                    state.retire(&entry.ticket);
                    removed.push(entry);
                }
            }
            removed
        };
        // Dispose is permanent: signal the worker before delivering removed callbacks,
        // so a callback panic cannot leave the worker unaware of the permanent stop.
        self.worker.wake();
        let panic = notify_all(removed.into_iter().map(|entry| {
            move || {
                let PendingEntry { ticket, payload } = entry;
                self.dispatch.removed(&ticket, payload);
            }
        }));
        if let Some(payload) = panic {
            resume_unwind(payload);
        }
    }

    pub(crate) fn mark_draining(&self, function: &str) {
        self.lock().draining.insert(function.to_owned());
    }

    pub(crate) fn clear_draining(&self, function: &str) {
        self.lock().draining.remove(function);
    }

    pub(crate) fn add_drain_listener(&self, listener: DrainListener) {
        self.lock().drain_listeners.push(listener);
    }

    pub(crate) fn snapshot_queues(&self) -> EngineQueueSnapshot {
        let now = (self.now)();
        let state = self.lock();
        let pending = state.store.snapshot_pending();
        let delayed = pending
            .iter()
            .filter(|entry| entry.ticket.not_before > now)
            .count();
        let mut per_generation = HashMap::new();
        for entry in &pending {
            *per_generation
                .entry(entry.ticket.generation.clone())
                .or_insert(0) += 1;
        }
        EngineQueueSnapshot {
            pending: pending.len(),
            claimed: state.store.claimed_count(),
            submitting: state.store.submitting_count(),
            delayed,
            per_generation,
        }
    }

    pub(crate) fn idle_budget_ms(&self) -> u64 {
        let now = (self.now)();
        let state = self.lock();
        let mut budget = if state.store.pending_count() == 0 {
            EMPTY_QUEUE_AWAIT_MS
        } else {
            CAPACITY_BLOCKED_AWAIT_MS
        };
        if let Some(head) = state.deadlines.first() {
            budget = bound_wait(budget, now, head.deadline);
        }
        if let Some(head) = state.delayed.first() {
            budget = bound_wait(budget, now, head.not_before);
        }
        budget
    }

    pub(crate) fn reserved_count_for(&self, function: &str) -> usize {
        self.lock().store.reserved_count_for(function)
    }

    /// Gate-protected admission depth: entries neither claimed nor submitting.
    /// This is the sync admission estimate, not the reservation cap; the store's
    /// own `max_pending` remains the authoritative limit.
    #[cfg(feature = "sync-queue")]
    pub(crate) fn pending_depth(&self) -> usize {
        self.lock().store.pending_count()
    }

    /// Clones the engine's maintained per-function reservation counts once.
    /// This includes pending, claimed and submitting tickets and never
    /// enumerates tickets per function.
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn reserved_counts(&self) -> HashMap<String, usize> {
        self.lock().store.reserved_counts()
    }

    pub(crate) fn reserved_count_total(&self) -> usize {
        self.lock().store.reserved_count()
    }

    #[cfg(all(test, unix, feature = "sync-queue"))]
    pub(crate) fn pending_ticket_deadlines(&self) -> Vec<(TicketId, Option<Instant>)> {
        self.lock()
            .store
            .snapshot_pending()
            .into_iter()
            .map(|entry| (entry.ticket.id.clone(), entry.ticket.queue_deadline))
            .collect()
    }

    #[cfg(all(test, feature = "sync-queue"))]
    pub(crate) fn pending_scheduling_tickets(&self) -> Vec<SchedulingTicket> {
        self.lock()
            .store
            .snapshot_pending()
            .iter()
            .map(|entry| entry.ticket.clone())
            .collect()
    }

    pub(crate) fn pending_ticket_ids(&self) -> Vec<TicketId> {
        let state = self.lock();
        state
            .store
            .snapshot_pending()
            .iter()
            .map(|entry| entry.ticket.id.clone())
            .collect()
    }

    pub(crate) fn queue_cap(&self, function: &str) -> Option<usize> {
        self.lock().queue_caps.get(function).copied()
    }

    pub(crate) fn index_size(&self) -> usize {
        self.lock().active.index.size()
    }

    pub(crate) fn metadata_counts(&self) -> EngineMetadataCounts {
        let state = self.lock();
        EngineMetadataCounts {
            index: state.active.index.size(),
            delayed: state.delayed.len(),
            deadlines: state.deadlines.len(),
            tracked_executions: state.execution_tickets.len(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, EngineState<T>> {
        self.gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Outside the gate: acquire the authoritative lease, recheck the claim, commit and
    /// submit. The claim guard was created immediately after selection and aborts on
    /// early return or unwind; the finish guard always settles the committed reservation.
    fn carry(
        &self,
        claim: Claim,
        mut claim_guard: ClaimGuard<'_, T>,
    ) -> Result<(), LifecycleError> {
        let claim_epoch = claim.epoch;
        let ticket = claim.ticket;

        let acquired = self.dispatch.try_acquire(&ticket)?;
        let Some(mut lease) = acquired else {
            let now = (self.now)();
            {
                let mut state = self.lock();
                state.abort_claim(&ticket, claim_epoch, now);
                state.blocked.insert(ticket.generation.clone());
            }
            claim_guard.settled = true;
            return Ok(());
        };

        let now = (self.now)();
        let deadline_expired = ticket
            .queue_deadline
            .is_some_and(|deadline| deadline <= now);
        let task = {
            let mut state = self.lock();
            if state.store.get(&ticket.id).is_none() {
                // Removed while the lease was being acquired: nothing to dispatch.
                None
            } else if claim_epoch != state.active.epoch
                || ticket.not_before > now
                || deadline_expired
            {
                // A switch invalidates the policy decision; a backward clock or a queue
                // deadline crossed during acquisition invalidates eligibility. Return
                // the provisional claim to whichever index is active now, then release
                // the lease outside the gate. An expired ticket is left for the next
                // bounded reap.
                state.abort_claim(&ticket, claim_epoch, now);
                None
            } else if state.store.commit(&ticket.id).is_err() {
                state.abort_claim(&ticket, claim_epoch, now);
                None
            } else {
                // Clone only after the commit succeeded, so a failed commit cannot drop
                // a payload reference while the gate is held.
                let payload = Arc::clone(
                    &state
                        .store
                        .get(&ticket.id)
                        .expect("committed entry still present")
                        .payload,
                );
                state.active.index.remove(&ticket.id);
                Some(payload)
            }
        };
        claim_guard.settled = true;

        let Some(task) = task else {
            lease.release();
            return Ok(());
        };
        self.submit_and_finish(&ticket, task, lease);
        Ok(())
    }

    /// Outside the gate. A failed or panicking submit always notifies `rejected` after
    /// the lease has released its slot, then resumes the original panic. The finish
    /// guard settles the reservation even when the rejection callout unwinds.
    fn submit_and_finish(&self, ticket: &SchedulingTicket, task: Arc<T>, lease: DispatchLease) {
        let finish_guard = FinishGuard {
            engine: self,
            ticket: ticket.clone(),
        };
        let submit_result = catch_unwind(AssertUnwindSafe(|| {
            self.dispatch.submit(ticket, Arc::clone(&task), lease)
        }));

        let mut panic_to_resume = None;
        match submit_result {
            Ok(Ok(())) => {}
            Ok(Err(SubmitFailure {
                task: rejected_task,
                mut lease,
                error,
            })) => {
                // Accounting happens before the release callback; a panicking callback
                // must not skip the logical rejection notification.
                let release_panic = catch_unwind(AssertUnwindSafe(|| lease.release())).err();
                let rejected_panic = catch_unwind(AssertUnwindSafe(|| {
                    self.dispatch.rejected(ticket, rejected_task, &error);
                }))
                .err();
                panic_to_resume = release_panic.or(rejected_panic);
            }
            Err(submit_panic) => {
                // The lease was moved into submit and dropped during unwinding, so its
                // slot is already released before this boundary returns.
                let error: LifecycleError =
                    Box::new(LifecycleFailure("submit panicked".to_owned()));
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    self.dispatch.rejected(ticket, Arc::clone(&task), &error);
                }));
                panic_to_resume = Some(submit_panic);
            }
        }

        drop(finish_guard);
        if let Some(payload) = panic_to_resume {
            resume_unwind(payload);
        }
    }

    /// Under the gate: a provisional claim that was never committed returns to its one
    /// ready/delayed location. The generation yields the next selection on a lifecycle
    /// throw; it is not permanently blocked.
    fn abort_claim_and_yield(&self, ticket: &SchedulingTicket, claim_epoch: u64) {
        let now = (self.now)();
        let mut state = self.lock();
        state.abort_claim(ticket, claim_epoch, now);
        state.yielding_after_throw = Some(ticket.generation.clone());
    }

    /// Under the gate: retires the reservation, execution lookup and deadline entry for
    /// a finished submit. A retry published during the submit keeps its own tracking.
    fn finish_submit(&self, ticket: &SchedulingTicket) {
        let finished = {
            let mut state = self.lock();
            let finished = state.store.finish_submit(&ticket.id);
            state.untrack_execution(&ticket.id);
            if let Some(deadline) = DeadlineKey::from_ticket(ticket) {
                state.deadlines.remove(&deadline);
            }
            finished
        };
        drop(finished);
    }

    fn check_drained(&self) {
        let (drained, listeners) = {
            let mut state = self.lock();
            if state.draining.is_empty() {
                return;
            }
            let names: Vec<String> = state.draining.iter().cloned().collect();
            let mut drained = Vec::new();
            for name in names {
                if state.store.reserved_count_for(&name) == 0 {
                    state.draining.remove(&name);
                    drained.push(name);
                }
            }
            (drained, state.drain_listeners.clone())
        };
        for name in drained {
            for listener in &listeners {
                let _ = catch_unwind(AssertUnwindSafe(|| listener(&name)));
            }
        }
    }
}

impl<T> EngineState<T> {
    fn index_eligible(
        &mut self,
        ticket: &SchedulingTicket,
        now: Instant,
    ) -> Result<(), IndexError> {
        if ticket.not_before > now {
            self.delayed.insert(DelayedKey::from_ticket(ticket));
            Ok(())
        } else {
            self.active.index.add(ticket.clone())
        }
    }

    fn remove_eligibility(&mut self, ticket: &SchedulingTicket) {
        if !self.delayed.remove(&DelayedKey::from_ticket(ticket)) {
            self.active.index.remove(&ticket.id);
        }
    }

    fn track(&mut self, ticket: &SchedulingTicket) {
        self.execution_tickets
            .entry(ticket.id.execution_id.clone())
            .or_default()
            .insert(ticket.id.clone());
        if let Some(deadline) = DeadlineKey::from_ticket(ticket) {
            self.deadlines.insert(deadline);
        }
    }

    fn untrack_execution(&mut self, id: &TicketId) {
        let empty = {
            let Some(tickets) = self.execution_tickets.get_mut(&id.execution_id) else {
                return;
            };
            tickets.remove(id);
            tickets.is_empty()
        };
        if empty {
            self.execution_tickets.remove(&id.execution_id);
        }
    }

    fn retire(&mut self, ticket: &SchedulingTicket) {
        self.untrack_execution(&ticket.id);
        self.remove_eligibility(ticket);
        if let Some(deadline) = DeadlineKey::from_ticket(ticket) {
            self.deadlines.remove(&deadline);
        }
    }

    fn abort_claim(&mut self, ticket: &SchedulingTicket, claim_epoch: u64, now: Instant) {
        if self.store.get(&ticket.id).is_none() {
            return;
        }
        self.store.abort(&ticket.id);
        if claim_epoch != self.active.epoch {
            // The new index was rebuilt without the claimed ticket. Put it back exactly
            // once in its current ready/delayed location.
            let _ = self.index_eligible(ticket, now);
        } else if ticket.not_before > now {
            self.active.index.remove(&ticket.id);
            let _ = self.index_eligible(ticket, now);
        }
    }

    /// Under the gate. Reaps at most 64 due deadlines; expiry wins equality with
    /// eligibility because `deadline <= now` is reaped before promotion or selection.
    fn reap_expired(&mut self, now: Instant) -> Vec<PendingEntry<Arc<T>>> {
        let mut expired = Vec::new();
        let mut visited = 0;
        while visited < MAX_EXPIRED_PER_PASS {
            let Some(head) = self.deadlines.first() else {
                break;
            };
            if head.deadline > now {
                break;
            }
            let key = head.clone();
            self.deadlines.remove(&key);
            visited += 1;
            if let Some(entry) = self.store.remove(&key.id) {
                self.remove_eligibility(&entry.ticket);
                self.untrack_execution(&key.id);
                expired.push(entry);
            }
        }
        expired
    }

    /// Under the gate. Promotes at most 64 due delayed tickets into the ready index. An
    /// expired delayed ticket is left for the next reap pass (bounded expiry priority).
    fn promote_due(&mut self, now: Instant) -> usize {
        let mut promoted = 0;
        while promoted < MAX_PROMOTED_PER_PASS {
            let Some(head) = self.delayed.first() else {
                break;
            };
            if head.not_before > now {
                break;
            }
            let key = head.clone();
            let Some(entry) = self.store.get(&key.id) else {
                break;
            };
            let ticket = entry.ticket.clone();
            if ticket
                .queue_deadline
                .is_some_and(|deadline| deadline <= now)
            {
                break;
            }
            match self.active.index.add(ticket) {
                Ok(()) => {
                    self.delayed.remove(&key);
                    promoted += 1;
                }
                // The index already owns this id: the delayed key is stale bookkeeping.
                // Drop it so the one-location invariant is restored without a tombstone.
                Err(IndexError::DuplicateTicketId) => {
                    self.delayed.remove(&key);
                }
            }
        }
        promoted
    }

    /// Under the gate. Selects and provisionally claims at most one ticket. A selection
    /// from a throwing generation yields to other runnable work first, then falls back
    /// to the same generation when nothing else is runnable.
    fn select_and_claim(&mut self, now: Instant, capacity: &CapacityRegistry) -> Option<Claim> {
        let epoch = self.active.epoch;
        let yielding = self.yielding_after_throw.take();
        let mut ticket = None;
        if let Some(yielding) = yielding.as_ref() {
            ticket = self.active.index.select(now, |generation| {
                generation != yielding
                    && !self.blocked.contains(generation)
                    && capacity.can_dispatch(generation)
            });
        }
        if ticket.is_none() {
            ticket = self.active.index.select(now, |generation| {
                !self.blocked.contains(generation) && capacity.can_dispatch(generation)
            });
        }
        let ticket = ticket?;
        if ticket
            .queue_deadline
            .is_some_and(|deadline| deadline <= now)
        {
            // A ready ticket beyond the 64-per-pass deadline reap must not be claimed
            // or dispatched; the next bounded pass reaps it.
            return None;
        }
        if self.store.claim(&ticket.id).is_none() {
            // The index outlived its entry: drop the orphan rather than re-select it
            // forever.
            self.active.index.remove(&ticket.id);
            self.untrack_execution(&ticket.id);
            if let Some(deadline) = DeadlineKey::from_ticket(&ticket) {
                self.deadlines.remove(&deadline);
            }
            return None;
        }
        Some(Claim { ticket, epoch })
    }
}

/// Attempt every notification, catching each panic; resume the first panic after the
/// batch so one failing callback cannot skip the rest. Callers invoke this outside the
/// gate. This is a small best-effort boundary, not a double-panic framework.
// `notification` is `FnOnce`; `AssertUnwindSafe<F>` does not itself implement the call
// traits, so the wrapper closure is required even though clippy suggests otherwise.
#[allow(clippy::redundant_closure)]
fn notify_all<I, F>(notifications: I) -> Option<Box<dyn std::any::Any + Send>>
where
    I: IntoIterator<Item = F>,
    F: FnOnce(),
{
    let mut first_panic = None;
    for notification in notifications {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(move || notification()))
            && first_panic.is_none()
        {
            first_panic = Some(payload);
        }
    }
    first_panic
}

/// Bound the idle park by the next due deadline/delay, rounding sub-millisecond waits
/// upward to one millisecond, as the source does.
fn bound_wait(safety_ms: u64, now: Instant, event: Instant) -> u64 {
    if event <= now {
        return 0;
    }
    let Some(safety_end) = now.checked_add(Duration::from_millis(safety_ms)) else {
        return safety_ms;
    };
    if event >= safety_end {
        return safety_ms;
    }
    let wait = event - now;
    let millis = wait.as_millis() as u64;
    let rounded = if wait.subsec_nanos().is_multiple_of(1_000_000) {
        millis
    } else {
        millis + 1
    };
    rounded.max(1)
}
