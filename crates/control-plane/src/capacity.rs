//! Native generation/capacity authority.
//!
//! This is the core-owned physical-admission authority shared by the production
//! registry/catalog lifecycle and the private queue foundations. It is not a
//! queue module and exposes no public route or metric label.
//!
//! # Locking
//!
//! All registry entry state lives behind one `Mutex<HashMap<String, Entry>>`.
//! Snapshot reads acquire that mutex and are therefore **not lock-free**. The
//! module is synchronous: there is no `.await` in it, so no lock can be held
//! across an await. Capacity listeners and generation-release callbacks are
//! invoked only after the entry mutex is released, so they may re-enter the
//! registry. The listener list has its own mutex, taken only to clone the
//! current listeners; it is never acquired while the entry mutex is held.
//!
//! # Ownership
//!
//! A generation lease is non-clone and owns its release action in an `Option`,
//! so an explicit `release` and `Drop` together release exactly once. Generation
//! IDs are minted from the shared process-wide checked allocator. A retired
//! generation stays in its entry until its last lease returns; releasing an old
//! generation never touches the active replacement. A standalone entry created
//! by name-based direct admission is unowned and is pruned when its last
//! physical lease returns; a lifecycle install adopts and owns it instead.

use std::collections::{BTreeMap, HashMap};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard};

#[cfg(feature = "concurrency-control")]
use crate::concurrency_control::{
    AdaptiveState, ControllerDecision, ControllerState, Demand,
    adaptive_effective_concurrency_core, adaptive_initial_target, latency_interval, slo_demand,
    slo_record_grant, sojourn_limit, static_effective_concurrency_core,
};
use crate::config::MetricsProfile;
use crate::generation::FunctionGeneration;
#[cfg(all(
    feature = "autoscaler",
    any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    )
))]
use crate::scaling_decision::ScalingDecision;
use crate::timer::{
    ActiveTiming, FunctionTimerSnapshot, FunctionTimers, TerminalTiming, wall_clock_millis,
};
#[cfg(feature = "concurrency-control")]
use nanofaas_protocol::{ConcurrencyControlConfig, ConcurrencyControlMode};

/// Which door admitted the execution. It is carried by the coordinator, not by
/// each queue ticket; the record stores only the derived readable flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvocationKind {
    Sync,
    Async,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CapacityError {
    BlankFunction,
    GenerationExhausted,
}

/// One-way ACTIVE -> RETIRING -> CLOSED lifecycle of a generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GenerationPhase {
    Active,
    Retiring,
    Closed,
}

impl GenerationPhase {
    pub(crate) fn admits_new_work(self) -> bool {
        self == Self::Active
    }

    pub(crate) fn is_closed(self) -> bool {
        self == Self::Closed
    }
}

/// Immutable observation of one generation at one instant.
#[cfg(any(offload_one_shot, test))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CapacitySnapshot {
    pub(crate) generation: FunctionGeneration,
    pub(crate) phase: GenerationPhase,
    pub(crate) in_flight: usize,
    pub(crate) configured: i32,
    pub(crate) effective: i32,
    pub(crate) dispatch_paused: bool,
    pub(crate) replica_paused: bool,
    pub(crate) can_dispatch: bool,
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct DeploymentWakeUpMetrics {
    pub(crate) waiting: usize,
    pub(crate) tracked: usize,
}

/// Fixed application scalar counters owned by the capacity generation. They
/// exist independently of queue modules: the core build registers, retires and
/// exports them too. `retry` and the four outcome counters are
/// generation-fenced; the other four are name-scoped, matching the original
/// `Metrics` call sites.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ApplicationCounters {
    pub(crate) enqueue: u64,
    pub(crate) queue_rejected: u64,
    pub(crate) dispatch: u64,
    pub(crate) retry: u64,
    pub(crate) timeout: u64,
    pub(crate) success: u64,
    pub(crate) error: u64,
    pub(crate) cold_start: u64,
    pub(crate) warm_start: u64,
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    pub(crate) offload: OffloadCounters,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OffloadTrigger {
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    Eager,
    Depth,
    #[cfg(any(
        feature = "sync-queue",
        offload_profiles,
        feature = "ordinary-offload-preview"
    ))]
    EstWait,
}

#[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
impl OffloadTrigger {
    pub(crate) const ALL: [Self; 3] = [Self::Eager, Self::Depth, Self::EstWait];

    pub(crate) fn label(self) -> &'static str {
        ["eager", "depth", "est_wait"][self as usize]
    }
}

#[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct OffloadCounters {
    pub(crate) attempts: [u64; 3],
    pub(crate) failures: u64,
}

/// Cold/warm classification of one active completion. `None` is Java's
/// `NO_ATTEMPT` conclusion: success/error is still recorded, but no start
/// counter is incremented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartKind {
    Cold,
    Warm,
}

/// One ephemeral active-completion observation. Carried out of the invocation
/// monitor and recorded atomically against the admitted generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CompletionObservation {
    pub(crate) success: bool,
    pub(crate) start: Option<StartKind>,
}

/// Cheap duration totals read by the forthcoming governor. `total_millis` is
/// the timer's cumulative nanosecond sum converted to milliseconds.
#[allow(dead_code)] // observation contract is also tested in builds without the governor
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct DurationTotals {
    pub(crate) count: u64,
    pub(crate) total_millis: f64,
}

/// Generation-scoped scalar observation for the governor. No histogram
/// or name map is copied; a stale caller receives `None` rather than a
/// replacement generation's data.
#[allow(dead_code)] // observation contract is also tested in builds without the governor
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FunctionMetricSnapshot {
    pub(crate) generation: FunctionGeneration,
    pub(crate) service: DurationTotals,
    pub(crate) end_to_end: DurationTotals,
    pub(crate) dispatched: u64,
    /// Current retained slots, read under the same generation fence as the timer scalars.
    pub(crate) in_flight: i32,
}

/// One name-scoped application counter observation. Retry is deliberately not
/// here because it carries a generation fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApplicationMetric {
    Enqueue,
    QueueRejected,
    Dispatch,
    Timeout,
}

/// The fixed per-door admission observations. Each array is indexed by
/// `InvocationKind`: index 0 is sync, index 1 is async. These six counters are
/// present in every build; the core emits async path zeros even though its
/// async route is unavailable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QueueCounters {
    pub(crate) admitted: [u64; 2],
    pub(crate) refused: [u64; 2],
    pub(crate) replayed: [u64; 2],
}

/// One Java-compatible admission/replay observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueueMetric {
    Admitted(InvocationKind),
    /// Only queue publication/sync-gateway paths construct this; the core has
    /// no queue and must not infer a refusal from a direct capacity/quota 429.
    #[cfg_attr(
        not(any(feature = "async-queue", feature = "sync-queue")),
        allow(dead_code)
    )]
    Refused(InvocationKind),
    Replayed(InvocationKind),
}

impl QueueMetric {
    fn path_index(self) -> usize {
        match self {
            Self::Admitted(InvocationKind::Sync)
            | Self::Refused(InvocationKind::Sync)
            | Self::Replayed(InvocationKind::Sync) => 0,
            Self::Admitted(InvocationKind::Async)
            | Self::Refused(InvocationKind::Async)
            | Self::Replayed(InvocationKind::Async) => 1,
        }
    }
}

/// Bounded observation of one current active capacity generation. Unowned
/// entries are included so a gauge name already present in the engine's
/// reservation map can be interpreted, but only lifecycle-owned entries emit
/// counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueueFunctionSnapshot {
    pub(crate) lifecycle_owned: bool,
    pub(crate) in_flight: usize,
    pub(crate) effective: i32,
    pub(crate) can_dispatch: bool,
    pub(crate) counters: QueueCounters,
}

/// Fixed sync-queue admission counters. They live in the same capacity entry
/// as the generic queue counters, so removal and re-registration have one
/// lifecycle authority and no second historical-name map.
#[cfg(feature = "sync-queue")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SyncQueueCounters {
    pub(crate) admitted: u64,
    pub(crate) rejected: u64,
    /// Indexed by `SyncQueueRejectReason::index`: DEPTH, EST_WAIT, TIMEOUT.
    pub(crate) rejected_by_reason: [u64; 3],
}

#[cfg(feature = "sync-queue")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncQueueMetric {
    Admitted,
    Rejected(crate::sync_queue::SyncQueueRejectReason),
}

/// One registered function's sync metric cells. The snapshot only contains
/// lifecycle-owned, active generations, so a removed function's series
/// disappear immediately and a late event cannot recreate them.
#[cfg(feature = "sync-queue")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SyncQueueFunctionSnapshot {
    /// The registered function's `queueSize`, used for the per-function
    /// capacity gauge without a second lifecycle authority.
    pub(crate) capacity: i32,
    pub(crate) counters: SyncQueueCounters,
}

/// Mutable capacity state of one generation. All mutation happens under the
/// registry entry mutex; there is no second per-state lock.
#[derive(Debug)]
struct CapacityState {
    generation: FunctionGeneration,
    phase: GenerationPhase,
    retained: usize,
    configured: i32,
    effective: i32,
    /// Temporary idle-operation pause (`run_if_idle`).
    dispatch_paused: bool,
    /// Replica lifecycle pause, independent of the temporary idle pause.
    replica_paused: bool,
    #[cfg(any(offload_one_shot, test))]
    replica_deadline: Option<tokio::time::Instant>,
    /// Five application scalar counters for this generation. Present in every
    /// build; reset only by a new generation install.
    application_counters: ApplicationCounters,
    /// Fixed admission/replay counters for this generation. They are owned by
    /// the same entry mutex as the capacity state and are reset only by a new
    /// generation install.
    queue_counters: QueueCounters,
    /// The sync module's per-function capacity (the registered `queueSize`).
    #[cfg(feature = "sync-queue")]
    sync_capacity: i32,
    #[cfg(feature = "sync-queue")]
    sync_counters: SyncQueueCounters,
    /// Fixed per-generation timer ownership. One Arc/Mutex per generation keeps
    /// detached snapshots coherent without holding the global capacity lock
    /// while copying buckets. BASIC keeps only latency/e2e summaries; detailed
    /// profiles allocate one additional box for the remaining series.
    timers: Option<Arc<Mutex<FunctionTimers>>>,
    /// Optional per-generation controller state. It is allocated lazily by the
    /// first governed mode and retained across inactive strategy switches until
    /// retirement.
    #[cfg(feature = "concurrency-control")]
    controller: Option<Box<ControllerState>>,
    /// Last decision exported to the advanced metrics profile. Lazy: no entry
    /// exists until the governor first decides for this generation.
    #[cfg(feature = "concurrency-control")]
    decision: Option<ControllerDecision>,
    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    scaling_decision: Option<ScalingDecision>,
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    wake_up_waiters: Option<tokio::sync::watch::Sender<()>>,
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    wake_up_mutation: bool,
}

impl CapacityState {
    fn new(
        generation: FunctionGeneration,
        configured: i32,
        queue_size: i32,
        profile: MetricsProfile,
    ) -> Self {
        #[cfg(not(feature = "sync-queue"))]
        let _ = queue_size;
        let configured = configured.max(1);
        Self {
            generation,
            phase: GenerationPhase::Active,
            retained: 0,
            configured,
            effective: configured,
            dispatch_paused: false,
            replica_paused: false,
            #[cfg(any(offload_one_shot, test))]
            replica_deadline: None,
            application_counters: ApplicationCounters::default(),
            queue_counters: QueueCounters::default(),
            #[cfg(feature = "sync-queue")]
            sync_capacity: queue_size,
            #[cfg(feature = "sync-queue")]
            sync_counters: SyncQueueCounters::default(),
            timers: Some(Arc::new(Mutex::new(FunctionTimers::new(
                wall_clock_millis(),
                profile.is_detailed(),
            )))),
            #[cfg(feature = "concurrency-control")]
            controller: None,
            #[cfg(feature = "concurrency-control")]
            decision: None,
            #[cfg(all(
                feature = "autoscaler",
                any(
                    test,
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                )
            ))]
            scaling_decision: None,
            #[cfg(any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            wake_up_waiters: None,
            #[cfg(any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            wake_up_mutation: false,
        }
    }

    #[cfg(any(offload_one_shot, test))]
    fn snapshot(&self) -> CapacitySnapshot {
        CapacitySnapshot {
            generation: self.generation.clone(),
            phase: self.phase,
            in_flight: self.retained,
            configured: self.configured,
            effective: self.effective,
            dispatch_paused: self.dispatch_paused,
            replica_paused: self.replica_paused,
            can_dispatch: self.can_dispatch(),
        }
    }

    fn can_dispatch(&self) -> bool {
        #[cfg(any(offload_one_shot, test))]
        if self
            .replica_deadline
            .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
        {
            return false;
        }
        self.phase.admits_new_work()
            && !self.dispatch_paused
            && !self.replica_paused
            && self.retained < self.effective.max(0) as usize
    }

    /// Ceiling check and increment together, under the registry mutex.
    fn try_acquire_slot(&mut self) -> bool {
        if !self.can_dispatch() {
            return false;
        }
        self.retained += 1;
        true
    }

    /// Gives one slot back; a release with nothing held is a no-op. Reports the
    /// RETIRING -> CLOSED transition exactly once.
    fn release(&mut self) -> bool {
        if self.retained == 0 {
            return false;
        }
        self.retained -= 1;
        if self.retained == 0 && self.phase == GenerationPhase::Retiring {
            self.phase = GenerationPhase::Closed;
            true
        } else {
            false
        }
    }

    /// Retirement stops admission; held slots keep draining. Reports an immediate
    /// ACTIVE -> CLOSED transition when nothing is held.
    fn retire(&mut self) -> bool {
        if !self.phase.admits_new_work() {
            return false;
        }
        // Metrics are removed now; only physical capacity follows old transports.
        // A snapshot already in progress may retain its own short-lived owner.
        drop(self.timers.take());
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        drop(self.wake_up_waiters.take());
        #[cfg(all(
            feature = "autoscaler",
            any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )
        ))]
        {
            self.scaling_decision = None;
        }
        // Controller history and the exported decision are generation-owned:
        // retirement drops them even while old physical leases drain.
        #[cfg(feature = "concurrency-control")]
        {
            self.controller = None;
            self.decision = None;
        }
        if self.retained == 0 {
            self.phase = GenerationPhase::Closed;
            true
        } else {
            self.phase = GenerationPhase::Retiring;
            false
        }
    }

    /// Java `FunctionCapacityState.concurrency`: normalize the configured ceiling to
    /// at least one. An unthrottled effective value follows the configured value; a
    /// throttled one is retained unless the new configured value is lower.
    fn configure(&mut self, configured: i32) {
        let previous = self.configured;
        let normalized = configured.max(1);
        self.configured = normalized;
        if self.effective == previous || self.effective > normalized {
            self.effective = normalized;
        }
    }

    /// Java `FunctionCapacityState.setEffectiveConcurrency`: clamp to 0..configured.
    #[cfg(any(offload_one_shot, test, feature = "concurrency-control"))]
    fn set_effective(&mut self, effective: i32) {
        self.effective = effective.clamp(0, self.configured);
    }

    #[cfg(feature = "concurrency-control")]
    fn controller_mut(&mut self) -> &mut ControllerState {
        self.controller
            .get_or_insert_with(|| Box::new(ControllerState::default()))
            .as_mut()
    }

    /// Apply a computed limit under the current generation's configured
    /// ceiling. Returns whether this transition newly made the generation
    /// dispatchable; the caller must notify outside the capacity lock.
    #[cfg(feature = "concurrency-control")]
    fn apply_controller_decision(&mut self, effective: i32, decision: ControllerDecision) -> bool {
        let was_dispatchable = self.can_dispatch();
        self.set_effective(effective);
        self.decision = Some(decision);
        !was_dispatchable && self.can_dispatch()
    }
}

#[derive(Debug, Default)]
struct Entry {
    /// The current generation. It may be ACTIVE or RETIRING; it is dropped only
    /// when it is closed and everything it owns has drained.
    current: Option<CapacityState>,
    /// Older generations retained until their last lease returns.
    draining: HashMap<FunctionGeneration, CapacityState>,
    /// Whether a lifecycle owner (`register`) configured this entry. Standalone
    /// name-based acquisition may update an entry it auto-registered itself.
    lifecycle_owned: bool,
}

impl Entry {
    #[cfg(any(offload_one_shot, test))]
    fn find(&self, generation: &FunctionGeneration) -> Option<&CapacityState> {
        if self
            .current
            .as_ref()
            .is_some_and(|current| current.generation == *generation)
        {
            self.current.as_ref()
        } else {
            self.draining.get(generation)
        }
    }

    fn fully_drained(&self) -> bool {
        let current_drained = self
            .current
            .as_ref()
            .is_none_or(|current| !current.phase.admits_new_work() && current.retained == 0);
        current_drained && self.draining.values().all(|state| state.retained == 0)
    }

    fn all_retained_zero(&self) -> bool {
        self.current
            .as_ref()
            .is_none_or(|current| current.retained == 0)
            && self.draining.values().all(|state| state.retained == 0)
    }
}

type Listener = Arc<dyn Fn(&str) + Send + Sync>;

struct Inner {
    entries: Mutex<HashMap<String, Entry>>,
    listeners: Mutex<Vec<Listener>>,
    /// Immutable process profile deciding whether detailed timer storage is
    /// allocated for lifecycle-owned generations.
    profile: MetricsProfile,
}

impl Inner {
    fn entries(&self) -> MutexGuard<'_, HashMap<String, Entry>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn listeners(&self) -> MutexGuard<'_, Vec<Listener>> {
        self.listeners
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Runs after the entry mutex is released. A listener may re-enter the registry.
    /// A failing listener is isolated from the capacity transition, as in the source.
    fn notify_capacity_available(&self, function: &str) {
        let listeners = self.listeners().clone();
        for listener in listeners {
            let _ = catch_unwind(AssertUnwindSafe(|| listener(function)));
        }
    }

    /// Returns whether releasing this slot reopened the active generation.
    /// Both lease kinds use the same accounting and retired-entry cleanup.
    fn release_slot(&self, generation: &FunctionGeneration) -> bool {
        let mut entries = self.entries();
        let Some(entry) = entries.get_mut(&generation.function) else {
            return false;
        };
        let mut opened = false;
        if let Some(current) = entry.current.as_mut()
            && current.generation == *generation
        {
            let was_dispatchable = current.can_dispatch();
            current.release();
            opened = !was_dispatchable && current.can_dispatch();
        } else if let Some(state) = entry.draining.get_mut(generation) {
            state.release();
            if state.phase.is_closed() {
                entry.draining.remove(generation);
            }
        }
        let prune_unowned = !entry.lifecycle_owned && entry.all_retained_zero();
        if entry.fully_drained() || prune_unowned {
            entries.remove(&generation.function);
            opened = false;
        }
        opened
    }

    /// Direct leases notify only when their release reopens active capacity.
    fn release_direct(&self, generation: &FunctionGeneration) {
        if self.release_slot(generation) {
            self.notify_capacity_available(&generation.function);
        }
    }
}

pub(crate) struct CapacityRegistry {
    inner: Arc<Inner>,
}

impl Default for CapacityRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl CapacityRegistry {
    pub(crate) fn new() -> Self {
        Self::with_profile(MetricsProfile::Basic)
    }

    /// Production constructor. The profile is fixed for the process lifetime.
    pub(crate) fn with_profile(profile: MetricsProfile) -> Self {
        Self {
            inner: Arc::new(Inner {
                entries: Mutex::new(HashMap::new()),
                listeners: Mutex::new(Vec::new()),
                profile,
            }),
        }
    }

    /// Listeners that refer back to this registry or their owner must capture a
    /// Weak reference, so the stored listener cannot keep its own owner alive.
    #[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn add_capacity_listener<F>(&self, listener: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        self.inner.listeners().push(Arc::new(listener));
    }

    /// Runs the registered listeners after the caller has released every outer
    /// registry/invocation lock. The capacity entry lock is already released.
    pub(crate) fn notify_capacity_available(&self, function: &str) {
        self.inner.notify_capacity_available(function);
    }

    /// Registers or re-registers a standalone/test function by minting a fresh
    /// identity. Production lifecycle registration uses `install_generation`.
    #[cfg(test)]
    pub(crate) fn register(
        &self,
        function: &str,
        configured: i32,
    ) -> Result<FunctionGeneration, CapacityError> {
        self.register_inner(function, configured, true)
    }

    #[cfg(test)]
    fn register_inner(
        &self,
        function: &str,
        configured: i32,
        lifecycle_owned: bool,
    ) -> Result<FunctionGeneration, CapacityError> {
        validate_function(function)?;

        let mut entries = self.inner.entries();
        let opened;
        let generation;

        match entries.get_mut(function) {
            Some(entry) => {
                entry.lifecycle_owned |= lifecycle_owned;
                let current_is_active = entry
                    .current
                    .as_ref()
                    .is_some_and(|current| current.phase.admits_new_work());

                if current_is_active {
                    let current = entry.current.as_mut().expect("active current state");
                    let was_dispatchable = current.can_dispatch();
                    // A standalone acquisition may have observed absence before
                    // a lifecycle registration won this lock. It must not replace
                    // that owner's configuration when its initialization resumes.
                    if lifecycle_owned || !entry.lifecycle_owned {
                        current.configure(configured);
                    }
                    opened = !was_dispatchable && current.can_dispatch();
                    generation = current.generation.clone();
                } else {
                    if let Some(old) = entry.current.take()
                        && old.retained > 0
                    {
                        entry.draining.insert(old.generation.clone(), old);
                    }
                    let new_generation = mint_generation(function)?;
                    entry.current = Some(CapacityState::new(
                        new_generation.clone(),
                        configured,
                        i32::MAX,
                        self.inner.profile,
                    ));
                    opened = false;
                    generation = new_generation;
                }
            }
            None => {
                let new_generation = mint_generation(function)?;
                let mut entry = Entry {
                    lifecycle_owned,
                    ..Entry::default()
                };
                entry.current = Some(CapacityState::new(
                    new_generation.clone(),
                    configured,
                    i32::MAX,
                    self.inner.profile,
                ));
                entries.insert(function.to_string(), entry);
                opened = false;
                generation = new_generation;
            }
        }

        drop(entries);
        if opened {
            self.inner.notify_capacity_available(function);
        }
        Ok(generation)
    }

    /// Quiet lifecycle install/update. Accepts the candidate registry identity
    /// but adopts a live active entry's identity and retained count when one
    /// already exists (Java's registration-adopts-standalone behavior). Marks
    /// the entry lifecycle-owned and configures the registered limit. Returns
    /// the chosen identity and whether capacity opened; never notifies.
    pub(crate) fn install_generation(
        &self,
        function: &str,
        candidate: FunctionGeneration,
        configured: i32,
        queue_size: i32,
    ) -> (FunctionGeneration, bool) {
        debug_assert_eq!(candidate.function, function);
        debug_assert!(candidate.id > 0);
        let mut entries = self.inner.entries();
        let opened;
        let chosen;

        match entries.get_mut(function) {
            Some(entry) => {
                entry.lifecycle_owned = true;
                let current_is_active = entry
                    .current
                    .as_ref()
                    .is_some_and(|current| current.phase.admits_new_work());
                if current_is_active {
                    let current = entry.current.as_mut().expect("active current state");
                    let was_dispatchable = current.can_dispatch();
                    current.configure(configured);
                    // An idempotent re-registration updates capacity without
                    // resetting the sync admission counters.
                    #[cfg(feature = "sync-queue")]
                    {
                        current.sync_capacity = queue_size;
                    }
                    opened = !was_dispatchable && current.can_dispatch();
                    chosen = current.generation.clone();
                } else {
                    if let Some(old) = entry.current.take()
                        && old.retained > 0
                    {
                        entry.draining.insert(old.generation.clone(), old);
                    }
                    entry.current = Some(CapacityState::new(
                        candidate.clone(),
                        configured,
                        queue_size,
                        self.inner.profile,
                    ));
                    opened = false;
                    chosen = candidate;
                }
            }
            None => {
                let mut entry = Entry {
                    lifecycle_owned: true,
                    ..Entry::default()
                };
                entry.current = Some(CapacityState::new(
                    candidate.clone(),
                    configured,
                    queue_size,
                    self.inner.profile,
                ));
                entries.insert(function.to_string(), entry);
                opened = false;
                chosen = candidate;
            }
        }

        (chosen, opened)
    }

    /// Retires exactly the supplied current generation. A stale or absent
    /// generation is a no-op; held slots drain under their own identity. Never
    /// notifies.
    pub(crate) fn retire_generation(&self, generation: &FunctionGeneration) {
        let mut entries = self.inner.entries();
        let Some(entry) = entries.get_mut(&generation.function) else {
            return;
        };
        if entry
            .current
            .as_ref()
            .is_some_and(|current| current.generation == *generation)
        {
            let current = entry.current.as_mut().expect("current state");
            current.retire();
        }
        let prune_unowned = !entry.lifecycle_owned && entry.all_retained_zero();
        if entry.fully_drained() || prune_unowned {
            entries.remove(&generation.function);
        }
    }

    /// Retires the current generation by name. Test/standalone helper; production
    /// deletion uses `retire_generation` with the captured identity.
    #[cfg(test)]
    pub(crate) fn remove(&self, function: &str) {
        let mut entries = self.inner.entries();
        let Some(entry) = entries.get_mut(function) else {
            return;
        };

        if let Some(current) = entry.current.as_mut() {
            current.retire();
        }
        let fully_drained = entry.fully_drained();
        if fully_drained {
            entries.remove(function);
        }
    }

    /// Exact locked read used by the engine gate: is this generation the function's
    /// current active one? Allocation-free; it takes the entry mutex and is not
    /// lock-free.
    #[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn is_active(&self, generation: &FunctionGeneration) -> bool {
        let entries = self.inner.entries();
        entries
            .get(&generation.function)
            .and_then(|entry| entry.current.as_ref())
            .is_some_and(|current| {
                current.generation == *generation && current.phase.admits_new_work()
            })
    }

    /// Allocation-free `(name, id)` active lookup used by the production retry
    /// gate. It takes the entry mutex and observes; it does not reserve.
    pub(crate) fn is_active_id(&self, function: &str, id: u64) -> bool {
        let entries = self.inner.entries();
        entries
            .get(function)
            .and_then(|entry| entry.current.as_ref())
            .is_some_and(|current| current.generation.id == id && current.phase.admits_new_work())
    }

    /// Records one name-scoped application counter in the current active,
    /// lifecycle-owned generation. This matches Java's `Metrics.metersOrNull`:
    /// an absent/unowned/retired name is a no-op, while a late event after
    /// re-registration may increment the replacement's current series. Never
    /// creates an entry and never invokes a callback.
    pub(crate) fn record_application_metric(&self, function: &str, metric: ApplicationMetric) {
        let mut entries = self.inner.entries();
        let Some(entry) = entries.get_mut(function) else {
            return;
        };
        if !entry.lifecycle_owned {
            return;
        }
        let Some(current) = entry.current.as_mut() else {
            return;
        };
        if !current.phase.admits_new_work() {
            return;
        }
        match metric {
            ApplicationMetric::Enqueue => {
                current.application_counters.enqueue =
                    current.application_counters.enqueue.saturating_add(1);
            }
            ApplicationMetric::QueueRejected => {
                current.application_counters.queue_rejected = current
                    .application_counters
                    .queue_rejected
                    .saturating_add(1);
            }
            ApplicationMetric::Dispatch => {
                current.application_counters.dispatch =
                    current.application_counters.dispatch.saturating_add(1);
            }
            ApplicationMetric::Timeout => {
                current.application_counters.timeout =
                    current.application_counters.timeout.saturating_add(1);
            }
        }
    }

    /// Records one active success/error and optional cold/warm observation only
    /// when the immutable logical generation is still the current active,
    /// lifecycle-owned incarnation. The check and increments are atomic under
    /// the entry mutex, the same authority used by `retry`. An absent/unowned/
    /// stale name is a no-op; a late completion cannot touch a replacement.
    pub(crate) fn record_completion_if_generation(
        &self,
        function: &str,
        id: u64,
        observation: CompletionObservation,
    ) {
        self.with_active_application_counters(function, id, |counters| {
            if observation.success {
                counters.success = counters.success.saturating_add(1);
            } else {
                counters.error = counters.error.saturating_add(1);
            }
            match observation.start {
                Some(StartKind::Cold) => {
                    counters.cold_start = counters.cold_start.saturating_add(1);
                }
                Some(StartKind::Warm) => {
                    counters.warm_start = counters.warm_start.saturating_add(1);
                }
                None => {}
            }
        });
    }

    fn with_active_application_counters(
        &self,
        function: &str,
        id: u64,
        update: impl FnOnce(&mut ApplicationCounters),
    ) {
        let mut entries = self.inner.entries();
        let Some(entry) = entries.get_mut(function) else {
            return;
        };
        if !entry.lifecycle_owned {
            return;
        }
        let Some(current) = entry.current.as_mut() else {
            return;
        };
        if current.generation.id != id || !current.phase.admits_new_work() {
            return;
        }
        update(&mut current.application_counters);
    }

    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    pub(crate) fn record_offload_attempt(
        &self,
        target: &FunctionGeneration,
        trigger: OffloadTrigger,
    ) {
        self.with_active_application_counters(&target.function, target.id, |counters| {
            let value = &mut counters.offload.attempts[trigger as usize];
            *value = value.saturating_add(1);
        });
    }

    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    pub(crate) fn record_offload_failure(&self, target: &FunctionGeneration) {
        self.with_active_application_counters(&target.function, target.id, |counters| {
            let value = &mut counters.offload.failures;
            *value = value.saturating_add(1);
        });
    }

    /// Records one terminal settlement's timers under the same atomic
    /// generation-check authority as the retry counter. E2e and the completion
    /// path/outcome series fire for every real terminal settlement; active
    /// attempt timers fire only when `active` is a real attempt. A stale or
    /// unowned name is a no-op, so a late settlement cannot touch a
    /// replacement's timers.
    pub(crate) fn record_terminal_timers_if_generation(
        &self,
        function: &str,
        id: u64,
        terminal: TerminalTiming,
        active: ActiveTiming,
    ) {
        let wall_ms = wall_clock_millis();
        let timers = {
            let entries = self.inner.entries();
            let Some(entry) = entries.get(function) else {
                return;
            };
            if !entry.lifecycle_owned {
                return;
            }
            let Some(current) = entry.current.as_ref() else {
                return;
            };
            if current.generation.id != id || !current.phase.admits_new_work() {
                return;
            }
            Arc::clone(
                current
                    .timers
                    .as_ref()
                    .expect("active generation owns timers"),
            )
        };
        // The generation fence was checked under the capacity authority; the
        // cloned owner can only be this generation's timers, never a
        // replacement's. Recording happens under the function timer mutex.
        timers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .record_terminal(wall_ms, terminal, active);
    }

    /// Names of current active, lifecycle-owned timer owners. Cheap copy under
    /// the capacity lock; the caller snapshots each function separately.
    pub(crate) fn timer_function_names(&self) -> Vec<String> {
        let entries = self.inner.entries();
        entries
            .iter()
            .filter_map(|(function, entry)| {
                let current = entry.current.as_ref()?;
                if !entry.lifecycle_owned || !current.phase.admits_new_work() {
                    return None;
                }
                Some(function.clone())
            })
            .collect()
    }

    /// Detached coherent snapshot of one function's timers. The capacity lock
    /// is released before the bucket arrays are copied under the function's own
    /// timer mutex. Removed/retired generations return `None`.
    pub(crate) fn function_timer_snapshot(&self, function: &str) -> Option<FunctionTimerSnapshot> {
        let timers = {
            let entries = self.inner.entries();
            let entry = entries.get(function)?;
            if !entry.lifecycle_owned {
                return None;
            }
            let current = entry.current.as_ref()?;
            if !current.phase.admits_new_work() {
                return None;
            }
            Arc::clone(
                current
                    .timers
                    .as_ref()
                    .expect("active generation owns timers"),
            )
        };
        let wall_ms = wall_clock_millis();
        Some(
            timers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .snapshot(wall_ms),
        )
    }

    /// Generation-scoped governor scalars from the same timer authority used by
    /// export. No histogram access and no allocation of a replacement's state.
    #[allow(dead_code)] // observation contract is also tested in builds without the governor
    pub(crate) fn metric_snapshot(
        &self,
        function: &str,
        id: u64,
    ) -> Option<FunctionMetricSnapshot> {
        let (timers, generation, dispatched, in_flight) = {
            let entries = self.inner.entries();
            let entry = entries.get(function)?;
            if !entry.lifecycle_owned {
                return None;
            }
            let current = entry.current.as_ref()?;
            if current.generation.id != id || !current.phase.admits_new_work() {
                return None;
            }
            (
                Arc::clone(
                    current
                        .timers
                        .as_ref()
                        .expect("active generation owns timers"),
                ),
                current.generation.clone(),
                current.application_counters.dispatch,
                i32::try_from(current.retained).unwrap_or(i32::MAX),
            )
        };
        let timers = timers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (service_count, service_nanos) = timers.service_totals();
        let (e2e_count, e2e_nanos) = timers.e2e_totals();
        Some(FunctionMetricSnapshot {
            generation,
            service: DurationTotals {
                count: service_count,
                total_millis: service_nanos as f64 / 1_000_000.0,
            },
            end_to_end: DurationTotals {
                count: e2e_count,
                total_millis: e2e_nanos as f64 / 1_000_000.0,
            },
            dispatched,
            in_flight,
        })
    }

    /// Records one retry observation only when the immutable logical generation
    /// is still the current active, lifecycle-owned incarnation. The check and
    /// increment are atomic under the entry mutex. An absent/unowned/stale name
    /// is a no-op; this never recreates a removed series.
    pub(crate) fn record_retry_if_generation(&self, function: &str, id: u64) {
        let mut entries = self.inner.entries();
        let Some(entry) = entries.get_mut(function) else {
            return;
        };
        if !entry.lifecycle_owned {
            return;
        }
        let Some(current) = entry.current.as_mut() else {
            return;
        };
        if current.generation.id != id || !current.phase.admits_new_work() {
            return;
        }
        current.application_counters.retry = current.application_counters.retry.saturating_add(1);
    }

    /// The nine application counters for every active, lifecycle-owned
    /// registration. Eager zero series are therefore emitted in the core build
    /// too; removal excludes the entry immediately and re-registration starts
    /// from a fresh generation's zero cells.
    pub(crate) fn application_metric_snapshot(&self) -> BTreeMap<String, ApplicationCounters> {
        let entries = self.inner.entries();
        entries
            .iter()
            .filter_map(|(function, entry)| {
                let current = entry.current.as_ref()?;
                if !entry.lifecycle_owned || !current.phase.admits_new_work() {
                    return None;
                }
                Some((function.clone(), current.application_counters))
            })
            .collect()
    }

    /// Records one admission/replay observation in the current active,
    /// lifecycle-owned generation. An absent name, a retired current
    /// generation or an unowned standalone entry is a no-op. Events are
    /// name-scoped, matching Java's admission call sites; this never creates an
    /// entry and never invokes a callback.
    pub(crate) fn record_queue_metric(&self, function: &str, metric: QueueMetric) {
        let mut entries = self.inner.entries();
        let Some(entry) = entries.get_mut(function) else {
            return;
        };
        if !entry.lifecycle_owned {
            return;
        }
        let Some(current) = entry.current.as_mut() else {
            return;
        };
        if !current.phase.admits_new_work() {
            return;
        }
        let path = metric.path_index();
        match metric {
            QueueMetric::Admitted(_) => {
                current.queue_counters.admitted[path] =
                    current.queue_counters.admitted[path].saturating_add(1);
            }
            QueueMetric::Refused(_) => {
                current.queue_counters.refused[path] =
                    current.queue_counters.refused[path].saturating_add(1);
            }
            QueueMetric::Replayed(_) => {
                current.queue_counters.replayed[path] =
                    current.queue_counters.replayed[path].saturating_add(1);
            }
        }
    }

    /// Records one sync gateway admission or refusal in the active
    /// lifecycle-owned generation. A removed function's cells are not
    /// recreated: retirement stops admitting new work and a late event is a
    /// no-op.
    #[cfg(feature = "sync-queue")]
    pub(crate) fn record_sync_metric(&self, function: &str, metric: SyncQueueMetric) {
        let mut entries = self.inner.entries();
        let Some(entry) = entries.get_mut(function) else {
            return;
        };
        if !entry.lifecycle_owned {
            return;
        }
        let Some(current) = entry.current.as_mut() else {
            return;
        };
        if !current.phase.admits_new_work() {
            return;
        }
        match metric {
            SyncQueueMetric::Admitted => {
                current.sync_counters.admitted = current.sync_counters.admitted.saturating_add(1);
            }
            SyncQueueMetric::Rejected(reason) => {
                current.sync_counters.rejected = current.sync_counters.rejected.saturating_add(1);
                let index = reason.index();
                current.sync_counters.rejected_by_reason[index] =
                    current.sync_counters.rejected_by_reason[index].saturating_add(1);
            }
        }
    }

    /// The sync module's registered per-function series. Removal is immediate:
    /// a retired generation is excluded even while its entry drains.
    #[cfg(feature = "sync-queue")]
    pub(crate) fn sync_metric_snapshot(&self) -> BTreeMap<String, SyncQueueFunctionSnapshot> {
        let entries = self.inner.entries();
        entries
            .iter()
            .filter_map(|(function, entry)| {
                let current = entry.current.as_ref()?;
                if !entry.lifecycle_owned || !current.phase.admits_new_work() {
                    return None;
                }
                Some((
                    function.clone(),
                    SyncQueueFunctionSnapshot {
                        capacity: current.sync_capacity,
                        counters: current.sync_counters,
                    },
                ))
            })
            .collect()
    }

    /// Bounded snapshot of current active capacity, including unowned entries
    /// whose fields are needed to interpret a gauge name already present in the
    /// engine's maintained reservation map. Counters are emitted only for
    /// lifecycle-owned entries by the caller. No ticket enumeration occurs.
    pub(crate) fn queue_metric_snapshot(&self) -> BTreeMap<String, QueueFunctionSnapshot> {
        let entries = self.inner.entries();
        entries
            .iter()
            .filter_map(|(function, entry)| {
                let current = entry.current.as_ref()?;
                if !current.phase.admits_new_work() {
                    return None;
                }
                Some((
                    function.clone(),
                    QueueFunctionSnapshot {
                        lifecycle_owned: entry.lifecycle_owned,
                        in_flight: current.retained,
                        effective: current.effective,
                        can_dispatch: current.can_dispatch(),
                        counters: current.queue_counters,
                    },
                ))
            })
            .collect()
    }

    /// Exact locked readiness read used as the engine's in-gate runnable observation.
    /// Allocation-free; it observes, it does not reserve. Authoritative acquisition is
    /// still the lifecycle's `try_acquire` outside the gate.
    #[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn can_dispatch(&self, generation: &FunctionGeneration) -> bool {
        let entries = self.inner.entries();
        // Only the current generation can be ACTIVE; retired generations retained for
        // drain are never dispatchable. Match `is_active` directly instead of scanning
        // the draining map.
        entries
            .get(&generation.function)
            .and_then(|entry| entry.current.as_ref())
            .is_some_and(|current| current.generation == *generation && current.can_dispatch())
    }

    /// Snapshot of the active generation, or `None` when absent or retired. This
    /// read takes the entry mutex; it is not lock-free.
    #[cfg(test)]
    pub(crate) fn state(&self, function: &str) -> Option<CapacitySnapshot> {
        let entries = self.inner.entries();
        let entry = entries.get(function)?;
        let current = entry.current.as_ref()?;
        current.phase.admits_new_work().then(|| current.snapshot())
    }

    /// Snapshot of one generation, including a retained draining generation.
    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn generation_state(
        &self,
        generation: &FunctionGeneration,
    ) -> Option<CapacitySnapshot> {
        let entries = self.inner.entries();
        let entry = entries.get(&generation.function)?;
        entry.find(generation).map(CapacityState::snapshot)
    }

    /// Active generation by name. Production queue admission resolves this at
    /// initial ticket publication; it never creates a standalone entry.
    #[cfg(any(test, feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn active_generation(&self, function: &str) -> Option<FunctionGeneration> {
        let entries = self.inner.entries();
        let current = entries.get(function)?.current.as_ref()?;
        current
            .phase
            .admits_new_work()
            .then(|| current.generation.clone())
    }

    #[cfg(test)]
    pub(crate) fn configured_concurrency(&self, function: &str) -> i32 {
        self.state(function)
            .map_or(0, |snapshot| snapshot.configured)
    }

    #[cfg(test)]
    pub(crate) fn effective_concurrency(&self, function: &str) -> i32 {
        self.state(function)
            .map_or(0, |snapshot| snapshot.effective)
    }

    /// In-flight count of the active generation only; retired drain bookkeeping is
    /// not reported as active work.
    #[cfg(test)]
    pub(crate) fn in_flight(&self, function: &str) -> usize {
        self.state(function)
            .map_or(0, |snapshot| snapshot.in_flight)
    }

    /// Diagnostic held-slot counts across active and draining generations,
    /// omitting zero-retained entries. Observation only; not an admission
    /// authority and not atomic with other resource classes.
    pub(crate) fn in_flight_by_generation_id(&self) -> BTreeMap<u64, usize> {
        let entries = self.inner.entries();
        let mut counts = BTreeMap::new();
        for entry in entries.values() {
            if let Some(current) = &entry.current
                && current.retained > 0
            {
                *counts.entry(current.generation.id).or_insert(0) += current.retained;
            }
            for state in entry.draining.values() {
                if state.retained > 0 {
                    *counts.entry(state.generation.id).or_insert(0) += state.retained;
                }
            }
        }
        counts
    }

    /// Number of inactive generations still retained while their slots drain.
    #[cfg(test)]
    pub(crate) fn retired_generation_count(&self) -> usize {
        let entries = self.inner.entries();
        entries
            .values()
            .map(|entry| {
                let retired_current = if entry
                    .current
                    .as_ref()
                    .is_some_and(|current| !current.phase.admits_new_work())
                {
                    1
                } else {
                    0
                };
                retired_current + entry.draining.len()
            })
            .sum()
    }

    #[cfg(test)]
    pub(crate) fn entry_count(&self) -> usize {
        self.inner.entries().len()
    }

    /// Attempt-scoped acquisition. Only the exact active generation admits; the
    /// ceiling check and increment are atomic under the entry mutex. The lease calls
    /// `on_released` once after accounting, including when it drains a retired
    /// generation, instead of notifying capacity listeners.
    pub(crate) fn try_acquire<F>(
        &self,
        generation: &FunctionGeneration,
        on_released: F,
    ) -> Option<DispatchLease>
    where
        F: FnOnce() + Send + 'static,
    {
        let acquired = {
            let mut entries = self.inner.entries();
            let entry = entries.get_mut(&generation.function)?;
            let current = entry.current.as_mut()?;
            if current.generation != *generation || !current.phase.admits_new_work() {
                false
            } else {
                current.try_acquire_slot()
            }
        };
        if !acquired {
            return None;
        }

        Some(DispatchLease {
            generation: generation.clone(),
            action: Some(ReleaseAction::Generation {
                inner: Arc::clone(&self.inner),
                callback: Box::new(on_released),
            }),
        })
    }

    /// Name-based standalone acquisition used by Java-compatible initial direct
    /// dispatch. Creation and the first retain happen under one entry-mutex
    /// acquisition, so unowned cleanup cannot introduce a refusal gap. An
    /// unowned entry uses the supplied configured concurrency; a lifecycle-owned
    /// entry keeps the registered limit.
    pub(crate) fn try_acquire_direct(
        &self,
        function: &str,
        configured: i32,
    ) -> Option<DispatchLease> {
        if crate::java_text::java_is_blank(function) {
            return None;
        }

        let acquired_generation = {
            let mut entries = self.inner.entries();
            if !entries.contains_key(function) {
                let new_generation = mint_generation(function).ok()?;
                let entry = Entry {
                    current: Some(CapacityState::new(
                        new_generation,
                        configured,
                        i32::MAX,
                        self.inner.profile,
                    )),
                    ..Entry::default()
                };
                entries.insert(function.to_string(), entry);
            }
            let entry = entries.get_mut(function)?;
            let lifecycle_owned = entry.lifecycle_owned;
            let current = entry.current.as_mut()?;
            // Java's active-generation lookup refuses a retired current state
            // before touching its configuration. A retired entry keeps draining
            // under its own identity; name admission must not resurrect it.
            if !current.phase.admits_new_work() {
                None
            } else {
                if !lifecycle_owned {
                    current.configure(configured);
                }
                if current.try_acquire_slot() {
                    Some(current.generation.clone())
                } else {
                    None
                }
            }
        };
        let generation = acquired_generation?;

        Some(DispatchLease {
            generation,
            action: Some(ReleaseAction::Direct {
                inner: Arc::clone(&self.inner),
            }),
        })
    }

    #[cfg(test)]
    pub(crate) fn set_effective_concurrency(&self, function: &str, effective: i32) {
        let opened = {
            let mut entries = self.inner.entries();
            let Some(entry) = entries.get_mut(function) else {
                return;
            };
            let Some(current) = entry.current.as_mut() else {
                return;
            };
            if !current.phase.admits_new_work() {
                return;
            }
            let was_dispatchable = current.can_dispatch();
            current.set_effective(effective);
            !was_dispatchable && current.can_dispatch()
        };

        if opened {
            self.inner.notify_capacity_available(function);
        }
    }

    /// Runs a synchronous controller operation only while the exact supplied
    /// generation is the current active, lifecycle-owned one. The entry mutex is
    /// held for the operation; callers must not notify or await inside it.
    #[cfg(feature = "concurrency-control")]
    fn with_current_controller<T>(
        &self,
        function: &str,
        id: u64,
        operation: impl FnOnce(&mut CapacityState) -> T,
    ) -> Option<T> {
        let mut entries = self.inner.entries();
        let entry = entries.get_mut(function)?;
        if !entry.lifecycle_owned {
            return None;
        }
        let current = entry.current.as_mut()?;
        if current.generation.id != id || !current.phase.admits_new_work() {
            return None;
        }
        Some(operation(current))
    }

    /// FIXED selects the configured ceiling and exports target 0.
    #[cfg(feature = "concurrency-control")]
    pub(crate) fn controller_fixed(
        &self,
        function: &str,
        id: u64,
        configured: i32,
    ) -> Option<bool> {
        self.with_current_controller(function, id, |current| {
            current.apply_controller_decision(
                configured,
                ControllerDecision {
                    mode: ConcurrencyControlMode::Fixed,
                    target_in_flight_per_pod: 0,
                },
            )
        })
    }

    /// STATIC computes the per-pod target but exports the raw configured target
    /// (0 when absent), matching the source coordinator.
    #[cfg(feature = "concurrency-control")]
    pub(crate) fn controller_static(
        &self,
        function: &str,
        id: u64,
        configured: i32,
        control: Option<&ConcurrencyControlConfig>,
        ready_replicas: i32,
    ) -> Option<bool> {
        self.with_current_controller(function, id, |current| {
            let effective = static_effective_concurrency_core(configured, control, ready_replicas);
            let target = control
                .and_then(|control| control.target_in_flight_per_pod)
                .unwrap_or(0)
                .max(0);
            current.apply_controller_decision(
                effective,
                ControllerDecision {
                    mode: ConcurrencyControlMode::StaticPerPod,
                    target_in_flight_per_pod: target,
                },
            )
        })
    }

    /// ADAPTIVE lazily initializes per-generation state with the controller's
    /// own defaults, then updates the target and effective limit.
    #[cfg(feature = "concurrency-control")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn controller_adaptive(
        &self,
        function: &str,
        id: u64,
        configured: i32,
        control: Option<&ConcurrencyControlConfig>,
        default_target: i32,
        ready_replicas: i32,
        latency_count: i64,
        latency_total_ms: f64,
        now_epoch_ms: i64,
    ) -> Option<bool> {
        self.with_current_controller(function, id, |current| {
            let (effective, target) = {
                let controller = current.controller_mut();
                if controller.adaptive.is_none() {
                    let initial = control
                        .map(adaptive_initial_target)
                        .unwrap_or(default_target);
                    controller.adaptive = Some(AdaptiveState::new(initial));
                }
                let state = controller.adaptive.as_mut().expect("adaptive state exists");
                let effective = adaptive_effective_concurrency_core(
                    configured,
                    control,
                    ready_replicas,
                    state,
                    latency_count,
                    latency_total_ms,
                    now_epoch_ms,
                );
                // The coordinator's property fallback is read after computation
                // created the state; the state target is therefore authoritative.
                let target = controller
                    .adaptive
                    .as_ref()
                    .map_or(default_target, |state| state.target_in_flight_per_pod);
                (effective, target)
            };
            current.apply_controller_decision(
                effective,
                ControllerDecision {
                    mode: ConcurrencyControlMode::AdaptivePerPod,
                    target_in_flight_per_pod: target,
                },
            )
        })
    }

    /// BUDGETED phase one: sample the service interval and produce one numeric
    /// demand. No capacity or decision is changed here; allocation happens once
    /// after every demand is collected.
    #[cfg(feature = "concurrency-control")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn controller_budgeted_demand(
        &self,
        function: &str,
        id: u64,
        configured: i32,
        control: Option<&ConcurrencyControlConfig>,
        in_flight: i32,
        latency_count: i64,
        latency_total_ms: f64,
        now_epoch_ms: i64,
    ) -> Option<Demand> {
        self.with_current_controller(function, id, |current| {
            let controller = current.controller_mut();
            let interval = latency_interval(
                &mut controller.slo.intervals,
                latency_count,
                latency_total_ms,
                now_epoch_ms,
            );
            slo_demand(
                configured,
                control,
                interval.mean_latency_ms,
                interval.throughput_rps,
                in_flight,
                &mut controller.slo,
            )
        })
    }

    /// BUDGETED phase two: feed the accepted grant back into the SLO state and
    /// apply it only if this is still the current active generation.
    #[cfg(feature = "concurrency-control")]
    pub(crate) fn controller_budgeted_grant(
        &self,
        function: &str,
        id: u64,
        granted: i32,
    ) -> Option<bool> {
        self.with_current_controller(function, id, |current| {
            {
                let controller = current.controller_mut();
                slo_record_grant(&mut controller.slo, granted);
            }
            current.apply_controller_decision(
                granted,
                ControllerDecision {
                    mode: ConcurrencyControlMode::Budgeted,
                    target_in_flight_per_pod: granted,
                },
            )
        })
    }

    /// SOJOURN samples its two intervals and forecast under the generation
    /// fence, then applies the computed limit.
    #[cfg(feature = "concurrency-control")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn controller_sojourn(
        &self,
        function: &str,
        id: u64,
        configured: i32,
        control: Option<&ConcurrencyControlConfig>,
        queue_size: i32,
        in_flight: i32,
        e2e_count: i64,
        e2e_total_ms: f64,
        service_count: i64,
        service_total_ms: f64,
        queue_depth: i32,
        now_epoch_ms: i64,
    ) -> Option<bool> {
        self.with_current_controller(function, id, |current| {
            let controller = current.controller_mut();
            let limit = sojourn_limit(
                configured,
                queue_size,
                control,
                in_flight,
                e2e_count,
                e2e_total_ms,
                service_count,
                service_total_ms,
                queue_depth,
                now_epoch_ms,
                &mut controller.sojourn,
            );
            current.apply_controller_decision(
                limit,
                ControllerDecision {
                    mode: ConcurrencyControlMode::Sojourn,
                    target_in_flight_per_pod: limit,
                },
            )
        })
    }

    /// Generation-owned decisions for the advanced metrics renderer. Retirement
    /// removes the decision immediately; a replacement starts without one.
    #[cfg(feature = "concurrency-control")]
    pub(crate) fn controller_decision_snapshot(&self) -> BTreeMap<String, ControllerDecision> {
        let entries = self.inner.entries();
        entries
            .iter()
            .filter_map(|(function, entry)| {
                let current = entry.current.as_ref()?;
                if !entry.lifecycle_owned || !current.phase.admits_new_work() {
                    return None;
                }
                current
                    .decision
                    .map(|decision| (function.clone(), decision))
            })
            .collect()
    }

    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    pub(crate) fn record_scaling_decision(
        &self,
        generation: &FunctionGeneration,
        decision: ScalingDecision,
    ) {
        let mut entries = self.inner.entries();
        if let Some(entry) = entries.get_mut(&generation.function)
            && entry.lifecycle_owned
            && let Some(current) = &mut entry.current
            && current.generation == *generation
            && current.phase.admits_new_work()
        {
            current.scaling_decision = Some(decision);
        }
    }

    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    pub(crate) fn scaling_decision_snapshot(&self) -> BTreeMap<String, ScalingDecision> {
        self.inner
            .entries()
            .iter()
            .filter_map(|(name, entry)| {
                let current = entry.current.as_ref()?;
                current
                    .scaling_decision
                    .map(|decision| (name.clone(), decision))
            })
            .collect()
    }

    /// Publish an observed replica limit for exactly the selected generation.
    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn publish_replica_capacity(
        &self,
        generation: &FunctionGeneration,
        ready: i32,
        publish_before: Option<tokio::time::Instant>,
        expires_at: Option<tokio::time::Instant>,
    ) -> bool {
        let opened = {
            let mut entries = self.inner.entries();
            let Some(current) = entries
                .get_mut(&generation.function)
                .and_then(|entry| entry.current.as_mut())
                .filter(|current| {
                    current.generation == *generation && current.phase.admits_new_work()
                })
            else {
                return false;
            };
            let now = tokio::time::Instant::now();
            if publish_before.is_some_and(|deadline| deadline <= now)
                || expires_at.is_some_and(|deadline| deadline <= now)
            {
                return false;
            }
            let was_dispatchable = current.can_dispatch();
            current.set_effective(ready);
            current.replica_paused = ready == 0;
            current.replica_deadline = expires_at;
            !was_dispatchable && current.can_dispatch()
        };
        if opened {
            self.inner.notify_capacity_available(&generation.function);
        }
        true
    }

    /// Replica lifecycle fence, independent of governor limits and temporary idle
    /// pauses. Returns `false` for an absent, retired or superseded generation.
    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn set_replica_dispatch_paused(
        &self,
        generation: &FunctionGeneration,
        paused: bool,
    ) -> bool {
        let opened = {
            let mut entries = self.inner.entries();
            let Some(entry) = entries.get_mut(&generation.function) else {
                return false;
            };
            let Some(current) = entry.current.as_mut() else {
                return false;
            };
            if current.generation != *generation || !current.phase.admits_new_work() {
                return false;
            }
            let was_dispatchable = current.can_dispatch();
            current.replica_paused = paused;
            !was_dispatchable && current.can_dispatch()
        };

        if opened {
            self.inner.notify_capacity_available(&generation.function);
        }
        true
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        all(
            feature = "autoscaler",
            any(test, feature = "container-deployment-provider")
        )
    ))]
    pub(crate) fn track_wake_up<'a>(
        &'a self,
        generation: &'a FunctionGeneration,
    ) -> Option<WakeUpWaiter<'a>> {
        let mut entries = self.inner.entries();
        let entry = entries.get_mut(&generation.function)?;
        let current = entry.current.as_mut()?;
        if !entry.lifecycle_owned
            || current.generation != *generation
            || !current.phase.admits_new_work()
        {
            return None;
        }
        // The generation owns the only sender. Closing it signals retirement
        // even if the caller is suspended in a readiness read or a poll delay.
        let retirement = current
            .wake_up_waiters
            .get_or_insert_with(|| tokio::sync::watch::channel(()).0)
            .subscribe();
        Some(WakeUpWaiter {
            capacity: self,
            generation,
            retirement: Some(retirement),
        })
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    pub(crate) fn deployment_wake_up_metrics(&self) -> DeploymentWakeUpMetrics {
        let entries = self.inner.entries();
        let mut metrics = DeploymentWakeUpMetrics::default();
        for current in entries.values().filter_map(|entry| entry.current.as_ref()) {
            if current.phase.admits_new_work() {
                let waiting = current.wake_up_waiters.is_some();
                metrics.waiting += usize::from(waiting);
                metrics.tracked += usize::from(waiting || current.wake_up_mutation);
            }
        }
        metrics
    }

    /// Marks the catalog worker's actual wake-up or downscale operation for metrics.
    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    pub(crate) fn track_wake_up_mutation<'a>(
        &'a self,
        generation: &'a FunctionGeneration,
    ) -> Option<WakeUpMutation<'a>> {
        let mut entries = self.inner.entries();
        let entry = entries.get_mut(&generation.function)?;
        let current = entry.current.as_mut()?;
        if !entry.lifecycle_owned
            || current.generation != *generation
            || !current.phase.admits_new_work()
        {
            return None;
        }
        debug_assert!(
            !current.wake_up_mutation,
            "catalog mutations must be serialized"
        );
        current.wake_up_mutation = true;
        Some(WakeUpMutation {
            capacity: self,
            generation,
        })
    }

    /// Pause dispatch only when the live generation owns no dispatch leases.
    /// The returned owner carries no mutex guard and can span provider I/O.
    #[cfg(any(
        test,
        all(
            feature = "autoscaler",
            any(
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )
        )
    ))]
    pub(crate) fn try_pause_idle(
        &self,
        generation: &FunctionGeneration,
    ) -> Option<IdleResumeGuard> {
        {
            let mut entries = self.inner.entries();
            let current = entries.get_mut(&generation.function)?.current.as_mut()?;
            if current.generation != *generation
                || !current.phase.admits_new_work()
                || current.retained != 0
                || current.dispatch_paused
            {
                return None;
            }
            current.dispatch_paused = true;
        }

        Some(IdleResumeGuard {
            inner: Arc::clone(&self.inner),
            generation: generation.clone(),
        })
    }

    #[cfg(test)]
    pub(crate) fn run_if_idle(
        &self,
        generation: &FunctionGeneration,
        operation: impl FnOnce() -> bool,
    ) -> bool {
        let Some(_resume) = self.try_pause_idle(generation) else {
            return false;
        };
        operation()
    }
}

enum ReleaseAction {
    Generation {
        inner: Arc<Inner>,
        callback: Box<dyn FnOnce() + Send>,
    },
    Direct {
        inner: Arc<Inner>,
    },
}

/// Counts one waiting invocation without taking a second dispatch lease.
#[cfg(any(
    feature = "k8s-deployment-provider",
    all(
        feature = "autoscaler",
        any(test, feature = "container-deployment-provider")
    )
))]
pub(crate) struct WakeUpWaiter<'a> {
    capacity: &'a CapacityRegistry,
    generation: &'a FunctionGeneration,
    retirement: Option<tokio::sync::watch::Receiver<()>>,
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    all(
        feature = "autoscaler",
        any(test, feature = "container-deployment-provider")
    )
))]
impl WakeUpWaiter<'_> {
    pub(crate) async fn retired(&mut self) {
        let _ = self
            .retirement
            .as_mut()
            .expect("live waiter")
            .changed()
            .await;
    }
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    all(
        feature = "autoscaler",
        any(test, feature = "container-deployment-provider")
    )
))]
impl Drop for WakeUpWaiter<'_> {
    fn drop(&mut self) {
        let mut entries = self.capacity.inner.entries();
        drop(self.retirement.take());
        if let Some(current) = entries
            .get_mut(&self.generation.function)
            .and_then(|entry| entry.current.as_mut())
            && current.generation == *self.generation
            && current
                .wake_up_waiters
                .as_ref()
                .is_some_and(|sender| sender.receiver_count() == 0)
        {
            current.wake_up_waiters = None;
        }
    }
}

#[cfg(all(
    feature = "autoscaler",
    any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    )
))]
pub(crate) struct WakeUpMutation<'a> {
    capacity: &'a CapacityRegistry,
    generation: &'a FunctionGeneration,
}

#[cfg(all(
    feature = "autoscaler",
    any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    )
))]
impl Drop for WakeUpMutation<'_> {
    fn drop(&mut self) {
        let mut entries = self.capacity.inner.entries();
        if let Some(current) = entries
            .get_mut(&self.generation.function)
            .and_then(|entry| entry.current.as_mut())
            && current.generation == *self.generation
        {
            current.wake_up_mutation = false;
        }
    }
}

/// Non-clone ownership handle. Explicit release and `Drop` release exactly once.
pub(crate) struct DispatchLease {
    generation: FunctionGeneration,
    action: Option<ReleaseAction>,
}

impl DispatchLease {
    pub(crate) fn generation(&self) -> &FunctionGeneration {
        &self.generation
    }

    #[cfg(test)]
    pub(crate) fn is_released(&self) -> bool {
        self.action.is_none()
    }

    pub(crate) fn release(&mut self) {
        let Some(action) = self.action.take() else {
            return;
        };
        match action {
            ReleaseAction::Generation { inner, callback } => {
                // Account under the lock, then invoke the callback after unlocking.
                inner.release_slot(&self.generation);
                callback();
            }
            ReleaseAction::Direct { inner } => {
                inner.release_direct(&self.generation);
            }
        }
    }
}

impl Drop for DispatchLease {
    fn drop(&mut self) {
        self.release();
    }
}

/// Resume only the captured generation on success, error or cancellation.
#[cfg(any(
    test,
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
pub(crate) struct IdleResumeGuard {
    inner: Arc<Inner>,
    generation: FunctionGeneration,
}

#[cfg(any(
    test,
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
impl Drop for IdleResumeGuard {
    fn drop(&mut self) {
        let mut entries = self.inner.entries();
        let Some(entry) = entries.get_mut(&self.generation.function) else {
            return;
        };

        let mut resumed_current = false;
        let mut should_notify = false;
        if let Some(current) = entry.current.as_mut()
            && current.generation == self.generation
        {
            current.dispatch_paused = false;
            resumed_current = true;
            should_notify = current.phase.admits_new_work() && current.can_dispatch();
        }
        if !resumed_current && let Some(draining) = entry.draining.get_mut(&self.generation) {
            draining.dispatch_paused = false;
        }
        drop(entries);

        if should_notify {
            self.inner
                .notify_capacity_available(&self.generation.function);
        }
    }
}

#[cfg(test)]
fn validate_function(function: &str) -> Result<(), CapacityError> {
    FunctionGeneration::new(function, 1)
        .map(|_| ())
        .map_err(|_| CapacityError::BlankFunction)
}

/// Mints a positive process-wide generation id from the shared checked
/// allocator. Exhaustion is reported rather than wrapping or reusing an id.
fn mint_generation(function: &str) -> Result<FunctionGeneration, CapacityError> {
    let id = crate::generation::allocate().ok_or(CapacityError::GenerationExhausted)?;
    FunctionGeneration::new(function, id).map_err(|_| CapacityError::BlankFunction)
}

#[cfg(test)]
#[path = "../tests/support/capacity_root_review.rs"]
mod root_review;

#[cfg(all(test, feature = "async-queue"))]
#[path = "../tests/support/queue_metrics_review.rs"]
mod queue_metrics_review;

#[cfg(test)]
mod application_metric_tests {
    use super::*;
    use crate::timer::{AttemptTiming, TimerOutcome, TimerPath};
    use std::time::Instant;

    fn generation(function: &str, id: u64) -> FunctionGeneration {
        FunctionGeneration::new(function, id).expect("valid generation")
    }

    #[cfg(any(feature = "autoscaler", feature = "k8s-deployment-provider"))]
    #[test]
    fn wake_up_waiters_are_counted_by_generation_and_cannot_debit_a_replacement() {
        let registry = CapacityRegistry::new();
        let first = generation("echo", 1);
        let replacement = generation("echo", 2);
        let other = generation("other", 3);
        registry.install_generation("echo", first.clone(), 20, 100);
        registry.install_generation("other", other.clone(), 20, 100);

        let old_waiter = registry.track_wake_up(&first).unwrap();
        let concurrent_waiter = registry.track_wake_up(&first).unwrap();
        let other_waiter = registry.track_wake_up(&other).unwrap();
        assert_eq!(registry.deployment_wake_up_metrics().waiting, 2);
        drop(concurrent_waiter);
        assert_eq!(registry.deployment_wake_up_metrics().waiting, 2);

        registry.retire_generation(&first);
        assert_eq!(registry.deployment_wake_up_metrics().waiting, 1);
        // A caller can capture this generation before retirement and arrive at
        // publication after it. Neither retirement nor replacement can admit it.
        assert!(registry.track_wake_up(&first).is_none());
        registry.install_generation("echo", replacement.clone(), 20, 100);
        assert!(registry.track_wake_up(&first).is_none());
        assert_eq!(registry.deployment_wake_up_metrics().waiting, 1);
        let new_waiter = registry.track_wake_up(&replacement).unwrap();
        drop(old_waiter);
        assert_eq!(registry.deployment_wake_up_metrics().waiting, 2);
        drop(other_waiter);
        drop(new_waiter);
        assert_eq!(
            registry.deployment_wake_up_metrics(),
            DeploymentWakeUpMetrics::default()
        );
    }

    #[cfg(feature = "autoscaler")]
    #[test]
    fn wake_up_mutation_stays_tracked_without_waiters() {
        let registry = CapacityRegistry::new();
        let first = generation("echo", 1);
        let replacement = generation("echo", 2);
        registry.install_generation("echo", first.clone(), 20, 100);
        let mutation = registry.track_wake_up_mutation(&first).unwrap();
        let waiter = registry.track_wake_up(&first).unwrap();
        assert_eq!(
            registry.deployment_wake_up_metrics(),
            DeploymentWakeUpMetrics {
                waiting: 1,
                tracked: 1
            }
        );
        drop(waiter);
        assert_eq!(
            registry.deployment_wake_up_metrics(),
            DeploymentWakeUpMetrics {
                waiting: 0,
                tracked: 1
            }
        );

        registry.retire_generation(&first);
        registry.install_generation("echo", replacement.clone(), 20, 100);
        let new_mutation = registry.track_wake_up_mutation(&replacement).unwrap();
        drop(mutation);
        assert_eq!(
            registry.deployment_wake_up_metrics(),
            DeploymentWakeUpMetrics {
                waiting: 0,
                tracked: 1
            }
        );
        drop(new_mutation);
        assert_eq!(
            registry.deployment_wake_up_metrics(),
            DeploymentWakeUpMetrics::default()
        );
    }

    #[test]
    fn zero_series_preserve_on_update_and_remove_immediately() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 1, i32::MAX);
        assert_eq!(
            registry.application_metric_snapshot()["fn"],
            ApplicationCounters::default(),
            "registered functions expose eager zero cells"
        );

        registry.record_application_metric("fn", ApplicationMetric::Enqueue);
        registry.record_application_metric("fn", ApplicationMetric::QueueRejected);
        registry.record_application_metric("fn", ApplicationMetric::Dispatch);
        registry.record_application_metric("fn", ApplicationMetric::Timeout);
        registry.record_retry_if_generation("fn", 99);
        registry.record_retry_if_generation("fn", 1);
        let counted = registry.application_metric_snapshot()["fn"];
        assert_eq!(
            counted,
            ApplicationCounters {
                enqueue: 1,
                queue_rejected: 1,
                dispatch: 1,
                retry: 1,
                timeout: 1,
                ..ApplicationCounters::default()
            }
        );

        // An idempotent update adopts the live generation and preserves cells.
        registry.install_generation("fn", generation("fn", 2), 2, i32::MAX);
        assert_eq!(registry.application_metric_snapshot()["fn"], counted);

        registry.retire_generation(&first);
        assert!(
            !registry.application_metric_snapshot().contains_key("fn"),
            "removal hides every application series immediately"
        );
        registry.record_application_metric("fn", ApplicationMetric::Dispatch);
        registry.record_retry_if_generation("fn", 1);
        assert!(
            !registry.application_metric_snapshot().contains_key("fn"),
            "late events cannot recreate removed series"
        );
    }

    #[test]
    fn re_registration_starts_at_zero_and_name_scope_differs_from_retry_fence() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 1, i32::MAX);
        registry.record_application_metric("fn", ApplicationMetric::Enqueue);
        registry.retire_generation(&first);

        let replacement = generation("fn", 3);
        registry.install_generation("fn", replacement.clone(), 1, i32::MAX);
        assert_eq!(
            registry.application_metric_snapshot()["fn"],
            ApplicationCounters::default(),
            "re-registration starts from a fresh generation's zero cells"
        );

        // Java's name-scoped events may land on the replacement's current meters.
        registry.record_application_metric("fn", ApplicationMetric::Timeout);
        assert_eq!(
            registry.application_metric_snapshot()["fn"].timeout,
            1,
            "name-scoped late events follow the replacement by name"
        );

        // Retry is generation-fenced: the old identity cannot touch the replacement.
        registry.record_retry_if_generation("fn", 1);
        assert_eq!(registry.application_metric_snapshot()["fn"].retry, 0);
        registry.record_retry_if_generation("fn", 3);
        assert_eq!(registry.application_metric_snapshot()["fn"].retry, 1);
    }

    #[test]
    fn completion_cells_count_and_fence_the_admitted_generation() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 1, i32::MAX);
        assert_eq!(
            registry.application_metric_snapshot()["fn"],
            ApplicationCounters::default(),
            "registered functions expose eager zero outcome cells"
        );

        registry.record_completion_if_generation(
            "fn",
            1,
            CompletionObservation {
                success: true,
                start: Some(StartKind::Cold),
            },
        );
        registry.record_completion_if_generation(
            "fn",
            1,
            CompletionObservation {
                success: false,
                start: Some(StartKind::Warm),
            },
        );
        registry.record_completion_if_generation(
            "fn",
            1,
            CompletionObservation {
                success: false,
                start: None,
            },
        );
        let counted = registry.application_metric_snapshot()["fn"];
        assert_eq!(counted.success, 1);
        assert_eq!(counted.error, 2);
        assert_eq!(counted.cold_start, 1);
        assert_eq!(counted.warm_start, 1);

        // A stale identity cannot touch the current generation.
        registry.record_completion_if_generation(
            "fn",
            99,
            CompletionObservation {
                success: true,
                start: Some(StartKind::Cold),
            },
        );
        assert_eq!(registry.application_metric_snapshot()["fn"], counted);

        registry.retire_generation(&first);
        registry.record_completion_if_generation(
            "fn",
            1,
            CompletionObservation {
                success: true,
                start: Some(StartKind::Cold),
            },
        );
        assert!(
            !registry.application_metric_snapshot().contains_key("fn"),
            "late completion cannot recreate a removed series"
        );

        let replacement = generation("fn", 3);
        registry.install_generation("fn", replacement.clone(), 1, i32::MAX);
        assert_eq!(
            registry.application_metric_snapshot()["fn"],
            ApplicationCounters::default(),
            "re-registration starts from a fresh generation's zero cells"
        );
        for success in [true, false] {
            registry.record_completion_if_generation(
                "fn",
                1,
                CompletionObservation {
                    success,
                    start: Some(StartKind::Cold),
                },
            );
            assert_eq!(
                registry.application_metric_snapshot()["fn"],
                ApplicationCounters::default(),
                "a completion admitted under the old generation is fenced from the replacement"
            );
        }
        registry.record_completion_if_generation(
            "fn",
            3,
            CompletionObservation {
                success: false,
                start: Some(StartKind::Warm),
            },
        );
        let replacement_counted = registry.application_metric_snapshot()["fn"];
        assert_eq!(replacement_counted.error, 1);
        assert_eq!(replacement_counted.warm_start, 1);
        assert_eq!(replacement_counted.success, 0);
        assert_eq!(replacement_counted.cold_start, 0);
    }

    #[test]
    fn generic_path_cells_are_lifecycle_owned_in_every_build() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 1, 8);
        assert_eq!(
            registry.queue_metric_snapshot()["fn"].counters,
            QueueCounters::default(),
            "registered functions expose eager zero path cells"
        );

        registry.record_queue_metric("fn", QueueMetric::Admitted(InvocationKind::Sync));
        registry.record_queue_metric("fn", QueueMetric::Replayed(InvocationKind::Async));
        let counted = registry.queue_metric_snapshot()["fn"].counters;
        assert_eq!(counted.admitted, [1, 0]);
        assert_eq!(counted.refused, [0, 0]);
        assert_eq!(counted.replayed, [0, 1]);

        // An idempotent update adopts the live generation and preserves cells.
        registry.install_generation("fn", generation("fn", 2), 2, 8);
        assert_eq!(registry.queue_metric_snapshot()["fn"].counters, counted);

        registry.retire_generation(&first);
        assert!(
            !registry.queue_metric_snapshot().contains_key("fn"),
            "removal hides every generic path series immediately"
        );
        registry.record_queue_metric("fn", QueueMetric::Admitted(InvocationKind::Sync));
        assert!(!registry.queue_metric_snapshot().contains_key("fn"));

        let replacement = generation("fn", 3);
        registry.install_generation("fn", replacement, 1, 8);
        assert_eq!(
            registry.queue_metric_snapshot()["fn"].counters,
            QueueCounters::default(),
            "re-registration starts from a fresh generation's zero cells"
        );
    }

    fn timing(base: Instant, path: TimerPath, outcome: TimerOutcome) -> TerminalTiming {
        TerminalTiming {
            admitted_at: base,
            settled_at: base + std::time::Duration::from_millis(65),
            path,
            outcome,
        }
    }

    #[test]
    fn terminal_timers_record_active_and_passive_paths_and_fence_generations() {
        let registry = CapacityRegistry::with_profile(MetricsProfile::Advanced);
        assert!(registry.metric_snapshot("fn", 1).is_none());
        assert!(registry.timer_function_names().is_empty());
        assert!(registry.application_metric_snapshot().is_empty());
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 1, 8);
        registry.record_application_metric("fn", ApplicationMetric::Dispatch);

        let base = Instant::now();
        let terminal = timing(base, TimerPath::Async, TimerOutcome::Timeout);
        let active = ActiveTiming::Attempt(AttemptTiming {
            enqueued_at: base + std::time::Duration::from_millis(5),
            started_at: Some(base + std::time::Duration::from_millis(15)),
            cold: true,
            init_ms: Some(42),
        });
        registry.record_terminal_timers_if_generation("fn", 1, terminal, active);

        let timers = registry
            .function_timer_snapshot("fn")
            .expect("current timer owner");
        assert_eq!(timers.latency.count, 1);
        assert_eq!(timers.latency.sum_nanos, 50_000_000);
        assert_eq!(timers.e2e.count, 1);
        assert_eq!(timers.e2e.sum_nanos, 65_000_000);
        let detailed = timers.detailed.as_ref().expect("detailed timers");
        assert_eq!(detailed.queue_wait.sum_nanos, 10_000_000);
        assert_eq!(detailed.init.sum_nanos, 42_000_000);
        assert_eq!(detailed.completion[1][2].count, 1);
        assert_eq!(detailed.completion[1][2].sum_nanos, 65_000_000);
        assert!(timers.latency.buckets.is_some());

        let metric = registry
            .metric_snapshot("fn", 1)
            .expect("current generation");
        assert_eq!(metric.service.count, 1);
        assert_eq!(metric.service.total_millis, 50.0);
        assert_eq!(metric.end_to_end.count, 1);
        assert_eq!(metric.end_to_end.total_millis, 65.0);
        assert_eq!(metric.dispatched, 1);
        assert!(registry.metric_snapshot("fn", 99).is_none());

        // Passive settlement (NO_ATTEMPT) records e2e/completion but no
        // attempt timers.
        registry.record_terminal_timers_if_generation(
            "fn",
            1,
            timing(base, TimerPath::Sync, TimerOutcome::Error),
            ActiveTiming::NoAttempt,
        );
        let timers = registry
            .function_timer_snapshot("fn")
            .expect("current timer owner");
        assert_eq!(timers.latency.count, 1, "no passive service sample");
        assert_eq!(timers.e2e.count, 2);
        assert_eq!(
            timers
                .detailed
                .as_ref()
                .expect("detailed timers")
                .completion[0][1]
                .count,
            1
        );

        registry.retire_generation(&first);
        for _ in 0..100 {
            assert!(registry.metric_snapshot("fn", 1).is_none());
            assert!(registry.function_timer_snapshot("fn").is_none());
        }
        assert!(registry.timer_function_names().is_empty());
        assert!(registry.application_metric_snapshot().is_empty());

        let replacement = generation("fn", 2);
        registry.install_generation("fn", replacement.clone(), 1, 8);
        let current = registry.metric_snapshot("fn", 2).expect("replacement");
        assert_eq!(current.generation, replacement);
        assert_eq!(current.dispatched, 0);
        assert_eq!(current.service.count, 0);
        assert_eq!(current.end_to_end.count, 0);
        assert_eq!(metric.generation, first);
        assert_eq!(metric.dispatched, 1);
        assert_eq!(metric.service.total_millis, 50.0);
        assert_eq!(metric.end_to_end.total_millis, 65.0);
    }

    #[test]
    fn basic_profile_allocates_no_detailed_timers_or_histograms() {
        let registry = CapacityRegistry::with_profile(MetricsProfile::Basic);
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 1, 8);
        let base = Instant::now();
        registry.record_terminal_timers_if_generation(
            "fn",
            1,
            timing(base, TimerPath::Sync, TimerOutcome::Success),
            ActiveTiming::Attempt(AttemptTiming {
                enqueued_at: base,
                started_at: Some(base + std::time::Duration::from_millis(5)),
                cold: true,
                init_ms: Some(7),
            }),
        );
        let timers = registry
            .function_timer_snapshot("fn")
            .expect("current timer owner");
        assert_eq!(timers.latency.count, 1);
        assert_eq!(timers.e2e.count, 1);
        assert!(timers.latency.buckets.is_none());
        assert!(timers.e2e.buckets.is_none());
        assert!(timers.detailed.is_none());
    }

    #[test]
    fn detached_function_snapshot_is_not_mutated_by_a_later_terminal() {
        let registry = CapacityRegistry::with_profile(MetricsProfile::Advanced);
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 1, 8);
        let base = Instant::now();
        registry.record_terminal_timers_if_generation(
            "fn",
            1,
            timing(base, TimerPath::Sync, TimerOutcome::Success),
            ActiveTiming::Attempt(AttemptTiming {
                enqueued_at: base,
                started_at: Some(base + std::time::Duration::from_millis(5)),
                cold: false,
                init_ms: None,
            }),
        );
        let old = registry
            .function_timer_snapshot("fn")
            .expect("current timer owner");
        assert_eq!(old.e2e.count, 1);
        assert_eq!(old.e2e.cumulative_at(crate::timer::FINITE_BUCKETS - 1), 1);
        assert_eq!(old.e2e.sum_nanos, 65_000_000);

        registry.record_terminal_timers_if_generation(
            "fn",
            1,
            timing(base, TimerPath::Sync, TimerOutcome::Success),
            ActiveTiming::Attempt(AttemptTiming {
                enqueued_at: base,
                started_at: Some(base + std::time::Duration::from_millis(5)),
                cold: false,
                init_ms: None,
            }),
        );
        assert_eq!(old.e2e.count, 1, "old snapshot keeps its frozen count");
        assert_eq!(old.e2e.cumulative_at(crate::timer::FINITE_BUCKETS - 1), 1);
        assert_eq!(old.e2e.sum_nanos, 65_000_000);

        let fresh = registry
            .function_timer_snapshot("fn")
            .expect("current timer owner");
        assert_eq!(fresh.e2e.count, 2);
        assert_eq!(fresh.e2e.cumulative_at(crate::timer::FINITE_BUCKETS - 1), 2);
        assert_eq!(fresh.e2e.sum_nanos, 130_000_000);
        assert_eq!(
            fresh.e2e.cumulative_at(crate::timer::FINITE_BUCKETS - 1),
            2,
            "finite buckets never exceed the frozen +Inf count"
        );
    }

    #[test]
    fn standalone_unowned_entries_are_no_ops() {
        let registry = CapacityRegistry::new();
        registry
            .register_inner("standalone", 1, false)
            .expect("standalone registration");
        registry.record_application_metric("standalone", ApplicationMetric::Enqueue);
        registry.record_retry_if_generation("standalone", 1);
        registry.record_completion_if_generation(
            "standalone",
            1,
            CompletionObservation {
                success: true,
                start: Some(StartKind::Cold),
            },
        );
        assert!(
            registry.application_metric_snapshot().is_empty(),
            "standalone/unowned capacity never installs lifecycle series"
        );
    }
}

#[cfg(all(test, feature = "sync-queue"))]
mod sync_metrics_tests {
    use super::*;
    use crate::sync_queue::SyncQueueRejectReason;

    fn generation(function: &str, id: u64) -> FunctionGeneration {
        FunctionGeneration::new(function, id).expect("valid generation")
    }

    #[test]
    fn sync_counters_progress_while_a_registration_listener_is_held() {
        use std::{sync::mpsc, thread, time::Duration};

        let registry = Arc::new(CapacityRegistry::new());
        registry.register("a", 1).unwrap();
        let other = registry.register("b", 1).unwrap();
        let held = registry.try_acquire(&other, || {}).unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        registry.add_capacity_listener(move |function| {
            if function == "b" {
                entered_tx.send(()).unwrap();
                let _ = release_rx.lock().unwrap().recv();
            }
        });

        let registering = Arc::clone(&registry);
        let registration = thread::spawn(move || registering.register("b", 2).unwrap());
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("re-registration reached its listener");

        let updating = Arc::clone(&registry);
        let (updated_tx, updated_rx) = mpsc::channel();
        let update = thread::spawn(move || {
            updating.record_sync_metric("a", SyncQueueMetric::Admitted);
            updating
                .record_sync_metric("a", SyncQueueMetric::Rejected(SyncQueueRejectReason::Depth));
            updated_tx
                .send(updating.sync_metric_snapshot()["a"].counters)
                .unwrap();
        });
        let while_listener_is_held = updated_rx.recv_timeout(Duration::from_secs(2));
        let registration_is_waiting = !registration.is_finished();
        release_tx.send(()).unwrap();
        assert_eq!(registration.join().unwrap(), other);
        update.join().unwrap();

        assert!(registration_is_waiting);
        let counters = while_listener_is_held
            .expect("updating another function does not wait for the listener");
        assert_eq!(counters.admitted, 1);
        assert_eq!(counters.rejected, 1);
        assert_eq!(counters.rejected_by_reason, [1, 0, 0]);
        drop(held);
    }

    #[test]
    fn sync_metric_churn_reclaims_owner_entries_without_touching_a_live_function() {
        let registry = CapacityRegistry::new();
        registry.install_generation("live", generation("live", 1), 1, 4);
        registry.record_sync_metric("live", SyncQueueMetric::Admitted);
        let live = registry.sync_metric_snapshot();
        assert_eq!(live["live"].counters.admitted, 1);
        for id in 2..=1_001 {
            let name = format!("removed-{id}");
            let generation = generation(&name, id);
            registry.install_generation(&name, generation.clone(), 1, 2);
            registry.record_sync_metric(&name, SyncQueueMetric::Admitted);
            assert_eq!(registry.sync_metric_snapshot()[&name].counters.admitted, 1);
            registry.retire_generation(&generation);
            assert_eq!(registry.entry_count(), 1, "{name} was retained");
            registry.retire_generation(&generation);
            registry.record_sync_metric(&name, SyncQueueMetric::Admitted);
            assert_eq!(registry.entry_count(), 1, "{name} was recreated");
            let exported = registry.sync_metric_snapshot();
            assert_eq!(exported.len(), 1);
            assert_eq!(exported["live"].counters, live["live"].counters);
        }
        assert_eq!(registry.retired_generation_count(), 0);
    }

    #[test]
    fn sync_series_register_update_remove_and_rezero_without_recreation() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        let (chosen, _) = registry.install_generation("fn", first.clone(), 1, 4);
        assert_eq!(chosen, first);
        let entry = registry.sync_metric_snapshot()["fn"];
        assert_eq!(entry.capacity, 4);
        assert_eq!(entry.counters, SyncQueueCounters::default());

        registry.record_sync_metric("fn", SyncQueueMetric::Admitted);
        registry.record_sync_metric(
            "fn",
            SyncQueueMetric::Rejected(SyncQueueRejectReason::Depth),
        );
        registry.record_sync_metric(
            "fn",
            SyncQueueMetric::Rejected(SyncQueueRejectReason::EstWait),
        );
        registry.record_sync_metric(
            "fn",
            SyncQueueMetric::Rejected(SyncQueueRejectReason::Timeout),
        );
        let counters = registry.sync_metric_snapshot()["fn"].counters;
        assert_eq!(counters.admitted, 1);
        assert_eq!(counters.rejected, 3);
        assert_eq!(counters.rejected_by_reason, [1, 1, 1]);

        // An idempotent re-registration updates capacity without resetting.
        let (chosen, _) = registry.install_generation("fn", generation("fn", 2), 1, 8);
        assert_eq!(chosen, first, "the active generation is adopted");
        let updated = registry.sync_metric_snapshot()["fn"];
        assert_eq!(updated.capacity, 8);
        assert_eq!(updated.counters, counters);

        registry.retire_generation(&first);
        assert!(
            !registry.sync_metric_snapshot().contains_key("fn"),
            "removal drops every sync series immediately"
        );
        registry.record_sync_metric("fn", SyncQueueMetric::Admitted);
        assert!(
            !registry.sync_metric_snapshot().contains_key("fn"),
            "a late event cannot recreate removed series"
        );

        let replacement = generation("fn", 3);
        registry.install_generation("fn", replacement.clone(), 1, 2);
        let fresh = registry.sync_metric_snapshot()["fn"];
        assert_eq!(fresh.counters, SyncQueueCounters::default());
        assert_eq!(fresh.capacity, 2);

        registry.record_sync_metric("fn", SyncQueueMetric::Admitted);
        registry.retire_generation(&first);
        assert_eq!(
            registry.sync_metric_snapshot()["fn"].counters.admitted,
            1,
            "a stale retire cannot erase the replacement"
        );
    }
}

#[cfg(test)]
#[path = "../tests/support/timer_ownership_root_review.rs"]
mod timer_ownership_root_review;

#[cfg(all(test, feature = "concurrency-control"))]
mod controller_state_tests {
    use super::*;
    use nanofaas_protocol::{ConcurrencyControlConfig, ConcurrencyControlMode};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn generation(function: &str, id: u64) -> FunctionGeneration {
        FunctionGeneration::new(function, id).expect("valid generation")
    }

    fn adaptive_control(target: Option<i32>) -> ConcurrencyControlConfig {
        ConcurrencyControlConfig {
            mode: Some(ConcurrencyControlMode::AdaptivePerPod),
            target_in_flight_per_pod: target,
            min_target_in_flight_per_pod: Some(1),
            max_target_in_flight_per_pod: Some(8),
            upscale_cooldown_ms: Some(0),
            downscale_cooldown_ms: Some(0),
            high_load_threshold: Some(0.5),
            low_load_threshold: Some(0.15),
            target_latency_ms: None,
            weight: None,
        }
    }

    fn static_control(target: Option<i32>) -> ConcurrencyControlConfig {
        ConcurrencyControlConfig {
            mode: Some(ConcurrencyControlMode::StaticPerPod),
            target_in_flight_per_pod: target,
            min_target_in_flight_per_pod: None,
            max_target_in_flight_per_pod: None,
            upscale_cooldown_ms: None,
            downscale_cooldown_ms: None,
            high_load_threshold: None,
            low_load_threshold: None,
            target_latency_ms: None,
            weight: None,
        }
    }

    #[test]
    fn adaptive_missing_target_uses_internal_two_not_property_fallback() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 20, 100);
        let control = adaptive_control(None);
        assert_eq!(
            registry.controller_adaptive("fn", first.id, 20, Some(&control), 7, 1, 0, 0.0, 0),
            Some(false)
        );
        assert_eq!(
            registry.controller_decision_snapshot()["fn"].target_in_flight_per_pod,
            2
        );
    }

    #[test]
    fn inactive_mode_retains_adaptive_state_until_retirement() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 20, 100);
        let control = adaptive_control(Some(4));

        assert_eq!(
            registry.controller_adaptive("fn", first.id, 20, Some(&control), 7, 1, 10, 100.0, 0),
            Some(false)
        );
        assert_eq!(
            registry.controller_decision_snapshot()["fn"].target_in_flight_per_pod,
            5
        );
        assert_eq!(registry.controller_fixed("fn", first.id, 20), Some(false));
        assert_eq!(
            registry.controller_decision_snapshot()["fn"].target_in_flight_per_pod,
            0
        );
        assert_eq!(
            registry.controller_adaptive("fn", first.id, 20, Some(&control), 7, 1, 20, 400.0, 1000),
            Some(false)
        );
        assert_eq!(
            registry.controller_decision_snapshot()["fn"].target_in_flight_per_pod,
            4,
            "a fixed tick must not recreate the adaptive target at its initial value"
        );
    }

    #[test]
    fn retirement_drops_decision_and_state_and_replacement_starts_empty() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 20, 100);
        let control = adaptive_control(Some(4));
        assert_eq!(
            registry.controller_adaptive("fn", first.id, 20, Some(&control), 7, 1, 10, 100.0, 0),
            Some(false)
        );
        assert!(registry.controller_decision_snapshot().contains_key("fn"));

        registry.retire_generation(&first);
        assert!(registry.controller_decision_snapshot().is_empty());
        assert_eq!(
            registry.controller_adaptive("fn", first.id, 20, Some(&control), 7, 1, 10, 100.0, 1),
            None
        );

        let replacement = generation("fn", 2);
        registry.install_generation("fn", replacement.clone(), 20, 100);
        assert!(registry.controller_decision_snapshot().is_empty());
        assert_eq!(
            registry.controller_fixed("fn", replacement.id, 20),
            Some(false)
        );
        assert_eq!(
            registry.controller_decision_snapshot()["fn"].mode,
            ConcurrencyControlMode::Fixed
        );
    }

    #[test]
    fn patch_ceiling_is_applied_at_application_time() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 20, 100);
        let control = static_control(Some(5));
        assert_eq!(
            registry.controller_static("fn", first.id, 20, Some(&control), 1),
            Some(false)
        );
        assert_eq!(registry.effective_concurrency("fn"), 5);
        assert_eq!(
            registry.controller_decision_snapshot()["fn"].target_in_flight_per_pod,
            5
        );

        // A PATCH install keeps the generation and controller history while
        // lowering the configured ceiling. The application-time clamp wins.
        registry.install_generation("fn", first.clone(), 4, 100);
        assert_eq!(
            registry.controller_static("fn", first.id, 4, Some(&control), 1),
            Some(false)
        );
        assert_eq!(registry.effective_concurrency("fn"), 4);
        assert_eq!(
            registry.controller_decision_snapshot()["fn"].target_in_flight_per_pod,
            5
        );
    }

    #[test]
    fn increased_effective_limit_reports_an_opening_without_releasing_leases() {
        let registry = CapacityRegistry::new();
        let first = generation("fn", 1);
        registry.install_generation("fn", first.clone(), 4, 100);
        let lease = registry.try_acquire(&first, || {}).expect("capacity lease");
        registry.set_effective_concurrency("fn", 0);
        assert_eq!(registry.in_flight("fn"), 1);

        let notified = Arc::new(AtomicUsize::new(0));
        let listener = Arc::clone(&notified);
        registry.add_capacity_listener(move |_| {
            listener.fetch_add(1, Ordering::SeqCst);
        });
        let opened = registry
            .controller_fixed("fn", first.id, 4)
            .expect("active generation");
        if opened {
            registry.notify_capacity_available("fn");
        }
        assert_eq!(notified.load(Ordering::SeqCst), 1);
        assert_eq!(registry.in_flight("fn"), 1, "held lease is not cancelled");
        drop(lease);
        assert_eq!(registry.in_flight("fn"), 0);
    }
}

#[cfg(all(test, feature = "concurrency-control"))]
#[path = "../tests/support/governor_capacity_root_review.rs"]
mod governor_capacity_root_review;
