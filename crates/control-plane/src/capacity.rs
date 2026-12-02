//! Private, test-only native generation/capacity foundation (M3 Task 1).
//!
//! This module is compiled only under `#[cfg(test)]`. It is not a delivered queue
//! module and is not present in the production binary.
//!
//! # Locking
//!
//! All registry entry state lives behind one `Mutex<HashMap<String, Entry>>`.
//! Snapshot reads (`state`, `active_generation`, `generation_state`, the gauge
//! accessors) acquire that mutex and are therefore **not lock-free**. The module is
//! synchronous: there is no `.await` in it, so no lock can be held across an await.
//! Capacity listeners and generation-release callbacks are invoked only after the
//! entry mutex is released, so they may re-enter the registry. The listener list has
//! its own mutex, taken only to clone the current listeners; it is never acquired
//! while the entry mutex is held.
//!
//! # Ownership
//!
//! A generation lease is non-clone and owns its release action in an `Option`, so an
//! explicit `release` and `Drop` together release exactly once. Generation IDs are
//! minted from one process-wide counter and checked for exhaustion rather than
//! wrapping. A retired generation stays in its entry until its last lease returns;
//! releasing an old generation never touches the active replacement.

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::scheduler::FunctionGeneration;

/// Process-wide, not per registry: a generation minted by one registry must never
/// compare equal to one minted by another.
static NEXT_GENERATION_ID: AtomicU64 = AtomicU64::new(1);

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
}

impl CapacityState {
    fn new(generation: FunctionGeneration, configured: i32) -> Self {
        let configured = configured.max(1);
        Self {
            generation,
            phase: GenerationPhase::Active,
            retained: 0,
            configured,
            effective: configured,
            dispatch_paused: false,
            replica_paused: false,
        }
    }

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
    fn set_effective(&mut self, effective: i32) {
        self.effective = effective.clamp(0, self.configured);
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
}

type Listener = Arc<dyn Fn(&str) + Send + Sync>;

struct Inner {
    entries: Mutex<HashMap<String, Entry>>,
    listeners: Mutex<Vec<Listener>>,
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
            if catch_unwind(AssertUnwindSafe(|| listener(function))).is_err() {
                // A listener failure must not undo or repeat the accounting transition.
            }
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
        if entry.fully_drained() {
            entries.remove(&generation.function);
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
        Self {
            inner: Arc::new(Inner {
                entries: Mutex::new(HashMap::new()),
                listeners: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Listeners that refer back to this registry or their owner must capture a
    /// Weak reference, so the stored listener cannot keep its own owner alive.
    pub(crate) fn add_capacity_listener<F>(&self, listener: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        self.inner.listeners().push(Arc::new(listener));
    }

    /// Registers or re-registers a function. An active generation keeps its identity
    /// and adopts the new configured concurrency. A retired generation with held
    /// slots is retained for drain and a fresh generation is minted.
    pub(crate) fn register(
        &self,
        function: &str,
        configured: i32,
    ) -> Result<FunctionGeneration, CapacityError> {
        self.register_inner(function, configured, true)
    }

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
                    entry.current = Some(CapacityState::new(new_generation.clone(), configured));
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
                entry.current = Some(CapacityState::new(new_generation.clone(), configured));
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

    /// Retires the current generation. The entry stays while any generation still
    /// holds a slot, and disappears once everything has drained.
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
    pub(crate) fn is_active(&self, generation: &FunctionGeneration) -> bool {
        let entries = self.inner.entries();
        entries
            .get(&generation.function)
            .and_then(|entry| entry.current.as_ref())
            .is_some_and(|current| {
                current.generation == *generation && current.phase.admits_new_work()
            })
    }

    /// Exact locked readiness read used as the engine's in-gate runnable observation.
    /// Allocation-free; it observes, it does not reserve. Authoritative acquisition is
    /// still the lifecycle's `try_acquire` outside the gate.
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
    pub(crate) fn state(&self, function: &str) -> Option<CapacitySnapshot> {
        let entries = self.inner.entries();
        let entry = entries.get(function)?;
        let current = entry.current.as_ref()?;
        current.phase.admits_new_work().then(|| current.snapshot())
    }

    /// Snapshot of one generation, including a retained draining generation.
    pub(crate) fn generation_state(
        &self,
        generation: &FunctionGeneration,
    ) -> Option<CapacitySnapshot> {
        let entries = self.inner.entries();
        let entry = entries.get(&generation.function)?;
        entry.find(generation).map(CapacityState::snapshot)
    }

    pub(crate) fn active_generation(&self, function: &str) -> Option<FunctionGeneration> {
        self.state(function).map(|snapshot| snapshot.generation)
    }

    pub(crate) fn configured_concurrency(&self, function: &str) -> i32 {
        self.state(function)
            .map_or(0, |snapshot| snapshot.configured)
    }

    pub(crate) fn effective_concurrency(&self, function: &str) -> i32 {
        self.state(function)
            .map_or(0, |snapshot| snapshot.effective)
    }

    /// In-flight count of the active generation only; retired drain bookkeeping is
    /// not reported as active work.
    pub(crate) fn in_flight(&self, function: &str) -> usize {
        self.state(function)
            .map_or(0, |snapshot| snapshot.in_flight)
    }

    /// Number of inactive generations still retained while their slots drain.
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

    /// Name-based standalone acquisition used by the core direct dispatch path. It
    /// auto-registers a function that has no lifecycle registration; such an entry
    /// may have its configured concurrency updated by later direct acquisitions. An
    /// entry owned by `register` keeps the configuration its lifecycle set.
    pub(crate) fn try_acquire_direct(
        &self,
        function: &str,
        configured: i32,
    ) -> Option<DispatchLease> {
        validate_function(function).ok()?;

        {
            let entries = self.inner.entries();
            if !entries.contains_key(function) {
                drop(entries);
                self.register_inner(function, configured, false).ok()?;
            }
        }

        let acquired_generation = {
            let mut entries = self.inner.entries();
            let entry = entries.get_mut(function)?;
            let lifecycle_owned = entry.lifecycle_owned;
            let current = entry.current.as_mut()?;
            if !lifecycle_owned {
                current.configure(configured);
            }
            if current.phase.admits_new_work() && current.try_acquire_slot() {
                Some(current.generation.clone())
            } else {
                None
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

    /// Replica lifecycle fence, independent of governor limits and temporary idle
    /// pauses. Returns `false` for an absent, retired or superseded generation.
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

    /// Excludes new acquisitions while an idle generation changes its deployment.
    /// The operation runs outside all capacity locks; the captured generation is
    /// resumed even on failure, panic or replacement, and only the same generation
    /// still being current can signal an opening.
    pub(crate) fn run_if_idle<F>(&self, generation: &FunctionGeneration, operation: F) -> bool
    where
        F: FnOnce() -> bool,
    {
        {
            let mut entries = self.inner.entries();
            let Some(entry) = entries.get_mut(&generation.function) else {
                return false;
            };
            let Some(current) = entry.current.as_mut() else {
                return false;
            };
            if current.generation != *generation
                || !current.phase.admits_new_work()
                || current.retained != 0
                || current.dispatch_paused
            {
                return false;
            }
            current.dispatch_paused = true;
        }

        let _resume = IdleResumeGuard {
            inner: Arc::clone(&self.inner),
            generation: generation.clone(),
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

/// Non-clone ownership handle. Explicit release and `Drop` release exactly once.
pub(crate) struct DispatchLease {
    generation: FunctionGeneration,
    action: Option<ReleaseAction>,
}

impl DispatchLease {
    pub(crate) fn generation(&self) -> &FunctionGeneration {
        &self.generation
    }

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

/// RAII cleanup for `run_if_idle`: resumes the captured generation even when the
/// operation returns `false` or unwinds. It never resurrects a retired generation.
struct IdleResumeGuard {
    inner: Arc<Inner>,
    generation: FunctionGeneration,
}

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

fn validate_function(function: &str) -> Result<(), CapacityError> {
    FunctionGeneration::new(function, 1)
        .map(|_| ())
        .map_err(|_| CapacityError::BlankFunction)
}

/// Mints a positive process-wide generation id. `try_update` fails at `u64::MAX`
/// instead of wrapping, so exhaustion is reported rather than silently reusing an id.
fn mint_generation(function: &str) -> Result<FunctionGeneration, CapacityError> {
    let id = NEXT_GENERATION_ID
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
            current.checked_add(1)
        })
        .map_err(|_| CapacityError::GenerationExhausted)?;
    FunctionGeneration::new(function, id).map_err(|_| CapacityError::BlankFunction)
}

#[cfg(test)]
#[path = "../tests/support/capacity_root_review.rs"]
mod root_review;
