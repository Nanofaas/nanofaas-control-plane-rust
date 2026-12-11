//! Ordinary managed replica admission shared by the deployment providers.
//!
//! This is the private foundation for the ordinary (non-physical
//! slot) path of the original Java `ManagedReplicaPool`. One mutex-protected
//! state owns ordered membership, readiness, round-robin cursor, limits,
//! closed state and global/per-Pod in-flight counts. It performs no I/O, has no
//! tasks/timers/probes/executors, and does not integrate logical-generation
//! fencing or physical HTTP dispatch ownership. Those remain provider gates.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

pub(crate) const DEFAULT_LIMIT: usize = 4;

pub(crate) fn per_replica_concurrency(configured: Option<i32>) -> i32 {
    configured.unwrap_or(DEFAULT_LIMIT as i32).max(1)
}

/// Approved D27 correction. Cap the product to the signed Java range and
/// keep a positive pool limit even when there are no ready replicas.
pub(crate) fn pool_global_limit(backends: usize, per_replica: i32) -> usize {
    let count = backends.min(i32::MAX as usize) as u64;
    let per_replica = per_replica.max(1) as u64;
    count
        .saturating_mul(per_replica)
        .min(i32::MAX as u64)
        .max(1) as usize
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PoolLimitError;

impl std::fmt::Display for PoolLimitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("positive global and per-Pod limits required")
    }
}

impl std::error::Error for PoolLimitError {}

#[derive(Debug, Default)]
struct Slot {
    in_flight: usize,
    /// Present in the caller-supplied ordered membership.
    member: bool,
    /// Eligible for admission. Readiness is per slot, so names without a slot
    /// are never eligible.
    ready: bool,
    draining: bool,
    #[cfg(any(
        test,
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    drained_at: Option<tokio::sync::watch::Sender<Option<tokio::time::Instant>>>,
}

#[derive(Debug)]
struct State {
    /// Ordered membership exactly as supplied by the caller; duplicates are
    /// preserved. The watcher already supplies sorted, deduplicated addresses.
    /// Membership and readiness live in each slot; this Vec drives round robin.
    backends: Vec<String>,
    slots: HashMap<String, Slot>,
    cursor: usize,
    in_flight: usize,
    max_in_flight: usize,
    per_pod: usize,
    closed: bool,
}

impl Default for State {
    fn default() -> Self {
        Self {
            backends: Vec::new(),
            slots: HashMap::new(),
            cursor: 0,
            in_flight: 0,
            max_in_flight: DEFAULT_LIMIT,
            per_pod: DEFAULT_LIMIT,
            closed: false,
        }
    }
}

/// Private ordinary admission pool. All mutation and accounting goes through
/// the single `State` mutex; leases share the same authority.
pub(crate) struct ManagedReplicaPool {
    state: Arc<Mutex<State>>,
}

impl ManagedReplicaPool {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Validates both limits before mutating. Limit reduction keeps every
    /// outstanding lease and its accounting.
    pub(crate) fn update_limits(
        &self,
        max_in_flight: usize,
        per_pod: usize,
    ) -> Result<(), PoolLimitError> {
        if max_in_flight == 0 || per_pod == 0 {
            return Err(PoolLimitError);
        }
        let mut state = self.lock();
        state.max_in_flight = max_in_flight;
        state.per_pod = per_pod;
        Ok(())
    }

    /// Readiness-only update; membership is untouched. Only existing slots
    /// change readiness, so names without a slot remain ineligible.
    #[cfg(test)]
    pub(crate) fn update_ready_backends(&self, ready: Vec<String>) {
        let mut state = self.lock();
        for slot in state.slots.values_mut() {
            slot.ready = false;
        }
        for backend in ready {
            if let Some(slot) = state.slots.get_mut(&backend) {
                slot.ready = true;
            }
        }
    }

    /// Supplied identities become ready. Removed identities remain draining
    /// while they own leases. Kubernetes uses endpoint URLs and local
    /// providers use immutable runtime IDs.
    pub(crate) fn update_backends(&self, backends: Vec<String>) {
        let mut state = self.lock();

        for slot in state.slots.values_mut() {
            slot.member = false;
            slot.ready = false;
            slot.draining = true;
        }
        for backend in &backends {
            let slot = state.slots.entry(backend.clone()).or_default();
            slot.member = true;
            slot.ready = true;
            slot.draining = false;
        }
        state
            .slots
            .retain(|_, slot| slot.member || slot.in_flight > 0);

        state.backends = backends;
    }

    #[cfg(any(
        test,
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn begin_drain(&self, backend: &str) {
        let mut state = self.lock();
        if let Some(slot) = state.slots.get_mut(backend) {
            slot.draining = true;
        }
    }

    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub(crate) fn cancel_drain(&self, backend: &str) {
        if let Some(slot) = self.lock().slots.get_mut(backend) {
            slot.draining = false;
        }
    }

    /// Waits after admission is fenced. Keeping the caller's absolute
    /// deadline lets a provider drain multiple replicas within one budget.
    #[cfg(any(
        test,
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) async fn wait_drained(&self, backend: &str, deadline: tokio::time::Instant) -> bool {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        let mut released = {
            let mut state = self.lock();
            let Some(slot) = state
                .slots
                .get_mut(backend)
                .filter(|slot| slot.in_flight != 0)
            else {
                return tokio::time::Instant::now() < deadline;
            };
            slot.drained_at
                .get_or_insert_with(|| tokio::sync::watch::channel(None).0)
                .subscribe()
        };
        let _ = tokio::time::timeout_at(deadline, released.changed()).await;
        // A waiter may resume after its deadline. The final lease records when
        // it actually released under the same lock as the in-flight count.
        let drained_at = *released.borrow();
        drained_at.is_some_and(|at| at < deadline)
    }

    pub(crate) fn close(&self) {
        self.lock().closed = true;
    }

    /// Admits at most one lease, skipping unready, draining and per-Pod-full
    /// slots while respecting the global cap. The round-robin cursor advances
    /// only after a successful selection.
    pub(crate) fn acquire(&self) -> Option<ManagedReplicaLease> {
        let mut state = self.lock();
        if state.closed || state.in_flight >= state.max_in_flight || state.backends.is_empty() {
            return None;
        }

        let len = state.backends.len();
        let mut selected = None;
        for offset in 0..len {
            let index = (state.cursor + offset) % len;
            let backend = &state.backends[index];
            let Some(slot) = state.slots.get(backend) else {
                continue;
            };
            if slot.ready && !slot.draining && slot.in_flight < state.per_pod {
                selected = Some((index, backend.clone()));
                break;
            }
        }

        let (index, backend) = selected?;
        state.cursor = (index + 1) % len;
        let slot = state
            .slots
            .get_mut(&backend)
            .expect("selected slot remains in membership");
        slot.in_flight += 1;
        state.in_flight += 1;

        Some(ManagedReplicaLease {
            state: Arc::clone(&self.state),
            backend,
            dispatched: false,
            finished: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn in_flight(&self) -> usize {
        self.lock().in_flight
    }

    #[cfg(test)]
    pub(crate) fn retained_slot_count(&self) -> usize {
        self.lock().slots.len()
    }

    #[cfg(test)]
    pub(crate) fn slot_in_flight(&self, backend: &str) -> Option<usize> {
        self.lock().slots.get(backend).map(|slot| slot.in_flight)
    }

    #[cfg(test)]
    pub(crate) fn backend_order(&self) -> Vec<String> {
        self.lock().backends.clone()
    }

    #[cfg(test)]
    pub(crate) fn limits(&self) -> (usize, usize) {
        let state = self.lock();
        (state.max_in_flight, state.per_pod)
    }

    #[cfg(test)]
    pub(crate) fn is_closed(&self) -> bool {
        self.lock().closed
    }
}

impl Drop for ManagedReplicaPool {
    fn drop(&mut self) {
        // The last owner closes the admission authority even without an
        // explicit `close()`. Outstanding leases keep the shared state alive
        // and can still release safely, but cannot dispatch.
        self.close();
    }
}

/// Non-cloneable admission lease. Explicit release and `Drop` both decrement
/// the global and per-Pod counts exactly once. The lease holds only an `Arc` to
/// the shared state; the pool holds no lease references, so there is no cycle.
pub(crate) struct ManagedReplicaLease {
    state: Arc<Mutex<State>>,
    backend: String,
    dispatched: bool,
    finished: bool,
}

#[cfg(any(test, feature = "k8s-deployment-provider"))]
impl crate::deployment_result::DispatchReplica for ManagedReplicaLease {
    fn endpoint_url(&self) -> String {
        Self::endpoint_url(self)
    }

    fn mark_dispatched(&mut self) -> bool {
        Self::mark_dispatched(self)
    }
}

impl ManagedReplicaLease {
    #[cfg(any(
        test,
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn backend(&self) -> &str {
        &self.backend
    }

    #[cfg(any(test, feature = "k8s-deployment-provider"))]
    pub(crate) fn endpoint_url(&self) -> String {
        format!("{}/invoke", self.backend)
    }

    /// Ordinary admission is immediately ready; there is no runtime probe.
    #[cfg(test)]
    pub(crate) fn is_ready(&self) -> bool {
        true
    }

    /// The ordinary path has no physical execution evidence.
    #[cfg(test)]
    pub(crate) fn execution_evidence(&self) -> bool {
        false
    }

    /// Rechecks the state that can invalidate an unsent lease. Successful only
    /// once per lease.
    pub(crate) fn mark_dispatched(&mut self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.finished || self.dispatched || state.closed {
            return false;
        }
        let Some(slot) = state.slots.get(&self.backend) else {
            return false;
        };
        if !slot.ready || slot.draining {
            return false;
        }
        self.dispatched = true;
        true
    }

    /// Idempotent explicit release. The runtime path releases through `Drop`;
    /// this explicit seam is used by the focused admission tests.
    #[cfg(test)]
    pub(crate) fn release(&mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.finished {
            return;
        }
        self.finished = true;

        debug_assert!(state.in_flight > 0, "lease global count is positive");
        state.in_flight -= 1;

        let slot = state
            .slots
            .get_mut(&self.backend)
            .expect("active lease slot remains retained");
        debug_assert!(slot.in_flight > 0, "lease per-Pod count is positive");
        slot.in_flight -= 1;
        #[cfg(any(
            test,
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        ))]
        if slot.in_flight == 0
            && let Some(drained_at) = slot.drained_at.take()
        {
            drained_at.send_replace(Some(tokio::time::Instant::now()));
        }
        let removed_empty = slot.in_flight == 0 && !slot.member;
        if removed_empty {
            state.slots.remove(&self.backend);
        }
    }
}

impl Drop for ManagedReplicaLease {
    fn drop(&mut self) {
        self.release_inner();
    }
}
