use crate::container_readiness::{ExecutionProof, ReadinessProbe};
use nanofaas_protocol::FunctionSpec;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};

const RELEASE_GRACE: Duration = Duration::from_secs(1);

pub(crate) fn enabled_for(spec: &FunctionSpec) -> bool {
    spec.env
        .as_ref()
        .and_then(|env| env.get("NANOFAAS_ONE_SHOT_PROFILE"))
        .is_some_and(|value| value == "true")
}

struct Dispatch {
    execution_id: String,
    attempt: i32,
}

enum Phase {
    Idle,
    Reserved(Arc<Dispatch>),
    Sent {
        dispatch: Arc<Dispatch>,
        release_wait_until: Option<Instant>,
    },
}

struct State {
    phase: Phase,
    draining: bool,
}

struct Slot {
    engine_id: String,
    base_url: String,
    incarnation: String,
    /// Buffered wake shared with the provider's single release observer. A
    /// successful send stores one permit even if the observer is not waiting.
    wake: Arc<tokio::sync::Notify>,
    state: Mutex<State>,
}

impl Slot {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    async fn observe(&self, probe: &ReadinessProbe, dispatch: &Dispatch) -> Option<ExecutionProof> {
        let attempt = dispatch.attempt.to_string();
        probe
            .observe_execution(
                &self.base_url,
                &dispatch.execution_id,
                Some(&attempt),
                &self.incarnation,
            )
            .await
    }

    fn release(&self, dispatch: &Arc<Dispatch>) -> bool {
        let mut state = self.lock();
        if matches!(&state.phase, Phase::Sent { dispatch: current, .. } if Arc::ptr_eq(current, dispatch))
        {
            state.phase = Phase::Idle;
            return true;
        }
        false
    }
}

/// One physical runtime, independent of the lifetime of an HTTP attempt.
/// A replacement gets a distinct slot even when it uses the same address.
pub(crate) struct OneShotReplica(Arc<Slot>);

impl OneShotReplica {
    #[cfg(test)]
    pub(crate) async fn adopt(
        probe: &ReadinessProbe,
        engine_id: String,
        base_url: String,
    ) -> Option<Self> {
        if engine_id.is_empty() {
            return None;
        }
        let incarnation = probe.idle_incarnation(&base_url).await?;
        Self::adopt_with_incarnation(engine_id, base_url, incarnation)
    }

    /// Builds the slot from a positive idle probe already obtained by the
    /// caller during the read-only adoption pass.
    #[cfg(test)]
    pub(crate) fn adopt_with_incarnation(
        engine_id: String,
        base_url: String,
        incarnation: String,
    ) -> Option<Self> {
        Self::adopt_with_incarnation_and_wake(
            engine_id,
            base_url,
            incarnation,
            Arc::new(tokio::sync::Notify::new()),
        )
    }

    /// Provider-owned slots share one buffered wake with the single observer.
    /// Test-only direct slots keep a private wake that no observer consumes.
    pub(crate) fn adopt_with_incarnation_and_wake(
        engine_id: String,
        base_url: String,
        incarnation: String,
        wake: Arc<tokio::sync::Notify>,
    ) -> Option<Self> {
        if engine_id.is_empty() || incarnation.is_empty() {
            return None;
        }
        Some(Self(Arc::new(Slot {
            engine_id,
            base_url,
            incarnation,
            wake,
            state: Mutex::new(State {
                phase: Phase::Idle,
                draining: false,
            }),
        })))
    }

    pub(crate) fn matches_runtime(&self, engine_id: &str, incarnation: &str) -> bool {
        self.0.engine_id == engine_id && self.0.incarnation == incarnation
    }

    /// Exact Engine identity used to key containerd one-shot membership.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub(crate) fn engine_id(&self) -> &str {
        &self.0.engine_id
    }

    pub(crate) fn acquire(&self, execution_id: &str, attempt: i32) -> Option<OneShotLease> {
        if attempt <= 0 || matches!(execution_id, "" | "." | "..") {
            return None;
        }
        let mut state = self.0.lock();
        if state.draining || !matches!(state.phase, Phase::Idle) {
            return None;
        }
        let dispatch = Arc::new(Dispatch {
            execution_id: execution_id.to_owned(),
            attempt,
        });
        state.phase = Phase::Reserved(Arc::clone(&dispatch));
        Some(OneShotLease {
            slot: Arc::clone(&self.0),
            dispatch,
            dispatched: false,
        })
    }

    /// The provider serializes the function-wide ownership check and acquire.
    pub(crate) fn owns_execution(&self, execution_id: &str) -> bool {
        match &self.0.lock().phase {
            Phase::Reserved(dispatch) | Phase::Sent { dispatch, .. } => {
                dispatch.execution_id == execution_id
            }
            Phase::Idle => false,
        }
    }

    /// Cheap pre-filter for the provider's observer: only a sent dispatch
    /// needs a receipt poll, so idle and reserved slots are never cloned into
    /// an observation pass.
    pub(crate) fn is_sent(&self) -> bool {
        matches!(self.0.lock().phase, Phase::Sent { .. })
    }

    /// Only a sent slot whose transport owner has gone away can justify a
    /// brief admission wait. A matching receipt still owns the idle transition.
    pub(crate) fn release_wait_until(&self, now: Instant) -> Option<Instant> {
        let state = self.0.lock();
        match state.phase {
            Phase::Sent {
                release_wait_until: Some(deadline),
                ..
            } if !state.draining && now < deadline => Some(deadline),
            _ => None,
        }
    }

    /// The caller owns observation scheduling. Neither HTTP I/O nor caller
    /// cancellation holds the slot lock. A late observation can affect only
    /// the exact dispatch object that was current when the query began.
    pub(crate) async fn observe_release(&self, probe: &ReadinessProbe) -> bool {
        self.observe_matching_release(probe, |_| true).await
    }

    /// An execution-specific observer may reach the slot after it has already
    /// been reused. Match the attempt while taking the dispatch snapshot.
    #[cfg(test)]
    pub(crate) async fn observe_release_for(
        &self,
        probe: &ReadinessProbe,
        execution_id: &str,
        attempt: i32,
    ) -> bool {
        self.observe_matching_release(probe, |dispatch| {
            dispatch.execution_id == execution_id && dispatch.attempt == attempt
        })
        .await
    }

    async fn observe_matching_release(
        &self,
        probe: &ReadinessProbe,
        matches_dispatch: impl FnOnce(&Dispatch) -> bool,
    ) -> bool {
        let dispatch = match &self.0.lock().phase {
            Phase::Sent { dispatch, .. } if matches_dispatch(dispatch) => Arc::clone(dispatch),
            _ => return false,
        };
        matches!(
            self.0.observe(probe, &dispatch).await,
            Some(ExecutionProof::Released { .. })
        ) && self.0.release(&dispatch)
    }

    /// An unsent reservation and a sent lease both own the slot.
    #[cfg(any(offload_one_shot, test))]
    pub(crate) fn is_idle(&self) -> bool {
        matches!(self.0.lock().phase, Phase::Idle)
    }

    pub(crate) fn routable(&self) -> bool {
        !self.0.lock().draining
    }

    pub(crate) async fn observe_capacity(&self, probe: &ReadinessProbe) -> bool {
        self.routable()
            && probe
                .observes_installed_runtime(&self.0.base_url, &self.0.incarnation)
                .await
            && self.routable()
    }

    pub(crate) fn begin_drain(&self) {
        self.0.lock().draining = true;
    }

    pub(crate) fn is_drained(&self) -> bool {
        let state = self.0.lock();
        state.draining && matches!(state.phase, Phase::Idle)
    }

    /// The caller fences admission with `begin_drain` and supplies the same
    /// absolute deadline to each replica in the drain operation.
    pub(crate) async fn wait_drained(&self, probe: &ReadinessProbe, deadline: Instant) -> bool {
        if Instant::now() >= deadline {
            return false;
        }
        let drained = timeout_at(deadline, async {
            while !self.is_drained() {
                if !self.observe_release(probe).await {
                    sleep(Duration::from_millis(50)).await;
                }
            }
        })
        .await;
        // Tokio can poll a ready response before the deadline timer when both
        // are ready. A receipt can advance the slot but cannot extend the drain.
        drained.is_ok() && Instant::now() < deadline
    }

    /// Call only after the runtime confirms removal or absence of this ID.
    pub(crate) fn confirm_removed(&self, engine_id: &str) -> bool {
        if self.0.engine_id != engine_id {
            return false;
        }
        let mut state = self.0.lock();
        state.draining = true;
        state.phase = Phase::Idle;
        true
    }
}

impl Drop for OneShotReplica {
    fn drop(&mut self) {
        self.begin_drain();
    }
}

/// Owns an unsent reservation. Marking it sent transfers occupancy to the
/// replica, so dropping the dispatch future cannot release a physical slot.
pub(crate) struct OneShotLease {
    slot: Arc<Slot>,
    dispatch: Arc<Dispatch>,
    dispatched: bool,
}

impl OneShotLease {
    pub(crate) fn endpoint_url(&self) -> String {
        format!("{}/invoke", self.slot.base_url.trim_end_matches('/'))
    }

    pub(crate) fn mark_dispatched(&mut self) -> bool {
        let mut state = self.slot.lock();
        if state.draining
            || !matches!(&state.phase, Phase::Reserved(current) if Arc::ptr_eq(current, &self.dispatch))
        {
            return false;
        }
        state.phase = Phase::Sent {
            dispatch: Arc::clone(&self.dispatch),
            release_wait_until: None,
        };
        self.dispatched = true;
        // Buffered: a send that races the observer's transition to idle still
        // leaves one wake permit for the next wait.
        self.slot.wake.notify_one();
        true
    }

    /// Proof for this request, which a managed caller can use after an error
    /// reply. Matching ACTIVE proves work started without freeing capacity.
    #[cfg(any(test, offload_one_shot, feature = "ordinary-offload-preview"))]
    pub(crate) async fn execution_evidence(&self, probe: &ReadinessProbe) -> bool {
        if !self.dispatched {
            return false;
        }
        match self.slot.observe(probe, &self.dispatch).await {
            Some(ExecutionProof::Active { handler_started }) => handler_started,
            Some(ExecutionProof::Released { handler_started }) => {
                self.slot.release(&self.dispatch);
                handler_started
            }
            None => false,
        }
    }
}

impl Drop for OneShotLease {
    fn drop(&mut self) {
        let mut state = self.slot.lock();
        match &mut state.phase {
            Phase::Reserved(current) if Arc::ptr_eq(current, &self.dispatch) => {
                state.phase = Phase::Idle;
            }
            Phase::Sent {
                dispatch,
                release_wait_until,
            } if Arc::ptr_eq(dispatch, &self.dispatch) => {
                *release_wait_until = Some(Instant::now() + RELEASE_GRACE);
            }
            _ => {}
        }
    }
}
