//! Process bindings for the selected autoscaler's worker.
use super::{AppState, AppStateInner};
use crate::autoscaler_api::{ScalingDecision, Workload};
use crate::autoscaler_module::worker::{self, Backend, Target};
use crate::execution_runtime_api::FunctionGeneration;
use crate::registry::AutoscaleTarget;
use std::collections::HashMap;
use std::sync::Weak;
use std::time::Duration;

impl From<&crate::capacity::FunctionMetricSnapshot> for Workload {
    fn from(sample: &crate::capacity::FunctionMetricSnapshot) -> Self {
        Self {
            generation: sample.generation.id,
            dispatched: sample.dispatched,
            in_flight: sample.in_flight,
        }
    }
}

impl Target for AutoscaleTarget {
    fn generation(&self) -> &FunctionGeneration {
        &self.generation
    }
    fn scaling(&self) -> &nanofaas_protocol::ScalingConfig {
        &self.scaling
    }
    fn retry(&self) -> Option<(i32, bool)> {
        AutoscaleTarget::retry(self)
    }
    fn awaiting_ready(&self) -> Option<bool> {
        self.pending_wake_up().map(|wake| wake.awaiting_ready())
    }
}

#[derive(Clone)]
struct Host(AppState);

impl Backend for Host {
    type Target = AutoscaleTarget;
    fn targets(&self) -> Vec<AutoscaleTarget> {
        self.0.with_registry(|r| r.autoscale_targets())
    }
    fn reservations(&self) -> HashMap<String, usize> {
        self.0.inner.queue.reserved_counts()
    }
    fn pending(&self, name: &str) -> bool {
        self.0.inner.invocation.has_pending_work(name)
    }
    fn workload(&self, g: &FunctionGeneration) -> Option<Workload> {
        self.0
            .inner
            .invocation
            .capacity()
            .metric_snapshot(&g.function, g.id)
            .as_ref()
            .map(Workload::from)
    }
    fn record(&self, target: &AutoscaleTarget, decision: ScalingDecision) {
        self.0.with_registry(|registry| {
            if registry
                .replica_target(&target.generation.function)
                .is_ok_and(|record| target.matches(record))
            {
                self.0
                    .inner
                    .invocation
                    .capacity()
                    .record_scaling_decision(&target.generation, decision);
            }
        });
    }
    async fn counts(&self, name: &str) -> Option<(i32, i32)> {
        self.0.observe_replicas(name).await.ok()
    }
    fn waiting(&self, targets: usize) {
        self.0.replica_reads_waiting(targets);
    }
    async fn confirm(&self, target: &AutoscaleTarget) {
        if let (Some(catalog), Some(wake)) = (&self.0.inner.catalog, target.pending_wake_up()) {
            let _ = crate::invocation::confirm_managed_wake_up(
                self.0.invocation(),
                catalog,
                &target.generation,
                wake,
            )
            .await;
        }
    }
    async fn apply(&self, target: AutoscaleTarget, replicas: i32, up: bool) -> bool {
        self.0.autoscale(target, replicas, up).await.is_ok()
    }
}
pub(super) async fn run(owner: Weak<AppStateInner>, period: Duration) {
    worker::run(
        move || {
            let inner = owner.upgrade()?;
            (!inner.invocation.is_closed()).then_some(Host(AppState { inner }))
        },
        period,
    )
    .await
}

#[cfg(test)]
async fn evaluate(
    state: &AppState,
    functions: &mut HashMap<u64, worker::FunctionScaling>,
    started: Instant,
) {
    worker::evaluate(&Host(state.clone()), functions, started).await
}
#[cfg(all(test, feature = "k8s-deployment-provider"))]
use crate::autoscaler_module::{
    scaling_decision::calculate,
    worker::{FunctionScaling, OBSERVATION_TIMEOUT, SCALE_TO_ZERO_IDLE},
};
#[cfg(test)]
use tokio::time::Instant;
#[cfg(test)]
#[path = "../../../../../modules/autoscaler/tests/support/active_generation.rs"]
mod active_generation;
#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../../../../../modules/autoscaler/tests/support/autoscaler_idle_window.rs"]
mod idle_window_tests;
#[cfg(test)]
#[path = "../../../../../modules/autoscaler/tests/support/worker_host.rs"]
mod tests;
