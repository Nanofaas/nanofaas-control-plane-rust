//! Periodic INTERNAL scaling. The worker owns observations and timing only.
//! Replica writes go through the catalog, and the providers own readiness.

use super::{AppState, AppStateInner};
use crate::autoscaler_api::{ScalingDecision, Workload};
impl From<&crate::capacity::FunctionMetricSnapshot> for Workload {
    fn from(sample: &crate::capacity::FunctionMetricSnapshot) -> Self {
        Self {
            generation: sample.generation.id,
            dispatched: sample.dispatched,
            in_flight: sample.in_flight,
        }
    }
}
use crate::scaling_decision::calculate;
use crate::scaling_observation::ScalingObservation;
use std::collections::HashMap;
use std::sync::Weak;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};

const MAX_REPLICA_OBSERVATIONS: usize = 8;
const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(1);
const SCALE_UP_COOLDOWN: Duration = Duration::from_secs(30);
const SCALE_DOWN_COOLDOWN: Duration = Duration::from_secs(60);
const ROLLOUT_PROGRESS_WINDOW: Duration = Duration::from_secs(60);
const SCALE_TO_ZERO_IDLE: Duration = Duration::from_secs(60);

#[derive(Default)]
struct FunctionScaling {
    observation: ScalingObservation,
    last_up: Option<Instant>,
    last_down: Option<Instant>,
    rollout: Option<Rollout>,
    idle_since: Option<Instant>,
}

struct Rollout {
    desired: i32,
    ready: i32,
    since: Instant,
}

impl FunctionScaling {
    fn should_apply(
        &mut self,
        now: Instant,
        desired: i32,
        ready: i32,
        decision: ScalingDecision,
        has_work: bool,
    ) -> bool {
        let next = decision.desired_replicas;
        let reducing_to_zero = next == 0 && desired > 0;
        let idle = self.zero_window_elapsed(now, reducing_to_zero && !has_work);
        if reducing_to_zero && !idle {
            return false;
        }
        if next > desired {
            return self
                .last_up
                .is_none_or(|last| now - last >= SCALE_UP_COOLDOWN);
        }
        if next == desired {
            return false;
        }
        (decision.downscale_signal || self.rollout_stuck(now, desired, ready))
            && self
                .last_down
                .is_none_or(|last| now - last >= SCALE_DOWN_COOLDOWN)
    }

    fn zero_window_elapsed(&mut self, now: Instant, idle: bool) -> bool {
        if !idle {
            self.idle_since = None;
            return false;
        }
        now - *self.idle_since.get_or_insert(now) >= SCALE_TO_ZERO_IDLE
    }

    fn rollout_stuck(&mut self, now: Instant, desired: i32, ready: i32) -> bool {
        if ready >= desired {
            self.rollout = None;
            return false;
        }
        if let Some(rollout) = self.rollout.as_ref()
            && rollout.desired == desired
            && ready <= rollout.ready
        {
            return now - rollout.since >= ROLLOUT_PROGRESS_WINDOW;
        }
        self.rollout = Some(Rollout {
            desired,
            ready,
            since: now,
        });
        false
    }

    fn applied(&mut self, now: Instant, up: bool) {
        if up {
            self.last_up = Some(now);
        } else {
            self.last_down = Some(now);
            self.rollout = None;
        }
    }
}

pub(super) async fn run(owner: Weak<AppStateInner>, period: Duration) {
    let started = Instant::now();
    let mut timer = interval_at(started + period, period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut functions = HashMap::<u64, FunctionScaling>::new();
    loop {
        timer.tick().await;
        let Some(inner) = owner.upgrade() else { break };
        if inner.invocation.is_closed() {
            break;
        }
        evaluate(&AppState { inner }, &mut functions, started).await;
    }
}

async fn evaluate(
    state: &AppState,
    functions: &mut HashMap<u64, FunctionScaling>,
    started: Instant,
) {
    let targets = state.with_registry(|registry| registry.autoscale_targets());
    let mut active = HashMap::with_capacity(targets.len());
    let mut targets = targets.into_iter();
    let mut probes = JoinSet::new();
    let reserved = state.inner.queue.reserved_counts();
    loop {
        for target in targets
            .by_ref()
            .take(MAX_REPLICA_OBSERVATIONS - probes.len())
        {
            let state = state.clone();
            probes.spawn(async move {
                if target.retry().is_some() {
                    return (target, None);
                }
                let status = timeout(
                    OBSERVATION_TIMEOUT,
                    state.replica_counts(&target.generation.function),
                )
                .await
                .ok()
                .and_then(Result::ok);
                (target, status)
            });
        }
        let Some(result) = probes.join_next().await else {
            break;
        };
        let (target, status) = match result {
            Ok(observation) => observation,
            Err(error) => {
                eprintln!("autoscaler replica observation failed: {error}");
                continue;
            }
        };
        let generation = &target.generation;
        let history = active
            .entry(generation.id)
            .or_insert_with(|| functions.remove(&generation.id).unwrap_or_default());
        if let Some((replicas, scale_up)) = target.retry() {
            let now = Instant::now();
            if replicas == 0 {
                let idle = !state
                    .inner
                    .invocation
                    .has_pending_work(&generation.function);
                if !history.zero_window_elapsed(now, idle) {
                    continue;
                }
                history.idle_since = None;
            }
            if state.autoscale(target, replicas, scale_up).await.is_ok() {
                history.applied(now, scale_up);
            }
            continue;
        }
        let Some((desired, ready)) = status else {
            history.idle_since = None;
            continue;
        };
        if let Some(wake) = target.pending_wake_up() {
            if wake.awaiting_ready()
                && desired > 0
                && ready > 0
                && let Some(catalog) = &state.inner.catalog
            {
                let _ = timeout(
                    OBSERVATION_TIMEOUT,
                    crate::invocation::confirm_managed_wake_up(
                        state.invocation(),
                        catalog,
                        generation,
                        wake,
                    ),
                )
                .await;
            }
            continue;
        }
        let counts = state
            .inner
            .invocation
            .capacity()
            .metric_snapshot(&generation.function, generation.id);
        let queue_depth = reserved
            .get(&generation.function)
            .copied()
            .unwrap_or_default();
        let wants_rps = target
            .scaling
            .metrics
            .iter()
            .flatten()
            .any(|metric| metric.r#type.as_deref() == Some("rps"));
        let now = Instant::now();
        let elapsed_ms = i64::try_from((now - started).as_millis()).unwrap_or(i64::MAX);
        let Some(observations) = history.observation.read(
            counts.as_ref().map(Workload::from).as_ref(),
            queue_depth,
            wants_rps,
            elapsed_ms,
        ) else {
            history.idle_since = None;
            continue;
        };
        let Some(decision) = calculate(&target.scaling, ready, observations) else {
            // Restored catalogs can contain individually valid but inverted bounds.
            history.idle_since = None;
            continue;
        };
        state.with_registry(|registry| {
            if registry
                .replica_target(&generation.function)
                .is_ok_and(|record| target.matches(record))
            {
                state
                    .inner
                    .invocation
                    .capacity()
                    .record_scaling_decision(generation, decision);
            }
        });
        let scale_up = decision.desired_replicas > desired;
        let has_work = decision.desired_replicas == 0
            && (observations.queue_depth > 0.0
                || observations.in_flight > 0.0
                || state
                    .inner
                    .invocation
                    .has_pending_work(&generation.function));
        if history.should_apply(now, desired, ready, decision, has_work) {
            history.idle_since = None;
            if state
                .autoscale(target, decision.desired_replicas, scale_up)
                .await
                .is_ok()
            {
                history.applied(now, scale_up);
            }
        }
    }
    *functions = active;
}

#[cfg(test)]
#[path = "../tests/support/active_generation.rs"]
mod active_generation;
#[cfg(all(test, feature = "k8s-deployment-provider"))]
#[path = "../tests/support/autoscaler_idle_window.rs"]
mod idle_window_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retired_generation_cannot_publish_scaling_gauges_for_its_replacement() {
        use crate::capacity::CapacityRegistry;
        use crate::execution_runtime_api::FunctionGeneration;

        let capacity = CapacityRegistry::new();
        let first = FunctionGeneration::new("echo", 1).unwrap();
        let replacement = FunctionGeneration::new("echo", 2).unwrap();
        capacity.install_generation("echo", first.clone(), 20, 100);
        capacity.record_scaling_decision(&first, recommendation(3, false));
        assert_eq!(
            capacity.scaling_decision_snapshot()["echo"].desired_replicas,
            3
        );

        capacity.retire_generation(&first);
        capacity.install_generation("echo", replacement.clone(), 20, 100);
        capacity.record_scaling_decision(&first, recommendation(4, false));
        assert!(capacity.scaling_decision_snapshot().is_empty());

        capacity.record_scaling_decision(&replacement, recommendation(2, false));
        capacity.record_scaling_decision(&first, recommendation(5, false));
        assert_eq!(
            capacity.scaling_decision_snapshot()["echo"].desired_replicas,
            2
        );
    }

    fn recommendation(replicas: i32, downscale_signal: bool) -> ScalingDecision {
        ScalingDecision {
            current_replicas: 2,
            recommended_replicas: replicas,
            desired_replicas: replicas,
            effective_replicas: 2,
            max_ratio: 1.0,
            downscale_signal,
        }
    }

    #[test]
    fn autoscaler_respects_progress_and_success_cooldowns() {
        let start = Instant::now();
        let mut history = FunctionScaling::default();
        let reconcile = recommendation(2, false);
        assert!(!history.should_apply(start, 4, 1, reconcile, false));
        let progressed = start + Duration::from_secs(30);
        assert!(!history.should_apply(progressed, 4, 2, reconcile, false));
        assert!(!history.should_apply(
            progressed + Duration::from_secs(59),
            4,
            2,
            reconcile,
            false
        ));
        let stalled = progressed + Duration::from_secs(60);
        assert!(history.should_apply(stalled, 4, 2, reconcile, false));

        history.applied(stalled, false);
        let drain = recommendation(1, true);
        assert!(!history.should_apply(stalled + Duration::from_secs(59), 2, 2, drain, false));
        assert!(history.should_apply(stalled + Duration::from_secs(60), 2, 2, drain, false));

        history.applied(stalled, true);
        let grow = recommendation(3, false);
        assert!(!history.should_apply(stalled + Duration::from_secs(29), 2, 2, grow, false));
        assert!(history.should_apply(stalled + Duration::from_secs(30), 2, 2, grow, false));
    }

    #[test]
    fn progressive_rollout_holds_the_commanded_target_until_load_actually_drops() {
        use crate::scaling_decision::ScalingMetrics;

        let scaling = serde_json::from_value(serde_json::json!({
            "strategy": "INTERNAL",
            "minReplicas": 1,
            "maxReplicas": 20,
            "metrics": [{"type": "queue_depth", "target": "5"}]
        }))
        .unwrap();
        let decision = |ready, queue_depth| {
            calculate(
                &scaling,
                ready,
                ScalingMetrics {
                    queue_depth,
                    ..ScalingMetrics::default()
                },
            )
            .unwrap()
        };
        let start = Instant::now();
        let mut history = FunctionScaling::default();
        let commanded = 10;
        for (elapsed, ready, recommendation) in [(0, 2, 4), (61, 3, 6), (122, 4, 8)] {
            let current = decision(ready, 10.0);
            assert_eq!(current.desired_replicas, recommendation);
            assert!(!current.downscale_signal);
            assert!(!history.should_apply(
                start + Duration::from_secs(elapsed),
                commanded,
                ready,
                current,
                false,
            ));
        }

        let reduced_load = decision(4, 2.5);
        assert_eq!(reduced_load.desired_replicas, 2);
        assert!(reduced_load.downscale_signal);
        assert!(history.should_apply(
            start + Duration::from_secs(123),
            commanded,
            4,
            reduced_load,
            false
        ));
    }

    #[test]
    fn caught_up_rollout_starts_a_fresh_window_if_readiness_regresses() {
        let start = Instant::now();
        let mut history = FunctionScaling::default();
        assert!(!history.rollout_stuck(start, 4, 1));
        let caught_up = start + ROLLOUT_PROGRESS_WINDOW;
        assert!(history.rollout_stuck(caught_up, 4, 1));
        assert!(!history.rollout_stuck(caught_up, 4, 4));

        let regression = caught_up + Duration::from_secs(1);
        assert!(!history.rollout_stuck(regression, 4, 1));
        let deadline = regression + ROLLOUT_PROGRESS_WINDOW;
        assert!(!history.rollout_stuck(deadline - Duration::from_nanos(1), 4, 1));
        assert!(history.rollout_stuck(deadline, 4, 1));
    }

    #[test]
    fn changing_commanded_target_restarts_the_rollout_window_without_readiness_progress() {
        let start = Instant::now();
        let mut history = FunctionScaling::default();
        let reconcile = recommendation(2, false);
        assert!(!history.should_apply(start, 4, 1, reconcile, false));
        let changed = start + ROLLOUT_PROGRESS_WINDOW;
        assert!(history.should_apply(changed, 4, 1, reconcile, false));
        assert!(!history.should_apply(changed, 5, 1, reconcile, false));
        let deadline = changed + ROLLOUT_PROGRESS_WINDOW;
        assert!(!history.should_apply(deadline - Duration::from_nanos(1), 5, 1, reconcile, false));
        assert!(history.should_apply(deadline, 5, 1, reconcile, false));
    }

    #[tokio::test]
    async fn autoscaler_removes_rollout_history_and_cooldowns_before_name_reuse() {
        use crate::catalog::CatalogEntry;

        let state = AppState::new(crate::Config {
            experimental_in_memory: true,
            ..crate::Config::default()
        })
        .await
        .unwrap();
        let entry = CatalogEntry::new(
            serde_json::from_value(serde_json::json!({
                "name": "echo", "image": "unused", "executionMode": "DEPLOYMENT",
                "scalingConfig": {"strategy": "INTERNAL", "minReplicas": 1, "maxReplicas": 5}
            }))
            .unwrap(),
            None,
        );
        let register = || {
            state.with_registry(|registry| {
                registry
                    .register_entry(entry.clone(), 1, 64 * 1024)
                    .unwrap();
                registry.generation("echo").unwrap()
            })
        };
        let first = register();
        let start = Instant::now();
        let mut functions = HashMap::new();
        evaluate(&state, &mut functions, start).await;
        let history = functions
            .get_mut(&first)
            .expect("the worker sees the first registration");
        assert!(!history.rollout_stuck(start, 4, 1));
        assert!(!history.zero_window_elapsed(start, true));
        let reused = start + ROLLOUT_PROGRESS_WINDOW;
        assert!(history.rollout_stuck(reused, 4, 1));
        assert!(history.zero_window_elapsed(reused, true));
        history.applied(reused, true);
        let grow = recommendation(3, false);
        assert!(!history.should_apply(reused, 2, 2, grow, false));

        state.with_registry(|registry| assert!(registry.detach("echo").is_some()));
        evaluate(&state, &mut functions, start).await;
        assert!(functions.is_empty());
        let replacement = register();
        assert_ne!(replacement, first);
        evaluate(&state, &mut functions, start).await;
        let history = functions
            .get_mut(&replacement)
            .expect("the worker sees the recreated function");
        assert!(!history.rollout_stuck(reused, 4, 1));
        assert!(!history.should_apply(reused, 2, 2, recommendation(0, true), false));
        assert!(history.should_apply(reused, 2, 2, grow, false));
        assert_eq!(functions.len(), 1);

        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }

    #[test]
    fn autoscaler_restarts_quiet_window_after_load_or_already_zero_target() {
        let start = Instant::now();
        let zero = recommendation(0, true);
        for (requested, ready, decision) in [(1, 1, recommendation(1, false)), (0, 0, zero)] {
            let mut history = FunctionScaling::default();
            assert!(!history.should_apply(start, 1, 1, zero, false));
            let interruption = start + SCALE_TO_ZERO_IDLE;
            assert!(!history.should_apply(interruption, requested, ready, decision, false));
            let quiet_again = interruption + Duration::from_secs(1);
            assert!(!history.should_apply(quiet_again, 1, 1, zero, false));
            let deadline = quiet_again + SCALE_TO_ZERO_IDLE;
            assert!(!history.should_apply(deadline - Duration::from_nanos(1), 1, 1, zero, false));
            assert!(history.should_apply(deadline, 1, 1, zero, false));
        }
    }

    #[test]
    fn autoscaler_restarts_the_zero_window_when_work_arrives() {
        let start = Instant::now();
        let mut history = FunctionScaling::default();
        let zero = recommendation(0, true);
        assert!(!history.should_apply(start, 2, 2, zero, false));
        assert!(!history.should_apply(start + Duration::from_secs(59), 2, 2, zero, false));
        assert!(!history.should_apply(start + Duration::from_secs(60), 2, 2, zero, true));
        assert!(!history.should_apply(start + Duration::from_secs(61), 2, 2, zero, false,));
        assert!(!history.should_apply(start + Duration::from_secs(120), 2, 2, zero, false,));
        assert!(history.should_apply(start + Duration::from_secs(121), 2, 2, zero, false,));
    }
}
