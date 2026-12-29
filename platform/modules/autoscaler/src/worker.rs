//! Periodic INTERNAL scaling. The worker owns observations and timing only.
//! Replica writes go through the catalog, and the providers own readiness.

use super::api::{ScalingDecision, Workload};
use super::scaling_decision::calculate;
use super::scaling_observation::ScalingObservation;
use nanofaas_core_api::scheduling::FunctionGeneration;
use nanofaas_protocol::ScalingConfig;
use std::collections::HashMap;
use std::future::Future;

use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

const MAX_REPLICA_OBSERVATIONS: usize = 8;
pub const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(1);
const SCALE_UP_COOLDOWN: Duration = Duration::from_secs(30);
const SCALE_DOWN_COOLDOWN: Duration = Duration::from_secs(60);
pub const ROLLOUT_PROGRESS_WINDOW: Duration = Duration::from_secs(60);
pub const SCALE_TO_ZERO_IDLE: Duration = Duration::from_secs(60);

#[derive(Default)]
pub struct FunctionScaling {
    observation: ScalingObservation,
    last_up: Option<Instant>,
    last_down: Option<Instant>,
    rollout: Option<Rollout>,
    #[cfg(any(test, feature = "test-support"))]
    pub idle_since: Option<Instant>,
    #[cfg(not(any(test, feature = "test-support")))]
    idle_since: Option<Instant>,
}

struct Rollout {
    desired: i32,
    ready: i32,
    since: Instant,
}

impl FunctionScaling {
    pub fn should_apply(
        &mut self,
        now: Instant,
        desired: i32,
        ready: i32,
        decision: ScalingDecision,
        has_work: bool,
    ) -> bool {
        let next = decision.desired_replicas;
        let reducing_to_zero = next == 0 && desired > 0;
        let quiet = reducing_to_zero && !has_work && !decision.incomplete;
        let idle = self.zero_window_elapsed(now, quiet);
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
        // That fewer replicas are enough takes every metric: after a restart nobody knows the
        // request rate yet, and zero would empty a busy function.
        !decision.incomplete
            && (decision.downscale_signal || self.rollout_stuck(now, desired, ready))
            && self
                .last_down
                .is_none_or(|last| now - last >= SCALE_DOWN_COOLDOWN)
    }

    pub fn zero_window_elapsed(&mut self, now: Instant, idle: bool) -> bool {
        if !idle {
            self.idle_since = None;
            return false;
        }
        now - *self.idle_since.get_or_insert(now) >= SCALE_TO_ZERO_IDLE
    }

    pub fn rollout_stuck(&mut self, now: Instant, desired: i32, ready: i32) -> bool {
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

    pub fn applied(&mut self, now: Instant, up: bool) {
        if up {
            self.last_up = Some(now);
        } else {
            self.last_down = Some(now);
            self.rollout = None;
        }
    }
}

/// A detached target retains the host's generation and write fence.
pub trait Target: Send + Sync + 'static {
    fn generation(&self) -> &FunctionGeneration;
    fn scaling(&self) -> &ScalingConfig;
    fn retry(&self) -> Option<(i32, bool)>;
    /// None means no wake-up is pending. Some(true) is waiting for readiness.
    fn awaiting_ready(&self) -> Option<bool>;
}

pub trait Backend: Clone + Send + Sync + 'static {
    type Target: Target;
    fn targets(&self) -> Vec<Self::Target>;
    fn reservations(&self) -> HashMap<String, usize>;
    fn pending(&self, name: &str) -> bool;
    fn workload(&self, generation: &FunctionGeneration) -> Option<Workload>;
    fn record(&self, target: &Self::Target, decision: ScalingDecision);
    fn counts(&self, name: &str) -> impl Future<Output = Option<(i32, i32)>> + Send;
    /// Targets still waiting for one of the bounded observation slots.
    fn waiting(&self, _targets: usize) {}
    fn confirm(&self, target: &Self::Target) -> impl Future<Output = ()> + Send;
    fn apply(
        &self,
        target: Self::Target,
        replicas: i32,
        up: bool,
    ) -> impl Future<Output = bool> + Send;
}

pub async fn run<B: Backend>(acquire: impl Fn() -> Option<B>, period: Duration) {
    let started = Instant::now();
    let mut functions = HashMap::<u64, FunctionScaling>::new();
    loop {
        // Never sooner after a slow cycle: two readings close together say little about the load.
        sleep(period).await;
        let Some(state) = acquire() else { break };
        evaluate(&state, &mut functions, started).await;
    }
}

pub async fn evaluate<B: Backend>(
    state: &B,
    functions: &mut HashMap<u64, FunctionScaling>,
    started: Instant,
) {
    let targets = state.targets();
    let mut active = HashMap::with_capacity(targets.len());
    let mut targets = targets.into_iter();
    let mut probes = JoinSet::new();
    let reserved = state.reservations();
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
                    state.counts(&target.generation().function),
                )
                .await
                .ok()
                .flatten();
                (target, status)
            });
        }
        state.waiting(targets.len());
        let Some(result) = probes.join_next().await else {
            break;
        };
        let (target, status) = match result {
            Ok(observation) => observation,
            Err(error) => {
                nanofaas_core_api::log_events::stderr(
                    nanofaas_core_api::log_events::Level::Warn,
                    format_args!("autoscaler replica observation failed: {error}"),
                );
                continue;
            }
        };
        let generation = target.generation();
        let history = active.entry(generation.id).or_insert_with(|| {
            functions
                .remove(&generation.id)
                .unwrap_or_else(|| FunctionScaling {
                    // After a restart the callers may still be coming back, whatever it scales on.
                    last_down: Some(Instant::now()),
                    ..FunctionScaling::default()
                })
        });
        if let Some((replicas, scale_up)) = target.retry() {
            let now = Instant::now();
            if replicas == 0 {
                let idle = !state.pending(&generation.function);
                if !history.zero_window_elapsed(now, idle) {
                    continue;
                }
                history.idle_since = None;
            }
            if state.apply(target, replicas, scale_up).await {
                history.applied(now, scale_up);
            }
            continue;
        }
        let Some((desired, ready)) = status else {
            history.idle_since = None;
            continue;
        };
        if let Some(awaiting) = target.awaiting_ready() {
            if awaiting && desired > 0 && ready > 0 {
                let _ = timeout(OBSERVATION_TIMEOUT, state.confirm(&target)).await;
            }
            continue;
        }
        let counts = state.workload(generation);
        let queue_depth = reserved
            .get(&generation.function)
            .copied()
            .unwrap_or_default();
        let now = Instant::now();
        let elapsed_ms = i64::try_from((now - started).as_millis()).unwrap_or(i64::MAX);
        let Some(observations) = history
            .observation
            .read(counts.as_ref(), queue_depth, elapsed_ms)
        else {
            history.idle_since = None;
            continue;
        };
        let Some(decision) = calculate(target.scaling(), ready, observations) else {
            // Restored catalogs can contain individually valid but inverted bounds.
            history.idle_since = None;
            continue;
        };
        if !decision.incomplete {
            state.record(&target, decision);
        }
        let scale_up = decision.desired_replicas > desired;
        let has_work = decision.desired_replicas == 0
            && (observations.queue_depth > 0.0
                || observations.in_flight > 0.0
                || state.pending(&generation.function));
        if history.should_apply(now, desired, ready, decision, has_work) {
            history.idle_since = None;
            if state
                .apply(target, decision.desired_replicas, scale_up)
                .await
            {
                history.applied(now, scale_up);
            }
        }
    }
    *functions = active;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    fn recommendation(replicas: i32, downscale_signal: bool) -> ScalingDecision {
        ScalingDecision {
            current_replicas: 2,
            recommended_replicas: replicas,
            desired_replicas: replicas,
            effective_replicas: 2,
            max_ratio: 1.0,
            downscale_signal,
            incomplete: false,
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
        use super::super::scaling_decision::ScalingMetrics;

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

    /// Five ready replicas of a function with twenty requests in flight.
    #[derive(Clone)]
    struct Busy {
        scaling: ScalingConfig,
        queued: usize,
        dispatched: Arc<AtomicU64>,
        asked: Arc<Mutex<Vec<i32>>>,
        published: Arc<Mutex<Vec<i32>>>,
        in_flight: i32,
        change_takes: Duration,
        read_at: Arc<Mutex<Vec<Instant>>>,
        /// How many times the replicas were counted, and the time nobody answers.
        counted: Arc<AtomicU64>,
        unanswered: Option<u64>,
    }

    struct BusyTarget(FunctionGeneration, ScalingConfig);

    impl Target for BusyTarget {
        fn generation(&self) -> &FunctionGeneration {
            &self.0
        }
        fn scaling(&self) -> &ScalingConfig {
            &self.1
        }
        fn retry(&self) -> Option<(i32, bool)> {
            None
        }
        fn awaiting_ready(&self) -> Option<bool> {
            None
        }
    }

    impl Backend for Busy {
        type Target = BusyTarget;
        fn targets(&self) -> Vec<BusyTarget> {
            let generation = FunctionGeneration::new("echo", 1).unwrap();
            vec![BusyTarget(generation, self.scaling.clone())]
        }
        fn reservations(&self) -> HashMap<String, usize> {
            HashMap::from([("echo".to_string(), self.queued)])
        }
        fn pending(&self, _: &str) -> bool {
            true
        }
        fn workload(&self, generation: &FunctionGeneration) -> Option<Workload> {
            self.read_at.lock().unwrap().push(Instant::now());
            Some(Workload {
                generation: generation.id,
                dispatched: self.dispatched.load(Ordering::Relaxed),
                in_flight: self.in_flight,
            })
        }
        fn record(&self, _: &BusyTarget, decision: ScalingDecision) {
            self.published
                .lock()
                .unwrap()
                .push(decision.desired_replicas);
        }
        async fn counts(&self, _: &str) -> Option<(i32, i32)> {
            let count = self.counted.fetch_add(1, Ordering::Relaxed);
            (self.unanswered != Some(count)).then_some((5, 5))
        }
        async fn confirm(&self, _: &BusyTarget) {}
        async fn apply(&self, _: BusyTarget, replicas: i32, _: bool) -> bool {
            self.asked.lock().unwrap().push(replicas);
            tokio::time::sleep(self.change_takes).await;
            true
        }
    }

    impl Busy {
        fn new(queued: usize, metrics: &[(&str, &str)]) -> Self {
            let metrics: Vec<_> = metrics
                .iter()
                .map(|(kind, target)| serde_json::json!({"type": kind, "target": target}))
                .collect();
            Self {
                scaling: serde_json::from_value(serde_json::json!({
                    "strategy": "INTERNAL", "minReplicas": 1, "maxReplicas": 10, "metrics": metrics
                }))
                .unwrap(),
                queued,
                dispatched: Arc::new(AtomicU64::new(1_000)),
                asked: Arc::default(),
                published: Arc::default(),
                in_flight: 20,
                change_takes: Duration::ZERO,
                read_at: Arc::default(),
                counted: Arc::default(),
                unanswered: None,
            }
        }

        /// The replicas asked for in as many cycles as the numbers of requests between them, plus one.
        async fn cycles(&self, requests: &[u64]) -> Vec<i32> {
            let started = Instant::now();
            let mut functions = HashMap::new();
            evaluate(self, &mut functions, started).await;
            for count in requests {
                self.dispatched.fetch_add(*count, Ordering::Relaxed);
                tokio::time::advance(Duration::from_secs(5)).await;
                evaluate(self, &mut functions, started).await;
            }
            self.asked.lock().unwrap().clone()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_cycle_after_a_restart_does_not_remove_replicas() {
        let busy = Busy::new(0, &[("rps", "10")]);
        assert!(busy.cycles(&[]).await.is_empty());
        assert!(busy.published.lock().unwrap().is_empty(), "nothing decided");

        // 4 a second over 5 replicas at 10 each: known, but the callers may still be coming back.
        let busy = Busy::new(0, &[("rps", "10")]);
        assert!(busy.cycles(&[20; 11]).await.is_empty());
        assert_eq!(*busy.published.lock().unwrap(), [2; 11]);
        let busy = Busy::new(0, &[("rps", "10")]);
        assert_eq!(busy.cycles(&[20; 12]).await, [2]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cycle_that_cannot_count_the_replicas_does_not_change_the_rate() {
        for unanswered in [None, Some(2)] {
            let busy = Busy {
                unanswered,
                ..Busy::new(0, &[("rps", "10")])
            };
            busy.cycles(&[30; 4]).await;
            let decided = if unanswered.is_some() { 3 } else { 4 };
            assert_eq!(*busy.published.lock().unwrap(), vec![3; decided]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn callers_that_come_back_later_find_the_replicas() {
        let busy = Busy::new(0, &[("rps", "10")]);
        assert!(busy.cycles(&[0, 0, 50, 50]).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn what_is_known_may_ask_for_more_replicas_but_not_for_fewer() {
        let metrics = [("rps", "10"), ("queue_depth", "5")];
        assert_eq!(Busy::new(8, &metrics).cycles(&[]).await, [8]);
        assert!(Busy::new(0, &metrics).cycles(&[]).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn no_request_at_all_is_known() {
        let busy = Busy::new(0, &[("rps", "10")]);
        assert_eq!(busy.cycles(&[0; 12]).await, [1]);
    }

    /// Their value is always known, but right after a restart it is the one of a function without callers.
    #[tokio::test(start_paused = true)]
    async fn functions_that_scale_on_their_queue_or_requests_keep_their_replicas_too() {
        for metric in ["queue_depth", "in_flight"] {
            let quiet = || Busy {
                in_flight: 1,
                ..Busy::new(0, &[(metric, "5")])
            };
            assert!(quiet().cycles(&[0; 11]).await.is_empty(), "{metric}");
            assert_eq!(quiet().cycles(&[0; 12]).await, [1], "{metric}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_next_cycle_waits_a_whole_period_after_a_slow_one() {
        let period = Duration::from_secs(5);
        let busy = Busy {
            change_takes: Duration::from_millis(9_900),
            ..Busy::new(8, &[("queue_depth", "5")])
        };
        let cycles = AtomicU64::new(0);
        run(
            || (cycles.fetch_add(1, Ordering::Relaxed) < 4).then(|| busy.clone()),
            period,
        )
        .await;

        let read_at = busy.read_at.lock().unwrap();
        assert_eq!(read_at.len(), 4);
        assert!(
            read_at.windows(2).all(|pair| pair[1] - pair[0] >= period),
            "readings too close to compare: {read_at:?}"
        );
    }

    #[test]
    fn a_rate_nobody_knows_restarts_the_zero_window() {
        let start = Instant::now();
        let mut history = FunctionScaling::default();
        let zero = recommendation(0, true);
        let unknown = ScalingDecision {
            incomplete: true,
            ..zero
        };
        assert!(!history.should_apply(start, 1, 1, zero, false));
        let interruption = start + SCALE_TO_ZERO_IDLE;
        assert!(!history.should_apply(interruption, 1, 1, unknown, false));
        assert!(!history.should_apply(interruption, 1, 1, zero, false));
        assert!(history.should_apply(interruption + SCALE_TO_ZERO_IDLE, 1, 1, zero, false));
    }
}
