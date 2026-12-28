//! Concurrency-control calculations and values owned by capacity generations.
//!
//! Source mapping (Java baseline `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`):
//! `StaticPerPodConcurrencyController`, `AdaptivePerPodConcurrencyController` and
//! `AdaptiveConcurrencyState`, `LatencyIntervals`, `LoadForecast`, `ConcurrencyDemand` and
//! `ConcurrencyBudgetAllocator`, `SloDemandEstimator` and `SojournConcurrencyController`.
//!
//! Arithmetic notes: two readings are compared by `nanofaas_core_api::metrics`; the adaptive
//! baseline uses Java `Math.min` NaN behavior; the budget allocator uses i32 wrapping floor/budget
//! sums, the Java compensated double sum for total weight, and `floor`-then-`int` share casting.
//! Nonfinite direct demand constructors are library-scope fixtures, not public-input validation
//! proof.

#[cfg(test)]
use nanofaas_protocol::FunctionSpec;
use nanofaas_protocol::{ConcurrencyControlConfig, ConcurrencyControlMode};

use nanofaas_core_api::metrics::TimerReading;
use nanofaas_forecasting_math::HoltWeights;

use super::api;

use api::ControllerState;
use api::{AdaptiveState, ControllerDecision, Demand, ForecastState, SloState, SojournState};

/// Source `AdaptivePerPodConcurrencyController.BASELINE_DRIFT_PER_TICK`.
const BASELINE_DRIFT_PER_TICK: f64 = 1.002;

/// Source defaults from `AdaptivePerPodConcurrencyController`.
const DEFAULT_MIN_TARGET: i32 = 1;
const DEFAULT_MAX_TARGET: i32 = 8;
const DEFAULT_TARGET: i32 = 2;
const DEFAULT_UPSCALE_COOLDOWN_MS: i64 = 30_000;
const DEFAULT_DOWNSCALE_COOLDOWN_MS: i64 = 60_000;
const DEFAULT_HIGH_LOAD_THRESHOLD: f64 = 0.5;
const DEFAULT_LOW_LOAD_THRESHOLD: f64 = 0.15;

/// Source `LoadForecast` constants.
const FORECAST_WEIGHTS: HoltWeights = HoltWeights {
    level: 0.5,
    trend: 0.3,
    damping: 0.8,
};

/// Source `SloDemandEstimator.EXTREME_DECAY`.
const EXTREME_DECAY: f64 = 1.01;

impl AdaptiveState {
    fn new(initial_target: i32) -> Self {
        Self {
            target_in_flight_per_pod: initial_target,
            last_increase_epoch_ms: 0,
            last_decrease_epoch_ms: 0,
            last_service: None,
            baseline_latency_ms: 0.0,
        }
    }
}

/// Parsed adaptive bounds for one call. Java reads the configuration on every tick, so a PATCH can
/// change min/max/cooldowns while the per-function state remains.
#[derive(Debug, Clone, Copy)]
struct AdaptiveBounds {
    min: i32,
    max: i32,
    initial: i32,
    upscale_cooldown_ms: i64,
    downscale_cooldown_ms: i64,
    high_load_threshold: f64,
    low_load_threshold: f64,
}

impl AdaptiveBounds {
    fn from_control(control: &ConcurrencyControlConfig) -> Self {
        let min = control
            .min_target_in_flight_per_pod
            .map(|value| value.max(1))
            .unwrap_or(DEFAULT_MIN_TARGET);
        let max = control
            .max_target_in_flight_per_pod
            .map(|value| value.max(min))
            .unwrap_or(DEFAULT_MAX_TARGET)
            .max(min);
        let initial = control
            .target_in_flight_per_pod
            .unwrap_or(DEFAULT_TARGET)
            .clamp(min, max);
        Self {
            min,
            max,
            initial,
            upscale_cooldown_ms: control
                .upscale_cooldown_ms
                .unwrap_or(DEFAULT_UPSCALE_COOLDOWN_MS),
            downscale_cooldown_ms: control
                .downscale_cooldown_ms
                .unwrap_or(DEFAULT_DOWNSCALE_COOLDOWN_MS),
            high_load_threshold: control
                .high_load_threshold
                .unwrap_or(DEFAULT_HIGH_LOAD_THRESHOLD),
            low_load_threshold: control
                .low_load_threshold
                .unwrap_or(DEFAULT_LOW_LOAD_THRESHOLD),
        }
    }
}

/// Java `Math.min(double,double)`: NaN wins over a finite operand.
fn java_min(left: f64, right: f64) -> f64 {
    if left.is_nan() || right.is_nan() {
        f64::NAN
    } else if left < right {
        left
    } else {
        right
    }
}

/// Java `Math.max(0.0, value)`: NaN wins; -0.0 becomes +0.0.
fn java_max_zero(value: f64) -> f64 {
    if value.is_nan() {
        f64::NAN
    } else if value <= 0.0 {
        0.0
    } else {
        value
    }
}

#[cfg(test)]
fn configured_concurrency(spec: &FunctionSpec) -> i32 {
    spec.concurrency
        .expect("resolved function spec has concurrency")
        .max(1)
}

#[cfg(test)]
fn control(spec: &FunctionSpec) -> Option<&ConcurrencyControlConfig> {
    spec.scaling_config
        .as_ref()
        .and_then(|scaling| scaling.concurrency_control.as_ref())
}

/// Source `StaticPerPodConcurrencyController.computeEffectiveConcurrency`.
#[cfg(test)]
fn static_effective_concurrency(spec: &FunctionSpec, ready_replicas: i32) -> i32 {
    static_effective_concurrency_core(configured_concurrency(spec), control(spec), ready_replicas)
}

/// Compact static calculation used by the governor's registry snapshot.
fn static_effective_concurrency_core(
    configured: i32,
    control: Option<&ConcurrencyControlConfig>,
    ready_replicas: i32,
) -> i32 {
    let configured = configured.max(1);
    let Some(control) = control else {
        return configured;
    };
    if control.mode != Some(ConcurrencyControlMode::StaticPerPod) {
        return configured;
    }
    let replicas = ready_replicas.max(1);
    let target = control
        .target_in_flight_per_pod
        .map(|value| value.max(1))
        .unwrap_or(1);
    let desired = i64::from(replicas) * i64::from(target);
    if desired > i64::from(configured) {
        configured
    } else {
        (desired as i32).max(1)
    }
}

/// Source initial target: the controller's internal default 2 when the
/// per-function target is omitted, then `clamp(target, min, max)`. The
/// coordinator's property fallback is read only after the first computation has
/// created this state, so it never changes initialization.
fn adaptive_initial_target(control: &ConcurrencyControlConfig) -> i32 {
    AdaptiveBounds::from_control(control).initial
}

impl AdaptiveState {
    /// Returns the degradation of the cycle just ended against the drifting baseline, or `-1` when
    /// nobody knows its latency: nothing ended, or this is the first reading.
    fn sample_degradation(&mut self, service: TimerReading) -> f64 {
        let Some(interval) = latency_interval(&mut self.last_service, service) else {
            return -1.0;
        };
        let mean_ms = interval.mean_latency_ms;
        let baseline_ms = if self.baseline_latency_ms <= 0.0 {
            mean_ms
        } else {
            java_min(mean_ms, self.baseline_latency_ms * BASELINE_DRIFT_PER_TICK)
        };
        self.baseline_latency_ms = baseline_ms;
        (mean_ms - baseline_ms) / mean_ms
    }
}

impl ControllerDecision {
    /// Java exports the configured target independently of the effective limit.
    pub fn for_static(
        configured: i32,
        control: Option<&ConcurrencyControlConfig>,
        ready_replicas: i32,
    ) -> (i32, Self) {
        let effective = static_effective_concurrency_core(configured, control, ready_replicas);
        let limit = control
            .and_then(|control| control.target_in_flight_per_pod)
            .unwrap_or(0)
            .max(0);
        (
            effective,
            Self {
                mode: ConcurrencyControlMode::StaticPerPod,
                limit,
            },
        )
    }
}

impl ControllerState {
    pub fn adaptive(
        &mut self,
        configured: i32,
        control: Option<&ConcurrencyControlConfig>,
        default_target: i32,
        ready_replicas: i32,
        service: TimerReading,
    ) -> (i32, ControllerDecision) {
        let state = self.adaptive.get_or_insert_with(|| {
            AdaptiveState::new(
                control
                    .map(adaptive_initial_target)
                    .unwrap_or(default_target),
            )
        });
        let effective = adaptive_effective_concurrency_core(
            configured,
            control,
            ready_replicas,
            state,
            service,
        );
        (
            effective,
            ControllerDecision {
                mode: ConcurrencyControlMode::AdaptivePerPod,
                limit: state.target_in_flight_per_pod,
            },
        )
    }

    pub fn budget_demand(
        &mut self,
        configured: i32,
        control: Option<&ConcurrencyControlConfig>,
        in_flight: i32,
        service: TimerReading,
    ) -> Demand {
        let interval = latency_interval(&mut self.slo.last_service, service).unwrap_or_default();
        slo_demand(
            configured,
            control,
            interval.mean_latency_ms,
            interval.throughput_rps,
            in_flight,
            &mut self.slo,
        )
    }

    pub fn record_grant(&mut self, granted: i32) {
        slo_record_grant(&mut self.slo, granted);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn sojourn(
        &mut self,
        configured: i32,
        queue_size: i32,
        control: Option<&ConcurrencyControlConfig>,
        in_flight: i32,
        end_to_end: TimerReading,
        service: TimerReading,
        queue_depth: i32,
    ) -> i32 {
        sojourn_limit(
            configured,
            queue_size,
            control,
            in_flight,
            end_to_end,
            service,
            queue_depth,
            &mut self.sojourn,
        )
    }
}

/// Source `AdaptivePerPodConcurrencyController.computeEffectiveConcurrency`.
#[cfg(test)]
fn adaptive_effective_concurrency(
    spec: &FunctionSpec,
    ready_replicas: i32,
    state: &mut AdaptiveState,
    latency_count: i64,
    latency_total_ms: f64,
    now_epoch_ms: i64,
) -> i32 {
    adaptive_effective_concurrency_core(
        configured_concurrency(spec),
        control(spec),
        ready_replicas,
        state,
        tests::reading(latency_count, latency_total_ms, now_epoch_ms),
    )
}

/// Compact adaptive calculation used by the governor's registry snapshot.
fn adaptive_effective_concurrency_core(
    configured: i32,
    control: Option<&ConcurrencyControlConfig>,
    ready_replicas: i32,
    state: &mut AdaptiveState,
    service: TimerReading,
) -> i32 {
    let now_epoch_ms = service.at_ms;
    let configured = configured.max(1);
    let Some(control) = control else {
        return configured;
    };
    if control.mode != Some(ConcurrencyControlMode::AdaptivePerPod) {
        return configured;
    }
    let bounds = AdaptiveBounds::from_control(control);
    let mut target = state.target_in_flight_per_pod.clamp(bounds.min, bounds.max);
    let degradation = state.sample_degradation(service);
    if degradation >= 0.0 {
        if degradation >= bounds.high_load_threshold {
            if now_epoch_ms.wrapping_sub(state.last_decrease_epoch_ms)
                >= bounds.downscale_cooldown_ms
            {
                target = target.wrapping_sub(1).max(bounds.min);
                state.last_decrease_epoch_ms = now_epoch_ms;
            }
        } else if degradation <= bounds.low_load_threshold
            && now_epoch_ms.wrapping_sub(state.last_increase_epoch_ms) >= bounds.upscale_cooldown_ms
        {
            target = target.wrapping_add(1).min(bounds.max);
            state.last_increase_epoch_ms = now_epoch_ms;
        }
    }
    state.target_in_flight_per_pod = target;
    let replicas = ready_replicas.max(1);
    let desired = i64::from(replicas) * i64::from(target);
    let effective = if desired > i64::from(configured) {
        configured
    } else {
        desired as i32
    };
    effective.max(1)
}

/// What a timer said about the cycle just ended. Zeros mean that nothing ended, or nobody knows.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct LatencyInterval {
    mean_latency_ms: f64,
    throughput_rps: f64,
}

/// Source `LatencyInterval.of`: compares a reading with the previous one, which it replaces.
fn latency_interval(
    last: &mut Option<TimerReading>,
    reading: TimerReading,
) -> Option<LatencyInterval> {
    let previous = last.replace(reading);
    let mean_latency_ms = reading.mean_ms_since(previous.as_ref())?;
    (mean_latency_ms > 0.0).then_some(LatencyInterval {
        mean_latency_ms,
        throughput_rps: reading.per_second_since(previous.as_ref())?,
    })
}

/// Source `LoadForecast.next`.
fn forecast_next(state: &mut ForecastState, observed_rps: f64) -> f64 {
    if !state.initialized {
        state.initialized = true;
        state.level = observed_rps;
        state.trend = 0.0;
    } else {
        (state.level, state.trend) =
            FORECAST_WEIGHTS.update(state.level, state.trend, observed_rps);
    }
    java_max_zero(state.level + FORECAST_WEIGHTS.damping * state.trend)
}

impl Demand {
    /// Source `ConcurrencyDemand` normalization: floor >= 1, desired >= floor, weight > 0 else 1.
    fn new(desired: i32, floor: i32, weight: f64) -> Self {
        let floor = floor.max(1);
        let desired = desired.max(floor);
        let weight = if weight > 0.0 { weight } else { 1.0 };
        Self {
            desired,
            floor,
            weight,
        }
    }
}

/// Java `Math.round(double)`: `floor(value + 0.5)` with NaN -> 0 and the
/// double-to-long saturation of the Java narrowing conversion. The caller then
/// narrows long to int exactly as the source does.
fn java_round_to_int(value: f64) -> i32 {
    let rounded = if value.is_nan() {
        0
    } else {
        (value + 0.5).floor() as i64
    };
    rounded as i32
}

/// Java `(int) Math.ceil(double)`: NaN -> 0 and saturation at the int bounds.
fn java_ceil_to_int(value: f64) -> i32 {
    value.ceil() as i32
}

/// Java `Math.max(double, double)`: NaN wins over a finite operand.
fn java_max_double(left: f64, right: f64) -> f64 {
    if left.is_nan() || right.is_nan() {
        f64::NAN
    } else if left >= right {
        left
    } else {
        right
    }
}

/// Java `Math.clamp(long, int, int)` for `inFlight + 1L`.
fn java_clamp_in_flight(value: i64, floor: i32, ceiling: i32) -> i32 {
    if value < i64::from(floor) {
        floor
    } else if value > i64::from(ceiling) {
        ceiling
    } else {
        value as i32
    }
}

#[derive(Debug, Clone, Copy)]
struct SloBounds {
    floor: i32,
    ceiling: i32,
    weight: f64,
    target_latency_ms: i64,
}

/// D22: clip the requested minimum to the configured ceiling before applying
/// the optional maximum. The configured concurrency remains the ceiling.
fn slo_bounds(configured: i32, control: Option<&ConcurrencyControlConfig>) -> SloBounds {
    let configured_ceiling = configured.max(1);
    let mut floor = control
        .and_then(|control| control.min_target_in_flight_per_pod)
        .map(|value| value.max(1))
        .unwrap_or(1)
        .min(configured_ceiling);
    let mut ceiling = configured_ceiling;
    if let Some(max) = control.and_then(|control| control.max_target_in_flight_per_pod) {
        ceiling = max.clamp(floor, configured_ceiling);
        floor = floor.min(ceiling);
    }
    SloBounds {
        floor,
        ceiling,
        weight: control.and_then(|control| control.weight).unwrap_or(1.0),
        target_latency_ms: control
            .and_then(|control| control.target_latency_ms)
            .unwrap_or(0),
    }
}

/// Source `SloDemandEstimator.knee`, including the 1% decay of both remembered
/// extremes. The returned cap is Java's `(int) Math.ceil(...)`.
fn slo_knee(state: &mut SloState, observed_latency_ms: f64, throughput_rps: f64) -> i32 {
    let best_latency = match state.best_latency_ms {
        None => {
            state.best_latency_ms = Some(observed_latency_ms);
            observed_latency_ms
        }
        Some(remembered) => {
            let next = java_min(observed_latency_ms, remembered * EXTREME_DECAY);
            state.best_latency_ms = Some(next);
            next
        }
    };
    let best_throughput = match state.best_throughput_rps {
        None => {
            state.best_throughput_rps = Some(throughput_rps);
            throughput_rps
        }
        Some(remembered) => {
            let next = java_max_double(throughput_rps, remembered / EXTREME_DECAY);
            state.best_throughput_rps = Some(next);
            next
        }
    };
    if best_throughput <= 0.0 || best_latency <= 0.0 {
        return i32::MAX;
    }
    let concurrency = best_throughput * best_latency / 1000.0;
    java_ceil_to_int(concurrency + java_max_double(1.0, concurrency).sqrt())
}

/// Source `SloDemandEstimator.estimate` for one function. D22 bounds are
/// applied here; the caller owns the generation and lifecycle of `state`.
fn slo_demand(
    configured: i32,
    control: Option<&ConcurrencyControlConfig>,
    observed_latency_ms: f64,
    throughput_rps: f64,
    in_flight: i32,
    state: &mut SloState,
) -> Demand {
    let bounds = slo_bounds(configured, control);
    let current = state.limit.unwrap_or_else(|| {
        java_clamp_in_flight(i64::from(in_flight) + 1, bounds.floor, bounds.ceiling)
    });
    let mut desired = current;
    if observed_latency_ms > 0.0 && bounds.target_latency_ms > 0 {
        let gradient = (bounds.target_latency_ms as f64 / observed_latency_ms).clamp(0.5, 1.0);
        desired = java_round_to_int(current as f64 * gradient + (current as f64).sqrt());
        if desired > current {
            desired = desired.min(slo_knee(state, observed_latency_ms, throughput_rps));
        }
    }
    desired = desired.clamp(bounds.floor, bounds.ceiling);
    state.limit = Some(desired);
    Demand::new(desired, bounds.floor, bounds.weight)
}

/// Source `SloDemandEstimator.recordGrant`: the next estimate steps from what
/// the function actually received.
fn slo_record_grant(state: &mut SloState, granted: i32) {
    state.limit = Some(granted.max(1));
}

#[derive(Debug, Clone, Copy)]
struct SojournBounds {
    floor: i32,
    ceiling: i32,
    target_latency_ms: i64,
    queue_size: i32,
}

/// D22 SOJOURN bounds: clip the minimum to the configured ceiling before the
/// optional maximum, then clamp the maximum to the resulting window.
fn sojourn_bounds(
    configured: i32,
    queue_size: i32,
    control: Option<&ConcurrencyControlConfig>,
) -> SojournBounds {
    let configured_ceiling = configured.max(1);
    let mut floor = control
        .and_then(|control| control.min_target_in_flight_per_pod)
        .map(|value| value.max(1))
        .unwrap_or(1)
        .min(configured_ceiling);
    let mut ceiling = configured_ceiling;
    if let Some(max) = control.and_then(|control| control.max_target_in_flight_per_pod) {
        ceiling = max.clamp(floor, configured_ceiling);
        floor = floor.min(ceiling);
    }
    SojournBounds {
        floor,
        ceiling,
        target_latency_ms: control
            .and_then(|control| control.target_latency_ms)
            .unwrap_or(0),
        queue_size,
    }
}

/// Source `SojournConcurrencyController.drainHorizonSeconds`.
fn drain_horizon_seconds(target_ms: i64, sojourn_ms: f64) -> f64 {
    if target_ms <= 0 || sojourn_ms <= target_ms as f64 {
        return 5.0;
    }
    let urgency = target_ms as f64 / sojourn_ms;
    java_max_double(1.0, 5.0 * urgency)
}

/// Source `SojournConcurrencyController.modelled`.
fn sojourn_modelled(
    bounds: SojournBounds,
    service: LatencyInterval,
    sojourn_ms: f64,
    queue_depth: i32,
    state: &mut SojournState,
) -> i32 {
    let service_seconds = service.mean_latency_ms / 1000.0;
    let predicted_rps = forecast_next(&mut state.forecast, service.throughput_rps);
    let to_serve = predicted_rps * service_seconds;
    let to_drain = f64::from(queue_depth) * service_seconds
        / drain_horizon_seconds(bounds.target_latency_ms, sojourn_ms);
    java_ceil_to_int(to_serve + to_drain)
}

/// Source `SojournConcurrencyController.apply` decision. The caller owns the
/// interval/forecast state and the generation lifecycle.
#[allow(clippy::too_many_arguments)]
fn sojourn_limit(
    configured: i32,
    queue_size: i32,
    control: Option<&ConcurrencyControlConfig>,
    in_flight: i32,
    end_to_end: TimerReading,
    service: TimerReading,
    queue_depth: i32,
    state: &mut SojournState,
) -> i32 {
    let bounds = sojourn_bounds(configured, queue_size, control);
    let service = latency_interval(&mut state.last_service, service).unwrap_or_default();
    let sojourn = latency_interval(&mut state.last_sojourn, end_to_end).unwrap_or_default();
    let mut needed = if service.mean_latency_ms <= 0.0 {
        in_flight.max(bounds.floor)
    } else {
        sojourn_modelled(bounds, service, sojourn.mean_latency_ms, queue_depth, state)
    };
    if bounds.queue_size > 0 && f64::from(queue_depth) >= f64::from(bounds.queue_size) * 0.7 {
        needed = needed.max(in_flight.wrapping_add(1).max(bounds.floor));
    }
    needed.clamp(bounds.floor, bounds.ceiling)
}

/// Java compensated `DoubleStream.sum` for total weight.
fn compensated_sum(values: impl Iterator<Item = f64>) -> f64 {
    let mut sum = 0.0;
    let mut compensation = 0.0;
    let mut simple_sum = 0.0;
    for value in values {
        simple_sum += value;
        let adjusted = value - compensation;
        let next = sum + adjusted;
        compensation = (next - sum) - adjusted;
        sum = next;
    }
    let compensated = sum - compensation;
    if compensated.is_nan() {
        simple_sum
    } else {
        compensated
    }
}

fn hand_out_singly(demands: &[Demand], unsatisfied: &[usize], granted: &mut [i32], remaining: i32) {
    let mut handed_out = 0i32;
    for &index in unsatisfied {
        if handed_out >= remaining {
            break;
        }
        let current = granted[index];
        if current < demands[index].desired {
            granted[index] = current.wrapping_add(1);
            handed_out = handed_out.wrapping_add(1);
        }
    }
}

/// Source `ConcurrencyBudgetAllocator.allocate`, returning grants parallel to `demands`.
pub fn allocate(demands: &[Demand], budget: i32) -> Vec<i32> {
    let mut granted: Vec<i32> = demands.iter().map(|demand| demand.floor).collect();
    let floor_sum = demands
        .iter()
        .fold(0i32, |sum, demand| sum.wrapping_add(demand.floor));
    let mut remaining = budget.wrapping_sub(floor_sum);
    let mut unsatisfied: Vec<usize> = (0..demands.len())
        .filter(|&index| granted[index] < demands[index].desired)
        .collect();

    while remaining > 0 && !unsatisfied.is_empty() {
        let total_weight = compensated_sum(unsatisfied.iter().map(|&index| demands[index].weight));
        let mut distributed = 0i32;
        for &index in &unsatisfied {
            let current = granted[index];
            let share = ((remaining as f64) * demands[index].weight / total_weight).floor() as i32;
            let shortfall = demands[index].desired.wrapping_sub(current);
            let take = share.min(shortfall);
            if take > 0 {
                granted[index] = current.wrapping_add(take);
                distributed = distributed.wrapping_add(take);
            }
        }
        remaining = remaining.wrapping_sub(distributed);
        if distributed == 0 {
            hand_out_singly(demands, &unsatisfied, &mut granted, remaining);
            break;
        }
        unsatisfied = (0..demands.len())
            .filter(|&index| granted[index] < demands[index].desired)
            .collect();
    }
    granted
}

#[cfg(test)]
mod tests {
    use super::*;
    use nanofaas_protocol::{ExecutionMode, RuntimeMode, ScalingConfig, ScalingStrategy};

    pub(super) fn reading(count: i64, total_ms: f64, at_ms: i64) -> TimerReading {
        TimerReading {
            generation: 1,
            count: count.try_into().unwrap(),
            total_ms,
            at_ms,
        }
    }

    fn latency_interval(
        last: &mut Option<TimerReading>,
        count: i64,
        total_ms: f64,
        at_ms: i64,
    ) -> Option<LatencyInterval> {
        super::latency_interval(last, reading(count, total_ms, at_ms))
    }

    #[allow(clippy::too_many_arguments)]
    fn sojourn_limit(
        configured: i32,
        queue_size: i32,
        control: Option<&ConcurrencyControlConfig>,
        in_flight: i32,
        e2e_count: i64,
        e2e_total_ms: f64,
        service_count: i64,
        service_total_ms: f64,
        queue_depth: i32,
        now: i64,
        state: &mut SojournState,
    ) -> i32 {
        super::sojourn_limit(
            configured,
            queue_size,
            control,
            in_flight,
            reading(e2e_count, e2e_total_ms, now),
            reading(service_count, service_total_ms, now),
            queue_depth,
            state,
        )
    }

    fn scaling(control: Option<ConcurrencyControlConfig>) -> ScalingConfig {
        ScalingConfig {
            strategy: Some(ScalingStrategy::Internal),
            min_replicas: Some(1),
            max_replicas: Some(10),
            metrics: None,
            concurrency_control: control,
        }
    }

    fn spec(name: &str, concurrency: i32, scaling_config: Option<ScalingConfig>) -> FunctionSpec {
        FunctionSpec {
            name: Some(name.to_string()),
            image: Some("image:latest".to_string()),
            command: None,
            env: None,
            resources: None,
            timeout_ms: Some(30_000),
            concurrency: Some(concurrency),
            queue_size: Some(100),
            max_retries: Some(3),
            endpoint_url: None,
            execution_mode: Some(ExecutionMode::External),
            runtime_mode: Some(RuntimeMode::Http),
            runtime_command: None,
            scaling_config,
            image_pull_secrets: None,
            offload: None,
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

    fn adaptive_control(
        target: Option<i32>,
        min: Option<i32>,
        max: Option<i32>,
        upscale_cooldown_ms: Option<i64>,
        downscale_cooldown_ms: Option<i64>,
        high_load_threshold: Option<f64>,
        low_load_threshold: Option<f64>,
    ) -> ConcurrencyControlConfig {
        ConcurrencyControlConfig {
            mode: Some(ConcurrencyControlMode::AdaptivePerPod),
            target_in_flight_per_pod: target,
            min_target_in_flight_per_pod: min,
            max_target_in_flight_per_pod: max,
            upscale_cooldown_ms,
            downscale_cooldown_ms,
            high_load_threshold,
            low_load_threshold,
            target_latency_ms: None,
            weight: None,
        }
    }

    fn budgeted_control(
        target_latency_ms: i64,
        weight: f64,
        min: Option<i32>,
        max: Option<i32>,
    ) -> ConcurrencyControlConfig {
        ConcurrencyControlConfig {
            mode: Some(ConcurrencyControlMode::Budgeted),
            target_in_flight_per_pod: None,
            min_target_in_flight_per_pod: min,
            max_target_in_flight_per_pod: max,
            upscale_cooldown_ms: None,
            downscale_cooldown_ms: None,
            high_load_threshold: None,
            low_load_threshold: None,
            target_latency_ms: Some(target_latency_ms),
            weight: Some(weight),
        }
    }

    fn sojourn_control(
        target_latency_ms: i64,
        min: Option<i32>,
        max: Option<i32>,
    ) -> ConcurrencyControlConfig {
        ConcurrencyControlConfig {
            mode: Some(ConcurrencyControlMode::Sojourn),
            target_in_flight_per_pod: None,
            min_target_in_flight_per_pod: min,
            max_target_in_flight_per_pod: max,
            upscale_cooldown_ms: None,
            downscale_cooldown_ms: None,
            high_load_threshold: None,
            low_load_threshold: None,
            target_latency_ms: Some(target_latency_ms),
            weight: None,
        }
    }

    fn adaptive_spec(
        name: &str,
        concurrency: i32,
        control: ConcurrencyControlConfig,
    ) -> FunctionSpec {
        spec(name, concurrency, Some(scaling(Some(control))))
    }

    /// Registered a moment ago, with one cycle already seen: the oracles start from the second.
    fn fresh_adaptive(control: &ConcurrencyControlConfig) -> AdaptiveState {
        AdaptiveState {
            last_service: Some(reading(0, 0.0, -1)),
            ..AdaptiveState::new(adaptive_initial_target(control))
        }
    }

    #[test]
    fn the_first_reading_does_not_move_the_adaptive_target() {
        let control = adaptive_control(Some(4), Some(1), Some(8), Some(0), Some(0), None, None);
        let spec = adaptive_spec("restarted", 100, control.clone());
        let mut state = AdaptiveState::new(adaptive_initial_target(&control));
        // A million calls since the start of the timer are not what happened in this cycle.
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 1_000_000, 5e6, 0),
            4
        );
        assert_eq!(state.baseline_latency_ms, 0.0);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 1_000_010, 5e6 + 100.0, 5_000),
            5
        );
        assert_eq!(state.baseline_latency_ms, 10.0);
    }

    // Independent root oracle: actual Java controller, sequential configuration changes.
    #[test]
    fn adaptive_root_cooldown_rebaseline_and_mode_boundaries() {
        let rows = [
            (0, 2, 20, 1, 1, 10.0, 30_000, false, 2, 2),
            (0, 4, 20, 1, 2, 20.0, 30_001, false, 2, 2),
            (0, 4, 20, 1, 3, 30.0, 60_000, false, 3, 3),
            (1, 8, 20, 1, 1, 10.0, 30_000, false, 3, 3),
            (1, 8, 20, 1, 2, 10.0, 59_999, false, 3, 3),
            (1, 8, 20, 1, 3, 20.0, 60_000, false, 4, 4),
            (1, 8, 20, 1, 50, 1000.0, 90_000, true, 20, 4),
            (1, 8, 20, 1, 4, 30.0, 90_000, false, 5, 5),
            (1, 2, 20, 1, 4, 30.0, 90_001, false, 2, 2),
            (2, 8, 4, 0, 1, 10.0, 30_000, false, 3, 3),
            (2, 8, 4, 2, 2, 20.0, 60_000, false, 4, 4),
            (2, 8, 20, 2, 2, 20.0, 60_001, false, 8, 4),
        ];
        let first = adaptive_control(Some(2), None, None, None, None, None, None);
        let mut states = [fresh_adaptive(&first); 3];
        for (index, max, limit, replicas, count, total, now, fixed, effective, target) in rows {
            let mut cc = adaptive_control(Some(2), Some(1), Some(max), None, None, None, None);
            if fixed {
                cc.mode = Some(ConcurrencyControlMode::Fixed);
            }
            let spec = adaptive_spec("root", limit, cc);
            assert_eq!(
                adaptive_effective_concurrency(
                    &spec,
                    replicas,
                    &mut states[index],
                    count,
                    total,
                    now
                ),
                effective
            );
            assert_eq!(states[index].target_in_flight_per_pod, target);
        }
    }

    #[test]
    fn static_matches_original_oracle() {
        assert_eq!(static_effective_concurrency(&spec("fn", 12, None), 4), 12);
        assert_eq!(
            static_effective_concurrency(&spec("fn", 12, Some(scaling(None))), 4),
            12
        );
        assert_eq!(
            static_effective_concurrency(
                &adaptive_spec(
                    "fn",
                    12,
                    adaptive_control(
                        Some(2),
                        Some(1),
                        Some(8),
                        Some(30_000),
                        Some(60_000),
                        Some(0.5),
                        Some(0.15)
                    ),
                ),
                4,
            ),
            12
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", 12, Some(scaling(Some(static_control(None))))),
                4,
            ),
            4
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", 12, Some(scaling(Some(static_control(Some(2)))))),
                4,
            ),
            8
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", 10, Some(scaling(Some(static_control(Some(3)))))),
                5,
            ),
            10
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", 12, Some(scaling(Some(static_control(Some(2)))))),
                0,
            ),
            2
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", 12, Some(scaling(Some(static_control(Some(2)))))),
                -3,
            ),
            2
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", 12, Some(scaling(Some(static_control(Some(0)))))),
                4,
            ),
            4
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", 12, Some(scaling(Some(static_control(Some(-3)))))),
                4,
            ),
            4
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", 0, Some(scaling(Some(static_control(Some(2)))))),
                4,
            ),
            1
        );
        assert_eq!(
            static_effective_concurrency(
                &spec("fn", -5, Some(scaling(Some(static_control(Some(2)))))),
                4,
            ),
            1
        );
    }

    #[test]
    fn adaptive_cooldown_edges_match_original_oracle() {
        let control = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(30_000),
            Some(60_000),
            Some(0.5),
            Some(0.15),
        );
        let spec = adaptive_spec("edge", 20, control.clone());
        let mut state = fresh_adaptive(&control);

        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 10, 100.0, 0),
            2
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 20, 200.0, 29_999),
            2
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 30, 300.0, 30_000),
            3
        );
        assert_eq!(state.target_in_flight_per_pod, 3);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 40, 600.0, 59_999),
            3
        );
        assert_eq!(state.target_in_flight_per_pod, 3);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 50, 900.0, 60_000),
            2
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
    }

    #[test]
    fn adaptive_drifted_baseline_matches_original_oracle() {
        let control = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(1_000_000),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let spec = adaptive_spec("drift", 20, control.clone());
        let mut state = fresh_adaptive(&control);

        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 10, 100.0, 0),
            2
        );
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 20, 300.2, 1),
            2
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 30, 502.2, 2),
            1
        );
        assert_eq!(state.target_in_flight_per_pod, 1);
    }

    #[test]
    fn adaptive_invalid_delta_rebaselines_match_original_oracle() {
        let control = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(1_000_000),
            Some(0),
            Some(0.4),
            Some(0.15),
        );
        let spec = adaptive_spec("invalid", 20, control.clone());
        let mut state = fresh_adaptive(&control);

        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 10, 100.0, 0),
            2
        );
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 10, 200.0, 1),
            2
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 20, 300.0, 2),
            2
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
    }

    #[test]
    fn adaptive_bounds_match_original_oracle() {
        let slow = adaptive_control(
            Some(2),
            Some(3),
            Some(5),
            Some(1_000_000),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let fast = adaptive_control(
            Some(2),
            Some(3),
            Some(5),
            Some(0),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let slow_spec = adaptive_spec("bounds", 20, slow.clone());
        let fast_spec = adaptive_spec("bounds", 20, fast.clone());
        let mut state = fresh_adaptive(&slow);

        assert_eq!(
            adaptive_effective_concurrency(&slow_spec, 2, &mut state, 10, 100.0, 0),
            6
        );
        assert_eq!(state.target_in_flight_per_pod, 3);
        assert_eq!(
            adaptive_effective_concurrency(&fast_spec, 2, &mut state, 20, 200.0, 1),
            8
        );
        assert_eq!(state.target_in_flight_per_pod, 4);
        assert_eq!(
            adaptive_effective_concurrency(&fast_spec, 2, &mut state, 30, 300.0, 2),
            10
        );
        assert_eq!(state.target_in_flight_per_pod, 5);
        assert_eq!(
            adaptive_effective_concurrency(&fast_spec, 2, &mut state, 40, 400.0, 3),
            10
        );
        assert_eq!(state.target_in_flight_per_pod, 5);
    }

    #[test]
    fn adaptive_ceiling_and_replica_edges_match_original_oracle() {
        let ceiling = adaptive_control(
            Some(3),
            Some(1),
            Some(8),
            Some(0),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let ceiling_spec = adaptive_spec("ceiling", 5, ceiling.clone());
        let mut state = fresh_adaptive(&ceiling);
        assert_eq!(
            adaptive_effective_concurrency(&ceiling_spec, 2, &mut state, 10, 100.0, 0),
            5
        );
        assert_eq!(state.target_in_flight_per_pod, 4);

        let replicas = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(1_000_000),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let replicas_spec = adaptive_spec("replicas", 20, replicas.clone());
        let mut zero = fresh_adaptive(&replicas);
        assert_eq!(
            adaptive_effective_concurrency(&replicas_spec, 0, &mut zero, 10, 100.0, 0),
            2
        );
        let mut negative = fresh_adaptive(&replicas);
        assert_eq!(
            adaptive_effective_concurrency(&replicas_spec, -3, &mut negative, 10, 100.0, 0),
            2
        );

        let zero_configured = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(1_000_000),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let zero_configured_spec = adaptive_spec("zero_configured", 0, zero_configured.clone());
        let mut state = fresh_adaptive(&zero_configured);
        assert_eq!(
            adaptive_effective_concurrency(&zero_configured_spec, 4, &mut state, 10, 100.0, 0),
            1
        );
    }

    #[test]
    fn adaptive_no_config_and_mode_mismatch_match_original_oracle() {
        let mut state = AdaptiveState::new(2);
        assert_eq!(
            adaptive_effective_concurrency(&spec("plain", 12, None), 4, &mut state, 10, 100.0, 0),
            12
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
        assert_eq!(
            adaptive_effective_concurrency(
                &spec("nullctl", 12, Some(scaling(None))),
                4,
                &mut state,
                10,
                100.0,
                0
            ),
            12
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
        assert_eq!(
            adaptive_effective_concurrency(
                &spec(
                    "staticmode",
                    12,
                    Some(scaling(Some(static_control(Some(2)))))
                ),
                4,
                &mut state,
                10,
                100.0,
                0,
            ),
            12
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
    }

    #[test]
    fn adaptive_state_is_independent_and_fresh_after_reset() {
        let x_control = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(0),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let y_first = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(0),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let y_hold = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(1_000_000),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let x_spec = adaptive_spec("x", 20, x_control.clone());
        let y_first_spec = adaptive_spec("y", 20, y_first.clone());
        let y_hold_spec = adaptive_spec("y", 20, y_hold.clone());
        let mut x = fresh_adaptive(&x_control);
        let mut y = fresh_adaptive(&y_first);

        assert_eq!(
            adaptive_effective_concurrency(&x_spec, 2, &mut x, 10, 100.0, 0),
            6
        );
        assert_eq!(x.target_in_flight_per_pod, 3);
        assert_eq!(
            adaptive_effective_concurrency(&y_first_spec, 2, &mut y, 10, 100.0, 0),
            6
        );
        assert_eq!(y.target_in_flight_per_pod, 3);
        assert_eq!(
            adaptive_effective_concurrency(&x_spec, 2, &mut x, 20, 200.0, 1),
            8
        );
        assert_eq!(x.target_in_flight_per_pod, 4);
        assert_eq!(
            adaptive_effective_concurrency(&y_hold_spec, 2, &mut y, 10, 100.0, 2),
            6
        );
        assert_eq!(y.target_in_flight_per_pod, 3);

        // Reset is dropping/replacing the per-function state, not a module-owned map operation.
        let mut fresh_y = fresh_adaptive(&y_hold);
        assert_eq!(
            adaptive_effective_concurrency(&y_hold_spec, 2, &mut fresh_y, 10, 100.0, 3),
            4
        );
        assert_eq!(fresh_y.target_in_flight_per_pod, 2);
    }

    #[test]
    fn adaptive_empty_first_reading_matches_original_oracle() {
        let control = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(0),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let spec = adaptive_spec("empty", 20, control.clone());
        let mut state = fresh_adaptive(&control);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 0, 0.0, 0),
            2
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
        assert_eq!(
            adaptive_effective_concurrency(&spec, 1, &mut state, 10, 100.0, 1),
            3
        );
        assert_eq!(state.target_in_flight_per_pod, 3);
    }

    #[test]
    fn adaptive_mode_switch_preserves_state() {
        let adaptive = adaptive_control(
            Some(2),
            Some(1),
            Some(8),
            Some(0),
            Some(0),
            Some(0.5),
            Some(0.15),
        );
        let adaptive_spec = adaptive_spec("switch", 12, adaptive.clone());
        let static_spec = spec("switch", 12, Some(scaling(Some(static_control(Some(2))))));
        let mut state = fresh_adaptive(&adaptive);

        assert_eq!(
            adaptive_effective_concurrency(&static_spec, 1, &mut state, 10, 100.0, 0),
            12
        );
        assert_eq!(state.target_in_flight_per_pod, 2);
        assert_eq!(
            adaptive_effective_concurrency(&adaptive_spec, 1, &mut state, 20, 200.0, 1),
            3
        );
        assert_eq!(state.target_in_flight_per_pod, 3);
    }

    #[test]
    fn slo_matches_original_oracle() {
        let init = budgeted_control(100, 1.0, Some(1), None);
        let mut first = SloState::default();
        let demand = slo_demand(16, Some(&init), 0.0, 0.0, 4, &mut first);
        assert_eq!((demand.desired, demand.floor, demand.weight), (5, 1, 1.0));
        assert_eq!(first.limit, Some(5));
        assert_eq!(first.best_latency_ms, None);
        let demand = slo_demand(16, Some(&init), 100.0, 1000.0, 0, &mut first);
        assert_eq!((demand.desired, demand.floor), (7, 1));
        assert_eq!(first.limit, Some(7));
        assert_eq!(first.best_latency_ms, Some(100.0));
        assert_eq!(first.best_throughput_rps, Some(1000.0));

        let gradient = budgeted_control(100, 1.0, Some(1), None);
        let mut graded = SloState::default();
        slo_record_grant(&mut graded, 20);
        let demand = slo_demand(64, Some(&gradient), 90.0, 1000.0, 0, &mut graded);
        assert_eq!((demand.desired, graded.limit), (24, Some(24)));
        assert_eq!(graded.best_latency_ms, Some(90.0));
        let demand = slo_demand(64, Some(&gradient), 100.0, 1000.0, 0, &mut graded);
        assert_eq!((demand.desired, graded.limit), (29, Some(29)));
        assert_eq!(graded.best_latency_ms, Some(90.9));
        let demand = slo_demand(64, Some(&gradient), 200.0, 1000.0, 0, &mut graded);
        assert_eq!((demand.desired, graded.limit), (20, Some(20)));
        assert_eq!(graded.best_latency_ms, Some(90.9));
        let demand = slo_demand(64, Some(&gradient), 150.0, 1000.0, 0, &mut graded);
        assert_eq!((demand.desired, graded.limit), (18, Some(18)));
        assert_eq!(graded.best_latency_ms, Some(90.9));

        let knee = budgeted_control(10, 1.0, Some(1), None);
        let mut knee_state = SloState::default();
        slo_record_grant(&mut knee_state, 10);
        assert_eq!(
            slo_demand(100, Some(&knee), 10.0, 100.0, 0, &mut knee_state).desired,
            2
        );
        assert_eq!(knee_state.best_latency_ms, Some(10.0));
        assert_eq!(knee_state.best_throughput_rps, Some(100.0));
        slo_record_grant(&mut knee_state, 2);
        assert_eq!(
            slo_demand(100, Some(&knee), 200.0, 1000.0, 0, &mut knee_state).desired,
            2
        );
        assert_eq!(knee_state.best_latency_ms, Some(10.0));
        assert_eq!(knee_state.best_throughput_rps, Some(100.0));
        slo_record_grant(&mut knee_state, 2);
        assert_eq!(
            slo_demand(100, Some(&knee), 10.0, 50.0, 0, &mut knee_state).desired,
            2
        );
        assert_eq!(knee_state.best_latency_ms, Some(10.0));
        assert!((knee_state.best_throughput_rps.unwrap() - 99.009_900_990_099_01).abs() < 1e-12);
        slo_record_grant(&mut knee_state, 2);
        assert_eq!(
            slo_demand(100, Some(&knee), 10.0, 50.0, 0, &mut knee_state).desired,
            2
        );
        assert!((knee_state.best_throughput_rps.unwrap() - 98.029_604_940_692_1).abs() < 1e-12);

        let grant = budgeted_control(100, 1.0, Some(1), None);
        let mut grants = SloState::default();
        slo_record_grant(&mut grants, 7);
        assert_eq!(
            slo_demand(16, Some(&grant), 0.0, 0.0, 0, &mut grants).desired,
            7
        );
        slo_record_grant(&mut grants, 3);
        assert_eq!(
            slo_demand(16, Some(&grant), 0.0, 0.0, 0, &mut grants).desired,
            3
        );
        assert_eq!(
            slo_demand(16, Some(&grant), 100.0, 0.0, 0, &mut grants).desired,
            5
        );
        assert_eq!(grants.best_latency_ms, Some(100.0));
        assert_eq!(grants.best_throughput_rps, Some(0.0));

        let no_target = budgeted_control(0, 1.0, Some(1), None);
        let mut no_target_state = SloState::default();
        slo_record_grant(&mut no_target_state, 4);
        assert_eq!(
            slo_demand(16, Some(&no_target), 100.0, 1000.0, 0, &mut no_target_state).desired,
            4
        );

        let bounds = budgeted_control(100, 1.0, Some(3), Some(6));
        let mut bounded = SloState::default();
        let demand = slo_demand(20, Some(&bounds), 0.0, 0.0, 0, &mut bounded);
        assert_eq!(
            (demand.desired, demand.floor, bounded.limit),
            (3, 3, Some(3))
        );
        slo_record_grant(&mut bounded, 20);
        assert_eq!(
            slo_demand(20, Some(&bounds), 0.0, 0.0, 0, &mut bounded).desired,
            6
        );

        let ceiling = budgeted_control(100, 1.0, Some(1), Some(8));
        let mut capped = SloState::default();
        slo_record_grant(&mut capped, 10);
        assert_eq!(
            slo_demand(4, Some(&ceiling), 0.0, 0.0, 0, &mut capped).desired,
            4
        );

        let floor = budgeted_control(100, 1.0, Some(3), None);
        let mut floored = SloState::default();
        assert_eq!(
            slo_demand(20, Some(&floor), 0.0, 0.0, 0, &mut floored).desired,
            3
        );

        let weighted = budgeted_control(100, 3.0, Some(1), None);
        let mut weighted_state = SloState::default();
        let demand = slo_demand(20, Some(&weighted), 0.0, 0.0, 0, &mut weighted_state);
        assert_eq!((demand.desired, demand.weight), (1, 3.0));

        let mut a = SloState::default();
        let mut b = SloState::default();
        slo_record_grant(&mut a, 10);
        slo_record_grant(&mut b, 4);
        assert_eq!(
            slo_demand(20, Some(&grant), 0.0, 0.0, 0, &mut a).desired,
            10
        );
        assert_eq!(slo_demand(20, Some(&grant), 0.0, 0.0, 0, &mut b).desired, 4);
        a = SloState::default();
        assert_eq!(slo_demand(20, Some(&grant), 0.0, 0.0, 2, &mut a).desired, 3);
        assert_eq!(slo_demand(20, Some(&grant), 0.0, 0.0, 0, &mut b).desired, 4);
    }

    #[test]
    fn slo_d22_clips_minimum_to_configured_ceiling_before_maximum() {
        for max in [None, Some(6)] {
            let control = budgeted_control(100, 1.0, Some(10), max);
            let mut state = SloState::default();
            let demand = slo_demand(4, Some(&control), 0.0, 0.0, 0, &mut state);
            assert_eq!(demand.floor, 4);
            assert_eq!(demand.desired, 4);
            assert_eq!(state.limit, Some(4));
            slo_record_grant(&mut state, 10);
            let demand = slo_demand(4, Some(&control), 0.0, 0.0, 0, &mut state);
            assert_eq!((demand.floor, demand.desired, state.limit), (4, 4, Some(4)));
        }
    }

    #[test]
    fn sojourn_matches_original_oracle() {
        let pressure = sojourn_control(50, Some(1), None);
        let mut state = SojournState::default();
        assert_eq!(
            sojourn_limit(
                16,
                100,
                Some(&pressure),
                0,
                0,
                0.0,
                0,
                0.0,
                0,
                0,
                &mut state
            ),
            1
        );
        assert_eq!(
            sojourn_limit(
                16,
                100,
                Some(&pressure),
                6,
                100,
                1000.0,
                100,
                1000.0,
                69,
                1000,
                &mut state
            ),
            2
        );
        assert_eq!(
            sojourn_limit(
                16,
                100,
                Some(&pressure),
                6,
                200,
                3000.0,
                200,
                2000.0,
                70,
                2000,
                &mut state
            ),
            7
        );
        assert_eq!(
            sojourn_limit(
                16,
                100,
                Some(&pressure),
                10,
                200,
                3000.0,
                200,
                2000.0,
                95,
                3000,
                &mut state
            ),
            11
        );
        assert_eq!(
            sojourn_limit(
                16,
                100,
                Some(&pressure),
                2,
                200,
                3000.0,
                200,
                2000.0,
                0,
                4000,
                &mut state
            ),
            2
        );

        let throughput = sojourn_control(1000, Some(1), None);
        let mut throughput_state = SojournState::default();
        assert_eq!(
            sojourn_limit(
                32,
                100,
                Some(&throughput),
                0,
                0,
                0.0,
                0,
                0.0,
                0,
                0,
                &mut throughput_state
            ),
            1
        );
        assert_eq!(
            sojourn_limit(
                32,
                100,
                Some(&throughput),
                0,
                5000,
                20000.0,
                5000,
                20000.0,
                0,
                5000,
                &mut throughput_state
            ),
            4
        );

        let horizon = sojourn_control(50, Some(1), None);
        let mut horizon_state = SojournState::default();
        assert_eq!(
            sojourn_limit(
                64,
                200,
                Some(&horizon),
                0,
                0,
                0.0,
                0,
                0.0,
                100,
                0,
                &mut horizon_state
            ),
            1
        );
        assert_eq!(
            sojourn_limit(
                64,
                200,
                Some(&horizon),
                0,
                100,
                2000.0,
                100,
                10000.0,
                100,
                1000,
                &mut horizon_state
            ),
            12
        );
        assert_eq!(
            sojourn_limit(
                64,
                200,
                Some(&horizon),
                0,
                200,
                12000.0,
                200,
                20000.0,
                100,
                2000,
                &mut horizon_state
            ),
            14
        );
        assert_eq!(
            sojourn_limit(
                64,
                200,
                Some(&horizon),
                0,
                300,
                62000.0,
                300,
                30000.0,
                100,
                3000,
                &mut horizon_state
            ),
            20
        );

        let bounds6 = sojourn_control(50, Some(4), Some(6));
        let bounds5 = sojourn_control(50, Some(4), Some(6));
        let mut bounds_state = SojournState::default();
        assert_eq!(
            sojourn_limit(
                20,
                100,
                Some(&bounds6),
                10,
                0,
                0.0,
                0,
                0.0,
                0,
                0,
                &mut bounds_state
            ),
            6
        );
        assert_eq!(
            sojourn_limit(
                5,
                100,
                Some(&bounds5),
                10,
                0,
                0.0,
                0,
                0.0,
                0,
                1000,
                &mut bounds_state
            ),
            5
        );

        let iso_a = sojourn_control(50, Some(1), None);
        let iso_b = sojourn_control(50, Some(1), None);
        let mut a = SojournState::default();
        let mut b = SojournState::default();
        assert_eq!(
            sojourn_limit(32, 100, Some(&iso_a), 0, 0, 0.0, 0, 0.0, 0, 0, &mut a),
            1
        );
        assert_eq!(
            sojourn_limit(32, 100, Some(&iso_b), 0, 0, 0.0, 0, 0.0, 0, 0, &mut b),
            1
        );
        assert_eq!(
            sojourn_limit(
                32,
                100,
                Some(&iso_a),
                6,
                100,
                1000.0,
                100,
                1000.0,
                69,
                1000,
                &mut a
            ),
            2
        );
        assert_eq!(
            sojourn_limit(32, 100, Some(&iso_b), 0, 0, 0.0, 0, 0.0, 0, 2000, &mut b),
            1
        );
        a = SojournState::default();
        assert_eq!(
            sojourn_limit(32, 100, Some(&iso_a), 0, 0, 0.0, 0, 0.0, 0, 3000, &mut a),
            1
        );
    }

    #[test]
    fn sojourn_d22_clips_minimum_to_configured_ceiling_before_maximum() {
        for max in [None, Some(6)] {
            let control = sojourn_control(50, Some(10), max);
            let mut state = SojournState::default();
            assert_eq!(
                sojourn_limit(4, 100, Some(&control), 0, 0, 0.0, 0, 0.0, 70, 0, &mut state),
                4
            );
            assert_eq!(
                sojourn_limit(
                    4,
                    100,
                    Some(&control),
                    10,
                    0,
                    0.0,
                    0,
                    0.0,
                    70,
                    1000,
                    &mut state
                ),
                4
            );
        }
    }

    #[test]
    fn adaptive_missing_target_initializes_from_internal_default_two() {
        let control = adaptive_control(None, Some(1), Some(8), None, None, None, None);
        assert_eq!(adaptive_initial_target(&control), 2);
        let clamped = adaptive_control(None, Some(4), Some(8), None, None, None, None);
        assert_eq!(adaptive_initial_target(&clamped), 4);
        let explicit = adaptive_control(Some(3), Some(1), Some(8), None, None, None, None);
        assert_eq!(adaptive_initial_target(&explicit), 3);
    }

    #[test]
    fn latency_intervals_match_original_oracle() {
        let mut state = None;
        assert_eq!(latency_interval(&mut state, 100, 1000.0, 1000), None);
        let normal = latency_interval(&mut state, 110, 1200.0, 2000).unwrap();
        assert_eq!(normal.mean_latency_ms, 20.0);
        assert_eq!(normal.throughput_rps, 10.0);
        assert_eq!(latency_interval(&mut state, 110, 1200.0, 3000), None);
        let after_empty = latency_interval(&mut state, 112, 1220.0, 4000).unwrap();
        assert_eq!(after_empty.mean_latency_ms, 10.0);
        assert_eq!(after_empty.throughput_rps, 2.0);
        assert_eq!(latency_interval(&mut state, 114, 1220.0, 5000), None);
        let after_zero_total = latency_interval(&mut state, 116, 1240.0, 6000).unwrap();
        assert_eq!(after_zero_total.mean_latency_ms, 10.0);
        assert_eq!(after_zero_total.throughput_rps, 2.0);
        assert_eq!(latency_interval(&mut state, 118, 1260.0, 5500), None);
        let after_rollback = latency_interval(&mut state, 120, 1300.0, 6500).unwrap();
        assert_eq!(after_rollback.mean_latency_ms, 20.0);
        assert_eq!(after_rollback.throughput_rps, 2.0);
        assert_eq!(latency_interval(&mut state, 1, 5.0, 7000), None);
        let after_reset = latency_interval(&mut state, 3, 25.0, 8000).unwrap();
        assert_eq!(after_reset.mean_latency_ms, 10.0);
        assert_eq!(after_reset.throughput_rps, 2.0);
        let mut other = None;
        assert_eq!(latency_interval(&mut other, 20, 200.0, 8000), None);
        state = None;
        assert_eq!(latency_interval(&mut state, 100, 1000.0, 9000), None);
        let after_reregister = latency_interval(&mut state, 102, 1020.0, 10000).unwrap();
        assert_eq!(after_reregister.mean_latency_ms, 10.0);
        assert_eq!(after_reregister.throughput_rps, 2.0);
    }

    #[test]
    fn holt_update_matches_shared_vector() {
        let weights = HoltWeights {
            level: 0.5,
            trend: 0.25,
            damping: 0.5,
        };
        assert_eq!(weights.update(10.0, 2.0, 15.0), (13.0, 1.5));
    }

    #[test]
    fn forecast_matches_original_oracle() {
        let mut a = ForecastState::default();
        assert_eq!(forecast_next(&mut a, 0.0), 0.0);
        assert_eq!(forecast_next(&mut a, 10.0), 6.2);
        assert_eq!(forecast_next(&mut a, 20.0), 15.716);
        assert_eq!(forecast_next(&mut a, 30.0), 26.66488);
        assert_eq!(forecast_next(&mut a, 40.0), 37.9781584);
        assert_eq!(forecast_next(&mut a, 70.0), 61.548274912);
        assert_eq!(forecast_next(&mut a, 10.0), 35.63570103616);
        assert_eq!(forecast_next(&mut a, 0.0), 13.4308172578688);
        assert_eq!(forecast_next(&mut a, 0.0), 1.5940839498211838);
        assert_eq!(forecast_next(&mut a, 0.0), 0.0);
        assert_eq!(forecast_next(&mut a, 0.0), 0.0);
        assert_eq!(forecast_next(&mut a, 0.0), 0.0);
        assert_eq!(forecast_next(&mut a, 10.0), 3.1266765316194207);

        let mut b = ForecastState::default();
        assert_eq!(forecast_next(&mut b, 40.0), 40.0);
        assert_eq!(forecast_next(&mut b, 40.0), 40.0);

        let mut fresh = ForecastState::default();
        assert_eq!(forecast_next(&mut fresh, 20.0), 20.0);
        assert_eq!(forecast_next(&mut fresh, 20.0), 20.0);
    }

    fn demand(desired: i32, floor: i32, weight: f64) -> Demand {
        Demand::new(desired, floor, weight)
    }

    #[test]
    fn allocator_matches_original_oracle() {
        assert_eq!(allocate(&[], 100), Vec::<i32>::new());
        assert_eq!(
            allocate(&[demand(4, 1, 1.0), demand(6, 1, 1.0)], 32),
            vec![4, 6]
        );
        assert_eq!(
            allocate(
                &[demand(40, 1, 1.0), demand(40, 1, 1.0), demand(40, 1, 1.0)],
                24
            ),
            vec![8, 8, 8]
        );
        assert_eq!(
            allocate(&[demand(2, 1, 1.0), demand(100, 1, 1.0)], 20),
            vec![2, 18]
        );
        assert_eq!(
            allocate(
                &[demand(2, 1, 1.0), demand(50, 1, 1.0), demand(50, 1, 1.0)],
                30
            ),
            vec![2, 14, 14]
        );
        assert_eq!(
            allocate(&[demand(100, 1, 3.0), demand(100, 1, 1.0)], 40),
            vec![30, 10]
        );
        assert_eq!(
            allocate(&[demand(10, 4, 1.0), demand(100, 1, 10.0)], 12),
            vec![5, 7]
        );
        assert_eq!(
            allocate(&[demand(8, 4, 1.0), demand(8, 4, 1.0)], 2),
            vec![4, 4]
        );
        // Three equal demands, budget 11: the indivisible remainder follows input order, so the
        // first two inputs receive four and the last receives three (oracle `rounding_abc`/`cba`).
        assert_eq!(
            allocate(
                &[
                    demand(100, 1, 1.0),
                    demand(100, 1, 1.0),
                    demand(100, 1, 1.0)
                ],
                11
            ),
            vec![4, 4, 3]
        );
        assert_eq!(
            allocate(&[demand(100, 1, 1.0), demand(100, 1, 1.0)], 0),
            vec![1, 1]
        );
        assert_eq!(
            allocate(&[demand(100, 1, 1.0), demand(100, 1, 1.0)], -1),
            vec![1, 1]
        );
        assert_eq!(
            allocate(&[demand(-5, -2, 0.0), demand(20, 1, -1.0)], 7),
            vec![1, 6]
        );
        assert_eq!(
            allocate(&[demand(20, 1, f64::NAN), demand(20, 1, 1.0)], 7),
            vec![4, 3]
        );
        assert_eq!(
            allocate(&[demand(20, 1, f64::INFINITY), demand(20, 1, 1.0)], 7),
            vec![2, 2]
        );
    }
}
