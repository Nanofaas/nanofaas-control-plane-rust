//! A concurrency decision for the active function generation.

use nanofaas_protocol::{ConcurrencyControlConfig, ConcurrencyControlMode};

/// Compact per-cycle governor input. It deliberately carries only the
/// generation, name, capacity values and optional control block; the governor
/// never clones a function's environment, command or resource spec per tick.
#[derive(Debug, Clone)]
pub struct ControlSnapshot {
    pub generation: u64,
    pub name: String,
    pub managed: bool,
    pub concurrency: i32,
    pub queue_size: i32,
    pub control: Option<ConcurrencyControlConfig>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControllerDecision {
    pub mode: ConcurrencyControlMode,
    pub limit: i32,
}

impl ControllerDecision {
    /// Targets for FIXED and the per-replica controllers. BUDGETED and SOJOURN
    /// instead decide the effective limit of the whole function.
    pub fn target_in_flight_per_pod(self) -> Option<i32> {
        match self.mode {
            ConcurrencyControlMode::Fixed
            | ConcurrencyControlMode::StaticPerPod
            | ConcurrencyControlMode::AdaptivePerPod => Some(self.limit.max(0)),
            ConcurrencyControlMode::Budgeted | ConcurrencyControlMode::Sojourn => None,
        }
    }

    /// The existing gauge also reports the effective grant in function-wide modes.
    pub fn gauge_value(self) -> i32 {
        self.target_in_flight_per_pod()
            .unwrap_or_else(|| self.limit.max(0))
    }
}

/// Per-function adaptive state. Its capacity generation owns the lifecycle; this value is reset by
/// dropping or replacing it. Inactive-mode calls leave it untouched, matching Java's retention
/// until removal or observed generation change.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct AdaptiveState {
    pub(super) target_in_flight_per_pod: i32,
    pub(super) last_increase_epoch_ms: i64,
    pub(super) last_decrease_epoch_ms: i64,
    pub(super) last_latency_count: i64,
    pub(super) last_latency_total_ms: f64,
    pub(super) baseline_latency_ms: f64,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct LatencyReading {
    pub(super) count: i64,
    pub(super) total_ms: f64,
    pub(super) at_epoch_ms: i64,
}

/// Per-function `LatencyIntervals` state. Every sample replaces the previous reading before the
/// validity tests; reset by replacing this value.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct LatencyIntervalState {
    pub(super) previous: Option<LatencyReading>,
}

/// Per-function `LoadForecast` state. Reset by replacing this value.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ForecastState {
    pub(super) initialized: bool,
    pub(super) level: f64,
    pub(super) trend: f64,
}

/// Numeric demand without a function name. The caller retains catalog order and maps grants back
/// to names; names are already unique in the catalog.
#[derive(Debug, Clone, Copy)]
pub struct Demand {
    pub(super) desired: i32,
    pub(super) floor: i32,
    pub(super) weight: f64,
}

/// Source `SloDemandEstimator` per-function state. `limit` is the optional
/// granted/estimated limit; the two extremes are absent until the first growth
/// tick consults the knee. The interval state is the source's separate
/// `LatencyIntervals` used by the BUDGETED controller.
#[derive(Debug, Default)]
pub(super) struct SloState {
    pub(super) limit: Option<i32>,
    pub(super) best_latency_ms: Option<f64>,
    pub(super) best_throughput_rps: Option<f64>,
    pub(super) intervals: LatencyIntervalState,
}

/// Source `LoadForecast` plus the two `LatencyIntervals` owned by SOJOURN.
#[derive(Debug, Default)]
pub(super) struct SojournState {
    pub(super) sojourn_intervals: LatencyIntervalState,
    pub(super) service_intervals: LatencyIntervalState,
    pub(super) forecast: ForecastState,
}

/// Per-generation controller state. The capacity generation owns this box and
/// drops it on retirement; inactive modes leave their independent slices alone.
#[derive(Debug, Default)]
pub struct ControllerState {
    pub(super) adaptive: Option<AdaptiveState>,
    pub(super) slo: SloState,
    pub(super) sojourn: SojournState,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_per_replica_targets_are_available_as_such() {
        for (mode, limit, target) in [
            (ConcurrencyControlMode::Fixed, 0, Some(0)),
            (ConcurrencyControlMode::StaticPerPod, 4, Some(4)),
            (ConcurrencyControlMode::AdaptivePerPod, 6, Some(6)),
            (ConcurrencyControlMode::Budgeted, 12, None),
            (ConcurrencyControlMode::Sojourn, 12, None),
        ] {
            let decision = ControllerDecision { mode, limit };
            assert_eq!(decision.target_in_flight_per_pod(), target);
            assert_eq!(decision.gauge_value(), limit);
        }
    }
}
