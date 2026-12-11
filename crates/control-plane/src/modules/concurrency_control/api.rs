//! A concurrency decision for the active function generation.

use nanofaas_protocol::ConcurrencyControlMode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ControllerDecision {
    pub(crate) mode: ConcurrencyControlMode,
    pub(crate) limit: i32,
}

impl ControllerDecision {
    /// Targets for FIXED and the per-replica controllers. BUDGETED and SOJOURN
    /// instead decide the effective limit of the whole function.
    pub(crate) fn target_in_flight_per_pod(self) -> Option<i32> {
        match self.mode {
            ConcurrencyControlMode::Fixed
            | ConcurrencyControlMode::StaticPerPod
            | ConcurrencyControlMode::AdaptivePerPod => Some(self.limit.max(0)),
            ConcurrencyControlMode::Budgeted | ConcurrencyControlMode::Sojourn => None,
        }
    }

    /// The existing gauge also reports the effective grant in function-wide modes.
    pub(crate) fn gauge_value(self) -> i32 {
        self.target_in_flight_per_pod()
            .unwrap_or_else(|| self.limit.max(0))
    }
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
