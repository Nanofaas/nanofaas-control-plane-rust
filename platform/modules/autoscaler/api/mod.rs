//! The autoscaler decision recorded for the active registration.

/// Java `ScalingDecision`: the ratio's recommendation and the clamped answer
/// are kept apart so a capped decision is distinguishable from a flat metric.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScalingDecision {
    pub current_replicas: i32,
    pub recommended_replicas: i32,
    pub desired_replicas: i32,
    pub effective_replicas: i32,
    pub max_ratio: f64,
    pub downscale_signal: bool,
    /// A metric was not known, so the load may be higher than the ratio says.
    pub incomplete: bool,
}

impl ScalingDecision {
    /// Java `ScalingDecision.limited()`.
    pub fn limited(&self) -> bool {
        self.recommended_replicas != self.desired_replicas
    }
}

/// A detached sample from the active function generation.
#[derive(Debug, Clone, Copy)]
pub struct Workload {
    pub generation: u64,
    pub dispatched: u64,
    pub in_flight: i32,
}
