//! The autoscaler decision recorded for the active registration.

/// Java `ScalingDecision`: the ratio's recommendation and the clamped answer
/// are kept apart so a capped decision is distinguishable from a flat metric.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ScalingDecision {
    pub(crate) current_replicas: i32,
    pub(crate) recommended_replicas: i32,
    pub(crate) desired_replicas: i32,
    pub(crate) effective_replicas: i32,
    pub(crate) max_ratio: f64,
    pub(crate) downscale_signal: bool,
}

impl ScalingDecision {
    /// Java `ScalingDecision.limited()`.
    pub(crate) fn limited(&self) -> bool {
        self.recommended_replicas != self.desired_replicas
    }
}
