/// Weights for one damped Holt update. The caller owns initialization,
/// validation, and the number of predictions it needs.
#[derive(Debug, Clone, Copy)]
pub struct HoltWeights {
    pub level: f64,
    pub trend: f64,
    pub damping: f64,
}
