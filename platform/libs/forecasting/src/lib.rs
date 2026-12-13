//! The damped Holt update shared by forecasting and concurrency control.

/// Weights for one damped Holt update. The caller owns initialization,
/// validation, and the number of predictions it needs.
#[derive(Debug, Clone, Copy)]
pub struct HoltWeights {
    pub level: f64,
    pub trend: f64,
    pub damping: f64,
}

impl HoltWeights {
    pub fn update(self, level: f64, trend: f64, observed: f64) -> (f64, f64) {
        let projected = level + self.damping * trend;
        let next_level = self.level * observed + (1.0 - self.level) * projected;
        let next_trend =
            self.trend * (next_level - level) + (1.0 - self.trend) * self.damping * trend;
        (next_level, next_trend)
    }
}
