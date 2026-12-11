/// Weights for one damped Holt update. The caller owns initialization,
/// validation, and the number of predictions it needs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HoltWeights {
    pub(crate) level: f64,
    pub(crate) trend: f64,
    pub(crate) damping: f64,
}

impl HoltWeights {
    pub(crate) fn update(self, level: f64, trend: f64, observed: f64) -> (f64, f64) {
        let projected = level + self.damping * trend;
        let next_level = self.level * observed + (1.0 - self.level) * projected;
        let next_trend =
            self.trend * (next_level - level) + (1.0 - self.trend) * self.damping * trend;
        (next_level, next_trend)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ForecastStatus {
    Missing,
    Available,
    Stale,
}

#[cfg_attr(
    not(test),
    allow(dead_code, reason = "Consumed by the offload module when it is wired")
)]
pub(crate) struct ForecastEstimate {
    pub(crate) status: ForecastStatus,
    pub(crate) rate: Option<f64>,
    pub(crate) revision: u64,
    pub(crate) produced_at: Option<i128>,
}

#[cfg(feature = "forecasting")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ForecastProvider {
    Ewma,
    Oracle,
    Holt,
    Ari,
    #[cfg(feature = "forecasting-wasm")]
    #[serde(rename = "holt_wasm")]
    HoltWasm,
}

/// A validated selection that runtime configuration can publish atomically.
#[cfg(feature = "forecasting")]
#[derive(Clone, Copy)]
pub(crate) struct ForecastSelection {
    pub(super) provider: ForecastProvider,
    pub(super) holt: HoltWeights,
    pub(super) ari_order: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OracleStatus {
    Available,
    Missing,
    Stale,
}

/// Detached result of an oracle query.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OracleSnapshot {
    pub(crate) status: OracleStatus,
    pub(crate) rate: Option<f64>,
    pub(crate) revision: u64,
    pub(crate) produced_at: Option<i128>,
}

/// A query window with a fixed model selection for its lifetime.
#[cfg(feature = "forecasting")]
pub(crate) trait ForecastRead {
    #[cfg(any(offload_one_shot, test))]
    fn duration_nanos(&self) -> Option<i128>;

    #[cfg(any(offload_one_shot, all(test, unix, offload_profiles)))]
    fn identity(&self) -> (&str, i128, i128);

    #[cfg(any(offload_one_shot, test))]
    fn provider(&self) -> ForecastProvider;

    #[cfg(any(offload_one_shot, test))]
    fn oracle_segments(
        &self,
        generation: &crate::execution_runtime_api::FunctionGeneration,
        visit: impl FnMut(f64, i128),
    ) -> Option<Result<(u64, i128), OracleSnapshot>>;

    fn forecast(
        &self,
        generation: &crate::execution_runtime_api::FunctionGeneration,
    ) -> Option<ForecastEstimate>;
}
