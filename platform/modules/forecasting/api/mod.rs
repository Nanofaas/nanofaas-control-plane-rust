pub use nanofaas_forecasting_math::HoltWeights;

#[derive(Debug, PartialEq, Eq)]
pub enum ForecastStatus {
    Missing,
    Available,
    Stale,
}

#[cfg_attr(
    not(test),
    allow(dead_code, reason = "Consumed by the offload module when it is wired")
)]
pub struct ForecastEstimate {
    pub status: ForecastStatus,
    pub rate: Option<f64>,
    pub revision: u64,
    pub produced_at: Option<i128>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OracleStatus {
    Available,
    Missing,
    Stale,
}

/// Detached result of an oracle query.
#[derive(Debug, Clone, PartialEq)]
pub struct OracleSnapshot {
    pub status: OracleStatus,
    pub rate: Option<f64>,
    pub revision: u64,
    pub produced_at: Option<i128>,
}
