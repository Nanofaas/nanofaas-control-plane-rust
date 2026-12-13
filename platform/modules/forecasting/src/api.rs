//! Model selection and query interfaces used by the assembled service.
pub use super::super::api::*;
use nanofaas_core_api::scheduling::FunctionGeneration;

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
#[derive(Clone, Copy)]
pub struct ForecastSelection {
    pub(super) provider: ForecastProvider,
    pub(super) holt: HoltWeights,
    pub(super) ari_order: usize,
}

/// A query window with a fixed model selection for its lifetime.
pub trait ForecastRead {
    fn duration_nanos(&self) -> Option<i128>;

    fn identity(&self) -> (&str, i128, i128);

    fn provider(&self) -> ForecastProvider;

    fn oracle_segments(
        &self,
        generation: &FunctionGeneration,
        visit: impl FnMut(f64, i128),
    ) -> Option<Result<(u64, i128), OracleSnapshot>>;

    fn forecast(&self, generation: &FunctionGeneration) -> Option<ForecastEstimate>;
}
