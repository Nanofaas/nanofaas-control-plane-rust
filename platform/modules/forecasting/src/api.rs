//! Model selection and query interfaces used by the assembled service.
pub(crate) use crate::forecasting_module::api::*;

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
