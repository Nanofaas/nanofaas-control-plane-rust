//! Adapts the host's captured forecasting window to detached offload inputs.

use nanofaas_core_api::scheduling::FunctionGeneration;

use crate::forecasting::api::{
    ForecastProvider as HostProvider, ForecastRead as HostRead, ForecastStatus,
};
use crate::offload_epoch_input::{ForecastProvider, ForecastRead, ForecastValue};

pub(crate) struct ForecastAdapter<'a, T>(pub(crate) &'a T);

impl<T: HostRead> ForecastRead for ForecastAdapter<'_, T> {
    fn duration_nanos(&self) -> Option<i128> {
        self.0.duration_nanos()
    }

    fn identity(&self) -> (&str, i128, i128) {
        self.0.identity()
    }

    fn provider(&self) -> ForecastProvider {
        match self.0.provider() {
            HostProvider::Ewma => ForecastProvider::Ewma,
            HostProvider::Oracle => ForecastProvider::Oracle,
            HostProvider::Holt => ForecastProvider::Holt,
            HostProvider::Ari => ForecastProvider::Ari,
            #[cfg(feature = "forecasting-wasm")]
            HostProvider::HoltWasm => ForecastProvider::HoltWasm,
        }
    }

    fn forecast(&self, generation: &FunctionGeneration) -> ForecastValue {
        match self.0.forecast(generation) {
            Some(estimate) if estimate.status != ForecastStatus::Available => {
                ForecastValue::Fallback
            }
            Some(estimate) => estimate
                .rate
                .map_or(ForecastValue::Unavailable, ForecastValue::Rate),
            None => ForecastValue::Unavailable,
        }
    }

    fn oracle_segments(
        &self,
        generation: &FunctionGeneration,
        visit: impl FnMut(f64, i128),
    ) -> Option<u64> {
        self.0
            .oracle_segments(generation, visit)?
            .ok()
            .map(|(revision, _)| revision)
    }
}

#[cfg(test)]
#[path = "../../../../../platform/modules/offload/tests/support/offload_epoch_input_host.rs"]
mod tests;
