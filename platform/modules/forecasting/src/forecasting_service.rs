//! Transaction boundary for arrival observations, source selection and Oracle
//! query snapshots. The control-plane lifecycle supplies registered generations
//! and schedules refreshes without holding a registry lock across this owner.

#[cfg(feature = "forecasting-wasm")]
use super::super::forecast_model;
use super::super::forecast_model::TrendModel;
use super::super::forecast_observations::{ForecastModel, ForecastObservations, ForecastSample};
use super::super::forecast_oracle::{OracleForecastStore, OracleQuery};
use super::api::{
    ForecastEstimate, ForecastProvider, ForecastRead, ForecastSelection, ForecastStatus,
    OracleSnapshot, OracleStatus,
};
use nanofaas_core_api::scheduling::FunctionGeneration;
use std::sync::{Arc, Mutex};

#[cfg(feature = "forecasting-wasm")]
pub type WasmForecast =
    Box<dyn Fn(&[f64], usize, super::api::HoltWeights) -> Option<Vec<f64>> + Send + Sync>;

pub struct Forecasting {
    observations: Mutex<ForecastObservations>,
    oracle: Arc<OracleForecastStore>,
    epoch_nanos: fn() -> i128,
    #[cfg(feature = "forecasting-wasm")]
    wasm: WasmForecast,
    selection: Mutex<ForecastSelection>,
    #[cfg(feature = "runtime-config")]
    history: usize,
}

impl Forecasting {
    fn selection(&self) -> ForecastSelection {
        *self
            .selection
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    #[cfg(feature = "runtime-config")]
    pub fn selection_snapshot(&self) -> serde_json::Value {
        self.selection().snapshot()
    }

    #[cfg(feature = "runtime-config")]
    pub fn validate_selection(
        &self,
        patch: &serde_json::Map<String, serde_json::Value>,
        parse_positive_integer: impl Fn(&serde_json::Value) -> Option<i64>,
    ) -> Result<ForecastSelection, Vec<String>> {
        self.selection()
            .apply_patch(patch, self.history, parse_positive_integer)
    }

    #[cfg(feature = "runtime-config")]
    pub fn replace_selection(&self, selected: ForecastSelection) {
        *self
            .selection
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = selected;
    }

    pub fn window<'a>(
        &'a self,
        local_node: &'a str,
        node: &'a str,
        start: i128,
        end: i128,
    ) -> impl ForecastRead + 'a {
        ForecastWindow {
            source: self,
            selected: self.selection(),
            local_node,
            node,
            start,
            end,
        }
    }
}

/// An epoch uses the same provider and model parameters for every query.
/// The snapshot carries no lock across storage access or model execution.
struct ForecastWindow<'a> {
    source: &'a Forecasting,
    selected: ForecastSelection,
    local_node: &'a str,
    node: &'a str,
    start: i128,
    end: i128,
}

impl ForecastWindow<'_> {
    fn oracle_query<'a>(&'a self, generation: &'a FunctionGeneration) -> Option<OracleQuery<'a>> {
        OracleQuery::new(
            self.node,
            &generation.function,
            generation.id,
            self.start,
            self.end,
        )
    }
}

impl ForecastRead for ForecastWindow<'_> {
    fn duration_nanos(&self) -> Option<i128> {
        self.end.checked_sub(self.start).filter(|nanos| *nanos > 0)
    }

    fn identity(&self) -> (&str, i128, i128) {
        (self.node, self.start, self.end)
    }

    fn provider(&self) -> ForecastProvider {
        self.selected.provider
    }

    fn oracle_segments(
        &self,
        generation: &FunctionGeneration,
        visit: impl FnMut(f64, i128),
    ) -> Option<Result<(u64, i128), OracleSnapshot>> {
        let query = self.oracle_query(generation)?;
        Some(
            self.source
                .oracle
                .visit_segments(&query, self.source.now(), visit),
        )
    }

    fn forecast(&self, generation: &FunctionGeneration) -> Option<ForecastEstimate> {
        let selected = self.selected;
        let Self {
            source,
            local_node,
            node,
            start,
            end,
            ..
        } = *self;
        let now = source.now();
        let query = self.oracle_query(generation)?;
        let model = match selected.provider {
            ForecastProvider::Oracle => {
                let value = source.oracle.forecast(&query, now);
                let status = match value.status {
                    OracleStatus::Available => ForecastStatus::Available,
                    OracleStatus::Missing => ForecastStatus::Missing,
                    OracleStatus::Stale => ForecastStatus::Stale,
                };
                return Some(ForecastEstimate {
                    status,
                    rate: value.rate,
                    revision: value.revision,
                    produced_at: value.produced_at,
                });
            }
            ForecastProvider::Ewma => ForecastModel::Ewma,
            ForecastProvider::Holt => ForecastModel::Trend(TrendModel::Holt(selected.holt)),
            #[cfg(feature = "forecasting-wasm")]
            ForecastProvider::HoltWasm => ForecastModel::Trend(TrendModel::Holt(selected.holt)),
            ForecastProvider::Ari => ForecastModel::Trend(TrendModel::Ari(selected.ari_order)),
        };
        if node != local_node {
            return Some(ForecastEstimate {
                status: ForecastStatus::Missing,
                rate: None,
                revision: 0,
                produced_at: None,
            });
        }
        let sample = source.sample(generation, model, now);
        let evaluated_at = source.now();
        #[cfg(feature = "forecasting-wasm")]
        if selected.provider == ForecastProvider::HoltWasm {
            return Some(sample.estimate_with(
                start,
                end,
                evaluated_at,
                |rates, _, window, from, until| {
                    forecast_model::estimate_path(rates, window, from, until, |rates, steps| {
                        (source.wasm)(rates, steps, selected.holt)
                    })
                },
            ));
        }
        Some(sample.estimate(start, end, evaluated_at))
    }
}

impl Forecasting {
    pub fn with_clock(
        observations: ForecastObservations,
        oracle: Arc<OracleForecastStore>,
        epoch_nanos: fn() -> i128,
        selection: ForecastSelection,
        #[cfg(feature = "runtime-config")] history: usize,
        #[cfg(feature = "forecasting-wasm")] wasm: WasmForecast,
    ) -> Self {
        Self {
            observations: Mutex::new(observations),
            oracle,
            epoch_nanos,
            #[cfg(feature = "forecasting-wasm")]
            wasm,
            selection: Mutex::new(selection),
            #[cfg(feature = "runtime-config")]
            history,
        }
    }

    pub fn oracle_routes<S: Clone + Send + Sync + 'static>(
        &self,
        parse_revision: fn(&str) -> Option<i64>,
    ) -> axum::Router<S> {
        super::oracle_http::routes(Arc::clone(&self.oracle), parse_revision)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn oracle(&self) -> &Arc<OracleForecastStore> {
        &self.oracle
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn observations_for_test(&self) -> &Mutex<ForecastObservations> {
        &self.observations
    }

    pub fn now(&self) -> i128 {
        (self.epoch_nanos)()
    }

    pub fn reconcile(&self, generations: &[FunctionGeneration], now: i128) {
        self.observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .reconcile(generations, &[], now);
    }

    pub fn record(&self, name: &str, generation: u64) {
        let now = self.now();
        self.observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .record(name, generation, now, now);
    }

    pub fn sample(
        &self,
        generation: &FunctionGeneration,
        model: ForecastModel,
        now: i128,
    ) -> ForecastSample {
        self.observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .snapshot(generation, model, now)
    }
}
