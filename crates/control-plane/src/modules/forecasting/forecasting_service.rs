//! Transaction boundary for arrival observations, source selection and Oracle
//! query snapshots. The control-plane lifecycle supplies registered generations
//! and schedules refreshes without holding a registry lock across this owner.

use std::sync::{Arc, Mutex};

#[cfg(feature = "forecasting")]
use super::api::ForecastSelection;
use crate::execution_runtime_api::FunctionGeneration;
use crate::forecast_observations::{ForecastModel, ForecastObservations, ForecastSample};
use crate::forecast_oracle::OracleForecastStore;
#[cfg(all(feature = "forecasting", any(offload_one_shot, test)))]
use crate::forecasting::api::OracleSnapshot;
#[cfg(feature = "forecasting")]
use crate::forecasting::api::{ForecastEstimate, ForecastRead};

pub(crate) struct Forecasting {
    observations: Mutex<ForecastObservations>,
    oracle: Arc<OracleForecastStore>,
    epoch_nanos: fn() -> i128,
    #[cfg(feature = "forecasting-wasm")]
    wasm: Mutex<crate::forecasting_wasm::WasmHolt>,
    #[cfg(feature = "forecasting")]
    selection: Mutex<ForecastSelection>,
    #[cfg(all(feature = "forecasting", feature = "runtime-config"))]
    history: usize,
}

#[cfg(feature = "forecasting")]
impl Forecasting {
    pub(crate) fn new(config: &crate::config::ForecastingConfig) -> Result<Self, String> {
        use crate::forecast_observations::ForecastSettings;

        Self::with_clock(
            ForecastObservations::new(ForecastSettings {
                window: config.window,
                max_age: config.max_age,
                max_functions: config.max_functions,
                history: config.history,
                alpha: config.alpha,
            })
            .expect("validated forecast observations"),
            Arc::new(OracleForecastStore::new(config.max_age).expect("validated forecast max age")),
            || {
                let elapsed = std::time::SystemTime::UNIX_EPOCH.elapsed();
                match elapsed {
                    Ok(duration) => duration.as_nanos() as i128,
                    Err(error) => -(error.duration().as_nanos() as i128),
                }
            },
            config,
        )
    }

    fn selection(&self) -> ForecastSelection {
        *self
            .selection
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn selection_snapshot(&self) -> serde_json::Value {
        self.selection().snapshot()
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn validate_selection(
        &self,
        patch: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<ForecastSelection, Vec<String>> {
        self.selection().apply_patch(patch, self.history)
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn replace_selection(&self, selected: ForecastSelection) {
        *self
            .selection
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = selected;
    }

    pub(crate) fn window<'a>(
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
#[cfg(feature = "forecasting")]
struct ForecastWindow<'a> {
    source: &'a Forecasting,
    selected: ForecastSelection,
    local_node: &'a str,
    node: &'a str,
    start: i128,
    end: i128,
}

#[cfg(feature = "forecasting")]
impl ForecastWindow<'_> {
    fn oracle_query<'a>(
        &'a self,
        generation: &'a FunctionGeneration,
    ) -> Option<crate::forecast_oracle::OracleQuery<'a>> {
        crate::forecast_oracle::OracleQuery::new(
            self.node,
            &generation.function,
            generation.id,
            self.start,
            self.end,
        )
    }
}

#[cfg(feature = "forecasting")]
impl ForecastRead for ForecastWindow<'_> {
    #[cfg(any(offload_one_shot, test))]
    fn duration_nanos(&self) -> Option<i128> {
        self.end.checked_sub(self.start).filter(|nanos| *nanos > 0)
    }

    #[cfg(any(offload_one_shot, all(test, unix, offload_profiles)))]
    fn identity(&self) -> (&str, i128, i128) {
        (self.node, self.start, self.end)
    }

    #[cfg(any(offload_one_shot, test))]
    fn provider(&self) -> crate::config::ForecastProvider {
        self.selected.provider
    }

    #[cfg(any(offload_one_shot, test))]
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
        use crate::config::ForecastProvider;
        use crate::forecast_model::TrendModel;
        use crate::forecasting::api::{ForecastStatus, OracleStatus};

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
                    crate::forecast_model::estimate_path(
                        rates,
                        window,
                        from,
                        until,
                        |rates, steps| {
                            source
                                .wasm
                                .lock()
                                .ok()?
                                .forecast(rates, steps, selected.holt)
                        },
                    )
                },
            ));
        }
        Some(sample.estimate(start, end, evaluated_at))
    }
}

impl Forecasting {
    pub(crate) fn with_clock(
        observations: ForecastObservations,
        oracle: Arc<OracleForecastStore>,
        epoch_nanos: fn() -> i128,
        #[cfg(feature = "forecasting")] config: &crate::config::ForecastingConfig,
    ) -> Result<Self, String> {
        Ok(Self {
            observations: Mutex::new(observations),
            oracle,
            epoch_nanos,
            #[cfg(feature = "forecasting-wasm")]
            wasm: Mutex::new(crate::forecasting_wasm::WasmHolt::new()?),
            #[cfg(feature = "forecasting")]
            selection: Mutex::new(ForecastSelection::from_config(config)),
            #[cfg(all(feature = "forecasting", feature = "runtime-config"))]
            history: config.history,
        })
    }

    pub(crate) fn oracle_routes<S: Clone + Send + Sync + 'static>(&self) -> axum::Router<S> {
        crate::forecast_oracle_http::routes(Arc::clone(&self.oracle))
    }

    #[cfg(test)]
    pub(crate) fn oracle(&self) -> &Arc<OracleForecastStore> {
        &self.oracle
    }

    pub(crate) fn now(&self) -> i128 {
        (self.epoch_nanos)()
    }

    pub(crate) fn reconcile(&self, generations: &[FunctionGeneration], now: i128) {
        self.observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .reconcile(generations, &[], now);
    }

    pub(crate) fn record(&self, name: &str, generation: u64) {
        let now = self.now();
        self.observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .record(name, generation, now, now);
    }

    pub(crate) fn sample(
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

#[cfg(all(test, feature = "forecasting", feature = "runtime-config"))]
#[path = "../../../tests/support/forecasting_service.rs"]
mod tests;
