//! Transaction boundary for arrival observations, source selection and Oracle
//! query snapshots. The control-plane lifecycle supplies registered generations
//! and schedules refreshes without holding a registry lock across this owner.

use std::sync::{Arc, Mutex};

use crate::forecast_observations::{ForecastModel, ForecastObservations, ForecastSample};
use crate::forecast_oracle::OracleForecastStore;
#[cfg(feature = "forecasting")]
use crate::forecast_selection::ForecastSelection;
use crate::generation::FunctionGeneration;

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

    #[allow(dead_code, reason = "The offload module is not wired yet")]
    pub(crate) fn forecast(
        &self,
        local_node: &str,
        node: &str,
        generation: &FunctionGeneration,
        start: i128,
        end: i128,
    ) -> Option<crate::forecast_observations::ForecastEstimate> {
        self.window(local_node, node, start, end)
            .forecast(generation)
    }

    pub(crate) fn window<'a>(
        &'a self,
        local_node: &'a str,
        node: &'a str,
        start: i128,
        end: i128,
    ) -> ForecastWindow<'a> {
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
pub(crate) struct ForecastWindow<'a> {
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

    #[cfg(any(feature = "offload-runtime-preview", test))]
    pub(crate) fn duration_nanos(&self) -> Option<i128> {
        self.end.checked_sub(self.start).filter(|nanos| *nanos > 0)
    }

    #[cfg(any(
        feature = "offload-runtime-preview",
        all(test, unix, feature = "offload-profile-api")
    ))]
    pub(crate) fn identity(&self) -> (&str, i128, i128) {
        (self.node, self.start, self.end)
    }

    #[cfg(any(feature = "offload-runtime-preview", test))]
    pub(crate) fn provider(&self) -> crate::config::ForecastProvider {
        self.selected.provider
    }

    #[cfg(any(feature = "offload-runtime-preview", test))]
    pub(crate) fn oracle_segments(
        &self,
        generation: &FunctionGeneration,
        visit: impl FnMut(f64, i128),
    ) -> Option<Result<(u64, i128), crate::forecast_oracle::OracleSnapshot>> {
        let query = self.oracle_query(generation)?;
        Some(
            self.source
                .oracle
                .visit_segments(&query, self.source.now(), visit),
        )
    }

    pub(crate) fn forecast(
        &self,
        generation: &FunctionGeneration,
    ) -> Option<crate::forecast_observations::ForecastEstimate> {
        use crate::config::ForecastProvider;
        use crate::forecast_model::TrendModel;
        use crate::forecast_observations::{ForecastEstimate, ForecastStatus};
        use crate::forecast_oracle::OracleStatus;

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
mod tests {
    use super::*;
    use crate::config::ForecastingConfig;
    use crate::forecast_observations::ForecastSettings;
    use crate::forecast_oracle::{OracleEntry, OracleTrace};
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn switching_between_oracle_and_native_sources_retains_observed_arrivals() {
        let config = ForecastingConfig {
            enabled: true,
            node_id: "edge".into(),
            window: Duration::from_secs(10),
            max_age: Duration::from_secs(30),
            ..ForecastingConfig::default()
        };
        let observed_start = 10_000_000_000;
        let observed_end = 20_000_000_000;
        let forecast_end = 30_000_000_000;
        let oracle = Arc::new(OracleForecastStore::new(config.max_age).unwrap());
        let forecast = Forecasting::with_clock(
            ForecastObservations::new(ForecastSettings {
                window: config.window,
                max_age: config.max_age,
                max_functions: config.max_functions,
                history: config.history,
                alpha: config.alpha,
            })
            .unwrap(),
            Arc::clone(&oracle),
            || 20_000_000_000,
            &config,
        )
        .unwrap();
        let generation = FunctionGeneration::new("f", 1).unwrap();
        forecast.reconcile(std::slice::from_ref(&generation), observed_start);
        forecast
            .observations
            .lock()
            .unwrap()
            .record("f", 1, observed_start, observed_start);
        oracle
            .replace(
                0,
                OracleTrace {
                    schema_version: 1,
                    node_id: "edge".into(),
                    revision: 1,
                    provider: "oracle".into(),
                    produced_at: observed_end,
                    entries: vec![OracleEntry {
                        function: "f".into(),
                        generation: 1,
                        start: observed_end,
                        end: forecast_end,
                        rate: 9.0,
                        unit: "requests/s".into(),
                    }],
                },
            )
            .unwrap();
        let query = || {
            forecast
                .forecast("edge", "edge", &generation, observed_end, forecast_end)
                .unwrap()
        };
        let switch = |provider| {
            let patch = json!({"provider":provider});
            let next = forecast
                .validate_selection(patch.as_object().unwrap())
                .unwrap();
            forecast.replace_selection(next);
        };

        let saved = forecast.window("edge", "edge", observed_end, forecast_end);
        let earlier = query();
        assert_eq!(earlier.rate, Some(0.1));
        switch("oracle");
        assert_eq!(query().rate, Some(9.0));
        assert_eq!(saved.forecast(&generation).unwrap().rate, Some(0.1));
        switch("ewma");
        assert_eq!(query().rate, Some(0.1));
        assert_eq!(earlier.rate, Some(0.1));
        #[cfg(feature = "forecasting-wasm")]
        {
            switch("holt_wasm");
            assert_eq!(query().rate, Some(0.1));
        }
    }
}
