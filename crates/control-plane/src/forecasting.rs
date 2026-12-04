//! Transaction boundary for arrival observations, source selection and Oracle
//! query snapshots. The control-plane lifecycle supplies registered generations
//! and schedules refreshes without holding a registry lock across this owner.

use std::sync::{Arc, Mutex};

use crate::forecast_observations::{ForecastModel, ForecastObservations, ForecastSample};
use crate::forecast_oracle::OracleForecastStore;
use crate::generation::FunctionGeneration;

pub(crate) struct Forecasting {
    observations: Mutex<ForecastObservations>,
    oracle: Arc<OracleForecastStore>,
    epoch_nanos: fn() -> i128,
}

#[cfg(feature = "forecasting")]
impl Forecasting {
    pub(crate) fn new(config: &crate::config::ForecastingConfig) -> Self {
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
        )
    }

    /// The offload module will query this owner using the node and function
    /// generation observed for the epoch.
    #[allow(dead_code, reason = "The offload module is not wired yet")]
    fn forecast(
        &self,
        selected: &crate::config::ForecastingConfig,
        node: &str,
        generation: &FunctionGeneration,
        start: i128,
        end: i128,
    ) -> Option<crate::forecast_observations::ForecastEstimate> {
        use crate::config::ForecastProvider;
        use crate::forecast_model::TrendModel;
        use crate::forecast_observations::{ForecastEstimate, ForecastStatus};
        use crate::forecast_oracle::{OracleQuery, OracleStatus};
        use crate::holt::HoltWeights;

        let now = (self.epoch_nanos)();
        let query = OracleQuery::new(node, &generation.function, generation.id, start, end)?;
        let model = match selected.provider {
            ForecastProvider::Oracle => {
                let value = self.oracle.forecast(&query, now);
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
            ForecastProvider::Holt => ForecastModel::Trend(TrendModel::Holt(HoltWeights {
                level: selected.holt_level,
                trend: selected.holt_trend,
                damping: selected.holt_damping,
            })),
            ForecastProvider::Ari => ForecastModel::Trend(TrendModel::Ari(selected.ari_order)),
        };
        if node != selected.node_id {
            return Some(ForecastEstimate {
                status: ForecastStatus::Missing,
                rate: None,
                revision: 0,
                produced_at: None,
            });
        }
        let sample = self.sample(generation, model, now);
        Some(sample.estimate(start, end, self.now()))
    }
}

impl Forecasting {
    pub(crate) fn with_clock(
        observations: ForecastObservations,
        oracle: Arc<OracleForecastStore>,
        epoch_nanos: fn() -> i128,
    ) -> Self {
        Self {
            observations: Mutex::new(observations),
            oracle,
            epoch_nanos,
        }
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
