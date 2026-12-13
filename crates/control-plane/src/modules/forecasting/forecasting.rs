//! Translate control-plane settings and supply the optional Holt guest.
use crate::config::ForecastingConfig;
use crate::forecast_observations::{ForecastObservations, ForecastSettings};
use crate::forecast_oracle::OracleForecastStore;
use crate::forecasting_module::server as forecast_service;
use std::ops::Deref;
use std::sync::Arc;

pub(crate) use forecast_service::api;

pub(crate) struct Forecasting {
    service: forecast_service::Forecasting,
    #[cfg(all(test, feature = "runtime-config", feature = "forecasting-wasm"))]
    wasm: Arc<std::sync::Mutex<crate::forecasting_wasm::WasmHolt>>,
}

impl Forecasting {
    pub(crate) fn new(config: &ForecastingConfig) -> Result<Self, String> {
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
            || match std::time::SystemTime::UNIX_EPOCH.elapsed() {
                Ok(duration) => duration.as_nanos() as i128,
                Err(error) => -(error.duration().as_nanos() as i128),
            },
            config,
        )
    }

    pub(crate) fn with_clock(
        observations: ForecastObservations,
        oracle: Arc<OracleForecastStore>,
        epoch_nanos: fn() -> i128,
        config: &ForecastingConfig,
    ) -> Result<Self, String> {
        let selection = forecast_service::api::ForecastSelection::new(
            config.provider,
            forecast_service::api::HoltWeights {
                level: config.holt_level,
                trend: config.holt_trend,
                damping: config.holt_damping,
            },
            config.ari_order,
        );
        #[cfg(feature = "forecasting-wasm")]
        let wasm = std::sync::Mutex::new(crate::forecasting_wasm::WasmHolt::new()?);
        #[cfg(all(test, feature = "runtime-config", feature = "forecasting-wasm"))]
        let (wasm, test_guest) = {
            let wasm = Arc::new(wasm);
            (Arc::clone(&wasm), wasm)
        };
        #[cfg(feature = "forecasting-wasm")]
        let wasm_forecast: forecast_service::WasmForecast =
            Box::new(move |rates, steps, weights| {
                wasm.lock().ok()?.forecast(rates, steps, weights)
            });
        let service = forecast_service::Forecasting::with_clock(
            observations,
            oracle,
            epoch_nanos,
            selection,
            #[cfg(feature = "runtime-config")]
            config.history,
            #[cfg(feature = "forecasting-wasm")]
            wasm_forecast,
        );
        Ok(Self {
            service,
            #[cfg(all(test, feature = "runtime-config", feature = "forecasting-wasm"))]
            wasm: test_guest,
        })
    }

    pub(crate) fn oracle_routes<S: Clone + Send + Sync + 'static>(&self) -> axum::Router<S> {
        self.service
            .oracle_routes(|value| crate::spring_number::spring_long(value).ok().flatten())
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn validate_selection(
        &self,
        patch: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<forecast_service::api::ForecastSelection, Vec<String>> {
        self.service
            .validate_selection(patch, crate::spring_number::positive_json_integer)
    }
}

impl Deref for Forecasting {
    type Target = forecast_service::Forecasting;

    fn deref(&self) -> &Self::Target {
        &self.service
    }
}

#[cfg(all(test, feature = "runtime-config"))]
#[path = "../../../../../platform/modules/forecasting/tests/support/forecasting_service.rs"]
mod tests;

#[cfg(test)]
#[tokio::test]
async fn oracle_trace_is_absent_when_forecasting_is_disabled() {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;

    let state = crate::AppState::new(crate::Config {
        experimental_in_memory: true,
        ..crate::Config::default()
    })
    .await
    .unwrap();
    let router = crate::router(state);
    for method in ["GET", "PUT"] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri("/v1/admin/forecasting/trace")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}
