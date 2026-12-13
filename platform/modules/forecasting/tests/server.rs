#![cfg(feature = "server")]
use nanofaas_forecasting::{
    api::HoltWeights,
    forecast_model::{TrendModel, estimate},
};

#[test]
fn holt_update_matches_shared_vector() {
    let weights = HoltWeights {
        level: 0.5,
        trend: 0.25,
        damping: 0.5,
    };
    assert_eq!(weights.update(10.0, 2.0, 15.0), (13.0, 1.5));
}

#[test]
fn holt_projects_the_next_window() {
    let model = TrendModel::Holt(HoltWeights {
        level: 1.0,
        trend: 1.0,
        damping: 1.0,
    });
    assert_eq!(estimate(&[1., 2., 3., 4.], model, 10, 0, 10), Some(5.));
}

#[test]
fn server_owns_observations_and_the_frozen_selection() {
    use nanofaas_core_api::scheduling::FunctionGeneration;
    use nanofaas_forecasting::{
        api::ForecastStatus,
        forecast_observations::{ForecastObservations, ForecastSettings},
        forecast_oracle::OracleForecastStore,
        server::{
            Forecasting,
            api::{ForecastProvider, ForecastRead, ForecastSelection},
        },
    };
    use std::{
        sync::{
            Arc,
            atomic::{AtomicI64, Ordering},
        },
        time::Duration,
    };

    const SECOND: i128 = 1_000_000_000;
    static NOW: AtomicI64 = AtomicI64::new(0);
    let settings = ForecastSettings {
        window: Duration::from_secs(1),
        max_age: Duration::from_secs(10),
        max_functions: 2,
        history: 16,
        alpha: 0.5,
    };
    let generation = FunctionGeneration::new("function", 1).unwrap();
    let service = Forecasting::with_clock(
        ForecastObservations::new(settings).unwrap(),
        Arc::new(OracleForecastStore::new(settings.max_age).unwrap()),
        || i128::from(NOW.load(Ordering::Relaxed)),
        ForecastSelection::new(
            ForecastProvider::Ewma,
            HoltWeights {
                level: 1.0,
                trend: 1.0,
                damping: 1.0,
            },
            1,
        ),
        #[cfg(feature = "runtime-config")]
        settings.history,
        #[cfg(feature = "forecasting-wasm")]
        Box::new(|_, _, _| None),
    );
    service.reconcile(std::slice::from_ref(&generation), 0);
    service.record("function", 1);
    NOW.store(SECOND as i64, Ordering::Relaxed);
    let window = service.window("edge", "edge", SECOND, 2 * SECOND);
    assert_eq!(window.provider(), ForecastProvider::Ewma);
    let forecast = window.forecast(&generation).unwrap();
    assert_eq!(forecast.status, ForecastStatus::Available);
    assert_eq!(forecast.rate, Some(1.0));

    #[cfg(feature = "runtime-config")]
    {
        let patch = serde_json::json!({"provider":"oracle","ariOrder":3});
        let selected = service
            .validate_selection(patch.as_object().unwrap(), serde_json::Value::as_i64)
            .unwrap();
        service.replace_selection(selected);

        assert_eq!(window.provider(), ForecastProvider::Ewma);
        assert_eq!(window.forecast(&generation).unwrap().rate, Some(1.0));
        let current = service.window("edge", "edge", SECOND, 2 * SECOND);
        assert_eq!(current.provider(), ForecastProvider::Oracle);
        assert_eq!(
            current.forecast(&generation).unwrap().status,
            ForecastStatus::Missing
        );
    }
}

#[path = "support/forecast_oracle_http.rs"]
mod trace_http;
