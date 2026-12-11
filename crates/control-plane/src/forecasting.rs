//! Forecasting service and the Holt update shared with concurrency control.

#[path = "modules/forecasting/api.rs"]
pub(crate) mod holt;

#[path = "forecasting_service.rs"]
mod service;

#[cfg(any(offload_one_shot, all(test, feature = "forecasting")))]
pub(crate) use service::ForecastWindow;
pub(crate) use service::Forecasting;
