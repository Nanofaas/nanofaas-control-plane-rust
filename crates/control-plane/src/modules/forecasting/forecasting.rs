//! Forecasting service and the Holt update shared with concurrency control.

#[path = "api.rs"]
pub(crate) mod api;

#[cfg(feature = "forecasting")]
#[path = "forecast_selection.rs"]
mod selection;

#[path = "forecasting_service.rs"]
mod service;

pub(crate) use service::Forecasting;
