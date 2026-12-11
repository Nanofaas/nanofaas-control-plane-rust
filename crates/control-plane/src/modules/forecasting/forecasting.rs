//! Forecasting service and the Holt update shared with concurrency control.

#[path = "api.rs"]
pub(crate) mod holt;

#[path = "forecasting_service.rs"]
mod service;

pub(crate) use service::Forecasting;
