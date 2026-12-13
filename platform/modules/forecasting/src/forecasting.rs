//! Forecasting service and its Oracle trace surface.

#[path = "api.rs"]
pub mod api;

#[path = "forecast_oracle_http.rs"]
mod oracle_http;

#[path = "forecast_selection.rs"]
mod selection;

#[path = "forecasting_service.rs"]
mod service;

pub use service::Forecasting;
#[cfg(feature = "forecasting-wasm")]
pub use service::WasmForecast;
