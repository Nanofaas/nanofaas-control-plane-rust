//! Adapter for direct Cargo feature builds.
#[path = "../api/mod.rs"]
pub mod api;
#[path = "forecast_model.rs"]
pub mod forecast_model;
#[path = "forecast_observations.rs"]
pub mod forecast_observations;
#[path = "forecast_oracle.rs"]
pub mod forecast_oracle;

#[allow(
    dead_code,
    reason = "Direct feature builds use the subset of service methods selected by the host"
)]
#[path = "forecasting.rs"]
pub mod server;
