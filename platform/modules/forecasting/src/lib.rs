#[path = "../api/mod.rs"]
pub mod api;
#[cfg(feature = "cli")]
#[path = "../cli/mod.rs"]
pub mod cli;
#[cfg(feature = "server")]
pub mod forecast_model;
#[cfg(feature = "server")]
pub mod forecast_observations;
#[cfg(feature = "server")]
pub mod forecast_oracle;

#[cfg(feature = "server")]
#[path = "forecasting.rs"]
pub mod server;
