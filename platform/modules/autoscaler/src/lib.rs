//! Autoscaler contracts, metrics sampling and replica decisions.
#[path = "../api/mod.rs"]
pub mod api;
#[cfg(feature = "server")]
pub mod scaling_decision;
#[cfg(feature = "server")]
pub mod scaling_observation;
#[cfg(feature = "server")]
pub mod worker;
