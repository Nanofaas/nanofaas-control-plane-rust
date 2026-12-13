//! Adapter for direct Cargo feature builds.
#[path = "../api/mod.rs"]
pub mod api;
#[path = "scaling_decision.rs"]
pub mod scaling_decision;
#[path = "scaling_observation.rs"]
pub mod scaling_observation;
#[cfg(any(
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
#[path = "worker.rs"]
pub mod worker;
