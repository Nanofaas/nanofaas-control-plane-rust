//! Contracts shared by the execution runtime, scheduler and queue modules.
pub mod forwarding;
pub mod generation;
pub mod java_number;
pub mod java_text;
pub mod log_events;
#[path = "../../../metrics/api/mod.rs"]
pub mod metrics;
pub mod persistence;
#[path = "../../../metrics/api/recording.rs"]
pub mod recording;
pub mod scheduling;
pub mod timer;

/// Catalog key retained even when the containerd provider is not installed.
pub const CONTAINERD_TEMPLATE_UPDATE: &str = "containerdTemplateUpdate";
pub const CONTAINERD_ATTEMPT_RECORD_KEY: &str = "containerdAttemptRecord";

#[path = "contracts.rs"]
pub mod api;
