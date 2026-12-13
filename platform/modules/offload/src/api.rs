//! Forwarding contracts for the selected offload implementation.

use axum::http::HeaderMap;
pub use nanofaas_core_api::forwarding::OffloadTrigger;

#[derive(Clone, Copy)]
pub enum InboundHop<'a> {
    Original,
    Legacy,
    #[allow(
        dead_code,
        reason = "Ordinary forwarding validates these fields without routing on them"
    )]
    Native {
        node: &'a str,
        incarnation: &'a str,
        epoch: i64,
        assignment: &'a str,
    },
}

/// The ordinary hop target. The caller needs only a generation check at send time.
#[derive(Debug, Clone)]
pub struct OrdinaryCloudForward {
    pub endpoint: String,
    /// The canonical target used in the origin's fresh response.
    pub target: String,
    pub headers: HeaderMap,
    pub trigger: OffloadTrigger,
}

/// A validated ordinary target. The target preserves the configured base after trimming.
#[derive(Debug, Clone)]
pub struct OrdinaryTarget {
    pub(super) endpoint: url::Url,
    pub target: String,
}

/// The host's immutable forwarding policy, supplied without its process configuration.
#[derive(Clone, Copy)]
pub struct OrdinarySettings<'a> {
    pub enabled: bool,
    pub pressure_enabled: bool,
    pub target_url: Option<&'a str>,
}
