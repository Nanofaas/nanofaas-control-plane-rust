//! Admission triggers shared by the offload module and invocation path.

#[cfg(feature = "ordinary-offload-preview")]
use axum::http::HeaderMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OffloadTrigger {
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    Eager,
    Depth,
    #[cfg(any(
        feature = "sync-queue",
        offload_profiles,
        feature = "ordinary-offload-preview"
    ))]
    EstWait,
}

#[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
impl OffloadTrigger {
    pub(crate) const ALL: [Self; 3] = [Self::Eager, Self::Depth, Self::EstWait];

    pub(crate) fn label(self) -> &'static str {
        ["eager", "depth", "est_wait"][self as usize]
    }
}

#[cfg(any(
    offload_one_shot,
    feature = "ordinary-offload-preview",
    all(test, unix, feature = "forecasting", offload_profiles)
))]
#[derive(Clone, Copy)]
pub(crate) enum InboundHop<'a> {
    Original,
    Legacy,
    #[cfg_attr(
        not(any(
            offload_one_shot,
            all(test, unix, feature = "forecasting", offload_profiles)
        )),
        allow(
            dead_code,
            reason = "terminal-only builds validate the fields without routing on them"
        )
    )]
    Native {
        node: &'a str,
        incarnation: &'a str,
        epoch: i64,
        assignment: &'a str,
    },
}

/// The ordinary hop target. It deliberately has no `RouteFence`: the caller
/// reuses only the generation check that the one-shot fence performs.
#[cfg(feature = "ordinary-offload-preview")]
#[derive(Debug, Clone)]
pub struct OrdinaryCloudForward {
    pub(crate) endpoint: String,
    /// The canonical target used in the origin's fresh response.
    pub(crate) target: String,
    pub(crate) headers: HeaderMap,
    pub(crate) trigger: OffloadTrigger,
}

/// A validated ordinary target. `target` preserves the configured base after trimming,
/// not the normalized URL used for the request path.
#[cfg(feature = "ordinary-offload-preview")]
#[derive(Debug, Clone)]
pub(crate) struct OrdinaryTarget {
    pub(crate) endpoint: url::Url,
    pub(crate) target: String,
}
