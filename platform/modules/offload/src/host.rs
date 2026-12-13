//! Adapter for direct Cargo feature builds.
#[path = "../api/mod.rs"]
pub mod api;
#[path = "target.rs"]
pub mod target;
#[cfg(any(offload_profiles, all(test, feature = "offload")))]
use crate::service_profiles;
#[cfg(any(
    offload_one_shot,
    all(
        test,
        unix,
        feature = "offload",
        feature = "forecasting",
        offload_profiles
    )
))]
use crate::{offload_route_view, offload_router, offload_settings};

#[path = "api.rs"]
pub mod forwarding;
#[path = "offload_http.rs"]
pub mod offload_http;
#[cfg(any(
    offload_one_shot,
    all(
        test,
        unix,
        feature = "offload",
        feature = "forecasting",
        offload_profiles
    )
))]
#[path = "offload_invocation.rs"]
pub mod offload_invocation;
#[cfg(offload_profiles)]
#[path = "offload_profile_http.rs"]
pub mod offload_profile_http;
