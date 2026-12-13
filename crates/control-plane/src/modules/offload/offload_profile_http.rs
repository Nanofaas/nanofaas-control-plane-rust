//! Binds the offload profile routes to the host's Spring revision conversion.

use std::sync::Arc;

use axum::Router;

use crate::offload_module::offload_profile_http as profile_http;
use crate::service_profiles::ServiceProfileStore;

pub(crate) use profile_http::{conflict, document, invalid, json_revision, require_json};

fn spring_revision(value: &str) -> Option<i64> {
    crate::spring_number::spring_long(value).ok().flatten()
}

pub(crate) fn routes<S: Clone + Send + Sync + 'static>(
    store: Arc<ServiceProfileStore>,
) -> Router<S> {
    profile_http::routes(store, spring_revision)
}
