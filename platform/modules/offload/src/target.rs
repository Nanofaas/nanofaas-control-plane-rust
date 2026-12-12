use super::api::TargetPolicy;
use nanofaas_core_api::java_text::{java_is_blank, java_is_whitespace};
use url::Url;

/// Do not forward a second time. An explicit opt-out overrides the global policy.
pub fn resolve(policy: TargetPolicy<'_>) -> Option<(Url, String)> {
    if !policy.enabled || policy.already_forwarded || policy.function_enabled == Some(false) {
        return None;
    }
    let target = policy
        .function_target
        .filter(|value| !java_is_blank(value))
        .or(policy.fallback_target)?
        .trim_matches(java_is_whitespace)
        .trim_end_matches('/');
    let endpoint = Url::parse(target).ok()?;
    (matches!(endpoint.scheme(), "http" | "https") && endpoint.host().is_some())
        .then(|| (endpoint, target.to_owned()))
}
