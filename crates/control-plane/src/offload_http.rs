//! HTTP forwarding and response decoding shared by offload paths.
//!
//! An ordinary forward reuses the owned HTTP pool and the shared cloud response
//! decoder, but carries no one-shot epoch fence. It is only generation-checked
//! at send time and never relays an incoming `X-NanoFaaS-Offload-Hop`.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::http::HeaderMap;
use serde_json::value::RawValue;

use crate::invocation::{TerminalAnswer, TerminalState};
use nanofaas_protocol::{ErrorInfo, OutputValue};

/// The ordinary hop target. It deliberately has no `RouteFence`: the caller
/// reuses only the generation check that the one-shot fence performs.
#[cfg(feature = "ordinary-offload-preview")]
#[derive(Debug, Clone)]
pub struct OrdinaryCloudForward {
    pub(crate) endpoint: String,
    /// The canonical target used in the origin's fresh response.
    pub(crate) target: String,
    pub(crate) headers: HeaderMap,
}

/// A validated ordinary target. `target` preserves the configured base after trimming,
/// not the normalized URL used for the request path.
#[cfg(feature = "ordinary-offload-preview")]
#[derive(Debug, Clone)]
pub(crate) struct OrdinaryTarget {
    pub(crate) endpoint: url::Url,
    pub(crate) target: String,
}

#[cfg(feature = "ordinary-offload-preview")]
impl OrdinaryCloudForward {
    pub(crate) fn new(target: OrdinaryTarget, name: &str, caller: &HeaderMap) -> Self {
        let mut endpoint = target.endpoint;
        endpoint
            .path_segments_mut()
            .expect("HTTP target has path segments")
            .pop_if_empty()
            .extend(["v1", "functions", &format!("{name}:invoke")]);
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-nanofaas-offload-hop",
            axum::http::HeaderValue::from_static("1"),
        );
        copy_forwarded_caller_headers(caller, &mut headers);
        Self {
            endpoint: endpoint.into(),
            target: target.target,
            headers,
        }
    }
}

/// Copies the first eligible value with its original HTTP bytes.
/// Each forwarding path sets its own internal headers before this copy.
pub(crate) fn copy_forwarded_caller_headers(caller: &HeaderMap, headers: &mut HeaderMap) {
    for header in ["traceparent", "tracestate"] {
        if let Some(value) = caller.get(header) {
            headers.insert(header, value.clone());
        }
    }
    for (header, value) in crate::invocation::application_request_headers(caller) {
        if header.as_str().starts_with("proxy-")
            || matches!(
                header.as_str(),
                "x-nanofaas-terminal-execution-id"
                    | "content-type"
                    | "content-encoding"
                    | "accept"
                    | "accept-encoding"
                    | "expect"
                    | "user-agent"
                    | "te"
                    | "trailer"
                    | "upgrade"
            )
        {
            continue;
        }
        headers.entry(header.clone()).or_insert(value.clone());
    }
}

/// A valid ordinary target from the immutable global settings and the function
/// policy. A nonblank function target wins over the configured global default.
/// The master `enabled` gate, an explicit `enabled: false`, or any existing
/// offload hop disqualifies forwarding.
#[cfg(feature = "ordinary-offload-preview")]
fn ordinary_target(
    settings: &crate::config::OrdinaryOffloadConfig,
    policy: Option<&nanofaas_protocol::OffloadPolicy>,
    headers: &HeaderMap,
) -> Option<OrdinaryTarget> {
    if !settings.enabled || headers.contains_key("x-nanofaas-offload-hop") {
        return None;
    }
    if policy.is_some_and(|policy| policy.enabled == Some(false)) {
        return None;
    }
    let target = policy
        .and_then(|policy| policy.target_url.as_deref())
        .filter(|value| !crate::java_text::java_is_blank(value))
        .or(settings.target_url.as_deref())
        .map(|value| {
            value
                .trim_matches(crate::java_text::java_is_whitespace)
                .trim_end_matches('/')
        })?;
    let endpoint = url::Url::parse(target).ok()?;
    (matches!(endpoint.scheme(), "http" | "https") && endpoint.host().is_some()).then(|| {
        OrdinaryTarget {
            endpoint,
            target: target.to_owned(),
        }
    })
}

/// Select the ordinary eager target from the same policy as the dispatch
/// snapshot. `ALWAYS` keeps its verified direct-forward behavior; the global
/// master and fallback target apply, but `pressure_enabled` does not.
#[cfg(feature = "ordinary-offload-preview")]
pub(crate) fn eager_target(
    settings: &crate::config::OrdinaryOffloadConfig,
    policy: Option<&nanofaas_protocol::OffloadPolicy>,
    headers: &HeaderMap,
) -> Option<OrdinaryTarget> {
    let policy = policy?;
    if !policy
        .mode
        .as_deref()
        .is_some_and(|mode| mode.eq_ignore_ascii_case("ALWAYS"))
    {
        return None;
    }
    ordinary_target(settings, Some(policy), headers)
}

/// Select the ordinary target used only after a fresh sync-gateway refusal for
/// `DEPTH` or `EST_WAIT`. The mode is not consulted: pressure forwarding is a
/// property of the ordinary gateway policy, not of the eager `ALWAYS` mode. A
/// function policy is optional, so the global target can apply on its own.
#[cfg(all(feature = "ordinary-offload-preview", feature = "sync-queue"))]
pub(crate) fn pressure_target(
    settings: &crate::config::OrdinaryOffloadConfig,
    policy: Option<&nanofaas_protocol::OffloadPolicy>,
    headers: &HeaderMap,
) -> Option<OrdinaryTarget> {
    if !settings.pressure_enabled {
        return None;
    }
    ordinary_target(settings, policy, headers)
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RemoteEnvelope {
    execution_id: Option<String>,
    status: Option<String>,
    output: Option<Box<RawValue>>,
    error: Option<RemoteError>,
    status_code: Option<i32>,
    headers: Option<BTreeMap<String, String>>,
    encoding: Option<String>,
}

#[derive(serde::Deserialize)]
struct RemoteError {
    code: Option<String>,
    message: Option<String>,
}

pub(crate) fn cloud_response(
    status: u16,
    headers: &HeaderMap,
    body: &[u8],
) -> crate::invocation::TerminalAnswer {
    let marked = headers
        .get("x-nanofaas-function-status")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    let decided = marked || (200..300).contains(&status);
    let gateway_status = if matches!(status, 429 | 503 | 504) {
        i32::from(status)
    } else {
        502
    };
    let envelope = (decided || status != 404)
        .then(|| serde_json::from_slice::<RemoteEnvelope>(body).ok())
        .flatten();
    let Some(envelope) = envelope.filter(|envelope| {
        decided
            || (envelope.status.as_deref() == Some("error")
                && envelope
                    .error
                    .as_ref()
                    .and_then(|error| error.code.as_deref())
                    .is_some_and(|code| !crate::java_text::java_is_blank(code)))
    }) else {
        let mut failure = TerminalAnswer::error(
            "OFFLOAD_FAILED",
            format!("Cloud returned HTTP {status} without a usable result"),
            Some(if decided { 502 } else { gateway_status }),
        );
        if !decided
            && status != 404
            && let Some(hint) = headers
                .get("retry-after")
                .and_then(|value| value.to_str().ok())
        {
            failure.headers = Some(BTreeMap::from([(
                "retry-after".to_owned(),
                hint.to_owned(),
            )]));
        }
        return failure;
    };

    let mut result = match envelope.status.as_deref() {
        Some("success") => TerminalAnswer {
            state: TerminalState::Success,
            output: envelope
                .output
                .map(|output| OutputValue::Raw(Arc::from(output))),
            error: None,
            status_code: envelope.status_code,
            headers: None,
            encoding: envelope.encoding,
            cold_start: false,
            init_duration_ms: None,
            retry_hint: None,
        },
        Some("timeout") => {
            TerminalAnswer::error("REMOTE_TIMEOUT", "remote execution timed out".into(), None)
        }
        status => {
            let mut answer = TerminalAnswer::error(
                "REMOTE_ERROR",
                format!(
                    "remote execution failed with status {}",
                    status.unwrap_or("null")
                ),
                envelope.status_code,
            );
            if let Some(error) = envelope.error {
                answer.error = Some(ErrorInfo {
                    code: error.code,
                    message: error.message,
                });
            }
            answer
        }
    };
    if !decided {
        result.status_code = Some(gateway_status);
    }
    let mut result_headers = envelope.headers.unwrap_or_default();
    result_headers.retain(|name, _| !name.eq_ignore_ascii_case("x-nanofaas-terminal-execution-id"));
    if let Some(id) = envelope.execution_id
        && (1..=256).contains(&id.len())
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        result_headers.insert("x-nanofaas-terminal-execution-id".to_owned(), id);
    }
    result.headers = Some(result_headers);
    result
}

#[cfg(all(test, feature = "ordinary-offload-preview", feature = "sync-queue"))]
mod tests {
    use super::*;
    use crate::config::OrdinaryOffloadConfig;
    use nanofaas_protocol::OffloadPolicy;

    #[test]
    fn forwarding_preserves_first_values_and_excludes_transport_headers() {
        use axum::http::HeaderValue;

        let mut caller = HeaderMap::new();
        caller.append("x-test", HeaderValue::from_bytes(b"caf\xe9").unwrap());
        caller.append("x-test", HeaderValue::from_static("later"));
        for (name, value) in [
            ("traceparent", "parent"),
            ("connection", "x-skip"),
            ("x-skip", "connection option"),
            ("proxy-authorization", "transport"),
            ("x-nanofaas-offload-hop", "caller hop"),
            ("accept", "transport preference"),
        ] {
            caller.insert(name, HeaderValue::from_static(value));
        }
        let mut forwarded = HeaderMap::new();
        forwarded.insert("x-nanofaas-offload-hop", HeaderValue::from_static("1"));
        copy_forwarded_caller_headers(&caller, &mut forwarded);
        assert_eq!(forwarded.len(), 3);
        assert_eq!(forwarded["x-test"].as_bytes(), b"caf\xe9");
        assert_eq!(forwarded["traceparent"], "parent");
        assert_eq!(forwarded["x-nanofaas-offload-hop"], "1");
    }

    #[test]
    fn global_target_is_fallback_for_pressure_and_eager_policy() {
        let settings = OrdinaryOffloadConfig {
            target_url: Some("http://cloud.example:8080//".into()),
            ..OrdinaryOffloadConfig::default()
        };
        let headers = HeaderMap::new();
        let fallback = "http://cloud.example:8080";
        assert_eq!(
            pressure_target(&settings, None, &headers).unwrap().target,
            fallback
        );
        assert!(eager_target(&settings, None, &headers).is_none());

        let mut policy = OffloadPolicy {
            enabled: None,
            mode: Some("always".into()),
            target_url: Some("http://preferred.example:8080".into()),
        };
        assert_eq!(
            eager_target(&settings, Some(&policy), &headers)
                .unwrap()
                .target,
            "http://preferred.example:8080"
        );
        policy.target_url = Some("  ".into());
        assert_eq!(
            eager_target(&settings, Some(&policy), &headers)
                .unwrap()
                .target,
            fallback
        );
        policy.target_url = Some("ftp://incorrect.example".into());
        assert!(eager_target(&settings, Some(&policy), &headers).is_none());
        assert!(pressure_target(&settings, Some(&policy), &headers).is_none());
        policy.target_url = None;
        policy.enabled = Some(false);
        assert!(pressure_target(&settings, Some(&policy), &headers).is_none());
        assert!(eager_target(&settings, Some(&policy), &headers).is_none());
    }

    #[test]
    fn pressure_switch_does_not_disable_eager_but_master_switch_disables_both() {
        let mut settings = OrdinaryOffloadConfig {
            target_url: Some("http://cloud.example:8080".into()),
            pressure_enabled: false,
            ..OrdinaryOffloadConfig::default()
        };
        let policy = OffloadPolicy {
            enabled: None,
            mode: Some("ALWAYS".into()),
            target_url: None,
        };
        let headers = HeaderMap::new();
        assert!(eager_target(&settings, Some(&policy), &headers).is_some());
        assert!(pressure_target(&settings, Some(&policy), &headers).is_none());
        settings.pressure_enabled = true;
        settings.enabled = false;
        assert!(eager_target(&settings, Some(&policy), &headers).is_none());
        assert!(pressure_target(&settings, Some(&policy), &headers).is_none());
    }
}
