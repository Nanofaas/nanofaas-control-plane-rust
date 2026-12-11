//! HTTP forwarding and response decoding shared by offload paths.
//!
//! An ordinary forward reuses the owned HTTP pool and the shared cloud response
//! decoder, but carries no one-shot epoch fence. It is only generation-checked
//! at send time and never relays an incoming `X-NanoFaaS-Offload-Hop`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use axum::http::HeaderMap;
use serde_json::value::RawValue;

use crate::invocation::{OffloadMetadata, TerminalAnswer, TerminalState};
use nanofaas_protocol::{ErrorInfo, OutputValue};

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

// A hop without assignment metadata belongs to the ordinary offload path.
// Native invocations carry exactly one value for each field.
pub(crate) fn inbound_hop(headers: &HeaderMap) -> Result<InboundHop<'_>, ()> {
    let count = headers
        .keys()
        .filter(|name| name.as_str().starts_with("x-nanofaas-offload-"))
        .count();
    match count {
        0 => return Ok(InboundHop::Original),
        1 if headers.contains_key("x-nanofaas-offload-hop") => return Ok(InboundHop::Legacy),
        5 => {}
        _ => return Err(()),
    }
    let single = |name| {
        let values = headers.get_all(name);
        let mut values = values.iter();
        let value = values.next().ok_or(())?;
        if values.next().is_some() {
            return Err(());
        }
        std::str::from_utf8(value.as_bytes()).map_err(|_| ())
    };
    if single("x-nanofaas-offload-hop")? != "1" || single("x-nanofaas-offload-version")? != "1" {
        return Err(());
    }
    let sender = single("x-nanofaas-offload-origin")?;
    let (node, incarnation) = sender.rsplit_once('@').ok_or(())?;
    let epoch_header = single("x-nanofaas-offload-epoch")?;
    let assignment = single("x-nanofaas-offload-assignment")?;
    if node.is_empty()
        || incarnation.is_empty()
        || sender.encode_utf16().count() > 513
        || epoch_header.len() > 19
        || !epoch_header.bytes().all(|byte| byte.is_ascii_digit())
        || crate::java_text::java_is_blank(assignment)
        || assignment.encode_utf16().count() > 256
    {
        return Err(());
    }
    let epoch = epoch_header.parse().map_err(|_| ())?;
    Ok(InboundHop::Native {
        node,
        incarnation,
        epoch,
        assignment,
    })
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
    pub(crate) trigger: crate::offload_api::OffloadTrigger,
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
            trigger: crate::offload_api::OffloadTrigger::Eager,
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

fn function_decided(headers: &HeaderMap) -> bool {
    headers
        .get("x-nanofaas-function-status")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// A native refusal is a gateway error, even though its status can match a
/// function runtime's execution envelope. Keep only the bounded wire body and
/// the Retry-After value; the destination comes from the chosen forward.
pub(crate) fn native_admission_refusal(
    status: u16,
    headers: &HeaderMap,
    body: &[u8],
    target: &str,
) -> Option<TerminalAnswer> {
    if status != 429 || function_decided(headers) {
        return None;
    }
    #[derive(serde::Deserialize)]
    struct NativeRefusalBody<'a> {
        #[serde(borrow)]
        error: Cow<'a, str>,
        #[serde(borrow)]
        message: &'a RawValue,
    }

    let text = std::str::from_utf8(body).ok()?;
    let refusal: NativeRefusalBody<'_> = serde_json::from_str(text).ok()?;
    if refusal.error != "ONE_SHOT_ADMISSION_REJECTED" || !refusal.message.get().starts_with('"') {
        return None;
    }
    let mut answer = TerminalAnswer::error(
        "OFFLOAD_FAILED",
        format!("remote {target} returned 429: {text}"),
        Some(429),
    );
    if let Some(hint) = headers
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
    {
        answer.headers = Some(BTreeMap::from([(
            "retry-after".to_owned(),
            hint.to_owned(),
        )]));
    }
    answer.offload_metadata = Some(OffloadMetadata::AdmissionRefusal(Arc::from(target)));
    Some(answer)
}

pub(crate) fn cloud_response(
    status: u16,
    headers: &HeaderMap,
    body: &[u8],
    _expected_node: Option<&str>,
) -> crate::invocation::TerminalAnswer {
    let marked = function_decided(headers);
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
        failure.offload_metadata = Some(OffloadMetadata::GatewayFailure);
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
            #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
            offload_metadata: None,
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
    let execution_node = crate::invocation::EXECUTION_NODE_HEADER;
    result_headers.retain(|name, _| {
        !name.eq_ignore_ascii_case("x-nanofaas-terminal-execution-id")
            && !name.eq_ignore_ascii_case(execution_node)
    });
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
    #[cfg(any(
        offload_one_shot,
        all(test, unix, feature = "forecasting", offload_profiles)
    ))]
    if let Some(expected) = _expected_node {
        let mut claims = headers.get_all(execution_node).into_iter();
        if claims
            .next()
            .is_some_and(|node| node.as_bytes() == expected.as_bytes())
            && claims.next().is_none()
        {
            result.attribute_execution_node(expected);
        }
    }
    result
}

#[test]
#[cfg(all(
    test,
    any(offload_one_shot, all(unix, feature = "forecasting", offload_profiles))
))]
fn planned_node_attribution_requires_one_matching_transport_header() {
    use crate::invocation::EXECUTION_NODE_HEADER;
    use axum::http::HeaderValue;

    let body = br#"{"executionId":"remote","status":"success","output":7,"headers":{"X-NanoFaaS-Execution-Node":"application-value"}}"#;
    for (expected, claims, attributed) in [
        (Some("seller"), &[][..], None),
        (Some("seller"), &["seller"][..], Some("seller")),
        (Some("seller"), &["other"][..], None),
        (Some("seller"), &["seller", "seller"][..], None),
        (Some("seller"), &["seller", "other"][..], None),
        (None, &["seller"][..], None),
        (Some("cloud"), &["cloud"][..], Some("cloud")),
    ] {
        let mut headers = HeaderMap::new();
        for claim in claims {
            headers.append(EXECUTION_NODE_HEADER, HeaderValue::from_static(claim));
        }
        let answer = cloud_response(200, &headers, body, expected);
        assert_eq!(answer.execution_node(), attributed);
        assert!(
            !answer
                .headers
                .unwrap()
                .keys()
                .any(|name| name.eq_ignore_ascii_case(EXECUTION_NODE_HEADER))
        );
    }

    let mut headers = HeaderMap::new();
    let error = br#"{"executionId":"remote","status":"error","error":{"code":"HANDLER_ERROR","message":"failed"}}"#;
    for (status, claim) in [(502, Some("seller")), (502, None), (429, None), (503, None)] {
        headers.clear();
        if let Some(claim) = claim {
            headers.insert(EXECUTION_NODE_HEADER, HeaderValue::from_static(claim));
        }
        let answer = cloud_response(status, &headers, error, Some("seller"));
        assert_eq!(answer.status_code, Some(i32::from(status)));
        assert_eq!(answer.execution_node(), claim);
    }
    headers.insert(EXECUTION_NODE_HEADER, HeaderValue::from_static("seller"));
    assert!(
        cloud_response(500, &headers, b"", Some("seller"))
            .execution_node()
            .is_none()
    );
}

#[cfg(all(test, feature = "ordinary-offload-preview", feature = "sync-queue"))]
mod tests {
    use super::*;
    use crate::config::OrdinaryOffloadConfig;
    use nanofaas_protocol::OffloadPolicy;

    #[test]
    fn legacy_remote_response_decodes_without_envelope_extensions() {
        let body = br#"{"executionId":"ex-4","status":"success","output":"ok","error":null}"#;
        let answer = cloud_response(200, &HeaderMap::new(), body, None);
        assert!(matches!(answer.state, TerminalState::Success));
        assert_eq!(serde_json::to_value(answer.output).unwrap(), "ok");
        assert!(answer.error.is_none());
        assert_eq!(answer.status_code, None);
        assert_eq!(answer.encoding, None);
        assert_eq!(
            answer.headers.unwrap(),
            BTreeMap::from([("x-nanofaas-terminal-execution-id".into(), "ex-4".into())])
        );
    }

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
            ("proxy-connection", "transport"),
            ("x-nanofaas-offload-hop", "caller hop"),
            ("x-nanofaas-terminal-execution-id", "caller-id"),
            ("accept", "transport preference"),
            ("content-encoding", "gzip"),
            ("accept-encoding", "gzip, br"),
            ("expect", "100-continue"),
            ("upgrade", "websocket"),
            ("trailer", "x-size"),
            ("te", "trailers"),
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
    fn remote_terminal_identity_comes_only_from_the_envelope() {
        for (execution_id, expected) in [
            (Some("remote-owned"), Some("remote-owned")),
            (None, None),
            (Some(""), None),
            (Some("invalid id"), None),
        ] {
            let mut envelope = serde_json::json!({
                "status": "success",
                "statusCode": 201,
                "output": {"ok": true},
                "headers": {
                    "Location": "/x",
                    "X-NanoFaaS-Terminal-Execution-Id": "payload-claimed"
                }
            });
            if let Some(id) = execution_id {
                envelope["executionId"] = serde_json::json!(id);
            }
            let answer = cloud_response(
                200,
                &HeaderMap::new(),
                &serde_json::to_vec(&envelope).unwrap(),
                None,
            );
            assert!(matches!(answer.state, TerminalState::Success));
            assert_eq!(answer.status_code, Some(201));
            assert_eq!(
                serde_json::to_value(answer.output).unwrap(),
                envelope["output"]
            );
            let headers = answer.headers.unwrap();
            assert_eq!(headers["Location"], "/x");
            assert!(!headers.contains_key("X-NanoFaaS-Terminal-Execution-Id"));
            assert_eq!(
                headers
                    .get("x-nanofaas-terminal-execution-id")
                    .map(String::as_str),
                expected
            );
        }
    }

    #[test]
    fn marked_peer_response_keeps_function_status_and_empty_success_is_a_gateway_failure() {
        let body =
            br#"{"executionId":"peer-1","status":"success","statusCode":422,"output":"chosen"}"#;
        let mut headers = HeaderMap::new();
        let unmarked = cloud_response(422, &headers, body, None);
        assert_eq!(unmarked.status_code, Some(502));
        assert_eq!(
            unmarked.error.unwrap().code.as_deref(),
            Some("OFFLOAD_FAILED")
        );

        headers.insert(
            "x-nanofaas-function-status",
            axum::http::HeaderValue::from_static("true"),
        );
        let marked = cloud_response(422, &headers, body, None);
        assert!(matches!(marked.state, TerminalState::Success));
        assert_eq!(marked.status_code, Some(422));
        assert_eq!(serde_json::to_value(marked.output).unwrap(), "chosen");

        let empty = cloud_response(200, &HeaderMap::new(), b"", None);
        assert_eq!(empty.status_code, Some(502));
        assert_eq!(empty.error.unwrap().code.as_deref(), Some("OFFLOAD_FAILED"));
    }

    #[test]
    fn remote_429_preserves_platform_envelope_or_gateway_retry_hint() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", axum::http::HeaderValue::from_static("1"));
        let platform_body = br#"{"executionId":"remote-1","status":"error","statusCode":429,"headers":{"Retry-After":"1"},"error":{"code":"RUNTIME_HANDLER_SATURATED","message":"busy"}}"#;
        let platform = cloud_response(429, &headers, platform_body, None);
        assert_eq!(platform.status_code, Some(429));
        assert_eq!(
            platform.error.unwrap().code.as_deref(),
            Some("RUNTIME_HANDLER_SATURATED")
        );
        let platform_headers = platform.headers.unwrap();
        assert_eq!(platform_headers["Retry-After"], "1");
        assert_eq!(
            platform_headers["x-nanofaas-terminal-execution-id"],
            "remote-1"
        );

        let native_body = br#"{"error":"ONE_SHOT_ADMISSION_REJECTED","message":"inbound assignment absent or quota exhausted"}"#;
        let target = "http://peer.test:8080";
        assert!(native_admission_refusal(429, &headers, platform_body, target).is_none());
        let native = native_admission_refusal(429, &headers, native_body, target).unwrap();
        assert_eq!(native.status_code, Some(429));
        assert!(native.execution_node().is_none());
        assert!(matches!(native.offload_metadata,
            Some(OffloadMetadata::AdmissionRefusal(base)) if base.as_ref() == target));
        let error = native.error.unwrap();
        assert_eq!(error.code.as_deref(), Some("OFFLOAD_FAILED"));
        assert_eq!(
            error.message.unwrap(),
            format!(
                "remote {target} returned 429: {}",
                std::str::from_utf8(native_body).unwrap()
            )
        );
        assert_eq!(
            native.headers.unwrap(),
            BTreeMap::from([("retry-after".to_owned(), "1".to_owned())])
        );
        headers.insert(
            "x-nanofaas-function-status",
            axum::http::HeaderValue::from_static("true"),
        );
        assert!(native_admission_refusal(429, &headers, native_body, target).is_none());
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
