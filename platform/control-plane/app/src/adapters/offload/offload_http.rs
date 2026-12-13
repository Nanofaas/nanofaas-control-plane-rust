//! Bind the offload wire boundary to the control-plane request and result types.

use axum::http::{HeaderMap, HeaderName, HeaderValue};

use crate::invocation::{OffloadMetadata, TerminalAnswer, TerminalState};
use crate::offload_module::offload_http as wire;

pub(crate) fn visit_application_headers(
    caller: &HeaderMap,
    sink: &mut dyn FnMut(&HeaderName, &HeaderValue),
) {
    for (name, value) in crate::invocation::application_request_headers(caller) {
        sink(name, value);
    }
}

#[cfg(feature = "ordinary-offload-preview")]
impl<'a> From<&'a crate::config::OrdinaryOffloadConfig>
    for crate::offload_module::forwarding::OrdinarySettings<'a>
{
    fn from(config: &'a crate::config::OrdinaryOffloadConfig) -> Self {
        Self {
            enabled: config.enabled,
            pressure_enabled: config.pressure_enabled,
            target_url: config.target_url.as_deref(),
        }
    }
}

fn terminal_answer(response: wire::ForwardResponse) -> TerminalAnswer {
    TerminalAnswer {
        state: match response.state {
            wire::ForwardState::Success => TerminalState::Success,
            wire::ForwardState::Error => TerminalState::Error,
        },
        output: response.output,
        error: response.error,
        status_code: response.status_code,
        headers: response.headers,
        encoding: response.encoding,
        cold_start: false,
        init_duration_ms: None,
        offload_metadata: response.offload_metadata.map(|metadata| match metadata {
            wire::OffloadMetadata::ExecutionNode(node) => OffloadMetadata::ExecutionNode(node),
            wire::OffloadMetadata::AdmissionRefusal(target) => {
                OffloadMetadata::AdmissionRefusal(target)
            }
            wire::OffloadMetadata::GatewayFailure => OffloadMetadata::GatewayFailure,
        }),
        retry_hint: None,
    }
}

pub(crate) fn native_admission_refusal(
    status: u16,
    headers: &HeaderMap,
    body: &[u8],
    target: &str,
) -> Option<TerminalAnswer> {
    wire::native_admission_refusal(status, headers, body, target).map(terminal_answer)
}

pub(crate) fn cloud_response(
    status: u16,
    headers: &HeaderMap,
    body: &[u8],
    expected_node: Option<&str>,
) -> TerminalAnswer {
    terminal_answer(wire::cloud_response(status, headers, body, expected_node))
}

#[cfg(test)]
mod tests {
    use super::*;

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
        wire::copy_forwarded_caller_headers(&caller, &mut forwarded, visit_application_headers);
        assert_eq!(forwarded.len(), 3);
        assert_eq!(forwarded["x-test"].as_bytes(), b"caf\xe9");
        assert_eq!(forwarded["traceparent"], "parent");
        assert_eq!(forwarded["x-nanofaas-offload-hop"], "1");
    }

    #[test]
    fn gateway_response_keeps_retry_after_without_a_managed_retry_hint() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("2"));
        let busy = cloud_response(503, &headers, b"", None);
        assert_eq!(busy.status_code, Some(503));
        assert_eq!(busy.headers.unwrap()["retry-after"], "2");
        assert!(busy.retry_hint.is_none());
    }
}
