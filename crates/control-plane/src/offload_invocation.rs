//! Bridge calibrated routes to managed local and terminal cloud attempts.

use std::{collections::BTreeMap, sync::Arc};

use axum::http::{HeaderMap, HeaderValue};
use serde_json::value::RawValue;

use crate::generation::FunctionGeneration;
use crate::offload_epoch_lifecycle::{InvocationRoute, RouteView};
use crate::offload_router::Origin;
use crate::offload_settings::OneShotConfigurationStore;

pub(crate) struct OffloadIngress {
    configurations: Arc<OneShotConfigurationStore>,
    routes: RouteView,
    local_origin: Option<String>,
}

#[derive(Debug)]
pub(crate) enum RouteRefusal {
    Calibration,
    Unavailable,
}

pub(crate) enum IngressRoute {
    Local(RouteFence),
    Cloud(CloudForward),
    LocalThenCloud(CloudForward),
}

#[derive(Debug, Clone)]
pub struct CloudForward {
    pub(crate) fence: RouteFence,
    pub(crate) endpoint: String,
    pub(crate) headers: HeaderMap,
}

#[derive(Clone)]
pub struct RouteFence {
    routes: RouteView,
    revision: i64,
    phase: FencePhase,
}

#[derive(Clone)]
enum FencePhase {
    Epoch(i64),
    Idle(Arc<OneShotConfigurationStore>),
}

impl FencePhase {
    fn wire_epoch(&self) -> i64 {
        match self {
            Self::Epoch(epoch) => *epoch,
            Self::Idle(_) => 0,
        }
    }
}

impl std::fmt::Debug for RouteFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteFence")
            .field("revision", &self.revision)
            .field("epoch", &self.phase.wire_epoch())
            .finish()
    }
}

impl OffloadIngress {
    pub(crate) fn new(
        configurations: Arc<OneShotConfigurationStore>,
        routes: RouteView,
        local_origin: Option<(&str, &str)>,
    ) -> Self {
        Self {
            configurations,
            routes,
            local_origin: local_origin.map(|(node, incarnation)| format!("{node}@{incarnation}")),
        }
    }

    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn manages(&self, name: &str) -> bool {
        [self.routes.configuration(), self.configurations.snapshot()]
            .into_iter()
            .flatten()
            .any(|snapshot| snapshot.settings.functions.contains_key(name))
    }

    pub(crate) fn select(
        &self,
        name: &str,
        generation: u64,
        input: &RawValue,
        headers: &HeaderMap,
    ) -> Result<Option<IngressRoute>, RouteRefusal> {
        let Some(snapshot) = self
            .routes
            .configuration()
            .or_else(|| self.configurations.snapshot())
        else {
            return Ok(None);
        };
        let Some(function) = snapshot.settings.functions.get(name) else {
            return Ok(None);
        };
        let generation = i64::try_from(generation).map_err(|_| RouteRefusal::Calibration)?;
        if generation != function.generation
            || !function.matches_calibrated_input(input).unwrap_or(false)
        {
            return Err(RouteRefusal::Calibration);
        }
        // Native peer ingress must first be authenticated by the transport.
        if headers
            .keys()
            .any(|name| name.as_str().starts_with("x-nanofaas-offload-"))
        {
            return Err(RouteRefusal::Unavailable);
        }
        let revision = snapshot.revision;
        let selected = self.routes.select(
            name,
            generation,
            Origin::Original,
            rand::random(),
            &BTreeMap::new(),
            Some(revision),
        );
        let fence = |phase| RouteFence {
            routes: self.routes.clone(),
            revision,
            phase,
        };
        let (origin, epoch, local_first) = match selected {
            Ok(Some(InvocationRoute::Local(epoch))) => {
                return Ok(Some(IngressRoute::Local(fence(FencePhase::Epoch(epoch)))));
            }
            Ok(Some(
                route @ (InvocationRoute::Cloud(epoch) | InvocationRoute::LocalThenCloud(epoch)),
            )) => {
                let origin = self
                    .routes
                    .with_active(name, generation, revision, epoch, |plan| {
                        format!("{}@{}", plan.sender, plan.incarnation)
                    })
                    .ok_or(RouteRefusal::Unavailable)?;
                (
                    origin,
                    FencePhase::Epoch(epoch),
                    matches!(route, InvocationRoute::LocalThenCloud(_)),
                )
            }
            Ok(None) => {
                let origin = self
                    .routes
                    .with_no_plan(|| self.local_origin.clone())
                    .flatten()
                    .ok_or(RouteRefusal::Unavailable)?;
                (
                    origin,
                    FencePhase::Idle(Arc::clone(&self.configurations)),
                    false,
                )
            }
            _ => return Err(RouteRefusal::Unavailable),
        };
        let cloud = CloudForward::new(
            &snapshot.settings.cloud_uri,
            name,
            &origin,
            fence(epoch),
            headers,
        )
        .ok_or(RouteRefusal::Unavailable)?;
        Ok(Some(if local_first {
            IngressRoute::LocalThenCloud(cloud)
        } else {
            IngressRoute::Cloud(cloud)
        }))
    }
}

impl CloudForward {
    fn new(
        base: &str,
        name: &str,
        origin: &str,
        fence: RouteFence,
        caller: &HeaderMap,
    ) -> Option<Self> {
        let mut endpoint = url::Url::parse(base.trim_end_matches('/')).ok()?;
        endpoint.path_segments_mut().ok()?.pop_if_empty().extend([
            "v1",
            "functions",
            &format!("{name}:invoke"),
        ]);
        let mut headers = HeaderMap::new();
        headers.insert("x-nanofaas-offload-hop", HeaderValue::from_static("1"));
        headers.insert("x-nanofaas-offload-version", HeaderValue::from_static("1"));
        headers.insert(
            "x-nanofaas-offload-origin",
            HeaderValue::from_str(origin).ok()?,
        );
        headers.insert(
            "x-nanofaas-offload-epoch",
            HeaderValue::from_str(&fence.phase.wire_epoch().to_string()).ok()?,
        );
        headers.insert(
            "x-nanofaas-offload-assignment",
            HeaderValue::from_static("cloud"),
        );
        for name in ["traceparent", "tracestate"] {
            if let Some(value) = caller.get(name) {
                headers.insert(name, value.clone());
            }
        }
        for name in crate::invocation::filtered_caller_headers(caller).into_keys() {
            if name.starts_with("proxy-")
                || matches!(
                    name.as_str(),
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
            if let Ok(name) = axum::http::HeaderName::try_from(name)
                && let Some(value) = caller.get(&name)
            {
                headers.entry(name).or_insert(value.clone());
            }
        }
        Some(Self {
            fence,
            endpoint: endpoint.into(),
            headers,
        })
    }
}

impl RouteFence {
    pub(crate) fn admit(&self, target: &FunctionGeneration, mark: impl FnOnce() -> bool) -> bool {
        let epoch = match &self.phase {
            FencePhase::Epoch(epoch) => *epoch,
            FencePhase::Idle(configurations) => {
                return self
                    .routes
                    .with_no_plan(|| configurations.with_revision(self.revision, mark))
                    == Some(true);
            }
        };
        i64::try_from(target.id).is_ok_and(|generation| {
            self.routes
                .with_active(&target.function, generation, self.revision, epoch, |_| {
                    mark()
                })
                == Some(true)
        })
    }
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
    use crate::invocation::{TerminalAnswer, TerminalState};
    use nanofaas_protocol::{ErrorInfo, OutputValue};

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

#[test]
fn cloud_forward_excludes_transport_and_client_identity_headers() {
    let owner = crate::offload_epoch_lifecycle::LogicalEpochs::new(
        "s".into(),
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(1),
    );
    let routes = owner.route_view();
    let fence = RouteFence {
        routes,
        revision: 1,
        phase: FencePhase::Epoch(7),
    };
    let mut caller = HeaderMap::new();
    for (header, value) in [
        ("content-encoding", "gzip"),
        ("idempotency-key", "key"),
        ("connection", "x-nominated"),
        ("x-nominated", "drop"),
        ("x-nanofaas-offload-hop", "9"),
        ("traceparent", "trace"),
        ("x-app", "keep"),
    ] {
        caller.insert(header, HeaderValue::from_static(value));
    }
    let cloud = CloudForward::new("http://cloud/edge///", "f", "edge@run", fence, &caller).unwrap();
    assert_eq!(cloud.endpoint, "http://cloud/edge/v1/functions/f:invoke");
    assert_eq!(cloud.headers["x-nanofaas-offload-hop"], "1");
    assert_eq!(cloud.headers["x-nanofaas-offload-origin"], "edge@run");
    assert_eq!(cloud.headers["x-nanofaas-offload-epoch"], "7");
    assert_eq!(cloud.headers["x-nanofaas-offload-assignment"], "cloud");
    assert_eq!(cloud.headers["traceparent"], "trace");
    assert_eq!(cloud.headers["x-app"], "keep");
    for header in ["idempotency-key", "content-encoding", "x-nominated"] {
        assert!(!cloud.headers.contains_key(header));
    }
    drop(owner);
}

#[test]
fn cloud_distinguishes_a_marked_function_404_from_an_unregistered_function() {
    let body = br#"{"executionId":"cloud.404","status":"error","statusCode":404,"error":{"code":"NOT_FOUND","message":"function result"}}"#;
    let mut headers = HeaderMap::new();
    let unavailable = cloud_response(404, &headers, body);
    assert_eq!(unavailable.status_code, Some(502));
    assert_eq!(
        unavailable.error.unwrap().code.as_deref(),
        Some("OFFLOAD_FAILED")
    );

    headers.insert("retry-after", HeaderValue::from_static("2"));
    let busy = cloud_response(503, &headers, b"");
    assert_eq!(busy.status_code, Some(503));
    assert_eq!(busy.headers.unwrap()["retry-after"], "2");
    assert!(busy.retry_hint.is_none());

    headers.insert(
        "x-nanofaas-function-status",
        HeaderValue::from_static("true"),
    );
    let decided = cloud_response(404, &headers, body);
    assert_eq!(decided.status_code, Some(404));
    assert_eq!(decided.error.unwrap().code.as_deref(), Some("NOT_FOUND"));
    assert_eq!(
        decided.headers.unwrap()["x-nanofaas-terminal-execution-id"],
        "cloud.404"
    );
}
