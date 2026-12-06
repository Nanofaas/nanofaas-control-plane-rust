//! Bridge calibrated routes to managed local and terminal remote attempts.

use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue};
use serde_json::value::RawValue;

use crate::generation::FunctionGeneration;
use crate::offload_epoch_lifecycle::{InvocationRoute, RouteView};
use crate::offload_router::Origin;
use crate::offload_settings::OneShotConfigurationStore;
use crate::p2p_endpoint::Endpoint;

type ActiveEndpoint = Arc<dyn Fn() -> Option<Arc<Endpoint>> + Send + Sync>;
type PeerEndpoints = Arc<dyn Fn() -> Vec<Arc<Endpoint>> + Send + Sync>;

pub(crate) struct OffloadIngress {
    configurations: Arc<OneShotConfigurationStore>,
    routes: RouteView,
    active_endpoint: ActiveEndpoint,
    peer_endpoints: PeerEndpoints,
}

#[derive(Debug)]
pub(crate) enum RouteRefusal {
    Calibration,
    Unavailable,
}

pub(crate) enum IngressRoute {
    Local(RouteFence),
    Remote(TerminalForward),
    LocalThenCloud(TerminalForward),
}

#[derive(Debug, Clone)]
pub struct TerminalForward {
    pub(crate) fence: RouteFence,
    pub(crate) endpoint: String,
    pub(crate) headers: HeaderMap,
}

#[derive(Clone)]
pub struct RouteFence {
    routes: RouteView,
    revision: i64,
    phase: FencePhase,
    active_endpoint: ActiveEndpoint,
    local: Arc<Endpoint>,
    peer: Option<(PeerEndpoints, Arc<Endpoint>)>,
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
        active_endpoint: impl Fn() -> Option<Arc<Endpoint>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            configurations,
            routes,
            active_endpoint: Arc::new(active_endpoint),
            peer_endpoints: Arc::new(Vec::new),
        }
    }

    pub(crate) fn with_peer_endpoints(
        mut self,
        endpoints: impl Fn() -> Vec<Arc<Endpoint>> + Send + Sync + 'static,
    ) -> Self {
        self.peer_endpoints = Arc::new(endpoints);
        self
    }

    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    pub(crate) fn manages(&self, name: &str) -> bool {
        let local = (self.active_endpoint)();
        [
            self.routes.configuration(local.as_deref().map(identity)),
            self.configurations.snapshot(),
        ]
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
        let origin = request_origin(headers)?;
        let unmanaged = || match origin {
            Some(Origin::Neighbor { .. }) => Err(RouteRefusal::Unavailable),
            _ => Ok(None),
        };
        let local = (self.active_endpoint)();
        let Some(snapshot) = self
            .routes
            .configuration(local.as_deref().map(identity))
            .or_else(|| self.configurations.snapshot())
        else {
            return unmanaged();
        };
        let Some(function) = snapshot.settings.functions.get(name) else {
            return unmanaged();
        };
        let generation = i64::try_from(generation).map_err(|_| RouteRefusal::Calibration)?;
        if generation != function.generation
            || !function.matches_calibrated_input(input).unwrap_or(false)
        {
            return Err(RouteRefusal::Calibration);
        }
        let origin = origin.ok_or(RouteRefusal::Unavailable)?;
        let local = local.ok_or(RouteRefusal::Unavailable)?;
        let endpoints = (self.peer_endpoints)();
        let find_peer = |node: &str, incarnation: &str| {
            endpoints
                .iter()
                .find(|endpoint| identity(endpoint) == (node, incarnation))
        };
        let peer = match origin {
            Origin::Original => None,
            Origin::Neighbor {
                node, incarnation, ..
            } => Some(
                find_peer(node, incarnation)
                    .cloned()
                    .ok_or(RouteRefusal::Unavailable)?,
            ),
        };
        let revision = snapshot.revision;
        let selected = self.routes.select(
            name,
            generation,
            origin,
            rand::random(),
            |node, incarnation| find_peer(node, incarnation).is_some(),
            Some((revision, identity(&local))),
        );
        if peer.is_some() && !matches!(selected, Ok(Some(InvocationRoute::Local(_)))) {
            return Err(RouteRefusal::Unavailable);
        }
        let fence = |phase, peer: Option<Arc<Endpoint>>| RouteFence {
            routes: self.routes.clone(),
            revision,
            phase,
            active_endpoint: Arc::clone(&self.active_endpoint),
            local: Arc::clone(&local),
            peer: peer.map(|endpoint| (Arc::clone(&self.peer_endpoints), endpoint)),
        };
        let (phase, local_first, remote, assignment) = match selected {
            Ok(Some(InvocationRoute::Local(epoch))) => {
                return Ok(Some(IngressRoute::Local(fence(
                    FencePhase::Epoch(epoch),
                    peer,
                ))));
            }
            Ok(Some(
                route @ (InvocationRoute::Cloud(epoch) | InvocationRoute::LocalThenCloud(epoch)),
            )) => (
                FencePhase::Epoch(epoch),
                matches!(route, InvocationRoute::LocalThenCloud(_)),
                None,
                None,
            ),
            Ok(Some(InvocationRoute::Peer(grant))) => {
                let remote = find_peer(grant.seller.as_str(), grant.seller_incarnation.as_str())
                    .cloned()
                    .ok_or(RouteRefusal::Unavailable)?;
                (
                    FencePhase::Epoch(grant.epoch),
                    false,
                    Some(remote),
                    Some(grant.id),
                )
            }
            Ok(None) => {
                self.routes
                    .with_no_plan(Some(identity(&local)), || ())
                    .ok_or(RouteRefusal::Unavailable)?;
                (
                    FencePhase::Idle(Arc::clone(&self.configurations)),
                    false,
                    None,
                    None,
                )
            }
            _ => return Err(RouteRefusal::Unavailable),
        };
        if let FencePhase::Epoch(epoch) = &phase {
            self.routes
                .with_active(name, generation, revision, *epoch, identity(&local), || ())
                .ok_or(RouteRefusal::Unavailable)?;
        }
        let peer_uri = remote.as_ref().map(|endpoint| endpoint.invocation_url());
        let target = peer_uri
            .as_ref()
            .map_or(snapshot.settings.cloud_uri.as_str(), url::Url::as_str);
        let origin = format!("{}@{}", local.node_id, local.incarnation);
        let forward = TerminalForward::new(
            target,
            name,
            &origin,
            assignment.as_deref().unwrap_or("cloud"),
            fence(phase, remote),
            headers,
        )
        .ok_or(RouteRefusal::Unavailable)?;
        Ok(Some(if local_first {
            IngressRoute::LocalThenCloud(forward)
        } else {
            IngressRoute::Remote(forward)
        }))
    }
}

// A hop without assignment metadata belongs to the ordinary offload path.
// Native invocations carry exactly one value for each field.
fn request_origin(headers: &HeaderMap) -> Result<Option<Origin<'_>>, RouteRefusal> {
    let count = headers
        .keys()
        .filter(|name| name.as_str().starts_with("x-nanofaas-offload-"))
        .count();
    match count {
        0 => return Ok(Some(Origin::Original)),
        1 if headers.contains_key("x-nanofaas-offload-hop") => return Ok(None),
        5 => {}
        _ => return Err(RouteRefusal::Unavailable),
    }
    let single = |name| {
        let values = headers.get_all(name);
        let mut values = values.iter();
        let value = values.next().ok_or(RouteRefusal::Unavailable)?;
        if values.next().is_some() {
            return Err(RouteRefusal::Unavailable);
        }
        std::str::from_utf8(value.as_bytes()).map_err(|_| RouteRefusal::Unavailable)
    };
    if single("x-nanofaas-offload-hop")? != "1" || single("x-nanofaas-offload-version")? != "1" {
        return Err(RouteRefusal::Unavailable);
    }
    let sender = single("x-nanofaas-offload-origin")?;
    let (node, incarnation) = sender.rsplit_once('@').ok_or(RouteRefusal::Unavailable)?;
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
        return Err(RouteRefusal::Unavailable);
    }
    let epoch = epoch_header
        .parse()
        .map_err(|_| RouteRefusal::Unavailable)?;
    Ok(Some(Origin::Neighbor {
        node,
        incarnation,
        epoch,
        assignment,
    }))
}

fn identity(endpoint: &Endpoint) -> (&str, &str) {
    (&endpoint.node_id, &endpoint.incarnation)
}

impl TerminalForward {
    fn new(
        base: &str,
        name: &str,
        origin: &str,
        assignment: &str,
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
            HeaderValue::from_str(assignment).ok()?,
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
        let mark = || {
            (self.active_endpoint)().is_some_and(|active| Arc::ptr_eq(&active, &self.local))
                && self.peer.as_ref().is_none_or(|(endpoints, expected)| {
                    endpoints().iter().any(|active| active == expected)
                })
                && mark()
        };
        let epoch = match &self.phase {
            FencePhase::Epoch(epoch) => *epoch,
            FencePhase::Idle(configurations) => {
                return self.routes.with_no_plan(Some(identity(&self.local)), || {
                    configurations.with_revision(self.revision, mark)
                }) == Some(true);
            }
        };
        i64::try_from(target.id).is_ok_and(|generation| {
            self.routes.with_active(
                &target.function,
                generation,
                self.revision,
                epoch,
                identity(&self.local),
                mark,
            ) == Some(true)
        })
    }
}

#[cfg(test)]
use crate::offload_http::cloud_response;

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
        active_endpoint: Arc::new(|| None),
        local: Arc::new(Endpoint::new("edge", "run", "http://edge").unwrap()),
        peer: None,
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
    let cloud = TerminalForward::new(
        "http://cloud/edge///",
        "f",
        "edge@run",
        "cloud",
        fence,
        &caller,
    )
    .unwrap();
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
