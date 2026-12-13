//! Bridge calibrated routes to managed local and terminal remote attempts.

use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue};
use serde_json::value::RawValue;

use nanofaas_core_api::scheduling::FunctionGeneration;

use super::forwarding::{InboundHop, OffloadTrigger};
use super::offload_http::{VisitApplicationHeaders, copy_forwarded_caller_headers};
use super::offload_route_view::{InvocationRoute, RouteView};
use super::offload_router::{Origin, RouteError};
use super::offload_settings::OneShotConfigurationStore;

type ActiveEndpoint<E> = Arc<dyn Fn() -> Option<Arc<E>> + Send + Sync>;
type PeerEndpoints<E> = Arc<dyn Fn() -> Vec<Arc<E>> + Send + Sync>;
type Identity<E> = fn(&E) -> (&str, &str);

/// Access the detached endpoint supplied by membership without depending on its owner.
pub struct EndpointAccess<E> {
    pub identity: Identity<E>,
    pub invocation_url: fn(&E) -> url::Url,
}

pub struct OffloadIngress<E> {
    configurations: Arc<OneShotConfigurationStore>,
    routes: RouteView,
    active_endpoint: ActiveEndpoint<E>,
    peer_endpoints: PeerEndpoints<E>,
    endpoint: EndpointAccess<E>,
    visit_headers: VisitApplicationHeaders,
}

#[derive(Debug)]
pub enum RouteRefusal {
    Calibration,
    Admission(&'static str),
    Unavailable,
}

pub enum IngressRoute<E> {
    Local(RouteFence<E>),
    Remote(TerminalForward<E>),
    LocalThenCloud(TerminalForward<E>),
}

#[derive(Debug, Clone)]
pub struct TerminalForward<E> {
    pub fence: RouteFence<E>,
    pub endpoint: String,
    pub target: String,
    pub headers: HeaderMap,
    pub trigger: OffloadTrigger,
}

#[derive(Clone)]
pub struct RouteFence<E> {
    routes: RouteView,
    revision: i64,
    phase: FencePhase,
    active_endpoint: ActiveEndpoint<E>,
    local: Arc<E>,
    peer: Option<(PeerEndpoints<E>, Arc<E>)>,
    identity: Identity<E>,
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

impl<E> std::fmt::Debug for RouteFence<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteFence")
            .field("revision", &self.revision)
            .field("epoch", &self.phase.wire_epoch())
            .finish()
    }
}

impl<E: 'static> OffloadIngress<E> {
    pub fn new(
        configurations: Arc<OneShotConfigurationStore>,
        routes: RouteView,
        active_endpoint: impl Fn() -> Option<Arc<E>> + Send + Sync + 'static,
        endpoint: EndpointAccess<E>,
        visit_headers: VisitApplicationHeaders,
    ) -> Self {
        Self {
            configurations,
            routes,
            active_endpoint: Arc::new(active_endpoint),
            peer_endpoints: Arc::new(Vec::new),
            endpoint,
            visit_headers,
        }
    }

    pub fn with_peer_endpoints(
        mut self,
        endpoints: impl Fn() -> Vec<Arc<E>> + Send + Sync + 'static,
    ) -> Self {
        self.peer_endpoints = Arc::new(endpoints);
        self
    }

    pub fn manages(&self, name: &str) -> bool {
        let local = (self.active_endpoint)();
        [
            self.routes
                .configuration(local.as_deref().map(self.endpoint.identity)),
            self.configurations.snapshot(),
        ]
        .into_iter()
        .flatten()
        .any(|snapshot| snapshot.settings.functions.contains_key(name))
    }

    /// Validate the hop fields and select a route in one operation.
    pub fn select(
        &self,
        name: &str,
        generation: u64,
        input: &RawValue,
        headers: &HeaderMap,
    ) -> Result<Option<IngressRoute<E>>, RouteRefusal> {
        let hop = InboundHop::parse(headers).map_err(|()| RouteRefusal::Unavailable)?;
        self.select_validated(name, generation, input, headers, hop)
    }

    pub fn select_validated(
        &self,
        name: &str,
        generation: u64,
        input: &RawValue,
        headers: &HeaderMap,
        hop: InboundHop<'_>,
    ) -> Result<Option<IngressRoute<E>>, RouteRefusal> {
        let origin = route_origin(hop);
        let unmanaged = || match origin {
            Some(Origin::Neighbor { .. }) => {
                Err(RouteRefusal::Admission("no native assignment for function"))
            }
            _ => Ok(None),
        };
        let local = (self.active_endpoint)();
        let Some(snapshot) = self
            .routes
            .configuration(local.as_deref().map(self.endpoint.identity))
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
        let origin = origin.ok_or(RouteRefusal::Admission("native ready assignment required"))?;
        let local = local.ok_or(RouteRefusal::Unavailable)?;
        let endpoints = (self.peer_endpoints)();
        let identity = self.endpoint.identity;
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
                    .ok_or(RouteRefusal::Admission("native ready assignment required"))?,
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
            let reason = match selected {
                Err(RouteError::InactiveNeighbor | RouteError::NeighborEpoch) => {
                    "native ready assignment required"
                }
                Err(RouteError::AssignmentAbsent) => "inbound assignment absent",
                Err(RouteError::NoActivePlan) => "seller has no active ready plan",
                Err(RouteError::FunctionGeneration) => "function generation differs from plan",
                _ => return Err(RouteRefusal::Unavailable),
            };
            return Err(RouteRefusal::Admission(reason));
        }
        let fence = |phase, peer: Option<Arc<E>>| RouteFence {
            routes: self.routes.clone(),
            revision,
            phase,
            active_endpoint: Arc::clone(&self.active_endpoint),
            local: Arc::clone(&local),
            peer: peer.map(|endpoint| (Arc::clone(&self.peer_endpoints), endpoint)),
            identity,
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
        let peer_uri = remote.as_deref().map(self.endpoint.invocation_url);
        let target = peer_uri
            .as_ref()
            .map_or(snapshot.settings.cloud_uri.as_str(), url::Url::as_str);
        let (node, incarnation) = identity(&local);
        let origin = format!("{node}@{incarnation}");
        let forward = TerminalForward::new(
            target,
            name,
            &origin,
            assignment.as_deref().unwrap_or("cloud"),
            fence(phase, remote),
            headers,
            self.visit_headers,
        )
        .ok_or(RouteRefusal::Unavailable)?;
        Ok(Some(if local_first {
            IngressRoute::LocalThenCloud(forward)
        } else {
            IngressRoute::Remote(forward)
        }))
    }
}

fn route_origin(hop: InboundHop<'_>) -> Option<Origin<'_>> {
    match hop {
        InboundHop::Original => Some(Origin::Original),
        InboundHop::Legacy => None,
        InboundHop::Native {
            node,
            incarnation,
            epoch,
            assignment,
        } => Some(Origin::Neighbor {
            node,
            incarnation,
            epoch,
            assignment,
        }),
    }
}

impl<E> TerminalForward<E> {
    fn new(
        base: &str,
        name: &str,
        origin: &str,
        assignment: &str,
        fence: RouteFence<E>,
        caller: &HeaderMap,
        visit: VisitApplicationHeaders,
    ) -> Option<Self> {
        let (endpoint, headers) = terminal_request(
            base,
            name,
            origin,
            assignment,
            fence.phase.wire_epoch(),
            caller,
            visit,
        )?;
        Some(Self {
            fence,
            endpoint,
            target: base.trim_end_matches('/').to_owned(),
            headers,
            trigger: OffloadTrigger::Eager,
        })
    }
}

fn terminal_request(
    base: &str,
    name: &str,
    origin: &str,
    assignment: &str,
    epoch: i64,
    caller: &HeaderMap,
    visit: VisitApplicationHeaders,
) -> Option<(String, HeaderMap)> {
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
        HeaderValue::from_str(&epoch.to_string()).ok()?,
    );
    headers.insert(
        "x-nanofaas-offload-assignment",
        HeaderValue::from_str(assignment).ok()?,
    );
    copy_forwarded_caller_headers(caller, &mut headers, visit);
    Some((endpoint.into(), headers))
}

impl<E: PartialEq> RouteFence<E> {
    pub fn local_node(&self) -> &str {
        (self.identity)(&self.local).0
    }

    pub fn remote_node(&self) -> &str {
        self.peer
            .as_ref()
            .map_or("cloud", |(_, endpoint)| (self.identity)(endpoint).0)
    }

    pub fn admit(&self, target: &FunctionGeneration, mark: impl FnOnce() -> bool) -> bool {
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
                return self
                    .routes
                    .with_no_plan(Some((self.identity)(&self.local)), || {
                        configurations.with_revision(self.revision, mark)
                    })
                    == Some(true);
            }
        };
        i64::try_from(target.id).is_ok_and(|generation| {
            self.routes.with_active(
                &target.function,
                generation,
                self.revision,
                epoch,
                (self.identity)(&self.local),
                mark,
            ) == Some(true)
        })
    }
}

#[cfg(test)]
use super::offload_http::cloud_response;

#[cfg(test)]
fn request_origin(headers: &HeaderMap) -> Result<Option<Origin<'_>>, RouteRefusal> {
    InboundHop::parse(headers)
        .map(route_origin)
        .map_err(|()| RouteRefusal::Unavailable)
}

#[test]
fn incomplete_native_headers_cannot_select_an_original_route() {
    let mut headers = HeaderMap::new();
    assert!(matches!(
        request_origin(&headers),
        Ok(Some(Origin::Original))
    ));
    headers.insert("x-nanofaas-offload-version", HeaderValue::from_static("1"));
    assert!(matches!(
        request_origin(&headers),
        Err(RouteRefusal::Unavailable)
    ));
}

#[test]
fn cloud_and_legacy_hop_headers_never_select_an_original_route() {
    let mut headers = HeaderMap::new();
    headers.insert("x-nanofaas-offload-hop", HeaderValue::from_static("bad"));
    assert!(matches!(request_origin(&headers), Ok(None)));
    for (name, value) in [
        ("x-nanofaas-offload-hop", "1"),
        ("x-nanofaas-offload-version", "1"),
        ("x-nanofaas-offload-origin", "a@inc"),
        ("x-nanofaas-offload-epoch", "2"),
        ("x-nanofaas-offload-assignment", "cloud"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    assert!(matches!(
        request_origin(&headers),
        Ok(Some(Origin::Neighbor {
            node: "a",
            incarnation: "inc",
            epoch: 2,
            assignment: "cloud"
        }))
    ));

    let mixed_case = axum::http::HeaderName::from_bytes(b"X-NanoFaaS-Offload-Hop").unwrap();
    headers.append(mixed_case, HeaderValue::from_static("1"));
    assert!(matches!(
        request_origin(&headers),
        Err(RouteRefusal::Unavailable)
    ));
}

#[test]
fn cloud_forward_excludes_transport_and_client_identity_headers() {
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
    let (endpoint, headers) = terminal_request(
        "http://cloud/edge///",
        "f",
        "edge@run",
        "cloud",
        7,
        &caller,
        |headers, sink| {
            let name = axum::http::HeaderName::from_static("x-app");
            sink(&name, &headers["x-app"]);
        },
    )
    .unwrap();
    assert_eq!(endpoint, "http://cloud/edge/v1/functions/f:invoke");
    assert_eq!(headers["x-nanofaas-offload-hop"], "1");
    assert_eq!(headers["x-nanofaas-offload-origin"], "edge@run");
    assert_eq!(headers["x-nanofaas-offload-epoch"], "7");
    assert_eq!(headers["x-nanofaas-offload-assignment"], "cloud");
    assert_eq!(headers["traceparent"], "trace");
    assert_eq!(headers["x-app"], "keep");
    for header in ["idempotency-key", "content-encoding", "x-nominated"] {
        assert!(!headers.contains_key(header));
    }
}

#[test]
fn cloud_distinguishes_a_marked_function_404_from_an_unregistered_function() {
    let body = br#"{"executionId":"cloud.404","status":"error","statusCode":404,"error":{"code":"NOT_FOUND","message":"function result"}}"#;
    let mut headers = HeaderMap::new();
    let unavailable = cloud_response(404, &headers, body, None);
    assert_eq!(unavailable.status_code, Some(502));
    assert_eq!(
        unavailable.error.unwrap().code.as_deref(),
        Some("OFFLOAD_FAILED")
    );

    headers.insert("retry-after", HeaderValue::from_static("2"));
    let busy = cloud_response(503, &headers, b"", None);
    assert_eq!(busy.status_code, Some(503));
    assert_eq!(busy.headers.unwrap()["retry-after"], "2");

    headers.insert(
        "x-nanofaas-function-status",
        HeaderValue::from_static("true"),
    );
    let decided = cloud_response(404, &headers, body, None);
    assert_eq!(decided.status_code, Some(404));
    assert_eq!(decided.error.unwrap().code.as_deref(), Some("NOT_FOUND"));
    assert_eq!(
        decided.headers.unwrap()["x-nanofaas-terminal-execution-id"],
        "cloud.404"
    );
}
