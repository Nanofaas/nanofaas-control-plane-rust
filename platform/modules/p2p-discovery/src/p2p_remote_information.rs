//! Poll the selected neighbors and publish bounded remote snapshots.

use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::Arc,
    time::Duration,
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::Path,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, put},
};
use serde::Serialize;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, MissedTickBehavior, interval, interval_at},
};

use crate::{
    p2p_api::{Endpoint, PeerSelection},
    p2p_application_requests::ApplicationClient,
    p2p_endpoint,
    p2p_membership_service::ParticipationState,
    p2p_membership_sync::Member,
    p2p_neighbors::{Decision, NeighborSettings, PeerSnapshot, PeerTable, PingTarget},
    p2p_node::P2pNode,
    p2p_node_information::{self, NodeInformation},
    p2p_peer_mode::PeerMode,
};

pub const TOPIC: &str = "nanofaas.node-info.v1";
pub const PING_TOPIC: &str = "p2p.ping";
const ENDPOINT_INTERVAL: Duration = Duration::from_secs(1);
const POLL_INTERVAL: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const TTL: Duration = Duration::from_secs(15);
const MAX_IN_FLIGHT: usize = 4;
type Members = Arc<[Arc<Member>]>;
type ConfigOverrides = serde_json::Map<String, serde_json::Value>;

#[derive(Clone)]
pub struct OverrideSnapshot {
    pub(crate) config: Option<ConfigOverrides>,
    pub(crate) modes: Option<BTreeMap<String, PeerMode>>,
}

#[derive(Clone)]
pub enum OverrideUpdate {
    Unchanged,
    ConfigChanged,
    Finished(Option<OverrideSnapshot>),
}

#[derive(Clone)]
struct Observation {
    information: Arc<NodeInformation>,
    received: Instant,
}

impl Observation {
    fn current(&self, now: Instant) -> Option<NodeInformation> {
        let age = now.saturating_duration_since(self.received);
        if age >= TTL {
            return None;
        }
        let info = &self.information;
        Some(NodeInformation {
            schema_version: info.schema_version,
            node_id: info.node_id.clone(),
            sampled_at: info.sampled_at,
            functions: info.functions.aged(age),
            images: info.images.aged(age),
            resources: info.resources.aged(age),
        })
    }
}

#[derive(Clone)]
struct AnnouncedEndpoint {
    endpoint: Arc<Endpoint>,
    received: Instant,
}

#[derive(Clone)]
struct Peer {
    member: Arc<Member>,
    activation: Option<u64>,
    latest: Option<Observation>,
    endpoint: Option<AnnouncedEndpoint>,
}

type Peers = BTreeMap<String, Peer>;

#[derive(Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum State {
    Inactive,
    NotReceived,
    Current,
    Stale,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RemoteResponse {
    node_id: String,
    state: State,
    information: Option<NodeInformation>,
}

impl RemoteResponse {
    fn from_peer(node_id: String, peer: Option<&Peer>, now: Instant) -> Self {
        let (state, information) = match peer {
            Some(peer) if peer.activation.is_none() => (State::Inactive, None),
            Some(Peer {
                latest: Some(observation),
                ..
            }) => match observation.current(now) {
                Some(current) => (State::Current, Some(current)),
                None => (State::Stale, None),
            },
            _ => (State::NotReceived, None),
        };
        Self {
            node_id,
            state,
            information,
        }
    }
}

pub struct RemotePublication {
    publisher: watch::Sender<Arc<Peers>>,
    observations: watch::Receiver<Arc<Peers>>,
    ping: watch::Sender<[u8; 32]>,
}

impl RemotePublication {
    pub fn new(local_ping: [u8; 32]) -> Self {
        let (publisher, observations) = watch::channel(Arc::new(Peers::new()));
        Self {
            publisher,
            observations,
            ping: watch::Sender::new(local_ping),
        }
    }

    pub fn ping_response(&self) -> impl Fn() -> Vec<u8> + use<> {
        let ping = self.ping.subscribe();
        move || ping.borrow().to_vec()
    }

    pub fn selection(&self) -> PeerSelection {
        let observations = self.observations.clone();
        Arc::new(move |member| {
            observations
                .borrow()
                .get(&member.id)
                .is_some_and(|peer| Arc::ptr_eq(&peer.member, member) && peer.activation.is_some())
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PeerView {
    id: String,
    address: String,
    mode: crate::p2p_peer_mode::PeerMode,
    rtt_ms: Option<f64>,
    coord: [f64; 3],
    active: bool,
    reason: &'static str,
}

impl From<PeerSnapshot<'_>> for PeerView {
    fn from(peer: PeerSnapshot<'_>) -> Self {
        Self {
            id: peer.id.to_owned(),
            address: peer.address.to_owned(),
            mode: peer.mode,
            rtt_ms: peer.rtt_ms,
            coord: peer.coordinates,
            active: peer.decision.active(),
            reason: match peer.decision {
                Decision::Forced => "forced",
                Decision::Selected => "selected",
                Decision::Excluded => "excluded",
                Decision::NoMeasurement => "no-measurement",
                Decision::Latency => "latency",
                Decision::OverMaxNeighbors => "over-max-neighbors",
                Decision::Unavailable => "unavailable",
            },
        }
    }
}

enum RosterRequest {
    List(oneshot::Sender<Vec<PeerView>>),
    SetMode {
        id: String,
        mode: PeerMode,
        reply: oneshot::Sender<Result<(), StatusCode>>,
    },
    SetLimits {
        settings: NeighborSettings,
        clear_modes: bool,
        config: Option<ConfigOverrides>,
        reply: oneshot::Sender<Result<(), StatusCode>>,
    },
    Overrides(oneshot::Sender<Option<OverrideSnapshot>>),
    /// Barrier for the admin owner: apply the membership owner's latest
    /// lifecycle and roster publications before acknowledging a transition.
    SyncProjection(oneshot::Sender<()>),
}

/// Applies validated neighbor limits through the owner that serializes
/// membership changes and selection publications.
#[derive(Clone)]
pub struct NeighborSettingsSource {
    requests: mpsc::Sender<RosterRequest>,
}

impl NeighborSettingsSource {
    pub(crate) async fn apply(
        &self,
        settings: NeighborSettings,
        clear_modes: bool,
        config: Option<ConfigOverrides>,
    ) -> Result<(), StatusCode> {
        let (reply, result) = oneshot::channel();
        self.requests
            .send(RosterRequest::SetLimits {
                settings,
                clear_modes,
                config,
                reply,
            })
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        result.await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
    }

    /// Wait until the roster has projected the membership owner's latest
    /// lifecycle state and visible peers.
    pub(crate) async fn sync_projection(&self) -> Result<(), StatusCode> {
        let (reply, result) = oneshot::channel();
        self.requests
            .send(RosterRequest::SyncProjection(reply))
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        result.await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
    }
}

/// Reads coalesced durable override snapshots through the remote-information
/// owner, which serializes them with API updates and membership changes.
#[derive(Clone)]
pub struct OverrideSource {
    requests: mpsc::Sender<RosterRequest>,
}

impl OverrideSource {
    /// Returns the latest overrides only if they changed since the previous
    /// delivery; mutations since then coalesce into one snapshot.
    pub(crate) async fn snapshot(&self) -> Option<OverrideSnapshot> {
        let (reply, result) = oneshot::channel();
        self.requests
            .send(RosterRequest::Overrides(reply))
            .await
            .ok()?;
        result.await.ok().flatten()
    }
}

#[derive(Serialize)]
struct PeerModeResponse {
    id: String,
    mode: PeerMode,
}

/// Java treats a missing or malformed mode as a bad request.
fn parse_mode(bytes: &[u8]) -> Option<PeerMode> {
    let body: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    match body.get("mode")?.as_str()? {
        "AUTO" => Some(PeerMode::Auto),
        "FORCE_ACTIVE" => Some(PeerMode::ForceActive),
        "EXCLUDED" => Some(PeerMode::Excluded),
        _ => None,
    }
}

pub struct LatencySchedule {
    pub interval: Duration,
    pub timeout: Duration,
}

pub struct PeerMetric {
    pub id: String,
    pub rtt_ms: Option<f64>,
    pub active: bool,
}

/// Reads the same bounded roster as the peer admin API. Once the worker
/// stops, its mailbox closes and there are no remaining peer series.
#[derive(Clone)]
pub struct PeerMetricsReader(mpsc::Sender<RosterRequest>);

impl PeerMetricsReader {
    pub async fn snapshot(&self) -> Vec<PeerMetric> {
        let (reply, result) = oneshot::channel();
        if self.0.send(RosterRequest::List(reply)).await.is_err() {
            return Vec::new();
        }
        result
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|peer| PeerMetric {
                id: peer.id,
                rtt_ms: peer.rtt_ms,
                active: peer.active,
            })
            .collect()
    }
}

pub struct RemoteNodeInformation {
    members: watch::Receiver<Members>,
    participation: watch::Receiver<ParticipationState>,
    roster: mpsc::Sender<RosterRequest>,
    observations: watch::Receiver<Arc<Peers>>,
    overrides: watch::Receiver<OverrideUpdate>,
    stop: watch::Sender<()>,
    task: JoinHandle<()>,
}

impl RemoteNodeInformation {
    pub fn start(
        client: ApplicationClient,
        members: watch::Receiver<Members>,
        participation: watch::Receiver<ParticipationState>,
        node: P2pNode,
        publication: RemotePublication,
        latency: LatencySchedule,
    ) -> Self {
        let (stop, stopping) = watch::channel(());
        let (roster, requests) = mpsc::channel(1);
        let observations = publication.observations.clone();
        let (override_publisher, override_updates) = watch::channel(OverrideUpdate::Unchanged);
        let task = tokio::spawn(poll(
            client,
            members.clone(),
            participation.clone(),
            node,
            publication,
            stopping,
            requests,
            override_publisher,
            latency,
        ));
        Self {
            members,
            participation,
            roster,
            observations,
            overrides: override_updates,
            stop,
            task,
        }
    }

    /// The writer reads coalesced overrides on demand and receives the final
    /// snapshot once when this owner stops.
    pub fn override_updates(&self) -> (OverrideSource, watch::Receiver<OverrideUpdate>) {
        (
            OverrideSource {
                requests: self.roster.clone(),
            },
            self.overrides.clone(),
        )
    }

    pub fn settings_source(&self) -> NeighborSettingsSource {
        NeighborSettingsSource {
            requests: self.roster.clone(),
        }
    }

    pub fn metrics_reader(&self) -> PeerMetricsReader {
        PeerMetricsReader(self.roster.clone())
    }

    pub fn route(&self) -> Router {
        let members = self.members.clone();
        let participation = self.participation.clone();
        let observations = self.observations.clone();
        let roster = self.roster.clone();
        let mode_roster = self.roster.clone();
        Router::new()
            .route(
                "/v1/admin/p2p/peers",
                get(move || async move {
                    let (reply, result) = oneshot::channel();
                    roster
                        .send(RosterRequest::List(reply))
                        .await
                        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
                    result
                        .await
                        .map(Json)
                        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
                }),
            )
            .route(
                "/v1/admin/p2p/peers/{id}",
                put(
                    move |Path(id): Path<String>, body: Bytes| async move {
                        let Some(mode) = parse_mode(&body) else {
                            return (
                                StatusCode::BAD_REQUEST,
                                Json(serde_json::json!({"error": "mode must be one of AUTO, FORCE_ACTIVE, EXCLUDED"})),
                            ).into_response();
                        };
                        let (reply, result) = oneshot::channel();
                        if mode_roster
                            .send(RosterRequest::SetMode {
                                id: id.clone(),
                                mode,
                                reply,
                            })
                            .await
                            .is_err()
                        {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        match result.await {
                            Ok(Ok(())) => Json(PeerModeResponse { id, mode }).into_response(),
                            Ok(Err(status)) => status.into_response(),
                            Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                        }
                    },
                ),
            )
            .route(
                "/v1/admin/p2p/peers/{id}/information",
                get(move |Path(id): Path<String>| async move {
                    let phase = *participation.borrow();
                    let views = observations.borrow().clone();
                    match phase {
                        ParticipationState::Left => return StatusCode::NOT_FOUND.into_response(),
                        ParticipationState::Isolated => {
                            if !views.contains_key(&id) {
                                return StatusCode::NOT_FOUND.into_response();
                            }
                            return Json(RemoteResponse {
                                node_id: id,
                                state: State::Inactive,
                                information: None,
                            }).into_response();
                        }
                        ParticipationState::Active => {}
                    }
                    let member = members
                        .borrow()
                        .iter()
                        .find(|member| member.id == id)
                        .cloned();
                    let Some(member) = member else {
                        return StatusCode::NOT_FOUND.into_response();
                    };
                    let current = views
                        .get(&id)
                        .filter(|peer| Arc::ptr_eq(&peer.member, &member));
                    Json(RemoteResponse::from_peer(id, current, Instant::now())).into_response()
                }),
            )
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn endpoints(&self) -> Vec<Arc<Endpoint>> {
        self.endpoint_reader()()
    }

    pub fn endpoint_reader(&self) -> impl Fn() -> Vec<Arc<Endpoint>> + Clone + use<> {
        let observations = self.observations.clone();
        let members = self.members.clone();
        move || {
            let peers = observations.borrow().clone();
            let members = members.borrow().clone();
            selected_endpoints(&peers, &members, Instant::now())
        }
    }

    pub async fn close(self) -> io::Result<()> {
        drop(self.stop);
        self.task.await.map_err(io::Error::other)
    }
}

struct Ticket {
    member: Arc<Member>,
    activation: u64,
}

impl Ticket {
    fn current<'a>(&self, peers: &'a mut Peers) -> Option<&'a mut Peer> {
        peers.get_mut(&self.member.id).filter(|peer| {
            Arc::ptr_eq(&peer.member, &self.member) && peer.activation == Some(self.activation)
        })
    }
}

fn observe(peers: &mut Peers, ticket: &Ticket, bytes: &[u8], now: Instant) -> bool {
    let Some(peer) = ticket.current(peers) else {
        return false;
    };
    let Ok(information) = p2p_node_information::decode(bytes, &ticket.member.id) else {
        return false;
    };
    peer.latest = Some(Observation {
        information: Arc::new(information),
        received: now,
    });
    true
}

fn selected_endpoints(peers: &Peers, members: &Members, now: Instant) -> Vec<Arc<Endpoint>> {
    let mut endpoints: Vec<_> = peers
        .values()
        .filter_map(|peer| {
            let endpoint = peer.endpoint.as_ref()?;
            if peer.activation.is_none()
                || now.saturating_duration_since(endpoint.received) >= TTL
                || !members
                    .iter()
                    .any(|member| Arc::ptr_eq(member, &peer.member))
            {
                return None;
            }
            Some(Arc::clone(&endpoint.endpoint))
        })
        .collect();
    endpoints.sort_unstable_by(|left, right| {
        left.node_id
            .encode_utf16()
            .cmp(right.node_id.encode_utf16())
    });
    endpoints
}

fn observe_endpoint(peers: &mut Peers, ticket: &Ticket, bytes: &[u8], now: Instant) -> bool {
    let Some(peer) = ticket.current(peers) else {
        return false;
    };
    let Some(endpoint) = Endpoint::decode(bytes, &ticket.member.id) else {
        return false;
    };
    peer.endpoint = Some(AnnouncedEndpoint {
        endpoint: Arc::new(endpoint),
        received: now,
    });
    true
}

enum Work {
    Information(Ticket),
    Latency(PingTarget),
    Endpoint(Ticket),
}

#[derive(Default)]
struct Pending {
    information: VecDeque<Ticket>,
    latency: VecDeque<PingTarget>,
    endpoints: VecDeque<Ticket>,
    next: usize,
}

impl Pending {
    fn pop(&mut self) -> Option<Work> {
        for _ in 0..3 {
            let item = match self.next {
                0 => self.information.pop_front().map(Work::Information),
                1 => self.latency.pop_front().map(Work::Latency),
                _ => self.endpoints.pop_front().map(Work::Endpoint),
            };
            self.next = (self.next + 1) % 3;
            if item.is_some() {
                return item;
            }
        }
        None
    }
}

fn selected(peers: &Peers) -> impl Iterator<Item = Ticket> + '_ {
    peers.values().filter_map(|peer| {
        Some(Ticket {
            member: Arc::clone(&peer.member),
            activation: peer.activation?,
        })
    })
}

async fn poll(
    client: ApplicationClient,
    mut members: watch::Receiver<Members>,
    mut participation: watch::Receiver<ParticipationState>,
    mut node: P2pNode,
    publication: RemotePublication,
    mut stop: watch::Receiver<()>,
    mut roster: mpsc::Receiver<RosterRequest>,
    override_updates: watch::Sender<OverrideUpdate>,
    latency: LatencySchedule,
) {
    let RemotePublication {
        publisher, ping, ..
    } = publication;
    let mut modes_dirty = false;
    let mut pending_config = None;
    let mut peers = Peers::new();
    let state = *participation.borrow_and_update();
    project(
        &mut peers,
        node.peers_mut(),
        state,
        &members.borrow_and_update().clone(),
    );
    publisher.send_replace(Arc::new(peers.clone()));
    let mut pending = Pending::default();
    let mut active = JoinSet::new();
    let mut pings = JoinSet::new();
    let mut endpoints = JoinSet::new();
    let mut ticks = interval(POLL_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut ping_ticks = interval_at(Instant::now() + latency.interval, latency.interval);
    ping_ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut endpoint_ticks = interval_at(Instant::now() + ENDPOINT_INTERVAL, ENDPOINT_INTERVAL);
    endpoint_ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let ping_timeout = latency.timeout;

    loop {
        while active.len() + pings.len() + endpoints.len() < MAX_IN_FLIGHT {
            let Some(work) = pending.pop() else {
                break;
            };
            let client = client.clone();
            match work {
                Work::Information(ticket) if ticket.current(&mut peers).is_some() => {
                    active.spawn(async move {
                        let result = client
                            .request(&ticket.member.id, TOPIC, Vec::new(), REQUEST_TIMEOUT)
                            .await;
                        (ticket, result)
                    });
                }
                Work::Latency(target)
                    if node.peers().ping_target(&target.id).as_ref() == Some(&target) =>
                {
                    let payload = node.ping_payload().to_vec();
                    pings.spawn(async move {
                        let started = Instant::now();
                        let result = client
                            .request(&target.id, PING_TOPIC, payload, ping_timeout)
                            .await;
                        (target, started.elapsed(), result)
                    });
                }
                Work::Endpoint(ticket) if ticket.current(&mut peers).is_some() => {
                    endpoints.spawn(async move {
                        let result = client
                            .request(
                                &ticket.member.id,
                                p2p_endpoint::TOPIC,
                                Vec::new(),
                                REQUEST_TIMEOUT,
                            )
                            .await;
                        (ticket, result)
                    });
                }
                _ => {}
            }
        }
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            changed = members.changed() => {
                if changed.is_err() { break; }
                // Read the lifecycle state even when the notification arrived
                // first, so an ISOLATED snapshot never reactivates old rows.
                let state = *participation.borrow_and_update();
                project(
                    &mut peers,
                    node.peers_mut(),
                    state,
                    &members.borrow_and_update().clone(),
                );
                publisher.send_replace(Arc::new(peers.clone()));
            }
            changed = participation.changed() => {
                if changed.is_err() { break; }
                let state = *participation.borrow_and_update();
                project(
                    &mut peers,
                    node.peers_mut(),
                    state,
                    &members.borrow_and_update().clone(),
                );
                publisher.send_replace(Arc::new(peers.clone()));
            }
            result = active.join_next(), if !active.is_empty() => {
                if let Some(Ok((ticket, Ok(bytes)))) = result
                    && observe(&mut peers, &ticket, &bytes, Instant::now())
                {
                    publisher.send_replace(Arc::new(peers.clone()));
                }
            }
            result = pings.join_next(), if !pings.is_empty() => {
                if let Some(Ok((target, elapsed, result))) = result {
                    let recorded = match result {
                        Ok(bytes) => {
                            let accepted = node.record_pong(&target, elapsed, &bytes, || {
                                std::array::from_fn(|_| rand::random::<f64>() * 2.0 - 1.0)
                            });
                            if accepted {
                                ping.send_replace(node.ping_payload());
                            }
                            accepted
                        }
                        Err(error) if matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::NotFound | io::ErrorKind::BrokenPipe) => false,
                        Err(_) => node.record_timeout(&target, ping_timeout),
                    };
                    if recorded && sync_activation(&mut peers, node.peers()) {
                        publisher.send_replace(Arc::new(peers.clone()));
                    }
                }
            }
            result = endpoints.join_next(), if !endpoints.is_empty() => {
                if let Some(Ok((ticket, Ok(bytes)))) = result
                    && observe_endpoint(&mut peers, &ticket, &bytes, Instant::now())
                {
                    publisher.send_replace(Arc::new(peers.clone()));
                }
            }
            _ = ping_ticks.tick() => {
                if pings.is_empty() && pending.latency.is_empty() {
                    pending.latency.extend(peers.keys().filter_map(|id| node.peers().ping_target(id)));
                }
            }
            _ = endpoint_ticks.tick() => {
                if endpoints.is_empty() && pending.endpoints.is_empty() {
                    pending.endpoints.extend(selected(&peers));
                }
            }
            _ = ticks.tick() => {
                if active.is_empty() && pending.information.is_empty() {
                    pending.information.extend(selected(&peers));
                }
            }
            Some(request) = roster.recv() => {
                match request {
                    RosterRequest::List(reply) => {
                        if !reply.is_closed() {
                            let views = node
                                .peers()
                                .snapshot()
                                .into_iter()
                                .map(PeerView::from)
                                .collect();
                            let _ = reply.send(views);
                        }
                    }
                    RosterRequest::SetMode { id, mode, reply } => {
                        let changed = match mode {
                            PeerMode::Auto => node.peers().api_modes().contains_key(&id),
                            mode => node.peers().api_modes().get(&id).copied() != Some(mode),
                        };
                        if node.peers_mut().set_api_mode(&id, (mode != PeerMode::Auto).then_some(mode)) {
                            if changed {
                                modes_dirty = true;
                            }
                            // Selection is republished before the request is
                            // acknowledged so stale activations cannot survive.
                            if sync_activation(&mut peers, node.peers()) {
                                publisher.send_replace(Arc::new(peers.clone()));
                            }
                            let _ = reply.send(Ok(()));
                        } else {
                            let _ = reply.send(Err(StatusCode::BAD_REQUEST));
                        }
                    }
                    RosterRequest::SetLimits { settings, clear_modes, config, reply } => {
                        if node.peers_mut().set_settings(settings, clear_modes) {
                            modes_dirty |= clear_modes;
                            if sync_activation(&mut peers, node.peers()) {
                                publisher.send_replace(Arc::new(peers.clone()));
                            }
                            if config.is_some() {
                                pending_config = config;
                                override_updates.send_replace(OverrideUpdate::ConfigChanged);
                            }
                            let _ = reply.send(Ok(()));
                        } else {
                            let _ = reply.send(Err(StatusCode::BAD_REQUEST));
                        }
                    }
                    RosterRequest::Overrides(reply) => {
                        let snapshot = override_snapshot(&pending_config, modes_dirty, node.peers());
                        if reply.send(snapshot).is_ok() {
                            pending_config = None;
                            modes_dirty = false;
                        }
                    }
                    RosterRequest::SyncProjection(reply) => {
                        let state = *participation.borrow_and_update();
                        project(
                            &mut peers,
                            node.peers_mut(),
                            state,
                            &members.borrow_and_update().clone(),
                        );
                        publisher.send_replace(Arc::new(peers.clone()));
                        let _ = reply.send(());
                    }
                }
            }
        }
    }
    let final_snapshot = override_snapshot(&pending_config, modes_dirty, node.peers());
    override_updates.send_replace(OverrideUpdate::Finished(final_snapshot));
    tokio::join!(active.shutdown(), pings.shutdown(), endpoints.shutdown());
}

/// Stage a config update and the modes from the same roster mailbox position.
fn override_snapshot(
    config: &Option<ConfigOverrides>,
    modes_dirty: bool,
    table: &PeerTable,
) -> Option<OverrideSnapshot> {
    (config.is_some() || modes_dirty).then(|| OverrideSnapshot {
        config: config.clone(),
        modes: modes_dirty.then(|| table.api_modes().clone()),
    })
}

/// Project the membership owner's lifecycle onto the roster. ISOLATED keeps
/// the last known rows but removes every activation; LEFT drops the rows;
/// ACTIVE reconciles the current membership and re-enables selection.
fn project(peers: &mut Peers, table: &mut PeerTable, state: ParticipationState, members: &Members) {
    match state {
        ParticipationState::Active => {
            table.set_available(true);
            reconcile(peers, table, members);
        }
        ParticipationState::Isolated => {
            table.set_available(false);
            sync_activation(peers, table);
        }
        ParticipationState::Left => {
            table.set_available(false);
            let ids: Vec<_> = peers.keys().cloned().collect();
            peers.clear();
            for id in ids {
                table.remove(&id);
            }
        }
    }
}

fn reconcile(peers: &mut Peers, table: &mut PeerTable, members: &Members) {
    peers.retain(|id, previous| {
        if members
            .iter()
            .any(|member| Arc::ptr_eq(member, &previous.member))
        {
            return true;
        }
        table.remove(id);
        false
    });
    for member in members.iter() {
        peers.entry(member.id.clone()).or_insert_with(|| {
            table.upsert(&member.id, &member.address);
            Peer {
                member: Arc::clone(member),
                activation: None,
                latest: None,
                endpoint: None,
            }
        });
    }
    sync_activation(peers, table);
}

fn sync_activation(peers: &mut Peers, table: &PeerTable) -> bool {
    let mut changed = false;
    for (id, peer) in peers {
        let activation = table.active_address(id).map(|(_, generation)| generation);
        if peer.activation != activation {
            peer.activation = activation;
            peer.latest = None;
            peer.endpoint = None;
            changed = true;
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p2p_neighbors::NeighborSettings;

    struct PollFixture {
        requests: crate::p2p_application_requests::ApplicationRequests,
        members: watch::Sender<Members>,
        selected: PeerSelection,
        _participation: watch::Sender<ParticipationState>,
    }

    impl PollFixture {
        fn start(count: usize, latency: LatencySchedule) -> (Self, RemoteNodeInformation) {
            let peers: Members = (0..count)
                .map(|index| {
                    Arc::new(Member {
                        id: format!("peer-{index:02}"),
                        address: format!("127.0.0.1:{}", 4200 + index),
                        namespace: "default".into(),
                        alias: None,
                    })
                })
                .collect::<Vec<_>>()
                .into();
            let (members, view) = watch::channel(peers);
            let (participation, state) = watch::channel(ParticipationState::Active);
            let (client, requests) = crate::p2p_application_requests::ApplicationRequests::new();
            let node = P2pNode::new(
                PeerTable::new(
                    NeighborSettings {
                        max_neighbors: None,
                        max_latency_ms: None,
                    },
                    count,
                )
                .unwrap(),
                Default::default(),
            );
            let publication = RemotePublication::new(node.ping_payload());
            let selected = publication.selection();
            let remote =
                RemoteNodeInformation::start(client, view, state, node, publication, latency);
            (
                Self {
                    requests,
                    members,
                    selected,
                    _participation: participation,
                },
                remote,
            )
        }

        // Real application admission and correlation, with the response
        // supplied at the membership mailbox instead of a network connection.
        async fn receive(&mut self, expected_topic: &str) -> (Arc<Member>, String) {
            use crate::p2p_application_envelope::{self, InboundApplication};

            loop {
                let crate::p2p_application_requests::Command::Request(command) =
                    self.requests.commands.recv().await.unwrap()
                else {
                    panic!("expected application request");
                };
                let member = self
                    .members
                    .borrow()
                    .iter()
                    .find(|member| member.id == command.peer)
                    .cloned()
                    .unwrap();
                let outbound = self
                    .requests
                    .begin(command, Arc::clone(&member), "local")
                    .unwrap();
                let InboundApplication::Request { topic, .. } =
                    p2p_application_envelope::decode(&outbound.bytes).unwrap()
                else {
                    panic!("poller must send an application request");
                };
                if topic == expected_topic {
                    return (member, outbound.correlation);
                }
                self.requests
                    .failed(&outbound.correlation, io::ErrorKind::NotFound.into());
            }
        }
    }

    #[tokio::test]
    async fn closing_the_roster_removes_current_peer_metric_series() {
        let (_fixture, remote) = PollFixture::start(
            1,
            LatencySchedule {
                interval: Duration::from_secs(60),
                timeout: Duration::from_secs(1),
            },
        );
        let metrics = remote.metrics_reader();
        let current = metrics.snapshot().await;
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].id, "peer-00");
        assert!(current[0].active);
        assert_eq!(current[0].rtt_ms, None);

        remote.close().await.unwrap();
        assert!(metrics.snapshot().await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn information_poll_drains_a_bounded_round_across_a_second_tick() {
        use std::collections::BTreeSet;
        use tokio::time::{advance, timeout};

        const MEMBERS: usize = 12;
        let (mut fixture, remote) = PollFixture::start(
            MEMBERS,
            LatencySchedule {
                interval: Duration::from_secs(60),
                timeout: REQUEST_TIMEOUT,
            },
        );
        let start = Instant::now();
        let reply = include_str!("../../../../tools/java-oracles/p2p-node-information/wire.jsonl")
            .lines()
            .next()
            .unwrap();
        let mut visited = BTreeSet::new();
        for batch in 0..3 {
            let mut held = Vec::new();
            for _ in 0..MAX_IN_FLIGHT {
                let (member, correlation) =
                    timeout(Duration::from_millis(100), fixture.receive(TOPIC))
                        .await
                        .expect("each batch must fill all four places");
                assert!(
                    visited.insert(member.id.clone()),
                    "duplicate in the first round"
                );
                held.push((member, correlation));
            }
            assert!(matches!(
                fixture.requests.commands.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            advance(Duration::from_millis(1750)).await;
            remote.settings_source().sync_projection().await.unwrap();
            assert!(matches!(
                fixture.requests.commands.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            if batch == 2 {
                assert!(start.elapsed() > POLL_INTERVAL);
            }
            for (member, correlation) in held {
                let bytes = reply.replace("peer-a", &member.id);
                fixture
                    .requests
                    .complete(&correlation, &member, bytes.as_bytes());
            }
        }
        assert_eq!(visited.len(), MEMBERS);
        let mut observations = remote.observations.clone();
        timeout(
            Duration::from_millis(100),
            observations.wait_for(|peers| {
                peers.values().filter(|peer| peer.latest.is_some()).count() == MEMBERS
            }),
        )
        .await
        .expect("all first-round peers published")
        .expect("poller still running");
        assert!(
            timeout(Duration::from_millis(200), fixture.receive(TOPIC))
                .await
                .is_err(),
            "a tick elapsed during the first round must not enqueue another one"
        );

        advance(2 * POLL_INTERVAL - start.elapsed()).await;
        let (member, _) = timeout(Duration::from_millis(100), fixture.receive(TOPIC))
            .await
            .expect("next information round must start");
        assert!(visited.contains(&member.id));
        remote.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn information_round_discards_a_reply_from_a_retired_activation() {
        use axum::{
            body::{Body, to_bytes},
            http::Request,
            response::Response,
        };
        use serde_json::Value;
        use tokio::time::timeout;
        use tower::ServiceExt;

        const MEMBERS: usize = MAX_IN_FLIGHT + 1;
        const WATCHDOG: Duration = Duration::from_millis(100);
        let (mut fixture, remote) = PollFixture::start(
            MEMBERS,
            LatencySchedule {
                interval: Duration::from_secs(60),
                timeout: REQUEST_TIMEOUT,
            },
        );
        let wire = include_str!("../../../../tools/java-oracles/p2p-node-information/wire.jsonl")
            .lines()
            .next()
            .unwrap();
        let reply = |member: &Member| wire.replace("peer-a", &member.id);
        let started = Instant::now();
        let mut held = Vec::new();
        for _ in 0..MAX_IN_FLIGHT {
            held.push(timeout(WATCHDOG, fixture.receive(TOPIC)).await.unwrap());
        }
        let (peer, old_correlation) = held.pop().unwrap();
        let old_activation = remote.observations.borrow()[&peer.id].activation.unwrap();
        assert!(fixture.requests.commands.try_recv().is_err());

        let router = remote.route();
        let set_mode = |body: &'static str| {
            router.clone().oneshot(
                Request::put(format!("/v1/admin/p2p/peers/{}", peer.id))
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
        };
        let get_information = || {
            router.clone().oneshot(
                Request::get(format!("/v1/admin/p2p/peers/{}/information", peer.id))
                    .body(Body::empty())
                    .unwrap(),
            )
        };
        let json = |response: Response| async move {
            assert_eq!(response.status(), StatusCode::OK);
            serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 8192).await.unwrap())
                .unwrap()
        };
        assert_eq!(
            set_mode(r#"{"mode":"EXCLUDED"}"#).await.unwrap().status(),
            StatusCode::OK
        );
        assert!(remote.observations.borrow()[&peer.id].activation.is_none());
        assert_eq!(
            json(get_information().await.unwrap()).await["state"],
            "INACTIVE"
        );

        assert_eq!(
            set_mode(r#"{"mode":"FORCE_ACTIVE"}"#)
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let activation = remote.observations.borrow()[&peer.id].activation.unwrap();
        assert_ne!(activation, old_activation);
        fixture
            .requests
            .complete(&old_correlation, &peer, reply(&peer).as_bytes());

        // The fifth request cannot start until the poller has joined the old
        // reply. The other requests remain held and none reached its deadline.
        let (fifth, correlation) = timeout(WATCHDOG, fixture.receive(TOPIC)).await.unwrap();
        assert!(started.elapsed() < REQUEST_TIMEOUT);
        assert_ne!(fifth.id, peer.id);
        assert!(held.iter().all(|(held, _)| held.id != fifth.id));
        let missing = json(get_information().await.unwrap()).await;
        assert_eq!(missing["state"], "NOT_RECEIVED");
        assert_eq!(missing.get("information"), Some(&Value::Null));

        held.push((fifth, correlation));
        for (member, correlation) in held {
            fixture
                .requests
                .complete(&correlation, &member, reply(&member).as_bytes());
        }
        for _ in 0..MEMBERS {
            let (member, correlation) = timeout(POLL_INTERVAL + WATCHDOG, fixture.receive(TOPIC))
                .await
                .unwrap();
            let bytes = reply(&member).replace(r#""echo""#, r#""fresh-function""#);
            fixture
                .requests
                .complete(&correlation, &member, bytes.as_bytes());
        }
        let mut observations = remote.observations.clone();
        timeout(
            WATCHDOG,
            observations.wait_for(|peers| peers[&peer.id].latest.is_some()),
        )
        .await
        .expect("the next round must publish the reactivated peer")
        .unwrap();
        assert!(started.elapsed() >= POLL_INTERVAL);
        assert_eq!(observations.borrow()[&peer.id].activation, Some(activation));
        let current = json(get_information().await.unwrap()).await;
        assert_eq!(current["state"], "CURRENT");
        assert_eq!(
            current["information"]["functions"]["data"][0]["name"],
            "fresh-function"
        );
        remote.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn latency_poll_starts_new_rounds_after_a_peer_outlasts_the_interval() {
        use tokio::time::{advance, timeout};

        let ping_timeout = Duration::from_millis(300);
        let (mut fixture, remote) = PollFixture::start(
            2,
            LatencySchedule {
                interval: Duration::from_millis(50),
                timeout: ping_timeout,
            },
        );
        let pong = crate::p2p_latency::encode([1.0, 0.0, 0.0], 0.5);
        for round in 0..4 {
            let first = timeout(Duration::from_millis(100), fixture.receive(PING_TOPIC))
                .await
                .expect("first peer ping");
            let second = timeout(Duration::from_millis(100), fixture.receive(PING_TOPIC))
                .await
                .expect("second peer ping");
            let ((slow, _), (fast, correlation)) = if first.0.id == "peer-00" {
                (first, second)
            } else {
                (second, first)
            };
            assert_eq!(slow.id, "peer-00");
            assert_eq!(fast.id, "peer-01");
            fixture.requests.complete(&correlation, &fast, &pong);
            assert!(
                timeout(Duration::from_millis(200), fixture.receive(PING_TOPIC))
                    .await
                    .is_err(),
                "round {round}: the fast peer must not be pinged again while the slow reply is pending"
            );
            advance(ping_timeout - Duration::from_millis(200)).await;
            fixture.requests.expire();
        }
        remote.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn excluded_peer_leaves_the_consumer_roster_and_receives_no_endpoint_poll() {
        use axum::{body::Body, http::Request};
        use tokio::time::{advance, timeout};
        use tower::ServiceExt;

        let (mut fixture, remote) = PollFixture::start(
            2,
            LatencySchedule {
                interval: Duration::from_secs(60),
                timeout: REQUEST_TIMEOUT,
            },
        );
        let members = fixture.members.borrow().clone();
        let reply = |member: &Member| {
            Endpoint::new(&member.id, "fixture", "http://127.0.0.1:8080/invoke")
                .unwrap()
                .encode()
        };
        let bound = Duration::from_millis(100);
        for _ in 0..2 {
            let (member, correlation) = timeout(
                ENDPOINT_INTERVAL + bound,
                fixture.receive(p2p_endpoint::TOPIC),
            )
            .await
            .expect("both peers must announce endpoints while active");
            fixture
                .requests
                .complete(&correlation, &member, &reply(&member));
        }
        let mut observations = remote.observations.clone();
        timeout(
            bound,
            observations.wait_for(|peers| {
                peers
                    .values()
                    .filter(|peer| peer.endpoint.is_some())
                    .count()
                    == 2
            }),
        )
        .await
        .expect("both endpoints must be published")
        .expect("poller still running");

        // This is the live endpoint roster used to build the offload target set.
        let endpoints = remote.endpoint_reader();
        let ids = || {
            endpoints()
                .iter()
                .map(|endpoint| endpoint.node_id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(), ["peer-00", "peer-01"]);
        assert!(members.iter().all(|member| (fixture.selected)(member)));

        let routes = remote.route();
        let mode = |value| {
            routes.clone().oneshot(
                Request::put("/v1/admin/p2p/peers/peer-01")
                    .header("content-type", "application/json")
                    .body(Body::from(value))
                    .unwrap(),
            )
        };
        let response = mode(r#"{"mode":"EXCLUDED"}"#).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(ids(), ["peer-00"]);
        assert!((fixture.selected)(&members[0]));
        assert!(!(fixture.selected)(&members[1]));
        let outsider = Arc::new(Member {
            id: "unknown".into(),
            ..members[0].as_ref().clone()
        });
        assert!(!(fixture.selected)(&outsider));

        advance(ENDPOINT_INTERVAL).await;
        let (member, correlation) = timeout(bound, fixture.receive(p2p_endpoint::TOPIC))
            .await
            .expect("active peer must still be polled");
        assert_eq!(member.id, "peer-00");
        fixture
            .requests
            .complete(&correlation, &member, &reply(&member));
        assert!(
            timeout(bound, fixture.receive(p2p_endpoint::TOPIC))
                .await
                .is_err(),
            "the excluded peer must not get an endpoint request"
        );

        let response = mode(r#"{"mode":"AUTO"}"#).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!((fixture.selected)(&members[1]));
        assert_eq!(
            ids(),
            ["peer-00"],
            "the old endpoint must not reappear without a new announcement"
        );
        remote.close().await.unwrap();
    }

    #[test]
    fn endpoint_roster_requires_current_membership_and_expires_at_fifteen_seconds() {
        let mut table = PeerTable::new(
            NeighborSettings {
                max_neighbors: None,
                max_latency_ms: None,
            },
            2,
        )
        .unwrap();
        let member = Arc::new(Member {
            id: "peer".into(),
            address: "127.0.0.1:4201".into(),
            namespace: "default".into(),
            alias: None,
        });
        let members: Members = Arc::from([Arc::clone(&member)]);
        let mut peers = Peers::new();
        reconcile(&mut peers, &mut table, &members);
        let ticket = selected(&peers).next().unwrap();
        let now = Instant::now();
        let wire = b"1\npeer\nrun\nhttp://example.test/perform";
        assert!(observe_endpoint(&mut peers, &ticket, wire, now));
        assert!(!observe_endpoint(
            &mut peers,
            &ticket,
            b"1\nother\nrun\nhttp://example.test/other",
            now
        ));
        let current = selected_endpoints(&peers, &members, now + TTL - Duration::from_millis(1));
        assert_eq!(current[0].encode(), wire);
        assert!(selected_endpoints(&peers, &members, now + TTL).is_empty());
        let replacement: Members = Arc::from([Arc::new(member.as_ref().clone())]);
        assert!(selected_endpoints(&peers, &replacement, now).is_empty());
        reconcile(&mut peers, &mut table, &replacement);
        assert!(!observe_endpoint(&mut peers, &ticket, wire, now));
        assert!(selected_endpoints(&peers, &replacement, now).is_empty());
    }

    #[test]
    fn a_valid_ping_activates_a_measured_neighbor_under_the_configured_threshold() {
        let limits = NeighborSettings {
            max_neighbors: None,
            max_latency_ms: Some(50.0),
        };
        let mut node = P2pNode::new(PeerTable::new(limits, 2).unwrap(), Default::default());
        let member = Arc::new(Member {
            id: "peer".into(),
            address: "127.0.0.1:4201".into(),
            namespace: "default".into(),
            alias: None,
        });
        let mut peers = Peers::new();
        reconcile(&mut peers, node.peers_mut(), &Arc::from([member]));
        assert!(peers["peer"].activation.is_none());
        let target = node.peers().ping_target("peer").unwrap();
        assert!(
            !node.record_pong(&target, Duration::from_millis(10), b"malformed", || [
                1.0, 0.0, 0.0
            ])
        );
        assert!(!sync_activation(&mut peers, node.peers()));
        assert!(node.record_pong(
            &target,
            Duration::from_millis(10),
            &crate::p2p_latency::encode([1.0, 2.0, 3.0], 0.5),
            || unreachable!(),
        ));
        assert!(sync_activation(&mut peers, node.peers()));
        assert!(peers["peer"].activation.is_some());
    }

    #[test]
    fn observations_age_and_bad_or_replaced_peer_results_do_not_overwrite_them() {
        let fixture =
            include_str!("../../../../tools/java-oracles/p2p-node-information/wire.jsonl")
                .lines()
                .next()
                .unwrap();
        let now = Instant::now();
        let member = Arc::new(Member {
            id: "peer-a".into(),
            address: "127.0.0.1:4201".into(),
            namespace: "default".into(),
            alias: None,
        });
        let mut table = PeerTable::new(
            NeighborSettings {
                max_neighbors: None,
                max_latency_ms: None,
            },
            2,
        )
        .unwrap();
        let mut peers = Peers::new();
        reconcile(&mut peers, &mut table, &Arc::from([Arc::clone(&member)]));
        let ticket = Ticket {
            member,
            activation: peers["peer-a"].activation.unwrap(),
        };
        assert!(observe(&mut peers, &ticket, fixture.as_bytes(), now));
        assert!(!observe(
            &mut peers,
            &ticket,
            b"{}",
            now + Duration::from_secs(5)
        ));
        let observation = peers["peer-a"].latest.as_ref().unwrap();
        let received = observation.current(now).unwrap();
        let elapsed = observation.current(now + Duration::from_secs(5)).unwrap();
        assert_eq!(elapsed.sampled_at, received.sampled_at);
        assert_eq!(
            elapsed.functions.age_millis,
            received.functions.age_millis + 5_000
        );
        assert_eq!(
            elapsed.images.age_millis,
            received.images.age_millis + 5_000
        );
        let before_expiry = observation
            .current(now + TTL - Duration::from_millis(1))
            .unwrap();
        assert_eq!(
            before_expiry.functions.status,
            p2p_node_information::CategoryStatus::Unavailable
        );
        assert_eq!(
            before_expiry.functions.reason_code.as_deref(),
            Some("STALE")
        );
        assert!(before_expiry.functions.data.is_none());
        assert!(observation.current(now + TTL).is_none());
        let stale = RemoteResponse::from_peer("peer-a".into(), peers.get("peer-a"), now + TTL);
        assert!(matches!(stale.state, State::Stale));
        assert!(stale.information.is_none());

        let replacement = Arc::new(ticket.member.as_ref().clone());
        reconcile(&mut peers, &mut table, &Arc::from([replacement]));
        assert!(peers["peer-a"].latest.is_none());
        assert!(!observe(&mut peers, &ticket, fixture.as_bytes(), now));
    }
}
