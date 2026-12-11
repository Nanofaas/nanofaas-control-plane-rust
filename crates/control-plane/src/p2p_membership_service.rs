//! Serialized membership on the owned ScalaCube TCP transport.

#[cfg(any(offload_one_shot, all(test, unix)))]
use std::future::Future;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::pending,
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use rand::seq::IteratorRandom;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant as TokioInstant, sleep_until, timeout, timeout_at},
};

use crate::{
    java_text::java_is_blank,
    p2p_api::Endpoint,
    p2p_application_envelope::{self, ApplicationMessage, InboundApplication},
    p2p_application_requests::{
        self, ApplicationClient, ApplicationRequests, Command, OutboundRequest, OutboundSend,
    },
    p2p_endpoint::ApplicationEndpoint,
    p2p_failure_probe::{FailureProbe, PROBE_INTERVAL, ProbeResult, Step},
    p2p_failure_relay::FailureRelay,
    p2p_gossip_rounds::{FANOUT, GossipRounds},
    p2p_membership_bootstrap::{MembershipBootstrap, MetadataOutcome},
    p2p_membership_sync::{
        self as membership, MAX_RECORDS, Member, MemberStatus, MembershipRecord, MembershipSync,
        SyncKind,
        detector::{self, AckType, DetectorMessage, Kind},
        gossip::{self, Gossip, MembershipGossip},
        metadata::{self, MetadataEnvelope, Payload},
    },
    p2p_transport::{self, FRAME_TIMEOUT, PeerTransport},
};

const SYNC_INTERVAL: Duration = Duration::from_secs(3);
const REJOIN_TIMEOUT: Duration = Duration::from_secs(15);

const APPLICATION_REPLY_LIMIT: usize = 4;
type ApplicationResponse = Arc<dyn Fn(&Arc<Member>) -> Option<Vec<u8>> + Send + Sync>;

#[cfg(any(offload_one_shot, all(test, unix)))]
pub(crate) type ReplyFuture = std::pin::Pin<Box<dyn Future<Output = Vec<u8>> + Send>>;
#[cfg(any(offload_one_shot, all(test, unix)))]
type PrepareReply = Box<dyn Fn(&Arc<Member>, &[u8]) -> Option<ReplyFuture> + Send + Sync>;

enum ApplicationHandler {
    Immediate {
        payload_size: Option<usize>,
        response: ApplicationResponse,
    },
    #[cfg(any(offload_one_shot, all(test, unix)))]
    Deferred {
        prepare: PrepareReply,
        timeout: Duration,
    },
}

enum ApplicationReply {
    Immediate {
        member: Arc<Member>,
        response: ApplicationResponse,
    },
    #[cfg(any(offload_one_shot, all(test, unix)))]
    Deferred {
        reply: ReplyFuture,
        timeout: Duration,
    },
    #[cfg(feature = "p2p-discovery")]
    Subscribed(crate::p2p_api::SubscriptionFuture),
}

impl ApplicationReply {
    async fn resolve(self) -> Option<Vec<u8>> {
        match self {
            Self::Immediate { member, response } => response(&member),
            #[cfg(any(offload_one_shot, all(test, unix)))]
            Self::Deferred {
                reply,
                timeout: budget,
            } => timeout(budget, reply).await.ok(),
            #[cfg(feature = "p2p-discovery")]
            Self::Subscribed(reply) => reply.await.ok(),
        }
    }
}

pub(crate) struct ApplicationRoute {
    topic: &'static str,
    handler: ApplicationHandler,
}

impl ApplicationRoute {
    #[cfg(feature = "p2p-discovery")]
    pub(crate) fn topic(&self) -> &'static str {
        self.topic
    }

    pub(crate) fn new(
        topic: &'static str,
        payload_size: Option<usize>,
        response: impl Fn(&Arc<Member>) -> Option<Vec<u8>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            topic,
            handler: ApplicationHandler::Immediate {
                payload_size,
                response: Arc::new(response),
            },
        }
    }

    #[cfg(any(offload_one_shot, all(test, unix)))]
    pub(crate) fn deferred(
        topic: &'static str,
        timeout: Duration,
        prepare: impl Fn(&Arc<Member>, &[u8]) -> Option<ReplyFuture> + Send + Sync + 'static,
    ) -> Self {
        Self {
            topic,
            handler: ApplicationHandler::Deferred {
                prepare: Box::new(prepare),
                timeout,
            },
        }
    }

    fn prepare(&self, member: &Arc<Member>, payload: &[u8]) -> Option<ApplicationReply> {
        match &self.handler {
            ApplicationHandler::Immediate {
                payload_size,
                response,
            } => {
                if payload_size.is_some_and(|size| size != payload.len()) {
                    return None;
                }
                Some(ApplicationReply::Immediate {
                    member: Arc::clone(member),
                    response: Arc::clone(response),
                })
            }
            #[cfg(any(offload_one_shot, all(test, unix)))]
            ApplicationHandler::Deferred { prepare, timeout } => Some(ApplicationReply::Deferred {
                reply: prepare(member, payload)?,
                timeout: *timeout,
            }),
        }
    }
}

pub(crate) struct ApplicationResponder {
    routes: Vec<ApplicationRoute>,
    permits: Arc<Semaphore>,
    #[cfg(feature = "p2p-discovery")]
    subscriptions: Option<Arc<crate::p2p_messaging::Subscriptions>>,
}

impl ApplicationResponder {
    pub(crate) fn new(routes: Vec<ApplicationRoute>) -> Self {
        Self {
            routes,
            permits: Arc::new(Semaphore::new(APPLICATION_REPLY_LIMIT)),
            #[cfg(feature = "p2p-discovery")]
            subscriptions: None,
        }
    }

    #[cfg(feature = "p2p-discovery")]
    pub(crate) fn with_subscriptions(
        mut self,
        subscriptions: Arc<crate::p2p_messaging::Subscriptions>,
    ) -> Self {
        self.subscriptions = Some(subscriptions);
        self
    }

    fn prepare(
        &self,
        topic: &str,
        member: &Arc<Member>,
        payload: &[u8],
    ) -> Option<ApplicationReply> {
        if let Some(route) = self.routes.iter().find(|route| topic == route.topic) {
            return route.prepare(member, payload);
        }
        #[cfg(feature = "p2p-discovery")]
        if let Some(subscriptions) = self.subscriptions.as_ref() {
            return subscriptions
                .prepare(topic, member, payload)
                .map(ApplicationReply::Subscribed);
        }
        None
    }
}

/// Participation transition applied by the membership owner. The admin state
/// route serializes requests with configuration changes and reads the same
/// owner, so this value has no separate lifecycle authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ParticipationState {
    Active,
    Isolated,
    Left,
}

struct ParticipationCommand {
    state: ParticipationState,
    applied: oneshot::Sender<io::Result<()>>,
}

enum ParticipationRequest {
    Set(ParticipationCommand),
    Get(oneshot::Sender<ParticipationState>),
}

/// Cloneable seam into the membership owner's participation mailbox. The
/// membership runtime hands it to the admin owner so transitions and reads
/// share the owner's serialization order.
#[derive(Clone)]
pub(crate) struct ParticipationHandle {
    requests: mpsc::Sender<ParticipationRequest>,
}

impl ParticipationHandle {
    pub(crate) async fn set(&self, state: ParticipationState) -> io::Result<()> {
        let (applied, confirmation) = oneshot::channel();
        self.requests
            .send(ParticipationRequest::Set(ParticipationCommand {
                state,
                applied,
            }))
            .await
            .map_err(|_| owner_closed())?;
        confirmation.await.map_err(|_| owner_closed())?
    }

    pub(crate) async fn get(&self) -> io::Result<ParticipationState> {
        let (reply, result) = oneshot::channel();
        self.requests
            .send(ParticipationRequest::Get(reply))
            .await
            .map_err(|_| owner_closed())?;
        result.await.map_err(|_| owner_closed())
    }
}

fn owner_closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "P2P membership owner closed")
}

/// Immutable application incarnation published by the membership owner. The
/// runtime keeps the receiver; the owner is the only writer, so the endpoint
/// wire responder and offload readers share one lifecycle source.
pub(crate) struct ApplicationEndpointPublication {
    endpoint: ApplicationEndpoint,
    state: watch::Sender<Option<Arc<Endpoint>>>,
}

impl ApplicationEndpointPublication {
    pub(crate) fn new(
        endpoint: ApplicationEndpoint,
    ) -> (Self, watch::Receiver<Option<Arc<Endpoint>>>) {
        let (state, receiver) = watch::channel(None);
        (Self { endpoint, state }, receiver)
    }

    fn publish(&self) {
        self.state.send_replace(Some(self.endpoint.snapshot()));
    }

    fn clear(&self) {
        self.state.send_replace(None);
    }
}

pub(crate) struct MembershipService {
    #[cfg(test)]
    address: SocketAddr,
    members: watch::Receiver<Arc<[Arc<Member>]>>,
    participation_states: watch::Receiver<ParticipationState>,
    client: ApplicationClient,
    participation: ParticipationHandle,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<io::Result<()>>,
}

impl MembershipService {
    #[cfg(test)]
    pub(crate) async fn start(
        bind: SocketAddr,
        local: Member,
        seeds: Vec<String>,
        capacity: usize,
    ) -> io::Result<Self> {
        Self::start_with_host(bind, local, seeds, capacity, None, None).await
    }

    #[cfg(test)]
    pub(crate) async fn start_with_host(
        bind: SocketAddr,
        local: Member,
        seeds: Vec<String>,
        capacity: usize,
        advertised_host: Option<&str>,
        application: Option<ApplicationResponder>,
    ) -> io::Result<Self> {
        Self::start_with_host_and_publication(
            bind,
            local,
            seeds,
            capacity,
            advertised_host,
            application,
            None,
        )
        .await
    }

    pub(crate) async fn start_with_host_and_publication(
        bind: SocketAddr,
        mut local: Member,
        seeds: Vec<String>,
        capacity: usize,
        advertised_host: Option<&str>,
        application: Option<ApplicationResponder>,
        application_session: Option<ApplicationEndpointPublication>,
    ) -> io::Result<Self> {
        if capacity >= MAX_RECORDS || java_is_blank(&local.id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid P2P identity or capacity",
            ));
        }
        if local.address.is_empty() && bind.ip().is_unspecified() && advertised_host.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "missing advertised P2P address",
            ));
        }
        let transport = PeerTransport::bind(bind, capacity).await?;
        let address = transport.address();
        if let Some(host) = advertised_host {
            local.address = match host.parse::<std::net::IpAddr>() {
                Ok(ip) => SocketAddr::new(ip, address.port()).to_string(),
                Err(_) => format!("{host}:{}", address.port()),
            };
        } else if local.address.is_empty() {
            local.address = address.to_string();
        }
        let seeds = seeds
            .into_iter()
            .filter(|seed| seed != &local.address)
            .collect();
        let local = Arc::new(MembershipRecord {
            member: Arc::new(local),
            status: MemberStatus::Alive,
            incarnation: 0,
        });
        let (shutdown, stop) = oneshot::channel();
        let (publisher, members) = watch::channel::<Arc<[Arc<Member>]>>(Arc::from([]));
        let (client, requests) = ApplicationRequests::new();
        let (participation, participation_commands) = mpsc::channel(1);
        let (participation_states, participation_view) = watch::channel(ParticipationState::Active);
        let owner = Owner {
            transport,
            bootstrap: MembershipBootstrap::new(local, capacity),
            relay: FailureRelay::new(capacity),
            probes: FailureProbe::new(Instant::now()),
            gossip: GossipRounds::new(capacity),
            confirmed: BTreeMap::new(),
            suspicions: BTreeMap::new(),
            publisher,
            participation_states,
            application,
            application_session,
            requests,
            participation: participation_commands,
            state: ParticipationState::Active,
            capacity,
        };
        // The transport bind above is the first successful join, so publish its
        // session before the owner starts admitting peers.
        owner.publish_application_session();
        let task = tokio::spawn(owner.run(seeds, stop));
        Ok(Self {
            #[cfg(test)]
            address,
            members,
            participation_states: participation_view,
            client,
            participation: ParticipationHandle {
                requests: participation,
            },
            shutdown: Some(shutdown),
            task,
        })
    }

    #[cfg(test)]
    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Arc<[Arc<Member>]>> {
        self.members.clone()
    }

    /// Latest lifecycle state published by the membership owner after a
    /// transition. The admin owner serializes the commands that produce it.
    pub(crate) fn participation(&self) -> watch::Receiver<ParticipationState> {
        self.participation_states.clone()
    }

    pub(crate) fn participation_handle(&self) -> ParticipationHandle {
        self.participation.clone()
    }

    pub(crate) fn application_client(&self) -> ApplicationClient {
        self.client.clone()
    }

    /// Apply a participation transition in the owning membership task. The
    /// acknowledgement makes isolation/reentry observable to the caller.
    #[cfg(test)]
    pub(crate) async fn set_participation(&self, state: ParticipationState) -> io::Result<()> {
        self.participation.set(state).await
    }

    pub(crate) async fn close(mut self) -> io::Result<()> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        (&mut self.task).await.map_err(io::Error::other)?
    }
}

impl Drop for MembershipService {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Owner {
    transport: PeerTransport,
    bootstrap: MembershipBootstrap,
    relay: FailureRelay,
    probes: FailureProbe,
    gossip: GossipRounds,
    confirmed: BTreeMap<String, Arc<MembershipRecord>>,
    suspicions: BTreeMap<String, Instant>,
    publisher: watch::Sender<Arc<[Arc<Member>]>>,
    participation_states: watch::Sender<ParticipationState>,
    application: Option<ApplicationResponder>,
    application_session: Option<ApplicationEndpointPublication>,
    requests: ApplicationRequests,
    participation: mpsc::Receiver<ParticipationRequest>,
    state: ParticipationState,
    capacity: usize,
}

enum Message {
    Sync(MembershipSync),
    Metadata(MetadataEnvelope),
    Detector(DetectorMessage),
    Gossip(Arc<[u8]>),
    ApplicationRequest(OutboundRequest),
    ApplicationReply {
        sender: String,
        correlation: Option<String>,
        reply: ApplicationReply,
        permit: OwnedSemaphorePermit,
    },
}

type Outbound = (String, Message);

enum SendFailure {
    Probe(String),
    Request(String, io::Error),
}

impl Owner {
    async fn run(mut self, seeds: Vec<String>, mut stop: oneshot::Receiver<()>) -> io::Result<()> {
        let mut sends = JoinSet::new();
        let mut outgoing = VecDeque::new();
        let mut initial_seeds = seeds.as_slice();
        let mut next_sync = Instant::now() + SYNC_INTERVAL;
        let mut rejoining: Option<(ParticipationCommand, Instant)> = None;

        let graceful = loop {
            if let Some((command, _)) = rejoining.take_if(|(_, deadline)| {
                seeds.is_empty() || !self.confirmed.is_empty() || Instant::now() >= *deadline
            }) {
                self.apply_participation(command, &mut outgoing, &mut sends, &seeds)
                    .await;
            }
            self.expire_suspicions(Instant::now());
            self.requests.expire();
            while self.state == ParticipationState::Active && sends.len() < self.capacity {
                let now = Instant::now();
                let next = outgoing.pop_front().or_else(|| {
                    self.next_control_message(&seeds, &mut initial_seeds, &mut next_sync, now)
                });
                let Some((address, message)) = next else {
                    outgoing.extend(self.next_gossip_round(now));
                    if !outgoing.is_empty() {
                        continue;
                    }
                    match self
                        .probes
                        .poll(self.bootstrap.local_member(), &self.confirmed, now)
                    {
                        Some(Step::Send(requests)) => outgoing.extend(
                            requests
                                .into_iter()
                                .map(|(address, message)| (address, Message::Detector(message))),
                        ),
                        Some(Step::Completed(result)) => {
                            outgoing.extend(self.apply_probe(result, now))
                        }
                        None => break,
                    }
                    continue;
                };
                sends.spawn(async move {
                    if let Message::ApplicationRequest(request) = message {
                        let OutboundRequest {
                            correlation,
                            bytes,
                            deadline,
                            permit: _permit,
                        } = request;
                        let result = timeout_at(deadline, p2p_transport::send(&address, &bytes))
                            .await
                            .unwrap_or_else(|_| {
                                Err(io::Error::new(
                                    io::ErrorKind::TimedOut,
                                    "P2P send timed out",
                                ))
                            });
                        return result
                            .err()
                            .map(|error| SendFailure::Request(correlation, error));
                    }
                    let direct = match &message {
                        Message::Detector(ping)
                            if ping.kind == Kind::Ping && ping.original_issuer.is_none() =>
                        {
                            Some(ping.correlation.clone())
                        }
                        _ => None,
                    };
                    let result: io::Result<()> = async {
                        let bytes = match message {
                            Message::ApplicationRequest(_) => unreachable!(),
                            Message::Sync(message) => membership::encode(&message)?,
                            Message::Metadata(message) => metadata::encode(&message)?,
                            Message::Detector(message) => detector::encode(&message)?,
                            Message::ApplicationReply {
                                sender,
                                correlation,
                                reply,
                                permit: _permit,
                            } => {
                                let Some(reply) = reply.resolve().await else {
                                    return Ok(());
                                };
                                let Some(correlation) = correlation else {
                                    return Ok(());
                                };
                                let bytes = p2p_application_envelope::encode(
                                    &sender,
                                    ApplicationMessage::Response {
                                        correlation: &correlation,
                                    },
                                    &reply,
                                )?;
                                return p2p_transport::send(&address, &bytes).await;
                            }
                            Message::Gossip(bytes) => {
                                return p2p_transport::send(&address, &bytes).await;
                            }
                        };
                        p2p_transport::send(&address, &bytes).await
                    }
                    .await;
                    result.err().and(direct).map(SendFailure::Probe)
                });
            }

            let deadline = if self.state != ParticipationState::Active {
                None
            } else {
                self.bootstrap
                    .next_deadline(!initial_seeds.is_empty())
                    .into_iter()
                    .chain(self.probes.deadline(!self.confirmed.is_empty()))
                    .chain(self.gossip.deadline())
                    .chain(
                        (initial_seeds.is_empty()
                            && (!seeds.is_empty() || !self.confirmed.is_empty()))
                        .then_some(next_sync),
                    )
                    .min()
            };
            let suspicion_deadline = if self.state != ParticipationState::Active {
                None
            } else {
                self.suspicions.values().copied().min()
            };
            tokio::select! {
                biased;
                signal = &mut stop => break signal.is_ok(),
                Some(request) = self.participation.recv(), if rejoining.is_none() => {
                    match request {
                        ParticipationRequest::Get(reply) => {
                            let _ = reply.send(self.state);
                        }
                        ParticipationRequest::Set(command) => {
                            let must_rejoin = matches!(
                                (self.state, command.state),
                                (ParticipationState::Isolated, ParticipationState::Left)
                                    | (ParticipationState::Left, ParticipationState::Isolated)
                            );
                            if must_rejoin {
                                // Drive a real join through the same bounded protocol loop.
                                // Keep the command until confirmation or the join deadline.
                                match self.rejoin(&mut outgoing, &mut sends).await {
                                    Ok(()) => {
                                        initial_seeds = &seeds;
                                        next_sync = Instant::now() + SYNC_INTERVAL;
                                        rejoining =
                                            Some((command, Instant::now() + REJOIN_TIMEOUT));
                                    }
                                    Err(error) => {
                                        let _ = command.applied.send(Err(error));
                                    }
                                }
                            } else if self
                                .apply_participation(command, &mut outgoing, &mut sends, &seeds)
                                .await
                            {
                                initial_seeds = &seeds;
                                next_sync = Instant::now() + SYNC_INTERVAL;
                            }
                        }
                    }
                }
                _ = wait_for_deadline(rejoining.as_ref().map(|(_, deadline)| *deadline)) => {}
                joined = sends.join_next(), if !sends.is_empty() => {
                    match joined {
                        Some(Ok(Some(SendFailure::Probe(correlation)))) => {
                            self.probes.send_failed(&correlation, Instant::now());
                        }
                        Some(Ok(Some(SendFailure::Request(correlation, error)))) => {
                            self.requests.failed(&correlation, error);
                        }
                        _ => {}
                    }
                }
                _ = p2p_application_requests::wait_until(self.requests.deadline()) => {}
                _ = self.requests.canceled.notified() => {}
                _ = wait_for_deadline(suspicion_deadline) => {}
                _ = wait_for_deadline(deadline), if sends.len() < self.capacity => {}
                Some(command) = self.requests.commands.recv(), if outgoing.is_empty() && sends.len() < self.capacity => {
                    if self.state != ParticipationState::Active || rejoining.is_some() {
                        command.unavailable();
                    } else {
                        let sender = &self.bootstrap.local_member().address;
                        match command {
                            Command::Request(command) => {
                                let member = self.confirmed.get(&command.peer)
                                    .filter(|record| record.status != MemberStatus::Leaving)
                                    .map(|record| Arc::clone(&record.member));
                                if let Some(member) = member {
                                    let address = member.address.clone();
                                    if let Some(request) = self.requests.begin(command, member, sender) {
                                        outgoing.push_back((address, Message::ApplicationRequest(request)));
                                    }
                                } else {
                                    command.unknown_peer();
                                }
                            }
                            Command::Send(command) => {
                                let confirmed = self.confirmed.values()
                                    .filter(|record| record.status != MemberStatus::Leaving)
                                    .map(|record| &record.member);
                                if let Some(send) = command.prepare(confirmed, sender) {
                                    sends.spawn(async move {
                                        send_application_message(send).await;
                                        None
                                    });
                                }
                            }
                        }
                    }
                }
                frame = self.transport.receive(), if self.transport.is_bound() && outgoing.is_empty() => {
                    let Some(frame) = frame else { break false; };
                    if self.state == ParticipationState::Active {
                        outgoing = self.receive(&frame, Instant::now());
                    }
                }
            }
        };

        self.clear_application_session();
        sends.shutdown().await;
        self.requests.close();
        let departure = if graceful && self.state == ParticipationState::Active {
            let attempted_seeds = &seeds[..seeds.len() - initial_seeds.len()];
            self.announce_departure(attempted_seeds).await
        } else {
            Ok(())
        };
        let listener = self.transport.close().await;
        departure.and(listener)
    }

    async fn apply_participation(
        &mut self,
        command: ParticipationCommand,
        outgoing: &mut VecDeque<Outbound>,
        sends: &mut JoinSet<Option<SendFailure>>,
        seeds: &[String],
    ) -> bool {
        let result = self.transition(command.state, outgoing, sends, seeds).await;
        let resumed = matches!(&result, Ok(true));
        let _ = command.applied.send(result.map(|_| ()));
        resumed
    }

    async fn transition(
        &mut self,
        target: ParticipationState,
        outgoing: &mut VecDeque<Outbound>,
        sends: &mut JoinSet<Option<SendFailure>>,
        seeds: &[String],
    ) -> io::Result<bool> {
        if target == self.state {
            return Ok(false);
        }
        match target {
            ParticipationState::Active => {
                self.rejoin(outgoing, sends).await?;
                Ok(true)
            }
            ParticipationState::Isolated => {
                self.enter_isolated(outgoing, sends).await?;
                Ok(false)
            }
            ParticipationState::Left => {
                self.enter_left(outgoing, sends, seeds).await?;
                Ok(false)
            }
        }
    }

    /// Rebind or un-isolate, then renew the incarnation and admit peers again.
    /// Old observations cannot come back if watch readers skip a value.
    async fn rejoin(
        &mut self,
        outgoing: &mut VecDeque<Outbound>,
        sends: &mut JoinSet<Option<SendFailure>>,
    ) -> io::Result<()> {
        match self.state {
            ParticipationState::Isolated => self.transport.set_isolated(false).await?,
            ParticipationState::Left => self.transport.rebind().await?,
            ParticipationState::Active => unreachable!("same-state transitions return early"),
        }
        outgoing.clear();
        sends.shutdown().await;
        self.requests.suspend();
        self.reset_membership(self.bootstrap.local_record().incarnation.wrapping_add(1));
        // Clear the previous roster before the owner becomes visible as ACTIVE;
        // the projection must never reactivate a peer from the old session.
        self.publish_members();
        self.state = ParticipationState::Active;
        self.publish_participation();
        self.publish_application_session();
        Ok(())
    }

    async fn enter_isolated(
        &mut self,
        outgoing: &mut VecDeque<Outbound>,
        sends: &mut JoinSet<Option<SendFailure>>,
    ) -> io::Result<()> {
        self.transport.set_isolated(true).await?;
        self.clear_application_session();
        outgoing.clear();
        sends.shutdown().await;
        self.requests.suspend();
        self.reset_membership(self.bootstrap.local_record().incarnation.wrapping_add(1));
        self.state = ParticipationState::Isolated;
        // Publish the lifecycle state before the empty membership snapshot so
        // the roster projection keeps the last known rows inactive.
        self.publish_participation();
        self.publish_members();
        Ok(())
    }

    /// Announce a voluntary departure and release the listener.
    async fn enter_left(
        &mut self,
        outgoing: &mut VecDeque<Outbound>,
        sends: &mut JoinSet<Option<SendFailure>>,
        seeds: &[String],
    ) -> io::Result<()> {
        self.clear_application_session();
        outgoing.clear();
        sends.shutdown().await;
        self.requests.suspend();
        let departure_incarnation = self.bootstrap.local_record().incarnation.wrapping_add(1);
        let departure = self.announce_departure(seeds).await;
        // A later rejoin must supersede the announced departure incarnation.
        self.state = ParticipationState::Left;
        self.reset_membership(departure_incarnation);
        // LEFT removes the known roster rows in the projection.
        self.publish_participation();
        self.publish_members();
        let listener = self.transport.close_listener().await;
        departure.and(listener)
    }

    fn reset_membership(&mut self, incarnation: i32) {
        let mut local = (**self.bootstrap.local_record()).clone();
        local.incarnation = incarnation;
        self.bootstrap = MembershipBootstrap::new(Arc::new(local), self.capacity);
        self.relay = FailureRelay::new(self.capacity);
        self.probes = FailureProbe::new(Instant::now());
        self.gossip.clear();
        self.confirmed.clear();
        self.suspicions.clear();
    }

    async fn announce_departure(&mut self, attempted_seeds: &[String]) -> io::Result<()> {
        let confirmed = self
            .confirmed
            .values()
            .filter(|record| record.status != MemberStatus::Leaving)
            .map(|record| &record.member.address);
        let mut destinations = BTreeSet::new();
        // A seed can publish us before we finish admitting it.
        for address in confirmed.chain(attempted_seeds) {
            destinations.insert(address);
            if destinations.len() == self.capacity {
                break;
            }
        }
        if destinations.is_empty() {
            return Ok(());
        }
        let record = self.bootstrap.departure();
        let entry = self
            .gossip
            .originate(&self.bootstrap.local_member().id, record);
        let bytes = self.encode_gossip(vec![entry])?;
        let mut sends = JoinSet::new();
        // Every send shares the same encoded frame.
        for destination in destinations {
            let address = destination.clone();
            let bytes = Arc::clone(&bytes);
            sends.spawn(async move {
                let _ = p2p_transport::send(&address, &bytes).await;
            });
        }
        let _ = timeout(FRAME_TIMEOUT, async {
            while sends.join_next().await.is_some() {}
        })
        .await;
        sends.shutdown().await;
        Ok(())
    }

    fn next_control_message(
        &mut self,
        seeds: &[String],
        initial_seeds: &mut &[String],
        next_sync: &mut Instant,
        now: Instant,
    ) -> Option<Outbound> {
        if let Some((address, ack)) = self.bootstrap.take_sync_ack(&self.confirmed, now) {
            return Some((address, Message::Sync(ack)));
        }
        if let Some((address, remaining)) = initial_seeds.split_first() {
            let sync = self.bootstrap.sync(&self.confirmed, now)?;
            *initial_seeds = remaining;
            return Some((address.clone(), Message::Sync(sync)));
        }
        if now < *next_sync {
            return None;
        }
        *next_sync = now + SYNC_INTERVAL;
        let addresses: BTreeSet<_> = seeds
            .iter()
            .chain(self.confirmed.values().map(|record| &record.member.address))
            .collect();
        let address = addresses.into_iter().choose(&mut rand::rng())?;
        let sync = self.bootstrap.sync(&self.confirmed, now)?;
        Some((address.clone(), Message::Sync(sync)))
    }

    fn receive(&mut self, frame: &[u8], now: Instant) -> VecDeque<Outbound> {
        if let Ok(sync) = membership::decode(frame) {
            let previous_incarnation = self.bootstrap.local_record().incarnation;
            let requests = match sync.kind {
                SyncKind::Sync => self.bootstrap.receive_sync(sync, &self.confirmed, now),
                SyncKind::Ack => self.bootstrap.acknowledge(sync, &self.confirmed, now),
            };
            self.gossip_refutation(previous_incarnation, now);
            // Multiple records about one peer can supersede an earlier request in this batch.
            let mut latest = BTreeMap::new();
            for request in requests {
                if let Payload::Request(target) = &request.payload {
                    latest.insert(
                        target.id.clone(),
                        (target.address.clone(), Message::Metadata(request)),
                    );
                }
            }
            return latest.into_values().collect();
        }

        if let Ok(message) = metadata::decode(frame) {
            let sender = message.sender.clone();
            match self.bootstrap.metadata(message, &self.confirmed, now) {
                Some(MetadataOutcome::Reply(reply)) => {
                    return VecDeque::from([(sender, Message::Metadata(reply))]);
                }
                Some(MetadataOutcome::Admitted(record, source))
                    if self.publish(Arc::clone(&record)) =>
                {
                    match source {
                        Some(entry) => self.queue_gossip(entry, now),
                        None => self.queue_local_gossip(record, now),
                    }
                }
                Some(MetadataOutcome::Admitted(..)) | None => {}
            }
        } else if let Ok(message) = detector::decode(frame) {
            let local = self.bootstrap.local_member();
            let outbound = match message.kind {
                Kind::Ping => {
                    let outcome = if message.to.id == local.id {
                        AckType::DestOk
                    } else {
                        AckType::DestGone
                    };
                    let address = message.from.address.clone();
                    Some((
                        address,
                        DetectorMessage {
                            sender: local.address.clone(),
                            kind: Kind::Ack(outcome),
                            ..message
                        },
                    ))
                }
                Kind::PingReq => self.relay.forward(local, message, now),
                Kind::Ack(_) if message.original_issuer.is_some() => {
                    self.relay.complete(local, message, now)
                }
                Kind::Ack(_) => {
                    let result = self
                        .probes
                        .acknowledge(local, &self.confirmed, &message, now);
                    return result
                        .and_then(|result| self.apply_probe(result, now))
                        .into_iter()
                        .collect();
                }
            };
            return outbound
                .into_iter()
                .map(|(address, message)| (address, Message::Detector(message)))
                .collect();
        } else if let Ok(message) = gossip::decode(frame) {
            return self.receive_gossip(message, now);
        }
        let reply = match p2p_application_envelope::decode(frame) {
            Ok(InboundApplication::Response {
                sender,
                correlation,
                payload,
            }) => {
                if let Some(member) = self.confirmed.values().find(|peer| {
                    peer.status != MemberStatus::Leaving && peer.member.address == sender
                }) {
                    self.requests
                        .complete(&correlation, &member.member, payload);
                }
                None
            }
            Ok(InboundApplication::Request {
                sender,
                topic,
                correlation,
                payload,
            }) if !correlation.is_empty() => {
                self.application_reply(sender, &topic, Some(correlation), payload)
            }
            Ok(InboundApplication::Send {
                sender,
                topic,
                payload,
            }) => self.application_reply(sender, &topic, None, payload),
            _ => None,
        };
        reply.into_iter().collect()
    }

    fn application_reply(
        &self,
        sender: String,
        topic: &str,
        correlation: Option<String>,
        payload: &[u8],
    ) -> Option<Outbound> {
        let handler = self.application.as_ref()?;
        let peer = self
            .confirmed
            .values()
            .find(|peer| peer.status != MemberStatus::Leaving && peer.member.address == sender)?;
        let permit = Arc::clone(&handler.permits).try_acquire_owned().ok()?;
        let reply = handler.prepare(topic, &peer.member, payload)?;
        Some((
            peer.member.address.clone(),
            Message::ApplicationReply {
                sender: self.bootstrap.local_member().address.clone(),
                correlation,
                reply,
                permit,
            },
        ))
    }

    fn receive_gossip(&mut self, message: MembershipGossip, now: Instant) -> VecDeque<Outbound> {
        let previous_incarnation = self.bootstrap.local_record().incarnation;
        self.bootstrap
            .refute_local(message.entries.iter().map(|entry| &entry.record));
        self.gossip_refutation(previous_incarnation, now);
        let mut metadata = BTreeMap::new();
        let mut accepted = Vec::new();
        let mut visible_changed = false;
        for entry in message.entries {
            let record = &entry.record;
            let id = &record.member.id;
            let previous = self.confirmed.get(id);
            if record.status == MemberStatus::Alive {
                let target = Arc::clone(&record.member);
                if let Some(request) =
                    self.bootstrap
                        .request_gossip_metadata(entry, previous.map(Arc::as_ref), now)
                {
                    metadata.insert(
                        target.id.clone(),
                        (target.address.clone(), Message::Metadata(request)),
                    );
                }
                continue;
            }

            // Status-only updates must keep the metadata-confirmed address and identity.
            let Some(previous) = previous.filter(|previous| {
                previous.member.address == record.member.address
                    && previous.member.namespace == record.member.namespace
            }) else {
                continue;
            };
            match record.status {
                MemberStatus::Leaving
                    if previous.status != MemberStatus::Leaving
                        && record.overrides(Some(previous)) =>
                {
                    let leaving = Arc::new(MembershipRecord {
                        member: Arc::clone(&previous.member),
                        ..(**record).clone()
                    });
                    self.mark_with_deadline(leaving, now);
                    self.bootstrap.discard_metadata(id);
                    metadata.remove(id);
                    visible_changed = true;
                }
                MemberStatus::Dead => {
                    visible_changed |= self.withdraw(id);
                    metadata.remove(id);
                }
                MemberStatus::Suspect
                    if previous.status != MemberStatus::Leaving
                        && record.overrides(Some(previous)) =>
                {
                    let suspected = Arc::new(MembershipRecord {
                        member: Arc::clone(&previous.member),
                        ..(**record).clone()
                    });
                    self.mark_with_deadline(suspected, now);
                }
                _ => continue,
            }
            self.gossip.discard(id);
            accepted.push(entry);
        }
        if visible_changed {
            self.publish_members();
        }
        let mut outgoing: VecDeque<_> = metadata.into_values().collect();
        if !accepted.is_empty() {
            outgoing.extend(self.forward_gossip(&message.sender, &message.from, accepted));
        }
        outgoing
    }

    fn forward_gossip(&self, sender: &str, from: &str, entries: Vec<Gossip>) -> Vec<Outbound> {
        let destinations: BTreeSet<_> = self
            .confirmed
            .values()
            .filter(|record| {
                record.status != MemberStatus::Leaving
                    && record.member.id != from
                    && record.member.address != sender
            })
            .map(|record| &record.member.address)
            .collect();
        if destinations.is_empty() {
            return Vec::new();
        }
        let Ok(bytes) = self.encode_gossip(entries) else {
            return Vec::new();
        };
        destinations
            .into_iter()
            .map(|address| (address.clone(), Message::Gossip(Arc::clone(&bytes))))
            .collect()
    }

    fn encode_gossip(&self, entries: Vec<Gossip>) -> io::Result<Arc<[u8]>> {
        let local = self.bootstrap.local_member();
        gossip::encode(&MembershipGossip {
            sender: local.address.clone(),
            from: local.id.clone(),
            entries,
        })
        .map(Arc::from)
    }

    fn gossip_refutation(&mut self, previous_incarnation: i32, now: Instant) {
        let local = self.bootstrap.local_record();
        if local.incarnation != previous_incarnation {
            self.queue_local_gossip(Arc::clone(local), now);
        }
    }

    fn queue_gossip(&mut self, entry: Gossip, now: Instant) {
        self.gossip.enqueue(entry, now, self.confirmed.len() + 1);
    }

    fn queue_local_gossip(&mut self, record: Arc<MembershipRecord>, now: Instant) {
        let entry = self
            .gossip
            .originate(&self.bootstrap.local_member().id, record);
        self.queue_gossip(entry, now);
    }

    fn next_gossip_round(&mut self, now: Instant) -> Vec<Outbound> {
        let entries = self.gossip.poll(now);
        if entries.is_empty() {
            return Vec::new();
        }
        let destinations: BTreeSet<_> = self
            .confirmed
            .values()
            .filter(|record| record.status != MemberStatus::Leaving)
            .map(|record| &record.member.address)
            .collect();
        let destinations = destinations.into_iter().sample(&mut rand::rng(), FANOUT);
        // Keep batches below the frame limit even with large Java UTF fields.
        // Each entry has at most five u16-sized UTF values.
        const ENTRIES_PER_FRAME: usize = 4;
        let mut outgoing = Vec::new();
        for batch in entries.chunks(ENTRIES_PER_FRAME) {
            if let Ok(bytes) = self.encode_gossip(batch.to_vec()) {
                outgoing.extend(
                    destinations
                        .iter()
                        .map(|address| ((*address).clone(), Message::Gossip(Arc::clone(&bytes)))),
                );
            }
        }
        outgoing
    }

    fn mark_with_deadline(&mut self, record: Arc<MembershipRecord>, now: Instant) {
        let deadline = now + suspicion_timeout(self.confirmed.len() + 1);
        let id = record.member.id.clone();
        self.suspicions.entry(id.clone()).or_insert(deadline);
        self.confirmed.insert(id, record);
    }

    fn withdraw(&mut self, id: &str) -> bool {
        self.suspicions.remove(id);
        self.bootstrap.discard_metadata(id);
        self.confirmed
            .remove(id)
            .is_some_and(|record| record.status != MemberStatus::Leaving)
    }

    fn apply_probe(&mut self, result: ProbeResult, now: Instant) -> Option<Outbound> {
        let record = result.record;
        let id = &record.member.id;
        if !self
            .confirmed
            .get(id)
            .is_some_and(|current| Arc::ptr_eq(current, &record))
        {
            return None;
        }
        match (result.status, record.status) {
            (MemberStatus::Dead, _) => {
                if self.retire_locally(&record, now) {
                    self.publish_members();
                }
            }
            (MemberStatus::Suspect, MemberStatus::Alive) => {
                let suspected = Arc::new(MembershipRecord {
                    status: MemberStatus::Suspect,
                    ..(*record).clone()
                });
                self.mark_with_deadline(Arc::clone(&suspected), now);
                self.queue_local_gossip(suspected, now);
            }
            (MemberStatus::Alive, MemberStatus::Suspect) => {
                let sync = self.bootstrap.sync(&self.confirmed, now)?;
                return Some((record.member.address.clone(), Message::Sync(sync)));
            }
            _ => {}
        }
        None
    }

    fn retire_locally(&mut self, record: &MembershipRecord, now: Instant) -> bool {
        let visible = self.withdraw(&record.member.id);
        self.queue_local_gossip(
            Arc::new(MembershipRecord {
                status: MemberStatus::Dead,
                ..record.clone()
            }),
            now,
        );
        visible
    }

    fn expire_suspicions(&mut self, now: Instant) {
        let expired: Vec<_> = self
            .suspicions
            .iter()
            .filter(|(_, deadline)| now >= **deadline)
            .filter_map(|(id, _)| self.confirmed.get(id).cloned())
            .collect();
        let mut removed = false;
        for record in expired {
            removed |= self.retire_locally(&record, now);
        }
        if removed {
            self.publish_members();
        }
    }

    fn publish(&mut self, record: Arc<MembershipRecord>) -> bool {
        if self.confirmed.len() == self.capacity && !self.confirmed.contains_key(&record.member.id)
        {
            return false;
        }
        self.suspicions.remove(&record.member.id);
        self.confirmed.insert(record.member.id.clone(), record);
        self.publish_members();
        true
    }

    fn publish_participation(&self) {
        self.participation_states.send_replace(self.state);
    }

    fn publish_application_session(&self) {
        if let Some(session) = &self.application_session {
            session.publish();
        }
    }

    fn clear_application_session(&self) {
        if let Some(session) = &self.application_session {
            session.clear();
        }
    }

    fn publish_members(&self) {
        if self.publisher.receiver_count() == 0 {
            return;
        }
        let members: Arc<[Arc<Member>]> = if self.state != ParticipationState::Active {
            Arc::from([])
        } else {
            self.confirmed
                .values()
                .filter(|record| record.status != MemberStatus::Leaving)
                .map(|record| Arc::clone(&record.member))
                .collect()
        };
        self.publisher.send_replace(members);
    }
}

async fn send_application_message(send: OutboundSend) {
    let OutboundSend {
        members,
        bytes,
        mut answer,
        broadcast,
        permit: _permit,
    } = send;
    let count = members.len();
    for member in members {
        let result = tokio::select! {
            biased;
            _ = answer.closed() => return,
            result = p2p_transport::send(&member.address, &bytes) => result,
        };
        if !broadcast && result.is_err() {
            let _ = answer.send(result.map(|()| count));
            return;
        }
    }
    let _ = answer.send(Ok(count));
}

fn suspicion_timeout(total_members: usize) -> Duration {
    const SUSPICION_MULTIPLIER: u32 = 5;
    let rounds = usize::BITS - total_members.leading_zeros();
    PROBE_INTERVAL * (SUSPICION_MULTIPLIER * rounds)
}

async fn wait_for_deadline(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(TokioInstant::from_std(deadline)).await;
    } else {
        pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use tokio::{net::TcpStream, time::timeout};

    use super::*;

    fn local(id: &str) -> Member {
        Member {
            id: id.into(),
            alias: None,
            address: String::new(),
            namespace: "default".into(),
        }
    }

    fn participation_receiver() -> mpsc::Receiver<ParticipationRequest> {
        mpsc::channel(1).1
    }

    fn participation_publisher() -> watch::Sender<ParticipationState> {
        watch::channel(ParticipationState::Active).0
    }

    #[tokio::test]
    async fn broadcast_counts_a_failed_write_while_send_returns_its_error() {
        let unreachable = Arc::new(Member {
            address: "127.0.0.1:0".into(),
            ..local("unreachable")
        });
        for broadcast in [true, false] {
            let (answer, response) = oneshot::channel();
            send_application_message(OutboundSend {
                members: vec![Arc::clone(&unreachable)],
                bytes: b"event".to_vec(),
                answer,
                broadcast,
                permit: Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
            })
            .await;
            let result = response.await.unwrap();
            if broadcast {
                assert_eq!(result.unwrap(), 1);
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[tokio::test]
    async fn an_application_reply_owns_its_slot_until_the_outbound_work_is_dropped() {
        let capacity = 8;
        let transport = PeerTransport::bind("127.0.0.1:0".parse().unwrap(), capacity)
            .await
            .unwrap();
        let now = Instant::now();
        let record = Arc::new(MembershipRecord {
            member: Arc::new(Member {
                address: transport.address().to_string(),
                ..local("local")
            }),
            status: MemberStatus::Alive,
            incarnation: 0,
        });
        let (publisher, _subscriber) = watch::channel(Arc::from([]));
        let mut owner = Owner {
            transport,
            bootstrap: MembershipBootstrap::new(record, capacity),
            relay: FailureRelay::new(capacity),
            probes: FailureProbe::new(now),
            gossip: GossipRounds::new(capacity),
            confirmed: BTreeMap::new(),
            suspicions: BTreeMap::new(),
            publisher,
            participation_states: participation_publisher(),
            application: Some(ApplicationResponder::new(vec![ApplicationRoute::new(
                "fixture",
                Some(0),
                |_| Some(Vec::new()),
            )])),
            application_session: None,
            requests: ApplicationRequests::new().1,
            participation: participation_receiver(),
            state: ParticipationState::Active,
            capacity,
        };
        let address = "127.0.0.1:7201";
        let request = p2p_application_envelope::encode(
            address,
            ApplicationMessage::Request {
                topic: "fixture",
                correlation: "req",
            },
            &[],
        )
        .unwrap();
        assert!(owner.receive(&request, now).is_empty());
        assert!(owner.publish(Arc::new(MembershipRecord {
            member: Arc::new(Member {
                address: address.into(),
                ..local("remote")
            }),
            status: MemberStatus::Alive,
            incarnation: 1,
        })));
        let mut admitted: Vec<_> = (0..APPLICATION_REPLY_LIMIT)
            .map(|_| owner.receive(&request, now).pop_front().unwrap())
            .collect();
        assert!(owner.receive(&request, now).is_empty());
        admitted.pop();
        assert!(!owner.receive(&request, now).is_empty());
        owner.transport.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_gossip_shares_admission_and_expires_a_departure_once() {
        let transport = PeerTransport::bind("127.0.0.1:0".parse().unwrap(), 4)
            .await
            .unwrap();
        let now = Instant::now();
        let record = Arc::new(MembershipRecord {
            member: Arc::new(Member {
                address: transport.address().to_string(),
                ..local("local")
            }),
            status: MemberStatus::Alive,
            incarnation: 0,
        });
        let (publisher, mut members) = watch::channel::<Arc<[Arc<Member>]>>(Arc::from([]));
        let mut owner = Owner {
            transport,
            bootstrap: MembershipBootstrap::new(record, 4),
            relay: FailureRelay::new(4),
            probes: FailureProbe::new(now),
            gossip: GossipRounds::new(4),
            confirmed: BTreeMap::new(),
            suspicions: BTreeMap::new(),
            publisher,
            participation_states: participation_publisher(),
            application: None,
            application_session: None,
            requests: ApplicationRequests::new().1,
            participation: participation_receiver(),
            state: ParticipationState::Active,
            capacity: 4,
        };
        let remote = Arc::new(Member {
            address: "127.0.0.1:7733".into(),
            ..local("remote")
        });
        let announce = |status, incarnation| {
            gossip::encode(&MembershipGossip {
                sender: remote.address.clone(),
                from: remote.id.clone(),
                entries: vec![gossip::Gossip {
                    gossiper_id: "origin".into(),
                    sequence: 17 + i64::from(incarnation),
                    record: Arc::new(MembershipRecord {
                        member: Arc::clone(&remote),
                        status,
                        incarnation,
                    }),
                }],
            })
            .unwrap()
        };
        let reply = |request: MetadataEnvelope| {
            metadata::encode(&MetadataEnvelope {
                sender: remote.address.clone(),
                correlation: request.correlation,
                payload: Payload::Response {
                    member: Arc::clone(&remote),
                    bytes: Vec::new(),
                },
            })
            .unwrap()
        };

        let mut requests = owner.receive(&announce(MemberStatus::Alive, 0), now);
        let Some((address, Message::Metadata(request))) = requests.pop_front() else {
            panic!("ALIVE gossip must initiate metadata admission");
        };
        assert_eq!(address, remote.address);
        assert!(members.borrow().is_empty());
        owner.receive(&reply(request), now);
        assert_eq!(members.borrow_and_update().as_ref(), &[Arc::clone(&remote)]);

        owner.receive(&announce(MemberStatus::Suspect, 0), now);
        let deadline = owner.suspicions["remote"];
        assert!(!members.has_changed().unwrap());

        let mut requests = owner.receive(&announce(MemberStatus::Alive, 1), now);
        let Some((_, Message::Metadata(late_request))) = requests.pop_front() else {
            panic!("new ALIVE incarnation must use metadata admission");
        };
        owner.receive(
            &announce(MemberStatus::Leaving, 0),
            now + Duration::from_secs(1),
        );
        assert!(!members.has_changed().unwrap());

        let witness = Arc::new(Member {
            address: "127.0.0.1:7734".into(),
            ..local("witness")
        });
        owner.publish(Arc::new(MembershipRecord {
            member: Arc::clone(&witness),
            status: MemberStatus::Alive,
            incarnation: 0,
        }));
        members.borrow_and_update();

        let leaving = announce(MemberStatus::Leaving, 1);
        let outgoing = owner.receive(&leaving, now + Duration::from_secs(1));
        assert_eq!(outgoing.len(), 1);
        let (address, Message::Gossip(bytes)) = &outgoing[0] else {
            panic!("a new departure must relay its gossip");
        };
        assert_eq!(address, &witness.address);
        let forwarded = gossip::decode(bytes).unwrap();
        assert_eq!(forwarded.sender, owner.transport.address().to_string());
        assert_eq!(forwarded.from, "local");
        assert_eq!(forwarded.entries, gossip::decode(&leaving).unwrap().entries);
        assert!(members.has_changed().unwrap());
        assert_eq!(
            members.borrow_and_update().as_ref(),
            &[Arc::clone(&witness)]
        );
        assert_eq!(owner.confirmed["remote"].status, MemberStatus::Leaving);
        assert!(
            owner
                .receive(&leaving, now + Duration::from_secs(2))
                .is_empty()
        );
        assert_eq!(owner.suspicions["remote"], deadline);
        assert!(!members.has_changed().unwrap());

        owner.receive(&reply(late_request), now + Duration::from_secs(2));
        assert_eq!(members.borrow().as_ref(), &[witness]);
        owner.expire_suspicions(deadline);
        assert!(!owner.confirmed.contains_key("remote"));
        assert!(!members.has_changed().unwrap());
        owner.transport.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_periodic_sync_skips_full_slots_and_missed_rounds() {
        let transport = PeerTransport::bind("127.0.0.1:0".parse().unwrap(), 1)
            .await
            .unwrap();
        let now = Instant::now();
        let record = Arc::new(MembershipRecord {
            member: Arc::new(Member {
                address: transport.address().to_string(),
                ..local("local")
            }),
            status: MemberStatus::Alive,
            incarnation: 0,
        });
        let (publisher, _) = watch::channel::<Arc<[Arc<Member>]>>(Arc::from([]));
        let mut owner = Owner {
            transport,
            bootstrap: MembershipBootstrap::new(record, 1),
            relay: FailureRelay::new(1),
            probes: FailureProbe::new(now),
            gossip: GossipRounds::new(4),
            confirmed: BTreeMap::new(),
            suspicions: BTreeMap::new(),
            publisher,
            participation_states: participation_publisher(),
            application: None,
            application_session: None,
            requests: ApplicationRequests::new().1,
            participation: participation_receiver(),
            state: ParticipationState::Active,
            capacity: 1,
        };
        let seeds = ["127.0.0.1:7733".to_owned()];
        let mut initial_seeds = seeds.as_slice();
        let mut next_sync = now + SYNC_INTERVAL;
        let mut poll_at = |offset| {
            owner.next_control_message(
                &seeds,
                &mut initial_seeds,
                &mut next_sync,
                now + Duration::from_secs(offset),
            )
        };

        assert!(poll_at(1).is_some());
        assert!(poll_at(3).is_none());
        assert!(poll_at(4).is_none());
        let Some((address, Message::Sync(sync))) = poll_at(6) else {
            panic!("periodic sync must resume once correlation capacity is available");
        };
        assert_eq!(address, seeds[0]);
        assert_eq!(sync.records[0].member.id, "local");
        assert!(poll_at(6).is_none());

        assert!(poll_at(20).is_some());
        assert!(poll_at(20).is_none());
        assert!(poll_at(22).is_none());
        assert!(poll_at(23).is_some());
        owner.transport.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_services_admit_each_other_and_close_their_listeners() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start(bind, local("seed"), Vec::new(), 4)
            .await
            .unwrap();
        let joining =
            MembershipService::start(bind, local("joining"), vec![seed.address().to_string()], 4)
                .await
                .unwrap();

        let mut seed_members = seed.subscribe();
        let mut joining_members = joining.subscribe();
        timeout(Duration::from_secs(8), async {
            let from_seed = seed_members
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "joining"))
                .await
                .unwrap();
            assert_eq!(from_seed[0].address, joining.address().to_string());
            let from_joining = joining_members
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "seed"))
                .await
                .unwrap();
            assert_eq!(from_joining[0].address, seed.address().to_string());
        })
        .await
        .unwrap();

        let seed_address = seed.address();
        let joining_address = joining.address();
        seed.close().await.unwrap();
        joining.close().await.unwrap();
        assert!(TcpStream::connect(seed_address).await.is_err());
        assert!(TcpStream::connect(joining_address).await.is_err());
    }

    #[tokio::test]
    async fn p2p_membership_gossips_locally_detected_suspicion_and_death() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start(bind, local("seed"), Vec::new(), 4)
            .await
            .unwrap();
        let seed_address = seed.address().to_string();
        let failing =
            MembershipService::start(bind, local("failing"), vec![seed_address.clone()], 4)
                .await
                .unwrap();
        timeout(
            Duration::from_secs(8),
            seed.subscribe()
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "failing")),
        )
        .await
        .expect("seed must confirm the peer before it fails")
        .unwrap();
        let mut witness = PeerTransport::bind(bind, 4).await.unwrap();
        let member = Arc::new(Member {
            address: witness.address().to_string(),
            ..local("witness")
        });
        let join = membership::encode(&MembershipSync {
            kind: SyncKind::Sync,
            sender: member.address.clone(),
            correlation: "witness-join".into(),
            records: vec![Arc::new(MembershipRecord {
                member: Arc::clone(&member),
                status: MemberStatus::Alive,
                incarnation: 0,
            })],
        })
        .unwrap();
        p2p_transport::send(&seed_address, &join).await.unwrap();

        let observation = async {
            let mut failing = Some(failing);
            let mut suspect = None;
            while let Some(frame) = witness.receive().await {
                if let Ok(request) = metadata::decode(&frame) {
                    if let Payload::Request(target) = request.payload {
                        assert_eq!(target.id, member.id);
                        let reply = metadata::encode(&MetadataEnvelope {
                            sender: member.address.clone(),
                            correlation: request.correlation,
                            payload: Payload::Response {
                                member: Arc::clone(&member),
                                bytes: Vec::new(),
                            },
                        })
                        .unwrap();
                        p2p_transport::send(&seed_address, &reply).await.unwrap();
                    }
                } else if let Ok(sync) = membership::decode(&frame) {
                    if sync.kind == SyncKind::Ack && sync.correlation == "witness-join" {
                        assert!(
                            sync.records
                                .iter()
                                .any(|record| record.member.id == "failing")
                        );
                        drop(failing.take());
                    }
                } else if let Ok(ping) = detector::decode(&frame) {
                    if ping.kind == Kind::Ping && ping.to.id == member.id {
                        let ack = detector::encode(&DetectorMessage {
                            kind: Kind::Ack(AckType::DestOk),
                            sender: member.address.clone(),
                            ..ping
                        })
                        .unwrap();
                        p2p_transport::send(&seed_address, &ack).await.unwrap();
                    }
                } else if let Ok(protocol) = gossip::decode(&frame) {
                    for entry in protocol.entries {
                        if entry.record.member.id != "failing" {
                            continue;
                        }
                        match entry.record.status {
                            MemberStatus::Suspect => {
                                assert_eq!(entry.gossiper_id, "seed");
                                if let Some(sequence) = suspect {
                                    assert_eq!(entry.sequence, sequence);
                                }
                                suspect = Some(entry.sequence);
                            }
                            MemberStatus::Dead => {
                                assert_eq!(entry.gossiper_id, "seed");
                                assert!(
                                    entry.sequence > suspect.expect("suspicion must precede death")
                                );
                                return;
                            }
                            _ => {}
                        }
                    }
                }
            }
            panic!("witness listener closed unexpectedly");
        };
        timeout(Duration::from_secs(17), observation)
            .await
            .expect("the witness must see locally generated suspicion and death gossip");
        witness.close().await.unwrap();
        seed.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_departure_crosses_a_confirmed_relay() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let relay = MembershipService::start(bind, local("relay"), Vec::new(), 4)
            .await
            .unwrap();
        let seeds = vec![relay.address().to_string()];
        let departing = MembershipService::start(bind, local("departing"), seeds.clone(), 4)
            .await
            .unwrap();
        let mut relay_view = relay.subscribe();
        timeout(
            Duration::from_secs(8),
            relay_view.wait_for(|peers| peers.iter().any(|peer| peer.id == "departing")),
        )
        .await
        .expect("relay must first know the departing peer")
        .unwrap();

        let observer = MembershipService::start(bind, local("observer"), seeds, 4)
            .await
            .unwrap();
        let mut observer_view = observer.subscribe();
        timeout(Duration::from_secs(8), async {
            observer_view
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "departing"))
                .await
                .unwrap();
            relay_view
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "observer"))
                .await
                .unwrap();
        })
        .await
        .expect("relay and observer must complete admission");

        let sender = departing.address().to_string();
        let announcement = gossip::encode(&MembershipGossip {
            sender: sender.clone(),
            from: "departing".into(),
            entries: vec![Gossip {
                gossiper_id: "departing".into(),
                sequence: 17,
                record: Arc::new(MembershipRecord {
                    member: Arc::new(Member {
                        address: sender,
                        ..local("departing")
                    }),
                    status: MemberStatus::Leaving,
                    incarnation: 1,
                }),
            }],
        })
        .unwrap();
        let address = relay.address().to_string();
        // Keep the subject running and send the announcement only to the relay.
        p2p_transport::send(&address, &announcement).await.unwrap();
        timeout(
            Duration::from_secs(2),
            observer_view.wait_for(|peers| peers.iter().all(|peer| peer.id != "departing")),
        )
        .await
        .expect("observer must see the departure through the relay")
        .unwrap();
        p2p_transport::send(&address, &announcement).await.unwrap();
        assert!(
            observer_view
                .borrow()
                .iter()
                .all(|peer| peer.id != "departing")
        );

        drop(departing);
        observer.close().await.unwrap();
        relay.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_close_notifies_an_attempted_seed_before_admission() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let mut seed = PeerTransport::bind(bind, 2).await.unwrap();
        let joining =
            MembershipService::start(bind, local("joining"), vec![seed.address().to_string()], 2)
                .await
                .unwrap();

        let frame = timeout(Duration::from_secs(2), seed.receive())
            .await
            .expect("seed never received its initial sync")
            .unwrap();
        let sync = membership::decode(&frame).unwrap();
        assert_eq!(sync.kind, SyncKind::Sync);
        assert!(joining.subscribe().borrow().is_empty());

        joining.close().await.unwrap();
        let frame = timeout(Duration::from_secs(2), seed.receive())
            .await
            .expect("the attempted seed did not receive a departure")
            .unwrap();
        let gossip = gossip::decode(&frame).unwrap();
        let [entry] = gossip.entries.as_slice() else {
            panic!("expected one departure")
        };
        assert_eq!(entry.record.member.id, "joining");
        assert_eq!(entry.record.status, MemberStatus::Leaving);
        seed.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_explicit_close_notifies_a_reachable_peer_after_another_disappears() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start(bind, local("seed"), Vec::new(), 4)
            .await
            .unwrap();
        let address = seed.address();
        let seeds = vec![address.to_string()];
        let lost = MembershipService::start(bind, local("a-lost"), seeds.clone(), 4)
            .await
            .unwrap();
        let remaining = MembershipService::start(bind, local("z-remaining"), seeds, 4)
            .await
            .unwrap();

        let mut seed_view = seed.subscribe();
        let mut remaining_view = remaining.subscribe();
        timeout(Duration::from_secs(8), async {
            seed_view.wait_for(|peers| peers.len() == 2).await.unwrap();
            remaining_view
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "seed"))
                .await
                .unwrap();
        })
        .await
        .expect("all peers must complete admission");
        let lost_address = lost.address();
        drop(lost);
        // An abrupt drop closes the listener without announcing departure.
        timeout(Duration::from_secs(1), async {
            while TcpStream::connect(lost_address).await.is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the handle must stop the listener");
        assert!(seed_view.borrow().iter().any(|peer| peer.id == "a-lost"));

        timeout(Duration::from_secs(4), seed.close())
            .await
            .expect("close did not finish in its shared deadline")
            .unwrap();
        assert!(TcpStream::connect(address).await.is_err());
        timeout(
            Duration::from_secs(2),
            remaining_view.wait_for(|peers| peers.iter().all(|peer| peer.id != "seed")),
        )
        .await
        .expect("the reachable peer must see the explicit departure")
        .unwrap();
        remaining.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_service_tries_the_next_seed_after_timeout() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let silent = tokio::net::TcpListener::bind(bind).await.unwrap();
        let seed = MembershipService::start(bind, local("seed"), Vec::new(), 1)
            .await
            .unwrap();
        let joining = MembershipService::start(
            bind,
            local("joining"),
            vec![
                silent.local_addr().unwrap().to_string(),
                seed.address().to_string(),
            ],
            1,
        )
        .await
        .unwrap();

        let (_connection, _) = timeout(Duration::from_secs(2), silent.accept())
            .await
            .expect("first seed was not tried")
            .unwrap();
        let mut members = joining.subscribe();
        {
            let peers = timeout(
                Duration::from_secs(8),
                members.wait_for(|peers| peers.iter().any(|peer| peer.id == "seed")),
            )
            .await
            .expect("startup did not advance to the next seed")
            .unwrap();
            assert_eq!(peers[0].address, seed.address().to_string());
        }
        joining.close().await.unwrap();
        seed.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_service_acknowledges_after_metadata_timeout_without_admitting() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start(bind, local("seed"), Vec::new(), 2)
            .await
            .unwrap();
        let mut peer = PeerTransport::bind(bind, 2).await.unwrap();
        let sender = peer.address().to_string();
        let sync = MembershipSync {
            kind: SyncKind::Sync,
            sender: sender.clone(),
            correlation: "waiting-sync".into(),
            records: vec![Arc::new(MembershipRecord {
                member: Arc::new(Member {
                    address: sender,
                    ..local("joining")
                }),
                status: MemberStatus::Alive,
                incarnation: 0,
            })],
        };
        p2p_transport::send(
            &seed.address().to_string(),
            &membership::encode(&sync).unwrap(),
        )
        .await
        .unwrap();

        let request = timeout(Duration::from_secs(2), peer.receive())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            metadata::decode(&request).unwrap().payload,
            Payload::Request(_)
        ));
        let ack = timeout(Duration::from_secs(8), peer.receive())
            .await
            .unwrap()
            .unwrap();
        let ack = membership::decode(&ack).unwrap();
        assert_eq!(ack.kind, SyncKind::Ack);
        assert_eq!(ack.correlation, "waiting-sync");
        assert_eq!(ack.records.len(), 1);
        assert_eq!(ack.records[0].member.id, "seed");
        assert!(seed.subscribe().borrow().is_empty());

        peer.close().await.unwrap();
        seed.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_service_answers_detector_ping_for_current_and_previous_ids() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start(bind, local("seed"), Vec::new(), 2)
            .await
            .unwrap();
        let mut peer = PeerTransport::bind(bind, 2).await.unwrap();
        let sender = Arc::new(Member {
            address: peer.address().to_string(),
            ..local("joining")
        });

        for (target_id, outcome) in [("seed", AckType::DestOk), ("previous", AckType::DestGone)] {
            let ping = DetectorMessage {
                sender: sender.address.clone(),
                correlation: format!("probe-{target_id}"),
                from: Arc::clone(&sender),
                to: Arc::new(Member {
                    address: seed.address().to_string(),
                    ..local(target_id)
                }),
                original_issuer: None,
                kind: Kind::Ping,
            };
            p2p_transport::send(
                &seed.address().to_string(),
                &detector::encode(&ping).unwrap(),
            )
            .await
            .unwrap();
            let reply = timeout(Duration::from_secs(2), peer.receive())
                .await
                .unwrap()
                .unwrap();
            let reply = detector::decode(&reply).unwrap();
            assert_eq!(reply.kind, Kind::Ack(outcome));
            assert_eq!(reply.sender, seed.address().to_string());
            assert_eq!(reply.correlation, ping.correlation);
            assert_eq!(reply.from, ping.from);
            assert_eq!(reply.to, ping.to);
        }
        assert!(seed.subscribe().borrow().is_empty());
        peer.close().await.unwrap();
        seed.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_service_relays_a_detector_round_across_three_peers() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let relay = MembershipService::start(bind, local("relay"), Vec::new(), 2)
            .await
            .unwrap();
        let target = MembershipService::start(bind, local("target"), Vec::new(), 2)
            .await
            .unwrap();
        let mut issuer = PeerTransport::bind(bind, 2).await.unwrap();
        let from = Arc::new(Member {
            address: issuer.address().to_string(),
            ..local("issuer")
        });
        let to = Arc::new(Member {
            address: target.address().to_string(),
            ..local("target")
        });

        let request = DetectorMessage {
            sender: from.address.clone(),
            correlation: "relayed-probe".into(),
            from,
            to,
            original_issuer: None,
            kind: Kind::PingReq,
        };
        p2p_transport::send(
            &relay.address().to_string(),
            &detector::encode(&request).unwrap(),
        )
        .await
        .unwrap();
        let reply = timeout(Duration::from_secs(2), issuer.receive())
            .await
            .unwrap()
            .unwrap();
        let reply = detector::decode(&reply).unwrap();
        assert_eq!(reply.kind, Kind::Ack(AckType::DestOk));
        assert_eq!(reply.sender, relay.address().to_string());
        assert_eq!(reply.correlation, request.correlation);
        assert_eq!(reply.from, request.from);
        assert_eq!(reply.to, request.to);
        assert!(reply.original_issuer.is_none());

        issuer.close().await.unwrap();
        target.close().await.unwrap();
        relay.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_service_removes_the_previous_id_when_a_probe_reports_dest_gone() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start(bind, local("original"), Vec::new(), 2)
            .await
            .unwrap();
        let seed_address = seed.address();
        let observer =
            MembershipService::start(bind, local("observer"), vec![seed_address.to_string()], 2)
                .await
                .unwrap();
        let mut members = observer.subscribe();
        {
            let peers = timeout(
                Duration::from_secs(8),
                members.wait_for(|peers| peers.iter().any(|peer| peer.id == "original")),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(peers[0].address, seed_address.to_string());
        }
        seed.close().await.unwrap();

        let replacement =
            MembershipService::start(seed_address, local("replacement"), Vec::new(), 2)
                .await
                .unwrap();
        {
            let peers = timeout(
                Duration::from_secs(6),
                members.wait_for(|peers| peers.is_empty()),
            )
            .await
            .expect("observer did not remove the previous ID")
            .unwrap();
            assert!(peers.is_empty());
        }

        observer.close().await.unwrap();
        replacement.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_membership_removes_a_silent_peer_after_the_suspicion_deadline() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start(bind, local("seed"), Vec::new(), 2)
            .await
            .unwrap();
        let observer =
            MembershipService::start(bind, local("observer"), vec![seed.address().to_string()], 2)
                .await
                .unwrap();
        let mut members = observer.subscribe();
        {
            let peers = timeout(
                Duration::from_secs(8),
                members.wait_for(|peers| !peers.is_empty()),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(peers[0].id, "seed");
        }

        drop(seed);
        assert!(
            timeout(
                Duration::from_secs(2),
                members.wait_for(|peers| peers.is_empty())
            )
            .await
            .is_err(),
            "a missed probe must leave the suspected peer visible"
        );
        {
            let peers = timeout(
                Duration::from_secs(14),
                members.wait_for(|peers| peers.is_empty()),
            )
            .await
            .expect("observer did not remove the failed peer")
            .unwrap();
            assert!(peers.is_empty());
        }
        observer.close().await.unwrap();
    }

    #[test]
    fn p2p_suspicion_deadlines_match_the_pinned_java_defaults() {
        let fixture =
            include_str!("../../../tools/java-oracles/p2p-membership/suspicion-deadlines.tsv");
        for line in fixture.lines() {
            let (members, millis) = line.split_once('\t').unwrap();
            let members = members.parse::<usize>().unwrap();
            let millis = millis.parse::<u64>().unwrap();
            assert_eq!(suspicion_timeout(members), Duration::from_millis(millis));
        }
    }

    #[tokio::test]
    async fn p2p_membership_a_refuted_suspicion_cannot_expire_the_recovered_record() {
        let transport = PeerTransport::bind("127.0.0.1:0".parse().unwrap(), 4)
            .await
            .unwrap();
        let observer_record = Arc::new(MembershipRecord {
            member: Arc::new(Member {
                address: transport.address().to_string(),
                ..local("observer")
            }),
            status: MemberStatus::Alive,
            incarnation: 0,
        });
        let remote = Arc::new(MembershipRecord {
            member: Arc::new(Member {
                address: "127.0.0.1:7733".into(),
                ..local("remote")
            }),
            status: MemberStatus::Alive,
            incarnation: 0,
        });
        let now = Instant::now();
        let (publisher, members) = watch::channel::<Arc<[Arc<Member>]>>(Arc::from([]));
        let mut observer = Owner {
            transport,
            bootstrap: MembershipBootstrap::new(Arc::clone(&observer_record), 4),
            relay: FailureRelay::new(4),
            probes: FailureProbe::new(now),
            gossip: GossipRounds::new(4),
            confirmed: BTreeMap::new(),
            suspicions: BTreeMap::new(),
            publisher,
            participation_states: participation_publisher(),
            application: None,
            application_session: None,
            requests: ApplicationRequests::new().1,
            participation: participation_receiver(),
            state: ParticipationState::Active,
            capacity: 4,
        };
        observer.publish(Arc::clone(&remote));
        assert!(
            observer
                .apply_probe(
                    ProbeResult {
                        record: Arc::clone(&remote),
                        status: MemberStatus::Suspect,
                    },
                    now
                )
                .is_none()
        );
        let suspected = Arc::clone(&observer.confirmed["remote"]);
        let deadline = observer.suspicions["remote"];
        assert_eq!(deadline, now + Duration::from_secs(10));
        assert_eq!(members.borrow().len(), 1);
        let later = now + Duration::from_secs(2);
        observer.apply_probe(
            ProbeResult {
                record: Arc::clone(&suspected),
                status: MemberStatus::Suspect,
            },
            later,
        );
        assert_eq!(observer.suspicions["remote"], deadline);

        let Some((destination, Message::Sync(sync))) = observer.apply_probe(
            ProbeResult {
                record: suspected,
                status: MemberStatus::Alive,
            },
            later,
        ) else {
            panic!("a live response must request revalidation of the peer");
        };
        assert_eq!(destination, remote.member.address);
        let current_on_peer =
            BTreeMap::from([(observer_record.member.id.clone(), observer_record)]);
        let mut peer = MembershipBootstrap::new(remote, 4);
        assert!(peer.receive_sync(sync, &current_on_peer, later).is_empty());
        let (_, ack) = peer.take_sync_ack(&current_on_peer, later).unwrap();
        assert_eq!(ack.records[0].incarnation, 1);

        let mut requests = observer.receive(&membership::encode(&ack).unwrap(), later);
        let Some((_, Message::Metadata(request))) = requests.pop_front() else {
            panic!("a higher incarnation must revalidate metadata");
        };
        let Some(MetadataOutcome::Reply(reply)) = peer.metadata(request, &current_on_peer, later)
        else {
            panic!("peer did not produce its metadata");
        };
        assert!(
            observer
                .receive(&metadata::encode(&reply).unwrap(), later)
                .is_empty()
        );
        assert_eq!(observer.confirmed["remote"].status, MemberStatus::Alive);
        assert_eq!(observer.confirmed["remote"].incarnation, 1);
        assert!(observer.suspicions.is_empty());
        observer.expire_suspicions(deadline);
        assert_eq!(members.borrow()[0].id, "remote");
        observer.transport.close().await.unwrap();
    }
    #[tokio::test]
    async fn p2p_isolation_does_not_deliver_frames_from_an_old_connection() {
        use tokio::{io::AsyncWriteExt, net::TcpStream};

        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start(bind, local("seed"), Vec::new(), 2)
            .await
            .unwrap();
        let mut peer = PeerTransport::bind(bind, 2).await.unwrap();
        let sender = Arc::new(Member {
            address: peer.address().to_string(),
            ..local("joining")
        });
        let mut ping = DetectorMessage {
            sender: sender.address.clone(),
            correlation: "before-isolation".into(),
            from: sender,
            to: Arc::new(Member {
                address: seed.address().to_string(),
                ..local("seed")
            }),
            original_issuer: None,
            kind: Kind::Ping,
        };

        // Make sure this particular TCP connection is accepted and in use.
        let mut old = TcpStream::connect(seed.address()).await.unwrap();
        crate::p2p_frame::write_frame(&mut old, &detector::encode(&ping).unwrap())
            .await
            .unwrap();
        timeout(Duration::from_secs(2), peer.receive())
            .await
            .unwrap()
            .unwrap();

        // Finish a valid second probe after crossing both state transitions.
        ping.correlation = "old-connection".into();
        let frame = detector::encode(&ping).unwrap();
        old.write_u32(frame.len() as u32).await.unwrap();
        old.write_all(&frame[..1]).await.unwrap();
        seed.set_participation(ParticipationState::Isolated)
            .await
            .unwrap();
        seed.set_participation(ParticipationState::Active)
            .await
            .unwrap();
        let _ = old.write_all(&frame[1..]).await;
        assert!(
            timeout(Duration::from_millis(150), peer.receive())
                .await
                .is_err()
        );

        ping.correlation = "fresh-connection".into();
        p2p_transport::send(
            &seed.address().to_string(),
            &detector::encode(&ping).unwrap(),
        )
        .await
        .unwrap();
        let reply = timeout(Duration::from_secs(2), peer.receive())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            detector::decode(&reply).unwrap().correlation,
            ping.correlation
        );
        peer.close().await.unwrap();
        seed.close().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn p2p_isolation_cancels_an_outstanding_application_request() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let pending = {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            ApplicationRoute::deferred("long-reply", Duration::from_secs(8), move |_, _| {
                entered.notify_one();
                let release = Arc::clone(&release);
                Some(Box::pin(async move {
                    release.notified().await;
                    vec![1]
                }))
            })
        };
        let echo = ApplicationRoute::new("rejoined", Some(0), |_| Some(vec![2]));
        let seed = MembershipService::start_with_host(
            bind,
            local("seed"),
            Vec::new(),
            4,
            None,
            Some(ApplicationResponder::new(vec![pending, echo])),
        )
        .await
        .unwrap();
        let edge =
            MembershipService::start(bind, local("edge"), vec![seed.address().to_string()], 4)
                .await
                .unwrap();
        let address = edge.address();
        let mut seed_members = seed.subscribe();
        let mut members = edge.subscribe();
        timeout(
            Duration::from_secs(5),
            members.wait_for(|peers| peers.iter().any(|peer| peer.id == "seed")),
        )
        .await
        .unwrap()
        .unwrap();
        let client = edge.application_client();
        let call = {
            let client = client.clone();
            tokio::spawn(async move {
                client
                    .request("seed", "long-reply", Vec::new(), Duration::from_secs(8))
                    .await
            })
        };
        timeout(Duration::from_secs(3), entered.notified())
            .await
            .unwrap();

        edge.set_participation(ParticipationState::Isolated)
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_secs(1), call)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        let unavailable = client
            .request("seed", "rejoined", Vec::new(), Duration::from_secs(1))
            .await;
        assert!(unavailable.is_err());
        release.notify_one();

        // Other members retain this identity until normal failure detection.
        assert!(seed_members.borrow().iter().any(|peer| peer.id == "edge"));
        timeout(
            Duration::from_secs(16),
            seed_members.wait_for(|peers| peers.iter().all(|peer| peer.id != "edge")),
        )
        .await
        .expect("seed should detect the isolated peer's failure")
        .unwrap();

        edge.set_participation(ParticipationState::Active)
            .await
            .unwrap();
        assert_eq!(edge.address(), address);
        timeout(
            Duration::from_secs(8),
            seed_members.wait_for(|peers| peers.iter().any(|peer| peer.id == "edge")),
        )
        .await
        .expect("seed should admit the returning peer")
        .unwrap();
        timeout(
            Duration::from_secs(8),
            members.wait_for(|peers| peers.iter().any(|peer| peer.id == "seed")),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            client
                .request("seed", "rejoined", Vec::new(), Duration::from_secs(3))
                .await
                .unwrap(),
            vec![2],
        );
        edge.set_participation(ParticipationState::Isolated)
            .await
            .unwrap();
        edge.close().await.unwrap();
        assert!(
            timeout(
                Duration::from_millis(300),
                seed_members.wait_for(|peers| peers.iter().all(|peer| peer.id != "edge")),
            )
            .await
            .is_err(),
            "closing an isolated member must not announce LEAVING"
        );
        seed.close().await.unwrap();
    }
    #[tokio::test]
    async fn p2p_left_rebind_failure_keeps_the_membership_owner_alive() {
        use tokio::net::TcpListener;

        let bind = "127.0.0.1:0".parse().unwrap();
        let seed = MembershipService::start_with_host(
            bind,
            local("seed"),
            Vec::new(),
            4,
            None,
            Some(ApplicationResponder::new(vec![ApplicationRoute::new(
                "left-review",
                Some(0),
                |_| Some(b"seed".to_vec()),
            )])),
        )
        .await
        .unwrap();
        let edge = MembershipService::start_with_host(
            bind,
            local("edge"),
            vec![seed.address().to_string()],
            4,
            None,
            Some(ApplicationResponder::new(vec![ApplicationRoute::new(
                "left-review",
                Some(0),
                |_| Some(b"edge".to_vec()),
            )])),
        )
        .await
        .unwrap();
        let addr = edge.address();
        let mut seed_members = seed.subscribe();
        let mut edge_members = edge.subscribe();
        timeout(Duration::from_secs(8), async {
            seed_members
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "edge"))
                .await
                .unwrap();
            edge_members
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "seed"))
                .await
                .unwrap();
        })
        .await
        .unwrap();
        let client = edge.application_client();
        let seed_client = seed.application_client();
        assert_eq!(
            client
                .request("seed", "left-review", Vec::new(), Duration::from_secs(2))
                .await
                .unwrap(),
            b"seed",
        );
        edge.set_participation(ParticipationState::Left)
            .await
            .unwrap();
        timeout(
            Duration::from_secs(2),
            seed_members.wait_for(|peers| peers.iter().all(|peer| peer.id != "edge")),
        )
        .await
        .expect("voluntary leave must be seen before failure detection")
        .unwrap();
        let occupied = TcpListener::bind(addr)
            .await
            .expect("LEFT must release the listener");
        let failure = edge
            .set_participation(ParticipationState::Active)
            .await
            .expect_err("the port is occupied");
        assert_eq!(failure.kind(), io::ErrorKind::AddrInUse);
        assert!(edge_members.borrow().is_empty());
        assert!(
            client
                .request("seed", "left-review", Vec::new(), Duration::from_secs(1))
                .await
                .is_err()
        );
        edge.set_participation(ParticipationState::Left)
            .await
            .unwrap();

        drop(occupied);
        edge.set_participation(ParticipationState::Active)
            .await
            .unwrap();
        assert_eq!(edge.address(), addr);
        // The seed retains a LEAVING record until its suspicion deadline.
        timeout(Duration::from_secs(16), async {
            seed_members
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "edge"))
                .await
                .unwrap();
            edge_members
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "seed"))
                .await
                .unwrap();
        })
        .await
        .unwrap();
        assert_eq!(
            client
                .request("seed", "left-review", Vec::new(), Duration::from_secs(2))
                .await
                .unwrap(),
            b"seed",
        );
        edge.set_participation(ParticipationState::Active)
            .await
            .unwrap();
        assert_eq!(
            seed_client
                .request("edge", "left-review", Vec::new(), Duration::from_secs(2))
                .await
                .unwrap(),
            b"edge",
        );
        edge.close().await.unwrap();
        seed.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_left_from_isolation_rejoins_before_sending_the_departure() {
        let bind = "127.0.0.1:0".parse().unwrap();
        let mut witness = PeerTransport::bind(bind, 4).await.unwrap();
        let witness_member = Arc::new(Member {
            address: witness.address().to_string(),
            ..local("witness")
        });
        let edge =
            MembershipService::start(bind, local("edge"), vec![witness_member.address.clone()], 4)
                .await
                .unwrap();
        let address = edge.address().to_string();
        let mut members = edge.subscribe();
        let first = timeout(Duration::from_secs(2), witness.receive())
            .await
            .unwrap()
            .unwrap();
        let first = membership::decode(&first).unwrap();
        assert_eq!(first.kind, SyncKind::Sync);
        let initial_incarnation = first
            .records
            .iter()
            .find(|r| r.member.id == "edge")
            .unwrap()
            .incarnation;

        edge.set_participation(ParticipationState::Isolated)
            .await
            .unwrap();
        assert!(members.borrow_and_update().is_empty());
        let left = async {
            edge.set_participation(ParticipationState::Left)
                .await
                .unwrap()
        };
        let observed = async {
            let mut joined_incarnation = None;
            while let Some(frame) = witness.receive().await {
                if let Ok(ref sync) = membership::decode(&frame) {
                    if sync.kind == SyncKind::Sync
                        && let Some(local) = sync.records.iter().find(|r| r.member.id == "edge")
                        && local.incarnation > initial_incarnation
                    {
                        joined_incarnation = Some(local.incarnation);
                        let ack = MembershipSync {
                            kind: SyncKind::Ack,
                            sender: witness_member.address.clone(),
                            correlation: sync.correlation.clone(),
                            records: vec![Arc::new(MembershipRecord {
                                member: Arc::clone(&witness_member),
                                status: MemberStatus::Alive,
                                incarnation: 0,
                            })],
                        };
                        p2p_transport::send(&address, &membership::encode(&ack).unwrap())
                            .await
                            .unwrap();
                    }
                } else if let Ok(message) = metadata::decode(&frame) {
                    if let Payload::Request(target) = message.payload {
                        assert_eq!(target.id, "witness");
                        let response = MetadataEnvelope {
                            sender: witness_member.address.clone(),
                            correlation: message.correlation,
                            payload: Payload::Response {
                                member: Arc::clone(&witness_member),
                                bytes: Vec::new(),
                            },
                        };
                        p2p_transport::send(&address, &metadata::encode(&response).unwrap())
                            .await
                            .unwrap();
                    }
                } else if let Ok(batch) = gossip::decode(&frame)
                    && let Some(leaving) = batch.entries.iter().find(|g| {
                        g.record.member.id == "edge" && g.record.status == MemberStatus::Leaving
                    })
                {
                    assert!(
                        leaving.record.incarnation
                            > joined_incarnation.expect("LEAVING must follow a fresh SYNC")
                    );
                    return;
                }
            }
            panic!("witness closed before receiving LEAVING");
        };
        timeout(Duration::from_secs(15), async {
            tokio::join!(left, observed);
        })
        .await
        .expect("the isolated node should rejoin and announce departure");
        assert!(members.borrow().is_empty());
        assert!(tokio::net::TcpStream::connect(&address).await.is_err());
        edge.close().await.unwrap();
        witness.close().await.unwrap();
    }

    #[tokio::test]
    async fn p2p_application_session_is_absent_outside_active_and_renews_on_rejoin() {
        let template = ApplicationEndpoint::new("edge", "http://127.0.0.1:8080/").unwrap();
        let (publication, session) = ApplicationEndpointPublication::new(template);
        let bind = "127.0.0.1:0".parse().unwrap();
        let service = MembershipService::start_with_host_and_publication(
            bind,
            local("edge"),
            Vec::new(),
            4,
            None,
            None,
            Some(publication),
        )
        .await
        .unwrap();
        let current = || session.borrow().as_ref().map(Arc::clone);

        let initial = current().expect("the initial bind publishes a session");
        assert_eq!(initial.node_id, "edge");
        assert_eq!(initial.invocation_url().as_str(), "http://127.0.0.1:8080/");

        service
            .set_participation(ParticipationState::Isolated)
            .await
            .unwrap();
        assert!(current().is_none());

        service
            .set_participation(ParticipationState::Active)
            .await
            .unwrap();
        let rejoined = current().expect("a successful rejoin publishes a session");
        assert_ne!(rejoined.incarnation, initial.incarnation);

        service
            .set_participation(ParticipationState::Active)
            .await
            .unwrap();
        assert_eq!(current().unwrap().incarnation, rejoined.incarnation);

        service
            .set_participation(ParticipationState::Left)
            .await
            .unwrap();
        assert!(current().is_none());

        let occupied = tokio::net::TcpListener::bind(service.address())
            .await
            .unwrap();
        assert!(
            service
                .set_participation(ParticipationState::Active)
                .await
                .is_err()
        );
        assert!(
            current().is_none(),
            "a failed bind must not publish a session"
        );
        drop(occupied);
        service.close().await.unwrap();
    }
}
