//! Poll the selected neighbors and publish bounded remote snapshots.

use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::Arc,
    time::Duration,
};

use axum::{Json, Router, extract::Path, http::StatusCode, response::IntoResponse, routing::get};
use serde::Serialize;
use tokio::{
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::{Instant, MissedTickBehavior, interval, interval_at},
};

use crate::{
    p2p_application_requests::ApplicationClient,
    p2p_membership_sync::Member,
    p2p_neighbors::{PeerTable, PingTarget},
    p2p_node::P2pNode,
    p2p_node_information::{self, NodeInformation},
};

pub(crate) const TOPIC: &str = "nanofaas.node-info.v1";
pub(crate) const PING_TOPIC: &str = "p2p.ping";
const PING_INTERVAL: Duration = Duration::from_secs(1);
const POLL_INTERVAL: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const TTL: Duration = Duration::from_secs(15);
const MAX_IN_FLIGHT: usize = 4;
type Members = Arc<[Arc<Member>]>;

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
struct Peer {
    member: Arc<Member>,
    activation: Option<u64>,
    latest: Option<Observation>,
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

pub(crate) struct RemotePublication {
    publisher: watch::Sender<Arc<Peers>>,
    observations: watch::Receiver<Arc<Peers>>,
    ping: watch::Sender<[u8; 32]>,
}

impl RemotePublication {
    pub(crate) fn new(local_ping: [u8; 32]) -> Self {
        let (publisher, observations) = watch::channel(Arc::new(Peers::new()));
        Self {
            publisher,
            observations,
            ping: watch::Sender::new(local_ping),
        }
    }

    pub(crate) fn ping_response(&self) -> impl Fn() -> Vec<u8> + use<> {
        let ping = self.ping.subscribe();
        move || ping.borrow().to_vec()
    }

    pub(crate) fn selection(&self) -> impl Fn(&Arc<Member>) -> bool + use<> {
        let observations = self.observations.clone();
        move |member| {
            observations
                .borrow()
                .get(&member.id)
                .is_some_and(|peer| Arc::ptr_eq(&peer.member, member) && peer.activation.is_some())
        }
    }
}

pub(crate) struct RemoteNodeInformation {
    members: watch::Receiver<Members>,
    observations: watch::Receiver<Arc<Peers>>,
    stop: watch::Sender<()>,
    task: JoinHandle<()>,
}

impl RemoteNodeInformation {
    pub(crate) fn start(
        client: ApplicationClient,
        members: watch::Receiver<Members>,
        node: P2pNode,
        publication: RemotePublication,
    ) -> Self {
        let (stop, stopping) = watch::channel(());
        let RemotePublication {
            publisher,
            observations,
            ping,
        } = publication;
        let task = tokio::spawn(poll(
            client,
            members.clone(),
            node,
            publisher,
            ping,
            stopping,
        ));
        Self {
            members,
            observations,
            stop,
            task,
        }
    }

    pub(crate) fn route(&self) -> Router {
        let members = self.members.clone();
        let observations = self.observations.clone();
        Router::new().route(
            "/v1/admin/p2p/peers/{id}/information",
            get(move |Path(id): Path<String>| async move {
                let member = members
                    .borrow()
                    .iter()
                    .find(|member| member.id == id)
                    .cloned();
                let Some(member) = member else {
                    return StatusCode::NOT_FOUND.into_response();
                };
                let views = observations.borrow().clone();
                let current = views
                    .get(&id)
                    .filter(|peer| Arc::ptr_eq(&peer.member, &member));
                Json(RemoteResponse::from_peer(id, current, Instant::now())).into_response()
            }),
        )
    }

    pub(crate) async fn close(self) -> io::Result<()> {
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

async fn poll(
    client: ApplicationClient,
    mut members: watch::Receiver<Members>,
    mut node: P2pNode,
    publisher: watch::Sender<Arc<Peers>>,
    ping: watch::Sender<[u8; 32]>,
    mut stop: watch::Receiver<()>,
) {
    let mut peers = Peers::new();
    reconcile(
        &mut peers,
        node.peers_mut(),
        &members.borrow_and_update().clone(),
    );
    publisher.send_replace(Arc::new(peers.clone()));
    let mut targets = VecDeque::new();
    let mut ping_targets = VecDeque::new();
    let mut active = JoinSet::new();
    let mut pings = JoinSet::new();
    let mut ticks = interval(POLL_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut ping_ticks = interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
    ping_ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        while active.len() + pings.len() < MAX_IN_FLIGHT {
            // Complete the observation round first when both queues have work.
            if let Some(ticket) = targets.pop_front() {
                let ticket: Ticket = ticket;
                if ticket.current(&mut peers).is_none() {
                    continue;
                }
                let client = client.clone();
                active.spawn(async move {
                    let result = client
                        .request(&ticket.member.id, TOPIC, Vec::new(), REQUEST_TIMEOUT)
                        .await;
                    (ticket, result)
                });
            } else if let Some(target) = ping_targets.pop_front() {
                let target: PingTarget = target;
                if node.peers().ping_target(&target.id).as_ref() != Some(&target) {
                    continue;
                }
                let client = client.clone();
                let payload = node.ping_payload().to_vec();
                pings.spawn(async move {
                    let started = Instant::now();
                    let result = client
                        .request(&target.id, PING_TOPIC, payload, REQUEST_TIMEOUT)
                        .await;
                    (target, started.elapsed(), result)
                });
            } else {
                break;
            }
        }
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            changed = members.changed() => {
                if changed.is_err() { break; }
                reconcile(&mut peers, node.peers_mut(), &members.borrow_and_update().clone());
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
                        Err(_) => node.record_timeout(&target, REQUEST_TIMEOUT),
                    };
                    if recorded && sync_activation(&mut peers, node.peers()) {
                        publisher.send_replace(Arc::new(peers.clone()));
                    }
                }
            }
            _ = ping_ticks.tick() => {
                if pings.is_empty() && ping_targets.is_empty() {
                    ping_targets.extend(peers.keys().filter_map(|id| node.peers().ping_target(id)));
                }
            }
            _ = ticks.tick() => {
                if active.is_empty() && targets.is_empty() {
                    targets.extend(peers.values().filter_map(|peer| Some(Ticket {
                        member: Arc::clone(&peer.member),
                        activation: peer.activation?,
                    })));
                }
            }
        }
    }
    tokio::join!(active.shutdown(), pings.shutdown());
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
            changed = true;
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p2p_neighbors::NeighborSettings;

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
        let fixture = include_str!("../../../tools/java-oracles/p2p-node-information/wire.jsonl")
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
