//! Transport and timer adapter for the session owner's scheduled V2 work.

use std::{
    future::{Future, pending},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use jiff::SignedDuration;
use serde::Deserialize;
use tokio::{
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep, sleep_until, timeout},
};

use super::{
    ConfigureError, Owner,
    initiation::{Claim, Initiation, Receipt, Work},
    initiation_codec::{Message, valid_activation_delay},
    prepare_service::{LocalContact, Members, Membership, PeerContact, Preparation, same_session},
};
use crate::offload_settings::LogicalWindow;

type Request = Pin<Box<dyn Future<Output = Option<Vec<u8>>> + Send>>;
type SendRequest = Arc<dyn Fn(String, Arc<[u8]>) -> Request + Send + Sync>;

pub struct ScheduleTransport {
    local: LocalContact,
    membership: Membership,
    send: SendRequest,
}

pub(super) struct Scheduled {
    transport: ScheduleTransport,
    inbox: mpsc::Receiver<Packet>,
    initiation: Initiation,
    forwarding: Option<JoinHandle<()>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct StartBody {
    pub(super) first_epoch: i64,
    #[serde(deserialize_with = "crate::offload_settings::duration_nanos")]
    pub(super) activation_delay: i128,
}

pub(super) struct Start {
    pub(super) session: String,
    pub(super) body: StartBody,
    pub(super) permit: tokio::sync::OwnedSemaphorePermit,
    pub(super) reply: oneshot::Sender<Result<(), ConfigureError>>,
}

pub(super) struct Packet {
    pub(super) sender: String,
    pub(super) bytes: Arc<[u8]>,
    pub(super) reply: oneshot::Sender<Vec<u8>>,
}

#[derive(Clone)]
pub struct ScheduleInbox(mpsc::Sender<Packet>);

impl ScheduleInbox {
    pub fn enqueue(&self, sender: &str, bytes: &[u8]) -> Option<oneshot::Receiver<Vec<u8>>> {
        if bytes.is_empty() || bytes.len() > super::initiation_codec::MAX_PACKET_BYTES {
            return None;
        }
        let permit = self.0.try_reserve().ok()?;
        let (reply, result) = oneshot::channel();
        permit.send(Packet {
            sender: sender.to_owned(),
            bytes: Arc::from(bytes),
            reply,
        });
        Some(result)
    }
}

impl ScheduleTransport {
    /// The caller binds the initiation topic separately from auction requests.
    /// The supplied future must be cancellable by dropping it.
    pub fn new<F>(
        local: impl Fn() -> Option<PeerContact> + Send + Sync + 'static,
        membership: impl Fn() -> Members + Send + Sync + 'static,
        send: impl Fn(String, Arc<[u8]>) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = Option<Vec<u8>>> + Send + 'static,
    {
        Self {
            local: Arc::new(local),
            membership: Arc::new(membership),
            send: Arc::new(move |peer, bytes| Box::pin(send(peer, bytes))),
        }
    }
}

impl Scheduled {
    pub(super) fn attach(transport: ScheduleTransport) -> (Self, ScheduleInbox) {
        let (ingress, inbox) = mpsc::channel(16);
        (
            Self {
                transport,
                inbox,
                initiation: Initiation::default(),
                forwarding: None,
            },
            ScheduleInbox(ingress),
        )
    }

    pub(super) fn contacts(&self) -> (LocalContact, Membership) {
        (
            Arc::clone(&self.transport.local),
            Arc::clone(&self.transport.membership),
        )
    }

    pub(super) fn armed(&self) -> bool {
        self.initiation.is_armed()
    }

    pub(super) fn configuration(&self) -> Option<&super::Snapshot> {
        self.initiation.configuration()
    }

    pub(super) fn disarm(&mut self) {
        self.initiation.disarm();
        self.stop_forwarding();
    }

    fn stop_forwarding(&mut self) {
        if let Some(task) = self.forwarding.take() {
            task.abort();
        }
    }

    fn forward(
        &mut self,
        bytes: Arc<[u8]>,
        incarnation: Arc<str>,
        members: Members,
        parallelism: usize,
        duration: Duration,
    ) {
        self.stop_forwarding();
        if members.is_empty() {
            return;
        }
        let send = Arc::clone(&self.transport.send);
        let membership = Arc::clone(&self.transport.membership);
        let local = Arc::clone(&self.transport.local);
        self.forwarding = Some(tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            for (peer, identity) in members.iter() {
                while tasks.len() >= parallelism {
                    tasks.join_next().await;
                }
                let peer = peer.clone();
                let identity = identity.clone();
                let bytes = Arc::clone(&bytes);
                let send = Arc::clone(&send);
                let membership = Arc::clone(&membership);
                let local = Arc::clone(&local);
                let incarnation = Arc::clone(&incarnation);
                tasks.spawn(async move {
                    for attempt in 0..3 {
                        if !same_session(&local, &incarnation)
                            || (membership)().get(&peer) != Some(&identity)
                        {
                            break;
                        }
                        if matches!(timeout(duration, send(peer.clone(), Arc::clone(&bytes))).await,
                            Ok(Some(reply)) if reply == [1])
                        {
                            break;
                        }
                        if attempt < 2 {
                            sleep(Duration::from_millis(20)).await;
                        }
                    }
                });
            }
            while tasks.join_next().await.is_some() {}
        }));
    }

    pub(super) fn activated(&mut self, epoch: i64) {
        self.initiation.activated(epoch);
    }
}

impl Drop for Scheduled {
    fn drop(&mut self) {
        self.stop_forwarding();
    }
}

pub(super) enum Event {
    Work(Work),
    Packet(Packet),
}

pub(super) async fn next(scheduled: &mut Option<Scheduled>) -> Event {
    let Some(scheduled) = scheduled else {
        return pending().await;
    };
    loop {
        let deadline = scheduled.initiation.next_deadline();
        let membership = &scheduled.transport.membership;
        tokio::select! {
            Some(packet) = scheduled.inbox.recv() => return Event::Packet(packet),
            result = scheduled.initiation.status_ready(|peer, incarnation| {
                membership().get(peer).is_some_and(|contact| contact.incarnation == incarnation)
            }) => {
                if let Some(claim) = result { return Event::Work(Work::Prepare(claim)); }
            }
            () = async {
                if let Some(deadline) = deadline { sleep_until(deadline).await; }
                else { pending().await }
            } => {
                if let Some(work) = scheduled.initiation.tick(Instant::now()) { return Event::Work(work); }
            }
        }
    }
}

impl Scheduled {
    fn reply(
        &mut self,
        packet: Packet,
        node_id: &str,
        peers_current: bool,
        read_only: bool,
    ) -> Option<Claim> {
        let result = peers_current
            .then(|| {
                let local = (self.transport.local)()?;
                let (message, contact) = self.decode_inbound(&packet)?;
                Some((message, contact, local.incarnation))
            })
            .flatten()
            .map(|(message, contact, incarnation)| {
                let sender = (packet.sender.as_str(), contact.incarnation.as_str());
                let local = (node_id, incarnation.as_str());
                let send = &self.transport.send;
                let active = &self.transport.local;
                if read_only {
                    self.initiation.existing_receipt(sender, &message, local)
                } else {
                    self.initiation.receive(
                        sender,
                        message,
                        local,
                        Instant::now(),
                        |peer, request| {
                            let send = Arc::clone(send);
                            let active = Arc::clone(active);
                            let incarnation = incarnation.clone();
                            async move {
                                if !same_session(&active, &incarnation) {
                                    return None;
                                }
                                let reply = send(peer, request.into()).await;
                                same_session(&active, &incarnation)
                                    .then_some(reply)
                                    .flatten()
                            }
                        },
                    )
                }
            });
        let (reply, claim) = match result {
            Some(Receipt::Status(status)) => (status.encode().unwrap_or_else(|| vec![0]), None),
            Some(Receipt::Prepare(claim)) => (vec![1], Some(claim)),
            Some(Receipt::Accept) => (vec![1], None),
            Some(Receipt::Reject) | None => (vec![0], None),
        };
        let _ = packet.reply.send(reply);
        claim
    }

    fn decode_inbound(&self, packet: &Packet) -> Option<(Message, PeerContact)> {
        let message = Message::decode(&packet.bytes)?;
        let contact = (self.transport.membership)().get(&packet.sender)?.clone();
        Some((message, contact))
    }
}

/// Catalog and auction futures can be waiting on I/O while peers ask for
/// receipts or STATUS. Poll both on the same task without claiming new work.
pub(super) async fn while_busy<F: Future>(
    scheduled: &mut Option<Scheduled>,
    node_id: &str,
    peers_current: &impl Fn() -> bool,
    work: F,
) -> F::Output {
    let Some(scheduled) = scheduled else {
        return work.await;
    };
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            result = &mut work => return result,
            Some(packet) = scheduled.inbox.recv() => {
                scheduled.reply(packet, node_id, peers_current(), true);
            }
        }
    }
}

impl Owner {
    pub(super) fn arm(&mut self, command: Start) {
        let Start {
            session,
            body,
            permit,
            reply,
        } = command;
        let result = self.arm_schedule(&session, body);
        drop(permit);
        let _ = reply.send(result);
    }

    fn arm_schedule(&mut self, session: &str, body: StartBody) -> Result<(), ConfigureError> {
        let scheduled = self.scheduled.as_mut().ok_or(ConfigureError::Conflict)?;
        let configuration = self
            .state
            .offload_inputs()
            .snapshot()
            .ok_or(ConfigureError::Conflict)?;
        let settings = &configuration.settings;
        if settings.session_id.as_deref() != Some(session)
            || !self.lifecycle.accepts_session(session)
            || !settings.scheduled
            || !scheduled.armed() && !self.lifecycle.can_stage(session, body.first_epoch)
        {
            return Err(ConfigureError::Conflict);
        }
        let delay = i64::try_from(body.activation_delay)
            .ok()
            .map(SignedDuration::from_nanos)
            .filter(|delay| {
                valid_activation_delay(*delay) && *delay >= settings.negotiation.auction_budget
            })
            .ok_or(ConfigureError::Invalid("invalid activation delay"))?;
        if body.first_epoch < 0 || settings.logical_labels(body.first_epoch).is_none() {
            return Err(ConfigureError::Invalid("invalid first epoch"));
        }
        let grid = (settings.anchor, settings.period);
        if !scheduled
            .initiation
            .arm(configuration, body.first_epoch, delay, Instant::now())
        {
            return Err(ConfigureError::Conflict);
        }
        self.lifecycle
            .session
            .get_or_insert_with(|| Arc::from(session));
        self.lifecycle.grid = Some(grid);
        self.administration
            .send_modify(|status| status.automatic_armed = true);
        Ok(())
    }

    pub(super) fn receive_proposal(
        &mut self,
        packet: Packet,
        peers_current: bool,
    ) -> Option<Claim> {
        self.scheduled
            .as_mut()
            .expect("packet from scheduled inbox")
            .reply(packet, &self.node_id, peers_current, false)
    }

    pub(super) async fn prepare_claim<S, F>(
        &mut self,
        claim: Claim,
        send: &S,
        peers_current: &impl Fn() -> bool,
    ) where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let prepared = self.run_claim(claim, send, peers_current).await;
        self.scheduled
            .as_mut()
            .expect("scheduled owner")
            .initiation
            .prepared(claim.epoch, prepared);
    }

    async fn run_claim<S, F>(
        &mut self,
        claim: Claim,
        send: &S,
        peers_current: &impl Fn() -> bool,
    ) -> bool
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let scheduled = self.scheduled.as_mut().expect("scheduled owner");
        let Some(local) = (scheduled.transport.local)() else {
            return false;
        };
        let incarnation: Arc<str> = local.incarnation.into();
        let Some(message) = scheduled
            .initiation
            .proposal(claim, (&self.node_id, &incarnation))
        else {
            return false;
        };
        let settings = &scheduled
            .configuration()
            .expect("armed")
            .settings
            .negotiation;
        let members = (scheduled.transport.membership)();
        if members.len() > settings.max_peers as usize || !peers_current() {
            return false;
        }
        let Some(bytes) = message.encode() else {
            return false;
        };
        scheduled.forward(
            bytes.into(),
            Arc::clone(&incarnation),
            Arc::clone(&members),
            settings.parallelism as usize,
            Duration::try_from(settings.peer_timeout).expect("positive peer timeout"),
        );
        let work = Preparation {
            session: message.session_id,
            epoch: claim.epoch,
            window: LogicalWindow {
                starts_at: message.starts_at,
                ends_at: message.ends_at,
                activation_delay: claim.delay,
            },
            scheduled_at: Some(claim.started),
            incarnation,
            local: Arc::clone(&scheduled.transport.local),
            membership: Arc::clone(&scheduled.transport.membership),
            members: Some(members),
        };
        let mut scheduled = self.scheduled.take();
        let node_id = Arc::clone(&self.node_id);
        let prepared = while_busy(&mut scheduled, &node_id, peers_current, async {
            // An earlier drain can leave admissions fenced while physical work
            // finishes. Retry that retirement before another scheduled prepare.
            if claim.catch_up || self.lifecycle.draining {
                self.administration.send_modify(|status| status.busy = true);
                if !self.drain_and_release().await {
                    self.administration.send_modify(|status| {
                        status.busy = false;
                        status.state = "FAILED";
                    });
                    return false;
                }
            }
            if claim.catch_up {
                self.events.record(super::Sample::catch_up(
                    claim.epoch,
                    self.last_prepared_epoch.max(self.lifecycle.latest),
                    jiff::Timestamp::now(),
                ));
            }
            self.prepare_work(work, send, peers_current).await.is_ok()
        })
        .await;
        self.scheduled = scheduled;
        prepared
    }
}

#[cfg(test)]
fn v2_initiation_test_snapshot() -> Arc<crate::offload_settings::Snapshot> {
    use crate::offload_settings::{OneShotSettings, Snapshot};

    let mut settings = OneShotSettings::decode(include_bytes!(
        "../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
    ))
    .unwrap();
    settings.schema_version = 2;
    settings.scheduled = true;
    settings.session_id = Some("session".into());
    settings.lead_time = SignedDuration::from_secs(5);
    settings.period = SignedDuration::from_secs(60);
    Arc::new(Snapshot {
        revision: 1,
        settings,
    })
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn offload_v2_proposals_cross_two_triangles_once_despite_loss_and_retries() {
    use super::initiation_codec::Kind;
    use std::{
        collections::BTreeMap,
        sync::{Mutex, OnceLock},
    };

    let graph = [
        ("a", ["b", "c"].as_slice()),
        ("b", &["a", "c"]),
        ("c", &["a", "b", "d", "e"]),
        ("d", &["c", "e"]),
        ("e", &["c", "d"]),
    ];
    let config = v2_initiation_test_snapshot();
    let routes = Arc::new(OnceLock::<BTreeMap<String, ScheduleInbox>>::new());
    let attempts = Arc::new(Mutex::new(
        BTreeMap::<(i64, &str, String), Vec<Arc<[u8]>>>::new(),
    ));
    let acknowledged = Arc::new(Mutex::new(BTreeMap::<(i64, &str, String), usize>::new()));
    let contact = |node| PeerContact {
        incarnation: format!("{node}-run"),
        invocation_uri: None,
    };
    let mut nodes = BTreeMap::new();
    let mut inboxes = BTreeMap::new();
    let now = Instant::now();
    for (name, neighbors) in graph {
        let members = Arc::new(
            neighbors
                .iter()
                .map(|&peer| (peer.to_owned(), contact(peer)))
                .collect(),
        );
        let local = contact(name);
        let routes = Arc::clone(&routes);
        let attempts = Arc::clone(&attempts);
        let acknowledged = Arc::clone(&acknowledged);
        let (mut scheduled, inbox) = Scheduled::attach(ScheduleTransport::new(
            move || Some(local.clone()),
            move || Arc::clone(&members),
            move |peer, bytes| {
                let routes = Arc::clone(&routes);
                let attempts = Arc::clone(&attempts);
                let acknowledged = Arc::clone(&acknowledged);
                async move {
                    let message = Message::decode(&bytes).unwrap();
                    assert_eq!(message.kind, Kind::Propose);
                    assert_eq!(message.sender_id, name);
                    let key = (message.epoch, name, peer.clone());
                    let first = {
                        let mut attempts = attempts.lock().unwrap();
                        let packets = attempts.entry(key.clone()).or_default();
                        packets.push(Arc::clone(&bytes));
                        packets.len() == 1
                    };
                    if first && message.epoch == 0 && name == "c" && peer == "d" {
                        return None;
                    }
                    let reply = routes.get().unwrap()[&peer]
                        .enqueue(name, &bytes)?
                        .await
                        .ok()?;
                    assert_eq!(reply, [1]);
                    if first && message.epoch == 0 && name == "c" && peer == "e" {
                        return None;
                    }
                    *acknowledged.lock().unwrap().entry(key).or_default() += 1;
                    Some(reply)
                }
            },
        ));
        assert!(scheduled.initiation.arm(
            Arc::clone(&config),
            0,
            SignedDuration::from_secs(20),
            now
        ));
        inboxes.insert(name.to_owned(), inbox);
        nodes.insert(name, scheduled);
    }
    assert!(routes.set(inboxes).is_ok());

    let relay = |node: &mut Scheduled, name, claim: Claim| {
        let local = contact(name);
        let message = node
            .initiation
            .proposal(claim, (name, &local.incarnation))
            .unwrap();
        let (_, neighbors) = node.contacts();
        node.forward(
            message.encode().unwrap().into(),
            local.incarnation.into(),
            neighbors(),
            4,
            Duration::from_secs(1),
        );
        node.initiation.prepared(claim.epoch, true);
    };
    let mut prepared = BTreeMap::<&str, Vec<i64>>::new();
    let mut activated = BTreeMap::<&str, Vec<i64>>::new();
    for epoch in 0..=1 {
        let deadline = nodes["a"].initiation.next_deadline().unwrap();
        tokio::time::advance(deadline.saturating_duration_since(Instant::now())).await;
        let source = nodes.get_mut("a").unwrap();
        let Some(Work::Prepare(claim)) = source.initiation.tick(Instant::now()) else {
            panic!("only the source initiates epoch {epoch}");
        };
        assert_eq!(claim.epoch, epoch);
        relay(source, "a", claim);
        prepared.entry("a").or_default().push(epoch);
        for _ in 0..80 {
            for (&name, node) in &mut nodes {
                while let Ok(packet) = node.inbox.try_recv() {
                    if let Some(claim) = node.reply(packet, name, true, false) {
                        assert_eq!(claim.epoch, epoch);
                        assert!(!claim.catch_up);
                        let epochs = prepared.entry(name).or_default();
                        assert_ne!(epochs.last(), Some(&epoch), "duplicate claim at {name}");
                        relay(node, name, claim);
                        epochs.push(epoch);
                    }
                }
            }
            if nodes.values().all(|node| {
                node.forwarding
                    .as_ref()
                    .is_some_and(JoinHandle::is_finished)
            }) && prepared
                .values()
                .all(|epochs| epochs.last() == Some(&epoch))
                && prepared.len() == nodes.len()
            {
                break;
            }
            tokio::time::advance(Duration::from_millis(5)).await;
        }
        for (&name, node) in &mut nodes {
            assert_eq!(prepared[name], (0..=epoch).collect::<Vec<_>>(), "{name}");
            assert!(node.forwarding.take().unwrap().is_finished(), "{name}");
            assert!(node.inbox.try_recv().is_err(), "{name}");
            let activation = node.initiation.next_deadline().unwrap();
            assert!(
                node.initiation
                    .tick(activation - Duration::from_nanos(1))
                    .is_none()
            );
            assert!(
                matches!(node.initiation.tick(activation), Some(Work::Activate(id)) if id == epoch)
            );
            node.activated(epoch);
            assert!(node.initiation.tick(activation).is_none());
            activated.entry(name).or_default().push(epoch);
        }
    }
    assert_eq!(prepared, activated);
    let attempts = attempts.lock().unwrap();
    let acknowledged = acknowledged.lock().unwrap();
    assert_eq!(attempts.len(), 24);
    for (edge, packets) in attempts.iter() {
        let retries = edge.0 == 0 && edge.1 == "c" && matches!(edge.2.as_str(), "d" | "e");
        assert_eq!(packets.len(), if retries { 2 } else { 1 }, "{edge:?}");
        assert!(
            packets.iter().all(|packet| packet == &packets[0]),
            "{edge:?}"
        );
        assert_eq!(acknowledged[edge], 1, "{edge:?}");
    }
}

#[cfg(all(test, offload_one_shot))]
#[tokio::test]
async fn v2_scheduled_packets_use_the_selected_peer_application_channel() {
    use crate::{
        offload_p2p_ingress::{INITIATION_TOPIC, ScheduleIngress},
        p2p_membership_service::{ApplicationResponder, MembershipService},
        p2p_membership_sync::Member,
    };
    use serde_json::json;
    use std::{
        io::ErrorKind,
        sync::atomic::{AtomicBool, Ordering},
    };

    let bind = "127.0.0.1:0".parse().unwrap();
    let member = |id: &str| Member {
        id: id.into(),
        address: String::new(),
        alias: None,
        namespace: "default".into(),
    };
    let ingress = ScheduleIngress::new();
    let eligible = Arc::new(AtomicBool::new(true));
    let selected = Arc::clone(&eligible);
    let receiver = MembershipService::start_with_host(
        bind,
        member("edge-b"),
        vec![],
        8,
        None,
        Some(ApplicationResponder::new(vec![
            crate::offload_runtime::schedule_route(
                ingress.replies(),
                move |member| member.id == "edge-a" && selected.load(Ordering::Acquire),
                Duration::from_secs(2),
            ),
        ])),
    )
    .await
    .unwrap();
    let sender = MembershipService::start(
        bind,
        member("edge-a"),
        vec![receiver.address().to_string()],
        8,
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(8), async {
        let _ = sender
            .subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "edge-b"))
            .await
            .unwrap();
        let _ = receiver
            .subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "edge-a"))
            .await
            .unwrap();
    })
    .await
    .unwrap();
    let client = sender.application_client();
    let ask = |bytes| client.request("edge-b", INITIATION_TOPIC, bytes, Duration::from_secs(2));
    let message = json!({
        "schemaVersion": 2, "kind": "STATUS_REQUEST",
        "sessionId": "scheduled", "senderId": "edge-a", "incarnation": "run-a",
        "epoch": 2, "startsAt": "2026-10-04T10:00:00Z",
        "endsAt": "2026-10-04T10:00:30Z", "activationDelay": "PT10S"
    });
    let wire = serde_json::to_vec(&message).unwrap();
    assert_eq!(ask(wire.clone()).await.unwrap(), [0]);

    let (to_owner, mut inbound) = mpsc::channel(1);
    ingress.publish(Some(ScheduleInbox(to_owner)));
    assert_eq!(
        ask(vec![b' '; super::initiation_codec::MAX_PACKET_BYTES + 1])
            .await
            .unwrap(),
        [0]
    );
    let (reply, ()) = tokio::join!(ask(wire.clone()), async {
        let packet = timeout(Duration::from_secs(1), inbound.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(packet.sender, "edge-a");
        let mut status = Message::decode(&packet.bytes).unwrap();
        status.kind = super::initiation_codec::Kind::Status;
        status.sender_id = "edge-b".into();
        status.incarnation = "run-b".into();
        packet.reply.send(status.encode().unwrap()).unwrap();
    });
    let status = Message::decode(&reply.unwrap()).unwrap();
    assert_eq!(status.sender_id, "edge-b");
    assert_eq!(status.epoch, 2);

    eligible.store(false, Ordering::Release);
    assert!(
        receiver
            .subscribe()
            .borrow()
            .iter()
            .any(|peer| peer.id == "edge-a")
    );
    let rejected = client
        .request("edge-b", INITIATION_TOPIC, wire, Duration::from_millis(250))
        .await
        .unwrap_err();
    assert_eq!(rejected.kind(), ErrorKind::TimedOut);
    assert!(matches!(
        inbound.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    eligible.store(true, Ordering::Release);

    let local = PeerContact {
        incarnation: "run-b".into(),
        invocation_uri: None,
    };
    let members = Arc::new(std::collections::BTreeMap::from([(
        "edge-a".into(),
        PeerContact {
            incarnation: "run-a".into(),
            invocation_uri: None,
        },
    )]));
    let attach = || {
        let local = local.clone();
        let members = Arc::clone(&members);
        Scheduled::attach(ScheduleTransport::new(
            move || Some(local.clone()),
            move || Arc::clone(&members),
            |_, _| std::future::ready(None),
        ))
    };
    let (mut owner, inbox) = attach();
    ingress.publish(Some(inbox.clone()));
    let config = v2_initiation_test_snapshot();
    let delay = SignedDuration::from_secs(20);
    let proposal = |epoch| {
        let mut source = Initiation::default();
        let now = Instant::now();
        assert!(source.arm(Arc::clone(&config), epoch, delay, now));
        let Some(Work::Prepare(claim)) = source.tick(now) else {
            panic!("source proposes epoch {epoch}");
        };
        source
            .proposal(claim, ("edge-a", "run-a"))
            .unwrap()
            .encode()
            .unwrap()
    };
    assert!(
        owner
            .initiation
            .arm(Arc::clone(&config), 0, delay, Instant::now())
    );
    owner.disarm();

    async fn deliver(owner: &mut Scheduled) -> Option<Claim> {
        let packet = timeout(Duration::from_secs(1), owner.inbox.recv())
            .await
            .unwrap()
            .unwrap();
        owner.reply(packet, "edge-b", true, false)
    }

    let (rejected, claim) = tokio::join!(ask(proposal(0)), deliver(&mut owner));
    assert_eq!(rejected.unwrap(), [0]);
    assert!(claim.is_none());
    assert!(
        owner
            .initiation
            .arm(Arc::clone(&config), 1, delay, Instant::now())
    );
    let (stale, claim) = tokio::join!(ask(proposal(0)), deliver(&mut owner));
    assert_eq!(stale.unwrap(), [0]);
    assert!(claim.is_none());

    let current = proposal(1);
    let mut wrong_session = Message::decode(&current).unwrap();
    wrong_session.session_id = "other-session".into();
    let mut old_incarnation = Message::decode(&current).unwrap();
    old_incarnation.incarnation = "old-run".into();
    let mut shifted_labels = Message::decode(&current).unwrap();
    let shift = SignedDuration::from_secs(1);
    shifted_labels.starts_at = shifted_labels.starts_at.checked_add(shift).unwrap();
    shifted_labels.ends_at = shifted_labels.ends_at.checked_add(shift).unwrap();
    let mut old_version = Message::decode(&current).unwrap();
    old_version.schema_version = 1;
    for (reason, invalid) in [
        ("session", wrong_session),
        ("incarnation", old_incarnation),
        ("UTC labels", shifted_labels),
        ("schema version", old_version),
    ] {
        let bytes = serde_json::to_vec(&invalid).unwrap();
        let (rejected, claim) = tokio::join!(ask(bytes), deliver(&mut owner));
        assert_eq!(rejected.unwrap(), [0], "{reason}");
        assert!(claim.is_none(), "{reason}");
    }

    let (accepted, claim) = tokio::join!(ask(current.clone()), deliver(&mut owner));
    assert_eq!(accepted.unwrap(), [1]);
    let claim = claim.unwrap();
    assert_eq!(claim.epoch, 1);
    assert!(!claim.catch_up);
    let (duplicate, claim) = tokio::join!(ask(current), deliver(&mut owner));
    assert_eq!(duplicate.unwrap(), [1]);
    assert!(claim.is_none());

    let next = proposal(2);
    let mut retained_reply = inbox.enqueue("edge-a", &next).unwrap();
    assert_eq!(owner.inbox.len(), 1);
    assert_eq!(
        retained_reply.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    );
    ingress.publish(None);
    assert_eq!(ask(next.clone()).await.unwrap(), [0]);
    owner.disarm();
    drop(owner);
    let (mut successor, successor_inbox) = attach();
    assert!(successor.initiation.arm(config, 2, delay, Instant::now()));
    ingress.publish(Some(successor_inbox));
    assert!(retained_reply.await.is_err());
    assert!(inbox.enqueue("edge-a", &next).is_none());
    assert!(successor.inbox.is_empty());
    let (accepted, claim) = tokio::join!(ask(next), deliver(&mut successor));
    assert_eq!(accepted.unwrap(), [1]);
    assert_eq!(claim.unwrap().epoch, 2);
    sender.close().await.unwrap();
    receiver.close().await.unwrap();
}
