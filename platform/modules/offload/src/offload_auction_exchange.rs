//! Drives phase exchanges over a bounded transport adapter.

use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{
    sync::mpsc,
    time::{Instant, Interval, MissedTickBehavior, interval, sleep_until, timeout_at},
};

use super::{ConfiguredEpoch, Phase, Progress};
use crate::offload_inbound::InboundPeer;
use crate::offload_round_inbox::Receipt;

const PEER_POLL: Duration = Duration::from_millis(10);

impl ConfiguredEpoch {
    pub(crate) fn inbound_channel(
        &self,
    ) -> (mpsc::Sender<InboundPeer>, mpsc::Receiver<InboundPeer>) {
        mpsc::channel(self.coordinator.queue_capacity())
    }

    pub(crate) async fn drive<S, F>(
        &mut self,
        inbound: &mut mpsc::Receiver<InboundPeer>,
        send: &S,
        peers_current: impl Fn() -> bool,
        rejected: impl FnMut(InboundPeer),
    ) -> Progress
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let deadline =
            self.started + Duration::from_nanos(self.coordinator.auction_deadline_nanos() as u64);
        let mut exchange = Exchange {
            inbound,
            send,
            peers_current,
            rejected,
            deadline,
            watch: interval(PEER_POLL),
            inbound_open: true,
        };
        exchange
            .watch
            .set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            match self.advance((exchange.peers_current)()) {
                Progress::Waiting => {}
                Progress::Advanced => continue,
                done => return done,
            }
            let hello = self.coordinator.position().1 == Phase::Hello;
            if let Err(failure) = exchange.send_pending(self, hello).await {
                return self.coordinator.abort(failure);
            }
            match self.advance((exchange.peers_current)()) {
                Progress::Waiting => {}
                Progress::Advanced => continue,
                done => return done,
            }
            let wake = if hello {
                (Instant::now() + PEER_POLL).min(deadline)
            } else {
                deadline
            };
            loop {
                if let Err(failure) = exchange.wait_for_inbound(self, wake).await {
                    return self.coordinator.abort(failure);
                }
                if !hello || Instant::now() >= wake {
                    break;
                }
            }
        }
    }
}

struct Exchange<'a, S, L, R> {
    inbound: &'a mut mpsc::Receiver<InboundPeer>,
    send: &'a S,
    peers_current: L,
    rejected: R,
    deadline: Instant,
    watch: Interval,
    inbound_open: bool,
}

impl<S, F, L, R> Exchange<'_, S, L, R>
where
    S: Fn(String, Arc<[u8]>) -> F,
    F: Future<Output = Option<Vec<u8>>>,
    L: Fn() -> bool,
    R: FnMut(InboundPeer),
{
    async fn send_pending(
        &mut self,
        epoch: &mut ConfiguredEpoch,
        hello: bool,
    ) -> Result<(), Progress> {
        let peers = Arc::clone(epoch.coordinator.auction().peers());
        let mut peers = peers.keys();
        let position = epoch.coordinator.position();
        let limit = if hello { 1 } else { epoch.parallelism };
        let attempts = if hello { 1 } else { 2 };
        let mut pending = FuturesUnordered::new();
        loop {
            while pending.len() < limit {
                let Some(peer) = peers.next() else { break };
                let Some(bytes) = epoch.request(peer).map_err(|_| Progress::AuctionFailed)? else {
                    continue;
                };
                pending.push(send_peer(
                    self.send,
                    peer.clone(),
                    bytes.into(),
                    epoch.peer_timeout,
                    self.deadline,
                    attempts,
                ));
            }
            if pending.is_empty() {
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = sleep_until(self.deadline) => return Err(Progress::Expired),
                _ = self.watch.tick() => self.check_peers()?,
                result = pending.next() => {
                    let (peer, accepted) = result.expect("outbound requests remain");
                    self.check_peers()?;
                    if accepted {
                        if !epoch.acknowledge(&peer, position, &[1]) {
                            return Err(Progress::Expired);
                        }
                    } else if !hello {
                        return Err(if Instant::now() >= self.deadline { Progress::Expired } else { Progress::AuctionFailed });
                    }
                }
                incoming = self.inbound.recv(), if self.inbound_open => self.deliver(epoch, incoming),
            }
        }
    }

    async fn wait_for_inbound(
        &mut self,
        epoch: &mut ConfiguredEpoch,
        wake: Instant,
    ) -> Result<(), Progress> {
        tokio::select! {
            biased;
            _ = sleep_until(wake) => Ok(()),
            _ = self.watch.tick() => self.check_peers(),
            incoming = self.inbound.recv(), if self.inbound_open => {
                self.deliver(epoch, incoming);
                Ok(())
            }
        }
    }

    fn deliver(&mut self, epoch: &mut ConfiguredEpoch, incoming: Option<InboundPeer>) {
        if let Some(incoming) = incoming {
            let receipt = epoch.receive(
                incoming.topic,
                &incoming.sender,
                &incoming.bytes,
                (self.peers_current)(),
            );
            if receipt == Receipt::Rejected {
                (self.rejected)(incoming);
            } else {
                let _ = incoming.reply.send(receipt);
            }
        } else {
            self.inbound_open = false;
        }
    }

    fn check_peers(&self) -> Result<(), Progress> {
        (self.peers_current)()
            .then_some(())
            .ok_or(Progress::PeerChanged)
    }
}

async fn send_peer<S, F>(
    send: &S,
    peer: String,
    bytes: Arc<[u8]>,
    peer_timeout: Duration,
    deadline: Instant,
    attempts: usize,
) -> (String, bool)
where
    S: Fn(String, Arc<[u8]>) -> F,
    F: Future<Output = Option<Vec<u8>>>,
{
    for _ in 0..attempts {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let until = (now + peer_timeout).min(deadline);
        if matches!(timeout_at(until, send(peer.clone(), Arc::clone(&bytes))).await,
            Ok(Some(reply)) if reply == [1])
        {
            return (peer, true);
        }
    }
    (peer, false)
}

#[tokio::test(start_paused = true)]
async fn retries_reuse_packet_and_are_bounded_by_the_auction_deadline() {
    let packets = std::cell::RefCell::new(Vec::new());
    let started = Instant::now();
    let deadline = started + Duration::from_millis(12);
    let send = |peer: String, bytes: Arc<[u8]>| {
        assert_eq!(peer, "neighbor");
        packets.borrow_mut().push((Instant::now(), bytes));
        std::future::pending::<Option<Vec<u8>>>()
    };
    let (peer, accepted) = send_peer(
        &send,
        "neighbor".into(),
        Arc::from(&b"batch"[..]),
        Duration::from_millis(8),
        deadline,
        2,
    )
    .await;
    assert_eq!(peer, "neighbor");
    assert!(!accepted);
    assert_eq!(Instant::now(), deadline);
    let packets = packets.into_inner();
    assert_eq!(packets.len(), 2);
    assert_eq!(packets[0].0, started);
    assert_eq!(packets[1].0, started + Duration::from_millis(8));
    assert!(Arc::ptr_eq(&packets[0].1, &packets[1].1));
}
