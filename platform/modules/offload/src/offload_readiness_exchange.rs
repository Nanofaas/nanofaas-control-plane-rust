//! Confirms replica grants while servicing the bounded readiness inbox.

use std::{future::Future, sync::Arc, time::Duration};

use tokio::{
    sync::mpsc,
    time::{Instant, sleep_until, timeout_at},
};

use super::LogicalEpochs;
use crate::AppState;
use crate::offload_actuation::{ActivationOutcome, ActuationError, generation_is_current};
use crate::offload_auction_codec::Phase;
use crate::offload_coordinator::epoch_tick;
use crate::offload_inbound::InboundPeer;
use crate::offload_readiness::{AckFailure, Readiness};
use crate::offload_round_inbox::{EpochTopic, Receipt};

const RETRY_DELAY: Duration = Duration::from_millis(20);

impl LogicalEpochs {
    /// Actuate a staged epoch and return the final plan and realized capacity.
    /// A replay of this epoch shares the installed plan and skips all mutations.
    pub(crate) async fn activate<S, F>(
        &mut self,
        state: &AppState,
        session: &str,
        epoch: i64,
        inbound: &mut mpsc::Receiver<InboundPeer>,
        send: &S,
        peers_current: impl Fn() -> bool,
    ) -> Result<ActivationOutcome, ActuationError>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        self.activate_local(state, session, epoch).await?;
        let (preparation_budget, peer_timeout) = self.preparation_limits(
            self.active
                .as_ref()
                .and_then(|active| active.configuration.as_deref()),
        );
        let reserve = Duration::from_millis(100).min(preparation_budget / 10);
        let actuation = self
            .active_for(session, epoch)
            .ok_or(ActuationError::Phase)?;
        if let Some(outcome) = actuation.activation_outcome() {
            return Ok(outcome);
        }
        if !actuation.readiness_open() {
            return Err(ActuationError::Phase);
        }
        let (timing, deadline) = actuation
            .confirmation_window()
            .ok_or(ActuationError::Phase)?;
        let readiness = actuation.readiness().ok_or(ActuationError::Phase)?;
        let mut exchange = Exchange {
            readiness,
            inbound,
            deadline,
            origin: timing.origin,
            peers_current,
            generation: |name: &str, generation| generation_is_current(state, name, generation),
        };
        let complete = exchange.run(send, peer_timeout, reserve).await?;
        actuation.finish(state, complete)?;
        let outcome = actuation
            .activation_outcome()
            .ok_or(ActuationError::Phase)?;
        if !self.publish_active() {
            return Err(ActuationError::Phase);
        }
        Ok(outcome)
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    pub(crate) async fn confirm_v1<S, F>(
        &mut self,
        state: &AppState,
        epoch: i64,
        inbound: &mut mpsc::Receiver<InboundPeer>,
        send: &S,
        peers_current: impl Fn() -> bool,
    ) -> Result<ActivationOutcome, ActuationError>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        if !peers_current() {
            return Err(ActuationError::Phase);
        }
        self.prepare_v1(state, epoch).await?;
        let (preparation_budget, peer_timeout) = self.preparation_limits(
            self.pending
                .as_ref()
                .and_then(|pending| pending.configuration.as_deref()),
        );
        let reserve = Duration::from_millis(100).min(preparation_budget / 10);
        let actuation = &mut self
            .pending
            .as_mut()
            .ok_or(ActuationError::Phase)?
            .actuation;
        let deadline = actuation.preparation_deadline();
        let origin = actuation.legacy_origin().ok_or(ActuationError::Phase)?;
        if !actuation.readiness_open() || !peers_current() {
            return Err(ActuationError::Phase);
        }
        let readiness = actuation.readiness().ok_or(ActuationError::Phase)?;
        let mut exchange = Exchange {
            readiness,
            inbound,
            deadline,
            origin,
            peers_current: &peers_current,
            generation: |name: &str, generation| generation_is_current(state, name, generation),
        };
        let complete = exchange.run(send, peer_timeout, reserve).await?;
        if !peers_current() {
            return Err(ActuationError::Phase);
        }
        self.finish_v1(state, epoch, complete)
    }

    #[cfg(all(feature = "forecasting", offload_profiles))]
    pub(crate) fn receive_legacy_readiness(
        &mut self,
        state: &AppState,
        incoming: InboundPeer,
        utc: Option<jiff::Timestamp>,
    ) {
        let receipt = self
            .pending
            .as_mut()
            .and_then(|pending| {
                let actuation = &mut pending.actuation;
                let origin = actuation.legacy_origin()?;
                let readiness = actuation.legacy_replay(utc?)?;
                Some(readiness.receive(
                    &incoming.sender,
                    &incoming.bytes,
                    epoch_tick(origin, Instant::now()),
                    true,
                    |name, generation| generation_is_current(state, name, generation),
                ))
            })
            .unwrap_or(Receipt::Rejected);
        let _ = incoming.reply.send(receipt);
    }

    /// Keep processing correlated retries after finalizing the published picker.
    pub(crate) fn receive_readiness(
        &mut self,
        state: &AppState,
        session: &str,
        epoch: i64,
        incoming: InboundPeer,
        peers_current: bool,
    ) {
        if incoming.topic != EpochTopic::Readiness {
            let _ = incoming.reply.send(Receipt::Rejected);
            return;
        }
        let receipt = self
            .active_for(session, epoch)
            .and_then(|actuation| {
                let (timing, _) = actuation.confirmation_window()?;
                Some((actuation.readiness()?, timing))
            })
            .map_or(Receipt::Rejected, |(readiness, timing)| {
                let now = timing.tick(Instant::now());
                readiness.receive(
                    &incoming.sender,
                    &incoming.bytes,
                    now,
                    peers_current,
                    |name, generation| generation_is_current(state, name, generation),
                )
            });
        let _ = incoming.reply.send(receipt);
    }
}

struct Exchange<'a, P, G> {
    readiness: &'a mut Readiness,
    inbound: &'a mut mpsc::Receiver<InboundPeer>,
    deadline: Instant,
    origin: Instant,
    peers_current: P,
    generation: G,
}

impl<P, G> Exchange<'_, P, G>
where
    P: Fn() -> bool,
    G: Fn(&str, i64) -> bool,
{
    async fn run<S, F>(
        &mut self,
        send: &S,
        peer_timeout: Duration,
        reserve: Duration,
    ) -> Result<bool, ActuationError>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let peers = Arc::clone(self.readiness.peers());
        let mut remaining = (2 * peers.len()).max(1) as u32;
        let mut complete = true;

        for phase in [Phase::Ready, Phase::ReadyAck] {
            for peer in peers.keys() {
                if phase == Phase::ReadyAck {
                    self.wait_for_ready(peer, reserve).await;
                    complete &= self.readiness.received_ready(peer);
                }
                let Some(bytes) = self
                    .readiness
                    .request(peer, phase)
                    .map_err(ActuationError::Codec)?
                else {
                    complete &= phase != Phase::Ready;
                    continue;
                };
                let now = Instant::now();
                let allowance = (self.deadline.saturating_duration_since(now) / remaining.max(1))
                    .min(peer_timeout);
                remaining = remaining.saturating_sub(1);
                let bytes: Arc<[u8]> = bytes.into();
                let result = self.send(send, peer, &bytes, now + allowance).await;
                let accepted = result == Some(Ok(()));
                let acknowledged = accepted
                    && (phase != Phase::ReadyAck
                        || self.readiness.acknowledge(
                            peer,
                            &bytes,
                            &[1],
                            epoch_tick(self.origin, Instant::now()),
                            (self.peers_current)(),
                            &self.generation,
                        ));
                #[cfg(all(feature = "forecasting", offload_profiles))]
                if phase == Phase::ReadyAck
                    && !acknowledged
                    && let Some(result) = result
                {
                    self.readiness.record_ack_failure(
                        peer,
                        &bytes,
                        result.err().unwrap_or(AckFailure::TransportError),
                    );
                }
                complete &= acknowledged;
            }
        }
        Ok(complete)
    }

    async fn send<S, F>(
        &mut self,
        send: &S,
        peer: &str,
        bytes: &Arc<[u8]>,
        until: Instant,
    ) -> Option<Result<(), AckFailure>>
    where
        S: Fn(String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let mut last_failure = None;
        while Instant::now() < until && (self.peers_current)() {
            let result = self
                .while_receiving(timeout_at(until, send(peer.to_owned(), Arc::clone(bytes))))
                .await;
            let failure = match result {
                Ok(Some(reply)) if reply == [1] => {
                    if Instant::now() < until && (self.peers_current)() {
                        return Some(Ok(()));
                    }
                    AckFailure::Timeout
                }
                Ok(Some(reply)) if reply == [0] => AckFailure::PeerRefused,
                Ok(Some(_)) => AckFailure::TransportError,
                Ok(None) | Err(_) => AckFailure::Timeout,
            };
            last_failure = Some(failure);
            self.while_receiving(sleep_until((Instant::now() + RETRY_DELAY).min(until)))
                .await;
        }
        last_failure.map(Err)
    }

    async fn wait_for_ready(&mut self, peer: &str, reserve: Duration) {
        let until = self.deadline - reserve;
        while Instant::now() < until
            && (self.peers_current)()
            && !self.readiness.received_ready(peer)
        {
            tokio::select! {
                biased;
                _ = sleep_until((Instant::now() + RETRY_DELAY).min(until)) => {}
                Some(incoming) = self.inbound.recv() => self.deliver(incoming),
            }
        }
    }

    fn deliver(&mut self, incoming: InboundPeer) {
        let expected = if self.readiness.is_logical() {
            EpochTopic::Readiness
        } else {
            EpochTopic::LegacyReadiness
        };
        if incoming.topic != expected {
            let _ = incoming.reply.send(Receipt::Rejected);
            return;
        }
        let receipt = self.readiness.receive(
            &incoming.sender,
            &incoming.bytes,
            epoch_tick(self.origin, Instant::now()),
            (self.peers_current)(),
            &self.generation,
        );
        let _ = incoming.reply.send(receipt);
    }

    async fn while_receiving<F: Future>(&mut self, future: F) -> F::Output {
        tokio::pin!(future);
        loop {
            tokio::select! {
                biased;
                result = &mut future => return result,
                Some(incoming) = self.inbound.recv() => self.deliver(incoming),
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn confirmation_retries_without_routing_an_unacknowledged_grant() {
    use crate::offload_auction_codec::LogicalBatch;
    use crate::offload_auction_state::{Assignment, RoundEnvelope};
    use crate::offload_coordinator::{LogicalEpochStart, LogicalEpochTiming};
    use crate::offload_round_inbox::RoundEpoch;
    use std::{cell::RefCell, collections::BTreeMap};
    use tokio::sync::oneshot;

    for lost_ack_replies in [0, 1, usize::MAX] {
        let all_replies_lost = lost_ack_replies == usize::MAX;
        let start = Instant::now();
        let mut epoch = RoundEpoch {
            epoch: 1,
            starts_at: 0,
            ends_at: 1_000_000_000,
            max_rounds: 2,
            quantum: 1.0,
            session: Some("session".into()),
            deadline: 0,
        };
        let (_, timing) = LogicalEpochTiming::capture(
            &epoch,
            LogicalEpochStart {
                origin: start,
                started: start,
                activation_delay: Duration::from_millis(10),
                auction_budget: Duration::from_millis(5),
            },
        )
        .unwrap();
        epoch.deadline = timing.tick(timing.expiry);
        let grant = Assignment {
            id: "capacity".into(),
            buyer: "buyer".into(),
            buyer_incarnation: "b".into(),
            seller: "seller".into(),
            seller_incarnation: "s".into(),
            function: "f".into(),
            version: "image".into(),
            seller_generation: 1,
            buyer_generation: 2,
            epoch: 1,
            quantity: 3,
            ready: false,
        };
        let readiness = |sender: &str, incarnation: &str, peer: &str, peer_incarnation: &str| {
            Readiness::new(
                RoundEnvelope {
                    sender: sender.into(),
                    incarnation: incarnation.into(),
                    target: String::new(),
                    epoch: 1,
                    round: 1,
                    message: String::new(),
                    revision: 1,
                    start: epoch.starts_at,
                    end: epoch.ends_at,
                },
                epoch.clone(),
                Arc::new(BTreeMap::from([(peer.into(), peer_incarnation.into())])),
                vec![grant.clone()],
            )
        };
        let mut seller = readiness("seller", "s", "buyer", "b");
        assert!(seller.install_local(&BTreeMap::from([(grant.id.clone(), 2)])));
        let mut buyer = readiness("buyer", "b", "seller", "s");
        let (to_seller, mut seller_inbox) = mpsc::channel::<InboundPeer>(1);
        let (to_buyer, mut buyer_inbox) = mpsc::channel::<InboundPeer>(1);
        let (buyer_finished, mut buyer_done) = oneshot::channel();
        let ack_packets = RefCell::new(Vec::new());
        let send_to_seller = |_: String, bytes: Arc<[u8]>| async {
            let bytes = bytes;
            let batch = LogicalBatch::decode(&bytes)
                .unwrap()
                .for_session("session", 2)
                .unwrap();
            let is_ack = batch.position().1 == Phase::ReadyAck;
            let lose_reply = if is_ack {
                let mut packets = ack_packets.borrow_mut();
                packets.push((Instant::now(), Arc::clone(&bytes)));
                packets.len() <= lost_ack_replies
            } else {
                false
            };
            let (reply, result) = oneshot::channel();
            to_seller
                .send(InboundPeer {
                    topic: EpochTopic::Readiness,
                    sender: "buyer".into(),
                    bytes,
                    reply,
                })
                .await
                .unwrap();
            assert_eq!(result.await.unwrap(), Receipt::Accepted);
            // The seller acted successfully even though its reply was lost.
            (!lose_reply).then_some(vec![1])
        };
        let send_to_buyer = |_: String, bytes: Arc<[u8]>| async {
            let (reply, result) = oneshot::channel();
            to_buyer
                .send(InboundPeer {
                    topic: EpochTopic::Readiness,
                    sender: "seller".into(),
                    bytes,
                    reply,
                })
                .await
                .unwrap();
            Some(result.await.unwrap().wire().to_vec())
        };
        let deadline = start + Duration::from_millis(85);
        let timeout = Duration::from_millis(60);
        let reserve = Duration::from_millis(8);
        let (buyer_completed, seller_completed) = tokio::join!(
            async {
                let mut exchange = Exchange {
                    readiness: &mut buyer,
                    inbound: &mut buyer_inbox,
                    origin: timing.origin,
                    deadline,
                    peers_current: || true,
                    generation: |_: &str, generation| generation == 2,
                };
                let result = exchange
                    .run(&send_to_seller, timeout, reserve)
                    .await
                    .unwrap();
                buyer_finished.send(()).unwrap();
                result
            },
            async {
                let mut exchange = Exchange {
                    readiness: &mut seller,
                    inbound: &mut seller_inbox,
                    origin: timing.origin,
                    deadline,
                    peers_current: || true,
                    generation: |_: &str, generation| generation == 1,
                };
                let result = exchange
                    .run(&send_to_buyer, timeout, reserve)
                    .await
                    .unwrap();
                // The seller has finalized and still acknowledges matching inbound batches.
                exchange.readiness.close();
                exchange.while_receiving(&mut buyer_done).await.unwrap();
                result
            },
        );
        assert!(seller_completed);
        assert_eq!(buyer_completed, !all_replies_lost);
        assert_eq!(seller.committed().next().unwrap().quantity, 2);
        assert!(!seller.has_unconfirmed_outbound());
        assert!(buyer.has_unconfirmed_outbound());
        assert_eq!(
            buyer.committed().next().map(|grant| grant.quantity),
            (!all_replies_lost).then_some(2)
        );
        #[cfg(all(feature = "forecasting", offload_profiles))]
        {
            let (assignment, observed) = buyer.observations().next().unwrap();
            assert_eq!(assignment.id, "capacity");
            assert_eq!(assignment.quantity, 3);
            assert!(observed.ready_received && observed.ack_sent && !observed.ack_received);
            assert_eq!(observed.ack_response_received, !all_replies_lost);
            assert_eq!(
                observed.confirmed_quantity,
                if all_replies_lost { 0 } else { 2 }
            );
            assert_eq!(
                observed.reason.as_str(),
                if all_replies_lost {
                    "TIMEOUT"
                } else {
                    "PARTIAL_READY"
                }
            );
            let (_, observed) = seller.observations().next().unwrap();
            assert!(!observed.ready_received && !observed.ack_sent && observed.ack_received);
            assert!(!observed.ack_response_received);
            assert_eq!(observed.confirmed_quantity, 2);
            assert_eq!(observed.reason.as_str(), "PARTIAL_READY");
        }
        let ack_packets = ack_packets.into_inner();
        assert_eq!(
            ack_packets.len(),
            if all_replies_lost {
                3
            } else {
                lost_ack_replies + 1
            }
        );
        for (index, (at, bytes)) in ack_packets.iter().enumerate() {
            assert_eq!(*at, start + RETRY_DELAY * index as u32);
            assert!(Arc::ptr_eq(bytes, &ack_packets[0].1));
        }
        assert_eq!(
            Instant::now(),
            start
                + if all_replies_lost {
                    timeout
                } else {
                    RETRY_DELAY * lost_ack_replies as u32
                }
        );
    }
}
