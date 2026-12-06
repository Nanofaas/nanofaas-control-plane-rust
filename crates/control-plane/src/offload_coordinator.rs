//! Drives one auction epoch with detached peer requests and phase barriers.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::Instant;

use crate::java_text::java_is_blank;
use crate::offload_auction_codec::{
    Batch, CodecError, LogicalBatch, MAX_BATCH_MESSAGES, Phase, RoundPayload,
};
use crate::offload_auction_state::Assignment;
use crate::offload_auction_state::{AuctionState, RoundStatus, SellerPrices};
use crate::offload_bids::{Bid, BidOptions, Offer};
use crate::offload_readiness::Readiness;
use crate::offload_round_inbox::{Receipt, RoundEpoch, RoundInbox};
use crate::offload_solver::{LocalReplicaSolver, SolveLimits};

enum Outbound {
    Hello,
    Offers(Vec<Offer>),
    Bids(BTreeMap<String, Vec<Bid>>),
    Grants(Vec<Assignment>),
    Check(bool),
}

impl Outbound {
    fn payload(&self, peer: &str) -> RoundPayload<'_> {
        match self {
            Self::Hello => RoundPayload::Hello,
            Self::Offers(items) => RoundPayload::Offers(items),
            Self::Bids(by_peer) => RoundPayload::Bids(by_peer.get(peer).map_or(&[], Vec::as_slice)),
            Self::Grants(items) => RoundPayload::Grants(items),
            Self::Check(changed) => RoundPayload::Check(*changed),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Progress {
    Waiting,
    Advanced,
    Completed,
    Expired,
    PeerChanged,
    AuctionFailed,
}

/// Capture `started` at acceptance, before freezing inputs. The caller uses
/// elapsed nanos from the same origin for incoming receipts and the solver.
pub(crate) struct LogicalEpochStart {
    pub(crate) origin: Instant,
    pub(crate) started: Instant,
    pub(crate) activation_delay: Duration,
    pub(crate) auction_budget: Duration,
}

#[derive(Clone, Copy)]
pub(crate) struct LogicalEpochTiming {
    pub(crate) activation: Instant,
    pub(crate) expiry: Instant,
    pub(crate) origin: Instant,
}

pub(crate) fn epoch_tick(origin: Instant, instant: Instant) -> i64 {
    i64::try_from(instant.saturating_duration_since(origin).as_nanos()).unwrap_or(i64::MAX)
}

impl LogicalEpochTiming {
    pub(crate) fn tick(self, instant: Instant) -> i64 {
        epoch_tick(self.origin, instant)
    }

    pub(crate) fn capture(epoch: &RoundEpoch, start: LogicalEpochStart) -> Option<(i64, Self)> {
        const DAY: Duration = Duration::from_secs(86_400);
        let session = epoch.session.as_deref()?;
        if java_is_blank(session)
            || session.encode_utf16().take(257).count() > 256
            || start.started < start.origin
            || start.activation_delay.is_zero()
            || start.activation_delay > DAY
            || start.auction_budget.is_zero()
            || start.auction_budget > DAY
        {
            return None;
        }
        let period = Duration::from_nanos(
            epoch
                .ends_at
                .checked_sub(epoch.starts_at)?
                .try_into()
                .ok()?,
        );
        if period.is_zero() || period > DAY {
            return None;
        }
        let auction = start
            .started
            .checked_add(start.auction_budget.min(start.activation_delay))?;
        let activation = start.started.checked_add(start.activation_delay)?;
        let expiry = activation.checked_add(period)?;
        let nanos = |instant: Instant| i64::try_from((instant - start.origin).as_nanos()).ok();
        nanos(expiry)?;
        Some((
            nanos(auction)?,
            Self {
                activation,
                expiry,
                origin: start.origin,
            },
        ))
    }
}

pub(crate) struct EpochCoordinator {
    auction: AuctionState,
    inbox: RoundInbox,
    outbound: Outbound,
    acknowledged: BTreeSet<String>,
    received: Vec<Batch>,
    bid_options: BidOptions,
    prices: SellerPrices,
    done: Option<Progress>,
    readiness_taken: bool,
    logical_timing: Option<LogicalEpochTiming>,
}

#[cfg(unix)]
pub(crate) struct ClosedAuction {
    inbox: RoundInbox,
    activation: Instant,
}

#[cfg(unix)]
impl ClosedAuction {
    pub(crate) fn replay(&self, peer: &str, bytes: &[u8], peers_current: bool) -> Receipt {
        if !peers_current || Instant::now() >= self.activation {
            return Receipt::Rejected;
        }
        self.inbox.replay(peer, bytes)
    }
}

impl EpochCoordinator {
    pub(crate) fn open(
        auction: AuctionState,
        mut epoch: RoundEpoch,
        capacity: usize,
        bid_options: BidOptions,
        prices: SellerPrices,
        logical_start: Option<LogicalEpochStart>,
    ) -> Option<Self> {
        let logical_timing = match (epoch.session.is_some(), logical_start) {
            (true, Some(start)) => {
                let (deadline, timing) = LogicalEpochTiming::capture(&epoch, start)?;
                epoch.deadline = deadline;
                Some(timing)
            }
            (false, None) => None,
            _ => return None,
        };
        Self::open_timed(
            auction,
            epoch,
            capacity,
            bid_options,
            prices,
            logical_timing,
        )
    }

    pub(crate) fn open_timed(
        auction: AuctionState,
        epoch: RoundEpoch,
        capacity: usize,
        bid_options: BidOptions,
        prices: SellerPrices,
        logical_timing: Option<LogicalEpochTiming>,
    ) -> Option<Self> {
        let local = auction.envelope("", "");
        if (local.epoch, local.start, local.end, local.round)
            != (epoch.epoch, epoch.starts_at, epoch.ends_at, 0)
            || auction.peers().contains_key(&local.sender)
            || epoch.session.is_some() != logical_timing.is_some()
        {
            return None;
        }
        let inbox = RoundInbox::new(epoch, auction.peers().clone(), capacity)?;
        Some(Self {
            auction,
            inbox,
            outbound: Outbound::Hello,
            acknowledged: BTreeSet::new(),
            received: Vec::new(),
            bid_options,
            prices,
            done: None,
            readiness_taken: false,
            logical_timing,
        })
    }

    pub(crate) fn position(&self) -> (i32, Phase) {
        (self.auction.round(), self.outbound.payload("").phase())
    }

    /// The caller retains returned bytes across retries and correlates the acknowledgement.
    pub(crate) fn request(&self, peer: &str) -> Result<Option<Vec<u8>>, CodecError> {
        if self.done.is_some()
            || !self.auction.peers().contains_key(peer)
            || self.acknowledged.contains(peer)
        {
            return Ok(None);
        }
        let epoch = self.inbox.epoch();
        let batch = Batch::outgoing(
            &self.auction.envelope(peer, ""),
            epoch.quantum,
            self.outbound.payload(peer),
        )?;
        let bytes = match &epoch.session {
            Some(session) => {
                LogicalBatch::outgoing(session.clone(), epoch.max_rounds, batch).encode()?
            }
            None => batch.encode()?,
        };
        Ok(Some(bytes))
    }

    pub(crate) fn acknowledge(&mut self, peer: &str, position: (i32, Phase), bytes: &[u8]) -> bool {
        if self.done.is_some()
            || bytes != [1]
            || self.position() != position
            || !self.auction.peers().contains_key(peer)
        {
            return false;
        }
        self.acknowledged.insert(peer.into());
        true
    }

    pub(crate) fn receive(&mut self, peer: &str, bytes: &[u8], now: i64, current: bool) -> Receipt {
        self.inbox.receive(peer, bytes, now, current)
    }

    pub(crate) fn auction(&self) -> &AuctionState {
        &self.auction
    }

    #[cfg(all(unix, feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn before_auction_deadline(&self, now: i64) -> bool {
        now < self.auction_deadline_nanos()
    }

    #[cfg(all(unix, feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn auction_deadline_nanos(&self) -> i64 {
        self.inbox.epoch().deadline
    }

    #[cfg(all(unix, feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn queue_capacity(&self) -> usize {
        self.inbox.capacity()
    }

    #[cfg(all(unix, feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn abort(&mut self, reason: Progress) -> Progress {
        self.done.unwrap_or_else(|| self.finish(reason))
    }

    #[cfg(unix)]
    pub(crate) fn into_closed_auction(self) -> Option<(AuctionState, ClosedAuction)> {
        let activation = self.logical_timing?.activation;
        self.into_closed_auction_at(activation)
    }

    /// Close a finalized auction at an explicit activation instant. V1 supplies
    /// the monotonic projection of its UTC `starts_at`; V2 delegates from the
    /// logical timing above.
    #[cfg(unix)]
    pub(crate) fn into_closed_auction_at(
        self,
        activation: Instant,
    ) -> Option<(AuctionState, ClosedAuction)> {
        if self.done != Some(Progress::Completed) || !self.readiness_taken {
            return None;
        }
        Some((
            self.auction,
            ClosedAuction {
                inbox: self.inbox,
                activation,
            },
        ))
    }

    #[cfg(unix)]
    pub(crate) fn logical_identity(&self) -> Option<(&str, i64)> {
        let epoch = self.inbox.epoch();
        Some((epoch.session.as_deref()?, epoch.epoch))
    }

    #[cfg(unix)]
    pub(crate) fn sessionless_identity(&self) -> Option<i64> {
        let epoch = self.inbox.epoch();
        epoch.session.is_none().then_some(epoch.epoch)
    }

    pub(crate) fn logical_timing(&self) -> Option<&LogicalEpochTiming> {
        self.logical_timing.as_ref()
    }

    /// Move the provisional grants while retaining closed-round receipts.
    /// The caller supplies the legacy readiness window. Logical receipts
    /// expire at the original local deadline.
    pub(crate) fn take_readiness(
        &mut self,
        legacy_receive_until: Option<i64>,
    ) -> Option<Readiness> {
        if self.done != Some(Progress::Completed) || self.readiness_taken {
            return None;
        }
        let local = self.auction.envelope("", "");
        let mut epoch = self.inbox.epoch().clone();
        epoch.deadline = self
            .logical_timing()
            .map(|timing| timing.tick(timing.expiry))
            .or(legacy_receive_until)?;
        epoch.max_rounds = local.round + 1;
        let peers = self.auction.peers().clone();
        let assignments = self.auction.take_assignments();
        self.readiness_taken = true;
        Some(Readiness::new(local, epoch, peers, assignments))
    }

    pub(crate) fn advance<C: Fn() -> i64>(
        &mut self,
        window_and_peers_current: bool,
        solver: &LocalReplicaSolver<C>,
        limits: &SolveLimits,
    ) -> Progress {
        self.advance_with_limits(window_and_peers_current, solver, |_, _| *limits)
    }

    pub(crate) fn advance_with_limits<C: Fn() -> i64>(
        &mut self,
        window_and_peers_current: bool,
        solver: &LocalReplicaSolver<C>,
        limits: impl FnOnce(i64, i64) -> SolveLimits,
    ) -> Progress {
        if let Some(done) = self.done {
            return done;
        }
        if solver.now() >= self.inbox.epoch().deadline {
            return self.finish(Progress::Expired);
        }
        if !window_and_peers_current {
            return self.finish(Progress::PeerChanged);
        }

        let (_, phase) = self.position();
        self.received.extend(self.inbox.take_phase(phase));
        if self.acknowledged.len() != self.auction.peers().len()
            || (phase != Phase::Hello && self.received.len() != self.auction.peers().len())
        {
            return Progress::Waiting;
        }
        self.received.sort_by(|left, right| {
            left.sender()
                .0
                .encode_utf16()
                .cmp(right.sender().0.encode_utf16())
        });
        for batch in self.received.drain(..) {
            batch.apply_round(&mut self.auction);
        }
        let auction_deadline = self.inbox.epoch().deadline;
        let solve_limits = || {
            let limits = limits(solver.now(), auction_deadline);
            SolveLimits::new(
                limits.max_state_level_product(),
                limits.max_bytes(),
                limits.deadline_nanos().min(auction_deadline),
            )
            .expect("existing solve limits are valid")
        };
        self.outbound = match phase {
            Phase::Hello => Outbound::Offers(self.auction.local_offers()),
            Phase::Offers => match self.bids_by_peer() {
                Some(bids) => Outbound::Bids(bids),
                None => return self.finish(Progress::AuctionFailed),
            },
            Phase::Bids => match self
                .auction
                .close_round(solver, &solve_limits(), self.prices)
            {
                Ok(grants) if self.auction.status() == RoundStatus::Closed => {
                    Outbound::Grants(grants)
                }
                _ => return self.finish(self.auction_failure(solver.now())),
            },
            Phase::Grants => Outbound::Check(self.auction.round_changed()),
            Phase::Check => {
                if !self.inbox.next_round() {
                    let finalized = self.auction.finalize(solver, &solve_limits());
                    let now = solver.now();
                    let outcome = if finalized && now < self.inbox.epoch().deadline {
                        Progress::Completed
                    } else {
                        self.auction_failure(now)
                    };
                    return self.finish(outcome);
                }
                if !self.auction.next_round() {
                    return self.finish(Progress::AuctionFailed);
                }
                Outbound::Offers(self.auction.local_offers())
            }
            Phase::Ready | Phase::ReadyAck => unreachable!("readiness is an actuation phase"),
        };
        if solver.now() >= self.inbox.epoch().deadline {
            return self.finish(Progress::Expired);
        }
        self.acknowledged.clear();
        Progress::Advanced
    }

    fn bids_by_peer(&self) -> Option<BTreeMap<String, Vec<Bid>>> {
        let mut by_peer: BTreeMap<String, Vec<Bid>> = BTreeMap::new();
        for (function, _) in self.auction.desired_replicas() {
            for proposal in self.auction.bids_for(function, self.bid_options).ok()? {
                let pending = by_peer.entry(proposal.target).or_default();
                if pending.len() == MAX_BATCH_MESSAGES {
                    return None;
                }
                pending.push(proposal.bid);
            }
        }
        Some(by_peer)
    }

    fn auction_failure(&self, now: i64) -> Progress {
        if now >= self.inbox.epoch().deadline {
            Progress::Expired
        } else {
            Progress::AuctionFailed
        }
    }

    fn finish(&mut self, progress: Progress) -> Progress {
        self.done = Some(progress);
        self.inbox.close();
        self.received.clear();
        self.acknowledged.clear();
        match &mut self.outbound {
            Outbound::Offers(offers) => offers.clear(),
            Outbound::Bids(bids) => bids.clear(),
            Outbound::Grants(grants) => grants.clear(),
            Outbound::Hello | Outbound::Check(_) => {}
        }
        progress
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offload_auction_state::{AuctionEpoch, FunctionVersion};
    use crate::offload_routing_plan::{
        ReplicaObservation, RoutingError, RoutingPlan, prepare_local,
    };
    use crate::offload_solver::{Function, LocalProblem, Model};

    const NODES: [&str; 3] = ["a", "b", "c"];

    fn node(
        name: &str,
        session: Option<&str>,
        load: Option<f64>,
        generation: i64,
        solver: &LocalReplicaSolver<impl Fn() -> i64>,
        limits: &SolveLimits,
    ) -> EpochCoordinator {
        let problem = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 2,
            functions: vec![Function {
                id: "f".into(),
                load: load.unwrap_or(0.0),
                demand_seconds: 1.0,
                utilization: 1.0,
                memory_mib: 1,
                alpha: 1.0,
                delta: 0.9,
                gamma: 0.1,
                price: 0.0,
                fixed_local: 0.0,
                fixed_offload: 0.0,
                inbound: 0.0,
            }],
        };
        let epoch = AuctionEpoch {
            node: name.into(),
            incarnation: format!("{name}-run"),
            epoch: 1,
            start: 0,
            end: 100,
            revision: generation,
        };
        let peers = NODES
            .into_iter()
            .filter(|peer| *peer != name)
            .map(|peer| (peer.into(), format!("{peer}-run")))
            .collect::<BTreeMap<_, _>>();
        let identities = vec![FunctionVersion {
            version: "v1".into(),
            generation,
        }];
        let auction = if load.is_some() {
            let initial = solver.solve(&problem, limits);
            AuctionState::open(epoch, peers.into(), problem, identities, &initial)
        } else {
            AuctionState::open_local_fallback(epoch, peers.into(), problem, identities)
        }
        .unwrap();
        let origin = Instant::now();
        EpochCoordinator::open(
            auction,
            RoundEpoch {
                epoch: 1,
                starts_at: 0,
                ends_at: 100,
                quantum: 1.0,
                session: session.map(str::to_owned),
                max_rounds: 2,
                deadline: if session.is_some() { i64::MAX } else { 100 },
            },
            8,
            BidOptions::new(0.01, 0.0, 0.0, false).unwrap(),
            SellerPrices::new(0.0, 0.0).unwrap(),
            session.map(|_| LogicalEpochStart {
                origin,
                started: origin,
                activation_delay: Duration::from_nanos(100),
                auction_budget: Duration::from_nanos(100),
            }),
        )
        .unwrap()
    }

    fn exchange_two_rounds(
        nodes: &mut BTreeMap<&str, EpochCoordinator>,
        solver: &LocalReplicaSolver<impl Fn() -> i64>,
        limits: &SolveLimits,
    ) {
        for position in [
            (0, Phase::Hello),
            (0, Phase::Offers),
            (0, Phase::Bids),
            (0, Phase::Grants),
            (0, Phase::Check),
            (1, Phase::Offers),
            (1, Phase::Bids),
            (1, Phase::Grants),
            (1, Phase::Check),
        ] {
            for sender in NODES {
                assert_eq!(nodes[sender].position(), position);
                assert_eq!(
                    nodes.get_mut(sender).unwrap().advance(true, solver, limits),
                    Progress::Waiting
                );
                for peer in NODES.into_iter().filter(|peer| *peer != sender) {
                    let bytes = nodes[sender].request(peer).unwrap().unwrap();
                    let reply = nodes
                        .get_mut(peer)
                        .unwrap()
                        .receive(sender, &bytes, 0, true);
                    assert_eq!(
                        reply,
                        Receipt::Accepted,
                        "{sender} -> {peer} at {position:?}"
                    );
                    assert_eq!(
                        nodes
                            .get_mut(peer)
                            .unwrap()
                            .receive(sender, &bytes, 0, true),
                        reply
                    );
                    assert!(!nodes.get_mut(sender).unwrap().acknowledge(
                        peer,
                        (99, position.1),
                        &reply.wire()
                    ));
                    assert!(nodes.get_mut(sender).unwrap().acknowledge(
                        peer,
                        position,
                        &reply.wire()
                    ));
                    assert!(nodes[sender].request(peer).unwrap().is_none());
                }
            }
            let outcome = if position == (1, Phase::Check) {
                Progress::Completed
            } else {
                Progress::Advanced
            };
            for coordinator in nodes.values_mut() {
                assert_eq!(coordinator.advance(true, solver, limits), outcome);
            }
        }
    }

    #[test]
    fn forecast_fallback_completes_barriers_without_trading_with_normal_nodes() {
        let solver = LocalReplicaSolver::new(|| 0);
        let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
        let mut nodes = [("a", Some(7.0)), ("b", None), ("c", Some(0.0))]
            .into_iter()
            .map(|(name, load)| {
                (
                    name,
                    node(name, Some("session-a"), load, 3, &solver, &limits),
                )
            })
            .collect();
        exchange_two_rounds(&mut nodes, &solver, &limits);
        assert!(nodes["b"].auction().local_fallback());
        assert_eq!(
            nodes["b"].auction().desired_replicas().next(),
            Some(("f", 2))
        );
        assert!(nodes["b"].auction().assignments().is_empty());
        let buyer = nodes["a"].auction();
        assert_eq!(buyer.assignments().len(), 1);
        assert_eq!(buyer.assignments()[0].seller, "c");
        assert_eq!(buyer.assignments()[0].quantity, 2);
    }

    fn check_route(name: &str, plan: &RoutingPlan) {
        let fixture = include_str!("../../../tools/java-oracles/one-shot-routing-plan/results.tsv");
        let expected = fixture
            .lines()
            .find(|line| line.split_once('\t').unwrap().0 == name)
            .unwrap();
        let f = &plan.functions["f"];
        let inbound: i64 = f.inbound.iter().map(|grant| grant.quantity).sum();
        let outbound: i64 = f.outbound.iter().map(|grant| grant.quantity).sum();
        assert_eq!(
            format!(
                "{name}\taccept\t{}\t{:?}\t{:?}\t{inbound}\t{outbound}\t{}\t{}",
                f.ready_replicas,
                f.local_rate,
                f.cloud_rate,
                plan.valid_at(0),
                plan.valid_at(100)
            ),
            expected,
        );
    }

    #[test]
    fn three_nodes_negotiate_two_rounds_using_wire_batches() {
        let solver = LocalReplicaSolver::new(|| 0);
        let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
        for session in [None, Some("session-a")] {
            let mut nodes: BTreeMap<_, _> = [("a", 7.0, 3), ("b", 0.0, 7), ("c", 0.0, 9)]
                .into_iter()
                .map(|(name, load, generation)| {
                    (
                        name,
                        node(name, session, Some(load), generation, &solver, &limits),
                    )
                })
                .collect();
            exchange_two_rounds(&mut nodes, &solver, &limits);
            assert_eq!(
                nodes["a"]
                    .auction()
                    .assignments()
                    .iter()
                    .map(|grant| grant.quantity)
                    .sum::<i64>(),
                4
            );
            assert_eq!(nodes["a"].auction().confirmed_assignments().count(), 0);
            for seller in ["b", "c"] {
                let auction = nodes[seller].auction();
                assert_eq!(auction.assignments()[0].quantity, 2);
                assert_eq!(auction.desired_replicas().next(), Some(("f", 2)));
            }

            let mut buyer = nodes
                .get_mut("a")
                .unwrap()
                .take_readiness(Some(121))
                .unwrap();
            assert!(
                nodes
                    .get_mut("a")
                    .unwrap()
                    .take_readiness(Some(200))
                    .is_none()
            );
            let forecast = BTreeMap::from([("f", 7.2)]);
            let stale = BTreeMap::from([(
                "f",
                ReplicaObservation {
                    ready: 2,
                    generation: 1,
                },
            )]);
            assert!(matches!(
                prepare_local(nodes["a"].auction(), &buyer, &stale, &forecast),
                Err(RoutingError::InvalidObservation(function)) if function == "f"
            ));
            let observed = BTreeMap::from([(
                "f",
                ReplicaObservation {
                    ready: 2,
                    generation: 3,
                },
            )]);
            let mut buyer_plan =
                prepare_local(nodes["a"].auction(), &buyer, &observed, &forecast).unwrap();
            check_route("before-ack", buyer_plan.local_plan());
            buyer_plan.advertise(&mut buyer).unwrap();
            for (seller, generation, quantity) in [("b", 7, 1), ("c", 9, 2)] {
                let coordinator = nodes.get_mut(seller).unwrap();
                let mut seller_ready = coordinator.take_readiness(Some(200)).unwrap();
                assert!(seller_ready.request("a", Phase::Ready).unwrap().is_none());
                let observed = BTreeMap::from([(
                    "f",
                    ReplicaObservation {
                        ready: quantity as i32,
                        generation,
                    },
                )]);
                let forecast = BTreeMap::from([("f", 0.0)]);
                let mut seller_plan =
                    prepare_local(coordinator.auction(), &seller_ready, &observed, &forecast)
                        .unwrap();
                let local = &seller_plan.local_plan().functions["f"];
                assert_eq!(local.inbound[0].quantity, quantity);
                assert_eq!(local.ready_replicas, quantity as i32);
                assert_eq!(local.local_rate, 0.0);
                if seller == "b" {
                    check_route("seller-ready", seller_plan.local_plan());
                }
                assert!(seller_ready.request("a", Phase::Ready).unwrap().is_none());
                seller_plan.advertise(&mut seller_ready).unwrap();
                let ready = seller_ready.request("a", Phase::Ready).unwrap().unwrap();
                assert_eq!(
                    buyer.receive(seller, &ready, 120, true, |_, generation| generation == 3),
                    Receipt::Accepted
                );
                let expires_at = if session.is_some() { 200 } else { 121 };
                assert_eq!(
                    buyer.receive(seller, &ready, expires_at - 1, true, |_, _| true),
                    Receipt::Accepted
                );
                assert_eq!(
                    buyer.receive(seller, &ready, expires_at, true, |_, _| true),
                    Receipt::Rejected
                );
                assert!(buyer.received_ready(seller));
                assert!(buyer.committed().all(|grant| grant.seller != seller));
                let acknowledgement = buyer.request(seller, Phase::ReadyAck).unwrap().unwrap();
                assert!(!buyer.acknowledge(seller, &acknowledgement, &[0], 120, true, |_, _| true));
                let reply = seller_ready.receive("a", &acknowledgement, 120, true, |_, current| {
                    current == generation
                });
                assert_eq!(reply, Receipt::Accepted);
                assert_eq!(seller_ready.committed().next().unwrap().quantity, quantity);
                assert!(buyer.acknowledge(
                    seller,
                    &acknowledgement,
                    &reply.wire(),
                    120,
                    true,
                    |_, generation| generation == 3
                ));
                seller_ready.close();
            }
            assert_eq!(
                buyer.committed().map(|grant| grant.quantity).sum::<i64>(),
                3
            );
            let plan = buyer_plan
                .publish(&buyer, |name, generation| name == "f" && generation == 3)
                .unwrap();
            check_route("after-ack", &plan);
            assert_eq!(plan.functions["f"].memory_mib, 1);
            assert_eq!(plan.functions["f"].forecast_rate, 7.2);
            assert!(plan.valid_at(99));
            let router = crate::offload_router::PlanRouter::new(plan, false, None).unwrap();
            let route = router.route(
                "f",
                3,
                10,
                crate::offload_router::Origin::Original,
                0.5,
                |peer, incarnation| match peer {
                    "b" => incarnation == "b-run",
                    "c" => incarnation == "c-run",
                    _ => false,
                },
            );
            assert!(matches!(route, Ok(crate::offload_router::Route::Peer(_))));
        }
    }

    #[test]
    fn phase_needs_both_incoming_closures_and_outgoing_receipts() {
        let solver = LocalReplicaSolver::new(|| 0);
        let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
        let mut a = node("a", None, Some(0.0), 3, &solver, &limits);
        let mut peers = [
            node("b", None, Some(0.0), 7, &solver, &limits),
            node("c", None, Some(0.0), 9, &solver, &limits),
        ];
        for (coordinator, neighbors) in [(&mut a, ["b", "c"]), (&mut peers[0], ["a", "c"])] {
            for peer in neighbors {
                assert!(coordinator.acknowledge(peer, (0, Phase::Hello), &[1]));
            }
            assert_eq!(
                coordinator.advance(true, &solver, &limits),
                Progress::Advanced
            );
        }
        for peer in ["a", "b"] {
            assert!(peers[1].acknowledge(peer, (0, Phase::Hello), &[1]));
        }
        assert_eq!(peers[1].advance(true, &solver, &limits), Progress::Advanced);
        let b_offer = peers[0].request("a").unwrap().unwrap();
        let c_offer = peers[1].request("a").unwrap().unwrap();
        assert_eq!(a.receive("b", &b_offer, 0, true), Receipt::Accepted);
        assert!(a.acknowledge("b", (0, Phase::Offers), &[1]));
        assert_eq!(a.advance(true, &solver, &limits), Progress::Waiting);
        assert_eq!(a.receive("c", &c_offer, 0, true), Receipt::Accepted);
        assert_eq!(a.advance(true, &solver, &limits), Progress::Waiting);
        assert!(!a.acknowledge("c", (0, Phase::Offers), &[0]));
        assert!(a.acknowledge("c", (0, Phase::Offers), &[1]));
        assert_eq!(a.advance(true, &solver, &limits), Progress::Advanced);
        assert_eq!(a.position(), (0, Phase::Bids));
        for peer in ["b", "c"] {
            assert!(a.acknowledge(peer, (0, Phase::Bids), &[1]));
        }
        assert_eq!(a.advance(true, &solver, &limits), Progress::Waiting);
    }

    #[test]
    fn never_publishes_an_epoch_after_deadline_or_peer_change() {
        let clock = std::cell::Cell::new(0);
        let solver = LocalReplicaSolver::new(|| clock.get());
        let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
        for (session, now, viable, expected) in [
            (None, 100, true, Progress::Expired),
            (Some("session"), 100, true, Progress::Expired),
            (None, 0, false, Progress::PeerChanged),
        ] {
            clock.set(0);
            let mut local = node("a", session, Some(0.0), 3, &solver, &limits);
            let peer = node("b", session, Some(0.0), 7, &solver, &limits);
            let bytes = peer.request("a").unwrap().unwrap();
            clock.set(now);
            assert_eq!(local.advance(viable, &solver, &limits), expected);
            clock.set(0);
            assert_eq!(local.advance(true, &solver, &limits), expected);
            assert!(local.request("b").unwrap().is_none());
            assert_eq!(local.receive("b", &bytes, 0, true), Receipt::Rejected);
            assert_eq!(local.auction().status(), RoundStatus::Negotiating);
        }
    }

    #[test]
    fn logical_deadlines_use_monotonic_start_and_clip_the_auction() {
        let origin = tokio::time::Instant::now();
        let started = origin + Duration::from_secs(3);
        let mut epoch = RoundEpoch {
            epoch: 1,
            starts_at: -1_000_000_000_000_000_000,
            ends_at: -999_999_994_999_999_999,
            quantum: 1.0,
            session: Some("session".into()),
            max_rounds: 2,
            deadline: i64::MAX,
        };
        let capture = |epoch: &RoundEpoch, budget| {
            LogicalEpochTiming::capture(
                epoch,
                LogicalEpochStart {
                    origin,
                    started,
                    activation_delay: Duration::from_secs(2),
                    auction_budget: budget,
                },
            )
        };
        let java = include_str!("../../../tools/java-oracles/one-shot-epoch-timing/results.tsv");
        let mut results = String::new();
        for budget in [1, 4] {
            use std::fmt::Write as _;
            let (deadline, timing) = capture(&epoch, Duration::from_secs(budget)).unwrap();
            assert_eq!(
                (timing.expiry - origin).as_nanos(),
                timing.tick(timing.expiry) as u128
            );
            writeln!(
                results,
                "{budget}\t{deadline}\t{}\t{}",
                (timing.activation - origin).as_nanos(),
                timing.tick(timing.expiry),
            )
            .unwrap();
        }
        assert_eq!(results, java);
        assert!(capture(&epoch, Duration::ZERO).is_none());
        epoch.ends_at = i128::MAX;
        assert!(capture(&epoch, Duration::from_secs(1)).is_none());
    }
}
