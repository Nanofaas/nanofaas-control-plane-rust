//! Two-sided confirmation of the provisional grants of one finalized epoch.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use crate::offload_auction_codec::{
    Batch, CodecError, LogicalBatch, MAX_BATCH_MESSAGES, Phase, RoundPayload,
};
use crate::offload_auction_state::{Assignment, RoundEnvelope};
use crate::offload_round_inbox::{Receipt, RoundEpoch};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AckFailure {
    Timeout,
    PeerRefused,
    TransportError,
}

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
#[derive(Clone, Copy)]
pub(crate) enum DiagnosticReason {
    Confirmed,
    PartialReady,
    ReadyNotReceived,
    AckNotReceived,
    NotAttempted,
    Failed(AckFailure),
}

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
impl DiagnosticReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "CONFIRMED",
            Self::PartialReady => "PARTIAL_READY",
            Self::ReadyNotReceived => "READY_NOT_RECEIVED",
            Self::AckNotReceived => "ACK_NOT_RECEIVED",
            Self::NotAttempted => "NOT_ATTEMPTED_TIME_WINDOW",
            Self::Failed(AckFailure::Timeout) => "TIMEOUT",
            Self::Failed(AckFailure::PeerRefused) => "PEER_REFUSED",
            Self::Failed(AckFailure::TransportError) => "TRANSPORT_ERROR",
        }
    }
}

#[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
pub(crate) struct Observation {
    pub(crate) confirmed_quantity: i64,
    pub(crate) ready_received: bool,
    pub(crate) ack_sent: bool,
    pub(crate) ack_received: bool,
    pub(crate) ack_response_received: bool,
    pub(crate) reason: DiagnosticReason,
}

struct Grant {
    original: Assignment,
    ready: Option<i64>,
    committed: bool,
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    ack_failure: Option<AckFailure>,
}

pub(crate) struct Readiness {
    local: RoundEnvelope,
    epoch: RoundEpoch,
    peers: Arc<BTreeMap<String, String>>,
    grants: BTreeMap<String, Grant>,
    ready_closures: BTreeSet<String>,
    closed: bool,
}

impl Readiness {
    pub(crate) fn new(
        local: RoundEnvelope,
        epoch: RoundEpoch,
        peers: Arc<BTreeMap<String, String>>,
        grants: Vec<Assignment>,
    ) -> Self {
        Self {
            local,
            epoch,
            peers,
            grants: grants
                .into_iter()
                .map(|original| {
                    (
                        original.id.clone(),
                        Grant {
                            original,
                            ready: None,
                            committed: false,
                            #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
                            ack_failure: None,
                        },
                    )
                })
                .collect(),
            ready_closures: BTreeSet::new(),
            closed: false,
        }
    }

    #[cfg(unix)]
    pub(crate) fn peers(&self) -> &Arc<BTreeMap<String, String>> {
        &self.peers
    }

    pub(crate) fn context(&self) -> (&RoundEnvelope, f64) {
        (&self.local, self.epoch.quantum)
    }

    #[cfg(unix)]
    pub(crate) fn is_logical(&self) -> bool {
        self.epoch.session.is_some()
    }

    pub(crate) fn inbound_grants(&self) -> impl Iterator<Item = &Assignment> {
        self.grants
            .values()
            .filter(|grant| grant.original.seller == self.local.sender)
            .map(|grant| &grant.original)
    }

    /// The caller installs seller capacity before providing these observations.
    /// Check every grant before publishing any of them.
    pub(crate) fn install_local(&mut self, quantities: &BTreeMap<String, i64>) -> bool {
        if self.closed
            || !quantities.iter().all(|(id, quantity)| {
                self.grants.get(id).is_some_and(|grant| {
                    grant.original.seller == self.local.sender
                        && (0..=grant.original.quantity).contains(quantity)
                        && (!grant.original.ready || *quantity == grant.original.quantity)
                        && grant.ready.is_none_or(|previous| previous == *quantity)
                })
            })
        {
            return false;
        }
        for (id, quantity) in quantities {
            self.grants
                .get_mut(id)
                .expect("validated local grant")
                .ready = Some(*quantity);
        }
        true
    }

    pub(crate) fn request(&self, peer: &str, phase: Phase) -> Result<Option<Vec<u8>>, CodecError> {
        if self.closed || !self.peers.contains_key(peer) {
            return Ok(None);
        }
        let mut assignments = Vec::new();
        for grant in self.grants.values() {
            let assignment = &grant.original;
            let quantity = match phase {
                Phase::Ready
                    if assignment.seller == self.local.sender && assignment.buyer == peer =>
                {
                    let Some(quantity) = grant.ready else {
                        return Ok(None);
                    };
                    Some(quantity)
                }
                Phase::ReadyAck
                    if assignment.buyer == self.local.sender && assignment.seller == peer =>
                {
                    grant.ready
                }
                _ => None,
            };
            if let Some(quantity) = quantity {
                if assignments.len() == MAX_BATCH_MESSAGES {
                    return Err(CodecError::Size);
                }
                assignments.push(
                    assignment
                        .confirmed(quantity)
                        .expect("quantity was validated"),
                );
            }
        }
        let payload = match phase {
            Phase::Ready => RoundPayload::Ready(&assignments),
            Phase::ReadyAck if !assignments.is_empty() => RoundPayload::ReadyAck(&assignments),
            _ => return Ok(None),
        };
        let envelope = RoundEnvelope {
            target: peer.into(),
            ..self.local.clone()
        };
        let batch = Batch::outgoing(&envelope, self.epoch.quantum, payload)?;
        let bytes = match &self.epoch.session {
            Some(session) => {
                LogicalBatch::outgoing(session.clone(), self.epoch.max_rounds, batch).encode()?
            }
            None => batch.encode()?,
        };
        Ok(Some(bytes))
    }

    fn decode(&self, bytes: &[u8], now: i64, eligible: bool) -> Option<Batch> {
        if !eligible || now >= self.epoch.deadline {
            return None;
        }
        self.decode_epoch(bytes)
    }

    fn decode_epoch(&self, bytes: &[u8]) -> Option<Batch> {
        let batch = match &self.epoch.session {
            Some(session) => LogicalBatch::decode(bytes)
                .ok()?
                .for_session(session, self.epoch.max_rounds)?,
            None => Batch::decode(bytes).ok()?,
        };
        let (round, phase) = batch.position();
        (round == self.local.round
            && matches!(phase, Phase::Ready | Phase::ReadyAck)
            && batch.matches_epoch(
                self.epoch.epoch,
                self.epoch.starts_at,
                self.epoch.ends_at,
                self.epoch.quantum,
            ))
        .then_some(batch)
    }

    pub(crate) fn receive(
        &mut self,
        peer: &str,
        bytes: &[u8],
        now: i64,
        eligible: bool,
        generation_is_current: impl Fn(&str, i64) -> bool,
    ) -> Receipt {
        let Some(batch) = self.decode(bytes, now, eligible) else {
            return Receipt::Rejected;
        };
        let Some(incarnation) = self.peers.get(peer) else {
            return Receipt::Rejected;
        };
        if batch.sender() != (peer, incarnation.as_str()) {
            return Receipt::Rejected;
        }
        let is_ack = batch.position().1 == Phase::ReadyAck;
        let mut staged = BTreeMap::new();
        for (target, assignment) in batch.confirmations() {
            let Some(grant) = self.grants.get(&assignment.id) else {
                return Receipt::Rejected;
            };
            let (sender, receiver, generation) = if is_ack {
                (
                    &assignment.buyer,
                    &assignment.seller,
                    assignment.seller_generation,
                )
            } else {
                (
                    &assignment.seller,
                    &assignment.buyer,
                    assignment.buyer_generation,
                )
            };
            if target != self.local.sender
                || sender != peer
                || receiver != &self.local.sender
                || !generation_is_current(&assignment.function, generation)
                || grant.original.confirmed(assignment.quantity).as_ref() != Some(assignment)
                || ((is_ack || self.closed) && grant.ready != Some(assignment.quantity))
                || grant
                    .ready
                    .is_some_and(|quantity| quantity != assignment.quantity)
                || staged
                    .insert(assignment.id.as_str(), assignment.quantity)
                    .is_some_and(|previous| previous != assignment.quantity)
            {
                return Receipt::Rejected;
            }
        }

        for (id, quantity) in staged {
            let grant = self.grants.get_mut(id).expect("staged only known grants");
            grant.ready = Some(quantity);
            grant.committed |= is_ack;
        }
        if !is_ack {
            self.ready_closures.insert(peer.into());
        }
        Receipt::Accepted
    }

    /// A buyer may use a grant only after its matching READY_ACK succeeds.
    /// The transport supplies the exact sent batch and its correlated reply.
    pub(crate) fn acknowledge(
        &mut self,
        seller: &str,
        sent: &[u8],
        reply: &[u8],
        now: i64,
        eligible: bool,
        generation_is_current: impl Fn(&str, i64) -> bool,
    ) -> bool {
        if reply != [1] || self.closed || !self.ready_closures.contains(seller) {
            return false;
        }
        let Some(batch) = self.decode(sent, now, eligible) else {
            return false;
        };
        if batch.position().1 != Phase::ReadyAck
            || batch.sender() != (&self.local.sender, &self.local.incarnation)
        {
            return false;
        }
        let valid = |target, assignment: &Assignment| {
            target == seller
                && assignment.seller == seller
                && assignment.buyer == self.local.sender
                && generation_is_current(&assignment.function, assignment.buyer_generation)
                && self.grants.get(&assignment.id).is_some_and(|grant| {
                    grant.ready == Some(assignment.quantity)
                        && grant.original.confirmed(assignment.quantity).as_ref()
                            == Some(assignment)
                })
        };
        if !batch
            .confirmations()
            .all(|(target, assignment)| valid(target, assignment))
        {
            return false;
        }
        for (_, assignment) in batch.confirmations() {
            self.grants
                .get_mut(&assignment.id)
                .expect("validated acknowledgement")
                .committed = true;
        }
        true
    }

    pub(crate) fn received_ready(&self, peer: &str) -> bool {
        self.ready_closures.contains(peer)
    }

    #[cfg(unix)]
    pub(crate) fn has_unconfirmed_outbound(&self) -> bool {
        self.grants.values().any(|grant| {
            grant.original.buyer == self.local.sender
                && grant.original.quantity > 0
                && (!grant.committed || grant.ready != Some(grant.original.quantity))
        })
    }

    pub(crate) fn committed(&self) -> impl Iterator<Item = Assignment> + '_ {
        self.grants
            .values()
            .filter(|grant| grant.committed)
            .filter_map(|grant| {
                grant
                    .original
                    .confirmed(grant.ready.expect("committed grants were confirmed"))
            })
    }

    /// Record the failure only for grants in the exact sent batch.
    /// The send window may have ended by the time the result arrives.
    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn record_ack_failure(&mut self, peer: &str, sent: &[u8], failure: AckFailure) {
        let Some(batch) = self.decode_epoch(sent) else {
            return;
        };
        if batch.position().1 != Phase::ReadyAck
            || batch.sender() != (&self.local.sender, &self.local.incarnation)
        {
            return;
        }
        for (target, assignment) in batch.confirmations() {
            if target == peer
                && let Some(grant) = self.grants.get_mut(&assignment.id)
            {
                grant.ack_failure = Some(failure);
            }
        }
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn diagnostic_session(&self) -> Option<&str> {
        self.epoch.session.as_deref()
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn observations(&self) -> impl Iterator<Item = (&Assignment, Observation)> {
        self.grants.values().map(|grant| {
            let assignment = &grant.original;
            let buyer = assignment.buyer == self.local.sender;
            let confirmed = grant.ready.filter(|_| grant.committed);
            let reason = match confirmed {
                Some(quantity) if quantity == assignment.quantity => DiagnosticReason::Confirmed,
                Some(_) => DiagnosticReason::PartialReady,
                None if !buyer => DiagnosticReason::AckNotReceived,
                None if grant.ready.is_none() => DiagnosticReason::ReadyNotReceived,
                None => grant
                    .ack_failure
                    .map_or(DiagnosticReason::NotAttempted, DiagnosticReason::Failed),
            };
            (
                assignment,
                Observation {
                    confirmed_quantity: confirmed.unwrap_or(0),
                    ready_received: buyer && grant.ready.is_some(),
                    ack_sent: buyer && (grant.committed || grant.ack_failure.is_some()),
                    ack_received: !buyer && grant.committed,
                    ack_response_received: buyer && grant.committed,
                    reason,
                },
            )
        })
    }

    pub(crate) fn close(&mut self) {
        self.closed = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grant() -> Assignment {
        Assignment {
            id: "assignment-1".into(),
            buyer: "buyer".into(),
            buyer_incarnation: "b-run".into(),
            seller: "seller".into(),
            seller_incarnation: "s-run".into(),
            function: "f".into(),
            version: "v1".into(),
            seller_generation: 3,
            buyer_generation: 9,
            epoch: 42,
            quantity: 4,
            ready: false,
        }
    }

    fn envelope(sender: &str, incarnation: &str, target: &str) -> RoundEnvelope {
        RoundEnvelope {
            sender: sender.into(),
            incarnation: incarnation.into(),
            target: target.into(),
            epoch: 42,
            round: 2,
            message: "ready".into(),
            revision: 7,
            start: 0,
            end: 100,
        }
    }

    fn buyer() -> Readiness {
        Readiness::new(
            envelope("buyer", "b-run", ""),
            RoundEpoch {
                epoch: 42,
                starts_at: 0,
                ends_at: 100,
                quantum: 0.001,
                session: None,
                max_rounds: 3,
                deadline: 100,
            },
            BTreeMap::from([("seller".into(), "s-run".into())]).into(),
            vec![grant()],
        )
    }

    fn ready(assignments: &[Assignment]) -> Vec<u8> {
        Batch::outgoing(
            &envelope("seller", "s-run", "buyer"),
            0.001,
            RoundPayload::Ready(assignments),
        )
        .unwrap()
        .encode()
        .unwrap()
    }

    #[test]
    fn conflicting_confirmations_reject_the_whole_batch_in_either_order() {
        let two = grant().confirmed(2).unwrap();
        let three = grant().confirmed(3).unwrap();
        for pair in [[two.clone(), three.clone()], [three.clone(), two.clone()]] {
            let mut buyer = buyer();
            let receive = |buyer: &mut Readiness, bytes: &[u8]| {
                buyer.receive("seller", bytes, 10, true, |function, generation| {
                    function == "f" && generation == 9
                })
            };
            assert_eq!(receive(&mut buyer, &ready(&pair)), Receipt::Rejected);
            assert!(!buyer.received_ready("seller"));
            assert!(buyer.request("seller", Phase::ReadyAck).unwrap().is_none());
            let repeated = ready(&[two.clone(), two.clone()]);
            assert_eq!(receive(&mut buyer, &repeated), Receipt::Accepted);
            assert!(buyer.received_ready("seller"));
            assert_eq!(
                receive(&mut buyer, &ready(std::slice::from_ref(&three))),
                Receipt::Rejected
            );
            assert!(buyer.committed().next().is_none());
            let sent = buyer.request("seller", Phase::ReadyAck).unwrap().unwrap();
            assert!(!buyer.acknowledge("seller", &sent, &[1], 10, true, |_, _| false));
            assert!(
                buyer.acknowledge("seller", &sent, &[1], 10, true, |_, generation| generation
                    == 9)
            );
            assert_eq!(buyer.committed().next().unwrap().quantity, 2);
            buyer.close();
            assert_eq!(receive(&mut buyer, &repeated), Receipt::Accepted);
        }
    }

    #[cfg(all(feature = "forecasting", feature = "offload-profile-api"))]
    #[test]
    fn offload_ack_failure_applies_only_to_the_assignments_actually_sent() {
        let mut buyer = buyer();
        let other = Assignment {
            id: "assignment-2".into(),
            ..grant()
        };
        buyer.grants.insert(
            other.id.clone(),
            Grant {
                original: other.clone(),
                ready: None,
                committed: false,
                ack_failure: None,
            },
        );
        let reasons = |buyer: &Readiness| {
            buyer
                .observations()
                .map(|(_, observation)| observation.reason.as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            reasons(&buyer),
            ["READY_NOT_RECEIVED", "READY_NOT_RECEIVED"]
        );
        let first = grant().confirmed(4).unwrap();
        assert_eq!(
            buyer.receive("seller", &ready(&[first]), 10, true, |_, _| true),
            Receipt::Accepted
        );
        let sent = buyer.request("seller", Phase::ReadyAck).unwrap().unwrap();
        assert_eq!(
            buyer.receive(
                "seller",
                &ready(&[other.confirmed(4).unwrap()]),
                11,
                true,
                |_, _| true
            ),
            Receipt::Accepted
        );
        buyer.record_ack_failure("seller", &sent, AckFailure::PeerRefused);
        assert_eq!(
            reasons(&buyer),
            ["PEER_REFUSED", "NOT_ATTEMPTED_TIME_WINDOW"]
        );
        assert_eq!(buyer.committed().count(), 0);
    }

    #[test]
    fn invalid_generation_and_expired_window_cannot_publish_readiness() {
        let mut buyer = buyer();
        let wire = ready(&[grant().confirmed(2).unwrap()]);
        assert_eq!(
            buyer.receive("seller", &wire, 10, true, |_, _| false),
            Receipt::Rejected
        );
        assert_eq!(
            buyer.receive("seller", &wire, 100, true, |_, _| true),
            Receipt::Rejected
        );
        assert!(!buyer.received_ready("seller"));
        assert_eq!(
            buyer.receive("seller", &wire, 10, false, |_, _| true),
            Receipt::Rejected
        );
        assert!(buyer.request("seller", Phase::ReadyAck).unwrap().is_none());
    }
}
