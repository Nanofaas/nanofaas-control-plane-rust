//! Incoming round batches and receipts for one offload epoch.

use std::{collections::BTreeMap, sync::Arc};

use aws_lc_rs::digest::{SHA256, digest};

use crate::offload_auction_codec::{Batch, LogicalBatch, Phase};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Receipt {
    Rejected,
    Accepted,
}

impl Receipt {
    pub(crate) fn wire(self) -> [u8; 1] {
        [u8::from(self == Self::Accepted)]
    }
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EpochTopic {
    LegacyAuction,
    LegacyReadiness,
    Auction,
    Readiness,
}

#[cfg(unix)]
impl EpochTopic {
    pub(crate) const fn wire(self) -> &'static str {
        match self {
            Self::LegacyAuction => "nanofaas.oneshot.v1",
            Self::LegacyReadiness => "nanofaas.oneshot.ready.v1",
            Self::Auction => "nanofaas.oneshot.v2",
            Self::Readiness => "nanofaas.oneshot.ready.v2",
        }
    }

    pub(crate) const fn auction(logical: bool) -> Self {
        if logical {
            Self::Auction
        } else {
            Self::LegacyAuction
        }
    }
}

#[cfg(unix)]
pub(crate) struct InboundPeer {
    pub(crate) topic: EpochTopic,
    pub(crate) sender: String,
    pub(crate) bytes: Arc<[u8]>,
    pub(crate) reply: tokio::sync::oneshot::Sender<Receipt>,
}

#[derive(Clone)]
pub(crate) struct RoundEpoch {
    pub(crate) epoch: i64,
    pub(crate) starts_at: i128,
    pub(crate) ends_at: i128,
    pub(crate) quantum: f64,
    pub(crate) session: Option<String>,
    pub(crate) max_rounds: i32,
    pub(crate) deadline: i64,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    round: i32,
    phase: Phase,
    peer: usize,
}

struct Accepted {
    fingerprint: [u8; 32],
    // After delivery the receipt holds only the fingerprint. The caller
    // owns the delivered batch while waiting for the other phase closures.
    batch: Option<Box<Batch>>,
}

pub(crate) struct RoundInbox {
    epoch: RoundEpoch,
    peers: Arc<BTreeMap<String, String>>,
    accepted: BTreeMap<Key, Accepted>,
    capacity: usize,
    pending: usize,
    round: i32,
    closed: bool,
}

impl RoundInbox {
    pub(crate) fn new(
        epoch: RoundEpoch,
        peers: Arc<BTreeMap<String, String>>,
        capacity: usize,
    ) -> Option<Self> {
        if peers.len() > 64
            || !(1..=256).contains(&capacity)
            || capacity < peers.len() * 4
            || !(1..=1000).contains(&epoch.max_rounds)
            || epoch.epoch < 0
            || epoch.starts_at >= epoch.ends_at
            || !epoch.quantum.is_finite()
            || epoch.quantum <= 0.0
        {
            return None;
        }
        Some(Self {
            epoch,
            peers,
            accepted: BTreeMap::new(),
            capacity,
            pending: 0,
            round: 0,
            closed: false,
        })
    }

    pub(crate) fn epoch(&self) -> &RoundEpoch {
        &self.epoch
    }

    #[cfg(all(unix, feature = "forecasting", feature = "offload-profile-api"))]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// The caller checks the live peer snapshot and activation window.
    /// The transport supplies the authenticated sender independently of JSON.
    pub(crate) fn receive(
        &mut self,
        sender: &str,
        bytes: &[u8],
        now: i64,
        window_and_peers_current: bool,
    ) -> Receipt {
        if !window_and_peers_current {
            return Receipt::Rejected;
        }
        let Some((key, batch)) = self.incoming(sender, bytes) else {
            return Receipt::Rejected;
        };
        if let Some(previous) = self.existing_receipt(&key, bytes) {
            return previous;
        }
        if self.closed
            || now >= self.epoch.deadline
            || key.round < self.round
            || key.round > self.round + 1
        {
            return Receipt::Rejected;
        }
        // HELLO proves reachability. It has no closure slot or payload.
        if key.phase == Phase::Hello {
            return Receipt::Accepted;
        }
        if self.pending >= self.capacity {
            return Receipt::Rejected;
        }

        let mut fingerprint = [0; 32];
        fingerprint.copy_from_slice(digest(&SHA256, bytes).as_ref());
        self.accepted.insert(
            key,
            Accepted {
                fingerprint,
                batch: Some(Box::new(batch)),
            },
        );
        self.pending += 1;
        Receipt::Accepted
    }

    #[cfg(unix)]
    pub(crate) fn replay(&self, sender: &str, bytes: &[u8]) -> Receipt {
        self.incoming(sender, bytes)
            .and_then(|(key, _)| self.existing_receipt(&key, bytes))
            .unwrap_or(Receipt::Rejected)
    }

    fn incoming(&self, sender: &str, bytes: &[u8]) -> Option<(Key, Batch)> {
        let (peer, (_, incarnation)) = self
            .peers
            .iter()
            .enumerate()
            .find(|(_, (id, _))| id.as_str() == sender)?;
        let batch = match &self.epoch.session {
            None => Batch::decode(bytes).ok(),
            Some(session) => LogicalBatch::decode(bytes)
                .ok()
                .and_then(|wire| wire.for_session(session, self.epoch.max_rounds)),
        }?;
        if batch.sender() != (sender, incarnation.as_str())
            || !batch.matches_epoch(
                self.epoch.epoch,
                self.epoch.starts_at,
                self.epoch.ends_at,
                self.epoch.quantum,
            )
        {
            return None;
        }
        let (round, phase) = batch.position();
        if matches!(phase, Phase::Ready | Phase::ReadyAck) {
            return None;
        }
        Some((Key { round, phase, peer }, batch))
    }

    fn existing_receipt(&self, key: &Key, bytes: &[u8]) -> Option<Receipt> {
        let previous = self.accepted.get(key)?;
        Some(if digest(&SHA256, bytes).as_ref() == previous.fingerprint {
            Receipt::Accepted
        } else {
            Receipt::Rejected
        })
    }

    pub(crate) fn take_phase(&mut self, phase: Phase) -> Vec<Batch> {
        let start = Key {
            round: self.round,
            phase,
            peer: 0,
        };
        let end = Key {
            peer: usize::MAX,
            ..start
        };
        let mut batches: Vec<_> = self
            .accepted
            .range_mut(start..=end)
            .filter_map(|(_, entry)| entry.batch.take().map(|batch| *batch))
            .collect();
        self.pending -= batches.len();
        // Preserve the Java natural String order for concurrent peer results.
        batches.sort_by(|left, right| {
            left.sender()
                .0
                .encode_utf16()
                .cmp(right.sender().0.encode_utf16())
        });
        batches
    }

    pub(crate) fn next_round(&mut self) -> bool {
        if self.closed || self.round + 1 >= self.epoch.max_rounds {
            return false;
        }
        self.round += 1;
        self.accepted.retain(|key, entry| {
            if key.round < self.round && entry.batch.take().is_some() {
                self.pending -= 1;
            }
            key.round >= self.round - 1
        });
        true
    }

    pub(crate) fn close(&mut self) {
        self.closed = true;
        for entry in self.accepted.values_mut() {
            entry.batch = None;
        }
        self.pending = 0;
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    const JAVA: &str =
        include_str!("../../../tools/java-oracles/one-shot-auction-codec/results.tsv");
    const START: i128 = 1_791_108_000_123_456_789;
    const END: i128 = START + 5_000_000_000;

    fn fixture(name: &str, round: i32) -> Value {
        let wire = JAVA
            .lines()
            .find_map(|line| {
                let (label, value) = line.split_once('\t')?;
                (label == name).then_some(value)
            })
            .unwrap();
        let mut batch: Value = serde_json::from_str(wire).unwrap();
        batch["round"] = round.into();
        for message in batch["messages"].as_array_mut().unwrap() {
            message["envelope"]["round"] = round.into();
        }
        batch
    }

    fn epoch(session: Option<&str>) -> RoundEpoch {
        RoundEpoch {
            epoch: 42,
            starts_at: START,
            ends_at: END,
            quantum: 0.001,
            session: session.map(str::to_owned),
            max_rounds: 4,
            deadline: 100,
        }
    }

    fn inbox(session: Option<&str>) -> RoundInbox {
        RoundInbox::new(
            epoch(session),
            BTreeMap::from([("edge-a".into(), "a-run".into())]).into(),
            4,
        )
        .unwrap()
    }

    fn accept(inbox: &mut RoundInbox, wire: &Value) -> Receipt {
        inbox.receive("edge-a", &serde_json::to_vec(wire).unwrap(), 10, true)
    }

    #[test]
    fn exact_retry_survives_consumption_and_close_but_conflicting_bytes_do_not() {
        assert_eq!(Receipt::Accepted.wire(), [1]);
        assert_eq!(Receipt::Rejected.wire(), [0]);
        let mut inbox = inbox(None);
        let wire = serde_json::to_vec(&fixture("bid", 0)).unwrap();
        assert_eq!(inbox.receive("edge-a", &wire, 10, true), Receipt::Accepted);
        assert_eq!(inbox.receive("edge-a", &wire, 10, true), Receipt::Accepted);
        assert_eq!(inbox.take_phase(Phase::Bids).len(), 1);
        assert!(inbox.take_phase(Phase::Bids).is_empty());
        // Whitespace leaves JSON fields unchanged, but is a conflicting transmission.
        let mut different = wire.clone();
        different.push(b' ');
        assert_eq!(
            inbox.receive("edge-a", &different, 10, true),
            Receipt::Rejected
        );
        assert_eq!(inbox.receive("edge-a", &wire, 100, true), Receipt::Accepted);
        inbox.close();
        assert!(inbox.accepted.values().all(|entry| entry.batch.is_none()));
        #[cfg(unix)]
        {
            assert_eq!(inbox.replay("edge-a", &wire), Receipt::Accepted);
            assert_eq!(inbox.replay("edge-a", &different), Receipt::Rejected);
            let unseen = serde_json::to_vec(&fixture("grant", 0)).unwrap();
            assert_eq!(inbox.replay("edge-a", &unseen), Receipt::Rejected);
        }
        assert_eq!(inbox.receive("edge-a", &wire, 150, true), Receipt::Accepted);
        assert_eq!(
            inbox.receive("edge-a", &wire, 150, false),
            Receipt::Rejected
        );
        assert_eq!(accept(&mut inbox, &fixture("grant", 0)), Receipt::Rejected);
    }

    #[test]
    fn admission_fences_transport_peer_epoch_window_and_session() {
        let mut inbox = inbox(Some("session-a"));
        let bid = fixture("bid", 0);
        let logical = |batch: Value| json!({"schemaVersion":2,"sessionId":"session-a","maxRounds":4,"batch":batch});
        let wire = logical(bid.clone());
        assert_eq!(accept(&mut inbox, &bid), Receipt::Rejected);
        assert_eq!(
            inbox.receive("edge-b", &serde_json::to_vec(&wire).unwrap(), 10, true),
            Receipt::Rejected
        );
        assert_eq!(
            inbox.receive("edge-a", &serde_json::to_vec(&wire).unwrap(), 100, true),
            Receipt::Rejected
        );

        for (field, wrong) in [
            ("senderId", json!("edge-b")),
            ("incarnation", json!("old-run")),
            ("epoch", json!(41)),
            ("startsAt", json!("2026-10-04T10:00:00Z")),
            ("flowQuantum", json!(0.002)),
        ] {
            let mut mutated = fixture("hello", 0);
            mutated[field] = wrong;
            assert_eq!(
                accept(&mut inbox, &logical(mutated)),
                Receipt::Rejected,
                "{field}"
            );
        }
        let mut wrong = wire.clone();
        wrong["sessionId"] = "other".into();
        assert_eq!(accept(&mut inbox, &wrong), Receipt::Rejected);
        let mut wrong = wire.clone();
        wrong["maxRounds"] = 5.into();
        assert_eq!(accept(&mut inbox, &wrong), Receipt::Rejected);
        assert_eq!(
            accept(&mut inbox, &logical(fixture("ready", 0))),
            Receipt::Rejected
        );
        assert_eq!(
            accept(&mut inbox, &logical(fixture("ready_ack", 0))),
            Receipt::Rejected
        );
        let hello = logical(fixture("hello", 0));
        assert_eq!(accept(&mut inbox, &hello), Receipt::Accepted);
        assert!(inbox.take_phase(Phase::Hello).is_empty());
        assert_eq!(accept(&mut inbox, &wire), Receipt::Accepted);
    }

    #[test]
    fn pending_budget_frees_on_take_and_rejected_batches_are_retryable() {
        let mut inbox = inbox(None);
        let bid = fixture("bid", 0);
        let grant = fixture("grant", 0);
        let next = fixture("check", 1);
        let next_bid = fixture("bid", 1);
        assert_eq!(accept(&mut inbox, &fixture("check", 2)), Receipt::Rejected);
        assert_eq!(accept(&mut inbox, &bid), Receipt::Accepted);
        assert_eq!(accept(&mut inbox, &grant), Receipt::Accepted);
        assert_eq!(accept(&mut inbox, &fixture("check", 0)), Receipt::Accepted);
        assert_eq!(accept(&mut inbox, &next), Receipt::Accepted);
        assert_eq!(accept(&mut inbox, &next_bid), Receipt::Rejected);
        assert_eq!(accept(&mut inbox, &fixture("hello", 0)), Receipt::Accepted);
        assert_eq!(inbox.take_phase(Phase::Bids).len(), 1);
        assert_eq!(accept(&mut inbox, &next_bid), Receipt::Accepted);
        assert_eq!(inbox.take_phase(Phase::Grants).len(), 1);
        assert_eq!(inbox.take_phase(Phase::Check).len(), 1);
        assert!(inbox.take_phase(Phase::Check).is_empty());
        assert!(inbox.next_round());
        assert_eq!(inbox.take_phase(Phase::Check).len(), 1);
        assert_eq!(accept(&mut inbox, &bid), Receipt::Accepted);
        assert!(inbox.next_round());
        assert_eq!(inbox.pending, 0);
        assert_eq!(accept(&mut inbox, &bid), Receipt::Rejected);
        assert!(inbox.next_round());
        assert!(!inbox.next_round());
    }

    #[test]
    fn delivered_batches_follow_java_peer_order() {
        let peers = Arc::new(BTreeMap::from([
            ("💡".into(), "a-run".into()),
            ("\u{e000}".into(), "a-run".into()),
        ]));
        assert!(RoundInbox::new(epoch(None), Arc::clone(&peers), 7).is_none());
        let mut inbox = RoundInbox::new(epoch(None), peers, 8).unwrap();
        for sender in ["\u{e000}", "💡"] {
            let mut input = fixture("check", 0);
            input["senderId"] = sender.into();
            assert_eq!(
                inbox.receive(sender, &serde_json::to_vec(&input).unwrap(), 10, true),
                Receipt::Accepted
            );
        }
        let batches = inbox.take_phase(Phase::Check);
        let senders: Vec<_> = batches.iter().map(|batch| batch.sender().0).collect();
        assert_eq!(senders, ["💡", "\u{e000}"]);
    }
}
