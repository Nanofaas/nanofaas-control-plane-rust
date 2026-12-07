//! Bounded retransmission of membership events owned by the P2P service.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::p2p_membership_sync::{MembershipRecord, gossip::Gossip};

const INTERVAL: Duration = Duration::from_millis(200);
pub(crate) const FANOUT: usize = 3;
const REPEAT_MULTIPLIER: u32 = 3;

struct Pending {
    entry: Gossip,
    expires: Instant,
}

pub(crate) struct GossipRounds {
    next_sequence: i64,
    next_round: Option<Instant>,
    pending: BTreeMap<String, Pending>,
    capacity: usize,
}

impl GossipRounds {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            next_sequence: 0,
            next_round: None,
            pending: BTreeMap::new(),
            capacity,
        }
    }

    pub(crate) fn originate(&mut self, local_id: &str, record: Arc<MembershipRecord>) -> Gossip {
        let sequence = self.next_sequence;
        self.next_sequence = sequence.wrapping_add(1);
        Gossip {
            gossiper_id: local_id.to_owned(),
            sequence,
            record,
        }
    }

    pub(crate) fn enqueue(&mut self, entry: Gossip, now: Instant, members: usize) {
        self.pending.retain(|_, pending| now < pending.expires);
        let id = &entry.record.member.id;
        if !self.pending.contains_key(id)
            && self.pending.len() == self.capacity
            && let Some((oldest_id, _)) = self.pending.iter().min_by_key(|(_, event)| event.expires)
        {
            let oldest_id = oldest_id.clone();
            self.pending.remove(&oldest_id);
        }
        let rounds = (usize::BITS - members.leading_zeros()) * REPEAT_MULTIPLIER;
        self.pending.insert(
            id.clone(),
            Pending {
                entry,
                expires: now + INTERVAL * rounds,
            },
        );
        self.next_round.get_or_insert(now);
    }

    /// Drop queued retransmissions while keeping the gossiper sequence
    /// monotonic across an isolation gap.
    pub(crate) fn clear(&mut self) {
        self.pending.clear();
        self.next_round = None;
    }

    pub(crate) fn discard(&mut self, id: &str) {
        self.pending.remove(id);
        if self.pending.is_empty() {
            self.next_round = None;
        }
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.next_round
    }

    pub(crate) fn poll(&mut self, now: Instant) -> Vec<Gossip> {
        if self.next_round.is_none_or(|deadline| now < deadline) {
            return Vec::new();
        }
        self.pending.retain(|_, pending| now < pending.expires);
        self.next_round = (!self.pending.is_empty()).then_some(now + INTERVAL);
        self.pending
            .values()
            .map(|pending| pending.entry.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p2p_membership_sync::{Member, MemberStatus};

    fn record(id: &str, status: MemberStatus) -> Arc<MembershipRecord> {
        Arc::new(MembershipRecord {
            member: Arc::new(Member {
                id: id.into(),
                alias: None,
                address: "127.0.0.1:7946".into(),
                namespace: "default".into(),
            }),
            status,
            incarnation: 0,
        })
    }

    #[test]
    fn replacements_keep_the_latest_event_and_departure_uses_the_same_sequence() {
        let now = Instant::now();
        let mut gossip = GossipRounds::new(1);

        let alive = gossip.originate("local", record("first", MemberStatus::Alive));
        gossip.enqueue(alive, now, 2);
        let suspect = gossip.originate("local", record("first", MemberStatus::Suspect));
        let sequence = suspect.sequence;
        gossip.enqueue(suspect, now, 2);
        let batch = gossip.poll(now);
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].record.status, MemberStatus::Suspect);
        assert_eq!(batch[0].sequence, sequence);

        assert!(gossip.poll(now + Duration::from_millis(100)).is_empty());
        let next = now + INTERVAL;
        let batch = gossip.poll(next);
        assert_eq!(batch[0].sequence, sequence);

        let dead = gossip.originate("local", record("second", MemberStatus::Dead));
        gossip.enqueue(dead, next, 2);
        let batch = gossip.poll(next + INTERVAL);
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].record.member.id, "second");

        let departure = gossip.originate("local", record("local", MemberStatus::Leaving));
        assert_eq!(departure.sequence, batch[0].sequence + 1);
        assert!(gossip.poll(now + Duration::from_secs(5)).is_empty());
        assert_eq!(gossip.deadline(), None);
    }
}
