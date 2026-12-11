//! Pending metadata requests for the membership owner.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    generation::format_uuid_v4,
    p2p_membership_sync::{
        Member, MemberStatus, MembershipRecord,
        gossip::Gossip,
        metadata::{MetadataEnvelope, Payload},
    },
};

const METADATA_TIMEOUT: Duration = Duration::from_secs(3);

struct Pending {
    record: Arc<MembershipRecord>,
    gossip: Option<Gossip>,
    correlation: String,
    deadline: Instant,
}

/// The caller owns the current records and applies the returned admission synchronously.
pub(crate) struct MembershipAdmission {
    local: Arc<Member>,
    capacity: usize,
    pending: BTreeMap<String, Pending>,
}

impl MembershipAdmission {
    pub(crate) fn new(local: Arc<Member>, capacity: usize) -> Self {
        Self {
            local,
            capacity,
            pending: BTreeMap::new(),
        }
    }

    pub(crate) fn request(
        &mut self,
        record: Arc<MembershipRecord>,
        current: Option<&MembershipRecord>,
        now: Instant,
    ) -> Option<MetadataEnvelope> {
        self.request_inner(record, None, current, now)
    }

    pub(crate) fn request_gossip(
        &mut self,
        entry: Gossip,
        current: Option<&MembershipRecord>,
        now: Instant,
    ) -> Option<MetadataEnvelope> {
        self.request_inner(Arc::clone(&entry.record), Some(entry), current, now)
    }

    fn request_inner(
        &mut self,
        record: Arc<MembershipRecord>,
        gossip: Option<Gossip>,
        current: Option<&MembershipRecord>,
        now: Instant,
    ) -> Option<MetadataEnvelope> {
        if record.member.id == self.local.id
            || record.member.address == self.local.address
            || !namespaces_related(&self.local.namespace, &record.member.namespace)
            || !can_fetch(&record, current)
        {
            return None;
        }
        let id = &record.member.id;
        if let Some(previous) = self.pending.get(id) {
            if now < previous.deadline && !record.overrides(Some(&previous.record)) {
                return None;
            }
        } else if self.pending.len() == self.capacity {
            self.pending.retain(|_, entry| now < entry.deadline);
            if self.pending.len() == self.capacity {
                return None;
            }
        }

        let deadline = now.checked_add(METADATA_TIMEOUT)?;
        let correlation = format_uuid_v4(rand::random());
        let target = Arc::clone(&record.member);
        self.pending.insert(
            target.id.clone(),
            Pending {
                record,
                gossip,
                correlation: correlation.clone(),
                deadline,
            },
        );
        Some(MetadataEnvelope {
            sender: self.local.address.clone(),
            correlation,
            payload: Payload::Request(target),
        })
    }

    pub(crate) fn discard(&mut self, id: &str) {
        self.pending.remove(id);
    }

    pub(crate) fn waits_for(&self, record: &MembershipRecord, now: Instant) -> bool {
        record.status == MemberStatus::Alive
            && self.pending.get(&record.member.id).is_some_and(|pending| {
                now < pending.deadline
                    && record.member.address == pending.record.member.address
                    && record.member.namespace == pending.record.member.namespace
            })
    }

    pub(crate) fn pending_deadline(&self, id: &str) -> Option<Instant> {
        self.pending.get(id).map(|pending| pending.deadline)
    }

    pub(crate) fn is_pending(&self, id: &str, now: Instant) -> bool {
        self.pending_deadline(id)
            .is_some_and(|deadline| now < deadline)
    }

    pub(crate) fn confirm(
        &mut self,
        response: MetadataEnvelope,
        current: Option<&MembershipRecord>,
        now: Instant,
    ) -> Option<(Arc<MembershipRecord>, Option<Gossip>)> {
        let Payload::Response { member, .. } = response.payload else {
            return None;
        };
        let request = self.pending.get(&member.id)?;
        if now >= request.deadline {
            self.pending.remove(&member.id);
            return None;
        }
        let requested = &request.record.member;
        if response.correlation != request.correlation
            || response.sender != requested.address
            || member.address != requested.address
            || member.namespace != requested.namespace
        {
            return None;
        }
        let request = self.pending.remove(&member.id)?;
        can_fetch(&request.record, current).then_some((request.record, request.gossip))
    }
}

// Java's Linux Path comparison preserves dot components and collapses repeated
// separators. Absolute and relative paths can still share a strict ancestor.
pub(crate) fn namespaces_related(local: &str, remote: &str) -> bool {
    if local.contains('\0') || remote.contains('\0') {
        return false;
    }
    let mut local_names = namespace_names(local);
    let mut remote_names = namespace_names(remote);
    loop {
        match (local_names.next(), remote_names.next()) {
            (Some(left), Some(right)) if left == right => {}
            (Some(_), Some(_)) => return false,
            (None, None) => return local.starts_with('/') == remote.starts_with('/'),
            _ => return true,
        }
    }
}

fn namespace_names(path: &str) -> impl Iterator<Item = &str> {
    path.split('/')
        .filter(move |name| path.is_empty() || !name.is_empty())
}

fn can_fetch(record: &MembershipRecord, current: Option<&MembershipRecord>) -> bool {
    record.status == MemberStatus::Alive
        && current.is_none_or(|record| record.status != MemberStatus::Leaving)
        && record.overrides(current)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn member(id: &str, address: &str) -> Arc<Member> {
        Arc::new(Member {
            id: id.into(),
            alias: None,
            address: address.into(),
            namespace: "default".into(),
        })
    }

    fn alive(member: &Arc<Member>, incarnation: i32) -> Arc<MembershipRecord> {
        Arc::new(MembershipRecord {
            member: Arc::clone(member),
            status: MemberStatus::Alive,
            incarnation,
        })
    }

    fn reply(request: &MetadataEnvelope) -> MetadataEnvelope {
        let Payload::Request(target) = &request.payload else {
            panic!("expected metadata request");
        };
        MetadataEnvelope {
            sender: target.address.clone(),
            correlation: request.correlation.clone(),
            payload: Payload::Response {
                member: Arc::clone(target),
                bytes: vec![0xac, 0xed, 0, 5, 0x70],
            },
        }
    }

    #[test]
    fn membership_namespaces_match_pinned_scalecube() {
        let cases = include_str!(
            "../../../../../tools/java-oracles/p2p-membership/namespace-relations.tsv"
        );
        for line in cases.lines() {
            let (left, fields) = line.split_once('\t').unwrap();
            let (right, expected) = fields.split_once('\t').unwrap();
            let expected = expected.parse::<bool>().unwrap();
            assert_eq!(
                namespaces_related(left, right),
                expected,
                "{left:?}, {right:?}"
            );
        }
    }

    #[test]
    fn membership_admission_uses_only_the_current_request_for_each_peer() {
        let now = Instant::now();
        let local = member("local", "127.0.0.1:7733");
        let original = alive(&member("peer", "127.0.0.1:7734"), 0);
        let replacement = alive(&member("peer", "127.0.0.1:7735"), 1);
        let other = alive(&member("other", "127.0.0.1:7736"), 0);
        let mut admission = MembershipAdmission::new(local, 1);

        let first = admission.request(Arc::clone(&original), None, now).unwrap();
        assert!(admission.request(original, None, now).is_none());
        assert!(admission.request(other, None, now).is_none());
        let next = admission
            .request(Arc::clone(&replacement), None, now)
            .unwrap();
        assert_ne!(first.correlation, next.correlation);
        assert!(admission.confirm(reply(&first), None, now).is_none());
        assert_eq!(
            admission
                .confirm(reply(&next), None, now)
                .map(|(record, _)| record),
            Some(replacement)
        );
        assert!(admission.confirm(reply(&next), None, now).is_none());
    }

    #[test]
    fn membership_admission_rechecks_the_current_record_and_deadline() {
        let now = Instant::now();
        let local = member("local", "127.0.0.1:7733");
        let peer = member("peer", "127.0.0.1:7734");
        let original = alive(&peer, 1);
        let newer = alive(&peer, 2);
        let mut admission = MembershipAdmission::new(local, 1);

        let first = admission
            .request(Arc::clone(&newer), Some(&original), now)
            .unwrap();
        assert!(
            admission
                .confirm(reply(&first), Some(&newer), now)
                .is_none()
        );

        let second = admission
            .request(Arc::clone(&newer), Some(&original), now)
            .unwrap();
        let deadline = now + METADATA_TIMEOUT;
        assert!(
            admission
                .confirm(reply(&second), Some(&original), deadline)
                .is_none()
        );
        let retry = admission
            .request(Arc::clone(&newer), Some(&original), deadline)
            .unwrap();
        assert_eq!(
            admission
                .confirm(reply(&retry), Some(&original), deadline)
                .map(|(record, _)| record),
            Some(newer)
        );
    }

    #[test]
    fn membership_admission_reclaims_expired_capacity_for_another_peer() {
        let now = Instant::now();
        let local = member("local", "127.0.0.1:7733");
        let peer = alive(&member("peer", "127.0.0.1:7734"), 0);
        let other = alive(&member("other", "127.0.0.1:7735"), 0);
        let mut admission = MembershipAdmission::new(local, 1);

        let pending = admission.request(peer, None, now).unwrap();
        assert!(admission.request(Arc::clone(&other), None, now).is_none());
        let deadline = now + METADATA_TIMEOUT;
        let next = admission
            .request(Arc::clone(&other), None, deadline)
            .unwrap();
        assert!(admission.confirm(reply(&pending), None, deadline).is_none());
        assert_eq!(
            admission
                .confirm(reply(&next), None, deadline)
                .map(|(record, _)| record),
            Some(other)
        );
    }
}
