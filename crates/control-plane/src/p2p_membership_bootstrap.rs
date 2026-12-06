//! Initial membership sync and the correlated metadata exchange.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    generation::format_uuid_v4,
    p2p_membership_admission::{MembershipAdmission, namespaces_related},
    p2p_membership_sync::{
        Member, MemberStatus, MembershipRecord, MembershipSync, SyncKind,
        gossip::Gossip,
        metadata::{MetadataEnvelope, Payload},
    },
};

const SYNC_TIMEOUT: Duration = Duration::from_secs(3);
const JAVA_NULL_METADATA: [u8; 5] = [0xac, 0xed, 0, 5, 0x70];

pub(crate) enum MetadataOutcome {
    Reply(MetadataEnvelope),
    Admitted(Arc<MembershipRecord>, Option<Gossip>),
}

struct IncomingSync {
    sender: String,
    correlation: String,
    deadline: Instant,
    pending_peers: BTreeSet<String>,
}

/// The caller owns current records, routes messages and publishes admitted peers.
pub(crate) struct MembershipBootstrap {
    local: Arc<MembershipRecord>,
    capacity: usize,
    syncs: BTreeMap<String, Instant>,
    incoming: Vec<IncomingSync>,
    admission: MembershipAdmission,
}

impl MembershipBootstrap {
    pub(crate) fn new(local: Arc<MembershipRecord>, capacity: usize) -> Self {
        Self {
            admission: MembershipAdmission::new(Arc::clone(&local.member), capacity),
            local,
            capacity,
            syncs: BTreeMap::new(),
            incoming: Vec::new(),
        }
    }

    pub(crate) fn local_member(&self) -> &Arc<Member> {
        &self.local.member
    }

    pub(crate) fn local_record(&self) -> &Arc<MembershipRecord> {
        &self.local
    }

    pub(crate) fn departure(&self) -> Arc<MembershipRecord> {
        Arc::new(MembershipRecord {
            status: MemberStatus::Leaving,
            incarnation: self.local.incarnation.wrapping_add(1),
            ..(*self.local).clone()
        })
    }

    pub(crate) fn sync(
        &mut self,
        current: &BTreeMap<String, Arc<MembershipRecord>>,
        now: Instant,
    ) -> Option<MembershipSync> {
        self.syncs.retain(|_, deadline| now < *deadline);
        if self.syncs.len() == self.capacity {
            return None;
        }
        let deadline = now.checked_add(SYNC_TIMEOUT)?;
        let correlation = format_uuid_v4(rand::random());
        self.syncs.insert(correlation.clone(), deadline);
        Some(MembershipSync {
            kind: SyncKind::Sync,
            sender: self.local.member.address.clone(),
            correlation,
            records: self.snapshot(current),
        })
    }

    pub(crate) fn acknowledge(
        &mut self,
        ack: MembershipSync,
        current: &BTreeMap<String, Arc<MembershipRecord>>,
        now: Instant,
    ) -> Vec<MetadataEnvelope> {
        if ack.kind != SyncKind::Ack
            || self
                .syncs
                .remove(&ack.correlation)
                .is_none_or(|deadline| now >= deadline)
        {
            return Vec::new();
        }

        self.refute_local(&ack.records);
        ack.records
            .into_iter()
            .filter_map(|record| {
                let previous = current.get(&record.member.id).map(Arc::as_ref);
                self.admission.request(record, previous, now)
            })
            .collect()
    }

    pub(crate) fn receive_sync(
        &mut self,
        sync: MembershipSync,
        current: &BTreeMap<String, Arc<MembershipRecord>>,
        now: Instant,
    ) -> Vec<MetadataEnvelope> {
        if sync.kind != SyncKind::Sync
            || self.incoming.len() == self.capacity
            || self
                .incoming
                .iter()
                .any(|entry| entry.sender == sync.sender && entry.correlation == sync.correlation)
        {
            return Vec::new();
        }
        let Some(deadline) = now.checked_add(SYNC_TIMEOUT) else {
            return Vec::new();
        };
        self.refute_local(&sync.records);
        let mut pending_peers = BTreeSet::new();
        let mut requests = Vec::new();
        for record in sync.records {
            let previous = current.get(&record.member.id).map(Arc::as_ref);
            if let Some(request) = self.admission.request(Arc::clone(&record), previous, now) {
                requests.push(request);
            }
            if self.admission.waits_for(&record, now) {
                pending_peers.insert(record.member.id.clone());
            }
        }
        self.incoming.push(IncomingSync {
            sender: sync.sender,
            correlation: sync.correlation,
            deadline,
            pending_peers,
        });
        requests
    }

    pub(crate) fn take_sync_ack(
        &mut self,
        current: &BTreeMap<String, Arc<MembershipRecord>>,
        now: Instant,
    ) -> Option<(String, MembershipSync)> {
        let ready = self.incoming.iter().position(|entry| {
            now >= entry.deadline
                || entry
                    .pending_peers
                    .iter()
                    .all(|id| !self.admission.is_pending(id, now))
        })?;
        let sync = self.incoming.swap_remove(ready);
        Some((
            sync.sender,
            MembershipSync {
                kind: SyncKind::Ack,
                sender: self.local.member.address.clone(),
                correlation: sync.correlation,
                records: self.snapshot(current),
            },
        ))
    }

    fn snapshot(
        &self,
        current: &BTreeMap<String, Arc<MembershipRecord>>,
    ) -> Vec<Arc<MembershipRecord>> {
        std::iter::once(Arc::clone(&self.local))
            .chain(current.values().cloned())
            .collect()
    }

    pub(crate) fn refute_local<'a>(
        &mut self,
        records: impl IntoIterator<Item = &'a Arc<MembershipRecord>>,
    ) {
        let local = &self.local.member;
        let highest = records
            .into_iter()
            .filter(|record| {
                record.member.id == local.id
                    && record.member.address == local.address
                    && namespaces_related(&local.namespace, &record.member.namespace)
                    && record.overrides(Some(&self.local))
            })
            .map(|record| record.incarnation)
            .max();
        if let Some(incarnation) = highest {
            Arc::make_mut(&mut self.local).incarnation =
                incarnation.max(self.local.incarnation).wrapping_add(1);
        }
    }

    pub(crate) fn next_deadline(&self, more_seeds: bool) -> Option<Instant> {
        let acknowledgement = self.incoming.iter().map(|sync| {
            sync.pending_peers
                .iter()
                .filter_map(|id| self.admission.pending_deadline(id))
                .max()
                .unwrap_or(sync.deadline)
                .min(sync.deadline)
        });
        let seed_slot = more_seeds
            .then(|| self.syncs.values().copied().min())
            .flatten();
        acknowledgement.chain(seed_slot).min()
    }

    pub(crate) fn request_gossip_metadata(
        &mut self,
        entry: Gossip,
        current: Option<&MembershipRecord>,
        now: Instant,
    ) -> Option<MetadataEnvelope> {
        self.admission.request_gossip(entry, current, now)
    }

    pub(crate) fn discard_metadata(&mut self, id: &str) {
        self.admission.discard(id);
    }

    pub(crate) fn metadata(
        &mut self,
        message: MetadataEnvelope,
        current: &BTreeMap<String, Arc<MembershipRecord>>,
        now: Instant,
    ) -> Option<MetadataOutcome> {
        match &message.payload {
            Payload::Request(target) if target.id == self.local.member.id => {
                Some(MetadataOutcome::Reply(MetadataEnvelope {
                    sender: self.local.member.address.clone(),
                    correlation: message.correlation,
                    payload: Payload::Response {
                        member: Arc::clone(&self.local.member),
                        bytes: JAVA_NULL_METADATA.to_vec(),
                    },
                }))
            }
            Payload::Request(_) => None,
            Payload::Response { member, .. } => {
                let previous = current.get(&member.id).map(Arc::as_ref);
                self.admission
                    .confirm(message, previous, now)
                    .map(|(record, gossip)| MetadataOutcome::Admitted(record, gossip))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::p2p_membership_sync::{Member, MemberStatus};

    fn alive(id: &str, port: u16) -> Arc<MembershipRecord> {
        Arc::new(MembershipRecord {
            member: Arc::new(Member {
                id: id.into(),
                alias: None,
                address: format!("127.0.0.1:{port}"),
                namespace: "default".into(),
            }),
            status: MemberStatus::Alive,
            incarnation: 0,
        })
    }

    fn ack(sync: &MembershipSync, seed: &Arc<MembershipRecord>) -> MembershipSync {
        MembershipSync {
            kind: SyncKind::Ack,
            sender: seed.member.address.clone(),
            correlation: sync.correlation.clone(),
            records: vec![Arc::clone(seed)],
        }
    }

    #[test]
    fn membership_bootstrap_expires_sync_and_consumes_each_ack_once() {
        let local = alive("local", 7733);
        let seed = alive("seed", 7734);
        let current = BTreeMap::new();
        let mut bootstrap = MembershipBootstrap::new(Arc::clone(&local), 1);
        let now = Instant::now();
        let first = bootstrap.sync(&BTreeMap::new(), now).unwrap();
        assert_eq!(first.kind, SyncKind::Sync);
        assert_eq!(first.records, vec![local]);
        assert!(bootstrap.sync(&BTreeMap::new(), now).is_none());
        let next = now + Duration::from_secs(3);
        assert!(
            bootstrap
                .acknowledge(ack(&first, &seed), &current, next)
                .is_empty()
        );

        let second = bootstrap.sync(&BTreeMap::new(), next).unwrap();
        assert_ne!(first.correlation, second.correlation);
        let requests = bootstrap.acknowledge(ack(&second, &seed), &current, next);
        let [request] = requests.as_slice() else {
            panic!("expected seed metadata request");
        };
        assert_eq!(request.payload, Payload::Request(Arc::clone(&seed.member)));
        assert!(
            bootstrap
                .acknowledge(ack(&second, &seed), &current, next)
                .is_empty()
        );
        let response = MetadataEnvelope {
            sender: seed.member.address.clone(),
            correlation: request.correlation.clone(),
            payload: Payload::Response {
                member: Arc::clone(&seed.member),
                bytes: vec![0xac, 0xed, 0, 5, 0x70],
            },
        };
        let Some(MetadataOutcome::Admitted(record, _)) =
            bootstrap.metadata(response, &current, next)
        else {
            panic!("expected confirmed membership");
        };
        assert_eq!(record, seed);
    }

    #[test]
    fn membership_bootstrap_answers_the_local_metadata_request() {
        let local = alive("local", 7733);
        let seed = alive("seed", 7734);
        let mut bootstrap = MembershipBootstrap::new(Arc::clone(&local), 1);
        let current = BTreeMap::new();
        let request = MetadataEnvelope {
            sender: seed.member.address.clone(),
            correlation: "metadata-ticket".into(),
            payload: Payload::Request(Arc::clone(&local.member)),
        };
        let Some(MetadataOutcome::Reply(reply)) =
            bootstrap.metadata(request, &current, Instant::now())
        else {
            panic!("expected metadata reply");
        };
        assert_eq!(reply.sender, local.member.address);
        assert_eq!(reply.correlation, "metadata-ticket");
        assert_eq!(
            reply.payload,
            Payload::Response {
                member: Arc::clone(&local.member),
                bytes: vec![0xac, 0xed, 0, 5, 0x70],
            }
        );
    }

    #[test]
    fn membership_bootstrap_skips_peers_outside_related_namespaces() {
        let local = alive("local", 7733);
        let seed = alive("seed", 7734);
        let outsider = Arc::new(MembershipRecord {
            member: Arc::new(Member {
                namespace: "isolated".into(),
                ..(*alive("outside", 7735).member).clone()
            }),
            status: MemberStatus::Alive,
            incarnation: 0,
        });
        let mut bootstrap = MembershipBootstrap::new(local, 2);
        let now = Instant::now();
        let sync = bootstrap.sync(&BTreeMap::new(), now).unwrap();
        let mut incoming = ack(&sync, &seed);
        incoming.records.insert(0, outsider);
        let requests = bootstrap.acknowledge(incoming, &BTreeMap::new(), now);
        let [request] = requests.as_slice() else {
            panic!("expected metadata request for the seed only");
        };
        assert_eq!(request.payload, Payload::Request(Arc::clone(&seed.member)));
    }

    #[test]
    fn membership_seed_ack_waits_for_metadata_and_includes_the_admitted_peer() {
        let local = alive("local", 7733);
        let remote = alive("joining", 7734);
        let mut current = BTreeMap::new();
        let mut bootstrap = MembershipBootstrap::new(Arc::clone(&local), 2);
        let now = Instant::now();
        let sync = MembershipSync {
            kind: SyncKind::Sync,
            sender: remote.member.address.clone(),
            correlation: "incoming-sync".into(),
            records: vec![Arc::clone(&remote)],
        };

        let requests = bootstrap.receive_sync(sync, &current, now);
        let [request] = requests.as_slice() else {
            panic!("expected metadata request");
        };
        assert!(bootstrap.take_sync_ack(&current, now).is_none());
        let reply = MetadataEnvelope {
            sender: remote.member.address.clone(),
            correlation: request.correlation.clone(),
            payload: Payload::Response {
                member: Arc::clone(&remote.member),
                bytes: JAVA_NULL_METADATA.to_vec(),
            },
        };
        let Some(MetadataOutcome::Admitted(peer, _)) = bootstrap.metadata(reply, &current, now)
        else {
            panic!("expected admitted peer");
        };
        current.insert(peer.member.id.clone(), peer);

        let (destination, ack) = bootstrap.take_sync_ack(&current, now).unwrap();
        assert_eq!(destination, remote.member.address);
        assert_eq!(ack.kind, SyncKind::Ack);
        assert_eq!(ack.correlation, "incoming-sync");
        assert!(ack.records.contains(&remote));
        assert!(ack.records.contains(&local));
        assert!(bootstrap.take_sync_ack(&current, now).is_none());
    }

    #[test]
    fn membership_seed_coalesces_metadata_and_replies_to_each_sync_on_timeout() {
        let local = alive("local", 7733);
        let remote = alive("joining", 7734);
        let current = BTreeMap::new();
        let mut bootstrap = MembershipBootstrap::new(Arc::clone(&local), 2);
        let now = Instant::now();
        for (index, correlation) in ["first", "second"].into_iter().enumerate() {
            let requests = bootstrap.receive_sync(
                MembershipSync {
                    kind: SyncKind::Sync,
                    sender: remote.member.address.clone(),
                    correlation: correlation.into(),
                    records: vec![Arc::clone(&remote)],
                },
                &current,
                now,
            );
            assert_eq!(requests.len(), usize::from(index == 0));
        }

        assert!(bootstrap.take_sync_ack(&current, now).is_none());
        let deadline = now + SYNC_TIMEOUT;
        let mut acknowledgements = BTreeSet::new();
        for _ in 0..2 {
            let (_, ack) = bootstrap.take_sync_ack(&current, deadline).unwrap();
            assert_eq!(ack.records, vec![Arc::clone(&local)]);
            acknowledgements.insert(ack.correlation);
        }
        assert_eq!(
            acknowledgements,
            BTreeSet::from(["first".into(), "second".into()])
        );
        assert!(bootstrap.take_sync_ack(&current, deadline).is_none());
    }
}
