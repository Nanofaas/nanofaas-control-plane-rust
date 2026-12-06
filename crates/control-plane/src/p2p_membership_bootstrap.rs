//! Initial outbound membership sync and the correlated metadata exchange.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    generation::format_uuid_v4,
    p2p_membership_admission::MembershipAdmission,
    p2p_membership_sync::{
        MembershipRecord, MembershipSync, SyncKind,
        metadata::{MetadataEnvelope, Payload},
    },
};

const SYNC_TIMEOUT: Duration = Duration::from_secs(3);
const JAVA_NULL_METADATA: [u8; 5] = [0xac, 0xed, 0, 5, 0x70];

pub(crate) enum MetadataOutcome {
    Reply(MetadataEnvelope),
    Admitted(Arc<MembershipRecord>),
}

/// The caller owns current records, routes messages and publishes admitted peers.
pub(crate) struct MembershipBootstrap {
    local: Arc<MembershipRecord>,
    capacity: usize,
    syncs: BTreeMap<String, Instant>,
    admission: MembershipAdmission,
}

impl MembershipBootstrap {
    pub(crate) fn new(local: Arc<MembershipRecord>, capacity: usize) -> Self {
        Self {
            admission: MembershipAdmission::new(Arc::clone(&local.member), capacity),
            local,
            capacity,
            syncs: BTreeMap::new(),
        }
    }

    pub(crate) fn sync(&mut self, now: Instant) -> Option<MembershipSync> {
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
            records: vec![Arc::clone(&self.local)],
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

        ack.records
            .into_iter()
            .filter_map(|record| {
                let previous = current.get(&record.member.id).map(Arc::as_ref);
                self.admission.request(record, previous, now)
            })
            .collect()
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
                    .map(MetadataOutcome::Admitted)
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
        let first = bootstrap.sync(now).unwrap();
        assert_eq!(first.kind, SyncKind::Sync);
        assert_eq!(first.records, vec![local]);
        assert!(bootstrap.sync(now).is_none());
        let next = now + Duration::from_secs(3);
        assert!(
            bootstrap
                .acknowledge(ack(&first, &seed), &current, next)
                .is_empty()
        );

        let second = bootstrap.sync(next).unwrap();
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
        let Some(MetadataOutcome::Admitted(record)) = bootstrap.metadata(response, &current, next)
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
        let sync = bootstrap.sync(now).unwrap();
        let mut incoming = ack(&sync, &seed);
        incoming.records.insert(0, outsider);
        let requests = bootstrap.acknowledge(incoming, &BTreeMap::new(), now);
        let [request] = requests.as_slice() else {
            panic!("expected metadata request for the seed only");
        };
        assert_eq!(request.payload, Payload::Request(Arc::clone(&seed.member)));
    }

}
