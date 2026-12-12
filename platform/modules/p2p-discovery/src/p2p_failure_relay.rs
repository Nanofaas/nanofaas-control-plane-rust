//! Owns the correlation and lifetime of indirect failure detector requests.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::p2p_membership_sync::{
    Member,
    detector::{DetectorMessage, Kind},
};

// ScalaCube's default indirect window is the ping interval minus its direct timeout.
pub(crate) const RELAY_TIMEOUT: Duration = Duration::from_millis(500);

struct Transit {
    issuer: Arc<Member>,
    target: Arc<Member>,
    deadline: Instant,
}

pub(crate) struct FailureRelay {
    capacity: usize,
    pending: BTreeMap<String, Transit>,
}

impl FailureRelay {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            pending: BTreeMap::new(),
        }
    }

    pub(crate) fn forward(
        &mut self,
        local: &Arc<Member>,
        request: DetectorMessage,
        now: Instant,
    ) -> Option<(String, DetectorMessage)> {
        if request.kind != Kind::PingReq || request.sender != request.from.address {
            return None;
        }
        self.pending.retain(|_, entry| now < entry.deadline);
        if self.pending.len() == self.capacity || self.pending.contains_key(&request.correlation) {
            return None;
        }
        let deadline = now.checked_add(RELAY_TIMEOUT)?;
        self.pending.insert(
            request.correlation.clone(),
            Transit {
                issuer: Arc::clone(&request.from),
                target: Arc::clone(&request.to),
                deadline,
            },
        );
        Some((
            request.to.address.clone(),
            DetectorMessage {
                sender: local.address.clone(),
                from: Arc::clone(local),
                original_issuer: Some(request.from),
                kind: Kind::Ping,
                ..request
            },
        ))
    }

    pub(crate) fn complete(
        &mut self,
        local: &Member,
        reply: DetectorMessage,
        now: Instant,
    ) -> Option<(String, DetectorMessage)> {
        let Kind::Ack(_) = reply.kind else {
            return None;
        };
        let request = self.pending.get(&reply.correlation)?;
        if now >= request.deadline {
            self.pending.remove(&reply.correlation);
            return None;
        }
        if *reply.from != *local
            || reply.to != request.target
            || reply.original_issuer.as_ref() != Some(&request.issuer)
        {
            return None;
        }
        let request = self.pending.remove(&reply.correlation)?;
        Some((
            request.issuer.address.clone(),
            DetectorMessage {
                sender: local.address.clone(),
                from: request.issuer,
                original_issuer: None,
                ..reply
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p2p_membership_sync::detector::AckType;

    fn peer(id: &str, port: u16) -> Arc<Member> {
        Arc::new(Member {
            id: id.into(),
            alias: None,
            address: format!("127.0.0.1:{port}"),
            namespace: "default".into(),
        })
    }

    fn ping_req(issuer: &Arc<Member>, target: &Arc<Member>, correlation: &str) -> DetectorMessage {
        DetectorMessage {
            sender: issuer.address.clone(),
            correlation: correlation.into(),
            from: Arc::clone(issuer),
            to: Arc::clone(target),
            original_issuer: None,
            kind: Kind::PingReq,
        }
    }

    #[test]
    fn relay_consumes_a_matching_ack_once_and_reuses_expired_capacity() {
        let local = peer("relay", 7733);
        let issuer = peer("issuer", 7734);
        let target = peer("target", 7735);
        let mut relay = FailureRelay::new(1);
        let now = Instant::now();

        let (_, ping) = relay
            .forward(&local, ping_req(&issuer, &target, "first"), now)
            .unwrap();
        assert!(
            relay
                .forward(&local, ping_req(&issuer, &target, "first"), now)
                .is_none()
        );
        assert!(
            relay
                .forward(&local, ping_req(&issuer, &target, "second"), now)
                .is_none()
        );
        let reply = DetectorMessage {
            sender: target.address.clone(),
            kind: Kind::Ack(AckType::DestOk),
            ..ping
        };
        let (address, forwarded) = relay.complete(&local, reply, now).unwrap();
        assert_eq!(address, issuer.address);
        assert_eq!(forwarded.from, issuer);
        assert!(forwarded.original_issuer.is_none());

        let (_, ping) = relay
            .forward(&local, ping_req(&issuer, &target, "second"), now)
            .unwrap();
        let reply = DetectorMessage {
            sender: target.address.clone(),
            kind: Kind::Ack(AckType::DestOk),
            ..ping
        };
        let deadline = now + RELAY_TIMEOUT;
        assert!(relay.complete(&local, reply, deadline).is_none());
        assert!(
            relay
                .forward(&local, ping_req(&issuer, &target, "third"), deadline)
                .is_some()
        );
    }
}
