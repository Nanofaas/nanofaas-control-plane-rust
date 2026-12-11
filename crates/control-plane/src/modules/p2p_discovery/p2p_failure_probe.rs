//! One ScalaCube-style failure detector round at a time.

use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Unbounded},
    sync::Arc,
    time::{Duration, Instant},
};

use rand::seq::IteratorRandom;

use crate::{
    generation::format_uuid_v4,
    p2p_failure_relay::RELAY_TIMEOUT,
    p2p_membership_sync::{
        Member, MemberStatus, MembershipRecord,
        detector::{AckType, DetectorMessage, Kind},
    },
};

pub(crate) const PROBE_INTERVAL: Duration = Duration::from_secs(1);
const DIRECT_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_RELAYS: usize = 3;

type Records = BTreeMap<String, Arc<MembershipRecord>>;

pub(crate) struct ProbeResult {
    pub(crate) record: Arc<MembershipRecord>,
    pub(crate) status: MemberStatus,
}

pub(crate) enum Step {
    Send(Vec<(String, DetectorMessage)>),
    Completed(ProbeResult),
}

enum Phase {
    Direct,
    Indirect(Vec<Arc<Member>>),
}

struct Flight {
    target: Arc<MembershipRecord>,
    correlation: String,
    deadline: Instant,
    phase: Phase,
}

impl Flight {
    fn message(&self, local: &Arc<Member>, kind: Kind) -> DetectorMessage {
        DetectorMessage {
            sender: local.address.clone(),
            correlation: self.correlation.clone(),
            from: Arc::clone(local),
            to: Arc::clone(&self.target.member),
            original_issuer: None,
            kind,
        }
    }

    fn is_current(&self, records: &Records) -> bool {
        records
            .get(&self.target.member.id)
            .is_some_and(|record| Arc::ptr_eq(record, &self.target))
    }

    fn result(self, status: MemberStatus) -> ProbeResult {
        ProbeResult {
            record: self.target,
            status,
        }
    }
}

pub(crate) struct FailureProbe {
    next_round: Instant,
    last_peer: Option<String>,
    flight: Option<Flight>,
}

impl FailureProbe {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            next_round: now.checked_add(PROBE_INTERVAL).unwrap_or(now),
            last_peer: None,
            flight: None,
        }
    }

    pub(crate) fn deadline(&self, has_members: bool) -> Option<Instant> {
        self.flight
            .as_ref()
            .map(|flight| flight.deadline)
            .or_else(|| has_members.then_some(self.next_round))
    }

    pub(crate) fn send_failed(&mut self, correlation: &str, now: Instant) {
        if let Some(flight) = &mut self.flight
            && matches!(flight.phase, Phase::Direct)
            && flight.correlation == correlation
        {
            flight.deadline = flight.deadline.min(now);
        }
    }

    pub(crate) fn poll(
        &mut self,
        local: &Arc<Member>,
        records: &Records,
        now: Instant,
    ) -> Option<Step> {
        if self
            .flight
            .as_ref()
            .is_some_and(|flight| !flight.is_current(records))
        {
            self.flight = None;
        }
        if let Some(flight) = &self.flight {
            if now < flight.deadline {
                return None;
            }
            let mut flight = self.flight.take()?;
            if !matches!(flight.phase, Phase::Direct) {
                return Some(Step::Completed(flight.result(MemberStatus::Suspect)));
            }
            let relays = records
                .values()
                .filter(|record| record.member.id != flight.target.member.id)
                .map(|record| Arc::clone(&record.member))
                .sample(&mut rand::rng(), MAX_RELAYS);
            if relays.is_empty() {
                return Some(Step::Completed(flight.result(MemberStatus::Suspect)));
            }

            let actions = relays
                .iter()
                .map(|relay| (relay.address.clone(), flight.message(local, Kind::PingReq)))
                .collect();
            flight.deadline = now.checked_add(RELAY_TIMEOUT)?;
            flight.phase = Phase::Indirect(relays);
            self.flight = Some(flight);
            return Some(Step::Send(actions));
        }

        if now < self.next_round {
            return None;
        }
        let target = self
            .last_peer
            .as_deref()
            .and_then(|id| {
                records
                    .range::<str, _>((Excluded(id), Unbounded))
                    .next()
                    .map(|(_, record)| record)
            })
            .or_else(|| records.values().next())?;
        let deadline = now.checked_add(DIRECT_TIMEOUT)?;
        self.next_round = now.checked_add(PROBE_INTERVAL)?;
        self.last_peer = Some(target.member.id.clone());
        let flight = Flight {
            target: Arc::clone(target),
            correlation: format_uuid_v4(rand::random()),
            deadline,
            phase: Phase::Direct,
        };
        let request = flight.message(local, Kind::Ping);
        self.flight = Some(flight);
        Some(Step::Send(vec![(target.member.address.clone(), request)]))
    }

    pub(crate) fn acknowledge(
        &mut self,
        local: &Arc<Member>,
        records: &Records,
        message: &DetectorMessage,
        now: Instant,
    ) -> Option<ProbeResult> {
        let Kind::Ack(outcome) = message.kind else {
            return None;
        };
        let flight = self.flight.as_ref()?;
        if now >= flight.deadline
            || !flight.is_current(records)
            || message.correlation != flight.correlation
            || message.original_issuer.is_some()
            || message.from != *local
            || message.to != flight.target.member
        {
            return None;
        }
        let expected_sender = match &flight.phase {
            Phase::Direct => {
                message.sender == flight.target.member.address || outcome == AckType::DestGone
            }
            Phase::Indirect(relays) => relays.iter().any(|relay| relay.address == message.sender),
        };
        if !expected_sender {
            return None;
        }
        let status = match outcome {
            AckType::DestOk => MemberStatus::Alive,
            AckType::DestGone => MemberStatus::Dead,
        };
        self.flight.take().map(|flight| flight.result(status))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    fn peer(id: &str, port: u16) -> Arc<Member> {
        Arc::new(Member {
            id: id.into(),
            alias: None,
            address: format!("127.0.0.1:{port}"),
            namespace: "default".into(),
        })
    }

    fn alive(member: &Arc<Member>) -> Arc<MembershipRecord> {
        Arc::new(MembershipRecord {
            member: Arc::clone(member),
            status: MemberStatus::Alive,
            incarnation: 0,
        })
    }

    fn ack(request: &DetectorMessage, sender: &Member, outcome: AckType) -> DetectorMessage {
        DetectorMessage {
            sender: sender.address.clone(),
            correlation: request.correlation.clone(),
            from: Arc::clone(&request.from),
            to: Arc::clone(&request.to),
            original_issuer: None,
            kind: Kind::Ack(outcome),
        }
    }

    #[test]
    fn p2p_failure_probe_moves_from_direct_to_relay_and_accepts_only_the_current_leg() {
        let local = peer("local", 7732);
        let target = peer("alpha", 7733);
        let relay = peer("relay", 7734);
        let current = Records::from([
            (target.id.clone(), alive(&target)),
            (relay.id.clone(), alive(&relay)),
        ]);
        let now = Instant::now();
        let mut probes = FailureProbe::new(now);
        let start = now + Duration::from_secs(1);
        assert!(probes.poll(&local, &current, now).is_none());
        let Some(Step::Send(direct)) = probes.poll(&local, &current, start) else {
            panic!("expected direct ping");
        };
        let [(recipient, request)] = direct.as_slice() else {
            panic!("expected one direct target");
        };
        assert_eq!(*recipient, target.address);
        assert_eq!(request.kind, Kind::Ping);
        let direct_deadline = start + Duration::from_millis(500);
        let Some(Step::Send(relayed)) = probes.poll(&local, &current, direct_deadline) else {
            panic!("expected indirect fallback");
        };
        let [(recipient, indirect)] = relayed.as_slice() else {
            panic!("expected one relay");
        };
        assert_eq!(*recipient, relay.address);
        assert_eq!(indirect.kind, Kind::PingReq);
        assert_eq!(indirect.correlation, request.correlation);
        assert_eq!(indirect.to, request.to);
        assert!(
            probes
                .acknowledge(
                    &local,
                    &current,
                    &ack(request, &target, AckType::DestOk),
                    direct_deadline
                )
                .is_none()
        );
        let result = probes
            .acknowledge(
                &local,
                &current,
                &ack(indirect, &relay, AckType::DestOk),
                direct_deadline,
            )
            .unwrap();
        assert_eq!(result.status, MemberStatus::Alive);
        assert_eq!(result.record.member, target);
        assert!(
            probes
                .acknowledge(
                    &local,
                    &current,
                    &ack(indirect, &relay, AckType::DestOk),
                    direct_deadline
                )
                .is_none()
        );
    }

    #[test]
    fn p2p_failure_probe_discards_a_replaced_record_and_marks_an_unanswered_probe_suspect() {
        let local = peer("local", 7732);
        let target = peer("alpha", 7733);
        let old = alive(&target);
        let mut current = Records::from([(target.id.clone(), Arc::clone(&old))]);
        let now = Instant::now();
        let mut probes = FailureProbe::new(now);
        let first = now + PROBE_INTERVAL;
        let Some(Step::Send(direct)) = probes.poll(&local, &current, first) else {
            panic!("expected direct ping");
        };

        let newer = Arc::new(MembershipRecord {
            incarnation: 1,
            ..(*old).clone()
        });
        current.insert(target.id.clone(), Arc::clone(&newer));
        assert!(
            probes
                .acknowledge(
                    &local,
                    &current,
                    &ack(&direct[0].1, &target, AckType::DestGone),
                    first
                )
                .is_none()
        );

        let second = first + PROBE_INTERVAL;
        let Some(Step::Send(next)) = probes.poll(&local, &current, second) else {
            panic!("expected direct ping for the replacement record");
        };
        assert_ne!(direct[0].1.correlation, next[0].1.correlation);
        let Some(Step::Completed(result)) = probes.poll(&local, &current, second + DIRECT_TIMEOUT)
        else {
            panic!("expected a suspicion after direct timeout without a relay");
        };
        assert_eq!(result.status, MemberStatus::Suspect);
        assert!(Arc::ptr_eq(&result.record, &newer));
    }
}
