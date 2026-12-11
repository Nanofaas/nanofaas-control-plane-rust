//! Monotonic V2 initiation state for the logical session owner.

use std::{
    future::{Future, pending},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use jiff::{SignedDuration, Timestamp};
use tokio::time::{Instant, timeout_at};

use super::initiation_codec::{Kind, Message, valid_activation_delay};
use crate::offload_settings::{OneShotSettings, Snapshot};

#[derive(Default)]
pub(super) struct Initiation {
    armed: Option<Armed>,
}

struct Armed {
    configuration: Arc<Snapshot>,
    first_epoch: i64,
    initial_delay: SignedDuration,
    initial_at: Instant,
    attempt: Option<Attempt>,
    pending_status: Option<PendingStatus>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Claim {
    pub(super) epoch: i64,
    pub(super) started: Instant,
    pub(super) delay: SignedDuration,
    pub(super) catch_up: bool,
}

struct Attempt {
    claim: Claim,
    activation: Instant,
    phase: Phase,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Preparing,
    Ready,
    Activating,
    Done,
}

struct PendingStatus {
    peer: String,
    incarnation: String,
    epoch: i64,
    reply: Pin<Box<dyn Future<Output = Option<Message>> + Send>>,
}

pub(super) enum Work {
    Prepare(Claim),
    Activate(i64),
}

pub(super) enum Receipt {
    Reject,
    Accept,
    Prepare(Claim),
    Status(Message),
}

enum Timer {
    Propose(i64, SignedDuration),
    Activate(i64),
}

impl Initiation {
    pub(super) fn arm(
        &mut self,
        configuration: Arc<Snapshot>,
        first_epoch: i64,
        delay: SignedDuration,
        now: Instant,
    ) -> bool {
        let settings = &configuration.settings;
        if let Some(armed) = &self.armed {
            return armed.first_epoch == first_epoch
                && armed.initial_delay == delay
                && &armed.configuration.settings == settings;
        }
        if settings.schema_version != 2
            || !settings.scheduled
            || settings.session_id.is_none()
            || first_epoch < 0
            || settings.logical_labels(first_epoch).is_none()
            || !valid_delay(settings, delay)
        {
            return false;
        }
        self.armed = Some(Armed {
            configuration,
            first_epoch,
            initial_delay: delay,
            initial_at: now,
            attempt: None,
            pending_status: None,
        });
        true
    }

    pub(super) fn is_armed(&self) -> bool {
        self.armed.is_some()
    }

    pub(super) fn configuration(&self) -> Option<&Snapshot> {
        self.armed
            .as_ref()
            .map(|armed| armed.configuration.as_ref())
    }

    pub(super) fn disarm(&mut self) {
        self.armed = None;
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.armed.as_ref()?.timer().map(|(at, _)| at)
    }

    pub(super) fn tick(&mut self, now: Instant) -> Option<Work> {
        let armed = self.armed.as_mut()?;
        let (at, timer) = armed.timer()?;
        if now < at {
            return None;
        }
        match timer {
            Timer::Propose(epoch, delay) => {
                armed.claim(epoch, delay, now, false).map(Work::Prepare)
            }
            Timer::Activate(epoch) => {
                let attempt = armed
                    .attempt
                    .as_mut()
                    .expect("activation timer has an attempt");
                attempt.phase = Phase::Activating;
                Some(Work::Activate(epoch))
            }
        }
    }

    pub(super) fn prepared(&mut self, epoch: i64, succeeded: bool) {
        if let Some(attempt) = self.attempt_in(epoch, Phase::Preparing) {
            attempt.phase = if succeeded { Phase::Ready } else { Phase::Done };
        }
    }

    pub(super) fn activated(&mut self, epoch: i64) {
        if let Some(attempt) = self.armed.as_mut().and_then(|armed| armed.attempt.as_mut())
            && attempt.claim.epoch == epoch
            && matches!(attempt.phase, Phase::Ready | Phase::Activating)
        {
            attempt.phase = Phase::Done;
        }
    }

    fn attempt_in(&mut self, epoch: i64, phase: Phase) -> Option<&mut Attempt> {
        self.armed
            .as_mut()?
            .attempt
            .as_mut()
            .filter(|attempt| attempt.claim.epoch == epoch && attempt.phase == phase)
    }

    pub(super) fn proposal(&self, claim: Claim, local: (&str, &str)) -> Option<Message> {
        self.armed
            .as_ref()?
            .packet(Kind::Propose, local, claim.epoch, claim.delay)
    }

    pub(super) fn receive<F>(
        &mut self,
        sender: (&str, &str),
        message: Message,
        local: (&str, &str),
        now: Instant,
        request_status: impl FnOnce(String, Vec<u8>) -> F,
    ) -> Receipt
    where
        F: Future<Output = Option<Vec<u8>>> + Send + 'static,
    {
        let Some(armed) = self.armed.as_mut() else {
            return Receipt::Reject;
        };
        if let Some(reply) = armed.existing_receipt(sender, &message, local) {
            return reply;
        }
        let epoch = message.epoch;
        let Some(next) = armed.next_epoch() else {
            return Receipt::Reject;
        };
        if epoch == next {
            return armed
                .claim(epoch, message.activation_delay, now, false)
                .map_or(Receipt::Reject, Receipt::Prepare);
        }
        if epoch < next {
            return Receipt::Reject;
        }
        if let Some(pending) = &armed.pending_status {
            return if pending.epoch == epoch {
                Receipt::Accept
            } else {
                Receipt::Reject
            };
        }
        let Some(request) = armed
            .packet(Kind::StatusRequest, local, epoch, message.activation_delay)
            .and_then(|packet| packet.encode())
        else {
            return Receipt::Reject;
        };
        let Some(until) = std_duration(armed.settings().negotiation.peer_timeout)
            .and_then(|timeout| now.checked_add(timeout))
        else {
            return Receipt::Reject;
        };
        let response = request_status(message.sender_id.clone(), request);
        armed.pending_status = Some(PendingStatus {
            peer: message.sender_id,
            incarnation: message.incarnation,
            epoch,
            reply: Box::pin(async move {
                let bytes = timeout_at(until, response).await.ok()??;
                Message::decode(&bytes)
            }),
        });
        Receipt::Accept
    }

    pub(super) fn existing_receipt(
        &self,
        sender: (&str, &str),
        message: &Message,
        local: (&str, &str),
    ) -> Receipt {
        self.armed
            .as_ref()
            .and_then(|armed| armed.existing_receipt(sender, message, local))
            .unwrap_or(Receipt::Reject)
    }

    /// The caller can select this future together with commands and the timer.
    /// Dropping that poll preserves the request; replacing the slot cancels it.
    pub(super) async fn status_ready(
        &mut self,
        peer_current: impl FnOnce(&str, &str) -> bool,
    ) -> Option<Claim> {
        let Some(armed) = self.armed.as_mut() else {
            return pending().await;
        };
        let Some(probe) = armed.pending_status.as_mut() else {
            return pending().await;
        };
        let response = probe.reply.as_mut().await;
        let probe = armed.pending_status.take().expect("completed status probe");
        let message = response?;
        let peer = (probe.peer.as_str(), probe.incarnation.as_str());
        if !peer_current(peer.0, peer.1)
            || message.kind != Kind::Status
            || message.epoch != probe.epoch
            || !armed.valid(peer, &message)
        {
            return None;
        }
        armed.claim(
            message.epoch,
            armed.settings().lead_time,
            Instant::now(),
            true,
        )
    }
}

impl Armed {
    fn settings(&self) -> &OneShotSettings {
        &self.configuration.settings
    }

    fn next_epoch(&self) -> Option<i64> {
        match &self.attempt {
            None => Some(self.first_epoch),
            Some(attempt) if attempt.phase == Phase::Done => attempt.claim.epoch.checked_add(1),
            Some(_) => None,
        }
    }

    fn timer(&self) -> Option<(Instant, Timer)> {
        if self.pending_status.is_some() {
            return None;
        }
        let settings = self.settings();
        match &self.attempt {
            None => Some((
                self.initial_at,
                Timer::Propose(self.first_epoch, self.initial_delay),
            )),
            Some(attempt) if attempt.phase == Phase::Ready => {
                Some((attempt.activation, Timer::Activate(attempt.claim.epoch)))
            }
            Some(attempt) if attempt.phase == Phase::Done => {
                let epoch = self.next_epoch()?;
                settings.logical_labels(epoch)?;
                let period = std_duration(settings.period)?;
                let next = attempt
                    .activation
                    .checked_add(period.checked_sub(std_duration(settings.lead_time)?)?)?;
                Some((next, Timer::Propose(epoch, settings.lead_time)))
            }
            Some(_) => None,
        }
    }

    fn claim(
        &mut self,
        epoch: i64,
        delay: SignedDuration,
        now: Instant,
        catch_up: bool,
    ) -> Option<Claim> {
        if epoch < self.next_epoch()? {
            return None;
        }
        let settings = self.settings();
        settings.logical_labels(epoch)?;
        let activation = now.checked_add(std_duration(delay)?)?;
        let claim = Claim {
            epoch,
            started: now,
            delay,
            catch_up,
        };
        self.pending_status = None;
        self.attempt = Some(Attempt {
            claim,
            activation,
            phase: Phase::Preparing,
        });
        Some(claim)
    }

    fn packet(
        &self,
        kind: Kind,
        local: (&str, &str),
        epoch: i64,
        activation_delay: SignedDuration,
    ) -> Option<Message> {
        let settings = self.settings();
        let (from, until) = settings.logical_labels(epoch)?;
        Some(Message {
            schema_version: 2,
            kind,
            session_id: settings.session_id.clone()?,
            sender_id: local.0.into(),
            incarnation: local.1.into(),
            epoch,
            starts_at: Timestamp::from_nanosecond(from).ok()?,
            ends_at: Timestamp::from_nanosecond(until).ok()?,
            activation_delay,
        })
    }

    // A matched duplicate or a STATUS query can be answered during the current work.
    // None means a new valid proposal must go through the normal owner admission.
    fn existing_receipt(
        &self,
        sender: (&str, &str),
        message: &Message,
        local: (&str, &str),
    ) -> Option<Receipt> {
        if !self.valid(sender, message) {
            return Some(Receipt::Reject);
        }
        match message.kind {
            Kind::StatusRequest => Some(
                self.attempt
                    .as_ref()
                    .and_then(|attempt| {
                        self.packet(
                            Kind::Status,
                            local,
                            attempt.claim.epoch,
                            self.settings().lead_time,
                        )
                    })
                    .map_or(Receipt::Reject, Receipt::Status),
            ),
            Kind::Status => Some(Receipt::Reject),
            Kind::Propose
                if self
                    .attempt
                    .as_ref()
                    .is_some_and(|attempt| attempt.claim.epoch == message.epoch) =>
            {
                Some(Receipt::Accept)
            }
            Kind::Propose => None,
        }
    }

    fn valid(&self, sender: (&str, &str), message: &Message) -> bool {
        let settings = self.settings();
        settings.session_id.as_deref() == Some(message.session_id.as_str())
            && (message.sender_id.as_str(), message.incarnation.as_str()) == sender
            && message.epoch >= self.first_epoch
            && valid_delay(settings, message.activation_delay)
            && settings.logical_labels(message.epoch)
                == Some((
                    message.starts_at.as_nanosecond(),
                    message.ends_at.as_nanosecond(),
                ))
    }
}

fn valid_delay(settings: &OneShotSettings, delay: SignedDuration) -> bool {
    valid_activation_delay(delay) && delay >= settings.negotiation.auction_budget
}

fn std_duration(duration: SignedDuration) -> Option<Duration> {
    u64::try_from(duration.as_nanos())
        .ok()
        .map(Duration::from_nanos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::ready,
        sync::atomic::{AtomicUsize, Ordering},
    };

    const SOURCE: (&str, &str) = ("source", "source-run");
    const LOCAL: (&str, &str) = ("local", "local-run");
    const NEXT: (&str, &str) = ("next", "next-run");

    fn settings() -> Arc<Snapshot> {
        let mut settings = OneShotSettings::decode(include_bytes!(
            "../../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap();
        settings.schema_version = 2;
        settings.scheduled = true;
        settings.session_id = Some("session".into());
        settings.lead_time = SignedDuration::from_secs(5);
        settings.period = SignedDuration::from_secs(60);
        Arc::new(Snapshot {
            revision: 1,
            settings,
        })
    }

    fn armed(first: i64, now: Instant) -> Initiation {
        let mut initiation = Initiation::default();
        assert!(initiation.arm(settings(), first, SignedDuration::from_secs(20), now));
        initiation
    }

    fn packet(initiation: &Initiation, kind: Kind, from: (&str, &str), epoch: i64) -> Message {
        initiation
            .armed
            .as_ref()
            .unwrap()
            .packet(kind, from, epoch, SignedDuration::from_secs(20))
            .unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn offload_planned_proposals_propagate_once_and_use_local_monotonic_time() {
        let now = Instant::now();
        let mut source = armed(0, now);
        let mut local = armed(0, now);
        let mut next = armed(0, now);
        assert!(source.arm(settings(), 0, SignedDuration::from_secs(20), now));
        assert!(!source.arm(settings(), 1, SignedDuration::from_secs(20), now));
        assert_eq!(source.next_deadline(), Some(now));
        let Some(Work::Prepare(first)) = source.tick(now) else {
            panic!("first work must prepare")
        };
        assert_eq!(first.epoch, 0);
        let bytes = source.proposal(first, SOURCE).unwrap().encode().unwrap();
        let proposal = || Message::decode(&bytes).unwrap();
        let ignored = |_, _| ready(None);
        assert!(matches!(
            local.receive((SOURCE.0, "old"), proposal(), LOCAL, now, ignored),
            Receipt::Reject
        ));
        let peer_now = now + Duration::from_secs(3);
        let Receipt::Prepare(local_first) =
            local.receive(SOURCE, proposal(), LOCAL, peer_now, ignored)
        else {
            panic!("neighbor should accept a contiguous proposal")
        };
        assert_eq!(local_first.started, peer_now);
        assert_eq!(local_first.delay, first.delay);
        assert!(!local_first.catch_up);
        assert!(matches!(
            local.receive(SOURCE, proposal(), LOCAL, peer_now, ignored),
            Receipt::Accept
        ));
        let relayed = local.proposal(local_first, LOCAL).unwrap();
        assert!(matches!(
            next.receive(LOCAL, relayed, NEXT, peer_now, ignored),
            Receipt::Prepare(_)
        ));

        let request = packet(&local, Kind::StatusRequest, SOURCE, 0);
        let Receipt::Status(status) = local.receive(SOURCE, request, LOCAL, peer_now, ignored)
        else {
            panic!("current epoch should be reported")
        };
        assert_eq!(status.epoch, 0);
        assert_eq!(status.kind, Kind::Status);
        assert_eq!(status.activation_delay, settings().settings.lead_time);
        assert_eq!(status.sender_id, LOCAL.0);

        local.prepared(0, true);
        let activation = peer_now + Duration::from_secs(20);
        assert_eq!(local.next_deadline(), Some(activation));
        assert!(local.tick(activation - Duration::from_nanos(1)).is_none());
        assert!(matches!(local.tick(activation), Some(Work::Activate(0))));
        assert!(local.tick(activation).is_none());
        local.activated(0);
        let successor = activation + Duration::from_secs(55);
        assert_eq!(local.next_deadline(), Some(successor));
        let Some(Work::Prepare(claim)) = local.tick(successor) else {
            panic!("successor must prepare")
        };
        assert_eq!(claim.epoch, 1);
        assert_eq!(claim.delay, SignedDuration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn offload_contiguous_proposal_and_disarm_cancel_the_only_status_probe() {
        struct Counted(Arc<AtomicUsize>);
        impl Drop for Counted {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }

        let now = Instant::now();
        let mut local = armed(0, now);
        let in_flight = Arc::new(AtomicUsize::new(0));
        let request = |_: String, _: Vec<u8>| {
            let count = Arc::clone(&in_flight);
            async move {
                count.fetch_add(1, Ordering::Relaxed);
                let _guard = Counted(count);
                pending::<Option<Vec<u8>>>().await
            }
        };
        let open_gap = packet(&local, Kind::Propose, SOURCE, 2);
        assert!(matches!(
            local.receive(SOURCE, open_gap, LOCAL, now, request),
            Receipt::Accept
        ));
        tokio::select! {
            biased;
            _ = local.status_ready(|_, _| true) => panic!("reply is held"),
            _ = ready(()) => {}
        }
        assert_eq!(in_flight.load(Ordering::Relaxed), 1);
        assert_eq!(local.next_deadline(), None);
        let duplicate = packet(&local, Kind::Propose, SOURCE, 2);
        assert!(matches!(
            local.receive(
                SOURCE,
                duplicate,
                LOCAL,
                now,
                |_, _| -> std::future::Ready<Option<Vec<u8>>> {
                    panic!("duplicate must reuse the pending probe");
                }
            ),
            Receipt::Accept
        ));

        let contiguous = packet(&local, Kind::Propose, SOURCE, 0);
        assert!(matches!(
            local.receive(SOURCE, contiguous, LOCAL, now, request),
            Receipt::Prepare(_)
        ));
        assert_eq!(in_flight.load(Ordering::Relaxed), 0);
        local.prepared(0, false);
        let next_gap = packet(&local, Kind::Propose, SOURCE, 3);
        assert!(matches!(
            local.receive(SOURCE, next_gap, LOCAL, now, request),
            Receipt::Accept
        ));
        tokio::select! {
            biased;
            _ = local.status_ready(|_, _| true) => panic!("reply is held"),
            _ = ready(()) => {}
        }
        assert_eq!(in_flight.load(Ordering::Relaxed), 1);
        local.disarm();
        assert_eq!(in_flight.load(Ordering::Relaxed), 0);
        assert_eq!(local.next_deadline(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn offload_catch_up_needs_correlated_live_status_and_uses_local_lead() {
        let now = Instant::now();
        let mut local = armed(0, now);
        for live in [false, true] {
            let proposed = packet(&local, Kind::Propose, SOURCE, 2);
            let status = packet(&local, Kind::Status, SOURCE, 2).encode().unwrap();
            assert!(matches!(
                local.receive(SOURCE, proposed, LOCAL, now, |peer, request| {
                    let request = Message::decode(&request).unwrap();
                    assert_eq!(peer, SOURCE.0);
                    assert_eq!(request.kind, Kind::StatusRequest);
                    assert_eq!(request.epoch, 2);
                    ready(Some(status))
                }),
                Receipt::Accept
            ));
            let result = local.status_ready(|_, _| live).await;
            if live {
                let claim = result.unwrap();
                assert_eq!(claim.epoch, 2);
                assert!(claim.catch_up);
                assert_eq!(claim.started, now);
                assert_eq!(claim.delay, SignedDuration::from_secs(5));
            } else {
                assert!(result.is_none());
                assert_eq!(local.next_deadline(), Some(now));
            }
        }
    }
}
