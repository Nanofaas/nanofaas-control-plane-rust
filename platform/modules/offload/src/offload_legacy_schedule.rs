//! UTC grid and bounded timing qualification for the sessionless scheduler.

use std::{
    collections::{BTreeMap, VecDeque},
    future::pending,
    sync::Arc,
    time::Duration,
};

use jiff::Timestamp;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

use super::prepare_service::{LegacyPreparation, Members, QualifiedInputs};
use super::{ConfigureError, EpochTopic, LegacyRouteClock, Owner};
use crate::offload_settings::{LegacyUtcWindow, OneShotSettings, Snapshot};

const TICK: Duration = Duration::from_millis(100);
const MAX_SAMPLES: usize = 128;
const MIN_SAMPLES: usize = 20;

#[derive(Default)]
pub(super) struct LegacySchedule {
    timer: Option<Interval>,
    sample: Option<Qualification>,
    last_epoch: Option<i64>,
}

struct Qualification {
    snapshot: Arc<Snapshot>,
    profile_hash: String,
    peers: Arc<BTreeMap<String, String>>,
    elapsed: VecDeque<u128>,
}

fn matches_timing_inputs(measured: &OneShotSettings, current: &OneShotSettings) -> bool {
    measured.schema_version == current.schema_version
        && measured.environment_fingerprint == current.environment_fingerprint
        && measured.functions == current.functions
        && measured.memory_capacity_mib == current.memory_capacity_mib
        && measured.flow_quantum == current.flow_quantum
        && measured.negotiation == current.negotiation
        && measured.max_solver_states == current.max_solver_states
        && measured.max_solver_bytes == current.max_solver_bytes
        && measured.preparation_budget == current.preparation_budget
}

impl LegacySchedule {
    pub(super) fn set_enabled(&mut self, enabled: bool) {
        if enabled {
            self.timer.get_or_insert_with(|| {
                let mut timer = interval_at(Instant::now() + TICK, TICK);
                timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
                timer
            });
        } else {
            self.timer = None;
        }
    }

    pub(super) async fn tick(&mut self) {
        match &mut self.timer {
            Some(timer) => {
                timer.tick().await;
            }
            None => pending().await,
        }
    }

    pub(super) fn record(
        &mut self,
        snapshot: Arc<Snapshot>,
        profile_hash: String,
        peers: Arc<BTreeMap<String, String>>,
        elapsed: Duration,
    ) {
        let same_identity = self.sample.as_ref().is_some_and(|sample| {
            sample.profile_hash == profile_hash
                && sample.peers == peers
                && matches_timing_inputs(&sample.snapshot.settings, &snapshot.settings)
        });
        if !same_identity {
            self.sample = Some(Qualification {
                snapshot,
                profile_hash,
                peers,
                elapsed: VecDeque::with_capacity(MAX_SAMPLES),
            });
        }
        let sample = self
            .sample
            .as_mut()
            .expect("recording installs a qualification");
        if sample.elapsed.len() == MAX_SAMPLES {
            sample.elapsed.pop_front();
        }
        sample.elapsed.push_back(elapsed.as_nanos());
    }

    fn qualified(&self, settings: &OneShotSettings, profile_hash: &str, members: &Members) -> bool {
        self.sample.as_ref().is_some_and(|sample| {
            sample.profile_hash == profile_hash
                && matches_timing_inputs(&sample.snapshot.settings, settings)
                && sample
                    .peers
                    .iter()
                    .map(|(node, incarnation)| (node, incarnation.as_str()))
                    .eq(members
                        .iter()
                        .map(|(node, contact)| (node, contact.incarnation.as_str())))
                && timing_qualified(&sample.elapsed, settings)
        })
    }
}

fn timing_qualified(samples: &VecDeque<u128>, settings: &OneShotSettings) -> bool {
    if samples.len() < MIN_SAMPLES {
        return false;
    }
    let mut ranked = [0; MAX_SAMPLES];
    let ranked = &mut ranked[..samples.len()];
    for (out, sample) in ranked.iter_mut().zip(samples) {
        *out = *sample;
    }
    let rank = (ranked.len() * 99).div_ceil(100) - 1;
    let (_, p99, _) = ranked.select_nth_unstable(rank);
    let margin = 2.0 * *p99 as f64;
    margin < settings.lead_time.as_nanos() as f64
        && margin < settings.period.as_nanos() as f64 * settings.max_operational_fraction
}

fn grid_floor(settings: &OneShotSettings, at: i128) -> Option<i64> {
    let delta = at.checked_sub(settings.anchor.as_nanosecond())?;
    if delta < 0 {
        return None;
    }
    i64::try_from(delta.checked_div(settings.period.as_nanos())?).ok()
}

fn window_at(settings: &OneShotSettings, epoch: i64) -> Option<LegacyUtcWindow> {
    let (start, end) = settings.logical_labels(epoch)?;
    Some(LegacyUtcWindow {
        starts_at: Timestamp::from_nanosecond(start).ok()?,
        ends_at: Timestamp::from_nanosecond(end).ok()?,
    })
}

fn next_window(settings: &OneShotSettings, now: Timestamp) -> Option<(i64, LegacyUtcWindow)> {
    let epoch = grid_floor(
        settings,
        now.as_nanosecond()
            .checked_add(settings.lead_time.as_nanos())?,
    )?;
    let window = window_at(settings, epoch)?;
    (now < window.starts_at).then_some((epoch, window))
}

fn first_future_epoch(settings: &OneShotSettings, now: Timestamp) -> Option<i64> {
    if now < settings.anchor {
        Some(0)
    } else {
        grid_floor(settings, now.as_nanosecond())?.checked_add(1)
    }
}

impl Owner {
    fn legacy_qualification(
        &self,
        settings: &OneShotSettings,
        members: Members,
    ) -> Option<QualifiedInputs> {
        let profile = self.state.offload_profiles().get(&settings.profile_id)?;
        self.legacy_schedule
            .qualified(settings, &profile.content_hash, &members)
            .then(|| QualifiedInputs {
                profile_hash: profile.content_hash.clone(),
                members,
            })
    }

    pub(super) fn validate_legacy_schedule(
        &self,
        settings: &OneShotSettings,
    ) -> Result<(), ConfigureError> {
        let (_, membership) = self
            .scheduled
            .as_ref()
            .ok_or(ConfigureError::Conflict)?
            .contacts();
        if self.legacy_qualification(settings, membership()).is_none() {
            return Err(ConfigureError::Invalid(
                "scheduled mode requires at least 20 complete timing samples with p99 and margin",
            ));
        }
        let now = Timestamp::now();
        let epoch = next_window(settings, now)
            .map(|(epoch, _)| epoch)
            .or_else(|| first_future_epoch(settings, now))
            .ok_or(ConfigureError::Invalid(
                "schedule window outside supported time range",
            ))?;
        if self.last_prepared_epoch.is_some_and(|last| {
            self.legacy_schedule
                .last_epoch
                .is_none_or(|scheduled| last > scheduled)
                && epoch <= last
        }) {
            return Err(ConfigureError::Conflict);
        }
        Ok(())
    }

    pub(super) async fn run_legacy_tick<S, F>(
        &mut self,
        send: &S,
        peers_current: &impl Fn() -> bool,
        clock: &LegacyRouteClock,
    ) where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F,
        F: Future<Output = Option<Vec<u8>>>,
    {
        let Some(snapshot) = self.state.offload_inputs().snapshot().filter(|snapshot| {
            snapshot.settings.schema_version == 1 && snapshot.settings.scheduled
        }) else {
            return;
        };
        let settings = &snapshot.settings;
        let Some((epoch, window)) = next_window(settings, Timestamp::now()) else {
            return;
        };
        if self
            .last_prepared_epoch
            .max(self.legacy_schedule.last_epoch)
            .is_some_and(|last| epoch <= last)
        {
            return;
        }
        let Some((local, membership)) = self
            .scheduled
            .as_ref()
            .map(super::scheduled_service::Scheduled::contacts)
        else {
            return;
        };
        self.legacy_schedule.last_epoch = Some(epoch);
        self.lifecycle.grid = Some((settings.anchor, settings.period));
        let Some(qualification) = self.legacy_qualification(settings, membership()) else {
            self.administration
                .send_modify(|admin| admin.state = "FAILED");
            return;
        };
        match LegacyPreparation::capture(epoch, window, local, membership, Some(qualification)) {
            Ok(work) => {
                let _ = self
                    .prepare_legacy_work(work, snapshot, send, peers_current, clock)
                    .await;
            }
            Err(_) => self
                .administration
                .send_modify(|admin| admin.state = "FAILED"),
        }
    }
}

#[cfg(all(test, offload_one_shot))]
pub(super) mod tests {
    use super::super::{
        Administration, ClockHealth, EventLog, LogicalEpochService, LogicalEpochs, PeerContact,
        ScheduleTransport,
    };
    use super::super::{prepare_service::PrepareError, scheduled_service::Scheduled};
    use super::*;
    use crate::service_profiles::content_hash;
    use crate::{AppState, Config};
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use jiff::SignedDuration;
    use tokio::sync::{Semaphore, mpsc, watch};
    use tower::ServiceExt;

    fn settings() -> OneShotSettings {
        OneShotSettings::decode(include_bytes!(
            "../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap()
    }

    async fn owner() -> Owner {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let raw =
            include_bytes!("../../../../tools/java-oracles/one-shot-service-profiles/profile.json");
        state
            .offload_profiles()
            .replace("profile", 0, &content_hash(raw), raw)
            .unwrap();
        let transport =
            ScheduleTransport::new(|| None, || Arc::new(BTreeMap::new()), |_, _| pending());
        test_owner(
            state,
            ClockHealth::new(SignedDuration::ZERO, SignedDuration::from_secs(1)).unwrap(),
            transport,
        )
    }

    fn test_owner(state: AppState, clock: ClockHealth, transport: ScheduleTransport) -> Owner {
        let (scheduled, _) = Scheduled::attach(transport);
        Owner {
            lifecycle: LogicalEpochs::unclaimed(
                Duration::from_secs(5),
                Duration::from_secs(5),
                Duration::from_secs(5),
            ),
            state: Arc::new(state),
            inbound: mpsc::channel(1).1,
            inbox: mpsc::channel(1).1,
            published: watch::channel(None).0,
            slot: None,
            administration: watch::channel(Administration {
                state: "UNCONFIGURED",
                busy: false,
                automatic_armed: false,
            })
            .0,
            node_id: "edge".into(),
            clock: Arc::new(clock),
            events: Arc::new(EventLog::new(4)),
            metrics: Default::default(),
            last_prepared_epoch: None,
            legacy_replay: None,
            legacy_schedule: LegacySchedule::default(),
            scheduled: Some(scheduled),
        }
    }

    fn record_sample(owner: &mut Owner, snapshot: &Arc<Snapshot>) {
        let profile = owner.state.offload_profiles().get("profile").unwrap();
        owner.legacy_schedule.record(
            Arc::clone(snapshot),
            profile.content_hash.clone(),
            Arc::new(BTreeMap::new()),
            Duration::from_millis(1),
        );
    }

    fn serve_owner<S, F>(mut owner: Owner, send: S) -> LogicalEpochService
    where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F + Send + Sync + 'static,
        F: Future<Output = Option<Vec<u8>>> + Send + 'static,
    {
        let (commands, inbox) = mpsc::channel(1);
        owner.inbox = inbox;
        LogicalEpochService {
            current: owner.published.subscribe(),
            routes: owner.lifecycle.route_view(),
            publication: Arc::downgrade(&owner.lifecycle.routes),
            commands,
            preparation: Arc::new(Semaphore::new(1)),
            administration: owner.administration.subscribe(),
            state: owner.state.clone(),
            clock: Arc::clone(&owner.clock),
            events: Arc::clone(&owner.events),
            metrics: owner.metrics.clone(),
            initiation_inbox: None,
            owner: Some(tokio::spawn(owner.run(send, || true))),
        }
    }

    pub(crate) fn legacy_timing_test_service<S, F>(
        state: AppState,
        clock: ClockHealth,
        transport: ScheduleTransport,
        send: S,
        samples: usize,
    ) -> (LogicalEpochService, impl Fn() -> bool)
    where
        S: Fn(EpochTopic, String, Arc<[u8]>) -> F + Send + Sync + 'static,
        F: Future<Output = Option<Vec<u8>>> + Send + 'static,
    {
        let mut owner = test_owner(state, clock, transport);
        let snapshot = owner.state.offload_inputs().snapshot().unwrap();
        let profile = owner
            .state
            .offload_profiles()
            .get(&snapshot.settings.profile_id)
            .unwrap();
        let (_, members) = owner.scheduled.as_ref().unwrap().contacts();
        let peers = Arc::new(
            members()
                .iter()
                .map(|(node, contact)| (node.clone(), contact.incarnation.clone()))
                .collect(),
        );
        for _ in 0..samples {
            owner.legacy_schedule.record(
                Arc::clone(&snapshot),
                profile.content_hash.clone(),
                Arc::clone(&peers),
                Duration::from_millis(1),
            );
        }
        let service = serve_owner(owner, send);
        let commands = service.commands.clone();
        (service, move || commands.capacity() == 0)
    }

    #[tokio::test]
    async fn failed_first_claim_keeps_the_grid_and_rejects_a_changed_revision() {
        let mut owner = owner().await;
        let now = Timestamp::now();
        // The entire test fits well inside the candidature interval for epoch zero.
        let configured = OneShotSettings {
            scheduled: true,
            anchor: Timestamp::from_nanosecond(now.as_nanosecond() + 60_000_000_000).unwrap(),
            lead_time: SignedDuration::from_secs(120),
            ..settings()
        };
        let published = owner
            .state
            .offload_inputs()
            .replace(0, configured, true, true)
            .unwrap();
        let selected = &published.settings;
        for _ in 0..MIN_SAMPLES {
            record_sample(&mut owner, &published);
        }
        assert!(owner.validate_legacy_schedule(selected).is_ok());
        assert!(owner.lifecycle.grid.is_none());

        // The transport has membership but no local identity, so capture fails after the claim.
        let clock: LegacyRouteClock = Arc::new(|| None);
        owner
            .run_legacy_tick(
                &|_, _, _| async { panic!("no peer traffic expected") },
                &|| true,
                &clock,
            )
            .await;
        assert_eq!(owner.administration.borrow().state, "FAILED");
        assert_eq!(owner.legacy_schedule.last_epoch, Some(0));
        assert_eq!(
            owner.lifecycle.grid,
            Some((selected.anchor, selected.period))
        );
        assert!(owner.last_prepared_epoch.is_none());

        assert!(owner.drain_and_release().await);
        assert!(owner.validate_legacy_schedule(selected).is_ok());
        let changed = OneShotSettings {
            scheduled: true,
            anchor: Timestamp::from_nanosecond(selected.anchor.as_nanosecond() + 1_000_000_000)
                .unwrap(),
            lead_time: selected.lead_time,
            ..settings()
        };
        assert!(owner.validate_legacy_schedule(&changed).is_ok());
        expect_config_conflict(owner, &published, changed).await;
    }

    #[tokio::test]
    async fn moving_the_grid_before_the_first_claim_cannot_bypass_the_manual_fence() {
        let mut owner = owner().await;
        let template = settings();
        let period = template.period.as_nanos();
        let start = Timestamp::now().as_nanosecond() + 60_000_000_000;
        let scheduled = OneShotSettings {
            scheduled: true,
            lead_time: SignedDuration::from_secs(120),
            anchor: Timestamp::from_nanosecond(start - 20 * period).unwrap(),
            ..template
        };
        let published = owner
            .state
            .offload_inputs()
            .replace(0, scheduled, true, true)
            .unwrap();
        for _ in 0..MIN_SAMPLES {
            record_sample(&mut owner, &published);
        }
        let stale = OneShotSettings {
            scheduled: true,
            lead_time: published.settings.lead_time,
            anchor: Timestamp::from_nanosecond(start - 19 * period).unwrap(),
            ..settings()
        };
        assert!(owner.legacy_schedule.last_epoch.is_none());
        assert!(owner.lifecycle.grid.is_none());
        assert!(owner.validate_legacy_schedule(&stale).is_ok());
        owner.last_prepared_epoch = Some(19);
        assert!(owner.validate_legacy_schedule(&published.settings).is_ok());
        expect_config_conflict(owner, &published, stale).await;
    }

    async fn expect_config_conflict(
        owner: Owner,
        published: &Arc<Snapshot>,
        change: OneShotSettings,
    ) {
        let mut service = serve_owner(owner, |_, _, _| pending());
        let app = service
            .administrative_routes_with_active_endpoint(|| Arc::new(BTreeMap::new()), || None);
        let request = Request::put("/v1/admin/offload/one-shot/config")
            .header("Content-Type", "application/json")
            .header("If-Match", published.revision.to_string())
            .body(Body::from(serde_json::to_vec(&change).unwrap()))
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), app.oneshot(request))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), 8192).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"], "ONE_SHOT_CONFLICT");
        assert!(Arc::ptr_eq(
            published,
            &service.state.offload_inputs().snapshot().unwrap()
        ));
        service.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn qualification_excludes_closed_windows_and_respects_the_manual_fence() {
        let mut owner = owner().await;
        let manual = OneShotSettings {
            lead_time: SignedDuration::from_secs(120),
            ..settings()
        };
        let now = Timestamp::now().as_nanosecond();
        let period = manual.period.as_nanos();
        let start = now + manual.lead_time.as_nanos() / 2;
        let anchor = Timestamp::from_nanosecond(start - 19 * period).unwrap();
        let published = owner
            .state
            .offload_inputs()
            .replace(0, OneShotSettings { anchor, ..manual }, true, true)
            .unwrap();
        for _ in 1..MIN_SAMPLES {
            record_sample(&mut owner, &published);
        }
        let mut settings = OneShotSettings {
            scheduled: true,
            anchor,
            lead_time: published.settings.lead_time,
            ..settings()
        };
        assert!(matches!(
            owner.validate_legacy_schedule(&settings),
            Err(ConfigureError::Invalid(message)) if message.contains("20 complete timing samples")
        ));
        let window = window_at(&settings, 19).unwrap();
        let expires_at = window.starts_at;
        let Ok(work) = LegacyPreparation::capture(
            19,
            window,
            Arc::new(|| {
                Some(PeerContact {
                    incarnation: "edge-run".into(),
                    invocation_uri: None,
                })
            }),
            Arc::new(|| Arc::new(BTreeMap::new())),
            None,
        ) else {
            panic!("local identity permits the preparation to start");
        };
        let clock: LegacyRouteClock = Arc::new(move || Some(expires_at));
        let result = owner
            .prepare_legacy_work(
                work,
                Arc::clone(&published),
                &|_, _, _| async { panic!("expired preparation cannot contact peers") },
                &|| true,
                &clock,
            )
            .await;
        assert!(matches!(
            result,
            Err(PrepareError::Failed("INVALID_WINDOW_OR_CLOCK"))
        ));
        let page = owner.events.page(19, 0, 4);
        assert_eq!(page.len(), 1);
        assert_eq!(&*page[0].sample.status, "FAILED");
        assert!(page[0].sample.censored);
        assert!(matches!(
            owner.validate_legacy_schedule(&settings),
            Err(ConfigureError::Invalid(message)) if message.contains("20 complete timing samples")
        ));
        record_sample(&mut owner, &published);
        assert!(owner.validate_legacy_schedule(&settings).is_ok());

        owner.last_prepared_epoch = Some(19);
        for epoch in [18, 19, 20] {
            settings.anchor = Timestamp::from_nanosecond(start - epoch * period).unwrap();
            let result = owner.validate_legacy_schedule(&settings);
            if epoch <= 19 {
                assert!(matches!(result, Err(ConfigureError::Conflict)), "{epoch}");
            } else {
                assert!(result.is_ok(), "{epoch}");
            }
        }
        assert!(Arc::ptr_eq(
            &published,
            &owner.state.offload_inputs().snapshot().unwrap()
        ));
    }

    #[test]
    fn candidate_skips_pre_anchor_and_windows_that_already_started() {
        let mut settings = settings();
        settings.anchor = Timestamp::UNIX_EPOCH;
        settings.period = SignedDuration::from_secs(30);
        settings.lead_time = SignedDuration::from_secs(10);
        for (now, expected) in [
            (-11, None),
            (-10, Some(0)),
            (-1, Some(0)),
            (0, None),
            (19, None),
            (20, Some(1)),
            (29, Some(1)),
            (30, None),
        ] {
            let now = Timestamp::from_second(now).unwrap();
            assert_eq!(
                next_window(&settings, now).map(|(epoch, _)| epoch),
                expected
            );
        }
        assert_eq!(
            first_future_epoch(&settings, Timestamp::UNIX_EPOCH),
            Some(1)
        );
    }

    #[test]
    fn fractional_windows_stay_contiguous_beyond_i64_nanoseconds() {
        let mut settings = settings();
        let anchor = 123_456;
        let period = 300_000_500_000;
        settings.anchor = Timestamp::from_nanosecond(anchor).unwrap();
        settings.period = SignedDuration::from_nanos(period as i64);
        settings.lead_time = SignedDuration::from_secs(20);

        for epoch in [0_i64, 1, 500_000_000] {
            let start = anchor + i128::from(epoch) * period;
            let claim = start - settings.lead_time.as_nanos();
            let (selected, window) =
                next_window(&settings, Timestamp::from_nanosecond(claim).unwrap()).unwrap();
            assert_eq!(selected, epoch);
            assert_eq!(window.starts_at.as_nanosecond(), start);
            assert_eq!(window.ends_at.as_nanosecond(), start + period);
            assert_eq!(
                window_at(&settings, epoch + 1).unwrap().starts_at,
                window.ends_at
            );
            assert!(
                next_window(&settings, Timestamp::from_nanosecond(claim - 1).unwrap()).is_none()
            );
            assert!(next_window(&settings, window.starts_at).is_none());
        }
    }

    #[test]
    fn legacy_windows_reject_unrepresentable_epochs_and_endpoints() {
        let mut settings = settings();
        settings.period = SignedDuration::from_nanos(1);
        settings.anchor = Timestamp::UNIX_EPOCH;
        assert!(grid_floor(&settings, Timestamp::MAX.as_nanosecond()).is_none());

        settings.period = SignedDuration::from_secs(2);
        settings.anchor = Timestamp::from_nanosecond(Timestamp::MAX.as_nanosecond() - 1).unwrap();
        assert!(window_at(&settings, 0).is_none());
    }

    #[test]
    fn qualification_requires_complete_samples_and_strict_margin() {
        let mut settings = settings();
        settings.period = SignedDuration::from_secs(30);
        settings.lead_time = SignedDuration::from_secs(10);
        settings.max_operational_fraction = 0.5;
        let mut samples = VecDeque::from(vec![1_000_000_000; 19]);
        assert!(!timing_qualified(&samples, &settings));
        samples.push_back(4_999_999_999);
        assert!(timing_qualified(&samples, &settings));
        samples[0] = 5_000_000_000;
        assert!(!timing_qualified(&samples, &settings));
        settings.lead_time = SignedDuration::from_secs(11);
        settings.period = SignedDuration::from_secs(40);
        settings.max_operational_fraction = 0.25;
        assert!(!timing_qualified(&samples, &settings));
        samples[0] = 4_999_999_999;
        assert!(timing_qualified(&samples, &settings));
    }

    #[test]
    fn qualification_is_bounded_and_invalidated_by_inputs() {
        let snapshot = Arc::new(Snapshot {
            revision: 1,
            settings: settings(),
        });
        let peers = Arc::new(BTreeMap::new());
        let mut schedule = LegacySchedule::default();
        for _ in 0..2 {
            schedule.record(
                Arc::clone(&snapshot),
                "profile".into(),
                Arc::clone(&peers),
                Duration::from_secs(30),
            );
        }
        for _ in 0..MAX_SAMPLES {
            schedule.record(
                Arc::clone(&snapshot),
                "profile".into(),
                Arc::clone(&peers),
                Duration::from_millis(1),
            );
        }
        let retained = &schedule.sample.as_ref().unwrap().elapsed;
        assert_eq!(retained.len(), MAX_SAMPLES);
        assert!(retained.iter().all(|sample| *sample == 1_000_000));
        let members = Arc::new(BTreeMap::new());
        assert!(schedule.qualified(&snapshot.settings, "profile", &members));
        for changed in [
            OneShotSettings {
                max_solver_states: snapshot.settings.max_solver_states + 1,
                ..settings()
            },
            OneShotSettings {
                max_solver_bytes: snapshot.settings.max_solver_bytes + 1,
                ..settings()
            },
            OneShotSettings {
                preparation_budget: snapshot.settings.preparation_budget
                    + SignedDuration::from_millis(1),
                ..settings()
            },
            OneShotSettings {
                negotiation: crate::offload_settings::EpochSettings {
                    max_rounds: snapshot.settings.negotiation.max_rounds + 1,
                    ..settings().negotiation
                },
                ..settings()
            },
        ] {
            assert!(!schedule.qualified(&changed, "profile", &members));
        }
        assert!(!schedule.qualified(&snapshot.settings, "other profile", &members));
        let changed = Arc::new(BTreeMap::from([(
            "peer".into(),
            super::super::prepare_service::PeerContact {
                incarnation: "other".into(),
                invocation_uri: None,
            },
        )]));
        assert!(!schedule.qualified(&snapshot.settings, "profile", &changed));
        schedule.record(
            Arc::clone(&snapshot),
            "other profile".into(),
            peers,
            Duration::from_millis(1),
        );
        assert!(!schedule.qualified(&snapshot.settings, "other profile", &members));
    }
}
