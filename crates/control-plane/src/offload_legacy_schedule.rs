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

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::SignedDuration;

    fn settings() -> OneShotSettings {
        OneShotSettings::decode(include_bytes!(
            "../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap()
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
