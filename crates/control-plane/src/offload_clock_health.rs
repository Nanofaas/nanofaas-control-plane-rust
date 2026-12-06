//! External UTC clock measurements used by the one-shot administrative API.

use std::sync::Mutex;

use jiff::{SignedDuration, Timestamp};
use serde::Deserialize;

use crate::offload_settings::{duration_nanos, instant};

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ClockSample {
    #[serde(deserialize_with = "duration_nanos")]
    offset: i128,
    #[serde(deserialize_with = "instant")]
    measured_at: Timestamp,
}

pub(crate) struct ClockHealth {
    threshold_nanos: i128,
    max_age_nanos: i128,
    latest: Mutex<Option<ClockSample>>,
}

impl ClockHealth {
    pub(crate) fn new(threshold: SignedDuration, max_age: SignedDuration) -> Option<Self> {
        let threshold_nanos = threshold.as_nanos();
        let max_age_nanos = max_age.as_nanos();
        (threshold_nanos >= 0 && max_age_nanos > 0).then(|| Self {
            threshold_nanos,
            max_age_nanos,
            latest: Mutex::new(None),
        })
    }

    /// Validate against the same sample we replace, including concurrent writers.
    pub(crate) fn record(
        &self,
        sample: ClockSample,
        now: impl FnOnce() -> Timestamp,
    ) -> Option<bool> {
        let mut latest = self
            .latest
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let now = now();
        if sample.measured_at > now
            || latest.is_some_and(|last| sample.measured_at < last.measured_at)
        {
            return None;
        }
        *latest = Some(sample);
        Some(self.sample_is_healthy(sample, now))
    }

    pub(crate) fn healthy(&self, now: impl FnOnce() -> Timestamp) -> bool {
        self.observed_healthy(now).is_some()
    }

    pub(super) fn healthy_utc(&self) -> Option<Timestamp> {
        self.observed_healthy(Timestamp::now)
    }

    fn observed_healthy(&self, now: impl FnOnce() -> Timestamp) -> Option<Timestamp> {
        let latest = *self
            .latest
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let sample = latest?;
        let now = now();
        self.sample_is_healthy(sample, now).then_some(now)
    }

    fn sample_is_healthy(&self, sample: ClockSample, now: Timestamp) -> bool {
        let age_nanos = now.as_nanosecond() - sample.measured_at.as_nanosecond();
        (-self.threshold_nanos..=self.threshold_nanos).contains(&sample.offset)
            && (0..=self.max_age_nanos).contains(&age_nanos)
    }
}

#[test]
fn clock_bounds_and_sample_order_match_java() {
    const MILLISECOND: i128 = 1_000_000;
    let monitor = ClockHealth::new(
        SignedDuration::from_millis(100),
        SignedDuration::from_secs(300),
    )
    .unwrap();
    let start = Timestamp::UNIX_EPOCH;
    let now = |age| move || Timestamp::from_nanosecond(age).unwrap();
    let sample = |offset, measured_at| ClockSample {
        offset,
        measured_at,
    };
    assert!(!monitor.healthy(|| start));
    assert_eq!(
        monitor.record(sample(100 * MILLISECOND, start), now(0)),
        Some(true)
    );
    assert_eq!(
        monitor.record(sample(-100 * MILLISECOND, start), now(0)),
        Some(true)
    );
    assert_eq!(
        monitor.record(sample(100 * MILLISECOND + 1, start), now(0)),
        Some(false)
    );
    assert_eq!(
        monitor.record(sample(-100 * MILLISECOND - 1, start), now(0)),
        Some(false)
    );
    assert_eq!(monitor.record(sample(0, start), now(0)), Some(true));
    assert_eq!(monitor.record(sample(0, now(1)()), now(0)), None);
    assert_eq!(monitor.record(sample(0, now(-1)()), now(0)), None);
    assert!(!monitor.healthy(now(-1)));
    let limit = 300_000 * MILLISECOND;
    assert!(monitor.healthy(now(limit)));
    assert_eq!(
        monitor.record(sample(0, start), now(limit + 1)),
        Some(false)
    );
    assert!(!monitor.healthy(now(limit + 1)));
    assert_eq!(
        monitor.record(
            sample(i128::from(i64::MAX) * 1_000_000_000, now(1)()),
            now(1)
        ),
        Some(false)
    );
}

#[test]
fn clock_concurrent_reports_keep_the_newest_measurement() {
    let monitor = ClockHealth::new(SignedDuration::ZERO, SignedDuration::from_secs(300)).unwrap();
    let now = Timestamp::from_nanosecond(1).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            monitor.record(
                ClockSample {
                    offset: 1,
                    measured_at: Timestamp::UNIX_EPOCH,
                },
                || now,
            )
        });
        scope.spawn(|| {
            monitor.record(
                ClockSample {
                    offset: 0,
                    measured_at: now,
                },
                || now,
            )
        });
    });
    assert!(monitor.healthy(|| now));
}
