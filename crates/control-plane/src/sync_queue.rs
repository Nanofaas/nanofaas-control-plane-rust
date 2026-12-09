//! Private sync-queue module: typed runtime settings, admission policy and the
//! owned wait-estimator maintenance task.
//!
//! One mutex publishes the five mutable runtime settings as one coherent
//! snapshot. Depth, throughput window and minimum samples are immutable. The
//! estimator is the accepted D19 component; it is fed only by the engine
//! adapter's submit settlement while the immutable profile is `SYNC_QUEUE`.
//!
//! Maintenance is one owned task with an initial 500 ms delay followed by a
//! fixed 500 ms delay after each completed run. It is started only for the
//! immutable `SYNC_QUEUE` profile, never gated on the mutable `enabled` flag,
//! and holds only a weak reference to this module so no ownership cycle can
//! form. The last owner aborts it on drop; `close` aborts and joins it.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::task::JoinHandle;

use crate::config::{AdmissionProfile, Config};
use crate::sync_wait_estimator::{
    DEFAULT_MAX_FUNCTION_STATES, EpochTime, WaitEstimator, WaitEstimatorError,
};

/// How often the source's single daemon timer calls `WaitEstimator.maintain`.
pub(crate) const ESTIMATOR_MAINTENANCE_PERIOD_MS: u64 = 500;

/// Java `SyncQueueRejectReason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncQueueRejectReason {
    Depth,
    EstWait,
    Timeout,
}

impl SyncQueueRejectReason {
    /// Index into the fixed reason-counter cells: DEPTH, EST_WAIT, TIMEOUT.
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Depth => 0,
            Self::EstWait => 1,
            Self::Timeout => 2,
        }
    }

    /// Lowercase label shared by the `sync_queue_rejected_by_reason_total`
    /// series and the `X-Queue-Reject-Reason` header.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Depth => "depth",
            Self::EstWait => "est_wait",
            Self::Timeout => "timeout",
        }
    }
}

/// One rejected sync admission, carrying the runtime retry hint observed at
/// rejection time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncQueueRejection {
    pub reason: SyncQueueRejectReason,
    pub retry_after_seconds: i32,
}

/// The five mutable runtime settings, read and replaced as one snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SyncQueueRuntimeSettings {
    pub(crate) enabled: bool,
    pub(crate) admission_enabled: bool,
    pub(crate) max_estimated_wait_nanos: i128,
    pub(crate) max_queue_wait_nanos: i128,
    pub(crate) retry_after_seconds: i32,
}

/// Java `Instant` bounds in epoch seconds. `Duration.toNanos` overflow and
/// `Instant.plus` overflow are distinct; this module checks the latter.
const JAVA_INSTANT_MIN_SECONDS: i64 = -31_557_014_167_219_200;
const JAVA_INSTANT_MAX_SECONDS: i64 = 31_556_889_864_403_199;

/// The sync module state owned by `QueueRuntime`.
pub(crate) struct SyncQueueModule {
    /// Immutable admission depth; the throughput window and minimum samples
    /// are consumed once by the estimator constructor.
    max_depth: i32,
    runtime: Mutex<SyncQueueRuntimeSettings>,
    estimator: WaitEstimator,
    profile: AdmissionProfile,
    maintenance: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for SyncQueueModule {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SyncQueueModule")
            .field("max_depth", &self.max_depth)
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

impl SyncQueueModule {
    pub(crate) fn new(
        config: &Config,
        profile: AdmissionProfile,
    ) -> Result<Arc<Self>, WaitEstimatorError> {
        let sync = config.sync_queue;
        let estimator = WaitEstimator::with_max_states(
            sync.throughput_window_nanos,
            sync.per_function_min_samples,
            DEFAULT_MAX_FUNCTION_STATES,
        )?;
        let module = Arc::new(Self {
            max_depth: sync.max_depth,
            runtime: Mutex::new(SyncQueueRuntimeSettings {
                enabled: sync.enabled,
                admission_enabled: sync.admission_enabled,
                max_estimated_wait_nanos: sync.max_estimated_wait_nanos,
                max_queue_wait_nanos: sync.max_queue_wait_nanos,
                retry_after_seconds: sync.retry_after_seconds,
            }),
            estimator,
            profile,
            maintenance: tokio::sync::Mutex::new(None),
        });
        // The immutable SYNC_QUEUE profile is the only one in which the
        // estimator has a production writer or reader. Do not gate this on the
        // mutable enabled flag: disabled initial-direct invocations can still
        // retry through the gateway, and admitted work drains while disabled.
        if profile == AdmissionProfile::SyncQueue {
            let weak = Arc::downgrade(&module);
            let handle = tokio::spawn(async move {
                // Java schedules the first maintenance 500 ms after start, then
                // a fixed delay after each completed run. A plain sleep loop
                // matches that observable cadence without an interval's
                // immediate first tick or missed-tick catch-up.
                loop {
                    tokio::time::sleep(Duration::from_millis(ESTIMATOR_MAINTENANCE_PERIOD_MS))
                        .await;
                    let Some(module) = weak.upgrade() else {
                        break;
                    };
                    module.estimator.maintain(epoch_now());
                }
            });
            // The task is spawned after construction; the constructor cannot
            // await the tokio mutex here, so install with a try_lock-free path.
            let mut slot = module
                .maintenance
                .try_lock()
                .expect("maintenance slot is uncontended during construction");
            *slot = Some(handle);
        }
        Ok(module)
    }

    /// One coherent snapshot of the five mutable settings.
    pub(crate) fn runtime_snapshot(&self) -> SyncQueueRuntimeSettings {
        *self
            .runtime
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(feature = "runtime-config")]
    pub(crate) fn replace_runtime_settings(&self, settings: SyncQueueRuntimeSettings) {
        *self
            .runtime
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = settings;
    }

    /// Whether the mutable flag currently routes fresh sync admissions through
    /// this gateway. The immutable profile is a separate gate.
    pub(crate) fn enabled(&self) -> bool {
        self.profile == AdmissionProfile::SyncQueue && self.runtime_snapshot().enabled
    }

    pub(crate) fn retry_after_seconds(&self) -> i32 {
        self.runtime_snapshot().retry_after_seconds
    }

    /// Java `SyncQueueAdmissionController.evaluate`: depth first, then the
    /// estimated wait with sub-second precision and strict greater-than. A
    /// zero maximum rejects whenever the filter is enabled.
    pub(crate) fn evaluate(
        &self,
        function: &str,
        depth: usize,
        now: EpochTime,
    ) -> Result<f64, SyncQueueRejectReason> {
        if depth >= self.max_depth as usize {
            return Err(SyncQueueRejectReason::Depth);
        }
        let depth = i32::try_from(depth).unwrap_or(i32::MAX);
        let estimate = self.estimator.estimate_wait_seconds(function, depth, now);
        let runtime = self.runtime_snapshot();
        if runtime.admission_enabled {
            let max_wait = nanos_seconds_f64(runtime.max_estimated_wait_nanos);
            if runtime.max_estimated_wait_nanos == 0 || estimate > max_wait {
                return Err(SyncQueueRejectReason::EstWait);
            }
        }
        Ok(estimate)
    }

    /// The engine adapter's submit-settlement sample.
    pub(crate) fn record_dispatched(&self, function: &str, now: EpochTime) {
        self.estimator.record_dispatch(function, now);
    }

    pub(crate) fn remove_function_state(&self, function: &str) {
        self.estimator.remove_function_state(function);
    }

    /// Cancellation-safe close of the owned maintenance task. The handle stays
    /// in the slot until the await completes, so a cancelled close can retry.
    pub(crate) async fn close(&self) -> Result<(), String> {
        let mut slot = self.maintenance.lock().await;
        let Some(handle) = slot.as_mut() else {
            return Ok(());
        };
        handle.abort();
        let result = (&mut *handle).await;
        *slot = None;
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }
}

impl Drop for SyncQueueModule {
    fn drop(&mut self) {
        // Exclusive access on drop needs no lock. A completed close has
        // already removed the handle; otherwise cancel the owned task now.
        if let Some(handle) = self.maintenance.get_mut().take() {
            handle.abort();
        }
    }
}

/// The normalized epoch instant Java's `Clock.systemUTC()` would observe.
pub(crate) fn epoch_now() -> EpochTime {
    let nanos = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i128,
        Err(error) => -(error.duration().as_nanos() as i128),
    };
    EpochTime::from_epoch_nanos(nanos)
}

/// Java `Duration.getSeconds() + getNano() / 1e9`, preserving the normalized
/// signed seconds-plus-nanoseconds representation.
pub(crate) fn nanos_seconds_f64(nanos: i128) -> f64 {
    let seconds = nanos.div_euclid(1_000_000_000);
    let subsecond = nanos.rem_euclid(1_000_000_000);
    seconds as f64 + subsecond as f64 / 1_000_000_000.0
}

/// Fresh `now.plus(sync-queue.max-queue-wait)` with the Java `Instant` range
/// checked explicitly. `None` is a generic arithmetic failure, never a sync
/// rejection and never a silent clamp.
pub(crate) fn queue_deadline(now: Instant, wait_nanos: i128) -> Option<Instant> {
    let epoch_now_nanos = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i128,
        Err(error) => -(error.duration().as_nanos() as i128),
    };
    let deadline_nanos = epoch_now_nanos.checked_add(wait_nanos)?;
    let minimum = i128::from(JAVA_INSTANT_MIN_SECONDS) * 1_000_000_000;
    let maximum = i128::from(JAVA_INSTANT_MAX_SECONDS) * 1_000_000_000 + 999_999_999;
    if deadline_nanos < minimum || deadline_nanos > maximum {
        return None;
    }

    if wait_nanos >= 0 {
        let duration = std_duration(wait_nanos)?;
        now.checked_add(duration)
    } else {
        // The monotonic clock may not reach a far-past instant even though the
        // Java epoch representation is valid. Any deadline at or before `now`
        // expires immediately; `now` preserves that observable behavior.
        let magnitude = wait_nanos.checked_neg()?;
        match std_duration(magnitude).and_then(|duration| now.checked_sub(duration)) {
            Some(deadline) => Some(deadline),
            None => Some(now),
        }
    }
}

fn std_duration(nanos: i128) -> Option<Duration> {
    let nanos = u128::try_from(nanos).ok()?;
    let seconds = u64::try_from(nanos / 1_000_000_000).ok()?;
    let subsecond = (nanos % 1_000_000_000) as u32;
    Some(Duration::new(seconds, subsecond))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SyncQueueConfig;

    fn make_module(
        admission_enabled: bool,
        max_estimated_wait_nanos: i128,
        max_depth: i32,
    ) -> Arc<SyncQueueModule> {
        let config = Config {
            sync_queue: SyncQueueConfig {
                enabled: true,
                admission_enabled,
                max_depth,
                max_estimated_wait_nanos,
                max_queue_wait_nanos: 2_000_000_000,
                retry_after_seconds: 2,
                throughput_window_nanos: 30_000_000_000,
                per_function_min_samples: 1,
            },
            ..Config::default()
        };
        // FunctionQueue avoids starting the owned maintenance task outside a
        // Tokio runtime; admission evaluation is profile-independent.
        SyncQueueModule::new(&config, AdmissionProfile::FunctionQueue).expect("valid module")
    }

    #[test]
    fn depth_is_checked_before_the_estimate_and_survives_admission_disabled() {
        let module = make_module(false, 0, 1);
        assert_eq!(
            module.evaluate("fn", 1, EpochTime::new(0, 0)),
            Err(SyncQueueRejectReason::Depth)
        );
        assert_eq!(
            module.evaluate("fn", 0, EpochTime::new(0, 0)),
            Ok(0.0),
            "admission-disabled skips the estimate filter"
        );
    }

    #[test]
    fn zero_max_wait_rejects_when_filtering_is_enabled() {
        let module = make_module(true, 0, 200);
        assert_eq!(
            module.evaluate("fn", 0, EpochTime::new(0, 0)),
            Err(SyncQueueRejectReason::EstWait)
        );
        let disabled = make_module(false, 0, 200);
        assert_eq!(disabled.evaluate("fn", 0, EpochTime::new(0, 0)), Ok(0.0));
    }

    #[test]
    fn fractional_max_wait_is_strictly_greater_than_and_equality_is_admitted() {
        let module = make_module(true, 30_000_000_000, 200);
        module.record_dispatched("fn", EpochTime::new(0, 0));
        // One sample in a 30 s window: estimate = 1 / (1/30) = 30 s.
        assert_eq!(module.evaluate("fn", 1, EpochTime::new(0, 0)), Ok(30.0));
        let below = make_module(true, 29_999_999_999, 200);
        below.record_dispatched("fn", EpochTime::new(0, 0));
        assert_eq!(
            below.evaluate("fn", 1, EpochTime::new(0, 0)),
            Err(SyncQueueRejectReason::EstWait)
        );
    }

    #[test]
    fn signed_durations_normalize_to_seconds_plus_nanos() {
        // Java `Duration.getSeconds() + getNano() / 1e9`: normalized signed
        // seconds plus a non-negative sub-second part.
        let expected_negative_one_ns = -1.0 + 999_999_999.0 / 1_000_000_000.0;
        assert_eq!(nanos_seconds_f64(-1), expected_negative_one_ns);
        assert_eq!(nanos_seconds_f64(0), 0.0);
        assert_eq!(nanos_seconds_f64(2_500_000_000), 2.5);
    }

    #[test]
    fn queue_deadline_checks_the_java_instant_range_without_clamping() {
        let now = Instant::now();
        assert_eq!(
            queue_deadline(now, i128::from(JAVA_INSTANT_MAX_SECONDS) * 1_000_000_000),
            None,
            "now plus a duration beyond Instant.MAX is a generic failure"
        );
        // A far-past deadline is representable by Java; the monotonic fallback
        // preserves the observable "already expired" behavior.
        let past = queue_deadline(now, i128::from(JAVA_INSTANT_MIN_SECONDS) * 1_000_000_000)
            .expect("the Java epoch range accepts the far-past deadline");
        assert!(past <= now);
        let deadline = queue_deadline(now, 400_000_000).expect("representable deadline");
        assert!(deadline > now);
    }
}

#[cfg(test)]
#[path = "../tests/support/sync_maintenance_root_review.rs"]
mod sync_maintenance_root_review;
