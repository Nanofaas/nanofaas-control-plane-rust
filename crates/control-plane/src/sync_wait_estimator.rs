//! Private bounded sync wait estimator foundation (Task 5, D19 approved).
//!
//! Compiled for the sync-queue feature and for unit tests. The sync module owns
//! maintenance; the queue dispatch adapter records samples at submit settlement.
//! This component has no independent task or public API.
//!
//! # Source semantics
//!
//! The source is the pinned Java `WaitEstimator`. The native representation
//! keeps the original epoch-second clamping (before nano addition), floor/ceil
//! negative bucket math, global monotonic maximum, 30-bucket window, 31 fixed
//! slots, per-function lower-sample threshold with global upper-window fallback,
//! bounded state table, on-demand idle eviction and count saturation.
//!
//! Approved D19 replaces Java's lossy 32-bit bucket tag with the full bucket
//! identity. The normal 22 + 12 oracle rows are unchanged; only the reproduced
//! issue #294 wrap cases deliberately differ from the Java defect.
//!
//! One `Mutex` protects all estimator state. There is no CAS retirement
//! protocol, event history or nested lock.

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;

/// Java `WaitEstimator.BUCKETS`.
const BUCKETS: i64 = 30;
/// Java `WaitEstimator.SLOTS`: `BUCKETS + 1`.
const SLOTS: usize = 31;
/// Java `WaitEstimator.DEFAULT_MAX_FUNCTION_STATES`.
pub(crate) const DEFAULT_MAX_FUNCTION_STATES: usize = 8_192;
/// Java `WaitEstimator.MAX_NANOS`: instants are clamped to `Long.MAX_VALUE / 2`.
pub(crate) const MAX_NANOS: i64 = i64::MAX / 2;
/// Java `MAX_NANOS / 1_000_000_000L`, the epoch-second clamp boundary.
pub(crate) const MAX_SECONDS: i64 = MAX_NANOS / 1_000_000_000;

/// The only constructor failure the original constructor has: a nonpositive
/// configurable state cap. The original estimator does not validate
/// `perFunctionMinSamples`; that belongs to future configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitEstimatorError {
    NonPositiveStateCap,
}

impl fmt::Display for WaitEstimatorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("maxFunctionStates must be positive")
    }
}

impl std::error::Error for WaitEstimatorError {}

/// Minimal explicit epoch timestamp: seconds plus nanos, matching the input
/// Java's `advance(Instant)` observes. It permits deterministic oracle
/// timestamps and a future `SystemTime` adapter without shifting bucket origins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EpochTime {
    pub(crate) seconds: i64,
    pub(crate) nanos: u32,
}

impl EpochTime {
    pub(crate) fn new(seconds: i64, nanos: u32) -> Self {
        debug_assert!(nanos < 1_000_000_000, "Instant nanos are normalized");
        Self { seconds, nanos }
    }

    /// Builds the normalized seconds/nanos pair from a signed total. This is a
    /// convenience for tests and a future `SystemTime` adapter; it does not
    /// shift the estimator's epoch origin.
    pub(crate) fn from_epoch_nanos(nanos: i128) -> Self {
        let seconds = nanos.div_euclid(1_000_000_000);
        let subsecond = nanos.rem_euclid(1_000_000_000) as u32;
        Self::new(
            i64::try_from(seconds).expect("epoch nanoseconds are within Instant seconds range"),
            subsecond,
        )
    }
}

/// Diagnostic counts matching Java's `RetentionSnapshot`, saturated to `i32`.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct RetentionSnapshot {
    pub(crate) function_states: i32,
    pub(crate) global_samples: i32,
    pub(crate) per_function_samples: i32,
}

/// Exact in-memory sizes of the fixed structures. HashMap buckets, String names
/// and allocator overhead are intentionally separate; no RSS claim is made.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LayoutReport {
    pub(crate) slot_bytes: usize,
    pub(crate) ring_bytes: usize,
    pub(crate) state_bytes: usize,
}

#[derive(Debug, Clone, Copy, Default)]
struct Slot {
    /// Full bucket identity (D19). `count == 0` marks an empty slot.
    bucket: i64,
    count: u32,
}

/// Fixed 31-slot ring. D19 keeps the full bucket number instead of Java's
/// low-32-bit tag, so wrapped buckets cannot alias old samples.
#[derive(Debug, Clone, Default)]
struct Ring {
    slots: [Slot; SLOTS],
}

impl Ring {
    fn add(&mut self, bucket: i64) {
        let index = bucket.rem_euclid(SLOTS as i64) as usize;
        let slot = &mut self.slots[index];
        if slot.count == 0 {
            slot.bucket = bucket;
            slot.count = 1;
        } else if slot.bucket == bucket {
            slot.count = slot.count.saturating_add(1);
        } else if slot.bucket < bucket {
            // This slot aliases a bucket 31 positions older; it has left every
            // possible window, so the new bucket replaces it.
            slot.bucket = bucket;
            slot.count = 1;
        }
        // Otherwise the slot already holds a newer bucket and this add is for
        // an older bucket outside the window; ignore it.
    }

    /// Dispatches counted in buckets `from..=current`; at most `SLOTS` slots.
    fn count(&self, current: i64, from: i64) -> u64 {
        let start = from.max(current - BUCKETS);
        let mut sum = 0u64;
        let mut bucket = start;
        while bucket <= current {
            sum += u64::from(self.count_of(bucket));
            bucket += 1;
        }
        sum
    }

    fn straddling(&self, window: &Window) -> u64 {
        if window.first_overlapping < window.first_inside {
            u64::from(self.count_of(window.first_overlapping))
        } else {
            0
        }
    }

    fn count_of(&self, bucket: i64) -> u32 {
        let index = bucket.rem_euclid(SLOTS as i64) as usize;
        let slot = &self.slots[index];
        if slot.count != 0 && slot.bucket == bucket {
            slot.count
        } else {
            0
        }
    }
}

/// Bucket numbers bounding the window ending at one clamped instant.
#[derive(Debug, Clone, Copy)]
struct Window {
    current: i64,
    first_inside: i64,
    first_overlapping: i64,
}

impl Window {
    fn new(now_nanos: i64, window_nanos: i64, bucket_nanos: i64) -> Self {
        let cutoff = now_nanos - window_nanos;
        Self {
            current: floor_div(now_nanos, bucket_nanos),
            first_inside: ceil_div(cutoff, bucket_nanos),
            first_overlapping: floor_div(cutoff, bucket_nanos),
        }
    }
}

/// All estimator state, protected by the estimator's one mutex.
#[derive(Debug)]
struct EstimatorState {
    global: Ring,
    per_function: HashMap<String, Ring>,
    latest_nanos: i64,
}

impl EstimatorState {
    fn new() -> Self {
        Self {
            global: Ring::default(),
            per_function: HashMap::new(),
            latest_nanos: i64::MIN,
        }
    }

    /// Java `advance`: clamp by epoch SECOND before adding nanos, then keep the
    /// global monotonic maximum. A backwards reading cannot recover a sample.
    fn advance(&mut self, now: EpochTime) -> i64 {
        let nanos = if now.seconds >= MAX_SECONDS {
            MAX_NANOS
        } else if now.seconds <= -MAX_SECONDS {
            -MAX_NANOS
        } else {
            now.seconds * 1_000_000_000 + i64::from(now.nanos)
        };
        if nanos > self.latest_nanos {
            self.latest_nanos = nanos;
        }
        self.latest_nanos
    }

    fn new_state(
        &mut self,
        function: &str,
        window: &Window,
        max_states: usize,
    ) -> Option<&mut Ring> {
        if self.per_function.len() >= max_states && !self.evict_idle(window, max_states) {
            return None;
        }
        self.per_function
            .insert(function.to_string(), Ring::default());
        self.per_function.get_mut(function)
    }

    /// Only when the table is full: stop at the first idle state, as Java's
    /// `evictIdleState` does. Returns whether room now exists.
    fn evict_idle(&mut self, window: &Window, max_states: usize) -> bool {
        let victim = self
            .per_function
            .iter()
            .find(|(_, ring)| ring.count(window.current, window.first_overlapping) == 0)
            .map(|(name, _)| name.clone());
        if let Some(name) = victim {
            self.per_function.remove(&name);
        }
        self.per_function.len() < max_states
    }

    fn has_room_for_state(&mut self, window: &Window, max_states: usize) -> bool {
        self.per_function.len() < max_states || self.evict_idle(window, max_states)
    }
}

fn floor_div(left: i64, right: i64) -> i64 {
    left.div_euclid(right)
}

fn ceil_div(left: i64, right: i64) -> i64 {
    left.div_euclid(right) + i64::from(left.rem_euclid(right) != 0)
}

#[cfg(test)]
fn saturate_i32(value: u64) -> i32 {
    value.min(i32::MAX as u64) as i32
}

/// Bounded wait estimator. One mutex owns the global ring, the bounded
/// per-function map and the monotonic timestamp.
pub(crate) struct WaitEstimator {
    window_nanos: i64,
    bucket_nanos: i64,
    divisor_seconds: f64,
    per_function_min_samples: i32,
    max_function_states: usize,
    state: Mutex<EstimatorState>,
}

impl WaitEstimator {
    #[cfg(test)]
    pub(crate) fn new(
        window_nanos: i128,
        per_function_min_samples: i32,
    ) -> Result<Self, WaitEstimatorError> {
        Self::with_max_states(
            window_nanos,
            per_function_min_samples,
            DEFAULT_MAX_FUNCTION_STATES,
        )
    }

    /// `window_nanos` is the exact signed total from
    /// `boot_duration::ParsedDuration::Nanos`; no second duration parser exists
    /// here. The original constructor's only validation is the positive state
    /// cap.
    pub(crate) fn with_max_states(
        window_nanos: i128,
        per_function_min_samples: i32,
        max_function_states: usize,
    ) -> Result<Self, WaitEstimatorError> {
        if max_function_states == 0 {
            return Err(WaitEstimatorError::NonPositiveStateCap);
        }

        // Java keeps the original Duration seconds floor for the throughput
        // divisor, including negative and overflowing windows.
        let source_seconds = window_nanos.div_euclid(1_000_000_000);
        let source_seconds = i64::try_from(source_seconds)
            .expect("window nanoseconds come from the bounded Boot duration parser");

        // Java `Duration.toNanos()` overflow (either sign) selects MAX_NANOS,
        // then the representable value is clamped to [0, MAX_NANOS].
        let window_nanos = match i64::try_from(window_nanos) {
            Ok(value) => value,
            Err(_) => MAX_NANOS,
        }
        .clamp(0, MAX_NANOS);

        let bucket_nanos = ceil_div(window_nanos, BUCKETS).max(1);
        let divisor_seconds = (source_seconds as f64).max(1.0);

        Ok(Self {
            window_nanos,
            bucket_nanos,
            divisor_seconds,
            per_function_min_samples,
            max_function_states,
            state: Mutex::new(EstimatorState::new()),
        })
    }

    /// Java `recordDispatch`: advance time, add to the global ring, then add to
    /// the function ring, lazily creating a bounded state. A full table of live
    /// states counts globally only.
    pub(crate) fn record_dispatch(&self, function: &str, now: EpochTime) {
        let mut state = self.lock_state();
        let now_nanos = state.advance(now);
        let bucket = floor_div(now_nanos, self.bucket_nanos);
        state.global.add(bucket);

        if let Some(ring) = state.per_function.get_mut(function) {
            ring.add(bucket);
            return;
        }

        let window = Window::new(now_nanos, self.window_nanos, self.bucket_nanos);
        if let Some(ring) = state.new_state(function, &window, self.max_function_states) {
            ring.add(bucket);
        }
    }

    /// Java `estimateWaitSeconds`: depth <= 0 is zero; the function lower-window
    /// count must reach the threshold, otherwise the global upper-window count
    /// is used. A full table of live states refuses an unknown name.
    pub(crate) fn estimate_wait_seconds(&self, function: &str, depth: i32, now: EpochTime) -> f64 {
        let mut state = self.lock_state();
        let now_nanos = state.advance(now);
        if depth <= 0 {
            return 0.0;
        }

        let window = Window::new(now_nanos, self.window_nanos, self.bucket_nanos);
        let has_function_state = state.per_function.contains_key(function);
        if !has_function_state && !state.has_room_for_state(&window, self.max_function_states) {
            return f64::INFINITY;
        }

        if let Some(ring) = state.per_function.get(function) {
            let lower = ring.count(window.current, window.first_inside);
            if lower as i64 >= i64::from(self.per_function_min_samples) {
                let upper = lower + ring.straddling(&window);
                if upper > 0 {
                    return f64::from(depth) / (upper as f64 / self.divisor_seconds);
                }
            }
        }

        let upper = state.global.count(window.current, window.first_inside)
            + state.global.straddling(&window);
        if upper == 0 {
            f64::INFINITY
        } else {
            f64::from(depth) / (upper as f64 / self.divisor_seconds)
        }
    }

    /// Java `removeFunctionState`: removes the per-function ring only; global
    /// historical samples remain.
    pub(crate) fn remove_function_state(&self, function: &str) {
        self.lock_state().per_function.remove(function);
    }

    /// Java `maintain`: advances time and drops per-function rings with no
    /// sample left in the overlapping window. The global ring is untouched.
    pub(crate) fn maintain(&self, now: EpochTime) {
        let mut state = self.lock_state();
        let now_nanos = state.advance(now);
        let window = Window::new(now_nanos, self.window_nanos, self.bucket_nanos);
        state
            .per_function
            .retain(|_, ring| ring.count(window.current, window.first_overlapping) != 0);
    }

    /// Diagnostic counts matching Java `retentionSnapshot`, saturated to i32.
    #[cfg(test)]
    pub(crate) fn retention_snapshot(&self) -> RetentionSnapshot {
        let state = self.lock_state();
        let function_states = saturate_i32(state.per_function.len() as u64);
        if state.latest_nanos == i64::MIN {
            return RetentionSnapshot {
                function_states,
                global_samples: 0,
                per_function_samples: 0,
            };
        }

        let window = Window::new(state.latest_nanos, self.window_nanos, self.bucket_nanos);
        let global_samples = state.global.count(window.current, window.first_overlapping);
        let per_function_samples: u64 = state
            .per_function
            .values()
            .map(|ring| ring.count(window.current, window.first_overlapping))
            .sum();
        RetentionSnapshot {
            function_states,
            global_samples: saturate_i32(global_samples),
            per_function_samples: saturate_i32(per_function_samples),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, EstimatorState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
pub(crate) fn layout_report() -> LayoutReport {
    LayoutReport {
        slot_bytes: std::mem::size_of::<Slot>(),
        ring_bytes: std::mem::size_of::<Ring>(),
        state_bytes: std::mem::size_of::<EstimatorState>(),
    }
}

#[cfg(test)]
mod internal_tests {
    use super::*;

    #[test]
    fn ring_uses_full_bucket_identity() {
        let mut ring = Ring::default();
        ring.add(0);
        ring.add(31);
        assert_eq!(ring.count_of(0), 0);
        assert_eq!(ring.count_of(31), 1);

        ring.add(0);
        assert_eq!(
            ring.count_of(0),
            0,
            "an older same-slot bucket must not replace the newer identity"
        );
        assert_eq!(ring.count_of(31), 1);
    }

    #[test]
    fn slot_counts_saturate_at_u32_max() {
        let mut ring = Ring::default();
        ring.add(5);
        let index = 5i64.rem_euclid(SLOTS as i64) as usize;
        ring.slots[index].count = u32::MAX;
        ring.add(5);
        assert_eq!(ring.count_of(5), u32::MAX);
    }

    #[test]
    fn retention_snapshot_saturates_to_i32_max() {
        let estimator = WaitEstimator::with_max_states(30_000_000_000, 1, 1).expect("positive cap");
        estimator.record_dispatch("a", EpochTime::new(0, 0));

        {
            let mut state = estimator.lock_state();
            let index = 0usize;
            state.global.slots[index] = Slot {
                bucket: 0,
                count: u32::MAX,
            };
            if let Some(ring) = state.per_function.get_mut("a") {
                ring.slots[index] = Slot {
                    bucket: 0,
                    count: u32::MAX,
                };
            }
        }

        let snapshot = estimator.retention_snapshot();
        assert_eq!(snapshot.function_states, 1);
        assert_eq!(snapshot.global_samples, i32::MAX);
        assert_eq!(snapshot.per_function_samples, i32::MAX);
    }
}
