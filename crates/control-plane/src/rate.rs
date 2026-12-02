//! GLOBAL fixed epoch-second rate limiter (M2 Task 5b3c1).
//!
//! This mirrors the pinned Java `RateLimiter`: one limiter for the whole
//! process, not one per function; a fixed epoch-second window, not a token
//! bucket or a sliding window. The limit is a signed Java `int`; zero and
//! negative values are valid configuration and refuse every invocation without
//! failing startup.
//!
//! The source keeps the window second and the admission count in one packed
//! `AtomicLong` so a rollover and the fresh window's count are a single CAS
//! transition. A mutex-protected pair is the native equivalent here: no caller
//! can observe a window advanced while the count still belongs to the previous
//! window, and no 33/31-bit packing or new dependency is needed.
//!
//! The limit and the clock are supplied to [`RateLimiter::allow_at`], so a
//! production decision reads each exactly once and deterministic tests can
//! drive boundaries, rollbacks and contention without sleeping across real
//! second boundaries.

use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy)]
struct Window {
    epoch_second: i64,
    count: i64,
}

/// Process-global fixed-window limiter.
#[derive(Debug)]
pub(crate) struct RateLimiter {
    window: Mutex<Window>,
}

impl RateLimiter {
    /// Builds a limiter whose current window is `epoch_second` with a count of
    /// zero, matching the Java constructor's initial packed state.
    pub(crate) fn new(epoch_second: i64) -> Self {
        Self {
            window: Mutex::new(Window {
                epoch_second,
                count: 0,
            }),
        }
    }

    /// Builds a limiter for the current wall-clock epoch second.
    pub(crate) fn now() -> Self {
        Self::new(current_epoch_second())
    }

    /// Admits one request at `now` under `max_per_second`.
    ///
    /// A clock value past the stored window starts a fresh window and seeds its
    /// count at one in the same transition; the request is admitted only when
    /// that first count fits the limit. A nonpositive limit therefore refuses
    /// the fresh window's request but still leaves the count at one, exactly as
    /// the source does, so raising the limit later within that window does not
    /// resurrect the refused admission. A rollback (`now <= window`) is not a
    /// rollover: the current count and limit decide. A same-window refusal does
    /// not touch the count.
    pub(crate) fn allow_at(&self, now: i64, max_per_second: i32) -> bool {
        let max = i64::from(max_per_second);
        let mut window = self
            .window
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if now > window.epoch_second {
            window.epoch_second = now;
            window.count = 1;
            return 1 <= max;
        }
        if window.count >= max {
            return false;
        }
        // `count < max <= i32::MAX`, so the increment stays within `i64` and
        // never overflows.
        window.count += 1;
        true
    }

    /// Production admission. Reads the epoch-second clock once, then delegates
    /// to the deterministic decision path.
    pub(crate) fn allow(&self, max_per_second: i32) -> bool {
        self.allow_at(current_epoch_second(), max_per_second)
    }
}

/// Wall-clock epoch seconds, matching Java `Instant.now().getEpochSecond()`.
/// The conversion is bounded: a clock beyond the signed second range saturates
/// rather than wrapping, and pre-epoch values stay negative.
fn current_epoch_second() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(elapsed) => i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX),
        Err(error) => {
            let elapsed = error.duration();
            let seconds = i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX);
            if elapsed.subsec_nanos() == 0 {
                -seconds
            } else {
                // A time strictly before the epoch floors to the next lower
                // (more negative) second, as `Instant::getEpochSecond` does.
                seconds.saturating_add(1).saturating_neg()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn fixed_window_admits_the_limit_then_refuses_until_the_next_second() {
        let limiter = RateLimiter::new(1_000);
        for _ in 0..5 {
            assert!(limiter.allow_at(1_000, 5));
        }
        assert!(!limiter.allow_at(1_000, 5));

        assert!(limiter.allow_at(1_001, 5));
        for _ in 0..4 {
            assert!(limiter.allow_at(1_001, 5));
        }
        assert!(!limiter.allow_at(1_001, 5));
    }

    #[test]
    fn clock_rollback_does_not_reset_the_window() {
        let limiter = RateLimiter::new(100);
        for _ in 0..3 {
            assert!(limiter.allow_at(100, 3));
        }
        assert!(!limiter.allow_at(100, 3));

        // A retrograde clock is not a rollover: the saturated count refuses.
        assert!(!limiter.allow_at(99, 3));
        // Raising the limit within the rolled-back window frees one slot.
        assert!(limiter.allow_at(99, 4));
        assert!(!limiter.allow_at(99, 4));
    }

    #[test]
    fn fresh_window_seeds_count_one_even_for_nonpositive_limits() {
        // Start in the previous second so the first call is a real rollover
        // (`now > window`), not the constructor's initial count-zero window.
        let limiter = RateLimiter::new(199);
        assert!(!limiter.allow_at(200, 0));
        // The refusal already stored the fresh window's count of one, so a
        // limit of one still refuses; a limit of two admits exactly one more.
        assert!(!limiter.allow_at(200, 1));
        assert!(limiter.allow_at(200, 2));
        assert!(!limiter.allow_at(200, 2));

        let negative = RateLimiter::new(299);
        assert!(!negative.allow_at(300, -1));
        assert!(!negative.allow_at(300, 1));
        assert!(negative.allow_at(300, 2));
        assert!(!negative.allow_at(300, 2));
    }

    #[test]
    fn same_window_refusal_leaves_the_count_unchanged() {
        let limiter = RateLimiter::new(400);
        for _ in 0..5 {
            assert!(limiter.allow_at(400, 5));
        }
        assert!(!limiter.allow_at(400, 5));

        // Raising the limit admits exactly the newly freed slot, proving the
        // refused call did not increment the stored count.
        assert!(limiter.allow_at(400, 6));
        assert!(!limiter.allow_at(400, 6));
    }

    #[test]
    fn concurrent_calls_never_over_admit_within_one_window() {
        let limiter = Arc::new(RateLimiter::new(500));
        let admitted = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..16 {
            let limiter = Arc::clone(&limiter);
            let admitted = Arc::clone(&admitted);
            handles.push(std::thread::spawn(move || {
                for _ in 0..500 {
                    if limiter.allow_at(500, 100) {
                        admitted.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
        for handle in handles {
            handle.join().expect("rate-limit worker must not panic");
        }
        assert_eq!(admitted.load(Ordering::Relaxed), 100);
    }

    #[test]
    fn adjacent_windows_each_admit_their_own_limit() {
        let limiter = RateLimiter::new(5_000);
        for _ in 0..3 {
            assert!(limiter.allow_at(5_000, 3));
        }
        assert!(!limiter.allow_at(5_000, 3));

        // Fixed-window semantics: the adjacent second gets a fresh quota even
        // though the requests may be back-to-back in wall-clock time.
        for _ in 0..3 {
            assert!(limiter.allow_at(5_001, 3));
        }
        assert!(!limiter.allow_at(5_001, 3));
    }
}
