//! Retry timing policy, ported from `RetryBackoff`.
//!
//! The base delay is the initial delay doubled once per failed attempt until it
//! reaches the maximum. The actual delay is equal jitter in the upper half of
//! that base: `[base/2, base)`. An upstream `Retry-After` can only lengthen the
//! local delay. Durations and due times are monotonic; a wire HTTP date is
//! translated once, when the response is received.
//!
//! Production uses `rand::random::<f64>()`; the deterministic tests inject the
//! sample so the policy can be checked without a controllable RNG.

use std::time::{Duration, Instant};

/// An upstream retry hint translated to the control plane's monotonic clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryHint {
    /// The upstream asked not to retry before this monotonic instant.
    At(Instant),
    /// The hint cannot be represented (delta-seconds or date overflow): no
    /// retry can start before any plausible execution lifetime.
    Never,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryBackoffError {
    /// Initial or maximum delay was zero, or maximum < initial.
    InvalidDurations,
    /// `failed_attempt` was not positive.
    InvalidAttempt,
    /// The injected random sample was outside `[0, 1)`.
    InvalidSample,
}

/// Capped exponential retry delay with equal jitter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryBackoff {
    initial: Duration,
    maximum: Duration,
}

impl RetryBackoff {
    pub fn new(initial: Duration, maximum: Duration) -> Result<Self, RetryBackoffError> {
        if initial.is_zero() || maximum.is_zero() || maximum < initial {
            return Err(RetryBackoffError::InvalidDurations);
        }
        Ok(Self { initial, maximum })
    }

    pub fn initial(&self) -> Duration {
        self.initial
    }

    pub fn maximum(&self) -> Duration {
        self.maximum
    }

    /// The next attempt's local eligibility from `observed_at`, combined with an
    /// upstream hint. `None` means the delay overflowed the monotonic clock:
    /// effectively never, so no retry can start before expiry.
    pub fn not_before(
        &self,
        failed_attempt: i32,
        observed_at: Instant,
        upstream_hint: Option<RetryHint>,
        sample: f64,
    ) -> Result<Option<Instant>, RetryBackoffError> {
        if failed_attempt < 1 {
            return Err(RetryBackoffError::InvalidAttempt);
        }
        if !(0.0..1.0).contains(&sample) {
            return Err(RetryBackoffError::InvalidSample);
        }

        let base = self.base(failed_attempt);
        // Java `Duration.dividedBy(2)` divides the whole duration (including
        // fractional seconds) via BigDecimal. Rust's standard `Duration / 2`
        // preserves that fraction, e.g. 1 s / 2 = 500 ms and
        // (1 s + 3 ns) / 2 = 500_000_001 ns.
        let lower = base / 2;
        let width = base - lower;
        let seconds = width.as_secs() as f64 * sample;
        let whole = seconds as u64;
        let nanos_f =
            (seconds - whole as f64) * 1_000_000_000.0 + f64::from(width.subsec_nanos()) * sample;
        let nanos = nanos_f as u64;
        let mut extra = Duration::from_secs(whole).saturating_add(Duration::from_nanos(nanos));
        if extra > width {
            extra = width;
        }
        let mut delay = lower.saturating_add(extra);
        if delay.is_zero() {
            delay = Duration::from_nanos(1);
        }

        let Some(local) = observed_at.checked_add(delay) else {
            return Ok(None);
        };
        Ok(match upstream_hint {
            Some(RetryHint::Never) => None,
            Some(RetryHint::At(hint)) if hint > local => Some(hint),
            _ => Some(local),
        })
    }

    /// Production entry point. The caller guarantees a positive failed attempt;
    /// the random sample is always in `[0, 1)`.
    pub fn not_before_random(
        &self,
        failed_attempt: i32,
        observed_at: Instant,
        upstream_hint: Option<RetryHint>,
    ) -> Option<Instant> {
        self.not_before(
            failed_attempt,
            observed_at,
            upstream_hint,
            rand::random::<f64>(),
        )
        .expect("a positive attempt and a [0,1) sample")
    }

    fn base(&self, failed_attempt: i32) -> Duration {
        let mut base = self.initial;
        let mut attempt = 1;
        while attempt < failed_attempt && base < self.maximum {
            base = if base > self.maximum / 2 {
                self.maximum
            } else {
                base.checked_mul(2).unwrap_or(self.maximum)
            };
            attempt += 1;
        }
        base
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doubles_then_caps_without_shortening_an_upstream_hint() {
        let now = Instant::now();
        let backoff =
            RetryBackoff::new(Duration::from_millis(100), Duration::from_secs(2)).unwrap();

        assert_eq!(
            backoff.not_before(1, now, None, 0.0).unwrap(),
            Some(now + Duration::from_millis(50))
        );
        assert_eq!(
            backoff.not_before(2, now, None, 0.0).unwrap(),
            Some(now + Duration::from_millis(100))
        );
        assert_eq!(
            backoff.not_before(3, now, None, 0.0).unwrap(),
            Some(now + Duration::from_millis(200))
        );
        assert_eq!(
            backoff.not_before(i32::MAX, now, None, 0.0).unwrap(),
            Some(now + Duration::from_secs(1))
        );
        assert_eq!(
            backoff
                .not_before(
                    1,
                    now,
                    Some(RetryHint::At(now + Duration::from_secs(30))),
                    0.0
                )
                .unwrap(),
            Some(now + Duration::from_secs(30))
        );
        assert_eq!(
            backoff
                .not_before(
                    1,
                    now,
                    Some(RetryHint::At(now - Duration::from_secs(30))),
                    0.0
                )
                .unwrap(),
            Some(now + Duration::from_millis(50)),
            "a past hint cannot shorten the local backoff"
        );
    }

    #[test]
    fn rejects_invalid_durations_attempt_and_sample() {
        assert_eq!(
            RetryBackoff::new(Duration::ZERO, Duration::from_secs(2)),
            Err(RetryBackoffError::InvalidDurations)
        );
        assert_eq!(
            RetryBackoff::new(Duration::from_secs(2), Duration::from_secs(1)),
            Err(RetryBackoffError::InvalidDurations)
        );
        let backoff = RetryBackoff::new(Duration::from_secs(1), Duration::from_secs(2)).unwrap();
        assert_eq!(
            backoff.not_before(0, Instant::now(), None, 0.0),
            Err(RetryBackoffError::InvalidAttempt)
        );
        assert_eq!(
            backoff.not_before(1, Instant::now(), None, 1.0),
            Err(RetryBackoffError::InvalidSample)
        );
        assert_eq!(
            backoff.not_before(1, Instant::now(), None, -0.1),
            Err(RetryBackoffError::InvalidSample)
        );
    }

    #[test]
    fn tiny_delay_is_at_least_one_nanosecond() {
        let now = Instant::now();
        let tiny = RetryBackoff::new(Duration::from_nanos(1), Duration::from_nanos(1)).unwrap();
        assert_eq!(
            tiny.not_before(1, now, None, 0.0).unwrap(),
            Some(now + Duration::from_nanos(1))
        );
    }

    #[test]
    fn jitter_stays_in_the_upper_half_and_below_the_base() {
        let now = Instant::now();
        let backoff =
            RetryBackoff::new(Duration::from_millis(100), Duration::from_secs(2)).unwrap();
        let lower = backoff.not_before(1, now, None, 0.0).unwrap().unwrap();
        let near_upper = backoff
            .not_before(1, now, None, f64::from_bits(1.0f64.to_bits() - 1))
            .unwrap()
            .unwrap();
        assert_eq!(lower, now + Duration::from_millis(50));
        assert!(near_upper >= now + Duration::from_millis(50));
        assert!(near_upper < now + Duration::from_millis(100));
    }

    #[test]
    fn huge_duration_overflow_means_never() {
        let now = Instant::now();
        let large = RetryBackoff::new(Duration::from_secs(u64::MAX), Duration::from_secs(u64::MAX))
            .unwrap();
        assert_eq!(
            large.not_before(1, now, None, f64::from_bits(1.0f64.to_bits() - 1)),
            Ok(None),
            "an unrepresentable due time is effectively never"
        );
        assert_eq!(
            large.not_before(1, now, Some(RetryHint::Never), 0.0),
            Ok(None)
        );
    }
}
