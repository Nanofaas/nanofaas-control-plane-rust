//! Independent equal-jitter arithmetic regression.
//! Java Duration.dividedBy divides the complete duration, including fractional
//! seconds; it does not divide its seconds and nanos fields independently.
use nanofaas_control_plane::retry::RetryBackoff;
use std::time::{Duration, Instant};

#[test]
fn odd_seconds_keep_their_fraction_when_halved_for_jitter() {
    let now = Instant::now();
    for (base, expected) in [
        (Duration::from_secs(1), Duration::from_millis(500)),
        (Duration::from_secs(3), Duration::from_millis(1500)),
        (Duration::new(1, 3), Duration::new(0, 500_000_001)),
    ] {
        let backoff = RetryBackoff::new(base, base).unwrap();
        assert_eq!(
            backoff.not_before(1, now, None, 0.0).unwrap(),
            Some(now + expected),
            "lower jitter bound must be half the whole duration {base:?}"
        );
    }
}

#[test]
fn capped_one_second_base_still_has_a_half_second_minimum_delay() {
    let now = Instant::now();
    let backoff = RetryBackoff::new(Duration::from_millis(600), Duration::from_secs(1)).unwrap();
    assert_eq!(
        backoff.not_before(2, now, None, 0.0).unwrap(),
        Some(now + Duration::from_millis(500))
    );
}
