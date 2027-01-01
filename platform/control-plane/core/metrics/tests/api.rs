use super::*;

const EARLIER: TimerReading = TimerReading {
    generation: 1,
    count: 10,
    total_ms: 100.0,
    at_ms: 1000,
};

fn later(count: u64, total_ms: f64) -> TimerReading {
    TimerReading {
        count,
        total_ms,
        at_ms: 3000,
        ..EARLIER
    }
}

#[test]
fn a_counter_that_went_down_says_nothing() {
    assert_eq!(increase(3.0, 8.0), Some(5.0));
    assert_eq!(increase(3.0, 3.0), Some(0.0));
    assert_eq!(increase(3.0, 2.0), None);
    assert_eq!(increase(f64::NAN, 2.0), None);
    assert_eq!(increase(2.0, f64::NAN), None);
}

#[test]
fn two_readings_say_what_happened_in_between() {
    let now = later(16, 220.0);
    assert_eq!(now.per_second_since(Some(&EARLIER)), Some(3.0));
    assert_eq!(now.mean_ms_since(Some(&EARLIER)), Some(20.0));
}

#[test]
fn nothing_happened_is_a_rate_of_zero_without_a_mean() {
    let now = later(10, 100.0);
    assert_eq!(now.per_second_since(Some(&EARLIER)), Some(0.0));
    assert_eq!(now.mean_ms_since(Some(&EARLIER)), None);
}

#[test]
fn what_cannot_be_compared_is_unknown() {
    let now = later(16, 220.0);
    let replaced = TimerReading {
        generation: 2,
        ..now
    };
    let restarted = later(9, 90.0);
    let same_moment = TimerReading {
        at_ms: EARLIER.at_ms,
        ..now
    };
    let clock_went_back = TimerReading { at_ms: 500, ..now };
    for (reading, earlier) in [
        (now, None),
        (replaced, Some(&EARLIER)),
        (restarted, Some(&EARLIER)),
        (same_moment, Some(&EARLIER)),
        (clock_went_back, Some(&EARLIER)),
    ] {
        assert_eq!(reading.per_second_since(earlier), None, "{reading:?}");
        assert_eq!(reading.mean_ms_since(earlier), None, "{reading:?}");
    }
}

#[test]
fn adjacent_large_counts_keep_their_delta_and_detect_a_reset() {
    let before = TimerReading {
        count: u64::MAX - 1,
        ..EARLIER
    };
    let now = later(u64::MAX, 110.0);
    assert_eq!(now.per_second_since(Some(&before)), Some(0.5));
    assert_eq!(now.mean_ms_since(Some(&before)), Some(10.0));
    let reset = later(u64::MAX - 2, 110.0);
    assert_eq!(reset.per_second_since(Some(&before)), None);
}

#[test]
fn rate_uses_the_full_elapsed_interval_across_the_epoch() {
    let before = TimerReading {
        at_ms: i64::MIN,
        ..EARLIER
    };
    let now = TimerReading {
        at_ms: i64::MAX,
        ..later(11, 110.0)
    };
    assert_eq!(
        now.per_second_since(Some(&before)),
        Some(1000.0 / u64::MAX as f64)
    );
}
