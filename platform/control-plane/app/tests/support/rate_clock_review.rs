//! Independent comparison with the executed pinned Java RateLimiter probe.
use crate::rate::RateLimiter;
use std::fmt::Write;
use std::sync::Arc;

#[test]
fn actual_java_clock_and_contention_probe_matches() {
    let limiter = Arc::new(RateLimiter::new(100));
    let mut actual = String::new();
    for (label, now, max) in [
        ("initial-1", 100, 3),
        ("initial-2", 100, 3),
        ("initial-3", 100, 3),
        ("initial-4", 100, 3),
        ("rollback", 99, 3),
        ("rollback-raised-limit", 99, 4),
        ("rollback-full", 99, 4),
        ("fresh-zero", 101, 0),
        ("raised-one-after-fresh-zero", 101, 1),
        ("raised-two-after-fresh-zero", 101, 2),
        ("fresh-negative", 102, -1),
        ("raised-one-after-fresh-negative", 102, 1),
        ("fresh-positive", 103, 1),
        ("fresh-positive-full", 103, 1),
    ] {
        writeln!(actual, "{label}\t{}", limiter.allow_at(now, max)).unwrap();
    }
    for epoch in [5000, 5001] {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let limiter = Arc::clone(&limiter);
                std::thread::spawn(move || (0..100).filter(|_| limiter.allow_at(epoch, 10)).count())
            })
            .collect();
        let admitted: usize = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .sum();
        writeln!(actual, "contended-{epoch}\t{admitted}").unwrap();
    }
    assert_eq!(
        actual,
        include_str!("../../../../../tools/java-oracles/rate-limiter-results.tsv")
    );
}

#[test]
fn constructor_window_and_later_rollover_have_distinct_zero_limit_behavior() {
    let limiter = RateLimiter::new(100);
    assert!(!limiter.allow_at(100, 0));
    assert!(
        limiter.allow_at(100, 1),
        "constructor starts count0; same-window rejection does not consume quota"
    );
    assert!(!limiter.allow_at(101, 0));
    assert!(
        !limiter.allow_at(101, 1),
        "rollover seeds count1 even when it rejects"
    );
}

#[test]
fn lowering_and_raising_the_limit_preserves_the_count_across_rollover() {
    let limiter = RateLimiter::new(4_000);
    for _ in 0..5 {
        assert!(limiter.allow_at(4_000, 5));
    }
    assert!(!limiter.allow_at(4_000, 5));
    assert!(!limiter.allow_at(4_000, 2));

    assert!(limiter.allow_at(4_001, 2));
    assert!(limiter.allow_at(4_001, 2));
    assert!(!limiter.allow_at(4_001, 2));

    assert!(limiter.allow_at(4_001, 4));
    assert!(limiter.allow_at(4_001, 4));
    assert!(!limiter.allow_at(4_001, 4));
}
