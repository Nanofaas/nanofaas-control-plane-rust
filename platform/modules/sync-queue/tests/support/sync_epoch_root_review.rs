//! Independent replay of ten original Java epoch/phase observations.
use crate::sync_wait_estimator::{EpochTime, WaitEstimator};

#[test]
fn actual_java_epoch_and_clamp_oracle_ten_rows() {
    let edge = (i64::MAX / 2) / 1_000_000_000;
    let cases = [
        (
            "epoch-phase-kept",
            30_000_000_000i128,
            (0, 0),
            (30, 100_000_000),
        ),
        (
            "epoch-phase-expired",
            30_000_000_000,
            (0, 900_000_000),
            (31, 0),
        ),
        (
            "negative-phase-kept",
            30_000_000_000,
            (-31, 0),
            (-1, 100_000_000),
        ),
        (
            "negative-phase-expired",
            30_000_000_000,
            (-31, 900_000_000),
            (0, 0),
        ),
        ("positive-clamp-fraction", 0, (edge, 0), (edge, 1)),
        ("positive-before-clamp", 0, (edge - 1, 0), (edge - 1, 1)),
        (
            "negative-clamp-fraction",
            0,
            (-edge, 0),
            (-edge, 999_999_999),
        ),
        ("negative-after-clamp", 0, (-edge + 1, 0), (-edge + 1, 1)),
        ("negative-to-clamp-boundary", 0, (-edge - 1, 0), (-edge, 0)),
        (
            "positive-through-clamp-boundary",
            0,
            (edge, 0),
            (edge + 1, 0),
        ),
    ];
    let expected: Vec<_> =
        include_str!("../../../../../tools/java-oracles/sync-epoch-clock/results.tsv")
            .lines()
            .map(|line| line.split_once('\t').unwrap())
            .collect();
    assert_eq!(cases.len(), expected.len());
    for ((label, window, record, estimate), (expected_label, expected_value)) in
        cases.into_iter().zip(expected)
    {
        assert_eq!(label, expected_label);
        let estimator = WaitEstimator::with_max_states(window, 1, 1).unwrap();
        estimator.record_dispatch("work", EpochTime::new(record.0, record.1));
        let actual =
            estimator.estimate_wait_seconds("work", 1, EpochTime::new(estimate.0, estimate.1));
        let expected = if expected_value == "Infinity" {
            f64::INFINITY
        } else {
            expected_value.parse::<f64>().unwrap()
        };
        assert_eq!(actual, expected, "{label}");
    }
}

#[test]
fn concurrent_dispatch_and_maintenance_preserve_counts_and_state_cap() {
    use std::sync::{Arc, Barrier};
    let estimator = Arc::new(WaitEstimator::with_max_states(30_000_000_000, 1, 2).unwrap());
    let start = Arc::new(Barrier::new(5));
    std::thread::scope(|scope| {
        let mut jobs = Vec::new();
        for name in ["a", "b", "c", "d"] {
            let estimator = Arc::clone(&estimator);
            let start = Arc::clone(&start);
            jobs.push(scope.spawn(move || {
                start.wait();
                for _ in 0..5_000 {
                    estimator.record_dispatch(name, EpochTime::new(0, 0));
                }
            }));
        }
        let maintainer = scope.spawn(|| {
            start.wait();
            for _ in 0..1_000 {
                estimator.maintain(EpochTime::new(0, 0));
                assert!(estimator.estimate_wait_seconds("a", 1, EpochTime::new(0, 0)) > 0.0);
            }
        });
        for job in jobs {
            job.join().unwrap();
        }
        maintainer.join().unwrap();
    });
    let snapshot = estimator.retention_snapshot();
    assert_eq!(snapshot.function_states, 2);
    assert_eq!(snapshot.global_samples, 20_000);
    assert_eq!(snapshot.per_function_samples, 10_000);
}

#[test]
fn dispatch_racing_idle_reclamation_counts_the_new_sample_once() {
    use std::sync::Barrier;

    let estimator = WaitEstimator::with_max_states(1_000_000_000, 1, 1).unwrap();
    estimator.record_dispatch("fn", EpochTime::new(0, 0));
    let step = Barrier::new(3);
    let snapshots = std::thread::scope(|scope| {
        scope.spawn(|| {
            for round in 1..=128 {
                step.wait();
                estimator.maintain(EpochTime::new(3 * round, 0));
                step.wait();
            }
        });
        scope.spawn(|| {
            for round in 1..=128 {
                step.wait();
                estimator.record_dispatch("fn", EpochTime::new(3 * round, 0));
                step.wait();
            }
        });
        (0..128)
            .map(|_| {
                step.wait();
                step.wait();
                estimator.retention_snapshot()
            })
            .collect::<Vec<_>>()
    });
    for (round, snapshot) in snapshots.iter().enumerate() {
        assert_eq!(snapshot.function_states, 1, "round {round}");
        assert_eq!(snapshot.per_function_samples, 1, "round {round}");
        assert_eq!(snapshot.global_samples, 1, "round {round}");
    }
}
