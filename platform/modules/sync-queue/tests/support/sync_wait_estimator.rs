//! Component tests for the private bounded sync wait estimator.
//!
//! These tests are compiled only under `#[cfg(test)]` until the gateway
//! assignment wires the estimator into production. They cross-read the recorded
//! Java observations rather than restating handwritten examples.

use crate::boot_duration::{ParsedDuration, parse as parse_boot_duration};
use crate::sync_wait_estimator::{
    EpochTime, MAX_SECONDS, WaitEstimator, WaitEstimatorError, layout_report,
};

const WAIT_ESTIMATOR_ORACLE: &str =
    include_str!("../../../../../tools/java-oracles/sync-wait-estimator/results.tsv");
const WINDOW_EDGES_ORACLE: &str =
    include_str!("../../../../../tools/java-oracles/sync-window-edges/results.tsv");

fn nanos(source: &str) -> i128 {
    match parse_boot_duration(source).expect("valid Boot duration") {
        ParsedDuration::Nanos(value) => value,
        ParsedDuration::Absent => panic!("duration must not be absent"),
    }
}

fn at(nanos: i128) -> EpochTime {
    EpochTime::from_epoch_nanos(nanos)
}

fn make_estimator(window: &str, min_samples: i32, max_states: usize) -> WaitEstimator {
    WaitEstimator::with_max_states(nanos(window), min_samples, max_states)
        .expect("positive state cap")
}

#[derive(Debug, Clone, PartialEq)]
enum OracleValue {
    Estimate(f64),
    Snapshot(i32, i32, i32),
    Error(&'static str),
}

fn parse_expected(value: &str) -> OracleValue {
    if value == "Infinity" {
        return OracleValue::Estimate(f64::INFINITY);
    }
    if value == "IllegalArgumentException" {
        return OracleValue::Error("IllegalArgumentException");
    }
    if let Some((states, global, per_function)) = parse_snapshot(value) {
        return OracleValue::Snapshot(states, global, per_function);
    }
    OracleValue::Estimate(value.parse().expect("recorded finite estimate"))
}

fn parse_snapshot(value: &str) -> Option<(i32, i32, i32)> {
    let mut parts = value.split(',');
    let first = parts.next()?.parse().ok()?;
    let second = parts.next()?.parse().ok()?;
    let third = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((first, second, third))
}

fn assert_estimate(label: &str, actual: f64, expected: f64) {
    if expected.is_infinite() {
        assert!(
            actual.is_infinite() && actual.is_sign_positive(),
            "{label}: expected +Infinity, got {actual:?}"
        );
    } else {
        assert_eq!(
            actual.to_bits(),
            expected.to_bits(),
            "{label}: expected {expected:?}, got {actual:?}"
        );
    }
}

fn assert_rows(actual: &[(String, OracleValue)], expected: &[(String, OracleValue)]) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "recorded oracle row count changed"
    );
    for ((actual_label, actual_value), (expected_label, expected_value)) in
        actual.iter().zip(expected.iter())
    {
        assert_eq!(actual_label, expected_label);
        match (actual_value, expected_value) {
            (OracleValue::Estimate(actual), OracleValue::Estimate(expected)) => {
                assert_estimate(actual_label, *actual, *expected);
            }
            (
                OracleValue::Snapshot(actual_states, actual_global, actual_per_function),
                OracleValue::Snapshot(expected_states, expected_global, expected_per_function),
            ) => {
                assert_eq!(
                    (actual_states, actual_global, actual_per_function),
                    (expected_states, expected_global, expected_per_function),
                    "{actual_label}: retention snapshot mismatch"
                );
            }
            (OracleValue::Error(actual), OracleValue::Error(expected)) => {
                assert_eq!(
                    actual, expected,
                    "{actual_label}: constructor error mismatch"
                );
            }
            _ => panic!("{actual_label}: oracle value kind mismatch"),
        }
    }
}

fn push_estimate(output: &mut Vec<(String, OracleValue)>, label: &str, value: f64) {
    output.push((label.to_string(), OracleValue::Estimate(value)));
}

fn push_snapshot(output: &mut Vec<(String, OracleValue)>, label: &str, estimator: &WaitEstimator) {
    let snapshot = estimator.retention_snapshot();
    output.push((
        label.to_string(),
        OracleValue::Snapshot(
            snapshot.function_states,
            snapshot.global_samples,
            snapshot.per_function_samples,
        ),
    ));
}

/// Mirrors `WaitEstimatorRootProbe.main` exactly, including the order of
/// records, estimates, removals and maintenance calls.
fn run_wait_estimator_probe() -> Vec<(String, OracleValue)> {
    let mut output = Vec::new();
    let estimator = make_estimator("30s", 2, 2);

    push_estimate(
        &mut output,
        "empty-positive-depth",
        estimator.estimate_wait_seconds("a", 1, at(0)),
    );
    push_estimate(
        &mut output,
        "empty-zero-depth",
        estimator.estimate_wait_seconds("a", 0, at(0)),
    );
    push_estimate(
        &mut output,
        "negative-depth",
        estimator.estimate_wait_seconds("a", -1, at(0)),
    );

    estimator.record_dispatch("a", at(0));
    estimator.record_dispatch("b", at(0));
    push_estimate(
        &mut output,
        "below-threshold-global",
        estimator.estimate_wait_seconds("a", 2, at(0)),
    );

    estimator.record_dispatch("a", at(0));
    push_estimate(
        &mut output,
        "threshold-function",
        estimator.estimate_wait_seconds("a", 2, at(0)),
    );
    push_estimate(
        &mut output,
        "full-table-unknown",
        estimator.estimate_wait_seconds("c", 1, at(0)),
    );
    push_snapshot(&mut output, "three-dispatches", &estimator);

    estimator.remove_function_state("b");
    push_estimate(
        &mut output,
        "removed-function-global",
        estimator.estimate_wait_seconds("b", 3, at(0)),
    );
    push_snapshot(&mut output, "remove-keeps-global", &estimator);

    push_estimate(
        &mut output,
        "exact-window-boundary",
        estimator.estimate_wait_seconds("a", 2, at(30_000_000_000)),
    );
    push_estimate(
        &mut output,
        "straddling-window",
        estimator.estimate_wait_seconds("a", 2, at(30_500_000_000)),
    );
    push_estimate(
        &mut output,
        "after-overlap",
        estimator.estimate_wait_seconds("a", 2, at(31_000_000_000)),
    );
    push_estimate(
        &mut output,
        "clock-backwards-stays-expired",
        estimator.estimate_wait_seconds("a", 2, at(0)),
    );

    estimator.maintain(at(31_000_000_000));
    push_snapshot(&mut output, "maintain-idle", &estimator);

    let small = make_estimator("100ms", 1, 1);
    small.record_dispatch("a", at(0));
    push_estimate(
        &mut output,
        "subsecond-divisor-at-least-one",
        small.estimate_wait_seconds("a", 1, at(0)),
    );
    push_estimate(
        &mut output,
        "subsecond-straddling",
        small.estimate_wait_seconds("a", 1, at(100_000_001)),
    );
    push_estimate(
        &mut output,
        "subsecond-after-overlap",
        small.estimate_wait_seconds("a", 1, at(103_333_355)),
    );
    small.record_dispatch("b", at(110_000_000));
    push_snapshot(&mut output, "full-table-evicts-idle", &small);
    push_estimate(
        &mut output,
        "new-function-after-eviction",
        small.estimate_wait_seconds("b", 1, at(110_000_000)),
    );

    let zero = make_estimator("0", 0, 1);
    zero.record_dispatch("z", at(0));
    push_estimate(
        &mut output,
        "zero-window-current",
        zero.estimate_wait_seconds("z", 1, at(0)),
    );
    push_estimate(
        &mut output,
        "zero-window-next-nanosecond",
        zero.estimate_wait_seconds("z", 1, at(1)),
    );

    let constructor_error = WaitEstimator::with_max_states(nanos("1s"), 1, 0).is_err();
    output.push((
        "nonpositive-state-cap".to_string(),
        OracleValue::Error(if constructor_error {
            "IllegalArgumentException"
        } else {
            "no-error"
        }),
    ));

    output
}

#[test]
fn recorded_wait_estimator_oracle_22_rows() {
    let expected: Vec<(String, OracleValue)> = WAIT_ESTIMATOR_ORACLE
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let (label, value) = line.split_once('\t').expect("label and value");
            (label.to_string(), parse_expected(value))
        })
        .collect();
    assert_eq!(expected.len(), 22);
    assert_rows(&run_wait_estimator_probe(), &expected);
}

fn edge_window(name: &str) -> i128 {
    match name {
        "negative-one-nanosecond" => nanos("-1ns"),
        "negative-long-nanos-min" => nanos("-9223372036854775808ns"),
        "negative-to-nanos-overflow" => nanos("-9223372036854775808s"),
        "positive-to-nanos-overflow" => nanos("9223372036854775807s"),
        other => panic!("unexpected window-edge label {other}"),
    }
}

#[test]
fn recorded_window_edges_oracle_12_rows() {
    let rows: Vec<(String, i64, String)> = WINDOW_EDGES_ORACLE
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let mut parts = line.split('\t');
            let name = parts.next().expect("name").to_string();
            let offset = parts.next().expect("offset").parse().expect("offset");
            let value = parts.next().expect("value").to_string();
            (name, offset, value)
        })
        .collect();
    assert_eq!(rows.len(), 12);

    for (name, offset, expected) in rows {
        let estimator =
            WaitEstimator::with_max_states(edge_window(&name), 1, 1).expect("positive state cap");
        estimator.record_dispatch("work", at(0));
        let actual = estimator.estimate_wait_seconds("work", 1, at(i128::from(offset)));
        let expected = match expected.as_str() {
            "Infinity" => f64::INFINITY,
            value => value.parse().expect("recorded finite estimate"),
        };
        assert_estimate(&format!("{name}/{offset}"), actual, expected);
    }
}

#[test]
fn d19_wrap_diagnostic_uses_intended_native_results() {
    // The Java diagnostic records 1.0 then Infinity. Approved D19 deliberately
    // diverges: expired samples stay expired and fresh samples are counted.
    let estimator = make_estimator("30ns", 2, 1);
    estimator.record_dispatch("work", at(0));
    assert_eq!(
        estimator.estimate_wait_seconds("work", 1, at(0)),
        1.0,
        "initial sample"
    );
    estimator.maintain(at(31));
    assert!(
        estimator
            .estimate_wait_seconds("work", 1, at(31))
            .is_infinite(),
        "expired sample must remain expired"
    );

    let alias = 31i64 * (1i64 << 32);
    assert!(
        estimator
            .estimate_wait_seconds("work", 1, at(i128::from(alias)))
            .is_infinite(),
        "D19: truncated Java bucket identity would revive the expired sample"
    );

    let skipped = make_estimator("30ns", 2, 1);
    skipped.record_dispatch("work", at(0));
    skipped.maintain(at(31));
    let later = (((1i64 << 31) + 30) / 31) * 31;
    skipped.record_dispatch("work", at(i128::from(later)));
    assert_eq!(
        skipped.estimate_wait_seconds("work", 1, at(i128::from(later))),
        1.0,
        "D19: a fresh sample must not be rejected as older after half-tag wrap"
    );
}

#[test]
fn negative_epoch_uses_source_floor_and_ceil_bucket_math() {
    let estimator = make_estimator("1ns", 1, 1);
    estimator.record_dispatch("work", EpochTime::new(-1, 999_999_999)); // -1 ns
    assert_eq!(
        estimator.estimate_wait_seconds("work", 1, EpochTime::new(-1, 999_999_999)),
        1.0
    );
    assert_eq!(
        estimator.estimate_wait_seconds("work", 1, at(0)),
        1.0,
        "the -1 ns sample is still inside the 1 ns window at epoch 0"
    );
    assert!(
        estimator
            .estimate_wait_seconds("work", 1, at(1))
            .is_infinite(),
        "the sample is outside the window one nanosecond later"
    );

    let second = make_estimator("1s", 1, 1);
    second.record_dispatch("work", at(-1_000_000_000));
    assert_eq!(
        second.estimate_wait_seconds("work", 1, at(0)),
        1.0,
        "negative epoch bucket uses floor/ceil window math"
    );
    assert!(
        second
            .estimate_wait_seconds("work", 1, at(1_000_000_000))
            .is_infinite()
    );
}

#[test]
fn epoch_second_clamping_precedes_nano_addition_positive() {
    let estimator = make_estimator("500ms", 1, 1);
    // Java clamps seconds >= MAX_SECONDS to MAX_NANOS before adding nanos.
    estimator.record_dispatch("work", EpochTime::new(MAX_SECONDS, 999_999_999));
    assert_eq!(
        estimator.estimate_wait_seconds("work", 1, EpochTime::new(MAX_SECONDS - 1, 999_999_999)),
        1.0,
        "clamp by epoch second, not by naive total nanoseconds"
    );

    let above = make_estimator("500ms", 1, 1);
    above.record_dispatch("work", EpochTime::new(MAX_SECONDS + 1, 0));
    assert_eq!(
        above.estimate_wait_seconds("work", 1, EpochTime::new(MAX_SECONDS, 0)),
        1.0,
        "seconds above MAX_SECONDS clamp to the same maximum"
    );
}

#[test]
fn epoch_second_clamping_precedes_nano_addition_negative() {
    let estimator = make_estimator("500ms", 1, 1);
    estimator.record_dispatch("work", EpochTime::new(-MAX_SECONDS - 1, 0));
    assert_eq!(
        estimator.estimate_wait_seconds("work", 1, EpochTime::new(-MAX_SECONDS, 0)),
        1.0,
        "seconds below -MAX_SECONDS clamp to the same minimum"
    );

    let inside = make_estimator("500ms", 1, 1);
    inside.record_dispatch("work", EpochTime::new(-MAX_SECONDS, 999_999_999));
    assert!(
        inside
            .estimate_wait_seconds("work", 1, EpochTime::new(-MAX_SECONDS + 1, 0))
            .is_infinite(),
        "clamped-by-second record is 1.427s old at -MAX_SECONDS + 1; naive total nanos would be 1ns old"
    );
}

#[test]
fn bucket_boundary_and_straddling_use_source_window_math() {
    let estimator = make_estimator("1s", 1, 1);
    estimator.record_dispatch("work", at(0));
    assert_eq!(
        estimator.estimate_wait_seconds("work", 1, at(1_000_000_000)),
        1.0,
        "exact window boundary remains visible"
    );
    assert!(
        estimator
            .estimate_wait_seconds("work", 1, at(2_000_000_000))
            .is_infinite(),
        "sample outside the window"
    );

    let negative = make_estimator("1s", 1, 1);
    negative.record_dispatch("work", at(-1_000_000_000));
    assert_eq!(
        negative.estimate_wait_seconds("work", 1, at(0)),
        1.0,
        "negative epoch straddling bucket"
    );
    assert!(
        negative
            .estimate_wait_seconds("work", 1, at(1_000_000_000))
            .is_infinite()
    );
}

#[test]
fn bucketed_wait_never_exceeds_an_exact_window_on_seeded_dispatches() {
    const WINDOW: i128 = 10_000_000_000;
    const MIN_SAMPLES: usize = 5;
    let names = ["first", "second", "third", "absent"];
    let mut seed = 208_u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for run in 0..50 {
        let estimator = make_estimator("10s", MIN_SAMPLES as i32, names.len());
        let mut now = i128::from(next() % 1_000_000_000);
        let mut history = Vec::new();
        for sample in 0..400 {
            let frequency = if next() % 2 == 0 { 20 } else { 400 };
            now += i128::from(next() % frequency) * 1_000_000;
            let function = (next() % 3) as usize;
            estimator.record_dispatch(names[function], at(now));
            history.push((now, function));
            if sample % 7 != 0 {
                continue;
            }
            now += i128::from(next() % 2_000) * 1_000_000;
            let mut exact = [0; 4];
            for &(time, owner) in history
                .iter()
                .rev()
                .take_while(|(time, _)| *time >= now - WINDOW)
            {
                assert!(time <= now);
                exact[owner] += 1;
            }
            let global = exact.iter().sum::<usize>();
            for (candidate, name) in names.into_iter().enumerate() {
                let depth = 1 + (next() % 50) as i32;
                let count = if exact[candidate] >= MIN_SAMPLES {
                    exact[candidate]
                } else {
                    global
                };
                let exact_wait = f64::from(depth) / (count as f64 / 10.0);
                let bucketed = estimator.estimate_wait_seconds(name, depth, at(now));
                assert!(
                    bucketed <= exact_wait,
                    "run {run} sample {sample}: {bucketed} > {exact_wait}"
                );
            }
        }
    }
}

#[test]
fn one_hot_function_keeps_every_sample_in_a_bucket() {
    let estimator = make_estimator("10s", 1, 1);
    for _ in 0..100_000 {
        estimator.record_dispatch("hot", at(0));
    }
    assert_eq!(estimator.estimate_wait_seconds("hot", 1000, at(0)), 0.1);
    let snapshot = estimator.retention_snapshot();
    assert_eq!(snapshot.function_states, 1);
    assert_eq!(snapshot.per_function_samples, 100_000);
}

#[test]
fn zero_and_negative_windows_are_accepted_without_new_validation() {
    for window in ["0", "-1ns"] {
        let estimator = WaitEstimator::with_max_states(nanos(window), 1, 1)
            .expect("durations are not positively validated");
        estimator.record_dispatch("work", at(0));
        assert_eq!(
            estimator.estimate_wait_seconds("work", 1, at(0)),
            1.0,
            "window {window}"
        );
    }
}

#[test]
fn full_live_table_refuses_unknown_even_with_global() {
    let estimator = make_estimator("30s", 1, 1);
    estimator.record_dispatch("a", at(0));
    assert!(
        estimator
            .estimate_wait_seconds("unknown", 1, at(0))
            .is_infinite(),
        "a full table of live states refuses an unknown name"
    );
}

#[test]
fn idle_eviction_allows_new_state_after_maintenance() {
    let estimator = make_estimator("1s", 1, 1);
    estimator.record_dispatch("a", at(0));
    estimator.maintain(at(2_000_000_000));
    assert_eq!(estimator.retention_snapshot().function_states, 0);

    estimator.record_dispatch("b", at(2_000_000_000));
    assert_eq!(
        estimator.estimate_wait_seconds("b", 1, at(2_000_000_000)),
        1.0
    );
    assert_eq!(estimator.retention_snapshot().function_states, 1);
}

#[test]
fn removal_keeps_global_history() {
    let estimator = make_estimator("30s", 1, 1);
    estimator.record_dispatch("a", at(0));
    estimator.remove_function_state("a");

    let snapshot = estimator.retention_snapshot();
    assert_eq!(snapshot.function_states, 0);
    assert_eq!(snapshot.global_samples, 1);
    assert_eq!(
        estimator.estimate_wait_seconds("a", 1, at(0)),
        30.0,
        "removal does not erase global historical samples; one sample in a 30s window gives depth/throughput = 30"
    );
}

#[test]
fn default_state_capacity_rejects_the_8193rd_live_function() {
    let estimator = WaitEstimator::new(nanos("10s"), 1).expect("default positive cap");
    let now = at(0);
    for index in 0..8192 {
        estimator.record_dispatch(&format!("live-{index}"), now);
    }
    let full = estimator.retention_snapshot();
    assert_eq!(full.function_states, 8192);
    assert_eq!(full.per_function_samples, 8192);
    assert_eq!(estimator.estimate_wait_seconds("live-0", 1, now), 10.0);
    assert_eq!(estimator.estimate_wait_seconds("live-8191", 1, now), 10.0);
    assert_eq!(
        estimator.estimate_wait_seconds("function-8193", 1, now),
        f64::INFINITY
    );
    let after_lookup = estimator.retention_snapshot();
    assert_eq!(after_lookup.function_states, full.function_states);
    assert_eq!(after_lookup.per_function_samples, full.per_function_samples);
}

#[test]
fn estimating_an_unknown_function_evicts_only_the_idle_state_at_capacity() {
    let estimator = make_estimator("10s", 1, 3);
    let recent = at(11_000_000_000);
    estimator.record_dispatch("expired", at(0));
    estimator.record_dispatch("live-a", recent);
    estimator.record_dispatch("live-b", recent);
    assert_eq!(estimator.retention_snapshot().function_states, 3);

    let now = at(11_000_000_001);
    assert_eq!(estimator.estimate_wait_seconds("recovered", 1, now), 5.0);
    assert_eq!(estimator.retention_snapshot().function_states, 2);
    assert_eq!(estimator.estimate_wait_seconds("live-a", 1, now), 10.0);
    assert_eq!(estimator.estimate_wait_seconds("live-b", 1, now), 10.0);
    assert_eq!(estimator.retention_snapshot().per_function_samples, 2);
}

#[test]
fn monotonic_rollback_cannot_revive_expired_samples() {
    let estimator = make_estimator("1s", 1, 1);
    estimator.record_dispatch("a", at(0));
    assert!(
        estimator
            .estimate_wait_seconds("a", 1, at(2_000_000_000))
            .is_infinite()
    );
    assert!(
        estimator.estimate_wait_seconds("a", 1, at(0)).is_infinite(),
        "a backwards timestamp cannot recover an expired sample"
    );
}

#[test]
fn per_function_min_samples_is_not_validated_by_the_estimator() {
    for min_samples in [0, -1] {
        let estimator = WaitEstimator::with_max_states(nanos("1s"), min_samples, 1)
            .expect("the original constructor does not validate min samples");
        estimator.record_dispatch("a", at(0));
        assert_eq!(
            estimator.estimate_wait_seconds("a", 1, at(0)),
            1.0,
            "min samples {min_samples}"
        );
    }
}

#[test]
fn nonpositive_state_cap_is_constructor_error() {
    assert_eq!(
        WaitEstimator::with_max_states(nanos("1s"), 1, 0).err(),
        Some(WaitEstimatorError::NonPositiveStateCap)
    );
}

#[test]
fn layout_is_measured_separately() {
    let report = layout_report();
    eprintln!(
        "sync wait estimator layout: slot={} ring={} state={} bytes",
        report.slot_bytes, report.ring_bytes, report.state_bytes
    );
    assert_eq!(report.ring_bytes, report.slot_bytes * 31);
    assert!(report.state_bytes >= report.ring_bytes);
    // HashMap buckets, String names and allocator overhead are deliberately not
    // folded into these numbers; RSS/throughput are not measured here.
}
