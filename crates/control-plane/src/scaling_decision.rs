//! Private leaf autoscaler replica recommendation.
//!
//! Ported from the pinned Java `ScalingDecisionCalculator` and `ScalingDecision`
//! at `8a681ff4`. This module owns only
//! the pure ratio -> recommendation -> clamp calculation. It has no timer,
//! state, registry, queue, provider or metrics-reader interface: the caller
//! supplies one observation per supported metric type.
//!
//! Compiled only in tests until the autoscaler module is wired.

use crate::java_text::java_is_blank;
use nanofaas_protocol::{ScalingConfig, ScalingMetric};

/// Java `ScalingDecisionCalculator.DEFAULT_TARGET`.
pub(crate) const DEFAULT_TARGET: f64 = 50.0;

/// Java `ScalingDecision`: the ratio's recommendation and the clamped answer
/// are kept apart so a capped decision is distinguishable from a flat metric.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ScalingDecision {
    pub(crate) current_replicas: i32,
    pub(crate) recommended_replicas: i32,
    pub(crate) desired_replicas: i32,
    pub(crate) effective_replicas: i32,
    pub(crate) max_ratio: f64,
    pub(crate) downscale_signal: bool,
}

impl ScalingDecision {
    /// Java `ScalingDecision.limited()`.
    pub(crate) fn limited(&self) -> bool {
        self.recommended_replicas != self.desired_replicas
    }
}

/// Detached observations for one function evaluation.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ScalingMetrics {
    pub(crate) queue_depth: f64,
    pub(crate) in_flight: f64,
    pub(crate) rps: f64,
}

/// Reuse each metric observation across targets so evaluating the same type
/// twice cannot consume a new dispatch sample (NanoFaaS Java issue #321).
///
/// Java assumes non-null replica bounds. The Rust protocol keeps them optional,
/// so absent bounds use the resolver defaults (`minReplicas = 1`,
/// `maxReplicas = 10`).
pub(crate) fn calculate(
    scaling: &ScalingConfig,
    current_replicas: i32,
    observations: ScalingMetrics,
) -> ScalingDecision {
    let min_replicas = scaling.min_replicas.unwrap_or(1);
    let max_replicas = scaling.max_replicas.unwrap_or(10);
    let normalized_current_replicas = if current_replicas <= 0 {
        min_replicas.max(1)
    } else {
        current_replicas
    };

    let mut max_ratio = 0.0_f64;
    if let Some(metrics) = scaling.metrics.as_ref() {
        for metric in metrics {
            let observed = match metric.r#type.as_deref() {
                Some("queue_depth") => observations.queue_depth,
                Some("in_flight") => observations.in_flight,
                Some("rps") => observations.rps,
                _ => 0.0,
            };
            let target_value = metric_target(metric);
            if target_value > 0.0 {
                max_ratio = java_max_double(max_ratio, observed / target_value);
            }
        }
    }

    let recommended_replicas = java_ceil_to_int(max_ratio * f64::from(normalized_current_replicas));
    let desired_replicas = recommended_replicas.clamp(min_replicas, max_replicas);

    ScalingDecision {
        current_replicas: normalized_current_replicas,
        recommended_replicas,
        desired_replicas,
        effective_replicas: normalized_current_replicas,
        max_ratio,
        downscale_signal: desired_replicas < normalized_current_replicas,
    }
}

/// Java `ScalingDecisionCalculator.parseTarget(String)`.
fn metric_target(metric: &ScalingMetric) -> f64 {
    match metric.target.as_deref() {
        Some(value) if !java_is_blank(value) => parse_java_double(value).unwrap_or(DEFAULT_TARGET),
        _ => DEFAULT_TARGET,
    }
}

/// Java trimmable ASCII controls, signed special values, and an optional
/// decimal or hexadecimal floating-point suffix.
fn parse_java_double(value: &str) -> Option<f64> {
    let value = value.trim_matches(|character: char| character <= '\u{0020}');
    let unsigned = value.strip_prefix(['+', '-']).unwrap_or(value);
    let negative = value.starts_with('-');
    match unsigned {
        "NaN" => return Some(f64::NAN),
        "Infinity" if negative => return Some(f64::NEG_INFINITY),
        "Infinity" => return Some(f64::INFINITY),
        _ => {}
    }
    let numeric = value.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(value);
    let unsigned = numeric.strip_prefix(['+', '-']).unwrap_or(numeric);
    if let Some(hex) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        let value = parse_hex_float(hex)?;
        return Some(if negative { -value } else { value });
    }
    // Rust parses the decimal grammar directly. Exclude its additional
    // case-insensitive spellings of infinity and NaN.
    if numeric
        .bytes()
        .all(|byte| matches!(byte, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
    {
        numeric.parse().ok()
    } else {
        None
    }
}

fn parse_hex_float(value: &str) -> Option<f64> {
    let (mantissa, exponent) = value.split_once(['p', 'P'])?;
    let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let power = digits.bytes().fold(0_i64, |power, byte| {
        power
            .saturating_mul(10)
            .saturating_add(i64::from(byte - b'0'))
    });
    let power = if exponent.starts_with('-') {
        -power
    } else {
        power
    };

    // Retain at most the 53 binary64 significand bits, a rounding bit,
    // and whether any later bit is set. This also handles long inputs.
    let mut prefix = 0_u64;
    let mut bits = 0_i64;
    let mut sticky = false;
    let mut seen_digit = false;
    let mut after_point = false;
    let mut fraction = 0_i64;
    for character in mantissa.chars() {
        if character == '.' && !after_point {
            after_point = true;
            continue;
        }
        let digit = character.to_digit(16)?;
        seen_digit = true;
        if after_point {
            fraction = fraction.saturating_add(4);
        }
        for shift in (0..4).rev() {
            let bit = u64::from((digit >> shift) & 1);
            if bits == 0 && bit == 0 {
                continue;
            }
            if bits < 54 {
                prefix = (prefix << 1) | bit;
            } else {
                sticky |= bit != 0;
            }
            bits += 1;
        }
    }
    if !seen_digit {
        return None;
    }
    if bits == 0 {
        return Some(0.0);
    }
    let exponent = power.saturating_sub(fraction).saturating_add(bits - 1);
    if exponent > 1023 {
        return Some(f64::INFINITY);
    }
    if exponent < -1075 {
        return Some(0.0);
    }

    let normal = exponent >= -1022;
    let width = if normal { 53 } else { exponent + 1075 };
    let available = bits.min(54);
    let rounded = if available <= width {
        prefix << (width - available)
    } else {
        let dropped = available - width;
        let retained = prefix >> dropped;
        let remainder = prefix & ((1_u64 << dropped) - 1);
        let half = 1_u64 << (dropped - 1);
        retained
            + u64::from(remainder > half || (remainder == half && (sticky || retained & 1 != 0)))
    };
    let raw = if normal {
        (((exponent + 1023) as u64) << 52) + (rounded - (1_u64 << 52))
    } else {
        rounded
    };
    Some(f64::from_bits(raw))
}

/// Java `Math.max(double, double)`: NaN wins over a finite operand and
/// `0.0` wins over `-0.0`.
fn java_max_double(left: f64, right: f64) -> f64 {
    if left.is_nan() || right.is_nan() {
        f64::NAN
    } else if left == 0.0 && right == 0.0 {
        0.0
    } else if left >= right {
        left
    } else {
        right
    }
}

/// Java `(int) Math.ceil(double)`: Rust's saturating float-to-int cast gives
/// the same NaN -> 0 and +/-Infinity -> bounds results.
fn java_ceil_to_int(value: f64) -> i32 {
    value.ceil() as i32
}

#[cfg(test)]
mod tests {
    use super::*;
    use nanofaas_protocol::ScalingStrategy;

    #[test]
    fn duplicate_rps_targets_share_one_observation_regardless_of_order() {
        for targets in [["1e99", "1"], ["1", "1e99"]] {
            let scaling = config(1, 10, targets.map(|target| metric("rps", target)).to_vec());
            let observations = ScalingMetrics {
                rps: 1_000.0,
                ..Default::default()
            };
            assert_eq!(calculate(&scaling, 1, observations).desired_replicas, 10);
        }
    }

    #[test]
    fn hexadecimal_target_rounds_at_the_same_binary_boundaries_as_java() {
        let cases =
            include_str!("../../../tools/java-oracles/autoscaler-metric-targets/results.tsv");
        assert_eq!(cases.lines().count(), 8);
        for case in cases.lines() {
            let (literal, bits) = case.split_once('\t').unwrap();
            let bits = u64::from_str_radix(bits, 16).unwrap();
            assert_eq!(
                parse_java_double(literal).map(f64::to_bits),
                Some(bits),
                "{literal}"
            );
        }
    }

    fn config(min_replicas: i32, max_replicas: i32, metrics: Vec<ScalingMetric>) -> ScalingConfig {
        ScalingConfig {
            strategy: Some(ScalingStrategy::Internal),
            min_replicas: Some(min_replicas),
            max_replicas: Some(max_replicas),
            metrics: Some(metrics),
            concurrency_control: None,
        }
    }

    fn queue_depth(queue_depth: f64) -> ScalingMetrics {
        ScalingMetrics {
            queue_depth,
            ..Default::default()
        }
    }

    fn metric(metric_type: &str, target: &str) -> ScalingMetric {
        ScalingMetric {
            r#type: Some(metric_type.to_string()),
            target: Some(target.to_string()),
            query: None,
        }
    }

    fn metric_with_target(metric_type: &str, target: Option<&str>) -> ScalingMetric {
        ScalingMetric {
            r#type: Some(metric_type.to_string()),
            target: target.map(str::to_string),
            query: None,
        }
    }

    #[test]
    fn keeps_raw_recommendation_separate_from_clamped_answer() {
        let scaling = config(1, 5, vec![metric("queue_depth", "5")]);

        let capped = calculate(&scaling, 2, queue_depth(15.0));
        assert_eq!(capped.current_replicas, 2);
        assert_eq!(capped.recommended_replicas, 6);
        assert_eq!(capped.desired_replicas, 5);
        assert_eq!(capped.effective_replicas, 2);
        assert_eq!(capped.max_ratio, 3.0);
        assert!(capped.limited());
        assert!(!capped.downscale_signal);

        let unclamped = calculate(&scaling, 1, queue_depth(15.0));
        assert_eq!(unclamped.recommended_replicas, 3);
        assert_eq!(unclamped.desired_replicas, 3);
        assert!(!unclamped.limited());
    }

    #[test]
    fn uses_the_largest_metric_ratio_not_a_sum() {
        let scaling = config(
            1,
            5,
            vec![
                metric("queue_depth", "5"),
                metric("in_flight", "10"),
                metric("rps", "100"),
            ],
        );

        let decision = calculate(
            &scaling,
            2,
            ScalingMetrics {
                queue_depth: 15.0,
                in_flight: 40.0,
                rps: 50.0,
            },
        );
        assert_eq!(decision.max_ratio, 4.0);
        assert_eq!(decision.recommended_replicas, 8);
        assert_eq!(decision.desired_replicas, 5);
        assert!(decision.limited());
    }

    #[test]
    fn matches_java_calculator_evidence() {
        // The Java branch test uses a mock CPU reading here. Internal scaling permits in_flight.
        let scaling = config(
            1,
            5,
            vec![metric("queue_depth", "5"), metric("in_flight", "10")],
        );
        let decision = calculate(
            &scaling,
            2,
            ScalingMetrics {
                queue_depth: 15.0,
                in_flight: 40.0,
                ..Default::default()
            },
        );
        assert_eq!(decision.current_replicas, 2);
        assert_eq!(decision.desired_replicas, 5);
        assert_eq!(decision.max_ratio, 4.0);
        assert!(!decision.downscale_signal);
        assert!(decision.limited());
    }

    #[test]
    fn matches_java_blank_and_invalid_target_evidence() {
        // InternalScalerBranchTest.scalingLoop_blankOrInvalidTarget_usesDefaultTarget
        for (target, observed) in [(Some(" "), 10.0), (Some("abc"), 25.0)] {
            let scaling = config(0, 10, vec![metric_with_target("queue_depth", target)]);
            let decision = calculate(&scaling, 1, queue_depth(observed));
            assert_eq!(decision.max_ratio, observed / DEFAULT_TARGET, "{target:?}");
            assert_eq!(decision.recommended_replicas, 1, "{target:?}");
            assert_eq!(decision.desired_replicas, 1, "{target:?}");
            assert!(!decision.limited(), "{target:?}");
        }
    }

    #[test]
    fn blank_invalid_and_null_targets_fall_back_to_fifty() {
        for target in [
            Some(""),
            Some(" "),
            Some("\t\n"),
            Some("abc"),
            Some("0x5"),
            Some("5e"),
            Some("\u{00A0}"),
            Some("\u{00A0}5"),
            Some("\u{2003}5"),
            None,
        ] {
            let scaling = config(1, 10, vec![metric_with_target("queue_depth", target)]);
            let decision = calculate(&scaling, 1, queue_depth(25.0));
            assert_eq!(decision.max_ratio, 0.5, "{target:?}");
            assert_eq!(decision.recommended_replicas, 1, "{target:?}");
            assert_eq!(decision.desired_replicas, 1, "{target:?}");
        }
    }

    #[test]
    fn parses_java_supported_target_spellings() {
        for target in [
            " 5 ",
            "\u{0001}5\u{0002}",
            "+5",
            "5.0",
            "5.",
            "5d",
            "5f",
            "5e0",
            "5.e0",
            ".5e1",
            "0x5p0",
            "0X5P0",
            "0x2.8p1",
            "0x.5p4",
        ] {
            let scaling = config(1, 10, vec![metric_with_target("queue_depth", Some(target))]);
            let decision = calculate(&scaling, 1, queue_depth(15.0));
            assert_eq!(decision.max_ratio, 3.0, "{target:?}");
        }
    }

    #[test]
    fn zero_or_negative_current_replicas_normalize_to_at_least_one() {
        let scaling = config(1, 5, vec![metric("queue_depth", "5")]);

        let from_zero = calculate(&scaling, 0, queue_depth(15.0));
        assert_eq!(from_zero.current_replicas, 1);
        assert_eq!(from_zero.effective_replicas, 1);
        assert_eq!(from_zero.recommended_replicas, 3);
        assert_eq!(from_zero.desired_replicas, 3);

        let from_negative = calculate(&scaling, -4, queue_depth(15.0));
        assert_eq!(from_negative.current_replicas, 1);
        assert_eq!(from_negative.recommended_replicas, 3);
        assert_eq!(from_negative.desired_replicas, 3);

        let raised_floor = config(2, 5, vec![metric("queue_depth", "5")]);
        let floor = calculate(&raised_floor, 0, queue_depth(15.0));
        assert_eq!(floor.current_replicas, 2);
        assert_eq!(floor.recommended_replicas, 6);
        assert_eq!(floor.desired_replicas, 5);
    }

    #[test]
    fn zero_replicas_and_zero_load_can_reach_zero() {
        let scaling = config(0, 1, vec![metric("rps", "100")]);

        let running = calculate(&scaling, 1, ScalingMetrics::default());
        assert_eq!(running.recommended_replicas, 0);
        assert_eq!(running.desired_replicas, 0);
        assert!(running.downscale_signal);

        let from_zero = calculate(&scaling, 0, ScalingMetrics::default());
        assert_eq!(from_zero.current_replicas, 1);
        assert_eq!(from_zero.recommended_replicas, 0);
        assert_eq!(from_zero.desired_replicas, 0);
        assert!(from_zero.downscale_signal);
    }

    #[test]
    fn real_internal_metric_targets_produce_expected_recommendations() {
        for (metric_type, target, observed, current, expected) in [
            ("queue_depth", "5", 15.0, 2, 6),
            ("in_flight", "2", 3.0, 2, 3),
            ("rps", "100", 250.0, 1, 3),
            ("queue_depth", "10", 35.0, 2, 7),
        ] {
            let scaling = config(1, 10, vec![metric(metric_type, target)]);
            let observations = match metric_type {
                "in_flight" => ScalingMetrics {
                    in_flight: observed,
                    ..Default::default()
                },
                "rps" => ScalingMetrics {
                    rps: observed,
                    ..Default::default()
                },
                _ => queue_depth(observed),
            };
            let decision = calculate(&scaling, current, observations);
            assert_eq!(decision.recommended_replicas, expected, "{metric_type}");
            assert_eq!(decision.desired_replicas, expected, "{metric_type}");
        }
    }

    #[test]
    fn java_ceil_boundaries_are_preserved() {
        let scaling = config(1, 10, vec![metric("queue_depth", "5")]);

        let exact = calculate(&scaling, 2, queue_depth(10.0));
        assert_eq!(exact.max_ratio, 2.0);
        assert_eq!(exact.recommended_replicas, 4);

        let just_over = calculate(&scaling, 2, queue_depth(10.000_001));
        assert_eq!(just_over.recommended_replicas, 5);
    }

    #[test]
    fn nonpositive_targets_are_ignored() {
        for target in ["0", "-5", "-0.0"] {
            let scaling = config(1, 10, vec![metric("queue_depth", target)]);
            let decision = calculate(&scaling, 3, queue_depth(100.0));
            assert_eq!(decision.max_ratio, 0.0, "{target:?}");
            assert_eq!(decision.recommended_replicas, 0);
            assert_eq!(decision.desired_replicas, 1);
        }
    }

    #[test]
    fn nan_and_infinite_targets_follow_the_positive_target_check() {
        for target in ["NaN", "Infinity", "-Infinity", "1e999"] {
            let scaling = config(1, 10, vec![metric("queue_depth", target)]);
            let decision = calculate(&scaling, 3, queue_depth(100.0));
            assert_eq!(decision.max_ratio, 0.0, "{target:?}");
            assert_eq!(decision.recommended_replicas, 0);
            assert_eq!(decision.desired_replicas, 1);
        }
    }

    #[test]
    fn java_nan_ratio_saturates_to_zero_recommendation() {
        let scaling = config(1, 10, vec![metric("queue_depth", "5")]);
        let decision = calculate(&scaling, 2, queue_depth(f64::NAN));
        assert!(decision.max_ratio.is_nan());
        assert_eq!(decision.recommended_replicas, 0);
        assert_eq!(decision.desired_replicas, 1);
    }

    #[test]
    fn java_math_max_propagates_nan_across_metrics() {
        let scaling = config(
            1,
            10,
            vec![metric("queue_depth", "5"), metric("in_flight", "10")],
        );
        let decision = calculate(
            &scaling,
            2,
            ScalingMetrics {
                queue_depth: f64::NAN,
                in_flight: 40.0,
                ..Default::default()
            },
        );
        assert!(decision.max_ratio.is_nan());
        assert_eq!(decision.recommended_replicas, 0);
    }

    #[test]
    fn positive_infinity_ratio_saturates_to_max_replicas() {
        let scaling = config(1, 10, vec![metric("queue_depth", "5")]);
        let decision = calculate(&scaling, 2, queue_depth(f64::INFINITY));
        assert!(decision.max_ratio.is_infinite());
        assert_eq!(decision.recommended_replicas, i32::MAX);
        assert_eq!(decision.desired_replicas, 10);
    }

    #[test]
    fn negative_ratios_do_not_reduce_the_recommendation() {
        let scaling = config(
            1,
            10,
            vec![metric("queue_depth", "5"), metric("in_flight", "10")],
        );
        let decision = calculate(
            &scaling,
            2,
            ScalingMetrics {
                queue_depth: -100.0,
                in_flight: 20.0,
                ..Default::default()
            },
        );
        assert_eq!(decision.max_ratio, 2.0);
        assert_eq!(decision.recommended_replicas, 4);
    }

    #[test]
    fn negative_zero_ratio_keeps_java_positive_zero() {
        let scaling = config(1, 10, vec![metric("queue_depth", "5")]);
        let decision = calculate(&scaling, 2, queue_depth(-0.0));
        assert_eq!(decision.max_ratio, 0.0);
        assert!(decision.max_ratio.is_sign_positive());
    }

    #[test]
    fn no_metrics_recommends_the_minimum_replicas() {
        let mut scaling = config(2, 5, vec![]);
        scaling.metrics = None;
        let decision = calculate(&scaling, 4, ScalingMetrics::default());
        assert_eq!(decision.max_ratio, 0.0);
        assert_eq!(decision.recommended_replicas, 0);
        assert_eq!(decision.desired_replicas, 2);
        assert!(decision.downscale_signal);
    }

    #[test]
    fn absent_replica_bounds_use_resolver_defaults() {
        let mut scaling = config(1, 10, vec![metric("queue_depth", "5")]);
        scaling.min_replicas = None;
        scaling.max_replicas = None;
        let decision = calculate(&scaling, 0, queue_depth(15.0));
        assert_eq!(decision.current_replicas, 1);
        assert_eq!(decision.recommended_replicas, 3);
        assert_eq!(decision.desired_replicas, 3);
    }
}
