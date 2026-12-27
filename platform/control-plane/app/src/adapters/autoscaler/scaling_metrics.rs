//! What the autoscaler decided and the targets it was given.

use crate::capacity::CapacityRegistry;
use crate::prometheus::{Collecting, Exposition, MetricSource, collected};
use crate::registry::Registry;
use nanofaas_core_api::metrics::{Family, Level};
use nanofaas_protocol::ScalingMetric;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub(crate) struct ScalingMetrics {
    #[allow(dead_code)] // only a provider's functions get decisions
    pub(crate) capacity: Arc<CapacityRegistry>,
    pub(crate) registry: Arc<Mutex<Registry>>,
}

const FAMILIES: &[Family] = &[
    Family::gauge(
        "function_scaling_recommended_replicas",
        "Unclamped autoscaler recommendation.",
    ),
    Family::gauge(
        "function_scaling_desired_replicas",
        "Autoscaler recommendation after replica bounds.",
    ),
    Family::gauge(
        "function_scaling_limited",
        "Whether replica bounds changed the recommendation.",
    ),
    Family::gauge(
        "function_scaling_ratio_milli",
        "Maximum observed-to-target scaling ratio multiplied by 1000.",
    ),
    Family::gauge("gateway_service_target_load", "Configured scaling target.")
        .level(Level::Advanced),
];

impl MetricSource for ScalingMetrics {
    fn families(&self) -> &'static [Family] {
        FAMILIES
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        for (function, decision) in &self.capacity.scaling_decision_snapshot() {
            write_decision(out, function, decision);
        }
        if out.shows_functions(&["gateway_service_target_load"]) {
            let targets = self
                .registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .scaling_targets();
            write_targets(out, &targets);
        }
        collected()
    }
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider"
))]
fn write_decision(
    out: &mut Exposition,
    function: &str,
    decision: &crate::autoscaler_api::ScalingDecision,
) {
    // Java #330: keep the rounded value wide instead of truncating to i32.
    let ratio = (decision.max_ratio * 1000.0).round() as i64;
    for (name, value) in [
        (
            "function_scaling_recommended_replicas",
            i64::from(decision.recommended_replicas),
        ),
        (
            "function_scaling_desired_replicas",
            i64::from(decision.desired_replicas),
        ),
        ("function_scaling_limited", i64::from(decision.limited())),
        ("function_scaling_ratio_milli", ratio),
    ] {
        out.sample(name, &[("function", function)], value);
    }
}

/// An unknown metric type has no series, and an unparsable target reads as zero, as in Java.
fn write_targets(out: &mut Exposition, targets: &[(String, Vec<ScalingMetric>)]) {
    let mut series = BTreeMap::new();
    for (function, metrics) in targets {
        for metric in metrics {
            let scaling_type = match metric.r#type.as_deref() {
                Some("queue_depth") => "queue",
                Some("in_flight") => "capacity",
                Some("rps") => "rps",
                Some("cpu") => "cpu",
                _ => continue,
            };
            let target = metric.target.as_deref().and_then(|text| text.parse().ok());
            series.insert((function, scaling_type), target.unwrap_or(0i32));
        }
    }
    for ((function, scaling_type), target) in series {
        let labels = [
            ("function", function.as_str()),
            ("scaling_type", scaling_type),
        ];
        out.sample("gateway_service_target_load", &labels, target);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prometheus::written;

    #[test]
    fn target_load_follows_the_java_type_and_parse_rules() {
        let metrics = serde_json::from_value(serde_json::json!([
            {"type": "queue_depth", "target": "7"},
            {"type": "in_flight", "target": "3"},
            {"type": "cpu", "target": "high"},
            {"type": "memory", "target": "9"},
        ]))
        .unwrap();
        let targets = [("echo".into(), metrics)];
        let output = written(FAMILIES, Level::Advanced, |out| {
            write_targets(out, &targets)
        });
        let series: Vec<_> = output
            .lines()
            .filter(|line| !line.starts_with('#'))
            .collect();
        assert_eq!(
            series,
            [
                "gateway_service_target_load{function=\"echo\",scaling_type=\"capacity\"} 3",
                "gateway_service_target_load{function=\"echo\",scaling_type=\"cpu\"} 0",
                "gateway_service_target_load{function=\"echo\",scaling_type=\"queue\"} 7",
            ]
        );
        assert!(written(FAMILIES, Level::Advanced, |out| write_targets(out, &[])).is_empty());
    }
}
