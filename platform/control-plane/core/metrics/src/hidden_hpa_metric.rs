//! Kubernetes reads these metrics from Prometheus: when one is hidden, the HPA stops
//! scaling and nothing fails.

use crate::log_event::single_line;
use crate::prometheus::Selection;
use nanofaas_core_api::metrics::Family;
use nanofaas_protocol::{ScalingConfig, ScalingStrategy};

pub(crate) const LOGGER: &str =
    "it.unimib.datai.nanofaas.controlplane.config.HiddenHpaMetricWarning";

const READ_BY_THE_HPA: [(&str, &str); 3] = [
    ("queue_depth", "function_queue_depth"),
    ("in_flight", "function_inFlight"),
    ("rps", "function_dispatch_total"),
];

/// One warning for each metric that the HPA of this function needs and cannot see.
pub(crate) fn warnings(
    function: &str,
    scaling: Option<&ScalingConfig>,
    families: &[&'static Family],
    selection: Selection<'_>,
) -> Vec<String> {
    let Some(scaling) = scaling.filter(|it| it.strategy == Some(ScalingStrategy::Hpa)) else {
        return Vec::new();
    };
    let wanted = scaling.metrics.as_deref().unwrap_or_default();
    let function = single_line(function);
    let warning = |(kind, name): (&str, &str)| {
        if !wanted.iter().any(|it| it.r#type.as_deref() == Some(kind)) {
            return None;
        }
        let intro = format!("Function {function} scales on {kind} through the HPA");
        match families.iter().find(|family| family.name == name) {
            None => Some(format!(
                "{intro}, but this control plane has no queue module and does not record {name}"
            )),
            Some(family) if !selection.shows_functions(family) => Some(format!(
                "{intro}, which cannot see {name}: set management.metrics.enable.{name}=true"
            )),
            Some(_) => None,
        }
    };
    READ_BY_THE_HPA.into_iter().filter_map(warning).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nanofaas_core_api::metrics::Level;
    use serde_json::json;
    use std::collections::BTreeMap;

    const DISPATCHES: Family = Family::counter("function_dispatch_total", "Dispatches.");
    const WITH_A_QUEUE: &[&Family] = &[
        &DISPATCHES,
        &Family::gauge("function_queue_depth", "Depth."),
        &Family::gauge("function_inFlight", "In flight."),
    ];

    fn warned(
        strategy: &str,
        families: &[&'static Family],
        enable: &[(&str, bool)],
        types: &[&str],
    ) -> Vec<String> {
        let enable: BTreeMap<String, bool> = enable
            .iter()
            .map(|&(meter, shown)| (meter.to_owned(), shown))
            .collect();
        let selection = Selection {
            profile: Level::Basic,
            enable: &enable,
            keep: &Default::default(),
        };
        let metrics: Vec<_> = types
            .iter()
            .map(|kind| json!({"type": kind, "target": "5"}))
            .collect();
        let scaling = json!({
            "strategy": strategy, "minReplicas": 1, "maxReplicas": 2, "metrics": metrics,
        });
        let scaling = serde_json::from_value(scaling).unwrap();
        warnings("echo", Some(&scaling), families, selection)
    }

    #[test]
    fn names_the_function_the_metric_and_the_setting_that_shows_it_again() {
        let hidden = [("function_inFlight", false)];
        assert_eq!(
            warned("HPA", WITH_A_QUEUE, &hidden, &["cpu", "in_flight"]),
            [
                "Function echo scales on in_flight through the HPA, which cannot see \
                 function_inFlight: set management.metrics.enable.function_inFlight=true"
            ]
        );
    }

    #[test]
    fn covers_every_metric_the_hpa_reads_from_prometheus() {
        let types = ["queue_depth", "in_flight", "rps"];
        let warned = warned("HPA", WITH_A_QUEUE, &[("all", false)], &types).join("\n");
        assert!(warned.contains("enable.function_queue_depth="), "{warned}");
        assert!(warned.contains("enable.function_inFlight="), "{warned}");
        assert!(
            warned.contains("enable.function_dispatch_total="),
            "{warned}"
        );
    }

    #[test]
    fn says_when_the_build_does_not_record_the_metric_at_all() {
        assert_eq!(
            warned("HPA", &[&DISPATCHES], &[], &["queue_depth", "rps"]),
            [
                "Function echo scales on queue_depth through the HPA, but this control plane \
                 has no queue module and does not record function_queue_depth"
            ]
        );
    }

    #[test]
    fn a_function_name_cannot_start_a_line_of_the_log() {
        let scaling = json!({"strategy": "HPA", "metrics": [{"type": "rps", "target": "5"}]});
        let scaling = serde_json::from_value(scaling).unwrap();
        let selection = Selection {
            profile: Level::Basic,
            enable: &BTreeMap::new(),
            keep: &Default::default(),
        };
        let warned = warnings("echo\nERROR forged", Some(&scaling), &[], selection);
        assert!(warned[0].starts_with(r"Function echo\nERROR forged scales"));
    }

    #[test]
    fn stays_silent_when_the_hpa_can_read_the_metric_or_does_not_need_it() {
        let none: [String; 0] = [];
        let every = ["queue_depth", "in_flight", "rps"];
        let hidden = [("function_inFlight", false)];
        assert_eq!(warned("HPA", WITH_A_QUEUE, &[], &every), none);
        assert_eq!(warned("HPA", WITH_A_QUEUE, &hidden, &["cpu"]), none);
        assert_eq!(
            warned("INTERNAL", WITH_A_QUEUE, &hidden, &["in_flight"]),
            none
        );
        let selection = Selection {
            profile: Level::Basic,
            enable: &BTreeMap::new(),
            keep: &Default::default(),
        };
        assert_eq!(warnings("echo", None, WITH_A_QUEUE, selection), none);
    }
}
