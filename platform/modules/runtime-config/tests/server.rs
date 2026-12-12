use nanofaas_runtime_config::server::{AdmissionLimits, apply_admission_patch};
use serde_json::{Map, json};

fn limits() -> AdmissionLimits {
    AdmissionLimits {
        rate_max_per_second: 10,
        executions_global: 10,
        executions_per_function: 5,
        input_bytes_global: 100,
        input_bytes_per_function: 50,
        waiters_global: 10,
        waiters_per_function: 5,
    }
}

#[test]
fn patch_changes_values_and_checks_cross_field_bounds() {
    let values = Map::from_iter([("maxExecutionsGlobal".into(), json!(8))]);
    assert_eq!(
        apply_admission_patch(limits(), &values)
            .unwrap()
            .executions_global,
        8
    );
    let invalid = Map::from_iter([("maxExecutionsGlobal".into(), json!(2))]);
    assert!(apply_admission_patch(limits(), &invalid).is_err());
}

#[test]
fn patch_keeps_java_integer_conversion_for_integral_decimal_values() {
    let values = Map::from_iter([("rateMaxPerSecond".into(), json!(30.0))]);
    assert_eq!(
        apply_admission_patch(limits(), &values)
            .unwrap()
            .rate_max_per_second,
        30
    );
}
