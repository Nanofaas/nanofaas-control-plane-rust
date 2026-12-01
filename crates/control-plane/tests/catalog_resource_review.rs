//! Independent regressions from the pinned Java FunctionCatalogTest legacy snapshots.
use nanofaas_control_plane::resolve::validate_spec;
use nanofaas_protocol::FunctionSpec;

#[test]
fn current_resource_shape_preserves_a_valid_decimal_lexeme() {
    let spec: FunctionSpec = serde_json::from_str(
        r#"{
        "name":"current","image":"example:latest",
        "resources":{"requests":{"cpu":0.050,"memoryMiB":128},
        "limits":{"cpu":1,"memoryMiB":256}}
    }"#,
    )
    .unwrap();
    assert!(validate_spec(&spec).is_empty());
    assert!(
        serde_json::to_string(&spec.resources.unwrap())
            .unwrap()
            .contains("0.050")
    );
}

#[test]
fn legacy_validation_flag_is_ignored_and_not_written_back() {
    let spec: FunctionSpec = serde_json::from_str(
        r#"{
        "name":"legacy","image":"example:latest",
        "resources":{"requests":{"cpu":0.050,"memoryMiB":128},
        "limits":{"cpu":1,"memoryMiB":256},"requestWithinLimit":false}
    }"#,
    )
    .expect("Java accepts this legacy validation property without treating it as configuration");
    assert!(validate_spec(&spec).is_empty());
    let encoded = serde_json::to_string(&spec.resources.unwrap()).unwrap();
    assert!(!encoded.contains("requestWithinLimit"));
    assert!(encoded.contains("0.050"));
}

#[test]
fn legacy_true_does_not_override_actual_resource_validation() {
    let spec: FunctionSpec = serde_json::from_str(
        r#"{
        "name":"invalid","image":"example:latest",
        "resources":{"requests":{"cpu":2,"memoryMiB":512},
        "limits":{"cpu":1,"memoryMiB":256},"requestWithinLimit":true}
    }"#,
    )
    .expect("legacy flag is ignored during binding, validation must inspect the real quantities");
    assert!(!validate_spec(&spec).is_empty());
}

#[test]
fn ignoring_the_legacy_property_does_not_allow_unknown_resource_settings() {
    assert!(
        serde_json::from_str::<FunctionSpec>(
            r#"{
        "name":"unknown","image":"example:latest",
        "resources":{"requests":{"cpu":0.05,"memoryMiB":128},"limit":{}}
    }"#
        )
        .is_err()
    );
}
