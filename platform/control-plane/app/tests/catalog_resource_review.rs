//! Independent regressions from the pinned Java FunctionCatalogTest resource checks.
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
fn rejects_derived_resource_validation_flag() {
    for value in ["true", "false", "null"] {
        let json = format!(
            r#"{{"name":"fn","image":"image","resources":{{"requestWithinLimit":{value}}}}}"#
        );
        let error = serde_json::from_str::<FunctionSpec>(&json).unwrap_err();
        assert!(error.to_string().contains("requestWithinLimit"));
    }
}

#[test]
fn invalid_requests_are_rejected_after_binding() {
    let spec: FunctionSpec = serde_json::from_str(
        r#"{
        "name":"invalid","image":"example:latest",
        "resources":{"requests":{"cpu":2,"memoryMiB":512},
        "limits":{"cpu":1,"memoryMiB":256}}
    }"#,
    )
    .unwrap();
    assert!(!validate_spec(&spec).is_empty());
}

#[test]
fn rejects_unknown_resource_settings() {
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
