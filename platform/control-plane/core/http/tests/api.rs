#[test]
fn openapi_has_a_single_invoke_operation() {
    let spec: serde_json::Value =
        serde_json::from_slice(nanofaas_control_plane::openapi::DOCUMENT).unwrap();
    assert_eq!(
        spec["paths"]["/v1/functions/{name}:invoke"]["post"]["operationId"],
        "invokeFunctionSync"
    );
}
