#[test]
fn execution_mode_retains_the_public_wire_name() {
    use nanofaas_protocol::api::ExecutionMode;
    assert_eq!(
        serde_json::to_string(&ExecutionMode::External).unwrap(),
        r#""EXTERNAL""#
    );
}
