#[test]
fn generation_requires_a_positive_id() {
    use nanofaas_core_api::api::generation::FunctionGeneration;
    assert!(FunctionGeneration::new("x", 0).is_err());
    assert_eq!(FunctionGeneration::new("x", 1).unwrap().id, 1);
}
