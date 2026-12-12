#[test]
fn api_identifies_the_example_module() {
    assert_eq!(nanofaas_external_autoscaler::api::MODULE_ID, "autoscaler");
}
