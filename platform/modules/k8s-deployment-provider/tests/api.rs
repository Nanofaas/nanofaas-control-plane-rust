use nanofaas_k8s_deployment_provider::api::BuildError;
#[test]
fn distinct_resource_errors() {
    assert_ne!(BuildError::CpuPrecision, BuildError::CpuQuantity);
}
