#[test]
fn simulated_scaler_bounds_target_replicas() {
    assert!(nanofaas_external_autoscaler::supports(
        nanofaas_core_api::scheduling::StrategyKind::External("redis-queue")
    ));
    assert_eq!(nanofaas_external_autoscaler::scale("demo", 0), 1);
    assert_eq!(nanofaas_external_autoscaler::scale("demo", 7), 3);
}
