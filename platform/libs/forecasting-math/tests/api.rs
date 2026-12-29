#[test]
fn zero_weight_uses_the_damped_projection() {
    let weights = nanofaas_forecasting_math::api::HoltWeights {
        level: 0.0,
        trend: 0.0,
        damping: 0.5,
    };
    assert_eq!(weights.update(4.0, 2.0, 100.0), (5.0, 1.0));
}
