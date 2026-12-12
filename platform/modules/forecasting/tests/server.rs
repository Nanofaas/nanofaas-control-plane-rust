#![cfg(feature = "server")]
use nanofaas_forecasting::{
    api::HoltWeights,
    forecast_model::{TrendModel, estimate},
};
#[test]
fn holt_projects_the_next_window() {
    let model = TrendModel::Holt(HoltWeights {
        level: 1.0,
        trend: 1.0,
        damping: 1.0,
    });
    assert_eq!(estimate(&[1., 2., 3., 4.], model, 10, 0, 10), Some(5.));
}
