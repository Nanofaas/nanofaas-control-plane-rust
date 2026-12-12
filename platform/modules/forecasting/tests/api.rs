use nanofaas_forecasting::api::{ForecastEstimate, ForecastStatus};
#[test]
fn missing_is_distinct_from_zero_demand() {
    let estimate = ForecastEstimate {
        status: ForecastStatus::Missing,
        rate: None,
        revision: 0,
        produced_at: None,
    };
    assert_ne!(estimate.status, ForecastStatus::Available);
    assert_eq!(estimate.rate, None);
}
