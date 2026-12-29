#[test]
fn retry_backoff_rejects_an_inverted_range() {
    use nanofaas_execution_runtime::api::{RetryBackoff, RetryBackoffError};
    use std::time::Duration;
    assert_eq!(
        RetryBackoff::new(Duration::from_secs(2), Duration::from_secs(1)).unwrap_err(),
        RetryBackoffError::InvalidDurations
    );
}
