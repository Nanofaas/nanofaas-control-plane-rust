//! The single Caffeine 3.3.1 variable-expiry horizon.
//!
//! `BoundedLocalCache.MAXIMUM_EXPIRY` is `Long.MAX_VALUE >> 1` nanoseconds.
//! Caffeine caps every variable-expiration duration (`Expiry.creating` and
//! custom `Expiry`) to that horizon before adding it to the ticker value.
//! NanoFaaS uses variable expiry for retained outcomes and idempotency
//! bindings, so both share this cap. Fixed `expireAfterWrite` (the in-flight
//! execution lifetime) does not use it and is not capped here.
//!
//! This is a single source-defined retention bound, not a Caffeine port or a
//! general duration framework.

use std::time::Duration;

/// `Long.MAX_VALUE >> 1` nanoseconds, the Caffeine 3.3.1 variable-expiry
/// horizon (about 146 years). Derived from the actual 3.3.1 source; the
/// committed `expiry-horizon-results.tsv` confirms the boundary.
pub(crate) const MAXIMUM_VARIABLE_EXPIRY: Duration = Duration::new(4_611_686_018, 427_387_903);

/// Caps a variable-expiry retention to Caffeine's horizon.
pub(crate) fn capped_variable_expiry(retention: Duration) -> Duration {
    retention.min(MAXIMUM_VARIABLE_EXPIRY)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caps_at_the_caffeine_variable_expiry_horizon() {
        assert_eq!(
            MAXIMUM_VARIABLE_EXPIRY,
            Duration::from_nanos((i64::MAX as u64) >> 1)
        );
        assert_eq!(
            capped_variable_expiry(Duration::from_nanos((i64::MAX as u64) >> 1)),
            MAXIMUM_VARIABLE_EXPIRY
        );
        assert_eq!(
            capped_variable_expiry(
                Duration::from_nanos((i64::MAX as u64) >> 1) - Duration::from_nanos(1)
            ),
            Duration::from_nanos((i64::MAX as u64) >> 1) - Duration::from_nanos(1)
        );
        assert_eq!(
            capped_variable_expiry(Duration::from_secs(u64::MAX)),
            MAXIMUM_VARIABLE_EXPIRY
        );
        assert_eq!(
            capped_variable_expiry(Duration::from_secs(5 * 60)),
            Duration::from_secs(5 * 60)
        );
    }
}
