//! Namespace and management metrics contract for runtime configuration.

use crate::timer::TimerSnapshot;

pub(crate) const CONTROL_PLANE: &str = "control-plane";
#[cfg(feature = "sync-queue")]
pub(crate) const SYNC_QUEUE: &str = "sync-queue";
pub(crate) const METRIC_NAMESPACES: &[&str] = &[
    CONTROL_PLANE,
    "scheduler",
    #[cfg(feature = "sync-queue")]
    SYNC_QUEUE,
    #[cfg(feature = "forecasting")]
    "forecasting",
];
pub(crate) type NamespaceUpdates = [[u64; 2]; METRIC_NAMESPACES.len()];

pub(crate) struct MetricsSnapshot {
    pub(crate) revision: i64,
    pub(crate) updates: NamespaceUpdates,
    pub(crate) timer: TimerSnapshot,
}

impl MetricsSnapshot {
    pub(crate) const EMPTY: Self = Self {
        revision: 0,
        updates: [[0; 2]; METRIC_NAMESPACES.len()],
        timer: TimerSnapshot {
            count: 0,
            sum_nanos: 0,
            max_nanos: 0,
            buckets: None,
        },
    };
}
