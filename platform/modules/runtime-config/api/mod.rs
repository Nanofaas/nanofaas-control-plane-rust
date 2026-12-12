//! Namespace and management metrics contract for runtime configuration.

use nanofaas_execution_runtime::timer::TimerSnapshot;

pub const CONTROL_PLANE: &str = "control-plane";
#[cfg(feature = "sync-queue")]
pub const SYNC_QUEUE: &str = "sync-queue";
pub const METRIC_NAMESPACES: &[&str] = &[
    CONTROL_PLANE,
    "scheduler",
    #[cfg(feature = "sync-queue")]
    SYNC_QUEUE,
    #[cfg(feature = "forecasting")]
    "forecasting",
];
pub type NamespaceUpdates = [[u64; 2]; METRIC_NAMESPACES.len()];

pub struct MetricsSnapshot {
    pub revision: i64,
    pub updates: NamespaceUpdates,
    pub timer: TimerSnapshot,
}

impl MetricsSnapshot {
    pub const EMPTY: Self = Self {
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
