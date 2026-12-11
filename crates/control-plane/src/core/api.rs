//! Workload observations owned by the core capacity registry.

/// The fixed per-door admission observations. Each array is indexed by
/// `InvocationKind`: index 0 is sync, index 1 is async. These six counters are
/// present in every build; the core emits async path zeros even though its
/// async route is unavailable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QueueCounters {
    pub(crate) admitted: [u64; 2],
    pub(crate) refused: [u64; 2],
    pub(crate) replayed: [u64; 2],
}

/// Bounded observation of one current active capacity generation. Unowned
/// entries are included so a gauge name already present in the engine's
/// reservation map can be interpreted, but only lifecycle-owned entries emit
/// counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueueFunctionSnapshot {
    pub(crate) lifecycle_owned: bool,
    pub(crate) in_flight: usize,
    pub(crate) effective: i32,
    pub(crate) can_dispatch: bool,
    pub(crate) counters: QueueCounters,
}

/// Read-only observation of the capacity authority for metrics consumers.
pub(crate) trait WorkloadMetricsSource {
    fn queue_metric_snapshot(&self) -> std::collections::BTreeMap<String, QueueFunctionSnapshot>;
}

/// Bounded catalog projection for observers such as P2P discovery.
#[cfg(any(test, feature = "p2p-membership-preview"))]
pub(crate) trait FunctionCatalogView {
    fn catalog_failed(&self) -> bool;

    fn node_catalog_projection<T>(
        &self,
        limit: usize,
        project: impl FnMut(&nanofaas_protocol::FunctionResponse) -> T,
    ) -> Option<Vec<T>>;
}
