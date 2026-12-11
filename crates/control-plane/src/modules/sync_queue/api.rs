//! Sync admission decisions and mutable queue settings.

/// Java `SyncQueueRejectReason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncQueueRejectReason {
    Depth,
    EstWait,
    Timeout,
}

impl SyncQueueRejectReason {
    /// Index into the fixed reason-counter cells: DEPTH, EST_WAIT, TIMEOUT.
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Depth => 0,
            Self::EstWait => 1,
            Self::Timeout => 2,
        }
    }

    /// Lowercase label shared by the `sync_queue_rejected_by_reason_total`
    /// series and the `X-Queue-Reject-Reason` header.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Depth => "depth",
            Self::EstWait => "est_wait",
            Self::Timeout => "timeout",
        }
    }
}

/// One rejected sync admission, carrying the runtime retry hint observed at
/// rejection time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncQueueRejection {
    pub reason: SyncQueueRejectReason,
    pub retry_after_seconds: i32,
}

/// The five mutable runtime settings, read and replaced as one snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SyncQueueRuntimeSettings {
    pub(crate) enabled: bool,
    pub(crate) admission_enabled: bool,
    pub(crate) max_estimated_wait_nanos: i128,
    pub(crate) max_queue_wait_nanos: i128,
    pub(crate) retry_after_seconds: i32,
}

/// Runtime settings are read and replaced as a coherent snapshot.
pub(crate) trait SyncQueueConfiguration {
    fn runtime_snapshot(&self) -> SyncQueueRuntimeSettings;

    #[cfg(feature = "runtime-config")]
    fn replace_runtime_settings(&self, settings: SyncQueueRuntimeSettings);
}
