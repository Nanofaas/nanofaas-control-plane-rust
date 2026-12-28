//! What the replicas of a function use, as a provider reports it.

use std::time::SystemTime;

/// What one replica has used.
#[derive(Debug, Clone, PartialEq)]
pub struct ReplicaUsage {
    /// Changes when the replica is replaced, not when it restarts.
    pub replica_id: String,
    /// When it was measured, which may be well before it was asked for.
    pub at: SystemTime,
    /// Since the replica started: it goes back to zero at a restart.
    pub cpu_seconds: f64,
    /// In use, without the file cache the kernel can drop at once.
    pub memory_bytes: u64,
}

/// What the replicas of a function use.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FunctionUsage {
    /// The ones that were read.
    pub replicas: Vec<ReplicaUsage>,
    /// Why some are missing, for a person to read. `None` when every one was read, even if
    /// there is none.
    pub missing: Option<String>,
}

impl FunctionUsage {
    pub fn unavailable(reason: impl Into<String>) -> Self {
        Self {
            replicas: Vec::new(),
            missing: Some(reason.into()),
        }
    }
}
