//! Blocking local storage for trusted modules on a single control plane.

use std::{fmt, io};

pub const MAX_RECORD_BYTES: usize = 1 << 20;
pub const MAX_RECORDS: usize = 1024;

#[derive(Debug)]
pub enum RecordStoreError {
    /// Validation, capacity or read error.
    Io(io::Error),
    /// Publication failed. The previous value is intact.
    NotCommitted(io::Error),
    /// The update is visible but syncing its directory failed. Reconcile before retrying.
    CommitUncertain(io::Error),
}

impl From<io::Error> for RecordStoreError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl fmt::Display for RecordStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => e.fmt(f),
            Self::NotCommitted(e) => write!(f, "record update not committed: {e}"),
            Self::CommitUncertain(e) => write!(f, "record update durability uncertain: {e}"),
        }
    }
}

impl std::error::Error for RecordStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) | Self::NotCommitted(e) | Self::CommitUncertain(e) => Some(e),
        }
    }
}

/// Each module owns a namespace. Call outside the async reactor, e.g. via spawn_blocking.
/// Names start with a lowercase ASCII letter or digit and permit '-' and '_'.
/// Namespaces allow 64 characters. Keys allow 128 characters and also permit dots.
pub trait ModuleRecordStore: Send + Sync {
    /// Atomically replace one value, even when the namespace is full.
    fn put(&self, namespace: &str, key: &str, value: &[u8]) -> Result<(), RecordStoreError>;
    /// An absent key returns None. Empty bytes are a valid value.
    fn get(&self, namespace: &str, key: &str) -> Result<Option<Vec<u8>>, RecordStoreError>;
    /// Return true only if a record was removed.
    fn delete(&self, namespace: &str, key: &str) -> Result<bool, RecordStoreError>;
    /// Return keys in ascending order without loading values.
    fn list(&self, namespace: &str) -> Result<Vec<String>, RecordStoreError>;
}
