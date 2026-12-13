//! Shared runtime resources and measurements.
pub mod caffeine_expiry;
#[cfg(feature = "child-process")]
pub mod child_process;
pub mod container_env;
pub mod cpu_quantity;
#[cfg(feature = "deployment")]
pub mod deployment;
pub mod idempotency;
#[cfg(feature = "managed-replica-pool")]
pub mod managed_replica_pool;
pub mod rate;
pub mod retry;
pub mod timer;
