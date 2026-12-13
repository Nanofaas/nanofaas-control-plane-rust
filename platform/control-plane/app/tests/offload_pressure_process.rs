//! Verify ordinary pressure offload using real control-plane processes.
#![cfg(all(unix, feature = "ordinary-offload-preview"))]

mod common;

include!("../../../modules/offload/tests/http/offload_pressure_process.rs");
