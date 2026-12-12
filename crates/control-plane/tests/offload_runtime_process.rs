//! Exercise the private manual offload entry point through the real binary.
#![cfg(all(unix, offload_one_shot))]

mod common;

include!("../../../platform/modules/offload/tests/http/offload_runtime_process.rs");
