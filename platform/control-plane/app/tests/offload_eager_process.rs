//! Verify the ordinary offload HTTP hop between two local processes.
#![cfg(all(unix, feature = "ordinary-offload-preview"))]

mod common;

include!("../../../modules/offload/tests/http/offload_eager_process.rs");
