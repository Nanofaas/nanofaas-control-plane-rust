//! Real local coverage for the optional concurrency-control module. Component
//! formula oracles live in `platform/modules/concurrency-control/src/controller.rs`; these tests use the
//! actual registry, capacity authority, timers and queue engine.
#![cfg(feature = "concurrency-control")]

mod common;

include!("../../../modules/concurrency-control/tests/http/m3_concurrency_control.rs");
