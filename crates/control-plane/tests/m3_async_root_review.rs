//! Independent HTTP regressions for async queue ownership and settlement.
#![cfg(feature = "async-queue")]
mod common;

include!("../../../platform/modules/async-queue/tests/http/m3_async_root_review.rs");
