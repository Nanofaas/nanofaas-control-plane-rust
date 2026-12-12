//! Real HTTP queue metrics: four workload gauges, six path counters and the
//! scheduler-active gauge, with BASIC/SOAK filtering, lifecycle and escaped
//! labels.
#![cfg(feature = "async-queue")]

mod common;

include!("../../../platform/modules/async-queue/tests/http/m3_queue_metrics.rs");
