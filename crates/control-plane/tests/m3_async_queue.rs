#![cfg(feature = "async-queue")]

mod common;

#[allow(dead_code)]
#[path = "support/kubernetes_http_fixture.rs"]
mod scripted_http;

#[path = "../../../platform/modules/async-queue/tests/http/queue.rs"]
mod queue;
