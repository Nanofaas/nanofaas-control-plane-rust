#![cfg(feature = "async-queue")]

mod common;

#[path = "support/kubernetes_http_fixture.rs"]
mod scripted_http;

#[path = "../../../modules/async-queue/tests/http/queue.rs"]
mod queue;
