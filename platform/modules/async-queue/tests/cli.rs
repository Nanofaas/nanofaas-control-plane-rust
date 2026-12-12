#![cfg(feature = "cli")]
#[test]
fn enqueue_help_names_the_command() {
    assert!(nanofaas_async_queue::cli::HELP_ENQUEUE.starts_with("Usage: nanofaas enqueue "));
}
