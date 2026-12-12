#![cfg(feature = "cli")]
#[test]
fn only_invoke_has_rejection_diagnostics() {
    for operation in ["invoke", "enqueue"] {
        let called = std::cell::Cell::new(false);
        nanofaas_sync_queue::cli::rejected(operation, |header| {
            assert_eq!(header, "X-Queue-Reject-Reason");
            called.set(true);
        });
        assert_eq!(called.get(), operation == "invoke");
    }
}
