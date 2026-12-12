#![cfg(feature = "cli")]
#[test]
fn no_additional_commands() {
    assert!(nanofaas_concurrency_control::cli::COMMANDS.is_empty());
}
