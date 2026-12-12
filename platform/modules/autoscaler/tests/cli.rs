#![cfg(feature = "cli")]
#[test]
fn no_additional_commands() {
    assert!(nanofaas_autoscaler::cli::COMMANDS.is_empty());
}
