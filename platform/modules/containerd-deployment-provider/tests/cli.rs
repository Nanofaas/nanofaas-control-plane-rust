#![cfg(feature = "cli")]
#[test]
fn no_additional_commands() {
    assert!(nanofaas_containerd_deployment_provider::cli::COMMANDS.is_empty());
}
