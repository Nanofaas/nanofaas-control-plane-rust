#[test]
fn cli_registers_no_commands() {
    assert!(nanofaas_external_autoscaler::cli::COMMANDS.is_empty());
}
