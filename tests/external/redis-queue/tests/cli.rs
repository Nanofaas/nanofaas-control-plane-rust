#[test]
fn cli_registers_no_commands() {
    assert!(nanofaas_redis_queue::cli::COMMANDS.is_empty());
}
