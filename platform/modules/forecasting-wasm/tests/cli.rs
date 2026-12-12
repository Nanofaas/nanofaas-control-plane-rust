use nanofaas_forecasting_wasm::cli;

#[test]
fn cli_extension_is_an_explicit_no_op() {
    assert!(cli::COMMANDS.is_empty());
}
