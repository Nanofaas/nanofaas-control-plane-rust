#![cfg(feature = "cli")]

use nanofaas_build_metadata::cli;

#[test]
fn cli_extension_has_a_stable_command_and_request_contract() {
    assert_eq!(cli::COMMAND, "build-metadata");
    assert_eq!(cli::REQUEST_PATH, "modules/build-metadata");
    assert_eq!(cli::validate_arguments(&[]), Ok(()));
    assert_eq!(
        cli::validate_arguments(&["--unexpected".to_string()]),
        Err(cli::USAGE)
    );
}
