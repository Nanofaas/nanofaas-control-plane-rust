use nanofaas_runtime_config::cli::parse_yaml;

#[test]
fn cli_parses_values_and_optional_revision() {
    let input = parse_yaml(b"expectedRevision: 7\nvalues:\n  rateMaxPerSecond: 2\n").unwrap();
    assert_eq!(input.expected_revision, Some(7));
    assert_eq!(input.values["rateMaxPerSecond"], 2);
    assert!(parse_yaml(b"[]").is_err());
}
