use nanofaas_runtime_config::cli::parse_yaml;

#[test]
fn cli_parses_values_and_optional_revision() {
    let input = parse_yaml(b"expectedRevision: 7\nvalues:\n  rateMaxPerSecond: 2\n").unwrap();
    assert_eq!(input.expected_revision, Some(7));
    assert_eq!(input.values["rateMaxPerSecond"], 2);
    assert!(parse_yaml(b"[]").is_err());
}

#[test]
fn response_errors_keep_conflict_and_validation_details() {
    use nanofaas_runtime_config::cli::{ResponseError, response};

    let Err(ResponseError::Http(Some(conflict))) = response(409, br#"{"currentRevision":42}"#)
    else {
        panic!("missing runtime configuration conflict diagnostic")
    };
    assert!(conflict.contains("current revision is 42"));
    assert_eq!(
        response(422, br#"{"errors":["invalid value","missing field"]}"#),
        Err(ResponseError::Http(Some(
            "Runtime configuration is invalid: invalid value; missing field".into()
        )))
    );
    assert_eq!(response(200, b""), Err(ResponseError::Json));
    assert_eq!(response(500, b""), Err(ResponseError::Http(None)));
}
