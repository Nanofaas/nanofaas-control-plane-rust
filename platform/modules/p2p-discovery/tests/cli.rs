#![cfg(feature = "cli")]
use nanofaas_p2p_discovery::cli::{Method, parse};

#[test]
fn cli_builds_real_admin_requests_and_validates_inputs() {
    let args = ["peers", "mode", "node/a", "FORCE_ACTIVE"].map(str::to_owned);
    let request = parse(&args).unwrap();
    assert_eq!(request.method, Method::Put);
    assert_eq!(request.path, "v1/admin/p2p/peers/node%2Fa");
    assert_eq!(request.body.unwrap()["mode"], "FORCE_ACTIVE");
    assert!(parse(&["state", "set", "BOGUS"].map(str::to_owned)).is_err());
}

#[test]
fn both_cli_entrypoints_preserve_their_diagnostics() {
    use nanofaas_p2p_discovery::cli::parse_direct;
    use serde_json::json;

    let patch = ["config", "patch", "{\"maxNeighbors\":4}"].map(String::from);
    let request = parse(&patch).unwrap();
    assert_eq!(request.method, Method::Patch);
    assert_eq!(request.body, Some(json!({"maxNeighbors":4})));

    let invalid = ["config", "patch", "[]"].map(String::from);
    assert_eq!(
        parse(&invalid).unwrap_err().0,
        "Invalid p2p command arguments"
    );
    assert_eq!(
        parse_direct(&invalid, str::to_owned).unwrap_err().0,
        "Config patch must be a JSON object."
    );
    let id = ["info", "peer", "node~a*b"].map(String::from);
    assert_eq!(
        parse(&id).unwrap().path,
        "v1/admin/p2p/peers/node~a%2Ab/information"
    );
    assert_eq!(
        parse_direct(&id, |_| "node%7Ea*b".into()).unwrap().path,
        "v1/admin/p2p/peers/node%7Ea*b/information"
    );
}
