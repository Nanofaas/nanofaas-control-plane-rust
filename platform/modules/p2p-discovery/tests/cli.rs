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
