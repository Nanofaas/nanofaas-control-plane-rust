#![cfg(feature = "cli")]
use nanofaas_forecasting::cli::{Trace, parse};
#[test]
fn revision_is_required_for_replace() {
    let args = ["trace", "replace", "--revision", "2", "trace.json"].map(String::from);
    assert_eq!(
        parse(&args),
        Ok(Trace::Replace {
            revision: 2,
            file: "trace.json"
        })
    );
    assert!(parse(&args[..2]).is_err());
}
