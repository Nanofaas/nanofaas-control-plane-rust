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

#[test]
fn trace_requests_carry_the_route_and_revision_header() {
    use nanofaas_forecasting::cli::request;

    let get = ["trace", "get"].map(String::from);
    let parsed = request(&get).unwrap();
    assert_eq!(parsed.path, "v1/admin/forecasting/trace");
    assert!(parsed.replace.is_none());

    let replace = ["trace", "replace", "--revision", "2", "trace.json"].map(String::from);
    let replacement = request(&replace).unwrap().replace.unwrap();
    assert_eq!(replacement.file, "trace.json");
    assert_eq!(replacement.header, ("If-Match", "2".into()));
}
