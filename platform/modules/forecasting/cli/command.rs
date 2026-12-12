#[cfg(not(composed_modules))]
#[path = "mod.rs"]
mod trace;
#[cfg(composed_modules)]
use nanofaas_forecasting::cli as trace;
pub(super) const COMMAND: super::Entry = (
    "forecast",
    "forecast trace get | trace replace --revision N FILE",
    parse,
);
use super::{Request, document};
use crate::CliError;
use reqwest::Method;

pub(super) fn parse(args: &[String]) -> Result<Request, CliError> {
    match trace::parse(args).map_err(CliError::Usage)? {
        trace::Trace::Get => Ok(Request::new(Method::GET, trace::PATH)),
        trace::Trace::Replace { revision, file } => Ok(Request::new(Method::PUT, trace::PATH)
            .bytes(document(file)?)
            .header("If-Match", revision.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn trace_get_is_a_get_request() {
        let args = vec!["trace".into(), "get".into()];
        let req = parse(&args).unwrap();
        assert_eq!(req.method, Method::GET);
        assert_eq!(req.path, "v1/admin/forecasting/trace");
    }
}
