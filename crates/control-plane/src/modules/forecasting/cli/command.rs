pub(super) const COMMAND: super::Entry = (
    "forecast",
    "forecast trace get | trace replace --revision N FILE",
    parse,
);
use super::{Request, document};
use crate::CliError;
use reqwest::Method;

pub(super) fn parse(args: &[String]) -> Result<Request, CliError> {
    match args {
        [area, operation] if area == "trace" && operation == "get" => {
            Ok(Request::new(Method::GET, "v1/admin/forecasting/trace"))
        }
        [area, operation, rest @ ..] if area == "trace" && operation == "replace" => {
            let mut revision = None;
            let mut file = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--revision" if revision.is_none() => {
                        i += 1;
                        let raw = rest.get(i).ok_or_else(|| {
                            CliError::Usage("Missing value for '--revision'".into())
                        })?;
                        let value =
                            raw.parse::<i64>().ok().filter(|v| *v >= 0).ok_or_else(|| {
                                CliError::Usage("--revision must be zero or greater".into())
                            })?;
                        revision = Some(value);
                    }
                    value if value.starts_with('-') => {
                        return Err(CliError::Usage(format!("Unknown option: '{value}'")));
                    }
                    value if file.is_none() => file = Some(value),
                    _ => return Err(CliError::Usage("Unexpected forecast arguments".into())),
                }
                i += 1;
            }
            let revision = revision
                .ok_or_else(|| CliError::Usage("Missing required option: '--revision'".into()))?;
            let file = file.ok_or_else(|| CliError::Usage("Missing forecast trace file".into()))?;
            let bytes = document(file)?;
            Ok(Request::new(Method::PUT, "v1/admin/forecasting/trace")
                .bytes(bytes)
                .header("If-Match", revision.to_string()))
        }
        _ => Err(CliError::Usage("Invalid forecast command arguments".into())),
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
