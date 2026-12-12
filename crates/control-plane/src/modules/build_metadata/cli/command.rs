pub(super) const COMMAND: super::Entry = ("build-metadata", "build-metadata", |args| {
    if !args.is_empty() {
        return Err(CliError::Usage("Usage: nanofaas build-metadata".into()));
    }
    Ok(Request::new(Method::GET, "modules/build-metadata"))
});
use super::{CliError, Method, Request};
