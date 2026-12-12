pub(super) const COMMAND: super::Entry = (
    super::build_metadata_cli::COMMAND,
    super::build_metadata_cli::USAGE,
    |args| {
        super::build_metadata_cli::validate_arguments(args)
            .map_err(|message| CliError::Usage(message.into()))?;
        Ok(Request::new(
            Method::GET,
            super::build_metadata_cli::REQUEST_PATH,
        ))
    },
);
use super::{CliError, Method, Request};
