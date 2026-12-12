//! Reusable CLI contract for the build-metadata HTTP extension.

pub const COMMAND: &str = "build-metadata";
pub const USAGE: &str = "Usage: nanofaas build-metadata";
pub const REQUEST_PATH: &str = "modules/build-metadata";

pub fn validate_arguments(args: &[String]) -> Result<(), &'static str> {
    if args.is_empty() { Ok(()) } else { Err(USAGE) }
}
