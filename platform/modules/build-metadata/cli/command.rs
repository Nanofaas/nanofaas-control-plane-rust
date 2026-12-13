pub const COMMAND: &str = "build-metadata";
pub const USAGE: &str = "Usage: nanofaas build-metadata";

pub fn validate_arguments(args: &[String]) -> Result<(), &'static str> {
    if args.is_empty() { Ok(()) } else { Err(USAGE) }
}
