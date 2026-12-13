mod client;
mod command;

pub use client::{OPERATION, request_path, response_error};
#[allow(unused_imports)] // Also exposed for callers that inspect the contract.
pub use command::check_available;
pub use command::run;

pub const HELP_ENQUEUE: &str = "\
Usage: nanofaas enqueue <name> -d <data> [options]

Options:
  -d, --data <data>          JSON payload, @file, or @- for stdin (required).
  --metadata KEY=VALUE       Request metadata (repeatable).
  --trace-id <id>            X-Trace-Id header.
  --idempotency-key <key>    Idempotency-Key header.
  --endpoint <url>           Control-plane base URL.
  --config <path>            Config file.
";
