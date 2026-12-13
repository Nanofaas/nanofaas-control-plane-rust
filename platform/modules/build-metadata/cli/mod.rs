//! Reusable CLI contract for the build-metadata HTTP extension.

mod client;
mod command;

pub use client::{REQUEST_PATH, ResponseKind, response_kind};
pub use command::{COMMAND, USAGE, validate_arguments};
