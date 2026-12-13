//! P2P administrative command requests, independent of any HTTP client.
mod command;

pub use command::{COMMAND, Method, ParseError, Request, USAGE, parse_direct};

#[allow(unused_imports)] // The standalone crate exposes the recipe-facing parser.
pub use command::parse;
