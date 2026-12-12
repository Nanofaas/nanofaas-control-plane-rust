#[path = "../api/mod.rs"]
pub mod api;

#[cfg(feature = "server")]
mod server;

#[cfg(feature = "server")]
pub use server::{apply, scale, supports};

#[cfg(feature = "cli")]
#[path = "../cli/mod.rs"]
pub mod cli;
