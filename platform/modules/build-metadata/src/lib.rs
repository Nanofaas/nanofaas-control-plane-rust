#[path = "../api/mod.rs"]
pub mod api;

#[cfg(feature = "server")]
#[path = "server.rs"]
pub mod server;

#[cfg(feature = "server")]
pub use server::{BuildMetadata, MetadataSources, describe, metadata};

#[cfg(feature = "cli")]
#[path = "../cli/mod.rs"]
pub mod cli;
