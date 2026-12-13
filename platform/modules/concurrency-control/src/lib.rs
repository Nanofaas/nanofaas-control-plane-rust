#[path = "../api/mod.rs"]
pub mod api;
#[cfg(feature = "server")]
mod controller;
#[cfg(feature = "server")]
pub use controller::allocate;
#[cfg(feature = "cli")]
#[path = "../cli/mod.rs"]
pub mod cli;
#[cfg(feature = "server")]
pub mod governor;
