//! Adapter for direct Cargo feature builds.
#[path = "../api/mod.rs"]
pub mod api;
#[path = "controller.rs"]
mod controller;
pub use controller::allocate;
#[path = "governor.rs"]
pub mod governor;
