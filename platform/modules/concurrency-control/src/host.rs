//! Adapter for direct Cargo feature builds.
#[path = "../api/mod.rs"]
pub mod api;
#[path = "controller.rs"]
mod controller;
pub use controller::allocate;
pub mod governor;
