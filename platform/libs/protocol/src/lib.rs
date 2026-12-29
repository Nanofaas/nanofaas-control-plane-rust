//! Wire types shared by the control plane and its future clients.
//!
//! These types mirror the public JSON shapes of the Java control plane.
//! Shared scalar decoding lives here. Callers own domain validation and storage.

pub mod java_duration;
pub mod java_integer;

#[path = "../api/mod.rs"]
pub mod api;
pub use api::*;
