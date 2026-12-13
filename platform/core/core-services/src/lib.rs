//! Shared application services without control-plane host dependencies.

pub mod atomic_file;
#[cfg(feature = "bounded-json")]
pub mod bounded_json;
pub mod text_charset;
