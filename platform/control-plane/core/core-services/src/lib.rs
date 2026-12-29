//! Shared application services without control-plane host dependencies.

pub mod atomic_file;
#[cfg(feature = "bounded-json")]
pub mod bounded_json;
#[cfg(feature = "module-records")]
pub mod module_records;
pub mod text_charset;

#[path = "../api/mod.rs"]
pub mod api;
