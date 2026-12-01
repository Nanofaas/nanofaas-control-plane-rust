pub mod api;
#[cfg(feature = "build-metadata")]
pub mod build_metadata;
pub mod config;
// Task 3a binding store; Task 3b wires it into `InvocationShared` and removes
// the temporary `dead_code` allowance inside the module.
pub(crate) mod idempotency;
pub mod invocation;
pub mod management;
pub mod openapi;
pub mod registry;
pub mod resolve;
pub mod retry;
pub mod server;
pub mod state;

pub use api::router;
pub use config::{Config, ConfigError};
pub use invocation::InvocationSnapshot;
pub use management::management_router;
pub use registry::RegistryStats;
pub use server::{bind_listeners, serve_with_shutdown};
pub use state::AppState;
