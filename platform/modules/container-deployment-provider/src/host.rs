//! Adapter for direct Cargo feature builds.
#![allow(
    dead_code,
    reason = "Direct features use the subset needed by the host"
)]
#[path = "../api/mod.rs"]
pub mod api;
#[path = "container_names.rs"]
pub mod container_names;

#[path = "cgroup_usage.rs"]
pub mod cgroup_usage;
#[path = "cli_container.rs"]
pub mod cli_container;
#[path = "container_cleanup.rs"]
pub mod container_cleanup;
#[path = "docker_engine.rs"]
pub mod docker_engine;
#[path = "docker_lifecycle.rs"]
pub mod docker_lifecycle;
#[path = "docker_provider.rs"]
pub mod docker_provider;
#[path = "docker_runtime.rs"]
pub mod docker_runtime;
