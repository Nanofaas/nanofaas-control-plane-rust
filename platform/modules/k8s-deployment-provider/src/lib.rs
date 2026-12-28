#[path = "../api/mod.rs"]
pub mod api;
#[cfg(feature = "cli")]
#[path = "../cli/mod.rs"]
pub mod cli;
#[cfg(feature = "server")]
mod kubernetes_bootstrap;
#[cfg(feature = "server")]
mod kubernetes_client;
#[cfg(feature = "server")]
mod kubernetes_endpoints;
#[cfg(feature = "server")]
mod kubernetes_exec;
#[cfg(feature = "server")]
pub mod kubernetes_provider;
#[cfg(feature = "server")]
mod kubernetes_resource_manager;
#[cfg(feature = "server")]
pub mod kubernetes_resources;
#[cfg(feature = "server")]
pub mod kubernetes_retry;
#[cfg(feature = "server")]
mod kubernetes_usage;

#[cfg(all(test, feature = "server"))]
use nanofaas_execution_runtime::deployment as deployment_result;

#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_bootstrap.rs"]
mod kubernetes_bootstrap_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_endpointslice_watch.rs"]
mod kubernetes_endpointslice_watch_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_environment_update.rs"]
mod kubernetes_environment_update_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../../../../platform/control-plane/app/tests/support/kubernetes_http_fixture.rs"]
mod kubernetes_http_fixture;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_image_inventory.rs"]
mod kubernetes_image_inventory_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_management_retries.rs"]
mod kubernetes_management_retries_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_resource_manager.rs"]
mod kubernetes_resource_manager_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_resource_operations.rs"]
mod kubernetes_resource_operations_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_shared_token_client.rs"]
mod kubernetes_shared_token_client_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_usage.rs"]
mod kubernetes_usage_tests;
#[cfg(all(test, feature = "server"))]
#[path = "../tests/support/kubernetes_watch_pacing.rs"]
mod kubernetes_watch_pacing_tests;
