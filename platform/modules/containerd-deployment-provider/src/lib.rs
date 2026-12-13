#[path = "../api/mod.rs"]
pub mod api;
#[cfg(feature = "cli")]
#[path = "../cli/mod.rs"]
pub mod cli;
#[cfg(all(feature = "server", target_os = "linux"))]
pub mod containerd_cni;
#[cfg(all(feature = "server", target_os = "linux"))]
pub mod containerd_cni_attachment;
#[cfg(all(feature = "server", target_os = "linux"))]
pub mod containerd_cni_lifecycle;
#[cfg(all(feature = "server", target_os = "linux"))]
pub mod containerd_lifecycle;
#[cfg(feature = "server")]
pub mod containerd_recovery;
#[cfg(all(feature = "server", target_os = "linux"))]
pub mod containerd_replica;
#[cfg(all(feature = "server", target_os = "linux"))]
pub mod containerd_resources;

#[cfg(all(test, feature = "server", target_os = "linux"))]
#[path = "../../../../platform/control-plane/app/tests/support/kubernetes_http_fixture.rs"]
mod kubernetes_http_fixture;
