use crate::kubernetes_provider::Provider;
use crate::kubernetes_client::Client;
use crate::docker_lifecycle::DockerLifecycle;
use crate::docker_engine::Engine;
use crate::docker_runtime::DockerRuntime;
use crate::containerd_lifecycle::{ContainerdConfig, from_settings as configure_containerd};
use crate::containerd_recovery::AttemptRecord;
pub use crate::containerd_lifecycle::ContainerdConfig as ExposedConfig;
pub struct Owner;

fn bootstrap() {
    let _ = configure_containerd();
}
