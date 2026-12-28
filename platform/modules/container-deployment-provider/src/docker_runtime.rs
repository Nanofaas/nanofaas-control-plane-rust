//! Runtime operations shared by the managed Docker replica lifecycle.

use std::fmt;
use std::sync::Arc;

use nanofaas_execution_runtime::usage::ReplicaUsage;
use nanofaas_protocol::ResourceSpec;

use super::cli_container::{CliContainerRuntime, CliError, CliRunSpec};
use super::container_names::{ContainerHandle, InspectedConfig, OwnedReplica};
use super::docker_engine::{
    DockerEngineClient, DockerEngineError, ReplicaAddressing, RunContainerSpec,
};

pub const DOCKER_IMAGE_INVENTORY_BYTES: usize = 300 * 1024;

#[derive(Clone)]
pub enum DockerRuntime {
    Engine(DockerEngineClient),
    Cli(Arc<CliContainerRuntime>),
}

impl From<DockerEngineClient> for DockerRuntime {
    fn from(engine: DockerEngineClient) -> Self {
        Self::Engine(engine)
    }
}

pub enum RuntimeError {
    Engine(DockerEngineError),
    Cli(CliError),
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Engine(error) => error.fmt(formatter),
            Self::Cli(error) => error.fmt(formatter),
        }
    }
}

impl RuntimeError {
    pub fn failed_start_id(&self) -> Option<&str> {
        match self {
            Self::Engine(DockerEngineError::StartFailed { id, .. }) => Some(id),
            Self::Cli(CliError::StartFailed { id, .. }) => Some(id),
            _ => None,
        }
    }
}

impl DockerRuntime {
    pub async fn image_inventory(
        &self,
        timeout: std::time::Duration,
        limit: usize,
    ) -> Result<
        nanofaas_execution_runtime::deployment::ImageInventorySnapshot,
        nanofaas_execution_runtime::deployment::ImageInventoryError,
    > {
        use nanofaas_execution_runtime::deployment::{ImageInventoryKind, ImageInventorySnapshot};
        let entries = match self {
            Self::Engine(engine) => engine.image_inventory(timeout, limit).await?,
            Self::Cli(cli) => cli.image_inventory(timeout, limit).await?,
        };
        Ok(ImageInventorySnapshot {
            kind: ImageInventoryKind::LocalEngine,
            collected_at: std::time::SystemTime::now(),
            entries,
        })
    }

    pub fn cli_adapter(&self) -> Option<&std::ffi::OsStr> {
        match self {
            Self::Engine(_) => None,
            Self::Cli(cli) => Some(cli.executable()),
        }
    }

    pub async fn ensure_image(&self, image: &str) -> Result<(), RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .ensure_image(image)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli.ensure_image(image).await.map_err(RuntimeError::Cli),
        }
    }

    pub async fn create_container(
        &self,
        spec: RunContainerSpec,
    ) -> Result<ContainerHandle, RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .create_container(&spec)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli
                .create_container(&cli_spec(spec)?)
                .await
                .map_err(RuntimeError::Cli),
        }
    }

    pub async fn start_container(&self, handle: &ContainerHandle) -> Result<(), RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .start_container(handle)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli
                .start_container(&handle.id)
                .await
                .map_err(RuntimeError::Cli),
        }
    }

    pub async fn run_container(
        &self,
        spec: RunContainerSpec,
    ) -> Result<ContainerHandle, RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .run_container(&spec)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => {
                let handle = cli
                    .create_container(&cli_spec(spec)?)
                    .await
                    .map_err(RuntimeError::Cli)?;
                if let Err(source) = cli.start_container(&handle.id).await {
                    return Err(RuntimeError::Cli(CliError::StartFailed {
                        id: handle.id,
                        source: Box::new(source),
                    }));
                }
                Ok(handle)
            }
        }
    }

    pub async fn list_owned(
        &self,
        function_label: &str,
        saved_prefix: &str,
        addressing: &ReplicaAddressing,
    ) -> Result<Vec<OwnedReplica>, RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .list_owned(function_label, saved_prefix, addressing)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => {
                let ReplicaAddressing::Host { bind_host } = addressing else {
                    return Err(cli_host_only());
                };
                cli.list_owned(function_label, saved_prefix, bind_host.as_deref())
                    .await
                    .map_err(RuntimeError::Cli)
            }
        }
    }

    pub async fn container_timeout_ms(&self, id: &str) -> Result<Option<i32>, RuntimeError> {
        Ok(self.inspect_config(id).await?.timeout_ms)
    }

    pub(crate) async fn inspect_config(&self, id: &str) -> Result<InspectedConfig, RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .inspect_config(id)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli.inspect_config(id).await.map_err(RuntimeError::Cli),
        }
    }

    /// The memory limit a running container has now, in bytes.
    pub async fn memory_limit(&self, id: &str) -> Result<i64, RuntimeError> {
        match self {
            Self::Engine(engine) => engine.memory_limit(id).await.map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli.memory_limit(id).await.map_err(RuntimeError::Cli),
        }
    }

    /// The bytes a running container holds.
    pub async fn memory_usage(&self, id: &str) -> Result<i64, RuntimeError> {
        match self {
            Self::Engine(engine) => engine.memory_usage(id).await.map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli.memory_usage(id).await.map_err(RuntimeError::Cli),
        }
    }

    /// What a running container has used so far.
    pub async fn usage(&self, id: &str) -> Result<ReplicaUsage, String> {
        match self {
            Self::Engine(engine) => engine.usage(id).await,
            Self::Cli(cli) => cli.usage(id).await,
        }
    }

    pub async fn update_resources(
        &self,
        id: &str,
        resources: &ResourceSpec,
        strict_memory: bool,
    ) -> Result<(), RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .update_resources(id, resources, strict_memory)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli
                .update_resources(id, resources, strict_memory)
                .await
                .map_err(RuntimeError::Cli),
        }
    }

    pub async fn host_cpus(&self) -> Option<u32> {
        match self {
            Self::Engine(engine) => engine.host_cpus().await,
            Self::Cli(cli) => cli.host_cpus().await,
        }
    }

    pub async fn remove_container(&self, id: &str) -> Result<(), RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .remove_container(id)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli.remove_container(id).await.map_err(RuntimeError::Cli),
        }
    }
}

fn cli_spec(spec: RunContainerSpec) -> Result<CliRunSpec, RuntimeError> {
    let Some(host_port) = spec.host_port.filter(|_| spec.network.is_none()) else {
        return Err(cli_host_only());
    };
    Ok(CliRunSpec {
        saved_prefix: spec.saved_prefix,
        name: spec.name,
        image: spec.image,
        command: spec.command,
        env: spec.env,
        labels: spec.labels,
        resources: spec.resources,
        bind_host: spec.bind_host,
        host_port,
        strict_memory: spec.strict_memory,
        cpuset: spec.cpuset,
    })
}

fn cli_host_only() -> RuntimeError {
    RuntimeError::Cli(CliError::InvalidSpec(
        "Docker CLI requires host publication".to_owned(),
    ))
}
