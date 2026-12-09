//! Runtime operations shared by the managed Docker replica lifecycle.

use std::fmt;
use std::sync::Arc;

use crate::cli_container::{CliContainerRuntime, CliError, CliRunSpec};
use crate::container_names::{ContainerHandle, OwnedReplica};
use crate::docker_engine::{
    DockerEngineClient, DockerEngineError, ReplicaAddressing, RunContainerSpec,
};

#[derive(Clone)]
pub(crate) enum DockerRuntime {
    Engine(DockerEngineClient),
    Cli(Arc<CliContainerRuntime>),
}

impl From<DockerEngineClient> for DockerRuntime {
    fn from(engine: DockerEngineClient) -> Self {
        Self::Engine(engine)
    }
}

pub(crate) enum RuntimeError {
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
    pub(crate) fn failed_start_id(&self) -> Option<&str> {
        match self {
            Self::Engine(DockerEngineError::StartFailed { id, .. }) => Some(id),
            Self::Cli(CliError::StartFailed { id, .. }) => Some(id),
            _ => None,
        }
    }
}

impl DockerRuntime {
    #[cfg(any(test, feature = "p2p-membership-preview"))]
    pub(crate) async fn image_inventory(
        &self,
        timeout: std::time::Duration,
        limit: usize,
    ) -> Result<
        crate::deployment_result::ImageInventorySnapshot,
        crate::deployment_result::ImageInventoryError,
    > {
        use crate::deployment_result::{ImageInventoryKind, ImageInventorySnapshot};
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

    pub(crate) fn cli_adapter(&self) -> Option<&std::ffi::OsStr> {
        match self {
            Self::Engine(_) => None,
            Self::Cli(cli) => Some(cli.executable()),
        }
    }

    pub(crate) async fn ensure_image(&self, image: &str) -> Result<(), RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .ensure_image(image)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli.ensure_image(image).await.map_err(RuntimeError::Cli),
        }
    }

    pub(crate) async fn create_container(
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

    pub(crate) async fn start_container(
        &self,
        handle: &ContainerHandle,
    ) -> Result<(), RuntimeError> {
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

    pub(crate) async fn run_container(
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

    pub(crate) async fn list_owned(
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

    pub(crate) async fn container_timeout_ms(&self, id: &str) -> Result<Option<i32>, RuntimeError> {
        match self {
            Self::Engine(engine) => engine
                .container_timeout_ms(id)
                .await
                .map_err(RuntimeError::Engine),
            Self::Cli(cli) => cli
                .container_timeout_ms(id)
                .await
                .map_err(RuntimeError::Cli),
        }
    }

    pub(crate) async fn remove_container(&self, id: &str) -> Result<(), RuntimeError> {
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
