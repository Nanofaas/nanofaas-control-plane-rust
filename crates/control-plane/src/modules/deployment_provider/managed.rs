//! Selects the lifecycle used by the catalog for Kubernetes and Docker.

use crate::deployment_result::{
    DeploymentTarget, LifecycleOperationFailed, ManagedLifecycle, ProvisionFailure,
    ProvisionResult, RegistrationFailure,
};
#[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
use crate::docker_lifecycle::{DockerLifecycle, DockerLifecycleError};
#[cfg(any(test, feature = "k8s-deployment-provider"))]
use crate::kubernetes_provider::KubernetesProvider;
#[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
use nanofaas_protocol::ExecutionMode;
use nanofaas_protocol::FunctionSpec;

pub(crate) enum ManagedBackend<'a> {
    #[cfg(any(test, feature = "k8s-deployment-provider"))]
    Kubernetes(&'a KubernetesProvider),
    #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
    Docker(&'a DockerLifecycle, Option<&'a str>),
}

impl ManagedLifecycle for ManagedBackend<'_> {
    fn backend_id(&self) -> &str {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider.backend_id(),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(provider, _) => provider.backend_id(),
        }
    }

    async fn validate_registration(&self, spec: &FunctionSpec) -> Result<(), RegistrationFailure> {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider
                .validate_registration_image(spec)
                .await
                .map_err(RegistrationFailure::Image),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(_, _)
                if spec
                    .image_pull_secrets
                    .as_ref()
                    .is_some_and(|secrets| !secrets.is_empty()) =>
            {
                Err(RegistrationFailure::Unsupported(
                    "imagePullSecrets are not supported by the Docker provider",
                ))
            }
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(_, _) => Ok(()),
        }
    }

    async fn set_replicas(
        &self,
        spec: &FunctionSpec,
        replicas: i32,
    ) -> Result<(), LifecycleOperationFailed> {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider
                .set_replicas(
                    spec.name.as_deref().expect("validated function name"),
                    replicas,
                )
                .await
                .map_err(|_| LifecycleOperationFailed),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(provider, callback) => provider
                .set_replicas(spec, replicas, *callback)
                .await
                .map_err(|_| LifecycleOperationFailed),
        }
    }

    async fn update_spec(
        &self,
        target: DeploymentTarget<'_>,
        _rollout: bool,
    ) -> Result<(), LifecycleOperationFailed> {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider
                .update_spec(target.spec)
                .await
                .map_err(|_| LifecycleOperationFailed),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(provider, callback) => provider
                .update_spec(target.spec, target.desired_replicas, _rollout, *callback)
                .await
                .map_err(|_| LifecycleOperationFailed),
        }
    }

    fn recovery_result(&self, spec: &FunctionSpec) -> ProvisionResult {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider.recovery_result(spec),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(provider, _) => {
                let name = spec.name.as_deref().expect("resolved function name");
                ProvisionResult {
                    endpoint_url: None,
                    backend_id: provider.backend_id().to_owned(),
                    effective_execution_mode: spec
                        .execution_mode
                        .unwrap_or(ExecutionMode::Deployment),
                    degradation_reason: None,
                    deployment_objects: provider.recovery_objects(name),
                }
            }
        }
    }

    async fn provision(
        &self,
        spec: &FunctionSpec,
        _desired_replicas: i32,
    ) -> Result<ProvisionResult, ProvisionFailure> {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider
                .provision(spec)
                .await
                .map_err(|error| ProvisionFailure::Provider(error.cleanup_resources())),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(provider, callback) => provider
                .provision(spec, _desired_replicas, *callback)
                .await
                .map_err(|error| {
                    if error.is_image_pull_failure() {
                        ProvisionFailure::ImagePull
                    } else {
                        ProvisionFailure::Provider(error.cleanup_resources())
                    }
                }),
        }
    }

    fn validate_deprovision_target(&self, target: DeploymentTarget<'_>) -> Result<(), String> {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider
                .validate_deprovision_target(target.spec, target.objects)
                .map_err(|error| error.to_string()),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(provider, _) => provider
                .validate_deprovision_target(
                    target.spec,
                    provider
                        .persisted_prefix(target.objects)
                        .map_err(|error| error.to_string())?,
                )
                .map_err(|error| error.to_string()),
        }
    }

    async fn deprovision(&self, target: DeploymentTarget<'_>) -> Result<(), Option<Vec<String>>> {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider
                .deprovision(
                    target
                        .spec
                        .name
                        .as_deref()
                        .expect("validated function name"),
                )
                .await
                .map_err(|error| error.cleanup_resources()),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(provider, _) => provider
                .deprovision(
                    target.spec,
                    provider
                        .persisted_prefix(target.objects)
                        .map_err(|error| error.cleanup_resources())?,
                )
                .await
                .map_err(|error| match error {
                    // The provider already fenced its replicas. A drain timeout
                    // must not reopen the function before the next DELETE.
                    DockerLifecycleError::DrainPending(replica) => Some(vec![replica]),
                    error => error.cleanup_resources(),
                }),
        }
    }

    async fn reconcile(&self, target: DeploymentTarget<'_>) -> Result<ProvisionResult, String> {
        match self {
            #[cfg(any(test, feature = "k8s-deployment-provider"))]
            Self::Kubernetes(provider) => provider
                .reconcile(target.spec, target.desired_replicas, target.objects)
                .await
                .map_err(|error| error.to_string()),
            #[cfg(any(all(test, unix), feature = "container-deployment-provider"))]
            Self::Docker(provider, callback) => {
                let prefix = provider
                    .persisted_prefix(target.objects)
                    .map_err(|error| error.to_string())?;
                provider
                    .reconcile(target.spec, target.desired_replicas, *callback, prefix)
                    .await
                    .map_err(|error| error.to_string())
            }
        }
    }
}
