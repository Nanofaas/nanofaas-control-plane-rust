//! Selects the lifecycle used by the catalog for Kubernetes and Docker.

use crate::deployment_result::{
    DeploymentTarget, DeploymentUpdate, LifecycleOperationFailed, LimitsRefused, ManagedLifecycle,
    ProvisionFailure, ProvisionResult, RegistrationFailure, ResourceStatus,
};
#[cfg(all(unix, feature = "container-deployment-provider"))]
use crate::docker_lifecycle::{DockerLifecycle, DockerLifecycleError};
#[cfg(feature = "k8s-deployment-provider")]
use crate::kubernetes_provider::KubernetesProvider;
use nanofaas_execution_runtime::usage::FunctionUsage;
#[cfg(all(unix, feature = "container-deployment-provider"))]
use nanofaas_protocol::ExecutionMode;
use nanofaas_protocol::{FunctionSpec, ResourceQuantity};

pub(crate) enum ManagedBackend<'a> {
    #[cfg(feature = "k8s-deployment-provider")]
    Kubernetes(&'a KubernetesProvider),
    #[cfg(all(unix, feature = "container-deployment-provider"))]
    Docker(&'a DockerLifecycle),
}

impl ManagedLifecycle for ManagedBackend<'_> {
    fn backend_id(&self) -> &str {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => provider.backend_id(),
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => provider.backend_id(),
        }
    }

    async fn validate_registration(&self, spec: &FunctionSpec) -> Result<(), RegistrationFailure> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => provider
                .validate_registration_image(spec)
                .await
                .map_err(RegistrationFailure::Image),
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(_)
                if spec
                    .image_pull_secrets
                    .as_ref()
                    .is_some_and(|secrets| !secrets.is_empty()) =>
            {
                Err(RegistrationFailure::Unsupported(
                    "imagePullSecrets are not supported by the Docker provider",
                ))
            }
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(_) => Ok(()),
        }
    }

    async fn set_replicas(
        &self,
        spec: &FunctionSpec,
        replicas: i32,
    ) -> Result<(), LifecycleOperationFailed> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => provider
                .set_replicas(
                    spec.name.as_deref().expect("validated function name"),
                    replicas,
                )
                .await
                .map_err(|_| LifecycleOperationFailed),
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => provider
                .set_replicas(spec, replicas)
                .await
                .map_err(|_| LifecycleOperationFailed),
        }
    }

    async fn validate_limits(
        &self,
        spec: &FunctionSpec,
        limits: &ResourceQuantity,
    ) -> Result<(), LimitsRefused> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => {
                let _ = limits;
                provider
                    .check_lowered_memory(spec)
                    .await
                    .map_err(LimitsRefused::Unavailable)?
                    .map_err(LimitsRefused::Invalid)
            }
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => {
                let _ = spec;
                provider
                    .validate_limits(limits)
                    .await
                    .map_err(LimitsRefused::Invalid)
            }
        }
    }

    async fn set_resources(&self, spec: &FunctionSpec) -> Result<(), String> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => provider.set_resources(spec).await,
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => provider
                .set_resources(spec)
                .await
                .map_err(|error| error.to_string()),
        }
    }

    async fn resource_status(&self, spec: &FunctionSpec) -> Result<ResourceStatus, String> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => provider.resource_status(spec).await,
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => provider
                .resource_status(spec)
                .map_err(|error| error.to_string()),
        }
    }

    async fn usage(&self, function: &str, deadline: tokio::time::Instant) -> Option<FunctionUsage> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(_) => {
                let _ = (function, deadline);
                None
            }
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => Some(provider.usage(function, deadline).await),
        }
    }

    async fn update_spec(
        &self,
        target: DeploymentTarget<'_>,
        update: DeploymentUpdate,
    ) -> Result<(), LifecycleOperationFailed> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => {
                provider
                    .update_spec(&target.spec)
                    .await
                    .map_err(|_| LifecycleOperationFailed)?;
                if update == DeploymentUpdate::ConfirmRollout {
                    provider
                        .await_rollout(&target.spec)
                        .await
                        .map_err(|_| LifecycleOperationFailed)?;
                }
                Ok(())
            }
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => provider
                .update_spec(
                    &target.spec,
                    target.desired_replicas,
                    update != DeploymentUpdate::Tuning,
                )
                .await
                .map_err(|_| LifecycleOperationFailed),
        }
    }

    fn recovery_result(&self, spec: &FunctionSpec) -> ProvisionResult {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => provider.recovery_result(spec),
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => {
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
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => provider
                .provision(spec)
                .await
                .map_err(|error| ProvisionFailure::Provider(error.cleanup_resources())),
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => {
                provider
                    .provision(spec, _desired_replicas)
                    .await
                    .map_err(|error| {
                        if error.is_image_pull_failure() {
                            ProvisionFailure::ImagePull
                        } else {
                            ProvisionFailure::Provider(error.cleanup_resources())
                        }
                    })
            }
        }
    }

    fn validate_deprovision_target(&self, target: DeploymentTarget<'_>) -> Result<(), String> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => provider
                .validate_deprovision_target(&target.spec, target.objects)
                .map_err(|error| error.to_string()),
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => provider
                .validate_deprovision_target(
                    &target.spec,
                    provider
                        .persisted_prefix(target.objects)
                        .map_err(|error| error.to_string())?,
                )
                .map_err(|error| error.to_string()),
        }
    }

    async fn deprovision(&self, target: DeploymentTarget<'_>) -> Result<(), Option<Vec<String>>> {
        match self {
            #[cfg(feature = "k8s-deployment-provider")]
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
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => provider
                .deprovision(
                    &target.spec,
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
            #[cfg(feature = "k8s-deployment-provider")]
            Self::Kubernetes(provider) => {
                let result = provider
                    .reconcile(&target.spec, target.desired_replicas, target.objects)
                    .await
                    .map_err(|error| error.to_string())?;
                if target.limits_changed {
                    provider.restore_resources(&target.spec);
                }
                Ok(result)
            }
            #[cfg(all(unix, feature = "container-deployment-provider"))]
            Self::Docker(provider) => {
                let prefix = provider
                    .persisted_prefix(target.objects)
                    .map_err(|error| error.to_string())?;
                let result = provider
                    .reconcile(&target.spec, target.desired_replicas, prefix)
                    .await
                    .map_err(|error| error.to_string())?;
                // A refusal is only logged: the replicas are serving, and failing
                // here would take the whole function down for its limits.
                if target.limits_changed
                    && let Err(error) = provider.set_resources(&target.spec).await
                {
                    nanofaas_core_api::log_events::stderr(
                        nanofaas_core_api::log_events::Level::Warn,
                        format_args!("{error}; set the limits again to retry"),
                    );
                }
                Ok(result)
            }
        }
    }
}
