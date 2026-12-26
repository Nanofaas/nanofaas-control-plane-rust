//! Typed Kubernetes resource manager for tests and the optional provider.
//!
//! This module is compiled for the private test suite and the optional
//! `k8s-deployment-provider` feature. It exposes no public capability and
//! does not implement the approved D23 lifecycle (pending state, 409 mapping,
//! invocation blocking, owned cancellation or restart recovery). It owns the
//! primitive resource operations only: provision, reconcile, scale, replica
//! observation and the all-attempts deletion path.

use crate::kubernetes_resources::{
    BuildError, FUNCTION_CONTAINER_NAME, KubernetesResourceBuilder, cpu_quantity, hpa_owns_scaling,
    is_headless, resource_name,
};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::autoscaling::v1::{Scale, ScaleSpec};
use k8s_openapi::api::autoscaling::v2::HorizontalPodAutoscaler;
use k8s_openapi::api::core::v1::{Container, PodSpec, ResourceRequirements, Service};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kube::Client;
use kube::api::{Api, DeleteParams, ListParams, Patch, PatchParams, PostParams};
use nanofaas_core_api::java_text::java_is_blank;
use nanofaas_execution_runtime::cpu_quantity::millicores;
use nanofaas_execution_runtime::deployment::{
    ImageInventoryError, ImageInventoryKind, ImageInventorySnapshot, ImageValidationError,
    NodeImage, ReplicaStatus, ResourceStatus,
};
use nanofaas_execution_runtime::resource_limits::{ContainerLimits, mebibytes};
use nanofaas_protocol::FunctionSpec;
use serde::de::DeserializeOwned;
use serde_json::json;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::time::Duration;

use k8s_openapi::api::core::v1::Pod;
use kube::api::Preconditions;

const SERVICE_ABSENCE_TIMEOUT: Duration = Duration::from_secs(30);
const SERVICE_ABSENCE_POLL: Duration = Duration::from_millis(100);

async fn wait_for_image(
    pods: &Api<Pod>,
    name: &str,
    uid: &str,
) -> Result<(), ImageValidationError> {
    loop {
        if let Some(pod) = pods
            .get_opt(name)
            .await
            .map_err(|_| ImageValidationError::Backend)?
        {
            if pod.metadata.uid.as_deref() != Some(uid) {
                return Err(ImageValidationError::InvalidIdentity);
            }
            if let Some(status) = pod.status {
                let states = status
                    .container_statuses
                    .iter()
                    .flatten()
                    .filter_map(|status| status.state.as_ref());
                if status.phase.as_deref().is_some_and(|phase| {
                    phase.eq_ignore_ascii_case("Running") || phase.eq_ignore_ascii_case("Succeeded")
                }) || states
                    .clone()
                    .any(|state| state.running.is_some() || state.terminated.is_some())
                {
                    return Ok(());
                }
                for waiting in states.filter_map(|state| state.waiting.as_ref()) {
                    let reason = waiting.reason.as_deref().unwrap_or_default();
                    let message = waiting.message.as_deref().unwrap_or_default();
                    let detail = message.to_lowercase();
                    if ["not found", "manifest unknown", "name unknown"]
                        .iter()
                        .any(|text| detail.contains(text))
                        || reason.eq_ignore_ascii_case("InvalidImageName")
                        || reason.eq_ignore_ascii_case("ErrImageNeverPull")
                    {
                        return Err(ImageValidationError::NotFound);
                    }
                    if [
                        "pull access denied",
                        "authentication required",
                        "unauthorized",
                        "denied",
                    ]
                    .iter()
                    .any(|text| detail.contains(text))
                    {
                        return Err(ImageValidationError::AuthRequired);
                    }
                    if reason.eq_ignore_ascii_case("ErrImagePull")
                        || reason.eq_ignore_ascii_case("ImagePullBackOff")
                    {
                        return Err(ImageValidationError::RegistryUnavailable(format!(
                            "{reason}: {message}"
                        )));
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The three resources the Kubernetes provider owns for a function, in the
/// order Java deprovisions them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwnedResourceKind {
    HorizontalPodAutoscaler,
    Service,
    Deployment,
}

impl OwnedResourceKind {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::HorizontalPodAutoscaler => "horizontalpodautoscaler",
            Self::Service => "service",
            Self::Deployment => "deployment",
        }
    }
}

/// One failed owned resource, retaining the original kube error verbatim.
///
/// An API or transport error means cleanup is uncertain for this resource; it
/// is not proof that the resource still physically exists.
#[derive(Debug)]
pub(crate) struct DeprovisionFailure {
    pub(crate) resource: OwnedResourceKind,
    pub(crate) namespace: String,
    pub(crate) name: String,
    /// Retained for operator diagnostics through the derived `Debug` output;
    /// the retry path only needs the resource identity.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "retained for diagnostics via Debug output")
    )]
    pub(crate) error: kube::Error,
}

impl DeprovisionFailure {
    /// Stable human-readable identity for operator diagnostics and a retry.
    pub(crate) fn resource_id(&self) -> String {
        format!(
            "{}/{}/{}",
            self.resource.as_str(),
            self.namespace,
            self.name
        )
    }
}

/// Explicit partial outcome: every owned delete was attempted, and these are
/// the ones that did not report success (acknowledgement or 404).
#[derive(Debug)]
pub(crate) struct PartialDeprovision {
    pub(crate) failures: Vec<DeprovisionFailure>,
}

impl PartialDeprovision {
    pub(crate) fn remaining_resources(&self) -> Vec<String> {
        self.failures
            .iter()
            .map(DeprovisionFailure::resource_id)
            .collect()
    }
}

/// Private explicit error for resource operations. It preserves the original
/// kube cause and, when provision rollback cleanup itself fails, every cleanup
/// failure alongside that cause.
#[derive(Debug)]
pub(crate) enum ResourceOperationError {
    Build(#[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] BuildError),
    Kubernetes(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] kube::Error,
    ),
    InvalidPersistedNames(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] String,
    ),
    InvalidResource(
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))] &'static str,
    ),
    ServiceAbsenceTimeout {
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        namespace: String,
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        name: String,
    },
    NegativeReplicaCount {
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        desired_replicas: i32,
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        ready_replicas: i32,
    },
    ProvisionRollback {
        /// Retained for the `Debug` diagnostic; cleanup failures are the
        /// programmatically read part.
        #[cfg_attr(not(test), expect(dead_code, reason = "diagnostic payload"))]
        cause: Box<ResourceOperationError>,
        cleanup_failures: Vec<DeprovisionFailure>,
    },
}

impl From<BuildError> for ResourceOperationError {
    fn from(error: BuildError) -> Self {
        Self::Build(error)
    }
}

impl From<kube::Error> for ResourceOperationError {
    fn from(error: kube::Error) -> Self {
        Self::Kubernetes(error)
    }
}

/// The limits a function's pods must have.
#[derive(Clone)]
pub(crate) struct LimitsTarget {
    pub(crate) function: String,
    pub(crate) limits: ContainerLimits,
}

/// Concrete client + fixed namespace. Test-only until the provider lifecycle
/// exists; no generic provider, spawning or cancellation layer is introduced
/// here.
#[derive(Clone)]
pub(crate) struct KubernetesResourceManager {
    client: Client,
    namespace: String,
}

impl KubernetesResourceManager {
    pub(crate) fn new(client: Client, namespace: impl Into<String>) -> Self {
        Self {
            client,
            namespace: namespace.into(),
        }
    }

    /// Fetch one page at a time within the caller's snapshot deadline. Failed
    /// snapshots drop earlier pages before returning and publish no entries.
    pub(crate) async fn image_inventory(
        &self,
        timeout: Duration,
        max_entries: usize,
    ) -> Result<ImageInventorySnapshot, ImageInventoryError> {
        use k8s_openapi::api::core::v1::Node;
        use kube::api::ListParams;
        use std::{collections::HashSet, time::SystemTime};

        if timeout.is_zero() {
            return Err(ImageInventoryError::Timeout);
        }
        let nodes = Api::<Node>::all(self.client.clone());
        tokio::time::timeout(timeout, async {
            let mut query = ListParams::default().limit(100);
            let mut entries = Vec::new();
            loop {
                let page = nodes
                    .list(&query)
                    .await
                    .map_err(|_| ImageInventoryError::Backend)?;
                for node in page.items {
                    if let Some(images) = node.status.and_then(|status| status.images) {
                        for image in images {
                            let Some(names) = image.names.filter(|names| !names.is_empty()) else {
                                continue;
                            };
                            if entries.len() == max_entries {
                                return Err(ImageInventoryError::LimitExceeded);
                            }
                            let mut seen = HashSet::with_capacity(names.len());
                            let references = names
                                .into_iter()
                                .filter(|name| seen.insert(name.clone()))
                                .collect();
                            entries.push(NodeImage {
                                node_id: node.metadata.name.clone(),
                                references,
                                digest: None,
                                image_id: None,
                            });
                        }
                    }
                }
                let Some(next) = page
                    .metadata
                    .continue_
                    .filter(|token| !java_is_blank(token))
                else {
                    return Ok(ImageInventorySnapshot {
                        kind: ImageInventoryKind::KubernetesNodeStatus,
                        collected_at: SystemTime::now(),
                        entries,
                    });
                };
                query = query.continue_token(&next);
            }
        })
        .await
        .map_err(|_| ImageInventoryError::Timeout)?
    }

    /// Validate within the caller's owned registration. A rejected or ambiguous
    /// create cannot authorize cleanup. A successful response names a Pod UID
    /// that must match both observations and the delete precondition.
    pub(crate) async fn validate_image(
        &self,
        builder: &KubernetesResourceBuilder,
        spec: &FunctionSpec,
        namespace: &str,
    ) -> Result<(), ImageValidationError> {
        let pods = Api::<Pod>::namespaced(self.client.clone(), namespace);
        let response = pods
            .create(&PostParams::default(), &builder.validation_pod(spec))
            .await
            .map_err(|_| ImageValidationError::Backend)?;
        let name = response
            .metadata
            .name
            .filter(|name| !name.is_empty())
            .ok_or(ImageValidationError::InvalidIdentity)?;
        let uid = response
            .metadata
            .uid
            .filter(|uid| !uid.is_empty())
            .ok_or(ImageValidationError::InvalidIdentity)?;
        let result =
            tokio::time::timeout(Duration::from_secs(20), wait_for_image(&pods, &name, &uid))
                .await
                .unwrap_or_else(|_| {
                    Err(ImageValidationError::RegistryUnavailable(
                        "Timed out waiting for image pull".to_string(),
                    ))
                });
        let params = DeleteParams {
            preconditions: Some(Preconditions {
                uid: Some(uid),
                resource_version: None,
            }),
            ..DeleteParams::default()
        };
        if let Err(error) = pods.delete(&name, &params).await
            && !matches!(&error, kube::Error::Api(error) if error.code == 404)
        {
            nanofaas_core_api::log_events::stderr(
                nanofaas_core_api::log_events::Level::Warn,
                format_args!(
                    "Failed to delete image validation pod {}/{}: {error}",
                    namespace, name
                ),
            );
        }
        result
    }

    /// Creates or patches Deployment, headless Service and, for HPA strategy,
    /// the HPA. Existing objects are patched in place. A non-headless Service
    /// is deleted and recreated after it disappears. On failure, only objects
    /// whose CREATE succeeded in this operation are cleaned up; cleanup errors
    /// are preserved alongside the original cause.
    pub(crate) async fn provision(
        &self,
        builder: &KubernetesResourceBuilder,
        spec: &FunctionSpec,
    ) -> Result<(), ResourceOperationError> {
        let deployment = builder.deployment(spec)?;
        let service = builder.service(spec);
        let hpa = builder.hpa(spec)?;
        let name = resource_name(spec.name.as_deref().unwrap_or_default());

        let mut created_deployment = false;
        let mut created_service = false;

        let result: Result<(), ResourceOperationError> = async {
            created_deployment = self.create_or_patch_deployment(&name, &deployment).await?;
            created_service = self.create_or_patch_service(&name, &service).await?;
            if let Some(hpa) = &hpa {
                self.create_or_patch_hpa(&name, hpa).await?;
            } else {
                self.delete_hpa_if_present(&name).await?;
            }
            Ok(())
        }
        .await;

        match result {
            Ok(()) => Ok(()),
            Err(cause) => {
                let mut cleanup_failures = Vec::new();
                self.rollback_created(
                    &name,
                    created_service,
                    created_deployment,
                    &mut cleanup_failures,
                )
                .await;
                if cleanup_failures.is_empty() {
                    Err(cause)
                } else {
                    Err(ResourceOperationError::ProvisionRollback {
                        cause: Box::new(cause),
                        cleanup_failures,
                    })
                }
            }
        }
    }

    /// Restores persisted resources without destroying healthy ones. Persisted
    /// names are validated before any I/O. Reconcile the function environment
    /// and create missing pieces. Scale non-HPA replicas only when mismatched.
    /// HPA replicas are left to their controller. Partial
    /// progress is not rolled back; a later retry completes it.
    pub(crate) async fn reconcile(
        &self,
        builder: &KubernetesResourceBuilder,
        spec: &FunctionSpec,
        desired_replicas: i32,
        deployment_objects: &BTreeMap<String, String>,
    ) -> Result<(), ResourceOperationError> {
        let (namespace, deployment_name, service_name) =
            self.persisted_names(spec, deployment_objects)?;
        debug_assert_eq!(namespace, self.namespace);

        let deployment_api = Api::<Deployment>::namespaced(self.client.clone(), &namespace);
        let service_api = Api::<Service>::namespaced(self.client.clone(), &namespace);
        let hpa_api = Api::<HorizontalPodAutoscaler>::namespaced(self.client.clone(), &namespace);

        let existing_deployment = deployment_api.get_opt(&deployment_name).await?;
        let existing_service = service_api.get_opt(&service_name).await?;
        let hpa_managed = hpa_owns_scaling(spec.scaling_config.as_ref());

        if let Some(deployment) = existing_deployment {
            self.reconcile_function_environment(
                &deployment_api,
                &deployment_name,
                &deployment,
                builder,
                spec,
            )
            .await?;
            if !hpa_managed {
                let current = deployment
                    .spec
                    .ok_or(ResourceOperationError::InvalidResource(
                        "Deployment.spec missing",
                    ))?
                    .replicas;
                if current != Some(desired_replicas) {
                    self.scale_deployment(&deployment_name, desired_replicas)
                        .await?;
                }
            }
        } else {
            let mut deployment = builder.deployment(spec)?;
            if !hpa_managed && let Some(deployment_spec) = deployment.spec.as_mut() {
                deployment_spec.replicas = Some(desired_replicas);
            }
            deployment_api
                .create(&PostParams::default(), &deployment)
                .await?;
        }

        if existing_service
            .as_ref()
            .is_none_or(|service| !is_headless(service))
        {
            if existing_service.is_some() {
                service_api
                    .delete_opt(&service_name, &DeleteParams::background())
                    .await?;
                self.wait_for_service_absence(&service_name).await?;
            }
            let service = builder.service(spec);
            service_api.create(&PostParams::default(), &service).await?;
        }

        if hpa_managed {
            if hpa_api.get_opt(&deployment_name).await?.is_none()
                && let Some(hpa) = builder.hpa(spec)?
            {
                hpa_api.create(&PostParams::default(), &hpa).await?;
            }
        } else if hpa_api.get_opt(&deployment_name).await?.is_some() {
            hpa_api
                .delete_opt(&deployment_name, &DeleteParams::background())
                .await?;
        }

        Ok(())
    }

    async fn reconcile_function_environment(
        &self,
        api: &Api<Deployment>,
        name: &str,
        deployment: &Deployment,
        builder: &KubernetesResourceBuilder,
        spec: &FunctionSpec,
    ) -> Result<(), ResourceOperationError> {
        let desired_env = builder.environment(spec);
        let (_, current) = function_container(deployment)?;
        if current.image == spec.image && current.env.as_ref() == Some(&desired_env) {
            return Ok(());
        }

        let Some(fresh) = api.get_opt(name).await? else {
            return Err(ResourceOperationError::InvalidResource(
                "Deployment disappeared between reads",
            ));
        };
        let (index, current) = function_container(&fresh)?;

        let mut patch = Vec::new();
        if let Some(resource_version) = fresh.metadata.resource_version.as_deref() {
            patch.push(json!({
                "op": "add",
                "path": "/metadata/resourceVersion",
                "value": resource_version,
            }));
        }
        if current.image != spec.image {
            patch.push(json!({
                "op": "add",
                "path": format!("/spec/template/spec/containers/{index}/image"),
                "value": spec.image,
            }));
        }
        if current.env.as_ref() != Some(&desired_env) {
            patch.push(json!({
                "op": "add",
                "path": format!("/spec/template/spec/containers/{index}/env"),
                "value": desired_env,
            }));
        }

        let url = format!("{}/{}", api.resource_url(), name);
        let request = hyper::Request::patch(url)
            .header(hyper::header::ACCEPT, "application/json")
            .header(hyper::header::CONTENT_TYPE, "application/json-patch+json")
            .body(serde_json::to_vec(&patch).expect("JSON patch serializes"))
            .map_err(|_| ResourceOperationError::InvalidResource("invalid Deployment URL"))?;
        self.client.request::<Deployment>(request).await?;
        Ok(())
    }

    /// Accepted Fabric8 scale wire: GET /scale, clear resourceVersion,
    /// set/create spec.replicas, PUT /scale, then GET Deployment. Every error
    /// stops the later requests.
    pub(crate) async fn set_replicas(
        &self,
        function_name: &str,
        replicas: i32,
    ) -> Result<(), ResourceOperationError> {
        let name = resource_name(function_name);
        self.scale_deployment(&name, replicas).await
    }

    /// Missing Deployment is (0,0). Absent fields are zero. A stale or absent
    /// observedGeneration forces ready to zero. Negative values are rejected;
    /// ready is not clamped to desired. API failures are errors, never zero.
    pub(crate) async fn replica_status(
        &self,
        function_name: &str,
    ) -> Result<ReplicaStatus, ResourceOperationError> {
        let name = resource_name(function_name);
        let api = Api::<Deployment>::namespaced(self.client.clone(), &self.namespace);
        let Some(deployment) = api.get_opt(&name).await? else {
            return Ok(ReplicaStatus {
                desired_replicas: 0,
                ready_replicas: 0,
            });
        };

        let desired_replicas = deployment
            .spec
            .as_ref()
            .and_then(|spec| spec.replicas)
            .unwrap_or(0);
        let mut ready_replicas = deployment
            .status
            .as_ref()
            .and_then(|status| status.ready_replicas)
            .unwrap_or(0);

        if let Some(generation) = deployment.metadata.generation {
            let observed = deployment
                .status
                .as_ref()
                .and_then(|status| status.observed_generation);
            if observed.is_none_or(|observed| observed < generation) {
                ready_replicas = 0;
            }
        }

        if desired_replicas < 0 || ready_replicas < 0 {
            return Err(ResourceOperationError::NegativeReplicaCount {
                desired_replicas,
                ready_replicas,
            });
        }

        Ok(ReplicaStatus {
            desired_replicas,
            ready_replicas,
        })
    }

    /// Re-read before editing, as Fabric8 does. Bind the container index and
    /// resource version to the same snapshot so retries preserve sidecars.
    pub(crate) async fn update_pod_environment(
        &self,
        builder: &KubernetesResourceBuilder,
        spec: &FunctionSpec,
    ) -> Result<(), ResourceOperationError> {
        let name = resource_name(spec.name.as_deref().unwrap_or_default());
        let api = Api::<Deployment>::namespaced(self.client.clone(), &self.namespace);

        let Some(first) = api.get_opt(&name).await? else {
            return Err(ResourceOperationError::InvalidResource(
                "Managed Deployment missing",
            ));
        };
        self.reconcile_function_environment(&api, &name, &first, builder, spec)
            .await
    }

    /// A ready count alone can describe the old ReplicaSet. Require a fully
    /// observed generation, the requested template, and no old replicas.
    pub(crate) async fn await_rollout(
        &self,
        builder: &KubernetesResourceBuilder,
        spec: &FunctionSpec,
    ) -> Result<i32, ResourceOperationError> {
        let api = Api::<Deployment>::namespaced(self.client.clone(), &self.namespace);
        let name = resource_name(spec.name.as_deref().unwrap_or_default());
        let env = builder.environment(spec);
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let current = api.get(&name).await?;
                let (_, container) = function_container(&current)?;
                if container.image == spec.image
                    && container.env.as_ref() == Some(&env)
                    && let Some(desired) = completed_replicas(&current)
                {
                    return Ok(desired);
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .map_err(|_| ResourceOperationError::InvalidResource("Deployment rollout timed out"))?
    }

    pub(crate) async fn function_pods(&self, name: &str) -> Result<Vec<Pod>, kube::Error> {
        let api = Api::<Pod>::namespaced(self.client.clone(), &self.namespace);
        Ok(api
            .list(&ListParams::default().labels(&format!("function={name}")))
            .await?
            .items)
    }

    /// The pods whose limits count: not those on their way out.
    async fn active_pods(&self, function: &str) -> Result<Vec<Pod>, String> {
        let mut pods = self.function_pods(function).await.map_err(|error| {
            format!(
                "Could not list the pods of function '{function}': {}",
                api_message(&error)
            )
        })?;
        pods.retain(|pod| {
            let phase = pod
                .status
                .as_ref()
                .and_then(|status| status.phase.as_deref());
            pod.metadata.deletion_timestamp.is_none()
                && !matches!(phase, Some("Succeeded" | "Failed"))
        });
        Ok(pods)
    }

    /// Refuses a memory limit below the one some pod has, or the template gives
    /// the next one, on a cluster whose API server would: before 1.34 the
    /// memory of a running pod can only grow.
    pub(crate) async fn check_lowered_memory(
        &self,
        target: &LimitsTarget,
    ) -> Result<Result<(), String>, String> {
        let Some(wanted) = target.limits.memory_mib.map(mebibytes) else {
            return Ok(Ok(()));
        };
        let unreachable = |error: kube::Error| {
            format!(
                "Could not read the memory limits of function '{}': {}",
                target.function,
                api_message(&error)
            )
        };
        let template = Api::<Deployment>::namespaced(self.client.clone(), &self.namespace)
            .get_opt(&resource_name(&target.function))
            .await
            .map_err(unreachable)?
            .and_then(|deployment| deployment.spec?.template.spec);
        let pods = self.active_pods(&target.function).await?;
        let lowered = template
            .iter()
            .chain(pods.iter().filter_map(|pod| pod.spec.as_ref()))
            .filter_map(|spec| memory(function_resources(spec)?.limits.as_ref()))
            .any(|current| wanted < current);
        if !lowered {
            return Ok(Ok(()));
        }
        let version = self.client.apiserver_version().await.map_err(unreachable)?;
        let (major, minor) = (
            leading_number(&version.major),
            leading_number(&version.minor),
        );
        if (major, minor) >= (1, 34) {
            return Ok(Ok(()));
        }
        Ok(Err(format!(
            "Kubernetes 1.34 or newer is needed to lower the memory of a running pod; \
             this cluster is {major}.{minor}"
        )))
    }

    /// Changes the limits of the running pods through the pod `resize`
    /// subresource. The Deployment is left alone: another pod template would
    /// replace every pod. A pod that already asks for them is skipped, since the
    /// kubelet itself retries a resize its node has no room for, or that would
    /// take memory the pod holds. Every pod is tried before a failure is
    /// reported.
    pub(crate) async fn resize_pods(&self, target: &LimitsTarget) -> Result<(), String> {
        let LimitsTarget { function, limits } = target;
        let pods = self.active_pods(function).await?;
        let mut failures = Vec::new();
        for pod in &pods {
            let Some(change) = difference(*limits, pod.spec.as_ref().and_then(function_resources))
            else {
                continue;
            };
            let name = pod.metadata.name.as_deref().unwrap_or_default();
            if let Err(reason) = self.resize_pod(name, change).await {
                failures.push(reason);
            }
        }
        match failures.first() {
            None => Ok(()),
            Some(first) => Err(format!(
                "The limits of {} of {} pods of function '{function}' were not changed: {first}",
                failures.len(),
                pods.len()
            )),
        }
    }

    async fn resize_pod(&self, name: &str, resources: serde_json::Value) -> Result<(), String> {
        let api = Api::<Pod>::namespaced(self.client.clone(), &self.namespace);
        let patch = Patch::Strategic(json!({"spec": {"containers": [
            {"name": FUNCTION_CONTAINER_NAME, "resources": resources}
        ]}}));
        let Err(error) = api
            .patch_subresource("resize", name, &PatchParams::default(), &patch)
            .await
        else {
            return Ok(());
        };
        let message = api_message(&error);
        match &error {
            kube::Error::Api(status) if status.code == 404 => match api.get_opt(name).await {
                // Scaled down meanwhile.
                Ok(None) => Ok(()),
                Ok(Some(_)) => Err(format!(
                    "the cluster has no pod resize; it needs Kubernetes 1.33 or newer ({message})"
                )),
                Err(unknown) => Err(api_message(&unknown)),
            },
            // Quotas and node capacity answer 403 too; only a missing
            // permission names the resource.
            kube::Error::Api(status) if status.code == 403 && message.contains("pods/resize") => {
                Err(format!(
                    "the control plane's Role needs the patch verb on pods/resize ({message})"
                ))
            }
            _ => Err(message),
        }
    }

    /// What the pods run with: a resize a node deferred is in the pod's spec
    /// but not in its status.
    pub(crate) async fn resource_status(
        &self,
        target: &LimitsTarget,
    ) -> Result<ResourceStatus, String> {
        let pods = self.active_pods(&target.function).await?;
        let applied = pods.iter().filter(|pod| {
            pod.status
                .iter()
                .flat_map(|status| status.container_statuses.iter().flatten())
                .filter(|status| status.name == FUNCTION_CONTAINER_NAME)
                .any(|status| difference(target.limits, status.resources.as_ref()).is_none())
        });
        Ok(ResourceStatus {
            applied_replicas: applied.count() as i32,
            replicas: pods.len() as i32,
        })
    }

    /// Attempts all three owned deletes sequentially in Java's order (HPA,
    /// Service, Deployment) and collects every failure. A successful DELETE
    /// acknowledgement and an API 404 both count as cleaned. There is no
    /// short-circuit, retry, extra GET or garbage-collection wait here.
    pub(crate) async fn deprovision(&self, function_name: &str) -> Result<(), PartialDeprovision> {
        let name = resource_name(function_name);
        let mut failures = Vec::new();

        self.delete(
            Api::<HorizontalPodAutoscaler>::namespaced(self.client.clone(), &self.namespace),
            &name,
            OwnedResourceKind::HorizontalPodAutoscaler,
            &mut failures,
        )
        .await;
        self.delete(
            Api::<Service>::namespaced(self.client.clone(), &self.namespace),
            &name,
            OwnedResourceKind::Service,
            &mut failures,
        )
        .await;
        self.delete(
            Api::<Deployment>::namespaced(self.client.clone(), &self.namespace),
            &name,
            OwnedResourceKind::Deployment,
            &mut failures,
        )
        .await;

        if failures.is_empty() {
            Ok(())
        } else {
            Err(PartialDeprovision { failures })
        }
    }

    async fn create_or_patch_deployment(
        &self,
        name: &str,
        deployment: &Deployment,
    ) -> Result<bool, ResourceOperationError> {
        let api = Api::<Deployment>::namespaced(self.client.clone(), &self.namespace);
        match api.get_opt(name).await? {
            None => {
                api.create(&PostParams::default(), deployment).await?;
                Ok(true)
            }
            Some(_) => {
                api.patch(name, &PatchParams::default(), &Patch::Merge(deployment))
                    .await?;
                Ok(false)
            }
        }
    }

    async fn create_or_patch_service(
        &self,
        name: &str,
        service: &Service,
    ) -> Result<bool, ResourceOperationError> {
        let api = Api::<Service>::namespaced(self.client.clone(), &self.namespace);
        let existing = api.get_opt(name).await?;
        if existing
            .as_ref()
            .is_some_and(|existing| !is_headless(existing))
        {
            api.delete_opt(name, &DeleteParams::background()).await?;
            self.wait_for_service_absence(name).await?;
            api.create(&PostParams::default(), service).await?;
            Ok(true)
        } else if existing.is_none() {
            api.create(&PostParams::default(), service).await?;
            Ok(true)
        } else {
            api.patch(name, &PatchParams::default(), &Patch::Merge(service))
                .await?;
            Ok(false)
        }
    }

    async fn create_or_patch_hpa(
        &self,
        name: &str,
        hpa: &HorizontalPodAutoscaler,
    ) -> Result<(), ResourceOperationError> {
        let api = Api::<HorizontalPodAutoscaler>::namespaced(self.client.clone(), &self.namespace);
        match api.get_opt(name).await? {
            None => {
                api.create(&PostParams::default(), hpa).await?;
                Ok(())
            }
            Some(_) => {
                api.patch(name, &PatchParams::default(), &Patch::Merge(hpa))
                    .await?;
                Ok(())
            }
        }
    }

    async fn delete_hpa_if_present(&self, name: &str) -> Result<(), ResourceOperationError> {
        let api = Api::<HorizontalPodAutoscaler>::namespaced(self.client.clone(), &self.namespace);
        api.delete_opt(name, &DeleteParams::background()).await?;
        Ok(())
    }

    /// Bounded GET poll: 100 ms cadence, 30 s total, until the Service reports
    /// 404. An API error or timeout stops before the replacement POST.
    async fn wait_for_service_absence(&self, name: &str) -> Result<(), ResourceOperationError> {
        let api = Api::<Service>::namespaced(self.client.clone(), &self.namespace);
        let poll = async {
            loop {
                if api.get_opt(name).await?.is_none() {
                    return Ok(());
                }
                tokio::time::sleep(SERVICE_ABSENCE_POLL).await;
            }
        };
        match tokio::time::timeout(SERVICE_ABSENCE_TIMEOUT, poll).await {
            Ok(result) => result,
            Err(_) => Err(ResourceOperationError::ServiceAbsenceTimeout {
                namespace: self.namespace.clone(),
                name: name.to_string(),
            }),
        }
    }

    async fn scale_deployment(
        &self,
        name: &str,
        replicas: i32,
    ) -> Result<(), ResourceOperationError> {
        let api = Api::<Deployment>::namespaced(self.client.clone(), &self.namespace);
        let mut scale: Scale = api.get_scale(name).await?;
        scale.metadata.resource_version = None;
        if scale.spec.is_none() {
            scale.spec = Some(ScaleSpec::default());
        }
        if let Some(scale_spec) = scale.spec.as_mut() {
            scale_spec.replicas = Some(replicas);
        }
        api.replace_scale(name, &PostParams::default(), &scale)
            .await?;
        api.get(name).await?;
        Ok(())
    }

    async fn rollback_created(
        &self,
        name: &str,
        created_service: bool,
        created_deployment: bool,
        failures: &mut Vec<DeprovisionFailure>,
    ) {
        if created_service {
            self.delete(
                Api::<Service>::namespaced(self.client.clone(), &self.namespace),
                name,
                OwnedResourceKind::Service,
                failures,
            )
            .await;
        }
        if created_deployment {
            self.delete(
                Api::<Deployment>::namespaced(self.client.clone(), &self.namespace),
                name,
                OwnedResourceKind::Deployment,
                failures,
            )
            .await;
        }
    }

    pub(crate) fn persisted_names(
        &self,
        spec: &FunctionSpec,
        deployment_objects: &BTreeMap<String, String>,
    ) -> Result<(String, String, String), ResourceOperationError> {
        let (Some(namespace), Some(deployment), Some(service)) = (
            deployment_objects.get("namespace"),
            deployment_objects.get("deployment"),
            deployment_objects.get("service"),
        ) else {
            return Err(ResourceOperationError::InvalidPersistedNames(
                "Persisted deployment objects are missing required names".to_string(),
            ));
        };
        if java_is_blank(namespace) || java_is_blank(deployment) || java_is_blank(service) {
            return Err(ResourceOperationError::InvalidPersistedNames(
                "Persisted deployment objects are missing required names".to_string(),
            ));
        }

        let function_name = spec.name.as_deref().unwrap_or_default();
        let expected = resource_name(function_name);
        if namespace != &self.namespace || deployment != &expected || service != &expected {
            return Err(ResourceOperationError::InvalidPersistedNames(format!(
                "Persisted deployment object names do not match function '{function_name}'"
            )));
        }

        Ok((namespace.clone(), deployment.clone(), service.clone()))
    }

    async fn delete<K>(
        &self,
        api: Api<K>,
        name: &str,
        resource: OwnedResourceKind,
        failures: &mut Vec<DeprovisionFailure>,
    ) where
        K: Clone + DeserializeOwned + Debug,
    {
        // `delete_opt` maps only an API 404 to `None`; every other API or
        // transport error is preserved verbatim.
        match api.delete_opt(name, &DeleteParams::background()).await {
            Ok(Some(_)) | Ok(None) => {}
            Err(error) => failures.push(DeprovisionFailure {
                resource,
                namespace: self.namespace.clone(),
                name: name.to_string(),
                error,
            }),
        }
    }
}

/// The API server's own words, without the status object around them.
fn api_message(error: &kube::Error) -> String {
    match error {
        kube::Error::Api(status) if !status.message.is_empty() => status.message.clone(),
        error => error.to_string(),
    }
}

/// The CPU quantity in millicores. `None` also for the forms Kubernetes keeps
/// for quantities nanofaas cannot declare.
fn cpu(quantities: Option<&BTreeMap<String, Quantity>>) -> Option<i64> {
    let text = &quantities?.get("cpu")?.0;
    match text.strip_suffix('m') {
        Some(milli) => milli.parse().ok(),
        None => millicores(&text.parse().ok()?).ok(),
    }
}

/// The memory quantity in bytes, or `None` like `cpu`. The API server rewrites
/// it in its shortest form: 1024Mi comes back as 1Gi.
fn memory(quantities: Option<&BTreeMap<String, Quantity>>) -> Option<i64> {
    let text = &quantities?.get("memory")?.0;
    let digits = text.find(|c: char| !c.is_ascii_digit());
    let (number, suffix) = text.split_at(digits.unwrap_or(text.len()));
    let (suffix, base) = match suffix.strip_suffix('i') {
        Some(suffix) => (suffix, 1024_i64),
        None => (suffix, 1000_i64),
    };
    let power = match suffix {
        "" => 0,
        "K" | "k" => 1,
        "M" => 2,
        "G" => 3,
        "T" => 4,
        _ => return None,
    };
    number.parse::<i64>().ok()?.checked_mul(base.pow(power))
}

/// Some providers answer "34+".
fn leading_number(version: &str) -> u32 {
    let end = version
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(version.len());
    version[..end].parse().unwrap_or(0)
}

fn function_resources(pod: &PodSpec) -> Option<&ResourceRequirements> {
    pod.containers
        .iter()
        .find(|container| container.name == FUNCTION_CONTAINER_NAME)?
        .resources
        .as_ref()
}

/// What must change in `current` for it to have all the `wanted` limits, or
/// `None` when it has them.
fn difference(
    wanted: ContainerLimits,
    current: Option<&ResourceRequirements>,
) -> Option<serde_json::Value> {
    let limits = current.and_then(|current| current.limits.as_ref());
    let requests = current.and_then(|current| current.requests.as_ref());
    let mut change = json!({});
    let mut compare = |resource: &str,
                       wanted: i64,
                       limit: Option<i64>,
                       request: Option<i64>,
                       quantity: String| {
        if limit == Some(wanted) {
            return;
        }
        // Read from the pod, not the spec: Kubernetes gives a pod that declares
        // only a limit a request equal to it, and keeping them equal is what
        // keeps the pod's QoS class.
        if limit.is_some() && limit == request {
            change["requests"][resource] = quantity.clone().into();
        }
        change["limits"][resource] = quantity.into();
    };
    if let Some(milli) = wanted.cpu {
        compare(
            "cpu",
            milli,
            cpu(limits),
            cpu(requests),
            cpu_quantity(milli),
        );
    }
    if let Some(mib) = wanted.memory_mib {
        let (limit, request) = (memory(limits), memory(requests));
        compare("memory", mebibytes(mib), limit, request, format!("{mib}Mi"));
    }
    (change != json!({})).then_some(change)
}

fn completed_replicas(deployment: &Deployment) -> Option<i32> {
    let desired = deployment.spec.as_ref()?.replicas.unwrap_or(1);
    let status = deployment.status.as_ref()?;
    (desired >= 0
        && status.observed_generation? >= deployment.metadata.generation?
        && status.updated_replicas.unwrap_or(0) == desired
        && status.replicas.unwrap_or(0) == desired
        && status.available_replicas.unwrap_or(0) == desired)
        .then_some(desired)
}

fn function_container(
    deployment: &Deployment,
) -> Result<(usize, &Container), ResourceOperationError> {
    let spec = deployment
        .spec
        .as_ref()
        .ok_or(ResourceOperationError::InvalidResource(
            "Deployment.spec missing",
        ))?;
    let pod_spec = spec
        .template
        .spec
        .as_ref()
        .ok_or(ResourceOperationError::InvalidResource(
            "Deployment template Pod spec missing",
        ))?;
    pod_spec
        .containers
        .iter()
        .enumerate()
        .find(|(_, container)| container.name == FUNCTION_CONTAINER_NAME)
        .ok_or(ResourceOperationError::InvalidResource(
            "Deployment function container missing",
        ))
}
