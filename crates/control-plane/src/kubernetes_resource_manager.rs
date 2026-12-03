//! Test-only typed Kubernetes deletion primitive.
//!
//! This module is compiled only under `cfg(test)` until provider lifecycle
//! integration exists. It exposes no Cargo feature or public capability and
//! does not implement the approved D23 lifecycle (pending state, 409 mapping,
//! invocation blocking, owned cancellation or restart recovery). It only owns
//! the primitive that attempts every resource delete and preserves every
//! failure.

use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::autoscaling::v2::HorizontalPodAutoscaler;
use k8s_openapi::api::core::v1::Service;
use kube::Client;
use kube::api::{Api, DeleteParams};
use serde::de::DeserializeOwned;
use std::fmt::Debug;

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

/// Concrete client + fixed namespace. Test-only until the provider lifecycle
/// exists; no generic provider, spawning or cancellation layer is introduced
/// here.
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

    /// Attempts all three owned deletes sequentially in Java's order (HPA,
    /// Service, Deployment) and collects every failure. A successful DELETE
    /// acknowledgement and an API 404 both count as cleaned. There is no
    /// short-circuit, retry, extra GET or garbage-collection wait here.
    pub(crate) async fn deprovision(&self, function_name: &str) -> Result<(), PartialDeprovision> {
        let name = format!("fn-{function_name}");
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
