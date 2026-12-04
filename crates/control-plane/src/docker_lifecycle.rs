//! Concrete multi-function Docker lifecycle entry point.
//!
//! One shared Engine client and a narrow function map of per-function
//! `DockerProvider` handles. The catalog owns the desired spec/replica count
//! and serializes lifecycle mutations; this type stores no desired state.
//! The map lock is released before every Engine or readiness await. A failed
//! registration releases a provider only when it owns no cleanup identity;
//! uncertain rollbacks and pending removals remain retryable.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use nanofaas_protocol::FunctionSpec;

use crate::container_names::{container_prefix, validate_namespace};
use crate::container_one_shot::enabled_for;
use crate::container_readiness::ReadinessProbe;
use crate::deployment_result::{ProvisionResult, ReplicaStatus};
use crate::docker_engine::DockerEngineClient;
use crate::docker_provider::{BACKEND_ID, DockerProvider, DockerProviderError};
use crate::java_text::java_is_blank;

pub(crate) struct DockerLifecycle {
    engine: DockerEngineClient,
    network: String,
    namespace: Option<String>,
    readiness: ReadinessProbe,
    cpuset: Option<String>,
    strict_memory: bool,
    providers: Mutex<BTreeMap<String, Arc<DockerProvider>>>,
}

impl DockerLifecycle {
    pub(crate) fn new(
        engine: DockerEngineClient,
        network: impl Into<String>,
        namespace: Option<&str>,
        readiness: ReadinessProbe,
        cpuset: Option<String>,
        strict_memory: bool,
    ) -> Result<Self, DockerProviderError> {
        let network = network.into();
        if java_is_blank(&network) {
            return Err(DockerProviderError::InvalidSpec(
                "named network must not be empty".to_owned(),
            ));
        }
        if let Some(namespace) = namespace {
            validate_namespace(namespace).map_err(DockerProviderError::Identity)?;
        }
        Ok(Self {
            engine,
            network,
            namespace: namespace.map(str::to_owned),
            readiness,
            cpuset,
            strict_memory,
            providers: Mutex::new(BTreeMap::new()),
        })
    }

    pub(crate) fn backend_id(&self) -> &'static str {
        BACKEND_ID
    }

    pub(crate) fn prefix_for(&self, function: &str) -> String {
        container_prefix(function, self.namespace.as_deref())
    }

    /// The map lock covers only lookup/insertion and provider construction,
    /// which performs no Engine or readiness I/O. The function name is derived
    /// from the spec; there is no independent function/spec identity.
    fn provider_for(
        &self,
        function: &str,
        saved_prefix: &str,
        one_shot: bool,
    ) -> Result<Arc<DockerProvider>, DockerProviderError> {
        let mut providers = self
            .providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = providers.get(function) {
            if existing.saved_prefix() != saved_prefix || existing.is_one_shot() != one_shot {
                return Err(DockerProviderError::Identity(
                    "persisted container identity does not match the provider",
                ));
            }
            return Ok(Arc::clone(existing));
        }
        let provider = Arc::new(
            DockerProvider::new(
                self.engine.clone(),
                function,
                self.namespace.as_deref(),
                saved_prefix,
                self.network.clone(),
                self.readiness.clone(),
                one_shot,
            )?
            .with_runtime_constraints(self.cpuset.clone(), self.strict_memory),
        );
        providers.insert(function.to_owned(), Arc::clone(&provider));
        Ok(provider)
    }

    /// Fresh registration derives the prefix internally.
    pub(crate) async fn provision(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        callback_url: Option<&str>,
    ) -> Result<ProvisionResult, DockerProviderError> {
        let function = function_name(spec)?;
        let prefix = self.prefix_for(function);
        let provider = self.provider_for(function, &prefix, enabled_for(spec))?;
        match provider
            .provision(spec, desired_replicas, callback_url)
            .await
        {
            Ok(result) => Ok(result),
            Err(error) => {
                if provider.is_vacant() {
                    self.release(function, &provider);
                }
                Err(error)
            }
        }
    }

    /// Recovery and delete require a validated nonblank persisted prefix.
    pub(crate) async fn reconcile(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        callback_url: Option<&str>,
        saved_prefix: &str,
    ) -> Result<ProvisionResult, DockerProviderError> {
        let provider = self.provider_for(function_name(spec)?, saved_prefix, enabled_for(spec))?;
        provider
            .reconcile(spec, desired_replicas, callback_url)
            .await
    }

    pub(crate) async fn deprovision(
        &self,
        spec: &FunctionSpec,
        saved_prefix: &str,
    ) -> Result<(), DockerProviderError> {
        let function = function_name(spec)?;
        let provider = self.provider_for(function, saved_prefix, enabled_for(spec))?;
        match provider.deprovision().await {
            Ok(()) => {
                self.release(function, &provider);
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Scale the existing deployment, even when its observed indexes have
    /// gaps. The catalog supplies the desired count and serializes mutations.
    pub(crate) async fn set_replicas(
        &self,
        spec: &FunctionSpec,
        desired_replicas: i32,
        callback_url: Option<&str>,
    ) -> Result<(), DockerProviderError> {
        let provider = self.existing(function_name(spec)?).ok_or_else(|| {
            DockerProviderError::InvalidSpec("function has no Docker deployment".to_owned())
        })?;
        if provider.is_one_shot() != enabled_for(spec) {
            return Err(DockerProviderError::InvalidSpec(
                "function one-shot profile does not match the deployment".to_owned(),
            ));
        }
        provider.scale_down(spec, desired_replicas).await?;
        provider
            .scale_up(spec, desired_replicas, callback_url)
            .await
    }

    pub(crate) fn replica_status(
        &self,
        function: &str,
        desired_replicas: i32,
    ) -> Option<ReplicaStatus> {
        self.existing(function)
            .map(|provider| provider.replica_status(desired_replicas))
    }

    fn existing(&self, function: &str) -> Option<Arc<DockerProvider>> {
        self.providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(function)
            .cloned()
    }

    fn release(&self, function: &str, provider: &Arc<DockerProvider>) {
        let mut providers = self
            .providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if providers
            .get(function)
            .is_some_and(|current| Arc::ptr_eq(current, provider))
        {
            providers.remove(function);
        }
    }

    #[cfg(test)]
    pub(crate) fn tracked_count(&self) -> usize {
        self.providers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
}

fn function_name(spec: &FunctionSpec) -> Result<&str, DockerProviderError> {
    spec.name
        .as_deref()
        .filter(|name| !java_is_blank(name))
        .ok_or_else(|| {
            DockerProviderError::InvalidSpec("function name must not be blank".to_owned())
        })
}
