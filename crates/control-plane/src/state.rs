use crate::config::{Config, ConfigError};
use crate::registry::{Registry, RegistryError, RegistryStats};
use crate::resolve::ResolvedFunctionSpec;
use nanofaas_protocol::FunctionResponse;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone)]
pub struct AppState {
    inner: Arc<AppStateInner>,
}

struct AppStateInner {
    config: Config,
    registry: Mutex<Registry>,
}

impl AppState {
    pub fn new(config: Config) -> Result<Self, ConfigError> {
        config.validate()?;
        Ok(Self {
            inner: Arc::new(AppStateInner {
                config,
                registry: Mutex::new(Registry::new()),
            }),
        })
    }

    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    pub fn registry_stats(&self) -> RegistryStats {
        self.with_registry(|registry| registry.stats())
    }

    pub(crate) fn register_function(
        &self,
        spec: ResolvedFunctionSpec,
    ) -> Result<FunctionResponse, RegistryError> {
        let max_functions = self.inner.config.max_functions;
        let max_registry_bytes = self.inner.config.max_registry_bytes;
        self.with_registry(|registry| registry.register(spec, max_functions, max_registry_bytes))
    }

    pub(crate) fn get_function(&self, name: &str) -> Option<FunctionResponse> {
        self.with_registry(|registry| registry.get(name))
    }

    pub(crate) fn list_functions(&self) -> Vec<FunctionResponse> {
        self.with_registry(|registry| registry.list())
    }

    pub(crate) fn remove_function(&self, name: &str) -> Option<FunctionResponse> {
        self.with_registry(|registry| registry.remove(name))
    }

    fn with_registry<T>(&self, operation: impl FnOnce(&mut Registry) -> T) -> T {
        let mut registry: MutexGuard<'_, Registry> = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        operation(&mut registry)
    }
}
