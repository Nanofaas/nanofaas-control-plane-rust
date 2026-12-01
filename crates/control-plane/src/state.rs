use crate::config::{Config, ConfigError};
use crate::invocation::{InvocationShared, InvocationSnapshot};
use crate::registry::{Registry, RegistryError, RegistryStats};
use crate::resolve::ResolvedFunctionSpec;
use nanofaas_protocol::FunctionResponse;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::task::JoinHandle;

#[derive(Clone)]
pub struct AppState {
    inner: Arc<AppStateInner>,
}

struct AppStateInner {
    config: Config,
    registry: Mutex<Registry>,
    invocation: Arc<InvocationShared>,
    background: Mutex<Option<JoinHandle<()>>>,
}

impl AppState {
    pub fn new(config: Config) -> Result<Self, ConfigError> {
        config.validate()?;
        let invocation =
            InvocationShared::new(config.clone()).map_err(|_| ConfigError::ClientBuild)?;
        Ok(Self {
            inner: Arc::new(AppStateInner {
                config,
                registry: Mutex::new(Registry::new()),
                invocation,
                background: Mutex::new(None),
            }),
        })
    }

    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    pub fn registry_stats(&self) -> RegistryStats {
        self.with_registry(|registry| registry.stats())
    }

    pub fn invocation_snapshot(&self) -> InvocationSnapshot {
        self.inner.invocation.snapshot()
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

    /// The active function together with the registration generation its
    /// invocation must attribute capacity to.
    pub(crate) fn get_function_with_generation(
        &self,
        name: &str,
    ) -> Option<(FunctionResponse, u64)> {
        self.with_registry(|registry| registry.get_with_generation(name))
    }

    pub(crate) fn list_functions(&self) -> Vec<FunctionResponse> {
        self.with_registry(|registry| registry.list())
    }

    pub(crate) fn remove_function(&self, name: &str) -> Option<FunctionResponse> {
        self.with_registry(|registry| registry.remove(name))
    }

    pub(crate) fn invocation(&self) -> &Arc<InvocationShared> {
        &self.inner.invocation
    }

    /// Starts the retention sweep. The task holds only a weak reference to the
    /// invocation state, so it cannot keep `AppState` alive after shutdown.
    pub fn start_background(&self) {
        let mut background = self
            .inner
            .background
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if background.is_some() {
            return;
        }
        let weak = Arc::downgrade(&self.inner.invocation);
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(500));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(invocation) = weak.upgrade() else {
                    break;
                };
                if invocation.is_closed() {
                    break;
                }
                invocation.sweep_now();
            }
        });
        *background = Some(task);
    }

    /// Cancels owned executions and drops retained state before the listeners
    /// are closed. The caller waits for the bounded drain deadline.
    pub fn begin_shutdown(&self) {
        let background = self
            .inner
            .background
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(task) = background {
            task.abort();
        }
        self.inner.invocation.begin_shutdown();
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
