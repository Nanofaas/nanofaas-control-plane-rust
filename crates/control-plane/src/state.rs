use crate::config::{Config, ConfigError};
use crate::invocation::{GenerationGate, InvocationShared, InvocationSnapshot};
use crate::registry::{DispatchSpec, Registry, RegistryError, RegistryStats};
use crate::resolve::ResolvedFunctionSpec;
use nanofaas_protocol::FunctionResponse;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::task::JoinHandle;

/// Retry generation fencing backed by the live registry. Register/remove take
/// only the registry lock, so checking it under the invocation lock cannot
/// deadlock against them.
struct RegistryGate {
    registry: Arc<Mutex<Registry>>,
}

impl GenerationGate for RegistryGate {
    fn is_current(&self, function: &str, generation: u64) -> bool {
        self.registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .generation(function)
            == Some(generation)
    }
}

#[derive(Clone)]
pub struct AppState {
    inner: Arc<AppStateInner>,
}

struct AppStateInner {
    config: Config,
    registry: Arc<Mutex<Registry>>,
    invocation: Arc<InvocationShared>,
    background: Mutex<Option<JoinHandle<()>>>,
}

impl AppState {
    pub fn new(config: Config) -> Result<Self, ConfigError> {
        let config = config.normalized();
        config.validate()?;
        let registry = Arc::new(Mutex::new(Registry::new()));
        let gate = Arc::new(RegistryGate {
            registry: Arc::clone(&registry),
        });
        let invocation = InvocationShared::with_gate(config.clone(), gate)
            .map_err(|_| ConfigError::ClientBuild)?;
        Ok(Self {
            inner: Arc::new(AppStateInner {
                config,
                registry,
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

    /// The active dispatch view together with the registration generation its
    /// invocation must attribute capacity to.
    pub(crate) fn get_dispatch_with_generation(&self, name: &str) -> Option<(DispatchSpec, u64)> {
        self.with_registry(|registry| registry.get_dispatch(name))
    }

    pub(crate) fn list_functions(&self) -> Vec<FunctionResponse> {
        self.with_registry(|registry| registry.list())
    }

    pub(crate) fn remove_function(&self, name: &str) -> Option<FunctionResponse> {
        let removed = self.with_registry(|registry| registry.remove(name));
        if removed.is_some() {
            // `ExecutorBackedInvocationEnqueuer.onRemove` retires that
            // function's waiting retries immediately; the registry generation
            // is already gone, so a timer-only check would wait for the due
            // time to discover it.
            self.inner.invocation.retire_function(name);
        }
        removed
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
