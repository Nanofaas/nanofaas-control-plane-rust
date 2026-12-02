use crate::catalog::{Catalog, CatalogLimits};
use crate::catalog_coordinator::{CatalogCoordinator, MutationError};
use crate::config::{Config, ConfigError};
use crate::invocation::{GenerationGate, InvocationShared, InvocationSnapshot};
use crate::registry::{DispatchLookup, FunctionUpdateRequest, Registry, RegistryStats};
use crate::resolve::ResolvedFunctionSpec;
use nanofaas_protocol::FunctionResponse;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::task::JoinHandle;

/// Startup failure. A catalog load/validation failure is reported before any
/// listener is bound.
#[derive(Debug)]
pub enum AppStateError {
    Config(ConfigError),
    Catalog(String),
    Registry(String),
    ClientBuild,
}

impl fmt::Display for AppStateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => write!(formatter, "{error}"),
            Self::Catalog(message) => write!(formatter, "{message}"),
            Self::Registry(message) => write!(formatter, "{message}"),
            Self::ClientBuild => formatter.write_str("failed to build the upstream HTTP client"),
        }
    }
}

impl std::error::Error for AppStateError {}

impl From<ConfigError> for AppStateError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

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
    catalog: Option<Arc<CatalogCoordinator>>,
}

impl AppState {
    /// Builds the state and restores the durable catalog before any listener is
    /// bound. The blocking load runs on `spawn_blocking`; the async reactor is
    /// never used for filesystem I/O.
    pub async fn new(config: Config) -> Result<Self, AppStateError> {
        let config = config.normalized();
        config.validate()?;

        let catalog_limits = CatalogLimits {
            max_functions: config.max_functions,
            max_bytes: config.catalog_max_bytes,
        };
        let catalog = if config.experimental_in_memory {
            None
        } else {
            Some(Catalog::new(config.catalog_path.clone()))
        };
        let registry = match &catalog {
            None => Registry::new(),
            Some(catalog) => {
                let catalog = catalog.clone();
                let loaded = tokio::task::spawn_blocking(move || catalog.load(catalog_limits))
                    .await
                    .map_err(|error| {
                        AppStateError::Catalog(format!(
                            "function catalog load task failed: {error}"
                        ))
                    })?
                    .map_err(|error| AppStateError::Catalog(error.to_string()))?;
                Registry::restore(loaded, config.max_functions, config.max_registry_bytes)
                    .map_err(|error| AppStateError::Registry(error.to_string()))?
            }
        };
        let registry = Arc::new(Mutex::new(registry));
        let gate = Arc::new(RegistryGate {
            registry: Arc::clone(&registry),
        });
        let invocation = InvocationShared::with_gate(config.clone(), gate)
            .map_err(|_| AppStateError::ClientBuild)?;
        let catalog = catalog.map(|catalog| {
            CatalogCoordinator::new(
                catalog,
                catalog_limits,
                Arc::clone(&registry),
                config.max_registry_bytes,
                config.max_lifetime,
                Arc::clone(&invocation),
            )
        });
        Ok(Self {
            inner: Arc::new(AppStateInner {
                config,
                registry,
                invocation,
                background: Mutex::new(None),
                catalog,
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

    /// True after a post-rename catalog commit failure. The process fails
    /// closed: readiness is DOWN and no further mutation or invocation is
    /// admitted until restart.
    pub fn catalog_failed(&self) -> bool {
        self.inner
            .catalog
            .as_ref()
            .is_some_and(|catalog| catalog.is_failed())
    }

    pub fn is_ready(&self) -> bool {
        !self.catalog_failed()
    }

    pub(crate) fn dispatch_lookup(&self, name: &str) -> DispatchLookup {
        self.with_registry(|registry| registry.dispatch_lookup(name))
    }

    pub(crate) async fn register_function(
        &self,
        spec: ResolvedFunctionSpec,
    ) -> Result<FunctionResponse, MutationError> {
        if let Some(catalog) = &self.inner.catalog {
            return catalog.register(spec).await;
        }
        let max_functions = self.inner.config.max_functions;
        let max_registry_bytes = self.inner.config.max_registry_bytes;
        self.with_registry(|registry| registry.register(spec, max_functions, max_registry_bytes))
            .map_err(MutationError::Registry)
    }

    pub(crate) async fn update_function(
        &self,
        name: &str,
        request: FunctionUpdateRequest,
    ) -> Result<FunctionResponse, MutationError> {
        if let Some(catalog) = &self.inner.catalog {
            return catalog.update(name, request).await;
        }
        let max_lifetime = self.inner.config.max_lifetime;
        let max_registry_bytes = self.inner.config.max_registry_bytes;
        self.with_registry(|registry| {
            registry.update(name, &request, max_lifetime, max_registry_bytes)
        })
        .map(|result| result.response)
        .map_err(MutationError::Registry)
    }

    pub(crate) async fn remove_function(
        &self,
        name: &str,
    ) -> Result<Option<FunctionResponse>, MutationError> {
        if let Some(catalog) = &self.inner.catalog {
            // The coordinator retires waiting retries inside the owned delete
            // transaction, after the durable and visible commit. Doing it in
            // the caller would be skipped if the caller is cancelled.
            return catalog.remove(name).await;
        }
        let removed = self
            .with_registry(|registry| registry.remove(name))
            .map_err(MutationError::Registry)?;
        if removed.is_some() {
            // `ExecutorBackedInvocationEnqueuer.onRemove` retires that
            // function's waiting retries immediately; the registry generation
            // is already gone, so a timer-only check would wait for the due
            // time to discover it.
            self.inner.invocation.retire_function(name);
        }
        Ok(removed)
    }

    pub(crate) fn get_function(&self, name: &str) -> Option<FunctionResponse> {
        self.with_registry(|registry| registry.get(name))
    }

    pub(crate) fn list_functions(&self) -> Vec<FunctionResponse> {
        self.with_registry(|registry| registry.list())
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

    /// Cancels owned executions, closes catalog mutation admission and drops
    /// retained state before the listeners are closed. Accepted mutations are
    /// joined by [`AppState::join_catalog_mutations`].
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
        if let Some(catalog) = &self.inner.catalog {
            catalog.begin_shutdown();
        }
        self.inner.invocation.begin_shutdown();
    }

    /// Joins every accepted catalog mutation. The caller bounds the wait; a
    /// task panic is reported rather than silently ignored.
    pub async fn join_catalog_mutations(&self) -> Result<(), String> {
        match &self.inner.catalog {
            Some(catalog) => catalog.join().await,
            None => Ok(()),
        }
    }

    fn with_registry<T>(&self, operation: impl FnOnce(&mut Registry) -> T) -> T {
        let mut registry: MutexGuard<'_, Registry> = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        operation(&mut registry)
    }

    #[cfg(test)]
    pub(crate) fn arm_catalog_fault(&self, point: crate::catalog::test_hooks::FaultPoint) {
        self.inner
            .catalog
            .as_ref()
            .expect("catalog fault hooks require persistent mode")
            .arm_fault(point);
    }

    #[cfg(test)]
    pub(crate) fn arm_catalog_pause(&self, pause: Arc<crate::catalog_coordinator::TestPause>) {
        self.inner
            .catalog
            .as_ref()
            .expect("catalog pause hooks require persistent mode")
            .arm_pause(pause);
    }

    #[cfg(test)]
    pub(crate) fn catalog_retained_task_count(&self) -> usize {
        self.inner
            .catalog
            .as_ref()
            .expect("catalog task diagnostics require persistent mode")
            .retained_task_count()
    }

    #[cfg(test)]
    pub(crate) fn catalog_available_admissions(&self) -> usize {
        self.inner
            .catalog
            .as_ref()
            .expect("catalog admission diagnostics require persistent mode")
            .available_admissions()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog_coordinator::{MAX_PENDING_MUTATIONS, MutationError, TestPause};
    use crate::registry::RegistryError;
    use crate::resolve::resolve;
    use axum::body::Body;
    use axum::http::Request;
    use serde_json::json;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};
    use tower::ServiceExt;

    // A failing assertion must not strand a spawn_blocking task on its gate.
    struct ReleasePause(Arc<TestPause>);
    impl Drop for ReleasePause {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "nanofaas-state-{label}-{}-{}",
                std::process::id(),
                SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&path).expect("create test directory");
            Self { path }
        }

        fn catalog(&self) -> PathBuf {
            self.path.join("functions.json")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn persistent_config(catalog_path: PathBuf) -> Config {
        Config {
            experimental_in_memory: false,
            catalog_path,
            ..Config::default()
        }
    }

    fn resolved(name: &str) -> ResolvedFunctionSpec {
        resolve(
            serde_json::from_value(json!({
                "name": name,
                "image": "unused",
                "executionMode": "EXTERNAL",
                "endpointUrl": "http://127.0.0.1:1/",
                "maxRetries": 0
            }))
            .expect("spec JSON"),
            Duration::from_secs(30 * 60),
        )
        .expect("valid spec")
    }

    fn resolved_local(name: &str) -> ResolvedFunctionSpec {
        resolve(
            serde_json::from_value(json!({
                "name": name,
                "image": "unused",
                "executionMode": "LOCAL",
                "maxRetries": 0
            }))
            .expect("spec JSON"),
            Duration::from_secs(30 * 60),
        )
        .expect("valid spec")
    }

    async fn wait_until(mut predicate: impl FnMut() -> bool, label: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if predicate() {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {label}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn pre_rename_fault_leaves_old_catalog_and_visible_state() {
        let dir = TempDir::new("pre-rename");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        state.register_function(resolved("kept")).await.unwrap();
        let before = std::fs::read(dir.catalog()).unwrap();

        state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
        let error = state
            .register_function(resolved("blocked"))
            .await
            .expect_err("the injected file-sync failure must fail the mutation");
        assert!(matches!(error, MutationError::SaveFailed(_)), "{error:?}");
        assert!(state.get_function("blocked").is_none());
        assert!(state.get_function("kept").is_some());
        assert_eq!(std::fs::read(dir.catalog()).unwrap(), before);
        assert!(state.is_ready());

        state.register_function(resolved("blocked")).await.unwrap();
        assert!(state.get_function("blocked").is_some());
    }

    #[tokio::test]
    async fn commit_uncertain_fails_closed_and_readiness_is_down() {
        let dir = TempDir::new("commit-uncertain");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        state.register_function(resolved("old")).await.unwrap();

        state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterRename);
        let error = state
            .register_function(resolved("new"))
            .await
            .expect_err("the injected post-rename failure must be uncertain");
        assert!(
            matches!(error, MutationError::CommitUncertain(_)),
            "{error:?}"
        );
        assert!(state.catalog_failed());
        assert!(!state.is_ready());
        // No rollback is reported and the visible registry is not swapped.
        assert!(state.get_function("new").is_none());
        assert!(state.get_function("old").is_some());
        // The rename did replace the durable file; the process must not keep
        // serving as if it had rolled back.
        assert!(
            std::fs::read_to_string(dir.catalog())
                .unwrap()
                .contains("\"name\":\"new\"")
        );

        let second = state
            .register_function(resolved("later"))
            .await
            .expect_err("mutations must fail closed");
        assert!(
            matches!(second, MutationError::CommitUncertain(_)),
            "{second:?}"
        );
        let delete = state
            .remove_function("old")
            .await
            .expect_err("deletes must fail closed");
        assert!(
            matches!(delete, MutationError::CommitUncertain(_)),
            "{delete:?}"
        );

        let invoke = crate::api::router(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/functions/old:invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"input":1}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(invoke.status(), 503);

        let readiness = crate::management::management_router(state.clone())
            .oneshot(
                Request::builder()
                    .uri("/actuator/health/readiness")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(readiness.status(), 503);
        let liveness = crate::management::management_router(state.clone())
            .oneshot(
                Request::builder()
                    .uri("/actuator/health/liveness")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(liveness.status(), 200);
    }

    #[tokio::test]
    async fn local_admission_is_refused_after_an_uncertain_catalog_commit() {
        let dir = TempDir::new("local-fail-closed");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        state
            .register_function(resolved_local("identity"))
            .await
            .unwrap();

        state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterRename);
        let error = state
            .register_function(resolved_local("other"))
            .await
            .expect_err("the injected post-rename failure must be uncertain");
        assert!(
            matches!(error, MutationError::CommitUncertain(_)),
            "{error:?}"
        );
        assert!(state.catalog_failed());

        let invoke = crate::api::router(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/functions/identity:invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"input":1}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            invoke.status(),
            503,
            "LOCAL must not be admitted after a failed catalog commit"
        );
        let snapshot = state.invocation_snapshot();
        assert_eq!(snapshot.executions_global, 0);
        assert_eq!(snapshot.input_bytes_global, 0);
    }

    #[tokio::test]
    async fn owned_mutation_survives_a_dropped_caller() {
        let dir = TempDir::new("dropped-caller");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        let pause = TestPause::new();
        let _release_on_failure = ReleasePause(Arc::clone(&pause));
        state.arm_catalog_pause(Arc::clone(&pause));

        let caller = {
            let state = state.clone();
            tokio::spawn(async move { state.register_function(resolved("owned")).await })
        };
        wait_until(|| pause.has_entered(), "the owned save to start").await;
        caller.abort();
        let _ = caller.await;
        pause.release();

        let state_reader = state.clone();
        wait_until(
            move || state_reader.get_function("owned").is_some(),
            "the owned mutation to publish",
        )
        .await;
        assert!(
            std::fs::read_to_string(dir.catalog())
                .unwrap()
                .contains("\"name\":\"owned\"")
        );
    }

    #[tokio::test]
    async fn shutdown_joins_an_accepted_save() {
        let dir = TempDir::new("shutdown-save");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        let pause = TestPause::new();
        let _release_on_failure = ReleasePause(Arc::clone(&pause));
        state.arm_catalog_pause(Arc::clone(&pause));

        let caller = {
            let state = state.clone();
            tokio::spawn(async move { state.register_function(resolved("shutdown")).await })
        };
        wait_until(|| pause.has_entered(), "the owned save to start").await;

        state.begin_shutdown();
        let joiner = {
            let state = state.clone();
            tokio::spawn(async move { state.join_catalog_mutations().await })
        };
        // The join must not return while the accepted save is paused.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!joiner.is_finished(), "shutdown abandoned an accepted save");
        pause.release();
        joiner
            .await
            .expect("join task")
            .expect("accepted mutation must finish");
        caller.await.expect("caller task").expect("registration");
        assert!(state.get_function("shutdown").is_some());
        assert!(
            std::fs::read_to_string(dir.catalog())
                .unwrap()
                .contains("\"name\":\"shutdown\"")
        );
    }

    #[tokio::test]
    async fn unavailable_recovery_records_count_toward_capacity_and_reserve_names() {
        let dir = TempDir::new("capacity");
        std::fs::write(
            dir.catalog(),
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"managed","image":"unused",
              "executionMode":"DEPLOYMENT","endpointUrl":"http://127.0.0.1:1/invoke",
              "timeoutMs":1000,"concurrency":1,"queueSize":10,"maxRetries":0},
              "deploymentMetadata":{"requestedExecutionMode":"DEPLOYMENT",
              "effectiveExecutionMode":"DEPLOYMENT","deploymentBackend":"k8s",
              "effectiveEndpointUrl":"http://127.0.0.1:1/invoke","deploymentObjects":{},
              "desiredReplicas":1}}]}"#,
        )
        .unwrap();
        let state = AppState::new(Config {
            max_functions: 1,
            ..persistent_config(dir.catalog())
        })
        .await
        .unwrap();
        assert_eq!(state.registry_stats().functions, 1);
        assert!(state.get_function("managed").is_none());
        assert!(state.list_functions().is_empty());

        let capacity = state
            .register_function(resolved("other"))
            .await
            .expect_err("the unavailable record must consume the count budget");
        assert!(
            matches!(
                capacity,
                MutationError::Registry(RegistryError::CountCapacity)
            ),
            "{capacity:?}"
        );
        let reserved = state
            .register_function(resolved("managed"))
            .await
            .expect_err("the unavailable name must be reserved");
        assert!(
            matches!(
                reserved,
                MutationError::Registry(RegistryError::Pending { .. })
            ),
            "{reserved:?}"
        );
        let delete = state
            .remove_function("managed")
            .await
            .expect_err("a managed recovery record must not be forgotten");
        assert!(
            matches!(
                delete,
                MutationError::Registry(RegistryError::ManagedUnavailable { .. })
            ),
            "{delete:?}"
        );
        assert_eq!(state.registry_stats().functions, 1);
    }

    #[tokio::test]
    async fn repeated_mutations_leave_no_retained_task_backlog() {
        let dir = TempDir::new("repeated");
        let state = AppState::new(persistent_config(dir.catalog()))
            .await
            .unwrap();
        for _ in 0..32 {
            state.register_function(resolved("churn")).await.unwrap();
            state.remove_function("churn").await.unwrap();
        }
        assert!(
            state.catalog_retained_task_count() <= 1,
            "completed mutation handles must be reaped on the production path"
        );
        assert_eq!(state.catalog_available_admissions(), MAX_PENDING_MUTATIONS);
        state.join_catalog_mutations().await.unwrap();
        assert_eq!(state.registry_stats().functions, 0);
        assert_eq!(state.registry_stats().bytes, 0);
    }
}
