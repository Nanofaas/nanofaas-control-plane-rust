//! The concrete owned mutation coordinator for the durable catalog (M2 Task 4b).
//!
//! One accepted mutation is one owned task: it clones the current registry
//! snapshot, validates and applies the change to the clone, performs the
//! blocking catalog save on `spawn_blocking`, and only then swaps the clone
//! into the visible registry. The caller awaits a oneshot result; dropping the
//! caller does not cancel the owned task. Mutations are serialized by an async
//! mutex and pending admission is bounded, so queued tasks carry one parsed
//! command rather than an unbounded registry clone.
//!
//! The commit boundary follows the accepted storage contract:
//!
//! - `Rejected` / `NotCommitted` leave both the old durable catalog and the old
//!   visible registry intact; the caller gets a 503 and the coordinator remains
//!   healthy.
//! - `CommitUncertain` (rename succeeded, parent sync failed) marks the
//!   coordinator failed. The visible registry is not swapped, no rollback is
//!   reported and every later mutation/invocation is refused until restart.
//!   Readiness reports DOWN.

use crate::capacity::CapacityRegistry;
use crate::catalog::{Catalog, CatalogLimits, CatalogRejection, CatalogSaveError};
use crate::config::FunctionDefaults;
use crate::generation::FunctionGeneration;
use crate::invocation::InvocationShared;
use crate::registry::{FunctionUpdateRequest, Registry, RegistryError, UpdateResult};
use crate::resolve::ResolvedFunctionSpec;
use nanofaas_protocol::FunctionResponse;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinHandle;

/// Bound on accepted-but-not-finished catalog mutations. Each pending task
/// holds one parsed command; only the task that owns the serialization lock
/// clones the registry snapshot. The bound keeps retained command memory and
/// the shutdown join set explicit.
pub(crate) const MAX_PENDING_MUTATIONS: usize = 8;

#[derive(Debug)]
pub(crate) enum MutationError {
    Registry(RegistryError),
    NotFound,
    /// The bounded pending-admission budget is exhausted.
    Busy,
    /// The process is shutting down and accepts no new mutations.
    Closed,
    /// The save failed before the atomic rename. The old catalog and visible
    /// registry are intact.
    SaveFailed(String),
    /// The rename happened but the parent sync failed. The process fails closed.
    CommitUncertain(String),
}

impl From<RegistryError> for MutationError {
    fn from(error: RegistryError) -> Self {
        Self::Registry(error)
    }
}

impl MutationError {
    fn commit_uncertain() -> Self {
        Self::CommitUncertain(
            "the function catalog commit state is uncertain; restart is required".to_string(),
        )
    }
}

enum Mutation {
    /// Boxed so a pending task carries a bounded command allocation rather than
    /// inflating every enum slot with the full resolved spec.
    Register(Box<ResolvedFunctionSpec>),
    Update {
        name: String,
        request: FunctionUpdateRequest,
    },
    Remove {
        name: String,
    },
}

enum Planned {
    Function(FunctionResponse),
    Removed(FunctionResponse),
    NoChange(FunctionResponse),
    NotFound,
}

#[derive(Debug)]
pub(crate) enum MutationOutcome {
    Function(FunctionResponse),
    Removed(FunctionResponse),
    NotFound,
}

#[derive(Default)]
struct CoordinatorInner {
    closed: bool,
    failed: bool,
    tasks: Vec<JoinHandle<()>>,
}

pub(crate) struct CatalogCoordinator {
    catalog: Catalog,
    limits: CatalogLimits,
    registry: Arc<Mutex<Registry>>,
    max_registry_bytes: usize,
    max_lifetime: Duration,
    /// Configured resolver defaults for omitted PATCH fields. Stored resolved
    /// specs carry explicit values, so this never rewrites existing entries.
    function_defaults: FunctionDefaults,
    serial: tokio::sync::Mutex<()>,
    admission: Arc<Semaphore>,
    inner: Mutex<CoordinatorInner>,
    /// Retry retirement belongs to the owned delete transaction, not to the
    /// caller: a cancelled DELETE caller must not leave a waiting retry behind.
    invocation: Arc<InvocationShared>,
    /// Shared physical-admission authority. Capacity changes happen only after
    /// the durable save succeeds, under the registry commit mutex.
    capacity: Arc<CapacityRegistry>,
    #[cfg(test)]
    test_fault: Mutex<Option<crate::catalog::test_hooks::FaultPoint>>,
    #[cfg(test)]
    test_pause: Mutex<Option<Arc<TestPause>>>,
}

impl CatalogCoordinator {
    // The constructor wires the two shared post-commit owners explicitly; a
    // parameter struct would add a parallel abstraction for one call site.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        catalog: Catalog,
        limits: CatalogLimits,
        registry: Arc<Mutex<Registry>>,
        max_registry_bytes: usize,
        max_lifetime: Duration,
        function_defaults: FunctionDefaults,
        invocation: Arc<InvocationShared>,
        capacity: Arc<CapacityRegistry>,
    ) -> Arc<Self> {
        Arc::new(Self {
            catalog,
            limits,
            registry,
            max_registry_bytes,
            max_lifetime,
            function_defaults,
            serial: tokio::sync::Mutex::new(()),
            admission: Arc::new(Semaphore::new(MAX_PENDING_MUTATIONS)),
            inner: Mutex::new(CoordinatorInner::default()),
            invocation,
            capacity,
            #[cfg(test)]
            test_fault: Mutex::new(None),
            #[cfg(test)]
            test_pause: Mutex::new(None),
        })
    }

    pub(crate) async fn register(
        self: &Arc<Self>,
        spec: ResolvedFunctionSpec,
    ) -> Result<FunctionResponse, MutationError> {
        match self.submit(Mutation::Register(Box::new(spec))).await? {
            MutationOutcome::Function(response) => Ok(response),
            MutationOutcome::Removed(_) | MutationOutcome::NotFound => {
                unreachable!("a register mutation cannot remove or miss a function")
            }
        }
    }

    pub(crate) async fn update(
        self: &Arc<Self>,
        name: &str,
        request: FunctionUpdateRequest,
    ) -> Result<FunctionResponse, MutationError> {
        match self
            .submit(Mutation::Update {
                name: name.to_string(),
                request,
            })
            .await?
        {
            MutationOutcome::Function(response) => Ok(response),
            MutationOutcome::NotFound => Err(MutationError::NotFound),
            MutationOutcome::Removed(_) => {
                unreachable!("an update mutation cannot remove a function")
            }
        }
    }

    pub(crate) async fn remove(
        self: &Arc<Self>,
        name: &str,
    ) -> Result<Option<FunctionResponse>, MutationError> {
        match self
            .submit(Mutation::Remove {
                name: name.to_string(),
            })
            .await?
        {
            MutationOutcome::Removed(response) => Ok(Some(response)),
            MutationOutcome::NotFound => Ok(None),
            MutationOutcome::Function(_) => {
                unreachable!("a remove mutation cannot return a function")
            }
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, CoordinatorInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn lock_registry(&self) -> MutexGuard<'_, Registry> {
        self.registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.lock_inner().failed
    }

    pub(crate) fn begin_shutdown(&self) {
        self.lock_inner().closed = true;
    }

    /// Stops accepting mutations and joins every accepted owned task. Returns
    /// an error if a task panicked; all tasks are still joined first.
    pub(crate) async fn join(&self) -> Result<(), String> {
        let tasks = {
            let mut inner = self.lock_inner();
            inner.closed = true;
            std::mem::take(&mut inner.tasks)
        };
        let mut failure = None;
        for handle in tasks {
            if let Err(error) = handle.await
                && failure.is_none()
            {
                failure = Some(format!("catalog mutation task failed: {error}"));
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn submit(
        self: &Arc<Self>,
        mutation: Mutation,
    ) -> Result<MutationOutcome, MutationError> {
        let permit = self
            .admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| MutationError::Busy)?;
        let (sender, receiver) = oneshot::channel();
        {
            let mut inner = self.lock_inner();
            if inner.failed {
                return Err(MutationError::commit_uncertain());
            }
            if inner.closed {
                return Err(MutationError::Closed);
            }
            // Reap completed owned tasks on the mutation path itself. The
            // admission semaphore already bounds live tasks; this keeps the
            // shutdown join set from retaining one handle per completed
            // mutation. Observation helpers must not perform this cleanup.
            inner.tasks.retain(|handle| !handle.is_finished());
            let coordinator = Arc::clone(self);
            let handle = tokio::spawn(async move {
                let result = coordinator.run_mutation(mutation).await;
                let _ = sender.send(result);
                drop(permit);
            });
            inner.tasks.push(handle);
        }
        receiver.await.unwrap_or(Err(MutationError::Closed))
    }

    async fn run_mutation(&self, mutation: Mutation) -> Result<MutationOutcome, MutationError> {
        let _serial = self.serial.lock().await;
        if self.is_failed() {
            return Err(MutationError::commit_uncertain());
        }

        // Retry retirement is part of the owned delete transaction. Capture the
        // name before the mutation is consumed so a dropped caller cannot skip
        // it after the durable and visible commit.
        let removal_name = match &mutation {
            Mutation::Remove { name } => Some(name.clone()),
            Mutation::Register(_) | Mutation::Update { .. } => None,
        };

        // Snapshot construction happens under the registry lock and is released
        // before any filesystem work. The serialization mutex keeps this
        // snapshot coherent with the later visible commit.
        let (mut candidate, planned, function_generation, removed_generation) = {
            let registry = self.lock_registry();
            let mut candidate = registry.clone();
            let planned = match mutation {
                Mutation::Register(spec) => Planned::Function(candidate.register(
                    *spec,
                    self.limits.max_functions,
                    self.max_registry_bytes,
                )?),
                Mutation::Update { name, request } => {
                    let UpdateResult { response, changed } = candidate.update(
                        &name,
                        &request,
                        self.function_defaults,
                        self.max_lifetime,
                        self.max_registry_bytes,
                    )?;
                    if changed {
                        Planned::Function(response)
                    } else {
                        Planned::NoChange(response)
                    }
                }
                Mutation::Remove { name } => match candidate.remove(&name)? {
                    Some(response) => Planned::Removed(response),
                    None => Planned::NotFound,
                },
            };
            let function_generation = match &planned {
                Planned::Function(response) => candidate.generation(&response.name),
                _ => None,
            };
            let removed_generation = match &planned {
                Planned::Removed(_) => removal_name
                    .as_deref()
                    .and_then(|name| registry.generation(name)),
                _ => None,
            };
            (candidate, planned, function_generation, removed_generation)
        };

        match planned {
            Planned::NoChange(response) => return Ok(MutationOutcome::Function(response)),
            Planned::NotFound => return Ok(MutationOutcome::NotFound),
            Planned::Function(_) | Planned::Removed(_) => {}
        }

        let entries = candidate.catalog_entries();
        let catalog = self.catalog.clone();
        let limits = self.limits;
        #[cfg(test)]
        let fault = self
            .test_fault
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        #[cfg(test)]
        let pause = self
            .test_pause
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();

        let save = tokio::task::spawn_blocking(move || {
            // The storage fault hooks are thread-local. They must be armed on
            // this blocking thread; arming them on the caller's thread would
            // not carry across spawn_blocking.
            #[cfg(test)]
            {
                if let Some(point) = fault {
                    crate::catalog::test_hooks::arm(point);
                }
                if let Some(pause) = pause {
                    pause.wait();
                }
            }
            catalog.save(&entries, limits)
        })
        .await;

        match save {
            Ok(Ok(())) => {}
            Ok(Err(CatalogSaveError::CommitUncertain(error))) => {
                self.mark_failed();
                return Err(MutationError::CommitUncertain(error.to_string()));
            }
            Ok(Err(CatalogSaveError::NotCommitted(error))) => {
                return Err(MutationError::SaveFailed(error.to_string()));
            }
            Ok(Err(CatalogSaveError::Rejected(rejection))) => {
                return Err(map_rejection(rejection));
            }
            Err(join_error) => {
                // A panicking blocking task may have completed the rename
                // before the panic. The stage is unknown, so it cannot promise
                // that the old catalog is intact: fail closed as uncertain.
                self.mark_failed();
                return Err(MutationError::CommitUncertain(format!(
                    "catalog save task failed: {join_error}"
                )));
            }
        }

        // Visible commit is atomic under the registry lock and happens only
        // after the durable publication succeeded. Capacity install/retire is
        // quiet here; the candidate identity is updated if a live standalone
        // entry was adopted, before the visible swap.
        let mut opened = false;
        let mut opened_name = None;
        {
            let mut registry = self.lock_registry();
            match &planned {
                Planned::Function(response) => {
                    let id = function_generation.expect("committed function identity");
                    let candidate_generation = FunctionGeneration::new(&response.name, id)
                        .expect("validated generation is positive and nonblank");
                    let (chosen, did_open) = self.capacity.install_generation(
                        &response.name,
                        candidate_generation,
                        response.concurrency,
                        response.queue_size,
                    );
                    candidate.set_generation(&response.name, chosen.id);
                    opened = did_open;
                    opened_name = Some(response.name.clone());
                }
                Planned::Removed(_) => {
                    if let (Some(name), Some(id)) = (removal_name.as_deref(), removed_generation) {
                        let generation = FunctionGeneration::new(name, id)
                            .expect("removed generation is positive and nonblank");
                        self.capacity.retire_generation(&generation);
                    }
                }
                Planned::NoChange(_) | Planned::NotFound => {}
            }
            *registry = candidate;
        }

        // Accepted post-commit effects belong to this owned serial transaction,
        // so a cancelled caller cannot skip them and concurrent durable
        // mutations cannot reorder them. Java's registration listeners run
        // before the durable commit with rollback; the accepted Rust
        // architecture intentionally applies pool effects only after the
        // visible/durable commit. This is not identical callback timing.
        match &planned {
            Planned::Function(response) => {
                self.invocation
                    .pool()
                    .set_reference(&response.name, response.endpoint_url.as_deref());
            }
            Planned::Removed(_) => {
                if let Some(name) = removal_name.as_deref() {
                    self.invocation.pool().remove_reference(name);
                }
            }
            Planned::NoChange(_) | Planned::NotFound => {}
        }

        if let Some(name) = removal_name {
            // The registry generation is already gone, so a retry can no
            // longer attach; retiring the waiting job releases its retained
            // input and retry reservation now. The capacity-backed gate takes
            // no registry lock, and this remains outside the registry lock.
            self.invocation.retire_function(&name);
        }

        let outcome = match planned {
            Planned::Function(response) => Ok(MutationOutcome::Function(response)),
            Planned::Removed(response) => Ok(MutationOutcome::Removed(response)),
            Planned::NoChange(_) | Planned::NotFound => {
                unreachable!("no-op and missing outcomes never reach the save path")
            }
        };

        // Deferred listener notification: no registry, invocation or catalog
        // transaction lock is held, so a listener may re-enter the coordinator.
        drop(_serial);
        if opened && let Some(name) = opened_name {
            self.capacity.notify_capacity_available(&name);
        }
        outcome
    }

    fn mark_failed(&self) {
        {
            let mut inner = self.lock_inner();
            inner.failed = true;
        }
        // Fail closed for execution admission too: a retry timer must not
        // start from the old registry after the catalog's commit became
        // uncertain. Shutdown drains live records and closes admission; the
        // process is expected to restart.
        self.invocation.begin_shutdown();
    }

    #[cfg(test)]
    pub(crate) fn arm_fault(&self, point: crate::catalog::test_hooks::FaultPoint) {
        *self.test_fault.lock().unwrap_or_else(|p| p.into_inner()) = Some(point);
    }

    #[cfg(test)]
    pub(crate) fn arm_pause(&self, pause: Arc<TestPause>) {
        *self.test_pause.lock().unwrap_or_else(|p| p.into_inner()) = Some(pause);
    }

    #[cfg(test)]
    pub(crate) fn retained_task_count(&self) -> usize {
        // Observation only: no cleanup here, or the measurement would hide
        // retention in the production path.
        self.lock_inner().tasks.len()
    }

    #[cfg(test)]
    pub(crate) fn available_admissions(&self) -> usize {
        self.admission.available_permits()
    }
}

fn map_rejection(rejection: CatalogRejection) -> MutationError {
    match rejection {
        CatalogRejection::DuplicateName(_) => MutationError::Registry(RegistryError::Duplicate),
        CatalogRejection::TooManyFunctions { .. } => {
            MutationError::Registry(RegistryError::CountCapacity)
        }
        CatalogRejection::InvalidFunction { name, details } => {
            MutationError::Registry(RegistryError::InvalidUpdate {
                message: format!(
                    "function catalog contains an invalid function '{name}': {}",
                    details.join("; ")
                ),
            })
        }
        CatalogRejection::InvalidMetadata { name, reason } => MutationError::SaveFailed(format!(
            "function catalog contains invalid metadata for '{name}': {reason}"
        )),
        CatalogRejection::InvalidLimits
        | CatalogRejection::TooLarge { .. }
        | CatalogRejection::Serialize(_) => MutationError::SaveFailed(format!("{rejection}")),
    }
}

/// Test-only pause inside the blocking save. It lets a test observe an owned
/// mutation in flight, drop the caller, or start shutdown, without adding an
/// I/O-trait framework to production.
#[cfg(test)]
pub(crate) struct TestPause {
    entered: std::sync::atomic::AtomicBool,
    released: Mutex<bool>,
    condvar: std::sync::Condvar,
}

#[cfg(test)]
impl TestPause {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: std::sync::atomic::AtomicBool::new(false),
            released: Mutex::new(false),
            condvar: std::sync::Condvar::new(),
        })
    }

    pub(crate) fn has_entered(&self) -> bool {
        self.entered.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn release(&self) {
        let mut released = self.released.lock().unwrap_or_else(|p| p.into_inner());
        *released = true;
        self.condvar.notify_all();
    }

    fn wait(&self) {
        self.entered
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut released = self.released.lock().unwrap_or_else(|p| p.into_inner());
        while !*released {
            released = self
                .condvar
                .wait(released)
                .unwrap_or_else(|p| p.into_inner());
        }
    }
}

// Independent reviewer regression: observations must not mutate production state.
#[cfg(test)]
#[path = "../tests/support/catalog_coordinator_review.rs"]
mod independent_review;
