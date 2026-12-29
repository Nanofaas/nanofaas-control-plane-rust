use crate::catalog::CatalogEntry;
use crate::config::{
    DEFAULT_FUNCTION_CONCURRENCY, DEFAULT_FUNCTION_MAX_RETRIES, DEFAULT_FUNCTION_QUEUE_SIZE,
    DEFAULT_FUNCTION_TIMEOUT_MS, FunctionDefaults,
};
use crate::deployment_result::{CONTAINERD_ATTEMPT_RECORD_KEY, CONTAINERD_BACKEND_ID};
use crate::java_text::java_is_blank;
use crate::resolve::{ResolvedFunctionSpec, resolve, validate_timeout};
use nanofaas_core_api::CONTAINERD_TEMPLATE_UPDATE;
use nanofaas_protocol::{
    ConcurrencyControlConfig, ExecutionMode, FunctionResponse, FunctionSpec, ScalingConfig,
};
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

/// Accounting overhead for one retained registry entry.
///
/// The byte budget is an internal experimental bound. It counts the serialized
/// response plus a fixed per-entry overhead; it is not an allocator measurement.
pub const ENTRY_OVERHEAD_BYTES: usize = 64;

pub fn retained_bytes(response: &FunctionResponse) -> usize {
    let mut bytes = SerializedBytes(ENTRY_OVERHEAD_BYTES);
    serde_json::to_writer(&mut bytes, response).map_or(usize::MAX, |_| bytes.0)
}

struct SerializedBytes(usize);

impl io::Write for SerializedBytes {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(data.len());
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn retained_entry_bytes(entry: &CatalogEntry, response: &FunctionResponse) -> usize {
    let private_bytes = entry
        .deployment_metadata
        .deployment_objects
        .iter()
        .filter(|(key, _)| private_deployment_object(entry, key))
        .fold(0_usize, |bytes, (key, value)| {
            bytes.saturating_add(key.len()).saturating_add(value.len())
        });
    retained_bytes(response).saturating_add(private_bytes)
}

fn private_deployment_object(entry: &CatalogEntry, key: &str) -> bool {
    entry.deployment_metadata.deployment_backend.as_deref() == Some(CONTAINERD_BACKEND_ID)
        && matches!(
            key,
            CONTAINERD_ATTEMPT_RECORD_KEY | CONTAINERD_TEMPLATE_UPDATE
        )
}

/// Diagnostic cap for resources reported by a partial deprovision.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
const MAX_REPORTED_RESOURCES: usize = 64;

/// Approximate retained-marker overhead, matching the registry's existing
/// serialized-response-plus-fixed-overhead accounting.
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
const UNAVAILABLE_OVERHEAD_BYTES: usize = 32;

/// A durable record whose provider-side application could not be verified, or
/// whose provider teardown completed only partially. The record stays in the
/// recovery map, reserves the name and is hidden from public reads; it is never
/// rewritten as a different mode. Removal-pending diagnostics are volatile and
/// are not serialized into the existing catalog schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Unavailable {
    /// Provider application/reconciliation has not established availability.
    Application { reason: String, managed: bool },
    /// A partial DELETE left provider resources that only a later DELETE may
    /// forget after successful cleanup.
    #[cfg_attr(
        not(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        )),
        expect(
            dead_code,
            reason = "the managed removal transaction constructs this variant only with the provider feature"
        )
    )]
    RemovalPending { remaining_resources: Vec<String> },
}

impl Unavailable {
    pub(crate) fn application(reason: String, managed: bool) -> Self {
        Self::Application {
            reason: bounded_reason(&reason),
            managed,
        }
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn removal_pending(resources: impl IntoIterator<Item = String>) -> Self {
        Self::RemovalPending {
            remaining_resources: resources
                .into_iter()
                .take(MAX_REPORTED_RESOURCES)
                .map(|resource| bounded_reason(&resource))
                .collect(),
        }
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    fn removal_pending_bytes(&self) -> usize {
        match self {
            Self::RemovalPending {
                remaining_resources,
            } => {
                UNAVAILABLE_OVERHEAD_BYTES
                    + remaining_resources.iter().map(String::len).sum::<usize>()
            }
            Self::Application { .. } => 0,
        }
    }
}

/// Java `FunctionRemovalPendingException.message`, including Java's
/// `List.toString` formatting rather than Rust's quoted Debug list.
pub(crate) fn removal_pending_message(name: &str, resources: &[String]) -> String {
    format!(
        "Removal of function '{name}' is pending: its deployment backend still owns [{}]. \
         The function admits no invocation and cannot be changed; retry DELETE \
         /v1/functions/{name} to resume the cleanup.",
        resources.join(", ")
    )
}

#[derive(Debug, Clone)]
pub(crate) struct RegisteredFunction {
    /// The exact durable recovery record persisted by the catalog.
    pub(crate) entry: CatalogEntry,
    /// The public response derived from the recovery record.
    pub(crate) response: FunctionResponse,
    pub(crate) bytes: usize,
    /// Registration incarnation. Delete followed by re-register creates a new
    /// generation; PATCH preserves it. Physical work admitted under an old
    /// generation can never debit a replacement's counters.
    pub(crate) generation: u64,
    pub(crate) unavailable: Option<Unavailable>,
    /// Volatile marker: the durable spec was committed but the managed provider
    /// has not acknowledged it. Never serialized; used only to reapply an
    /// identical PATCH while the provider application remains pending.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    pub(crate) pending_update: bool,
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    /// The catalog target is committed and still needs provider confirmation.
    /// Only changes made by the autoscaler are retried by its worker.
    pub(crate) pending_scale: Option<ScaleSource>,
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScaleSource {
    Explicit,
    #[cfg(any(test, feature = "autoscaler"))]
    Autoscaler {
        scale_up: bool,
    },
    #[cfg(any(
        feature = "k8s-deployment-provider",
        all(
            feature = "autoscaler",
            any(test, feature = "container-deployment-provider")
        )
    ))]
    WakeUp(WakeUpTransition),
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    all(
        feature = "autoscaler",
        any(test, feature = "container-deployment-provider")
    )
))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WakeUpTransition {
    #[cfg(feature = "autoscaler")]
    Scaling(u64),
    AwaitingReady(u64),
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    all(
        feature = "autoscaler",
        any(test, feature = "container-deployment-provider")
    )
))]
impl ScaleSource {
    pub(crate) fn wake_up(self) -> Option<WakeUpTransition> {
        match self {
            Self::WakeUp(transition) => Some(transition),
            _ => None,
        }
    }
}

#[cfg(any(
    feature = "k8s-deployment-provider",
    all(
        feature = "autoscaler",
        any(test, feature = "container-deployment-provider")
    )
))]
impl WakeUpTransition {
    pub(crate) fn awaiting_ready(self) -> bool {
        matches!(self, Self::AwaitingReady(_))
    }

    #[cfg(any(test, feature = "k8s-deployment-provider"))]
    pub(crate) fn id(self) -> u64 {
        match self {
            #[cfg(feature = "autoscaler")]
            Self::Scaling(id) => id,
            Self::AwaitingReady(id) => id,
        }
    }
}

impl RegisteredFunction {
    pub(crate) fn is_available(&self) -> bool {
        self.unavailable.is_none()
    }
}

/// Detached inputs for a scaler decision. The catalog remains their owner.
/// A PATCH can change these inputs while preserving invocation generation.
#[cfg(any(
    test,
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
pub(crate) struct AutoscaleTarget {
    pub(crate) generation: crate::execution_runtime_api::FunctionGeneration,
    pub(crate) scaling: nanofaas_protocol::ScalingConfig,
    desired_replicas: Option<i32>,
    pending_scale: Option<ScaleSource>,
    concurrency: Option<i32>,
    timeout_ms: Option<i32>,
    max_retries: Option<i32>,
}

#[cfg(any(
    test,
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
impl AutoscaleTarget {
    pub(crate) fn read(record: &RegisteredFunction) -> Option<Self> {
        let spec = &record.entry.spec;
        let scaling = spec.scaling_config.as_ref()?;
        if record.pending_update
            || record.pending_scale == Some(ScaleSource::Explicit)
            || scaling.strategy != Some(nanofaas_protocol::ScalingStrategy::Internal)
        {
            return None;
        }
        Some(Self {
            generation: crate::execution_runtime_api::FunctionGeneration::new(
                spec.name.as_ref()?,
                record.generation,
            )
            .ok()?,
            scaling: scaling.clone(),
            desired_replicas: record.entry.deployment_metadata.desired_replicas,
            pending_scale: record.pending_scale,
            concurrency: spec.concurrency,
            timeout_ms: spec.timeout_ms,
            max_retries: spec.max_retries,
        })
    }

    pub(crate) fn retry(&self) -> Option<(i32, bool)> {
        match self.pending_scale {
            Some(ScaleSource::Autoscaler { scale_up }) => {
                self.desired_replicas.map(|desired| (desired, scale_up))
            }
            #[cfg(feature = "autoscaler")]
            Some(ScaleSource::WakeUp(WakeUpTransition::Scaling(_))) => {
                self.desired_replicas.map(|desired| (desired, true))
            }
            _ => None,
        }
    }

    #[cfg(feature = "autoscaler")]
    pub(crate) fn pending_wake_up(&self) -> Option<WakeUpTransition> {
        self.pending_scale.and_then(ScaleSource::wake_up)
    }

    #[cfg(feature = "autoscaler")]
    pub(crate) fn starts_from_zero(&self) -> bool {
        self.desired_replicas == Some(0) && self.scaling.min_replicas == Some(0)
    }

    pub(crate) fn matches(&self, record: &RegisteredFunction) -> bool {
        let spec = &record.entry.spec;
        !record.pending_update
            && self.pending_scale == record.pending_scale
            && self.generation.id == record.generation
            && spec.name.as_deref() == Some(&self.generation.function)
            && spec.scaling_config.as_ref() == Some(&self.scaling)
            && self.desired_replicas == record.entry.deployment_metadata.desired_replicas
            && self.concurrency == spec.concurrency
            && self.timeout_ms == spec.timeout_ms
            && self.max_retries == spec.max_retries
    }
}

#[cfg(feature = "concurrency-control")]
use crate::concurrency_control::api::ControlSnapshot;

/// The function settings carried into an invocation attempt.
///
/// Keeping this separate from `FunctionResponse` means an invocation does not
/// clone the resolved command, environment or nested resource configuration
/// that the dispatcher never reads.
#[derive(Debug, Clone)]
pub struct DispatchSpec {
    /// The effective execution mode. The ECHO test fixture returns the input and
    /// never contacts an endpoint; EXTERNAL uses `endpoint_url`.
    pub execution_mode: ExecutionMode,
    pub timeout_ms: i32,
    pub concurrency: i32,
    /// Additional attempts after the first, from the resolved function spec.
    pub max_retries: i32,
    /// Per-function pending-work cap; the engine applies `max(1, queue_size)`.
    pub queue_size: i32,
    pub endpoint_url: Option<String>,
    /// The function-level offload policy captured from the same authoritative
    /// dispatch snapshot as the rest of this spec.
    #[cfg(feature = "ordinary-offload-preview")]
    pub offload: Option<nanofaas_protocol::OffloadPolicy>,
    /// True for a published deployment owned by the private containerd provider.
    #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
    pub(crate) containerd_deployment: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistryStats {
    pub functions: usize,
    pub bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryError {
    Duplicate,
    CountCapacity,
    ByteCapacity,
    /// The checked process-wide generation allocator reached `u64::MAX`.
    GenerationExhausted,
    NotFound,
    Pending {
        name: String,
        reason: String,
    },
    /// A partial DELETE left provider resources; only a later successful
    /// cleanup may forget the recovery record.
    RemovalPending {
        name: String,
        remaining_resources: Vec<String>,
    },
    /// A managed recovery record cannot be deleted while its provider is
    /// unavailable; the record is the only trace of the provider resources.
    ManagedUnavailable {
        name: String,
        reason: String,
    },
    InvalidUpdate {
        message: String,
    },
}

impl std::fmt::Display for RegistryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Duplicate => write!(formatter, "function already exists"),
            Self::CountCapacity => {
                write!(formatter, "function registry count capacity exceeded")
            }
            Self::ByteCapacity => write!(formatter, "function registry byte capacity exceeded"),
            Self::GenerationExhausted => {
                write!(formatter, "Function generation identifiers exhausted")
            }
            Self::NotFound => write!(formatter, "function not found"),
            Self::Pending { name, reason } => write!(
                formatter,
                "Function '{name}' is unavailable while provider application is pending: {reason}"
            ),
            Self::RemovalPending {
                name,
                remaining_resources,
            } => formatter.write_str(&removal_pending_message(name, remaining_resources)),
            Self::ManagedUnavailable { reason, .. } => formatter.write_str(reason),
            Self::InvalidUpdate { message } => formatter.write_str(message),
        }
    }
}

/// The response and whether PATCH changed the registry or finished a pending
/// provider update. The registry reports its own change before any durable save.
#[derive(Debug)]
pub(crate) struct UpdateResult {
    pub(crate) response: FunctionResponse,
    pub(crate) changed: bool,
}

/// How an invocation lookup resolved a function name.
#[derive(Debug, Clone)]
pub(crate) enum DispatchLookup {
    Available(DispatchSpec, u64),
    Unavailable {
        name: String,
        reason: String,
    },
    RemovalPending {
        name: String,
        remaining_resources: Vec<String>,
    },
    Missing,
}

/// The PATCH wire contract from Java `FunctionUpdateRequest`.
///
/// Only control-plane knobs are mutable; unknown or immutable fields are
/// rejected by deserialization. A null field preserves the current value and
/// `concurrencyControl` replaces the whole block rather than merging fields.
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct FunctionUpdateRequest {
    pub(crate) image: Option<String>,
    pub(crate) env: Option<nanofaas_protocol::FunctionEnv>,
    pub(crate) concurrency: Option<i32>,
    pub(crate) timeout_ms: Option<i32>,
    pub(crate) max_retries: Option<i32>,
    pub(crate) concurrency_control: Option<ConcurrencyControlConfig>,
}

impl FunctionUpdateRequest {
    pub(crate) fn changes_template(&self) -> bool {
        self.image.is_some() || self.env.is_some()
    }

    fn validate_template(&self, current: &FunctionResponse) -> Result<(), RegistryError> {
        let invalid = |message: &str| RegistryError::InvalidUpdate {
            message: message.into(),
        };
        if self.changes_template() && !current.managed_deployment() {
            return Err(invalid(
                "Image and env updates require a managed deployment",
            ));
        }
        if let Some(image) = &self.image
            && (!image
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                || !image
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._:/@-".contains(&c)))
        {
            return Err(invalid("Invalid function image reference"));
        }
        if let Some(env) = &self.env {
            for (key, value) in env {
                if !key
                    .as_bytes()
                    .first()
                    .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
                    || !key.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                    || nanofaas_protocol::RESERVED_ENV.contains(&key.as_str())
                    || value.contains('\0')
                {
                    return Err(invalid("Invalid or reserved function environment entry"));
                }
            }
        }
        Ok(())
    }

    /// Bean Validation constraints from the Java record (`@Min`, `@Max`).
    pub(crate) fn validation_details(&self) -> Vec<String> {
        let mut details = Vec::new();
        if self.concurrency.is_some_and(|value| value < 1) {
            details.push("concurrency: must be greater than or equal to 1".to_string());
        }
        validate_timeout(self.timeout_ms, &mut details);
        if self.max_retries.is_some_and(|value| value < 0) {
            details.push("maxRetries: must be greater than or equal to 0".to_string());
        }
        details
    }

    /// Java `FunctionUpdateRequest.applyTo`: preserve every immutable field,
    /// apply the non-null knobs and replace the concurrency-control block
    /// wholesale while retaining the other scaling fields.
    pub(crate) fn apply_to(&self, current: &FunctionSpec) -> FunctionSpec {
        let mut updated = current.clone();
        if self.image.is_some() {
            updated.image.clone_from(&self.image);
        }
        if self.env.is_some() {
            updated.env.clone_from(&self.env);
        }
        if let Some(timeout_ms) = self.timeout_ms {
            updated.timeout_ms = Some(timeout_ms);
        }
        if let Some(concurrency) = self.concurrency {
            updated.concurrency = Some(concurrency);
        }
        if let Some(max_retries) = self.max_retries {
            updated.max_retries = Some(max_retries);
        }
        if let Some(control) = &self.concurrency_control {
            updated.scaling_config = Some(match current.scaling_config.clone() {
                Some(mut scaling) => {
                    scaling.concurrency_control = Some(control.clone());
                    scaling
                }
                None => ScalingConfig {
                    strategy: None,
                    min_replicas: None,
                    max_replicas: None,
                    metrics: None,
                    concurrency_control: Some(control.clone()),
                },
            });
        }
        updated
    }
}

#[derive(Debug, Clone, Default)]
pub struct Registry {
    /// Entries are shared between a published registry and a cloned candidate;
    /// a mutation copies only the record it publishes.
    functions: BTreeMap<String, Arc<RegisteredFunction>>,
    bytes: usize,
}

impl Registry {
    #[cfg(all(
        feature = "autoscaler",
        any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    ))]
    pub(crate) fn autoscale_targets(&self) -> Vec<AutoscaleTarget> {
        self.functions
            .values()
            .filter(|record| {
                record.is_available()
                    && record.response.effective_execution_mode == ExecutionMode::Deployment
            })
            .filter_map(|record| AutoscaleTarget::read(record))
            .collect()
    }
    #[cfg(feature = "autoscaler")]
    pub(crate) fn scaling_targets(&self) -> Vec<(String, Vec<nanofaas_protocol::ScalingMetric>)> {
        let mut targets: Vec<_> = self
            .functions
            .iter()
            .filter_map(|(name, record)| {
                let scaling = record.entry.spec.scaling_config.as_ref()?;
                Some((name.clone(), scaling.metrics.clone()?))
            })
            .collect();
        targets.sort_by(|left, right| left.0.cmp(&right.0));
        targets
    }

    pub fn new() -> Self {
        Self::default()
    }

    /// Builds the initial in-memory registry from a validated durable catalog.
    ///
    /// Capacity is enforced with the same `max_functions` / `max_registry_bytes`
    /// policies used for mutations, and unavailable recovery records count
    /// toward both budgets. A managed record is never converted to EXTERNAL.
    pub(crate) fn restore(
        entries: Vec<CatalogEntry>,
        max_functions: usize,
        max_registry_bytes: usize,
    ) -> Result<Self, RegistryError> {
        if entries.len() > max_functions {
            return Err(RegistryError::CountCapacity);
        }
        let mut registry = Self::default();
        for entry in entries {
            let name = entry
                .spec
                .name
                .clone()
                .filter(|name| !java_is_blank(name))
                .ok_or(RegistryError::NotFound)?;
            let response = response_for(&entry);
            let entry_bytes = retained_entry_bytes(&entry, &response);
            let total_bytes = registry
                .bytes
                .checked_add(entry_bytes)
                .ok_or(RegistryError::ByteCapacity)?;
            if total_bytes > max_registry_bytes {
                return Err(RegistryError::ByteCapacity);
            }
            let generation =
                crate::generation::allocate().ok_or(RegistryError::GenerationExhausted)?;
            registry.functions.insert(
                name,
                Arc::new(RegisteredFunction {
                    unavailable: availability(&entry),
                    entry,
                    response,
                    bytes: entry_bytes,
                    generation,
                    #[cfg(any(
                        test,
                        feature = "k8s-deployment-provider",
                        feature = "container-deployment-provider"
                    ))]
                    pending_update: false,
                    #[cfg(any(
                        test,
                        feature = "k8s-deployment-provider",
                        feature = "container-deployment-provider",
                        feature = "containerd-backend"
                    ))]
                    pending_scale: None,
                }),
            );
            registry.bytes = total_bytes;
        }
        Ok(registry)
    }

    /// Marks an existing recovery record as pending removal. The record stays
    /// in the registry and catalog; only a later successful owned cleanup may
    /// remove it. Diagnostics are bounded, while the durable entry itself is
    /// untouched. Marker bytes are accounted separately and never cause the
    /// recovery record to be dropped for budget pressure.
    #[cfg(any(test, feature = "containerd-backend"))]
    pub(crate) fn mark_removal_pending(
        &mut self,
        name: &str,
        resources: impl IntoIterator<Item = String>,
    ) -> bool {
        let Some(function) = self.functions.get_mut(name) else {
            return false;
        };
        let previous_bytes = function
            .unavailable
            .as_ref()
            .map_or(0, Unavailable::removal_pending_bytes);
        let marker = Unavailable::removal_pending(resources);
        let marker_bytes = marker.removal_pending_bytes();
        let function = Arc::make_mut(function);
        function.bytes = function
            .bytes
            .saturating_sub(previous_bytes)
            .saturating_add(marker_bytes);
        self.bytes = self
            .bytes
            .saturating_sub(previous_bytes)
            .saturating_add(marker_bytes);
        function.unavailable = Some(marker);
        true
    }

    /// Registers a resolved unmanaged function and publishes a new
    /// generation. DEPLOYMENT is refused before this boundary.
    pub(crate) fn register(
        &mut self,
        spec: ResolvedFunctionSpec,
        max_functions: usize,
        max_registry_bytes: usize,
    ) -> Result<FunctionResponse, RegistryError> {
        self.register_entry(
            CatalogEntry::new(spec.to_function_spec(), None),
            max_functions,
            max_registry_bytes,
        )
    }

    /// Preflight duplicate/pending/count checks before provider I/O.
    pub(crate) fn validate_register(
        &self,
        name: &str,
        max_functions: usize,
    ) -> Result<(), RegistryError> {
        if let Some(unavailable) = self
            .functions
            .get(name)
            .and_then(|function| function.unavailable.as_ref())
        {
            return Err(match unavailable {
                Unavailable::Application { reason, .. } => RegistryError::Pending {
                    name: name.to_string(),
                    reason: reason.clone(),
                },
                Unavailable::RemovalPending {
                    remaining_resources,
                } => RegistryError::RemovalPending {
                    name: name.to_string(),
                    remaining_resources: remaining_resources.clone(),
                },
            });
        }
        if self.functions.contains_key(name) {
            return Err(RegistryError::Duplicate);
        }
        if self.functions.len() >= max_functions {
            return Err(RegistryError::CountCapacity);
        }
        Ok(())
    }

    /// Inserts a provider-translated managed entry after preflight validation.
    pub(crate) fn register_entry(
        &mut self,
        entry: CatalogEntry,
        max_functions: usize,
        max_registry_bytes: usize,
    ) -> Result<FunctionResponse, RegistryError> {
        let name = entry
            .spec
            .name
            .clone()
            .filter(|name| !java_is_blank(name))
            .ok_or(RegistryError::NotFound)?;
        self.validate_register(&name, max_functions)?;
        let response = response_for(&entry);
        let entry_bytes = retained_entry_bytes(&entry, &response);
        let total_bytes = self
            .bytes
            .checked_add(entry_bytes)
            .ok_or(RegistryError::ByteCapacity)?;
        if total_bytes > max_registry_bytes {
            return Err(RegistryError::ByteCapacity);
        }
        let generation = crate::generation::allocate().ok_or(RegistryError::GenerationExhausted)?;
        self.functions.insert(
            name,
            Arc::new(RegisteredFunction {
                entry,
                response: response.clone(),
                bytes: entry_bytes,
                generation,
                unavailable: None,
                #[cfg(any(
                    test,
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                ))]
                pending_update: false,
                #[cfg(any(
                    test,
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider",
                    feature = "containerd-backend"
                ))]
                pending_scale: None,
            }),
        );
        self.bytes = total_bytes;
        Ok(response)
    }

    /// Replaces a reserved candidate entry with authoritative provider metadata
    /// while preserving its preallocated generation and visible identity.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn replace_entry(
        &mut self,
        name: &str,
        entry: CatalogEntry,
        max_registry_bytes: usize,
    ) -> Result<FunctionResponse, RegistryError> {
        let existing = self
            .functions
            .get_mut(name)
            .ok_or(RegistryError::NotFound)?;
        let response = response_for(&entry);
        let entry_bytes = retained_entry_bytes(&entry, &response);
        let total_bytes = self
            .bytes
            .checked_sub(existing.bytes)
            .and_then(|bytes| bytes.checked_add(entry_bytes))
            .ok_or(RegistryError::ByteCapacity)?;
        if total_bytes > max_registry_bytes {
            return Err(RegistryError::ByteCapacity);
        }
        let generation = existing.generation;
        *existing = Arc::new(RegisteredFunction {
            entry,
            response: response.clone(),
            bytes: entry_bytes,
            generation,
            unavailable: None,
            #[cfg(any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            pending_update: false,
            pending_scale: None,
        });
        self.bytes = total_bytes;
        Ok(response)
    }

    /// Retains a recovery record after a partial register rollback. This is a
    /// recovery handle, not a dispatchable function; it must not be dropped for
    /// byte pressure.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    pub(crate) fn insert_unavailable_recovery(
        &mut self,
        entry: CatalogEntry,
        marker: Unavailable,
    ) -> Result<FunctionResponse, RegistryError> {
        let name = entry
            .spec
            .name
            .clone()
            .filter(|name| !java_is_blank(name))
            .ok_or(RegistryError::NotFound)?;
        if self.functions.contains_key(&name) {
            return Err(RegistryError::Duplicate);
        }
        let response = response_for(&entry);
        let marker_bytes = marker.removal_pending_bytes();
        let entry_bytes = retained_entry_bytes(&entry, &response).saturating_add(marker_bytes);
        let generation = crate::generation::allocate().ok_or(RegistryError::GenerationExhausted)?;
        self.functions.insert(
            name,
            Arc::new(RegisteredFunction {
                entry,
                response: response.clone(),
                bytes: entry_bytes,
                generation,
                unavailable: Some(marker),
                #[cfg(any(
                    test,
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider"
                ))]
                pending_update: false,
                #[cfg(any(
                    test,
                    feature = "k8s-deployment-provider",
                    feature = "container-deployment-provider",
                    feature = "containerd-backend"
                ))]
                pending_scale: None,
            }),
        );
        self.bytes = self.bytes.saturating_add(entry_bytes);
        Ok(response)
    }

    /// Hides and removes a record for an owned DELETE transaction. The caller
    /// retains the returned recovery entry and must restore or persist it.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn detach(&mut self, name: &str) -> Option<RegisteredFunction> {
        let function = self.functions.remove(name)?;
        self.bytes = self.bytes.saturating_sub(function.bytes);
        Some(Arc::unwrap_or_clone(function))
    }

    /// Restores a detached record with a fresh generation. Reusing the retired
    /// generation could alias draining capacity state and let an old permit
    /// debit the restored record.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    pub(crate) fn restore_detached(
        &mut self,
        mut function: RegisteredFunction,
        unavailable: Option<Unavailable>,
    ) -> Result<u64, RegistryError> {
        let name = function.response.name.clone();
        let generation = crate::generation::allocate().ok_or(RegistryError::GenerationExhausted)?;
        let marker_bytes = unavailable
            .as_ref()
            .map_or(0, Unavailable::removal_pending_bytes);
        function.response = response_for(&function.entry);
        function.bytes =
            retained_entry_bytes(&function.entry, &function.response).saturating_add(marker_bytes);
        function.generation = generation;
        function.unavailable = unavailable;
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        {
            function.pending_update = false;
        }
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        ))]
        {
            function.pending_scale = None;
        }
        self.bytes = self.bytes.saturating_add(function.bytes);
        self.functions.insert(name, Arc::new(function));
        Ok(generation)
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn replica_target(&self, name: &str) -> Result<&RegisteredFunction, RegistryError> {
        let record = self.functions.get(name).ok_or(RegistryError::NotFound)?;
        match &record.unavailable {
            Some(Unavailable::Application { reason, .. }) => {
                return Err(RegistryError::Pending {
                    name: name.into(),
                    reason: reason.clone(),
                });
            }
            Some(Unavailable::RemovalPending {
                remaining_resources,
            }) => {
                return Err(RegistryError::RemovalPending {
                    name: name.into(),
                    remaining_resources: remaining_resources.clone(),
                });
            }
            None => {}
        }
        if record.response.effective_execution_mode != ExecutionMode::Deployment {
            return Err(RegistryError::InvalidUpdate {
                message: format!("Function '{name}' is not in DEPLOYMENT mode"),
            });
        }
        Ok(record)
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn stage_limits(
        &mut self,
        name: &str,
        cpu: Option<serde_json::Number>,
        memory_mib: Option<i32>,
    ) {
        let record = self
            .functions
            .get_mut(name)
            .expect("validated managed target");
        let metadata = &mut Arc::make_mut(record).entry.deployment_metadata;
        metadata.desired_cpu = cpu;
        metadata.desired_memory_mib = memory_mib;
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn stage_scale(&mut self, name: &str, replicas: i32, source: ScaleSource) {
        let record = self
            .functions
            .get_mut(name)
            .expect("validated managed target");
        let record = Arc::make_mut(record);
        record.entry.deployment_metadata.desired_replicas = Some(replicas);
        record.pending_scale = Some(source);
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn complete_scale(&mut self, name: &str) {
        let record = self
            .functions
            .get_mut(name)
            .expect("serialized managed target");
        if record.pending_scale.is_none() {
            return;
        }
        let record = Arc::make_mut(record);
        #[cfg(all(
            feature = "autoscaler",
            any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            )
        ))]
        if let Some(ScaleSource::WakeUp(WakeUpTransition::Scaling(id))) = record.pending_scale {
            record.pending_scale = Some(ScaleSource::WakeUp(WakeUpTransition::AwaitingReady(id)));
            return;
        }
        record.pending_scale = None;
    }

    /// Registration and reconciliation can finish before the first replicas
    /// are ready. The registration ID identifies this first observation.
    #[cfg(any(feature = "k8s-deployment-provider", all(test, feature = "autoscaler")))]
    pub(crate) fn await_initial_readiness(&mut self, name: &str) {
        if let Some(record) = self.functions.get_mut(name)
            && record.is_available()
            && record.response.effective_execution_mode == ExecutionMode::Deployment
            && record.pending_scale.is_none()
            && record
                .entry
                .deployment_metadata
                .desired_replicas
                .is_some_and(|desired| desired > 0)
        {
            let generation = record.generation;
            let record = Arc::make_mut(record);
            record.pending_scale = Some(ScaleSource::WakeUp(WakeUpTransition::AwaitingReady(
                generation,
            )));
        }
    }

    #[cfg(any(
        feature = "k8s-deployment-provider",
        all(
            feature = "autoscaler",
            any(test, feature = "container-deployment-provider")
        )
    ))]
    pub(crate) fn confirm_wake_up(
        &mut self,
        target: &crate::execution_runtime_api::FunctionGeneration,
        wake: WakeUpTransition,
    ) {
        if let Some(record) = self.functions.get_mut(&target.function)
            && record.is_available()
            && !record.pending_update
            && record.generation == target.id
            && wake.awaiting_ready()
            && record.pending_scale == Some(ScaleSource::WakeUp(wake))
        {
            let record = Arc::make_mut(record);
            record.pending_scale = None;
        }
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider"
    ))]
    pub(crate) fn set_pending_update(&mut self, name: &str, pending: bool) -> bool {
        let Some(function) = self.functions.get_mut(name) else {
            return false;
        };
        if function.pending_update != pending {
            Arc::make_mut(function).pending_update = pending;
        }
        true
    }

    pub(crate) fn pending_update(&self, name: &str) -> Option<bool> {
        let function = self.functions.get(name)?;
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        ))]
        if function.pending_update {
            return Some(true);
        }
        let metadata = &function.entry.deployment_metadata;
        Some(
            metadata.deployment_backend.as_deref() == Some(CONTAINERD_BACKEND_ID)
                && metadata
                    .deployment_objects
                    .contains_key(CONTAINERD_TEMPLATE_UPDATE),
        )
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn recovery_names_for(&self, backend: &str) -> Vec<String> {
        self.functions
            .iter()
            .filter(|(_, function)| {
                function.response.effective_execution_mode == ExecutionMode::Deployment
                    && function.response.deployment_backend.as_deref() == Some(backend)
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn pending_restore_entry(
        &self,
        name: &str,
        generation: u64,
    ) -> Option<CatalogEntry> {
        let record = self.functions.get(name)?;
        (record.generation == generation
            && matches!(
                record.unavailable,
                Some(Unavailable::Application { managed: true, .. })
            ))
        .then(|| record.entry.clone())
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn mark_restore_failed(&mut self, name: &str, reason: String) {
        if let Some(record) = self.functions.get_mut(name) {
            let record = Arc::make_mut(record);
            record.unavailable = Some(Unavailable::application(reason, true));
        }
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn deployment_backend(&self, name: &str) -> Option<&str> {
        self.functions
            .get(name)?
            .entry
            .deployment_metadata
            .deployment_backend
            .as_deref()
    }

    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn recovery_entry(&self, name: &str) -> Option<CatalogEntry> {
        self.functions
            .get(name)
            .map(|function| function.entry.clone())
    }

    /// Applies a PATCH to an available function, preserving its incarnation.
    pub(crate) fn update(
        &mut self,
        name: &str,
        request: &FunctionUpdateRequest,
        defaults: FunctionDefaults,
        max_lifetime: Duration,
        max_registry_bytes: usize,
    ) -> Result<UpdateResult, RegistryError> {
        let existing = self
            .functions
            .get_mut(name)
            .ok_or(RegistryError::NotFound)?;
        if let Some(unavailable) = &existing.unavailable {
            return Err(match unavailable {
                Unavailable::Application { reason, .. } => RegistryError::Pending {
                    name: name.to_string(),
                    reason: reason.clone(),
                },
                Unavailable::RemovalPending {
                    remaining_resources,
                } => RegistryError::RemovalPending {
                    name: name.to_string(),
                    remaining_resources: remaining_resources.clone(),
                },
            });
        }
        request.validate_template(&existing.response)?;
        let patched = request.apply_to(&existing.entry.spec);
        let resolved = resolve(patched, defaults, max_lifetime).map_err(|error| {
            RegistryError::InvalidUpdate {
                message: error.message,
            }
        })?;
        let mut entry = CatalogEntry {
            spec: resolved.to_function_spec(),
            deployment_metadata: existing.entry.deployment_metadata.clone(),
        };
        let metadata = &mut entry.deployment_metadata;
        if metadata.deployment_backend.as_deref() == Some(CONTAINERD_BACKEND_ID)
            && metadata.desired_replicas != Some(0)
            && (entry.spec.image != existing.entry.spec.image
                || entry.spec.env != existing.entry.spec.env
                || entry.spec.timeout_ms != existing.entry.spec.timeout_ms)
        {
            // Save the restart fence in the same commit as the desired template.
            metadata
                .deployment_objects
                .insert(CONTAINERD_TEMPLATE_UPDATE.into(), "drain".into());
        }
        if entry == existing.entry {
            return Ok(UpdateResult {
                response: existing.response.clone(),
                changed: false,
            });
        }
        let response = response_for(&entry);
        let entry_bytes = retained_entry_bytes(&entry, &response);
        let total_bytes = self
            .bytes
            .checked_sub(existing.bytes)
            .and_then(|bytes| bytes.checked_add(entry_bytes))
            .ok_or(RegistryError::ByteCapacity)?;
        if total_bytes > max_registry_bytes {
            return Err(RegistryError::ByteCapacity);
        }
        let generation = existing.generation;
        #[cfg(any(
            test,
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider",
            feature = "containerd-backend"
        ))]
        let pending_scale = existing.pending_scale;
        *existing = Arc::new(RegisteredFunction {
            entry,
            response: response.clone(),
            bytes: entry_bytes,
            generation,
            unavailable: None,
            #[cfg(any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider"
            ))]
            pending_update: false,
            #[cfg(any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider",
                feature = "containerd-backend"
            ))]
            pending_scale,
        });
        self.bytes = total_bytes;
        Ok(UpdateResult {
            response,
            changed: true,
        })
    }

    /// Removes an available function or a non-managed unavailable record.
    ///
    /// A managed unavailable record is retained: its provider may still own
    /// resources that only the durable record can identify.
    pub(crate) fn remove(&mut self, name: &str) -> Result<Option<FunctionResponse>, RegistryError> {
        let Some(existing) = self.functions.get(name) else {
            return Ok(None);
        };
        if let Some(unavailable) = &existing.unavailable {
            match unavailable {
                Unavailable::RemovalPending {
                    remaining_resources,
                } => {
                    return Err(RegistryError::RemovalPending {
                        name: name.to_string(),
                        remaining_resources: remaining_resources.clone(),
                    });
                }
                Unavailable::Application {
                    reason,
                    managed: true,
                } => {
                    return Err(RegistryError::ManagedUnavailable {
                        name: name.to_string(),
                        reason: reason.clone(),
                    });
                }
                Unavailable::Application { managed: false, .. } => {}
            }
        }
        Ok(self.functions.remove(name).map(|removed| {
            self.bytes = self.bytes.saturating_sub(removed.bytes);
            match Arc::try_unwrap(removed) {
                Ok(function) => function.response,
                Err(removed) => removed.response.clone(),
            }
        }))
    }

    pub(crate) fn get(&self, name: &str) -> Option<FunctionResponse> {
        self.functions
            .get(name)
            .filter(|function| function.is_available())
            .map(|function| function.response.clone())
    }

    pub(crate) fn dispatch_lookup(&self, name: &str) -> DispatchLookup {
        match self.functions.get(name) {
            None => DispatchLookup::Missing,
            Some(function) => match &function.unavailable {
                Some(Unavailable::Application { reason, .. }) => DispatchLookup::Unavailable {
                    name: name.to_string(),
                    reason: reason.clone(),
                },
                Some(Unavailable::RemovalPending {
                    remaining_resources,
                }) => DispatchLookup::RemovalPending {
                    name: name.to_string(),
                    remaining_resources: remaining_resources.clone(),
                },
                None => DispatchLookup::Available(
                    DispatchSpec {
                        execution_mode: function.response.effective_execution_mode,
                        timeout_ms: function.response.timeout_ms,
                        concurrency: function.response.concurrency,
                        max_retries: function.response.max_retries,
                        queue_size: function.response.queue_size,
                        endpoint_url: function.response.endpoint_url.clone(),
                        #[cfg(feature = "ordinary-offload-preview")]
                        offload: function.response.offload.clone(),
                        #[cfg(all(feature = "containerd-backend", target_os = "linux"))]
                        containerd_deployment: function.response.deployment_backend.as_deref()
                            == Some(CONTAINERD_BACKEND_ID),
                    },
                    function.generation,
                ),
            },
        }
    }

    /// The active registration generation for `name`, if registered. A hidden
    /// recovery record still has an incarnation; it simply admits no work.
    pub(crate) fn generation(&self, name: &str) -> Option<u64> {
        self.functions.get(name).map(|function| function.generation)
    }

    /// Replaces the internal identity of an existing record after a committed
    /// lifecycle install adopts a live standalone capacity identity. The id is
    /// not serialized, so this never requires another durable save.
    pub(crate) fn set_generation(&mut self, name: &str, generation: u64) {
        if let Some(function) = self.functions.get_mut(name)
            && function.generation != generation
        {
            Arc::make_mut(function).generation = generation;
        }
    }

    pub(crate) fn list(&self) -> Vec<FunctionResponse> {
        self.functions
            .values()
            .filter(|function| function.is_available())
            .map(|function| function.response.clone())
            .collect()
    }

    #[cfg(any(test, feature = "p2p-membership-preview"))]
    pub(crate) fn node_catalog_projection<T>(
        &self,
        limit: usize,
        mut project: impl FnMut(&FunctionResponse) -> T,
    ) -> Option<Vec<T>> {
        let available = || {
            self.functions
                .values()
                .filter(|function| function.is_available())
        };
        if available().take(limit.saturating_add(1)).count() > limit {
            return None;
        }
        Some(
            available()
                .map(|function| project(&function.response))
                .collect(),
        )
    }

    /// One coherent list of the identities currently visible to callers.
    #[cfg(any(test, feature = "forecasting"))]
    pub(crate) fn forecast_generations(
        &self,
    ) -> Vec<crate::execution_runtime_api::FunctionGeneration> {
        self.functions
            .values()
            .filter(|function| function.is_available())
            .map(
                |function| crate::execution_runtime_api::FunctionGeneration {
                    function: function.response.name.clone(),
                    id: function.generation,
                },
            )
            .collect()
    }

    /// Compact governor snapshot in the registry's existing catalog order.
    /// Unavailable recovery records are excluded: they have no capacity and
    /// must not receive an invented replica reading.
    #[cfg(feature = "concurrency-control")]
    pub(crate) fn control_snapshot(&self) -> Vec<ControlSnapshot> {
        self.functions
            .values()
            .filter(|function| function.is_available())
            .map(|function| ControlSnapshot {
                generation: function.generation,
                name: function.response.name.clone(),
                managed: function.response.effective_execution_mode == ExecutionMode::Deployment,
                concurrency: function.response.concurrency,
                queue_size: function.response.queue_size,
                control: function
                    .entry
                    .spec
                    .scaling_config
                    .as_ref()
                    .and_then(|scaling| scaling.concurrency_control.clone()),
            })
            .collect()
    }

    pub(crate) fn stats(&self) -> RegistryStats {
        RegistryStats {
            functions: self.functions.len(),
            bytes: self.bytes,
        }
    }

    /// The durable recovery records in the Java sorted-by-name order used by
    /// the catalog writer. Unavailable records are included.
    pub(crate) fn catalog_entries(&self) -> Vec<CatalogEntry> {
        let mut entries: Vec<CatalogEntry> = self
            .functions
            .values()
            .map(|function| function.entry.clone())
            .collect();
        entries.sort_by(|left, right| left.spec.name.cmp(&right.spec.name));
        entries
    }
}

/// Derives the public Java `FunctionResponse` from a recovery record.
///
/// Rust's response type has concrete numeric and mode fields, while the Java
/// response can omit nulls. A persisted Java catalog written by the service is
/// always resolved, so these defaults only materialize a degenerate hand-made
/// record. They are never written back: saves serialize `CatalogEntry` itself.
pub(crate) fn response_for(entry: &CatalogEntry) -> FunctionResponse {
    let spec = &entry.spec;
    let metadata = &entry.deployment_metadata;
    let fallback_mode = metadata
        .effective_execution_mode
        .or(spec.execution_mode)
        .unwrap_or(ExecutionMode::External);
    FunctionResponse {
        name: spec.name.clone().unwrap_or_default(),
        image: spec.image.clone().unwrap_or_default(),
        command: spec.command.clone().unwrap_or_default(),
        env: spec.env.clone().unwrap_or_default(),
        resources: spec.resources.clone(),
        timeout_ms: spec.timeout_ms.unwrap_or(DEFAULT_FUNCTION_TIMEOUT_MS),
        concurrency: spec.concurrency.unwrap_or(DEFAULT_FUNCTION_CONCURRENCY),
        queue_size: spec.queue_size.unwrap_or(DEFAULT_FUNCTION_QUEUE_SIZE),
        max_retries: spec.max_retries.unwrap_or(DEFAULT_FUNCTION_MAX_RETRIES),
        endpoint_url: metadata
            .effective_endpoint_url
            .clone()
            .or_else(|| spec.endpoint_url.clone()),
        requested_execution_mode: metadata
            .requested_execution_mode
            .or(spec.execution_mode)
            .unwrap_or(fallback_mode),
        effective_execution_mode: metadata
            .effective_execution_mode
            .or(spec.execution_mode)
            .unwrap_or(fallback_mode),
        deployment_backend: metadata.deployment_backend.clone(),
        degradation_reason: metadata.degradation_reason.clone(),
        runtime_mode: spec.runtime_mode,
        runtime_command: spec.runtime_command.clone(),
        scaling_config: spec.scaling_config.clone(),
        image_pull_secrets: spec.image_pull_secrets.clone(),
        offload: spec.offload.clone(),
        deployment_objects: metadata
            .deployment_objects
            .iter()
            .filter(|(key, _)| !private_deployment_object(entry, key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    }
}

/// Decides whether a restored record is publicly available in this build.
///
/// Restored EXTERNAL functions are available immediately. Managed functions
/// need their original provider. Never infer a mode for an incomplete record.
fn availability(entry: &CatalogEntry) -> Option<Unavailable> {
    let name = entry.spec.name.as_deref().unwrap_or_default();
    let effective = entry
        .deployment_metadata
        .effective_execution_mode
        .or(entry.spec.execution_mode);
    match effective {
        Some(ExecutionMode::External) => None,
        #[cfg(feature = "test-echo")]
        Some(ExecutionMode::Echo) => None,
        Some(ExecutionMode::Deployment) => {
            let backend = entry
                .deployment_metadata
                .deployment_backend
                .as_deref()
                .filter(|backend| !java_is_blank(backend));
            let managed = backend.is_some();
            let reason = match backend {
                Some(backend) => {
                    format!("No managed deployment provider with id '{backend}' found")
                }
                None => {
                    format!("No managed deployment provider available for function '{name}'")
                }
            };
            Some(Unavailable::application(bounded_reason(&reason), managed))
        }
        None => Some(Unavailable::application(
            bounded_reason("the catalog record has no execution mode"),
            false,
        )),
    }
}

/// Java `FunctionApplicationState.boundedText`: blank reasons become a fixed
/// diagnostic, and every reported reason is truncated to 512 characters. The
/// complete recovery identifiers remain in the durable record.
fn bounded_reason(reason: &str) -> String {
    let text = if java_is_blank(reason) {
        "provider state could not be verified"
    } else {
        reason
    };
    text.chars().take(512).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DeploymentMetadata;
    use serde_json::json;

    #[cfg(not(feature = "containerd-backend"))]
    #[test]
    fn catalog_hides_containerd_attempt_record_without_provider() {
        use crate::catalog::{Catalog, CatalogLimits};

        let path = std::env::temp_dir().join(format!(
            "nanofaas-containerd-catalog-redaction-{}.json",
            std::process::id()
        ));
        // A degraded deployment is externally routable even without its original provider.
        std::fs::write(
            &path,
            br#"{
                "schemaVersion": 1,
                "functions": [{
                    "spec": {"name": "echo", "image": "unused", "executionMode": "DEPLOYMENT"},
                    "deploymentMetadata": {
                        "requestedExecutionMode": "DEPLOYMENT",
                        "effectiveExecutionMode": "EXTERNAL",
                        "deploymentBackend": "containerd",
                        "effectiveEndpointUrl": "http://external.invalid/invoke",
                        "deploymentObjects": {
                            "containerdAttemptRecord": "private ownership record",
                            "containerdTemplateUpdate": "drain",
                            "container": "echo"
                        }
                    }
                }]
            }"#,
        )
        .unwrap();
        let limits = CatalogLimits {
            max_functions: 1,
            max_bytes: 1 << 20,
        };
        let loaded = Catalog::new(&path).load(limits);
        std::fs::remove_file(path).unwrap();
        let registry =
            Registry::restore(loaded.unwrap(), limits.max_functions, limits.max_bytes).unwrap();
        assert_eq!(
            registry.catalog_entries()[0]
                .deployment_metadata
                .deployment_objects["containerdAttemptRecord"],
            "private ownership record"
        );
        let response = serde_json::to_value(registry.get("echo").unwrap()).unwrap();
        assert_eq!(response["deploymentBackend"], "containerd");
        assert_eq!(response["deploymentObjects"], json!({"container": "echo"}));
    }

    #[test]
    fn catalog_reload_and_reregistration_discard_pending_application_markers() {
        use crate::catalog::{Catalog, CatalogLimits};

        const LIMIT: usize = 1 << 20;
        let spec = serde_json::from_value(json!({
            "name":"echo", "image":"unused", "executionMode":"DEPLOYMENT",
            "timeoutMs":50_000,
        }))
        .unwrap();
        let mode = Some(ExecutionMode::Deployment);
        let mut metadata = DeploymentMetadata::non_managed(mode, None);
        metadata.deployment_backend = Some("k8s".into());
        metadata.desired_replicas = Some(1);
        let original = CatalogEntry::new(spec, Some(metadata));
        let mut registry = Registry::new();
        registry.register_entry(original.clone(), 1, LIMIT).unwrap();
        let generation = registry.generation("echo").unwrap();
        registry.set_pending_update("echo", true);
        registry.stage_scale("echo", 3, ScaleSource::Explicit);
        assert!(registry.functions["echo"].pending_update);
        assert_eq!(
            registry.functions["echo"].pending_scale,
            Some(ScaleSource::Explicit)
        );

        let path = std::env::temp_dir().join(format!(
            "nanofaas-volatile-application-markers-{}.json",
            std::process::id(),
        ));
        let catalog = Catalog::new(&path);
        let limits = CatalogLimits {
            max_functions: 1,
            max_bytes: LIMIT,
        };
        catalog.save(&registry.catalog_entries(), limits).unwrap();
        let reloaded = Registry::restore(catalog.load(limits).unwrap(), 1, LIMIT).unwrap();
        std::fs::remove_file(path).unwrap();
        let record = &reloaded.functions["echo"];
        assert_eq!(record.entry.spec.timeout_ms, Some(50_000));
        assert_eq!(record.entry.deployment_metadata.desired_replicas, Some(3));
        assert!(!record.pending_update);
        assert_eq!(record.pending_scale, None);
        assert_ne!(record.generation, generation);

        registry.remove("echo").unwrap().unwrap();
        registry.register_entry(original, 1, LIMIT).unwrap();
        let replacement = registry.replica_target("echo").unwrap();
        assert_eq!(
            replacement.entry.deployment_metadata.desired_replicas,
            Some(1)
        );
        assert!(!replacement.pending_update);
        assert_eq!(replacement.pending_scale, None);
        assert_ne!(replacement.generation, generation);
    }

    #[test]
    fn containerd_template_is_pending_across_catalog_reload() {
        let spec = serde_json::from_value(json!({
            "name":"echo", "image":"old", "timeoutMs":1000, "executionMode":"DEPLOYMENT"
        }))
        .unwrap();
        let mut metadata = DeploymentMetadata::non_managed(
            Some(ExecutionMode::Deployment),
            Some("http://managed.invalid/invoke".into()),
        );
        metadata.deployment_backend = Some("containerd".into());
        metadata.desired_replicas = Some(2);
        let mut registry = Registry::new();
        registry
            .register_entry(CatalogEntry::new(spec, Some(metadata)), 1, 1 << 20)
            .unwrap();
        let patch = serde_json::from_value(json!({"env":{"NEW":"yes"}})).unwrap();
        let update = registry
            .update(
                "echo",
                &patch,
                FunctionDefaults::default(),
                Duration::from_secs(60),
                1 << 20,
            )
            .unwrap();
        assert!(update.response.deployment_objects.is_empty());
        let restored = Registry::restore(registry.catalog_entries(), 1, 1 << 20).unwrap();
        assert_eq!(restored.pending_update("echo"), Some(true));
        let owned = &restored.functions["echo"].entry.deployment_metadata;
        assert_eq!(owned.desired_replicas, Some(2));
        assert_eq!(
            owned
                .deployment_objects
                .get("containerdTemplateUpdate")
                .map(String::as_str),
            Some("drain")
        );
        assert!(
            restored.get("echo").is_none(),
            "must reconcile before serving"
        );
    }

    #[test]
    fn managed_patch_replaces_the_template_atomically() {
        let spec = serde_json::from_value(json!({
            "name":"echo", "image":"old", "timeoutMs":1000, "executionMode":"DEPLOYMENT",
            "env":{"DROP":"old"}
        }))
        .unwrap();
        let mut metadata = DeploymentMetadata::non_managed(
            Some(ExecutionMode::Deployment),
            Some("http://managed.invalid/invoke".into()),
        );
        metadata.deployment_backend = Some("k8s".into());
        let mut registry = Registry::new();
        registry
            .register_entry(CatalogEntry::new(spec, Some(metadata)), 1, 1 << 20)
            .unwrap();
        let mut patch = |body| {
            registry.update(
                "echo",
                &serde_json::from_value(body).unwrap(),
                FunctionDefaults::default(),
                Duration::from_secs(60),
                1 << 20,
            )
        };
        for invalid in [
            json!({"image":"bad image"}),
            json!({"env":{"TIMEOUT_MS":"1"}}),
            json!({"env":{"BAD-KEY":"x"}}),
            json!({"env":{"OK":"a\0b"}}),
        ] {
            assert!(matches!(
                patch(invalid),
                Err(RegistryError::InvalidUpdate { .. })
            ));
        }
        let updated = patch(json!({"image":"repo/app:v2","env":{"KEEP":"v"}})).unwrap();
        assert_eq!(updated.response.image, "repo/app:v2");
        assert_eq!(updated.response.env.len(), 1);
        assert_eq!(updated.response.env["KEEP"], "v");
        assert!(!patch(json!({"image":null,"env":null})).unwrap().changed);
        assert!(patch(json!({"env":{}})).unwrap().response.env.is_empty());
    }

    #[test]
    fn managed_metadata_is_consistent_across_register_get_and_list() {
        let spec = serde_json::from_value(json!({
            "name":"echo", "image":"unused", "executionMode":"DEPLOYMENT",
            "endpointUrl":"http://spec.invalid/invoke"
        }))
        .unwrap();
        let mut metadata = DeploymentMetadata::non_managed(
            Some(ExecutionMode::Deployment),
            Some("http://managed.invalid/invoke".into()),
        );
        metadata.deployment_backend = Some("k8s".into());
        metadata.deployment_objects = BTreeMap::from([
            ("deployment".into(), "fn-echo".into()),
            ("namespace".into(), "nanofaas-test".into()),
        ]);
        let mut registry = Registry::new();
        let registered = registry
            .register_entry(CatalogEntry::new(spec, Some(metadata)), 1, 1 << 20)
            .unwrap();
        let response = serde_json::to_value(registered).unwrap();
        assert_eq!(response["requestedExecutionMode"], "DEPLOYMENT");
        assert_eq!(response["effectiveExecutionMode"], "DEPLOYMENT");
        assert_eq!(response["deploymentBackend"], "k8s");
        assert_eq!(response["endpointUrl"], "http://managed.invalid/invoke");
        assert_eq!(
            response["deploymentObjects"],
            json!({"deployment":"fn-echo","namespace":"nanofaas-test"})
        );
        assert!(response.get("degradationReason").is_none());
        assert_eq!(
            serde_json::to_value(registry.get("echo").unwrap()).unwrap(),
            response
        );
        assert_eq!(
            serde_json::to_value(registry.list()).unwrap(),
            json!([response])
        );
    }

    #[test]
    fn function_response_distinguishes_degradation_from_local_execution() {
        let mut metadata = DeploymentMetadata::non_managed(
            Some(ExecutionMode::Deployment),
            Some("http://external.invalid/invoke".into()),
        );
        metadata.effective_execution_mode = Some(ExecutionMode::External);
        metadata.degradation_reason = Some("No provider available".into());
        let spec = serde_json::from_value(json!({
            "name":"degraded", "image":"unused", "executionMode":"DEPLOYMENT"
        }))
        .unwrap();
        let degraded =
            serde_json::to_value(response_for(&CatalogEntry::new(spec, Some(metadata)))).unwrap();
        assert_eq!(degraded["requestedExecutionMode"], "DEPLOYMENT");
        assert_eq!(degraded["effectiveExecutionMode"], "EXTERNAL");
        assert_eq!(degraded["degradationReason"], "No provider available");
        assert!(degraded.get("deploymentObjects").is_none());

        let spec = serde_json::from_value(json!({
            "name":"local", "image":"unused", "executionMode":"ECHO"
        }))
        .unwrap();
        let local = serde_json::to_value(response_for(&CatalogEntry::new(spec, None))).unwrap();
        assert_eq!(local["requestedExecutionMode"], "ECHO");
        assert_eq!(local["effectiveExecutionMode"], "ECHO");
        for field in [
            "deploymentBackend",
            "degradationReason",
            "deploymentObjects",
        ] {
            assert!(local.get(field).is_none(), "{field}: {local}");
        }
    }

    #[test]
    fn candidate_shares_untouched_records_until_mutation() {
        const LIMIT: usize = 1 << 20;
        let entries = ["alpha", "beta"]
            .map(|name| {
                let spec = serde_json::from_value(serde_json::json!({
                    "name": name, "image": "unused", "executionMode": "ECHO", "timeoutMs": 2_000
                }))
                .unwrap();
                let resolved =
                    resolve(spec, FunctionDefaults::default(), Duration::from_secs(60)).unwrap();
                CatalogEntry::new(resolved.to_function_spec(), None)
            })
            .into();
        let published = Registry::restore(entries, 2, LIMIT).unwrap();
        let mut candidate = published.clone();
        let shared = |candidate: &Registry, name| {
            Arc::ptr_eq(&candidate.functions[name], &published.functions[name])
        };
        assert!(shared(&candidate, "alpha"));
        assert!(shared(&candidate, "beta"));

        let mut patch = FunctionUpdateRequest {
            timeout_ms: Some(2_000),
            concurrency: None,
            max_retries: None,
            concurrency_control: None,
            ..Default::default()
        };
        let apply = |candidate: &mut Registry, patch: &FunctionUpdateRequest| {
            candidate
                .update(
                    "beta",
                    patch,
                    FunctionDefaults::default(),
                    Duration::from_secs(60),
                    LIMIT,
                )
                .unwrap()
        };
        assert!(!apply(&mut candidate, &patch).changed);
        assert!(shared(&candidate, "beta"));

        patch.timeout_ms = Some(2_500);
        let changed = apply(&mut candidate, &patch);
        assert!(changed.changed);
        assert_eq!(changed.response.timeout_ms, 2_500);
        assert!(shared(&candidate, "alpha"));
        assert!(!shared(&candidate, "beta"));
        assert_eq!(published.get("beta").unwrap().timeout_ms, 2_000);
    }
}
