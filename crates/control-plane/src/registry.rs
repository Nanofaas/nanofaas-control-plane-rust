use crate::catalog::CatalogEntry;
use crate::config::{
    DEFAULT_FUNCTION_CONCURRENCY, DEFAULT_FUNCTION_MAX_RETRIES, DEFAULT_FUNCTION_QUEUE_SIZE,
    DEFAULT_FUNCTION_TIMEOUT_MS, FunctionDefaults,
};
use crate::java_text::java_is_blank;
use crate::resolve::{ResolvedFunctionSpec, resolve};
use nanofaas_protocol::{
    ConcurrencyControlConfig, ExecutionMode, FunctionResponse, FunctionSpec, ScalingConfig,
};
use std::collections::BTreeMap;
use std::time::Duration;

/// Accounting overhead for one retained registry entry.
///
/// The byte budget is an internal experimental bound. It counts the serialized
/// response plus a fixed per-entry overhead; it is not an allocator measurement.
pub const ENTRY_OVERHEAD_BYTES: usize = 64;

pub fn retained_bytes(response: &FunctionResponse) -> usize {
    serde_json::to_vec(response)
        .map(|bytes| bytes.len().saturating_add(ENTRY_OVERHEAD_BYTES))
        .unwrap_or(usize::MAX)
}

/// A durable record whose provider-side application could not be verified in
/// this build. The record stays in the recovery map, reserves the name and is
/// hidden from public reads; it is never rewritten as a different mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unavailable {
    pub(crate) reason: String,
    /// True when the record names a managed deployment target. Delete must not
    /// forget such a record while its provider is unavailable.
    pub(crate) managed: bool,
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
}

impl RegisteredFunction {
    pub(crate) fn is_available(&self) -> bool {
        self.unavailable.is_none()
    }
}

/// Compact per-cycle governor input. It deliberately carries only the
/// generation, name, capacity values and optional control block; the governor
/// never clones a function's environment, command or resource spec per tick.
#[cfg(feature = "concurrency-control")]
#[derive(Debug, Clone)]
pub(crate) struct ControlSnapshot {
    pub(crate) generation: u64,
    pub(crate) name: String,
    pub(crate) concurrency: i32,
    pub(crate) queue_size: i32,
    pub(crate) control: Option<ConcurrencyControlConfig>,
}

/// The only parts of a registered function an EXTERNAL dispatch needs.
///
/// Keeping this separate from `FunctionResponse` means an invocation does not
/// clone the resolved command, environment or nested resource configuration
/// that the dispatcher never reads.
#[derive(Debug, Clone)]
pub struct DispatchSpec {
    /// The effective execution mode. LOCAL returns the invocation input and
    /// never contacts an endpoint; EXTERNAL uses `endpoint_url`.
    pub execution_mode: ExecutionMode,
    pub timeout_ms: i32,
    pub concurrency: i32,
    /// Additional attempts after the first, from the resolved function spec.
    pub max_retries: i32,
    /// Per-function pending-work cap; the engine applies `max(1, queue_size)`.
    pub queue_size: i32,
    pub endpoint_url: Option<String>,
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
            Self::ManagedUnavailable { reason, .. } => formatter.write_str(reason),
            Self::InvalidUpdate { message } => formatter.write_str(message),
        }
    }
}

/// The outcome of a registry-level PATCH, before the caller decides whether a
/// durable save is needed.
#[derive(Debug)]
pub(crate) struct UpdateResult {
    pub(crate) response: FunctionResponse,
    pub(crate) changed: bool,
}

/// How an invocation lookup resolved a function name.
#[derive(Debug, Clone)]
pub(crate) enum DispatchLookup {
    Available(DispatchSpec, u64),
    Unavailable { name: String, reason: String },
    Missing,
}

/// The PATCH wire contract from Java `FunctionUpdateRequest`.
///
/// Only control-plane knobs are mutable; unknown or immutable fields are
/// rejected by deserialization. A null field preserves the current value and
/// `concurrencyControl` replaces the whole block rather than merging fields.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct FunctionUpdateRequest {
    pub(crate) concurrency: Option<i32>,
    pub(crate) timeout_ms: Option<i32>,
    pub(crate) max_retries: Option<i32>,
    pub(crate) concurrency_control: Option<ConcurrencyControlConfig>,
}

impl FunctionUpdateRequest {
    /// Bean Validation constraints from the Java record (`@Min`).
    pub(crate) fn validation_details(&self) -> Vec<String> {
        let mut details = Vec::new();
        if self.concurrency.is_some_and(|value| value < 1) {
            details.push("concurrency: must be greater than or equal to 1".to_string());
        }
        if self.timeout_ms.is_some_and(|value| value < 1) {
            details.push("timeoutMs: must be greater than or equal to 1".to_string());
        }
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
    functions: BTreeMap<String, RegisteredFunction>,
    bytes: usize,
}

impl Registry {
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
            let entry_bytes = retained_bytes(&response);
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
                RegisteredFunction {
                    unavailable: availability(&entry),
                    entry,
                    response,
                    bytes: entry_bytes,
                    generation,
                },
            );
            registry.bytes = total_bytes;
        }
        Ok(registry)
    }

    /// Registers a resolved EXTERNAL or LOCAL function and publishes a new
    /// generation. DEPLOYMENT is refused before this boundary.
    pub(crate) fn register(
        &mut self,
        spec: ResolvedFunctionSpec,
        max_functions: usize,
        max_registry_bytes: usize,
    ) -> Result<FunctionResponse, RegistryError> {
        // Java FunctionService.register calls requireNotPendingRemoval before
        // the duplicate check: an unavailable recovery record reserves its name
        // and answers 409 FUNCTION_APPLICATION_PENDING, not 409 already-exists.
        if let Some(unavailable) = self
            .functions
            .get(&spec.name)
            .and_then(|function| function.unavailable.as_ref())
        {
            return Err(RegistryError::Pending {
                name: spec.name.clone(),
                reason: unavailable.reason.clone(),
            });
        }
        if self.functions.contains_key(&spec.name) {
            return Err(RegistryError::Duplicate);
        }
        let entry = CatalogEntry::new(spec.to_function_spec(), None);
        let response = response_for(&entry);
        let entry_bytes = retained_bytes(&response);
        if self.functions.len() >= max_functions {
            return Err(RegistryError::CountCapacity);
        }
        let total_bytes = self
            .bytes
            .checked_add(entry_bytes)
            .ok_or(RegistryError::ByteCapacity)?;
        if total_bytes > max_registry_bytes {
            return Err(RegistryError::ByteCapacity);
        }
        let generation = crate::generation::allocate().ok_or(RegistryError::GenerationExhausted)?;
        self.functions.insert(
            spec.name.clone(),
            RegisteredFunction {
                entry,
                response: response.clone(),
                bytes: entry_bytes,
                generation,
                unavailable: None,
            },
        );
        self.bytes = total_bytes;
        Ok(response)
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
            .get(name)
            .cloned()
            .ok_or(RegistryError::NotFound)?;
        if let Some(unavailable) = &existing.unavailable {
            return Err(RegistryError::Pending {
                name: name.to_string(),
                reason: unavailable.reason.clone(),
            });
        }
        let patched = request.apply_to(&existing.entry.spec);
        let resolved = resolve(patched, defaults, max_lifetime).map_err(|error| {
            RegistryError::InvalidUpdate {
                message: error.message,
            }
        })?;
        let entry = CatalogEntry {
            spec: resolved.to_function_spec(),
            deployment_metadata: existing.entry.deployment_metadata.clone(),
        };
        if entry == existing.entry {
            return Ok(UpdateResult {
                response: existing.response,
                changed: false,
            });
        }
        let response = response_for(&entry);
        let entry_bytes = retained_bytes(&response);
        let total_bytes = self
            .bytes
            .checked_sub(existing.bytes)
            .and_then(|bytes| bytes.checked_add(entry_bytes))
            .ok_or(RegistryError::ByteCapacity)?;
        if total_bytes > max_registry_bytes {
            return Err(RegistryError::ByteCapacity);
        }
        let generation = existing.generation;
        self.functions.insert(
            name.to_string(),
            RegisteredFunction {
                entry,
                response: response.clone(),
                bytes: entry_bytes,
                generation,
                unavailable: None,
            },
        );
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
        let Some(existing) = self.functions.get(name).cloned() else {
            return Ok(None);
        };
        if let Some(unavailable) = &existing.unavailable
            && unavailable.managed
        {
            return Err(RegistryError::ManagedUnavailable {
                name: name.to_string(),
                reason: unavailable.reason.clone(),
            });
        }
        self.functions.remove(name);
        self.bytes = self.bytes.saturating_sub(existing.bytes);
        Ok(Some(existing.response))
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
                Some(unavailable) => DispatchLookup::Unavailable {
                    name: name.to_string(),
                    reason: unavailable.reason.clone(),
                },
                None => DispatchLookup::Available(
                    DispatchSpec {
                        execution_mode: function.response.effective_execution_mode,
                        timeout_ms: function.response.timeout_ms,
                        concurrency: function.response.concurrency,
                        max_retries: function.response.max_retries,
                        queue_size: function.response.queue_size,
                        endpoint_url: function.response.endpoint_url.clone(),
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
        if let Some(function) = self.functions.get_mut(name) {
            function.generation = generation;
        }
    }

    pub(crate) fn list(&self) -> Vec<FunctionResponse> {
        self.functions
            .values()
            .filter(|function| function.is_available())
            .map(|function| function.response.clone())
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
        deployment_objects: metadata.deployment_objects.clone(),
    }
}

/// Decides whether a restored record is publicly available in this build.
///
/// EXTERNAL and LOCAL records are available: LOCAL identity dispatch does not
/// need a provider or an endpoint, so a restored valid LOCAL record serves
/// immediately. A managed DEPLOYMENT record is kept as an unavailable recovery
/// record with the Java missing-provider message. A record with no execution
/// mode stays unavailable because this build never silently infers LOCAL or
/// EXTERNAL for it.
fn availability(entry: &CatalogEntry) -> Option<Unavailable> {
    let name = entry.spec.name.as_deref().unwrap_or_default();
    let effective = entry
        .deployment_metadata
        .effective_execution_mode
        .or(entry.spec.execution_mode);
    match effective {
        Some(ExecutionMode::External) | Some(ExecutionMode::Local) => None,
        Some(ExecutionMode::Deployment) => {
            let backend = entry
                .deployment_metadata
                .deployment_backend
                .as_deref()
                .filter(|backend| !backend.trim().is_empty());
            let managed = backend.is_some();
            let reason = match backend {
                Some(backend) => {
                    format!("No managed deployment provider with id '{backend}' found")
                }
                None => {
                    format!("No managed deployment provider available for function '{name}'")
                }
            };
            Some(Unavailable {
                reason: bounded_reason(&reason),
                managed,
            })
        }
        None => Some(Unavailable {
            reason: bounded_reason("the catalog record has no execution mode"),
            managed: false,
        }),
    }
}

/// Java `FunctionApplicationState.boundedText`: blank reasons become a fixed
/// diagnostic, and every reported reason is truncated to 512 characters. The
/// complete recovery identifiers remain in the durable record.
fn bounded_reason(reason: &str) -> String {
    let text = if reason.trim().is_empty() {
        "provider state could not be verified"
    } else {
        reason
    };
    text.chars().take(512).collect()
}
