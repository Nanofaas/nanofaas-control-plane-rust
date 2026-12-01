use crate::resolve::ResolvedFunctionSpec;
use nanofaas_protocol::FunctionResponse;
use std::collections::BTreeMap;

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

#[derive(Debug, Clone)]
struct RegisteredFunction {
    response: FunctionResponse,
    bytes: usize,
    /// Registration incarnation. A delete followed by a re-register creates a
    /// new generation so a draining invocation can never release capacity into
    /// the new registration's counters.
    generation: u64,
}

/// The only parts of a registered function an EXTERNAL dispatch needs.
///
/// Keeping this separate from `FunctionResponse` means an invocation does not
/// clone the resolved command, environment or nested resource configuration
/// that the dispatcher never reads.
#[derive(Debug, Clone)]
pub struct DispatchSpec {
    pub timeout_ms: i32,
    pub concurrency: i32,
    /// Additional attempts after the first, from the resolved function spec.
    pub max_retries: i32,
    pub endpoint_url: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistryStats {
    pub functions: usize,
    pub bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistryError {
    Duplicate,
    CountCapacity,
    ByteCapacity,
}

#[derive(Debug, Default)]
pub struct Registry {
    functions: BTreeMap<String, RegisteredFunction>,
    bytes: usize,
    next_generation: u64,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        spec: ResolvedFunctionSpec,
        max_functions: usize,
        max_registry_bytes: usize,
    ) -> Result<FunctionResponse, RegistryError> {
        if self.functions.contains_key(&spec.name) {
            return Err(RegistryError::Duplicate);
        }
        let response = spec.to_response();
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
        self.next_generation = self.next_generation.wrapping_add(1);
        let generation = self.next_generation;
        self.functions.insert(
            spec.name.clone(),
            RegisteredFunction {
                response: response.clone(),
                bytes: entry_bytes,
                generation,
            },
        );
        self.bytes = total_bytes;
        Ok(response)
    }

    pub fn get(&self, name: &str) -> Option<FunctionResponse> {
        self.functions
            .get(name)
            .map(|function| function.response.clone())
    }

    /// The active dispatch view and the registration generation it belongs to.
    pub fn get_dispatch(&self, name: &str) -> Option<(DispatchSpec, u64)> {
        self.functions.get(name).map(|function| {
            (
                DispatchSpec {
                    timeout_ms: function.response.timeout_ms,
                    concurrency: function.response.concurrency,
                    max_retries: function.response.max_retries,
                    endpoint_url: function.response.endpoint_url.clone(),
                },
                function.generation,
            )
        })
    }

    /// The active registration generation for `name`, if registered.
    pub fn generation(&self, name: &str) -> Option<u64> {
        self.functions.get(name).map(|function| function.generation)
    }

    pub fn list(&self) -> Vec<FunctionResponse> {
        self.functions
            .values()
            .map(|function| function.response.clone())
            .collect()
    }

    pub fn remove(&mut self, name: &str) -> Option<FunctionResponse> {
        let function = self.functions.remove(name)?;
        self.bytes = self.bytes.saturating_sub(function.bytes);
        Some(function.response)
    }

    pub fn stats(&self) -> RegistryStats {
        RegistryStats {
            functions: self.functions.len(),
            bytes: self.bytes,
        }
    }
}
