//! Bounded durable catalog format and atomic filesystem storage (M2 Task 4a).
//!
//! This module is deliberately storage-only: it does not start a catalog, wire
//! configuration, mutate a live registry, interpret a provider, or implement
//! LOCAL execution. Task 4b owns that transaction and startup integration.
//!
//! # Format
//!
//! The on-disk shape mirrors the pinned Java `FunctionCatalogSnapshot`:
//!
//! ```json
//! {"schemaVersion":1,"functions":[{"spec":{...},"deploymentMetadata":{...}}]}
//! ```
//!
//! It is **not** a list of public `FunctionResponse` records. Recovery needs the
//! original `FunctionSpec` (including explicit nulls and arbitrary-precision
//! resource values) plus `DeploymentMetadata`: requested/effective execution
//! mode, backend id, degradation reason, effective endpoint, deployment objects
//! and desired replicas. Storage accepts every valid Java schema mode, including
//! DEPLOYMENT and LOCAL records that the current runtime cannot yet dispatch;
//! Task 4b turns an unavailable provider restore into an explicit unavailable
//! state rather than silently converting or dropping the record.
//!
//! Java constructor/default semantics are preserved on load: a missing or null
//! `deploymentMetadata` becomes `nonManaged(spec.executionMode, spec.endpointUrl)`;
//! null `deploymentObjects` becomes `{}`; and an effective DEPLOYMENT record with
//! no `desiredReplicas` defaults to `max(0, scaling.minReplicas)` or `1`. The
//! legacy Java `resources.requestWithinLimit` validation property is accepted
//! and discarded by the shared `ResourceSpec` binding, never written back.
//!
//! # Limits
//!
//! Every load and save takes explicit [`CatalogLimits`]. Both values must be
//! non-zero. `max_functions` bounds the entry count; `max_bytes` bounds the JSON
//! document. A load reads at most `max_bytes + 1` bytes and fails if the file is
//! larger, so a stale file-size metadata value cannot bypass the bound. A save
//! validates, sorts and serializes the whole candidate before touching the
//! filesystem, so an oversized or invalid save leaves an existing catalog file
//! untouched. The byte bound is a document-size bound, not an allocator, heap or
//! RSS claim.
//!
//! Task 4b is expected to pass the existing provisional `max_functions` and
//! `max_registry_bytes` policies (or a reviewed dedicated catalog-byte limit);
//! the catalog serialization includes explicit nulls and recovery metadata, so
//! its byte accounting is not identical to the registry's retained-byte gauge.
//!
//! # Publication and durability
//!
//! A save validates the candidate, creates a uniquely named temporary file in
//! the target's parent directory, writes all bytes, syncs the file, atomically
//! renames it over the target, and syncs the parent directory. The temporary is
//! removed only when this call still owns it. Missing parents are created; only
//! directories created by this call get private permissions (existing parent
//! permissions are never changed). Interrupted stray temporaries are ignored by
//! load because only the exact catalog path is read.
//!
//! The error type distinguishes the two sides of the commit boundary:
//!
//! - [`CatalogSaveError::Rejected`] and [`CatalogSaveError::NotCommitted`] mean
//!   the rename did not happen: the previous on-disk catalog is intact.
//! - [`CatalogSaveError::CommitUncertain`] means the rename succeeded but the
//!   parent directory sync failed. The new file may or may not survive a crash;
//!   no rollback is attempted and the caller must fail closed rather than keep
//!   serving a divergent in-memory state.
//!
//! All operations are blocking `std` filesystem calls. Task 4b must run them in
//! `spawn_blocking` under its owned mutation transaction, never on the async
//! reactor.

use crate::java_text::java_is_blank;
use crate::resolve::validate_spec;
use nanofaas_protocol::{ExecutionMode, FunctionSpec};
use serde::de::{DeserializeSeed, Error as DeError, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// The only catalog schema this build understands, matching Java's `SCHEMA`.
pub(crate) const SCHEMA_VERSION: i32 = 1;

const TEMP_PREFIX: &str = ".functions-";
const TEMP_SUFFIX: &str = ".json.tmp";
/// Bound on unique-name attempts. A collision is resolved with `create_new`;
/// there is no global lock and no unbounded retry loop.
const TEMP_CREATE_ATTEMPTS: u32 = 32;

/// Caller-provided bounds for one load or save.
///
/// Neither value may be zero. The catalog never substitutes a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CatalogLimits {
    pub max_functions: usize,
    pub max_bytes: usize,
}

impl CatalogLimits {
    fn check(self) -> bool {
        self.max_functions > 0 && self.max_bytes > 0
    }
}

/// One durable catalog record, matching Java `RegisteredFunction`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CatalogEntry {
    pub(crate) spec: FunctionSpec,
    pub(crate) deployment_metadata: DeploymentMetadata,
}

impl CatalogEntry {
    /// Applies the Java `RegisteredFunction` canonical-constructor defaults.
    ///
    /// A null metadata object becomes `nonManaged(spec.executionMode,
    /// spec.endpointUrl)`. A DEPLOYMENT record without `desiredReplicas` takes
    /// `max(0, scaling.minReplicas)` when a scaling minimum is present, else 1.
    pub(crate) fn new(spec: FunctionSpec, deployment_metadata: Option<DeploymentMetadata>) -> Self {
        let mut metadata = deployment_metadata.unwrap_or_else(|| {
            DeploymentMetadata::non_managed(spec.execution_mode, spec.endpoint_url.clone())
        });
        if metadata.effective_execution_mode == Some(ExecutionMode::Deployment)
            && metadata.desired_replicas.is_none()
        {
            let minimum = spec
                .scaling_config
                .as_ref()
                .and_then(|scaling| scaling.min_replicas)
                .unwrap_or(1);
            metadata.desired_replicas = Some(minimum.max(0));
        }
        Self {
            spec,
            deployment_metadata: metadata,
        }
    }
}

/// Recovery metadata, matching Java `DeploymentMetadata`.
///
/// All optional fields preserve Java nulls; `deployment_objects` is never null
/// in memory and serializes as `{}` when empty, matching Java's constructor.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeploymentMetadata {
    pub(crate) requested_execution_mode: Option<ExecutionMode>,
    pub(crate) effective_execution_mode: Option<ExecutionMode>,
    pub(crate) deployment_backend: Option<String>,
    pub(crate) degradation_reason: Option<String>,
    pub(crate) effective_endpoint_url: Option<String>,
    pub(crate) deployment_objects: BTreeMap<String, String>,
    pub(crate) desired_replicas: Option<i32>,
}

impl DeploymentMetadata {
    /// Mirrors Java `DeploymentMetadata.nonManaged`.
    pub(crate) fn non_managed(
        mode: Option<ExecutionMode>,
        effective_endpoint_url: Option<String>,
    ) -> Self {
        Self {
            requested_execution_mode: mode,
            effective_execution_mode: mode,
            deployment_backend: None,
            degradation_reason: None,
            effective_endpoint_url,
            deployment_objects: BTreeMap::new(),
            desired_replicas: None,
        }
    }

    /// Mirrors the Java `DeploymentMetadata` canonical constructor.
    ///
    /// `deployment_objects == None` means a missing or explicit null Java map
    /// and becomes empty. A negative replica count, or a replica count outside
    /// DEPLOYMENT mode, is invalid.
    pub(crate) fn new(
        requested_execution_mode: Option<ExecutionMode>,
        effective_execution_mode: Option<ExecutionMode>,
        deployment_backend: Option<String>,
        degradation_reason: Option<String>,
        effective_endpoint_url: Option<String>,
        deployment_objects: Option<BTreeMap<String, String>>,
        desired_replicas: Option<i32>,
    ) -> Result<Self, &'static str> {
        if let Some(desired) = desired_replicas {
            if desired < 0 {
                return Err("desiredReplicas must be non-negative");
            }
            if effective_execution_mode != Some(ExecutionMode::Deployment) {
                return Err("desiredReplicas is only valid for DEPLOYMENT mode");
            }
        }
        Ok(Self {
            requested_execution_mode,
            effective_execution_mode,
            deployment_backend,
            degradation_reason,
            effective_endpoint_url,
            deployment_objects: deployment_objects.unwrap_or_default(),
            desired_replicas,
        })
    }
}

/// Why a load failed. The existing catalog file is never modified by a load.
#[derive(Debug)]
pub(crate) enum CatalogLoadError {
    InvalidLimits,
    TooLarge { limit: usize },
    TooManyFunctions { found: usize, limit: usize },
    Io(io::Error),
    Format(serde_json::Error),
    UnsupportedSchema(i32),
    DuplicateName(String),
    InvalidFunction { name: String, details: Vec<String> },
    InvalidMetadata { name: String, reason: &'static str },
}

impl fmt::Display for CatalogLoadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => formatter.write_str("invalid catalog limits"),
            Self::TooLarge { limit } => write!(
                formatter,
                "function catalog exceeds the {limit}-byte document limit"
            ),
            Self::TooManyFunctions { found, limit } => write!(
                formatter,
                "function catalog contains {found} functions, exceeding the {limit}-function limit"
            ),
            Self::Io(error) => write!(formatter, "cannot read function catalog: {error}"),
            Self::Format(error) => write!(formatter, "cannot parse function catalog: {error}"),
            Self::UnsupportedSchema(version) => {
                write!(
                    formatter,
                    "unsupported function catalog schema version {version}"
                )
            }
            Self::DuplicateName(name) => {
                write!(
                    formatter,
                    "function catalog contains duplicate name '{name}'"
                )
            }
            Self::InvalidFunction { name, details } => write!(
                formatter,
                "function catalog contains an invalid function '{name}': {}",
                details.join("; ")
            ),
            Self::InvalidMetadata { name, reason } => write!(
                formatter,
                "function catalog contains invalid metadata for '{name}': {reason}"
            ),
        }
    }
}

impl std::error::Error for CatalogLoadError {}

/// Why a save failed, split at the atomic-rename commit boundary.
#[derive(Debug)]
pub(crate) enum CatalogSaveError {
    /// Rejected before any filesystem mutation. The previous catalog is intact.
    Rejected(CatalogRejection),
    /// The rename did not happen. The previous catalog file is intact.
    NotCommitted(io::Error),
    /// The rename happened but the parent directory sync failed. Durability of
    /// the new file is uncertain; the caller must fail closed.
    CommitUncertain(io::Error),
}

/// A save rejected by validation, limits or serialization, before filesystem
/// work begins.
#[derive(Debug)]
pub(crate) enum CatalogRejection {
    InvalidLimits,
    TooManyFunctions { found: usize, limit: usize },
    TooLarge { limit: usize },
    DuplicateName(String),
    InvalidFunction { name: String, details: Vec<String> },
    InvalidMetadata { name: String, reason: &'static str },
    Serialize(serde_json::Error),
}

impl fmt::Display for CatalogRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => formatter.write_str("invalid catalog limits"),
            Self::TooManyFunctions { found, limit } => write!(
                formatter,
                "function catalog contains {found} functions, exceeding the {limit}-function limit"
            ),
            Self::TooLarge { limit } => write!(
                formatter,
                "function catalog exceeds the {limit}-byte document limit"
            ),
            Self::DuplicateName(name) => {
                write!(
                    formatter,
                    "function catalog contains duplicate name '{name}'"
                )
            }
            Self::InvalidFunction { name, details } => write!(
                formatter,
                "function catalog contains an invalid function '{name}': {}",
                details.join("; ")
            ),
            Self::InvalidMetadata { name, reason } => write!(
                formatter,
                "function catalog contains invalid metadata for '{name}': {reason}"
            ),
            Self::Serialize(error) => {
                write!(formatter, "cannot serialize function catalog: {error}")
            }
        }
    }
}

impl fmt::Display for CatalogSaveError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(rejection) => write!(formatter, "{rejection}"),
            Self::NotCommitted(error) => {
                write!(
                    formatter,
                    "function catalog write failed before commit: {error}"
                )
            }
            Self::CommitUncertain(error) => write!(
                formatter,
                "function catalog rename succeeded but the parent sync failed: {error}"
            ),
        }
    }
}

impl std::error::Error for CatalogSaveError {}

/// A catalog file at a fixed path. The store owns no locks; Task 4b owns the
/// transaction that serializes load/modify/save.
#[derive(Debug, Clone)]
pub(crate) struct Catalog {
    path: PathBuf,
}

impl Catalog {
    pub(crate) fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Loads and validates the catalog.
    ///
    /// A missing file is an empty catalog; an empty, malformed or unsupported
    /// file is an error. The read is capped at `max_bytes + 1` regardless of any
    /// filesystem metadata.
    pub(crate) fn load(
        &self,
        limits: CatalogLimits,
    ) -> Result<Vec<CatalogEntry>, CatalogLoadError> {
        if !limits.check() {
            return Err(CatalogLoadError::InvalidLimits);
        }
        let file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(CatalogLoadError::Io(error)),
        };
        let read_cap = u64::try_from(limits.max_bytes)
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let mut bytes = Vec::new();
        file.take(read_cap)
            .read_to_end(&mut bytes)
            .map_err(CatalogLoadError::Io)?;
        if bytes.len() > limits.max_bytes {
            return Err(CatalogLoadError::TooLarge {
                limit: limits.max_bytes,
            });
        }
        let mut deserializer = serde_json::Deserializer::from_slice(&bytes);
        let parsed = SnapshotSeed {
            max_functions: limits.max_functions,
        }
        .deserialize(&mut deserializer)
        .map_err(CatalogLoadError::Format)?;
        deserializer.end().map_err(CatalogLoadError::Format)?;
        let schema_version = match &parsed {
            ParsedSnapshot::Complete { schema_version, .. } => *schema_version,
            ParsedSnapshot::TooMany { schema_version, .. } => *schema_version,
        };
        if schema_version != SCHEMA_VERSION {
            return Err(CatalogLoadError::UnsupportedSchema(schema_version));
        }
        let functions = match parsed {
            ParsedSnapshot::Complete { functions, .. } => functions,
            ParsedSnapshot::TooMany { found, .. } => {
                return Err(CatalogLoadError::TooManyFunctions {
                    found,
                    limit: limits.max_functions,
                });
            }
        };
        let entries = functions
            .into_iter()
            .map(RawEntry::into_entry)
            .collect::<Result<Vec<_>, _>>()?;
        sorted_owned(entries).map_err(CatalogLoadError::from)
    }

    /// Validates and atomically publishes the whole catalog.
    ///
    /// The candidate is sorted by function name and fully validated before any
    /// file is created. An existing target is never opened for truncation.
    pub(crate) fn save(
        &self,
        functions: &[CatalogEntry],
        limits: CatalogLimits,
    ) -> Result<(), CatalogSaveError> {
        if !limits.check() {
            return Err(CatalogSaveError::Rejected(CatalogRejection::InvalidLimits));
        }
        if functions.len() > limits.max_functions {
            return Err(CatalogSaveError::Rejected(
                CatalogRejection::TooManyFunctions {
                    found: functions.len(),
                    limit: limits.max_functions,
                },
            ));
        }
        let sorted = sorted_refs(functions)
            .map_err(|failure| CatalogSaveError::Rejected(CatalogRejection::from(failure)))?;
        let snapshot = SnapshotRef {
            schema_version: SCHEMA_VERSION,
            functions: &sorted,
        };
        let bytes =
            serialize_bounded(&snapshot, limits.max_bytes).map_err(CatalogSaveError::Rejected)?;
        self.write_atomically(&bytes)
    }

    fn write_atomically(&self, bytes: &[u8]) -> Result<(), CatalogSaveError> {
        let parent = match self.path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        create_parent_dirs(parent).map_err(CatalogSaveError::NotCommitted)?;
        let (temporary, file) = create_temporary(parent).map_err(CatalogSaveError::NotCommitted)?;
        let outcome = write_and_commit(file, &temporary, parent, &self.path, bytes);
        // After rename we no longer own this pathname, even if directory sync
        // failed. Do not remove a different file subsequently created there.
        if matches!(&outcome, Err(CatalogSaveError::NotCommitted(_))) {
            let _ = fs::remove_file(&temporary);
        }
        outcome
    }
}

fn serialize_bounded(value: &impl Serialize, limit: usize) -> Result<Vec<u8>, CatalogRejection> {
    let mut output = BoundedJson {
        bytes: Vec::new(),
        limit,
        exceeded: false,
    };
    if let Err(error) = serde_json::to_writer(&mut output, value) {
        return Err(if output.exceeded {
            CatalogRejection::TooLarge { limit }
        } else {
            CatalogRejection::Serialize(error)
        });
    }
    Ok(output.bytes)
}

/// Stops the serializer when its next write would exceed the document budget.
/// Grow geometrically, capped at the limit, without reserving the whole limit
/// for a small catalog. This bounds the output buffer, not the caller's input.
struct BoundedJson {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            self.exceeded = true;
            return Err(io::Error::other("catalog byte limit exceeded"));
        }
        let needed = self.bytes.len() + bytes.len();
        if needed > self.bytes.capacity() {
            let capacity = needed
                .max(self.bytes.capacity().saturating_mul(2))
                .min(self.limit);
            self.bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .map_err(io::Error::other)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/support/catalog_encoding_review.rs"]
mod encoding_review;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SnapshotRef<'a> {
    schema_version: i32,
    functions: &'a [&'a CatalogEntry],
}

/// The bounded parse outcome. Once the entry limit is reached, further array
/// elements are counted with `IgnoredAny` instead of being decoded as records,
/// so an invalid excess record is reported as a count violation rather than a
/// format error.
enum ParsedSnapshot {
    Complete {
        schema_version: i32,
        functions: Vec<RawEntry>,
    },
    TooMany {
        schema_version: i32,
        found: usize,
    },
}

struct SnapshotSeed {
    max_functions: usize,
}

impl<'de> DeserializeSeed<'de> for SnapshotSeed {
    type Value = ParsedSnapshot;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_map(SnapshotVisitor {
            max_functions: self.max_functions,
        })
    }
}

struct SnapshotVisitor {
    max_functions: usize,
}

impl<'de> Visitor<'de> for SnapshotVisitor {
    type Value = ParsedSnapshot;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a function catalog snapshot")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut schema_version = None;
        let mut functions = None;
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "schemaVersion" => {
                    if schema_version.is_some() {
                        return Err(DeError::duplicate_field("schemaVersion"));
                    }
                    schema_version = Some(map.next_value()?);
                }
                "functions" => {
                    if functions.is_some() {
                        return Err(DeError::duplicate_field("functions"));
                    }
                    functions = Some(map.next_value_seed(FunctionsSeed {
                        max_functions: self.max_functions,
                    })?);
                }
                other => {
                    return Err(DeError::unknown_field(
                        other,
                        &["schemaVersion", "functions"],
                    ));
                }
            }
        }
        let schema_version =
            schema_version.ok_or_else(|| DeError::missing_field("schemaVersion"))?;
        let functions = functions.ok_or_else(|| DeError::missing_field("functions"))?;
        Ok(match functions {
            FunctionsOutcome::Complete(functions) => ParsedSnapshot::Complete {
                schema_version,
                functions,
            },
            FunctionsOutcome::TooMany { found } => ParsedSnapshot::TooMany {
                schema_version,
                found,
            },
        })
    }
}

enum FunctionsOutcome {
    Complete(Vec<RawEntry>),
    TooMany { found: usize },
}

struct FunctionsSeed {
    max_functions: usize,
}

impl<'de> DeserializeSeed<'de> for FunctionsSeed {
    type Value = FunctionsOutcome;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_seq(FunctionsVisitor {
            max_functions: self.max_functions,
        })
    }
}

struct FunctionsVisitor {
    max_functions: usize,
}

impl<'de> Visitor<'de> for FunctionsVisitor {
    type Value = FunctionsOutcome;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a list of catalog functions")
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut entries = Vec::new();
        let mut found = 0;
        while found < self.max_functions {
            match sequence.next_element::<RawEntry>()? {
                Some(entry) => {
                    entries.push(entry);
                    found += 1;
                }
                None => return Ok(FunctionsOutcome::Complete(entries)),
            }
        }
        // At capacity, count any further elements without decoding them as
        // records. They are never constructed or validated.
        match sequence.next_element::<IgnoredAny>()? {
            Some(_) => {
                found += 1;
                while sequence.next_element::<IgnoredAny>()?.is_some() {
                    found += 1;
                }
                Ok(FunctionsOutcome::TooMany { found })
            }
            None => Ok(FunctionsOutcome::Complete(entries)),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawEntry {
    spec: Option<FunctionSpec>,
    deployment_metadata: Option<RawDeploymentMetadata>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawDeploymentMetadata {
    requested_execution_mode: Option<ExecutionMode>,
    effective_execution_mode: Option<ExecutionMode>,
    deployment_backend: Option<String>,
    degradation_reason: Option<String>,
    effective_endpoint_url: Option<String>,
    deployment_objects: Option<BTreeMap<String, String>>,
    desired_replicas: Option<i32>,
}

impl RawEntry {
    fn into_entry(self) -> Result<CatalogEntry, CatalogLoadError> {
        let spec = self.spec.ok_or_else(|| CatalogLoadError::InvalidFunction {
            name: String::new(),
            details: vec!["spec is required".to_string()],
        })?;
        let metadata = match self.deployment_metadata {
            None => None,
            Some(raw) => Some(
                DeploymentMetadata::new(
                    raw.requested_execution_mode,
                    raw.effective_execution_mode,
                    raw.deployment_backend,
                    raw.degradation_reason,
                    raw.effective_endpoint_url,
                    raw.deployment_objects,
                    raw.desired_replicas,
                )
                .map_err(|reason| CatalogLoadError::InvalidMetadata {
                    name: spec.name.clone().unwrap_or_default(),
                    reason,
                })?,
            ),
        };
        Ok(CatalogEntry::new(spec, metadata))
    }
}

enum ValidationFailure {
    DuplicateName(String),
    InvalidFunction { name: String, details: Vec<String> },
    InvalidMetadata { name: String, reason: &'static str },
}

impl From<ValidationFailure> for CatalogLoadError {
    fn from(failure: ValidationFailure) -> Self {
        match failure {
            ValidationFailure::DuplicateName(name) => Self::DuplicateName(name),
            ValidationFailure::InvalidFunction { name, details } => {
                Self::InvalidFunction { name, details }
            }
            ValidationFailure::InvalidMetadata { name, reason } => {
                Self::InvalidMetadata { name, reason }
            }
        }
    }
}

impl From<ValidationFailure> for CatalogRejection {
    fn from(failure: ValidationFailure) -> Self {
        match failure {
            ValidationFailure::DuplicateName(name) => Self::DuplicateName(name),
            ValidationFailure::InvalidFunction { name, details } => {
                Self::InvalidFunction { name, details }
            }
            ValidationFailure::InvalidMetadata { name, reason } => {
                Self::InvalidMetadata { name, reason }
            }
        }
    }
}

/// Java sorts by name before checking duplicates and validating specs. A
/// missing or blank name cannot be ordered, so it is rejected first.
fn require_name(entry: &CatalogEntry) -> Result<&str, ValidationFailure> {
    match entry.spec.name.as_deref() {
        Some(name) if !java_is_blank(name) => Ok(name),
        _ => Err(ValidationFailure::InvalidFunction {
            name: entry.spec.name.clone().unwrap_or_default(),
            details: vec!["name: must not be blank".to_string()],
        }),
    }
}

fn validate_entry(entry: &CatalogEntry) -> Result<(), ValidationFailure> {
    let name = require_name(entry)?;
    let details = validate_spec(&entry.spec);
    if !details.is_empty() {
        return Err(ValidationFailure::InvalidFunction {
            name: name.to_string(),
            details,
        });
    }
    validate_metadata(name, &entry.deployment_metadata)
}

fn validate_metadata(name: &str, metadata: &DeploymentMetadata) -> Result<(), ValidationFailure> {
    if let Some(desired) = metadata.desired_replicas {
        if desired < 0 {
            return Err(ValidationFailure::InvalidMetadata {
                name: name.to_string(),
                reason: "desiredReplicas must be non-negative",
            });
        }
        if metadata.effective_execution_mode != Some(ExecutionMode::Deployment) {
            return Err(ValidationFailure::InvalidMetadata {
                name: name.to_string(),
                reason: "desiredReplicas is only valid for DEPLOYMENT mode",
            });
        }
    }
    if metadata.effective_execution_mode == Some(ExecutionMode::Deployment)
        && metadata.desired_replicas.is_none()
    {
        // A canonical Java RegisteredFunction always fills this on construction.
        return Err(ValidationFailure::InvalidMetadata {
            name: name.to_string(),
            reason: "DEPLOYMENT metadata requires desiredReplicas",
        });
    }
    Ok(())
}

fn sorted_owned(mut entries: Vec<CatalogEntry>) -> Result<Vec<CatalogEntry>, ValidationFailure> {
    for entry in &entries {
        require_name(entry)?;
    }
    entries.sort_by(|left, right| left.spec.name.cmp(&right.spec.name));
    for pair in entries.windows(2) {
        if pair[0].spec.name == pair[1].spec.name {
            return Err(ValidationFailure::DuplicateName(
                pair[0].spec.name.clone().unwrap_or_default(),
            ));
        }
    }
    for entry in &entries {
        validate_entry(entry)?;
    }
    Ok(entries)
}

fn sorted_refs(entries: &[CatalogEntry]) -> Result<Vec<&CatalogEntry>, ValidationFailure> {
    for entry in entries {
        require_name(entry)?;
    }
    let mut sorted: Vec<&CatalogEntry> = entries.iter().collect();
    sorted.sort_by(|left, right| left.spec.name.cmp(&right.spec.name));
    for pair in sorted.windows(2) {
        if pair[0].spec.name == pair[1].spec.name {
            return Err(ValidationFailure::DuplicateName(
                pair[0].spec.name.clone().unwrap_or_default(),
            ));
        }
    }
    for entry in &sorted {
        validate_entry(entry)?;
    }
    Ok(sorted)
}

fn create_parent_dirs(path: &Path) -> io::Result<()> {
    if path.as_os_str().is_empty() || path.exists() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        create_parent_dirs(parent)?;
    }
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => {
            // Persist each newly created ancestor entry too, before publishing
            // a catalog below it. Existing parent permissions remain untouched.
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            sync_directory(parent)
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn create_temporary(parent: &Path) -> io::Result<(PathBuf, File)> {
    let process = std::process::id();
    for _ in 0..TEMP_CREATE_ATTEMPTS {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!("{TEMP_PREFIX}{process}-{sequence}{TEMP_SUFFIX}"));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&path) {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not create a unique catalog temporary file",
    ))
}

fn write_and_commit(
    mut file: File,
    temporary: &Path,
    parent: &Path,
    target: &Path,
    bytes: &[u8],
) -> Result<(), CatalogSaveError> {
    file.write_all(bytes)
        .map_err(CatalogSaveError::NotCommitted)?;
    file.sync_all().map_err(CatalogSaveError::NotCommitted)?;
    #[cfg(test)]
    test_hooks::record_file_sync();
    #[cfg(test)]
    test_hooks::fault(test_hooks::FaultPoint::AfterFileSync)
        .map_err(CatalogSaveError::NotCommitted)?;
    // Close before replacing the target so the same code path works on
    // platforms that refuse to rename an open file.
    drop(file);
    fs::rename(temporary, target).map_err(CatalogSaveError::NotCommitted)?;
    #[cfg(test)]
    test_hooks::fault(test_hooks::FaultPoint::AfterRename)
        .map_err(CatalogSaveError::CommitUncertain)?;
    sync_directory(parent).map_err(CatalogSaveError::CommitUncertain)?;
    #[cfg(test)]
    test_hooks::record_parent_sync();
    Ok(())
}

fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

/// Test-only fault injection at the concrete file-sync/rename boundaries and
/// counters proving the production save path reached both syncs. Thread-local,
/// so parallel unit tests cannot interfere with each other.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::Cell;
    use std::io;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum FaultPoint {
        AfterFileSync = 1,
        AfterRename = 2,
        PanicAfterRename = 3,
    }

    thread_local! {
        static FAULT: Cell<u8> = const { Cell::new(0) };
        static FILE_SYNCS: Cell<u32> = const { Cell::new(0) };
        static PARENT_SYNCS: Cell<u32> = const { Cell::new(0) };
    }

    pub(crate) fn arm(point: FaultPoint) {
        FAULT.with(|fault| fault.set(point as u8));
    }

    pub(crate) fn disarm() {
        FAULT.with(|fault| fault.set(0));
    }

    pub(crate) fn fault(point: FaultPoint) -> io::Result<()> {
        if point == FaultPoint::AfterRename
            && FAULT.with(|fault| fault.get()) == FaultPoint::PanicAfterRename as u8
        {
            FAULT.with(|fault| fault.set(0));
            panic!("injected catalog panic after rename");
        }
        if FAULT.with(|fault| fault.get()) == point as u8 {
            FAULT.with(|fault| fault.set(0));
            return Err(io::Error::other("injected catalog fault"));
        }
        Ok(())
    }

    pub(crate) fn record_file_sync() {
        FILE_SYNCS.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn record_parent_sync() {
        PARENT_SYNCS.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn reset_counts() {
        FILE_SYNCS.with(|count| count.set(0));
        PARENT_SYNCS.with(|count| count.set(0));
    }

    pub(crate) fn sync_counts() -> (u32, u32) {
        (FILE_SYNCS.with(Cell::get), PARENT_SYNCS.with(Cell::get))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nanofaas_protocol::{ScalingConfig, ScalingStrategy};

    fn limits(max_functions: usize, max_bytes: usize) -> CatalogLimits {
        CatalogLimits {
            max_functions,
            max_bytes,
        }
    }

    struct TestDir {
        path: PathBuf,
    }

    impl TestDir {
        fn new() -> Self {
            static SEQUENCE: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "nanofaas-catalog-{}-{}",
                std::process::id(),
                SEQUENCE.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&path).expect("create test directory");
            Self { path }
        }

        fn join(&self, name: &str) -> PathBuf {
            self.path.join(name)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn spec(name: &str) -> FunctionSpec {
        FunctionSpec {
            name: Some(name.to_string()),
            image: Some("example:latest".to_string()),
            command: None,
            env: None,
            resources: None,
            timeout_ms: None,
            concurrency: None,
            queue_size: None,
            max_retries: None,
            endpoint_url: None,
            execution_mode: None,
            runtime_mode: None,
            runtime_command: None,
            scaling_config: None,
            image_pull_secrets: None,
            offload: None,
        }
    }

    fn external_entry(name: &str, endpoint: &str) -> CatalogEntry {
        let mut spec = spec(name);
        spec.endpoint_url = Some(endpoint.to_string());
        spec.execution_mode = Some(ExecutionMode::External);
        CatalogEntry::new(spec, None)
    }

    fn managed_entry(name: &str) -> CatalogEntry {
        let mut spec = spec(name);
        spec.execution_mode = Some(ExecutionMode::Deployment);
        spec.scaling_config = Some(ScalingConfig {
            strategy: Some(ScalingStrategy::Internal),
            min_replicas: Some(2),
            max_replicas: Some(5),
            metrics: None,
            concurrency_control: None,
        });
        let metadata = DeploymentMetadata::new(
            Some(ExecutionMode::Deployment),
            Some(ExecutionMode::Deployment),
            Some("k8s".to_string()),
            None,
            Some(format!("http://{name}/invoke")),
            Some(BTreeMap::from([(
                "deployment".to_string(),
                name.to_string(),
            )])),
            Some(3),
        )
        .expect("valid managed metadata");
        CatalogEntry::new(spec, Some(metadata))
    }

    fn write(path: &Path, contents: &str) {
        fs::write(path, contents).expect("write test catalog");
    }

    fn temp_files(dir: &Path) -> Vec<PathBuf> {
        fs::read_dir(dir)
            .expect("list test directory")
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(TEMP_PREFIX))
            })
            .collect()
    }

    #[test]
    fn missing_catalog_loads_empty() {
        let dir = TestDir::new();
        let catalog = Catalog::new(dir.join("missing.json"));
        assert_eq!(catalog.load(limits(8, 4096)).unwrap(), Vec::new());
    }

    #[test]
    fn roundtrip_is_deterministic_and_sorted_by_name() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        let entries = vec![
            external_entry("zulu", "http://z/invoke"),
            managed_entry("alpha"),
        ];

        catalog.save(&entries, limits(8, 16 * 1024)).unwrap();
        let loaded = catalog.load(limits(8, 16 * 1024)).unwrap();
        let names: Vec<_> = loaded
            .iter()
            .map(|entry| entry.spec.name.clone().unwrap())
            .collect();
        assert_eq!(names, vec!["alpha", "zulu"]);
        assert_eq!(loaded[0], managed_entry("alpha"));
        assert_eq!(loaded[1], external_entry("zulu", "http://z/invoke"));

        let first = fs::read(&path).unwrap();
        catalog.save(&loaded, limits(8, 16 * 1024)).unwrap();
        let second = fs::read(&path).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn catalog_save_and_load_preserve_env_insertion_order() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        let spec: FunctionSpec = serde_json::from_str(
            r#"{"name":"env-order","image":"unused","env":{"Z_BASE":"value","A_USE":"$(Z_BASE)","M_USE":"$(A_USE)"}}"#,
        )
        .expect("spec JSON");
        catalog
            .save(&[CatalogEntry::new(spec, None)], limits(8, 16 * 1024))
            .expect("save");

        let saved = fs::read_to_string(&path).expect("read saved catalog");
        let env_start = saved.find("\"env\":").expect("env field");
        let env = &saved[env_start..];
        let z = env.find("\"Z_BASE\"").expect("Z_BASE");
        let a = env.find("\"A_USE\"").expect("A_USE");
        let m = env.find("\"M_USE\"").expect("M_USE");
        assert!(z < a && a < m, "saved env order: {env}");

        let loaded = catalog.load(limits(8, 16 * 1024)).expect("load");
        assert_eq!(
            loaded[0]
                .spec
                .env
                .as_ref()
                .expect("loaded env")
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            ["Z_BASE", "A_USE", "M_USE"]
        );
    }

    #[test]
    fn catalog_save_and_load_preserve_nullable_image_pull_secrets() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        let spec: FunctionSpec = serde_json::from_str(
            r#"{"name":"pull","image":"unused","imagePullSecrets":[null,"","  secret  ","secret",null]}"#,
        )
        .expect("spec JSON");
        catalog
            .save(&[CatalogEntry::new(spec, None)], limits(8, 16 * 1024))
            .expect("save");

        let saved = fs::read_to_string(&path).expect("read saved catalog");
        assert!(
            saved.contains(r#""imagePullSecrets":[null,"","  secret  ","secret",null]"#),
            "saved catalog: {saved}"
        );

        let loaded = catalog.load(limits(8, 16 * 1024)).expect("load");
        assert_eq!(
            serde_json::to_value(&loaded[0].spec.image_pull_secrets).expect("loaded secrets"),
            serde_json::json!([null, "", "  secret  ", "secret", null])
        );
    }

    /// Historical Java experiment snapshot tracked at the pinned baseline.
    /// Exact source path/hash are in the contract manifest; this is not a
    /// fresh execution of that revision. Includes explicit nulls and objects.
    const JAVA_SNAPSHOT: &str = concat!(
        r#"{"schemaVersion":1,"functions":[{"spec":{"name":"p19-t3-false","image":"unused","#,
        r#""command":[],"env":{},"resources":null,"timeoutMs":5000,"concurrency":4,"#,
        r#""queueSize":8,"maxRetries":0,"endpointUrl":"http://127.0.0.1:18983/","#,
        r#""executionMode":"EXTERNAL","runtimeMode":null,"runtimeCommand":null,"#,
        r#""scalingConfig":null,"imagePullSecrets":null,"offload":null},"#,
        r#""deploymentMetadata":{"requestedExecutionMode":"EXTERNAL","#,
        r#""effectiveExecutionMode":"EXTERNAL","deploymentBackend":null,"#,
        r#""degradationReason":null,"effectiveEndpointUrl":"http://127.0.0.1:18983/","#,
        r#""deploymentObjects":{},"desiredReplicas":null}}]}"#
    );

    #[test]
    fn loads_and_rewrites_a_known_java_schema_one_snapshot_byte_for_byte() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(&path, JAVA_SNAPSHOT);
        let catalog = Catalog::new(&path);

        let loaded = catalog.load(limits(8, 4096)).unwrap();
        assert_eq!(loaded.len(), 1);
        let entry = &loaded[0];
        assert_eq!(entry.spec.name.as_deref(), Some("p19-t3-false"));
        assert_eq!(entry.spec.image.as_deref(), Some("unused"));
        assert_eq!(entry.spec.command.as_ref().map(Vec::len), Some(0));
        assert_eq!(entry.spec.env.as_ref().map(|env| env.len()), Some(0));
        assert_eq!(entry.spec.timeout_ms, Some(5000));
        assert_eq!(entry.spec.execution_mode, Some(ExecutionMode::External));
        assert_eq!(
            entry.deployment_metadata,
            DeploymentMetadata::new(
                Some(ExecutionMode::External),
                Some(ExecutionMode::External),
                None,
                None,
                Some("http://127.0.0.1:18983/".to_string()),
                None,
                None,
            )
            .unwrap()
        );

        catalog.save(&loaded, limits(8, 4096)).unwrap();
        assert_eq!(fs::read(&path).unwrap(), JAVA_SNAPSHOT.as_bytes());
    }

    #[test]
    fn rejects_duplicate_names_on_load_and_save() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[
                {"spec":{"name":"same","image":"example:latest"}},
                {"spec":{"name":"same","image":"example:latest"}}]}"#,
        );
        let catalog = Catalog::new(&path);
        assert!(matches!(
            catalog.load(limits(8, 4096)),
            Err(CatalogLoadError::DuplicateName(name)) if name == "same"
        ));

        let entries = vec![
            external_entry("same", "http://a"),
            external_entry("same", "http://b"),
        ];
        let before = fs::read(&path).unwrap();
        assert!(matches!(
            catalog.save(&entries, limits(8, 4096)),
            Err(CatalogSaveError::Rejected(CatalogRejection::DuplicateName(name)))
                if name == "same"
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    #[test]
    fn malformed_null_or_missing_required_data_fails_without_changing_the_file() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        let cases = [
            "not json",
            "",
            r#"{"functions":[]}"#,
            r#"{"schemaVersion":null,"functions":[]}"#,
            r#"{"schemaVersion":2,"functions":[]}"#,
            r#"{"schemaVersion":1}"#,
            r#"{"schemaVersion":1,"functions":null}"#,
            r#"{"schemaVersion":1,"functions":[null]}"#,
            r#"{"schemaVersion":1,"functions":[{}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":null}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a"}}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"","image":"x"}}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a","image":"x","bogus":1}}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a","image":"x"},"deploymentMetadata":{"desiredReplicas":-1}}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a","image":"x","executionMode":"EXTERNAL"},"deploymentMetadata":{"effectiveExecutionMode":"EXTERNAL","desiredReplicas":1}}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a","image":"x","resources":{"requests":{"cpu":-1}}}}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a","image":"x","resources":{"requests":{"cpu":2},"limits":{"cpu":1}}}}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a","image":"x","resources":{"limits":{"cpu":0.0001}}}}]}"#,
            r#"{"schemaVersion":1,"functions":[],"bogus":true}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a","image":"x"},"bogus":1}]}"#,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"a","image":"x"},"deploymentMetadata":{"bogus":1}}]}"#,
        ];

        for case in cases {
            write(&path, case);
            let before = fs::read(&path).unwrap();
            assert!(
                catalog.load(limits(8, 4096)).is_err(),
                "expected a load failure for {case:?}"
            );
            assert_eq!(
                fs::read(&path).unwrap(),
                before,
                "a failed load must not modify {case:?}"
            );
        }
    }

    #[test]
    fn read_limits_are_enforced_on_actual_bytes_not_metadata() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        catalog
            .save(&[external_entry("fn", "http://x")], limits(8, 4096))
            .unwrap();
        let bytes = fs::read(&path).unwrap();

        assert_eq!(
            catalog.load(limits(8, bytes.len())).unwrap().len(),
            1,
            "a file exactly at the byte limit must load"
        );
        assert!(matches!(
            catalog.load(limits(8, bytes.len() - 1)),
            Err(CatalogLoadError::TooLarge { limit }) if limit == bytes.len() - 1
        ));

        // Valid JSON followed by whitespace, one byte over the cap: the read is
        // bounded before parsing, so the extra byte cannot be ignored.
        let mut padded = bytes.clone();
        padded.push(b' ');
        fs::write(&path, &padded).unwrap();
        assert!(matches!(
            catalog.load(limits(8, bytes.len())),
            Err(CatalogLoadError::TooLarge { limit }) if limit == bytes.len()
        ));

        assert!(matches!(
            catalog.load(limits(8, 0)),
            Err(CatalogLoadError::InvalidLimits)
        ));
        assert!(matches!(
            catalog.load(limits(0, 4096)),
            Err(CatalogLoadError::InvalidLimits)
        ));
    }

    #[test]
    fn load_rejects_more_functions_than_the_count_limit() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[
                {"spec":{"name":"a","image":"x"}},
                {"spec":{"name":"b","image":"x"}},
                {"spec":{"name":"c","image":"x"}}]}"#,
        );
        let catalog = Catalog::new(&path);
        assert!(matches!(
            catalog.load(limits(2, 4096)),
            Err(CatalogLoadError::TooManyFunctions { found: 3, limit: 2 })
        ));
    }

    #[test]
    fn save_rejects_count_byte_and_zero_limits_before_replacing_the_target() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        catalog
            .save(&[external_entry("kept", "http://kept")], limits(8, 4096))
            .unwrap();
        let before = fs::read(&path).unwrap();

        let entries = vec![
            external_entry("one", "http://1"),
            external_entry("two", "http://2"),
            external_entry("three", "http://3"),
        ];
        assert!(matches!(
            catalog.save(&entries, limits(2, 4096)),
            Err(CatalogSaveError::Rejected(
                CatalogRejection::TooManyFunctions { found: 3, limit: 2 }
            ))
        ));
        assert_eq!(fs::read(&path).unwrap(), before);

        assert!(matches!(
            catalog.save(&entries, limits(8, 16)),
            Err(CatalogSaveError::Rejected(
                CatalogRejection::TooLarge { .. }
            ))
        ));
        assert_eq!(fs::read(&path).unwrap(), before);

        assert!(matches!(
            catalog.save(&entries, limits(8, 0)),
            Err(CatalogSaveError::Rejected(CatalogRejection::InvalidLimits))
        ));
        assert!(matches!(
            catalog.save(&entries, limits(0, 4096)),
            Err(CatalogSaveError::Rejected(CatalogRejection::InvalidLimits))
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    /// A rename cannot replace a non-empty directory, so the real filesystem
    /// rejects the commit after the temporary was written and synced.
    #[test]
    fn pre_rename_failure_preserves_the_existing_target_and_cleans_the_temporary() {
        let dir = TestDir::new();
        let target = dir.join("functions.json");
        let kept = target.join("kept");
        fs::create_dir_all(&target).unwrap();
        fs::write(&kept, "old catalog").unwrap();
        let catalog = Catalog::new(&target);

        let result = catalog.save(&[external_entry("fn", "http://x")], limits(8, 16 * 1024));
        assert!(matches!(result, Err(CatalogSaveError::NotCommitted(_))));
        assert_eq!(fs::read_to_string(&kept).unwrap(), "old catalog");
        assert!(
            temp_files(&dir.path).is_empty(),
            "temporary must be removed"
        );
        let names: Vec<_> = fs::read_dir(&dir.path)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("functions.json")]);
    }

    #[test]
    fn injected_file_sync_failure_is_not_committed_and_preserves_the_target() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        catalog
            .save(&[external_entry("old", "http://old")], limits(8, 4096))
            .unwrap();
        let before = fs::read(&path).unwrap();

        test_hooks::reset_counts();
        test_hooks::arm(test_hooks::FaultPoint::AfterFileSync);
        let result = catalog.save(&[external_entry("new", "http://new")], limits(8, 4096));
        test_hooks::disarm();

        assert!(matches!(result, Err(CatalogSaveError::NotCommitted(_))));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(temp_files(&dir.path).is_empty());
        assert_eq!(test_hooks::sync_counts(), (1, 0));
    }

    #[test]
    fn injected_parent_sync_failure_after_rename_is_commit_uncertain() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        catalog
            .save(&[external_entry("old", "http://old")], limits(8, 4096))
            .unwrap();

        test_hooks::reset_counts();
        test_hooks::arm(test_hooks::FaultPoint::AfterRename);
        let result = catalog.save(&[external_entry("new", "http://new")], limits(8, 4096));
        test_hooks::disarm();

        assert!(matches!(result, Err(CatalogSaveError::CommitUncertain(_))));
        // The rename already replaced the file; no rollback is attempted.
        let loaded = catalog.load(limits(8, 4096)).unwrap();
        assert_eq!(loaded[0].spec.name.as_deref(), Some("new"));
        assert!(temp_files(&dir.path).is_empty());
        assert_eq!(test_hooks::sync_counts(), (1, 0));
    }

    #[test]
    fn successful_save_reaches_both_file_and_parent_sync() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        test_hooks::reset_counts();
        catalog
            .save(&[external_entry("fn", "http://x")], limits(8, 4096))
            .unwrap();
        assert_eq!(test_hooks::sync_counts(), (1, 1));
        assert!(temp_files(&dir.path).is_empty());
    }

    #[test]
    fn interrupted_stray_temporaries_are_ignored_and_never_become_the_catalog() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        catalog
            .save(&[external_entry("fn", "http://x")], limits(8, 4096))
            .unwrap();
        let stray = dir.join(".functions-999999-0.json.tmp");
        fs::write(&stray, "not a catalog").unwrap();

        let loaded = catalog.load(limits(8, 4096)).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].spec.name.as_deref(), Some("fn"));
        assert_eq!(fs::read_to_string(&stray).unwrap(), "not a catalog");
    }

    #[test]
    fn missing_parents_are_created_and_only_new_directories_are_hardened() {
        let dir = TestDir::new();
        let nested = dir.join("owned").join("nested");
        let path = nested.join("functions.json");
        let catalog = Catalog::new(&path);
        catalog
            .save(&[external_entry("fn", "http://x")], limits(8, 4096))
            .unwrap();
        assert_eq!(catalog.load(limits(8, 4096)).unwrap().len(), 1);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&nested).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn existing_parent_permissions_are_not_changed() {
        let dir = TestDir::new();
        let parent = dir.join("chosen");
        fs::create_dir(&parent).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let path = parent.join("functions.json");
        Catalog::new(&path)
            .save(&[external_entry("fn", "http://x")], limits(8, 4096))
            .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&parent).unwrap().permissions().mode() & 0o777,
                0o755
            );
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn missing_metadata_gets_java_non_managed_defaults_without_mode_conversion() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"external","image":"x",
                "executionMode":"EXTERNAL","endpointUrl":"http://external/invoke"}}]}"#,
        );
        let catalog = Catalog::new(&path);
        let loaded = catalog.load(limits(8, 4096)).unwrap();
        let entry = &loaded[0];
        assert_eq!(
            entry.deployment_metadata,
            DeploymentMetadata::non_managed(
                Some(ExecutionMode::External),
                Some("http://external/invoke".to_string())
            )
        );
        assert_eq!(entry.deployment_metadata.desired_replicas, None);

        // A null mode stays null rather than being resolved to DEPLOYMENT.
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"unspecified","image":"x"}}]}"#,
        );
        let loaded = catalog.load(limits(8, 4096)).unwrap();
        assert_eq!(loaded[0].spec.execution_mode, None);
        assert_eq!(loaded[0].deployment_metadata.requested_execution_mode, None);
        assert_eq!(loaded[0].deployment_metadata.effective_execution_mode, None);
        assert_eq!(loaded[0].deployment_metadata.desired_replicas, None);
    }

    #[test]
    fn deployment_metadata_defaults_and_full_recovery_fields_roundtrip() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[
                {"spec":{"name":"scaled","image":"x","executionMode":"DEPLOYMENT",
                  "scalingConfig":{"minReplicas":2}}},
                {"spec":{"name":"plain","image":"x","executionMode":"DEPLOYMENT"}}]}"#,
        );
        let catalog = Catalog::new(&path);
        let loaded = catalog.load(limits(8, 4096)).unwrap();
        let scaled = loaded
            .iter()
            .find(|entry| entry.spec.name.as_deref() == Some("scaled"))
            .unwrap();
        assert_eq!(scaled.deployment_metadata.desired_replicas, Some(2));
        let plain = loaded
            .iter()
            .find(|entry| entry.spec.name.as_deref() == Some("plain"))
            .unwrap();
        assert_eq!(plain.deployment_metadata.desired_replicas, Some(1));

        // A managed record keeps every recovery field and is not converted to
        // EXTERNAL, even though this runtime cannot dispatch DEPLOYMENT yet.
        let managed = managed_entry("managed");
        catalog
            .save(std::slice::from_ref(&managed), limits(8, 4096))
            .unwrap();
        let reloaded = catalog.load(limits(8, 4096)).unwrap();
        assert_eq!(reloaded, vec![managed]);
        assert_eq!(
            reloaded[0].deployment_metadata.effective_execution_mode,
            Some(ExecutionMode::Deployment)
        );
        assert_eq!(
            reloaded[0]
                .deployment_metadata
                .deployment_backend
                .as_deref(),
            Some("k8s")
        );
        assert_eq!(reloaded[0].deployment_metadata.desired_replicas, Some(3));
        assert_eq!(
            reloaded[0]
                .deployment_metadata
                .deployment_objects
                .get("deployment")
                .map(String::as_str),
            Some("managed")
        );
    }

    #[test]
    fn null_deployment_objects_become_empty_and_are_written_as_an_object() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"m","image":"x",
              "executionMode":"DEPLOYMENT"},"deploymentMetadata":{
              "requestedExecutionMode":"DEPLOYMENT","effectiveExecutionMode":"DEPLOYMENT",
              "deploymentBackend":"k8s","degradationReason":"degraded",
              "effectiveEndpointUrl":"http://m","deploymentObjects":null,
              "desiredReplicas":0}}]}"#,
        );
        let catalog = Catalog::new(&path);
        let loaded = catalog.load(limits(8, 4096)).unwrap();
        assert!(loaded[0].deployment_metadata.deployment_objects.is_empty());
        assert_eq!(loaded[0].deployment_metadata.desired_replicas, Some(0));
        assert_eq!(
            loaded[0].deployment_metadata.degradation_reason.as_deref(),
            Some("degraded")
        );
        catalog.save(&loaded, limits(8, 4096)).unwrap();
        let encoded = fs::read_to_string(&path).unwrap();
        assert!(encoded.contains(r#""deploymentObjects":{}"#));
        assert!(!encoded.contains(r#""deploymentObjects":null"#));
    }

    #[test]
    fn arbitrary_precision_resources_and_legacy_validation_flag_survive_load() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        // Java's @Digits(integer = 9, fraction = 3) accepts 0.050 and keeps the
        // BigDecimal lexeme, including the trailing zero. serde_json's
        // arbitrary_precision feature must preserve it, not re-encode 0.05.
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"legacy","image":"x",
              "resources":{"requests":{"cpu":0.050,"memoryMiB":128},
              "limits":{"cpu":1,"memoryMiB":256},"requestWithinLimit":false}}}]}"#,
        );
        let catalog = Catalog::new(&path);
        let loaded = catalog.load(limits(8, 4096)).unwrap();
        assert_eq!(loaded.len(), 1);
        let cpu = loaded[0]
            .spec
            .resources
            .as_ref()
            .and_then(|resources| resources.requests.as_ref())
            .and_then(|quantity| quantity.cpu.as_ref())
            .map(serde_json::Number::as_str);
        assert_eq!(cpu, Some("0.050"));

        catalog.save(&loaded, limits(8, 4096)).unwrap();
        let encoded = fs::read_to_string(&path).unwrap();
        assert!(encoded.contains("0.050"));
        assert!(!encoded.contains("requestWithinLimit"));
    }

    #[test]
    fn legacy_true_flag_does_not_bypass_catalog_resource_validation() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"invalid","image":"x",
              "resources":{"requests":{"cpu":2,"memoryMiB":512},
              "limits":{"cpu":1,"memoryMiB":256},"requestWithinLimit":true}}}]}"#,
        );
        let catalog = Catalog::new(&path);
        assert!(matches!(
            catalog.load(limits(8, 4096)),
            Err(CatalogLoadError::InvalidFunction { name, .. }) if name == "invalid"
        ));
    }

    #[test]
    fn local_and_deployment_records_are_accepted_as_schema_modes() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let mut local = spec("local");
        local.execution_mode = Some(ExecutionMode::Local);
        let local = CatalogEntry::new(local, None);
        let catalog = Catalog::new(&path);

        catalog
            .save(&[local.clone(), managed_entry("managed")], limits(8, 4096))
            .unwrap();
        let loaded = catalog.load(limits(8, 4096)).unwrap();
        assert_eq!(
            loaded
                .iter()
                .find(|entry| entry.spec.name.as_deref() == Some("local"))
                .map(|entry| entry.deployment_metadata.effective_execution_mode),
            Some(Some(ExecutionMode::Local))
        );
        assert_eq!(
            loaded
                .iter()
                .find(|entry| entry.spec.name.as_deref() == Some("managed"))
                .map(|entry| entry.deployment_metadata.effective_execution_mode),
            Some(Some(ExecutionMode::Deployment))
        );
    }
}
