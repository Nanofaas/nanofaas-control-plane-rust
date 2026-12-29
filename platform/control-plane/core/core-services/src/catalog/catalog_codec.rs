//! Durable catalog format, independent of file I/O and registry publication.

use std::collections::BTreeMap;
use std::fmt;

use nanofaas_protocol::{ExecutionMode, FunctionSpec};
use serde::de::{DeserializeSeed, Error as DeError, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};

use crate::catalog::{
    CatalogEntry, CatalogLimits, CatalogLoadError, CatalogRejection, DeploymentMetadata,
};
use crate::java_text::java_is_blank;
use crate::resolve::validate_spec;

const SCHEMA_VERSION: i32 = 1;

pub(crate) fn decode_snapshot(
    bytes: &[u8],
    limits: CatalogLimits,
) -> Result<Vec<CatalogEntry>, CatalogLoadError> {
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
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

pub(crate) fn encode_snapshot(
    entries: &[CatalogEntry],
    limits: CatalogLimits,
) -> Result<Vec<u8>, CatalogRejection> {
    if entries.len() > limits.max_functions {
        return Err(CatalogRejection::TooManyFunctions {
            found: entries.len(),
            limit: limits.max_functions,
        });
    }
    let sorted = sorted_refs(entries).map_err(CatalogRejection::from)?;
    let snapshot = SnapshotRef {
        schema_version: SCHEMA_VERSION,
        functions: &sorted,
    };
    serialize_bounded(&snapshot, limits.max_bytes)
}

pub(super) fn serialize_bounded(
    value: &impl Serialize,
    limit: usize,
) -> Result<Vec<u8>, CatalogRejection> {
    use crate::bounded_json::JsonEncodeError;

    crate::bounded_json::serialize_json_bounded(value, limit).map_err(|error| match error {
        JsonEncodeError::TooLarge { limit } => CatalogRejection::TooLarge { limit },
        JsonEncodeError::Serialize(error) => CatalogRejection::Serialize(error),
    })
}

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
    desired_cpu: Option<serde_json::Number>,
    #[serde(rename = "desiredMemoryMiB")]
    desired_memory_mib: Option<i32>,
}

impl RawEntry {
    fn into_entry(self) -> Result<CatalogEntry, CatalogLoadError> {
        let spec = self.spec.ok_or_else(|| CatalogLoadError::InvalidFunction {
            name: String::new(),
            details: vec!["spec is required".to_string()],
        })?;
        let metadata = match self.deployment_metadata {
            None => None,
            Some(raw) => Some(DeploymentMetadata {
                desired_cpu: raw.desired_cpu,
                desired_memory_mib: raw.desired_memory_mib,
                ..DeploymentMetadata::new(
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
                })?
            }),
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
    validate_metadata(name, &entry.deployment_metadata)?;
    validate_desired_limits(entry).map_err(|reason| ValidationFailure::InvalidMetadata {
        name: name.to_string(),
        reason,
    })
}

fn validate_desired_limits(entry: &CatalogEntry) -> Result<(), &'static str> {
    let Some(_limits) = entry.deployment_metadata.desired_limits() else {
        return Ok(());
    };
    if entry.deployment_metadata.effective_execution_mode != Some(ExecutionMode::Deployment) {
        return Err("desired limits are only valid for DEPLOYMENT mode");
    }
    // A build without managed providers keeps the values and never applies them.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    nanofaas_execution_runtime::resource_limits::with_limits(
        entry.spec.resources.as_ref(),
        &_limits,
    )
    .map_err(|_| "the desired limits do not fit the declared resources")?;
    Ok(())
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
