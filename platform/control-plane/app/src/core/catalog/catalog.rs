//! Bounded durable catalog format and atomic filesystem storage (M2 Task 4a).
//!
//! This module is deliberately storage-only: it does not start a catalog, wire
//! configuration, mutate a live registry, interpret a provider or dispatch work.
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
//! and desired replicas. Unknown modes fail decoding before publication. A managed
//! record without its provider is retained in an explicitly unavailable state.
//!
//! Java constructor/default semantics are preserved on load: a missing or null
//! `deploymentMetadata` becomes `nonManaged(spec.executionMode, spec.endpointUrl)`;
//! null `deploymentObjects` becomes `{}`; and an effective DEPLOYMENT record with
//! no `desiredReplicas` defaults to `max(0, scaling.minReplicas)` or `1`.
//! Resource settings contain only requests and limits.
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

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use nanofaas_execution_runtime::resource_limits::with_limits;
use nanofaas_protocol::{ExecutionMode, FunctionSpec, ResourceQuantity};
use serde::Serialize;
#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    feature = "container-deployment-provider",
    feature = "containerd-backend"
))]
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
#[cfg(test)]
use std::fs;
use std::fs::File;
use std::io::{self, Read};
use std::path::PathBuf;
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

/// The only catalog schema this build understands, matching Java's `SCHEMA`.

const TEMP_PREFIX: &str = ".functions-";
const TEMP_SUFFIX: &str = ".json.tmp";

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

    /// The spec a deployment backend must enforce: the declared one with the
    /// limits set since. `spec` stays what the user registered.
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend"
    ))]
    pub(crate) fn effective_spec(&self) -> Cow<'_, FunctionSpec> {
        let Some(limits) = self.deployment_metadata.desired_limits() else {
            return Cow::Borrowed(&self.spec);
        };
        let resources = with_limits(self.spec.resources.as_ref(), &limits)
            .expect("the desired limits are validated before they are kept");
        Cow::Owned(FunctionSpec {
            resources: Some(resources),
            ..self.spec.clone()
        })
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
    /// The CPU limit set on the running function, or `None` while the declared
    /// one applies. Left out when absent: a control plane from before this
    /// field refuses it even when it is null.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) desired_cpu: Option<serde_json::Number>,
    /// The same for the memory limit.
    #[serde(rename = "desiredMemoryMiB", skip_serializing_if = "Option::is_none")]
    pub(crate) desired_memory_mib: Option<i32>,
}

impl DeploymentMetadata {
    /// The limits set on the running function, or `None` while the declared ones apply.
    pub(crate) fn desired_limits(&self) -> Option<ResourceQuantity> {
        (self.desired_cpu.is_some() || self.desired_memory_mib.is_some()).then(|| {
            ResourceQuantity {
                cpu: self.desired_cpu.clone(),
                memory_mib: self.desired_memory_mib,
            }
        })
    }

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
            desired_cpu: None,
            desired_memory_mib: None,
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
            desired_cpu: None,
            desired_memory_mib: None,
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
        crate::catalog_codec::decode_snapshot(&bytes, limits)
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
        let bytes = crate::catalog_codec::encode_snapshot(functions, limits)
            .map_err(CatalogSaveError::Rejected)?;
        self.write_atomically(&bytes)
    }

    fn write_atomically(&self, bytes: &[u8]) -> Result<(), CatalogSaveError> {
        crate::atomic_file::replace(&self.path, bytes, TEMP_PREFIX, TEMP_SUFFIX).map_err(|error| {
            match error {
                crate::atomic_file::ReplaceError::NotCommitted(error) => {
                    CatalogSaveError::NotCommitted(error)
                }
                crate::atomic_file::ReplaceError::CommitUncertain(error) => {
                    CatalogSaveError::CommitUncertain(error)
                }
            }
        })
    }
}

#[cfg(test)]
use crate::catalog_codec::serialize_bounded;

#[cfg(test)]
#[path = "../../../tests/support/catalog_encoding_review.rs"]
mod encoding_review;

#[cfg(test)]
pub(crate) use crate::atomic_file::test_hooks;

#[cfg(test)]
mod tests {
    use super::*;
    use nanofaas_protocol::{ScalingConfig, ScalingStrategy};
    use std::path::Path;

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
        let document: serde_json::Value = serde_json::from_slice(&first).unwrap();
        assert_eq!(document["schemaVersion"], 1);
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
    fn rejects_catalog_timeout_above_limit_on_load() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(&path, &JAVA_SNAPSHOT.replace("5000", "300001"));
        assert!(matches!(
            Catalog::new(&path).load(limits(8, 4096)),
            Err(CatalogLoadError::InvalidFunction { details, .. })
                if details == ["timeoutMs: must be less than or equal to 300000"]
        ));
    }

    #[test]
    fn catalog_timeout_limit_is_inclusive_on_load_and_save() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        let limits = limits(8, 4096);
        write(&path, &JAVA_SNAPSHOT.replace("5000", "300000"));
        let mut entries = catalog.load(limits).unwrap();
        assert_eq!(entries[0].spec.timeout_ms, Some(300_000));
        catalog.save(&entries, limits).unwrap();
        entries[0].spec.timeout_ms = Some(300_001);
        let expected = ["timeoutMs: must be less than or equal to 300000"];
        assert!(matches!(
            catalog.save(&entries, limits),
            Err(CatalogSaveError::Rejected(CatalogRejection::InvalidFunction { details, .. }))
                if details == expected
        ));
        assert_eq!(
            catalog.load(limits).unwrap()[0].spec.timeout_ms,
            Some(300_000)
        );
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
    fn invalid_function_on_save_preserves_the_previous_catalog() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        let limits = limits(8, 4096);
        let original = [external_entry("kept", "http://kept/invoke")];
        catalog.save(&original, limits).unwrap();
        let before = fs::read(&path).unwrap();

        let invalid = external_entry("", "http://invalid/invoke");
        assert!(matches!(
            catalog.save(&[invalid], limits),
            Err(CatalogSaveError::Rejected(CatalogRejection::InvalidFunction { name, .. }))
                if name.is_empty()
        ));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(catalog.load(limits).unwrap(), original);
    }

    #[test]
    fn unreadable_catalog_path_is_an_io_failure() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        fs::create_dir(&path).unwrap();
        assert!(matches!(
            Catalog::new(&path).load(limits(8, 4096)),
            Err(CatalogLoadError::Io(_))
        ));
        assert!(path.is_dir());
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
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"unknown","image":"example:latest","resources":{"requests":{"cpu":0.05,"memoryMiB":128},"limit":{}}}}]}"#,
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

    /// The bytes Java writes for a function whose limits were changed.
    const RESIZED_SNAPSHOT: &str = r#"{"schemaVersion":1,"functions":[{"spec":{"name":"resized","image":"img","resources":{"requests":{"cpu":1.0,"memoryMiB":256},"limits":{"cpu":1.0,"memoryMiB":256}},"executionMode":"DEPLOYMENT"},"deploymentMetadata":{"requestedExecutionMode":"DEPLOYMENT","effectiveExecutionMode":"DEPLOYMENT","deploymentBackend":"k8s","degradationReason":null,"effectiveEndpointUrl":null,"deploymentObjects":{},"desiredReplicas":1,"desiredCpu":2.5,"desiredMemoryMiB":512}}]}"#;

    #[test]
    fn changed_limits_are_kept_apart_from_the_declared_spec() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(&path, RESIZED_SNAPSHOT);
        let catalog = Catalog::new(&path);
        let loaded = catalog.load(limits(8, 4096)).unwrap();
        let entry = &loaded[0];
        let resources = |spec: &FunctionSpec| {
            let resources = spec.resources.clone().unwrap();
            // Declared equal to its limit, a request moves with it.
            assert_eq!(resources.requests, resources.limits);
            serde_json::to_string(&resources.limits).unwrap()
        };
        assert_eq!(resources(&entry.spec), r#"{"cpu":1.0,"memoryMiB":256}"#);
        assert_eq!(
            resources(&entry.effective_spec()),
            r#"{"cpu":2.5,"memoryMiB":512}"#
        );

        catalog.save(&loaded, limits(8, 4096)).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let metadata = &saved["functions"][0]["deploymentMetadata"];
        assert_eq!(metadata["desiredCpu"], serde_json::json!(2.5));
        assert_eq!(metadata["desiredMemoryMiB"], serde_json::json!(512));
        assert_eq!(catalog.load(limits(8, 4096)).unwrap(), loaded);

        // Written by a build that could change the CPU only.
        write(
            &path,
            &RESIZED_SNAPSHOT.replace(r#","desiredMemoryMiB":512"#, ""),
        );
        let older = catalog.load(limits(8, 4096)).unwrap();
        assert_eq!(
            resources(&older[0].effective_spec()),
            r#"{"cpu":2.5,"memoryMiB":256}"#
        );

        catalog
            .save(&[managed_entry("same")], limits(8, 4096))
            .unwrap();
        let saved = fs::read_to_string(&path).unwrap();
        assert!(
            !saved.contains("desiredCpu") && !saved.contains("desiredMemoryMiB"),
            "older builds refuse it: {saved}"
        );
    }

    #[test]
    fn changed_limits_must_fit_the_function() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        let catalog = Catalog::new(&path);
        const MISFIT: &str = "the desired limits do not fit the declared resources";
        for (changed, expected) in [
            (
                RESIZED_SNAPSHOT
                    .replace(
                        r#""effectiveExecutionMode":"DEPLOYMENT""#,
                        r#""effectiveExecutionMode":"EXTERNAL""#,
                    )
                    .replace(r#""desiredReplicas":1"#, r#""desiredReplicas":null"#),
                "desired limits are only valid for DEPLOYMENT mode",
            ),
            (
                RESIZED_SNAPSHOT.replace(r#""desiredCpu":2.5"#, r#""desiredCpu":0"#),
                MISFIT,
            ),
            (
                RESIZED_SNAPSHOT.replace(r#""limits":{"cpu":1.0"#, r#""limits":{"cpu":null"#),
                MISFIT,
            ),
            (
                RESIZED_SNAPSHOT.replace(r#""desiredMemoryMiB":512"#, r#""desiredMemoryMiB":-1"#),
                MISFIT,
            ),
        ] {
            write(&path, &changed);
            assert!(
                matches!(
                    catalog.load(limits(8, 4096)),
                    Err(CatalogLoadError::InvalidMetadata { reason, .. }) if reason == expected
                ),
                "{expected}: {:?}",
                catalog.load(limits(8, 4096))
            );
        }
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
    fn arbitrary_precision_resources_survive_load() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        // Java's @Digits(integer = 9, fraction = 3) accepts 0.050 and keeps the
        // BigDecimal lexeme, including the trailing zero. serde_json's
        // arbitrary_precision feature must preserve it, not re-encode 0.05.
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"legacy","image":"x",
              "resources":{"requests":{"cpu":0.050,"memoryMiB":128},
              "limits":{"cpu":1,"memoryMiB":256}}}}]}"#,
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
        let restarted = Catalog::new(&path).load(limits(8, 4096)).unwrap();
        assert_eq!(restarted, loaded);
    }

    #[test]
    fn rejects_requests_exceeding_limits_on_load() {
        let dir = TestDir::new();
        let path = dir.join("functions.json");
        write(
            &path,
            r#"{"schemaVersion":1,"functions":[{"spec":{"name":"invalid","image":"x",
              "resources":{"requests":{"cpu":2,"memoryMiB":512},
              "limits":{"cpu":1,"memoryMiB":256}}}}]}"#,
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
        local.execution_mode = Some(ExecutionMode::Echo);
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
            Some(Some(ExecutionMode::Echo))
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
