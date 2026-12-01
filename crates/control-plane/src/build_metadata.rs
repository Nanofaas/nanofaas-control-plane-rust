//! Optional `build-metadata` module.
//!
//! `GET /modules/build-metadata` reports the build and runtime identity of this
//! binary. The wire shape follows the pinned Java `BuildMetadata` record: every
//! field is present and absent or unknown values are JSON `null`, never omitted.
//! JVM-only fields stay null; no Docker or Kubernetes API is queried.
//!
//! Identity comes from explicit compile-time environment values supplied by
//! `xtask`. A direct Cargo build without them reports `revision`, `dirty` and
//! `modules` as null rather than guessing a git revision or a clean tree.

use axum::Json;
use serde::Serialize;
use std::sync::LazyLock;

/// Actual Cargo profile and optimization level, written by `build.rs`.
mod profile {
    include!(concat!(env!("OUT_DIR"), "/build_profile.rs"));
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildMetadata {
    pub version: Option<String>,
    pub revision: Option<String>,
    pub dirty: Option<bool>,
    pub modules: Option<Vec<String>>,
    pub build: Build,
    pub runtime: Runtime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Build {
    pub r#type: String,
    pub variant: Option<String>,
    pub optimization: Option<String>,
    pub base_images: BaseImages,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BaseImages {
    pub builder: Option<String>,
    pub runtime: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Runtime {
    pub architecture: Option<String>,
    pub kernel_version: Option<String>,
    pub java_version: Option<String>,
    pub vm: Option<String>,
    pub garbage_collectors: Option<Vec<String>>,
}

/// Raw inputs, kept separate so the parsing and normalization rules can be
/// tested without depending on the live environment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetadataSources {
    pub version: Option<String>,
    pub revision: Option<String>,
    pub dirty_raw: Option<String>,
    pub modules_raw: Option<String>,
    pub profile: Option<String>,
    pub opt_level: Option<String>,
    pub architecture: Option<String>,
    pub kernel_version: Option<String>,
}

impl MetadataSources {
    /// Values embedded at compile time. `xtask` supplies revision, dirty state
    /// and modules; Cargo supplies the actual profile and optimization level;
    /// the host supplies architecture and kernel release.
    pub fn from_build_and_runtime() -> Self {
        Self {
            version: Some(env!("CARGO_PKG_VERSION").to_string()),
            revision: option_env!("NANOFAAS_BUILD_REVISION").map(str::to_string),
            dirty_raw: option_env!("NANOFAAS_BUILD_DIRTY").map(str::to_string),
            modules_raw: option_env!("NANOFAAS_BUILD_MODULES").map(str::to_string),
            profile: profile::PROFILE.map(str::to_string),
            opt_level: profile::OPT_LEVEL.map(str::to_string),
            architecture: Some(std::env::consts::ARCH.to_string()),
            kernel_version: read_kernel_version(),
        }
    }
}

impl BuildMetadata {
    pub fn from_sources(sources: MetadataSources) -> Self {
        Self {
            version: null_if_blank(sources.version),
            revision: null_if_blank(sources.revision),
            dirty: parse_dirty(sources.dirty_raw.as_deref()),
            modules: parse_modules(sources.modules_raw.as_deref()),
            build: Build {
                r#type: "rust".to_string(),
                variant: null_if_blank(sources.profile),
                optimization: null_if_blank(sources.opt_level),
                base_images: BaseImages {
                    builder: None,
                    runtime: None,
                },
            },
            runtime: Runtime {
                architecture: normalize_architecture(sources.architecture.as_deref()),
                kernel_version: null_if_blank(sources.kernel_version),
                java_version: None,
                vm: None,
                garbage_collectors: None,
            },
        }
    }
}

static METADATA: LazyLock<BuildMetadata> =
    LazyLock::new(|| BuildMetadata::from_sources(MetadataSources::from_build_and_runtime()));

/// Resolve once at first use, like the Java provider; every call returns the
/// same immutable instance.
pub fn metadata() -> &'static BuildMetadata {
    &METADATA
}

pub async fn describe() -> Json<BuildMetadata> {
    Json(metadata().clone())
}

fn null_if_blank(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.trim().is_empty())
}

/// `null` is the third state: the build did not say. Reporting `false` for a
/// missing or malformed flag would claim a clean tree nobody verified.
fn parse_dirty(raw: Option<&str>) -> Option<bool> {
    let raw = raw?;
    if raw.trim().is_empty() {
        return None;
    }
    if raw.eq_ignore_ascii_case("true") {
        Some(true)
    } else if raw.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

/// `null` distinguishes "the build recorded no module list" from an empty list.
/// A module-free build is not possible for this endpoint because the module
/// feature is itself required for the endpoint to exist.
fn parse_modules(raw: Option<&str>) -> Option<Vec<String>> {
    let raw = raw?;
    if raw.trim().is_empty() {
        return None;
    }
    let mut modules: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect();
    if modules.is_empty() {
        return None;
    }
    modules.sort();
    Some(modules)
}

fn normalize_architecture(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    match raw.to_ascii_lowercase().as_str() {
        "aarch64" | "arm64" => Some("arm64".to_string()),
        "amd64" | "x86_64" | "x64" => Some("x86_64".to_string()),
        _ => None,
    }
}

/// The actual Linux kernel release, when available. Never queried from Docker
/// or Kubernetes; this is the local `/proc` view of the running host.
fn read_kernel_version() -> Option<String> {
    std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn empty_sources() -> MetadataSources {
        MetadataSources::default()
    }

    fn fixed_sources() -> MetadataSources {
        MetadataSources {
            version: Some("0.1.0".to_string()),
            revision: Some("a".repeat(40)),
            dirty_raw: Some("false".to_string()),
            modules_raw: Some("sync-queue,async-queue,build-metadata".to_string()),
            profile: Some("release".to_string()),
            opt_level: Some("3".to_string()),
            architecture: Some("aarch64".to_string()),
            kernel_version: Some("6.8.0-52-generic".to_string()),
        }
    }

    #[test]
    fn empty_sources_produce_the_java_null_shape() {
        let metadata = BuildMetadata::from_sources(empty_sources());
        assert_eq!(metadata.version, None);
        assert_eq!(metadata.revision, None);
        assert_eq!(metadata.dirty, None);
        assert_eq!(metadata.modules, None);
        assert_eq!(metadata.build.r#type, "rust");
        assert_eq!(metadata.build.variant, None);
        assert_eq!(metadata.build.optimization, None);
        assert_eq!(metadata.build.base_images.builder, None);
        assert_eq!(metadata.build.base_images.runtime, None);
        assert_eq!(metadata.runtime.architecture, None);
        assert_eq!(metadata.runtime.kernel_version, None);
        assert_eq!(metadata.runtime.java_version, None);
        assert_eq!(metadata.runtime.vm, None);
        assert_eq!(metadata.runtime.garbage_collectors, None);
    }

    #[test]
    fn fixed_sources_serialize_exact_field_names_and_values() {
        let metadata = BuildMetadata::from_sources(fixed_sources());
        assert_eq!(metadata.version.as_deref(), Some("0.1.0"));
        assert_eq!(metadata.revision.as_deref(), Some("a".repeat(40).as_str()));
        assert_eq!(metadata.dirty, Some(false));
        assert_eq!(
            metadata.modules,
            Some(vec![
                "async-queue".to_string(),
                "build-metadata".to_string(),
                "sync-queue".to_string()
            ])
        );
        assert_eq!(metadata.build.r#type, "rust");
        assert_eq!(metadata.build.variant.as_deref(), Some("release"));
        assert_eq!(metadata.build.optimization.as_deref(), Some("3"));
        assert_eq!(metadata.build.base_images.builder, None);
        assert_eq!(metadata.build.base_images.runtime, None);
        assert_eq!(metadata.runtime.architecture.as_deref(), Some("arm64"));
        assert_eq!(
            metadata.runtime.kernel_version.as_deref(),
            Some("6.8.0-52-generic")
        );
        assert_eq!(metadata.runtime.java_version, None);
        assert_eq!(metadata.runtime.vm, None);
        assert_eq!(metadata.runtime.garbage_collectors, None);

        let value: Value = serde_json::to_value(&metadata).unwrap();
        assert_eq!(
            value,
            json!({
                "version": "0.1.0",
                "revision": "a".repeat(40),
                "dirty": false,
                "modules": ["async-queue", "build-metadata", "sync-queue"],
                "build": {
                    "type": "rust",
                    "variant": "release",
                    "optimization": "3",
                    "baseImages": {"builder": null, "runtime": null}
                },
                "runtime": {
                    "architecture": "arm64",
                    "kernelVersion": "6.8.0-52-generic",
                    "javaVersion": null,
                    "vm": null,
                    "garbageCollectors": null
                }
            })
        );
    }

    #[test]
    fn missing_values_are_serialized_as_null_not_omitted() {
        let value = serde_json::to_value(BuildMetadata::from_sources(empty_sources())).unwrap();
        for pointer in [
            "/version",
            "/revision",
            "/dirty",
            "/modules",
            "/build/variant",
            "/build/optimization",
            "/build/baseImages/builder",
            "/build/baseImages/runtime",
            "/runtime/architecture",
            "/runtime/kernelVersion",
            "/runtime/javaVersion",
            "/runtime/vm",
            "/runtime/garbageCollectors",
        ] {
            assert_eq!(value.pointer(pointer), Some(&Value::Null), "{pointer}");
        }
        assert_eq!(value.pointer("/build/type"), Some(&json!("rust")));
    }

    #[test]
    fn dirty_parsing_keeps_unknown_as_null() {
        assert_eq!(parse_dirty(None), None);
        assert_eq!(parse_dirty(Some("")), None);
        assert_eq!(parse_dirty(Some("  ")), None);
        assert_eq!(parse_dirty(Some("maybe")), None);
        assert_eq!(parse_dirty(Some("true")), Some(true));
        assert_eq!(parse_dirty(Some("TRUE")), Some(true));
        assert_eq!(parse_dirty(Some("false")), Some(false));
        assert_eq!(parse_dirty(Some("False")), Some(false));
    }

    #[test]
    fn modules_parsing_sorts_and_keeps_unknown_as_null() {
        assert_eq!(parse_modules(None), None);
        assert_eq!(parse_modules(Some("")), None);
        assert_eq!(parse_modules(Some(" , ")), None);
        assert_eq!(
            parse_modules(Some("sync-queue, async-queue, build-metadata")),
            Some(vec![
                "async-queue".to_string(),
                "build-metadata".to_string(),
                "sync-queue".to_string()
            ])
        );
    }

    #[test]
    fn architecture_normalization_matches_the_java_rules() {
        for (raw, expected) in [
            (Some("aarch64"), Some("arm64")),
            (Some("arm64"), Some("arm64")),
            (Some("amd64"), Some("x86_64")),
            (Some("x86_64"), Some("x86_64")),
            (Some("x64"), Some("x86_64")),
            (Some("sparc"), None),
            (None, None),
        ] {
            assert_eq!(
                normalize_architecture(raw),
                expected.map(str::to_string),
                "{raw:?}"
            );
        }
    }

    #[test]
    fn embedded_identity_agrees_with_the_artifact_manifest_subset() {
        let manifest: Value = json!({
            "schemaVersion": 1,
            "requestedModules": ["build-metadata"],
            "effectiveModules": ["build-metadata"],
            "dependencyFeatures": ["serde/std"],
            "sourceCommit": "a".repeat(40),
            "lockfileSha256": "b".repeat(64),
            "target": "x86_64-unknown-linux-gnu",
            "rustcVersion": "1.100.1",
            "profile": "release",
            "tls": "rustls",
            "binarySha256": "c".repeat(64)
        });
        let sources = MetadataSources {
            revision: manifest["sourceCommit"].as_str().map(str::to_string),
            dirty_raw: Some("false".to_string()),
            modules_raw: Some(
                manifest["effectiveModules"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            profile: manifest["profile"].as_str().map(str::to_string),
            ..MetadataSources::default()
        };
        let metadata = BuildMetadata::from_sources(sources);
        assert_eq!(
            metadata.revision.as_deref(),
            manifest["sourceCommit"].as_str()
        );
        assert_eq!(metadata.dirty, Some(false));
        assert_eq!(
            metadata.modules.as_deref(),
            Some(&["build-metadata".to_string()][..])
        );
        assert_eq!(metadata.build.variant.as_deref(), Some("release"));
    }

    #[test]
    fn metadata_is_resolved_once_and_reused() {
        assert!(std::ptr::eq(metadata(), metadata()));
    }
}
