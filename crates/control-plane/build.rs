//! Compile-time composition for the control plane.
//!
//! 1. Guard direct Cargo builds: the module features that are enabled must be a
//!    valid exact selection, and every selected module must be implemented.
//! 2. Record the actual Cargo profile and optimization level.
//! 3. Compose the static OpenAPI document from the core subset and, only when
//!    the build-metadata feature is enabled, its module fragment.

use serde_json::Value;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

// The accepted std-only validator is reused verbatim; this crate does not
// reimplement module selection rules. Not every public helper is needed here.
#[allow(dead_code)]
#[path = "../../xtask/src/modules.rs"]
mod modules;

const IMPLEMENTED_MODULES: &[&str] = &["build-metadata"];

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=../../xtask/src/modules.rs");
    println!("cargo:rerun-if-changed=../../tests/composition/descriptors");
    for variable in [
        "NANOFAAS_BUILD_REVISION",
        "NANOFAAS_BUILD_DIRTY",
        "NANOFAAS_BUILD_MODULES",
        "PROFILE",
        "OPT_LEVEL",
    ] {
        println!("cargo:rerun-if-env-changed={variable}");
    }

    write_profile_constants();
    guard_direct_cargo_features();
    compose_openapi();
}

/// The actual Cargo profile and optimization level are compile-time facts.
/// They are written as Rust constants instead of `cargo:rustc-env` because
/// Cargo exposes `rustc-env` variables to the test process environment, where
/// the server's runtime environment guard would (correctly) reject a
/// `NANOFAAS_*` name.
fn write_profile_constants() {
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let profile = env::var("PROFILE").unwrap_or_default();
    let opt_level = env::var("OPT_LEVEL").unwrap_or_default();
    let render = |value: &str| {
        if value.trim().is_empty() {
            "None".to_string()
        } else {
            format!("Some({:?})", value)
        }
    };
    let source = format!(
        "pub const PROFILE: Option<&str> = {};\npub const OPT_LEVEL: Option<&str> = {};\n",
        render(&profile),
        render(&opt_level)
    );
    fs::write(out_dir.join("build_profile.rs"), source).expect("write profile constants");
}

/// Direct Cargo invocations cannot be forced through xtask, so the build script
/// validates the enabled module features with the same descriptor rules. A
/// feature for an unimplemented module is refused even if Cargo would accept it.
fn guard_direct_cargo_features() {
    let known = modules::known_ids()
        .unwrap_or_else(|error| panic!("cannot read the pinned module descriptors: {error}"));
    let mut selected = Vec::new();
    for id in &known {
        let variable = format!("CARGO_FEATURE_{}", id.to_uppercase().replace('-', "_"));
        if env::var_os(&variable).is_some() {
            selected.push(id.clone());
        }
    }
    let requested: Vec<&str> = selected.iter().map(String::as_str).collect();
    let validated = modules::validate(&requested)
        .unwrap_or_else(|error| panic!("invalid module feature combination: {error}"));
    modules::ensure_buildable(&validated, IMPLEMENTED_MODULES).unwrap_or_else(|error| {
        panic!("Cargo features select a module without an implementation: {error}")
    });
}

fn compose_openapi() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let core_path = manifest_dir.join("src/openapi/core.json");
    println!("cargo:rerun-if-changed={}", core_path.display());
    let core = read_json(&core_path);

    let core_bytes = serde_json::to_vec_pretty(&core).expect("serialize core OpenAPI document");
    fs::write(out_dir.join("openapi-core.yaml"), core_bytes).expect("write core OpenAPI document");

    if env::var_os("CARGO_FEATURE_BUILD_METADATA").is_some() {
        let fragment_path = manifest_dir.join("src/openapi/build-metadata.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        let fragment = read_json(&fragment_path);
        let composed = merge_fragment(core, fragment)
            .unwrap_or_else(|error| panic!("cannot compose OpenAPI fragment: {error}"));
        let composed_bytes =
            serde_json::to_vec_pretty(&composed).expect("serialize composed OpenAPI document");
        fs::write(out_dir.join("openapi-build-metadata.yaml"), composed_bytes)
            .expect("write composed OpenAPI document");
    }
}

fn read_json(path: &Path) -> Value {
    let text = fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
    serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("{} is not valid JSON/YAML: {error}", path.display()))
}

/// Merge a module fragment's `paths` and `components.schemas` into the core
/// document. Duplicate keys are errors; there is no last-writer-wins behavior.
fn merge_fragment(mut core: Value, fragment: Value) -> Result<Value, String> {
    let fragment_object = fragment
        .as_object()
        .ok_or_else(|| "module fragment is not an object".to_string())?;
    let core_object = core
        .as_object_mut()
        .ok_or_else(|| "core document is not an object".to_string())?;

    if let Some(fragment_paths) = fragment_object.get("paths") {
        let fragment_paths = fragment_paths
            .as_object()
            .ok_or_else(|| "fragment paths is not an object".to_string())?;
        let core_paths = core_object
            .get_mut("paths")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| "core document has no paths object".to_string())?;
        for (path, operation) in fragment_paths {
            if core_paths.insert(path.clone(), operation.clone()).is_some() {
                return Err(format!("duplicate OpenAPI path {path}"));
            }
        }
    }

    if let Some(fragment_schemas) = fragment_object
        .get("components")
        .and_then(|components| components.get("schemas"))
    {
        let fragment_schemas = fragment_schemas
            .as_object()
            .ok_or_else(|| "fragment schemas is not an object".to_string())?;
        let core_schemas = core_object
            .get_mut("components")
            .and_then(|components| components.get_mut("schemas"))
            .and_then(Value::as_object_mut)
            .ok_or_else(|| "core document has no schemas object".to_string())?;
        for (name, schema) in fragment_schemas {
            if core_schemas.insert(name.clone(), schema.clone()).is_some() {
                return Err(format!("duplicate OpenAPI schema {name}"));
            }
        }
    }

    Ok(core)
}
