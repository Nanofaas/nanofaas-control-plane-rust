//! Compile-time composition for the control plane.
//!
//! 1. Guard direct Cargo builds: the module features that are enabled must be a
//!    valid exact selection, and every selected module must be implemented.
//! 2. Record the actual Cargo profile and optimization level.
//! 3. Compose one static OpenAPI document from the core subset and the
//!    fragments of the currently selected, implemented modules.

use serde_json::Value;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

// The accepted std-only validator is reused verbatim; this crate does not
// reimplement module selection rules. Not every public helper is needed here.
#[allow(dead_code)]
#[path = "../../xtask/src/modules.rs"]
mod modules;

// Build-only composition, shared with the contract tests. It is not part of
// the library module tree.
#[path = "build_support/openapi_composition.rs"]
mod openapi_composition;

fn main() {
    println!("cargo:rustc-check-cfg=cfg(queue_runtime)");
    println!("cargo:rustc-check-cfg=cfg(external_queue)");
    let external = env::var_os("CARGO_FEATURE_EXTERNAL_QUEUE_RUNTIME").is_some();
    if external {
        println!("cargo:rustc-cfg=external_queue");
    }
    if external
        || env::var_os("CARGO_FEATURE_ASYNC_QUEUE").is_some()
        || env::var_os("CARGO_FEATURE_SYNC_QUEUE").is_some()
    {
        println!("cargo:rustc-cfg=queue_runtime");
    }
    // Direct feature builds include the WASM adapter by path. Its standalone
    // test feature is never enabled in the host production manifest.
    println!("cargo:rustc-check-cfg=cfg(feature, values(\"test-support\"))");
    println!("cargo:rustc-check-cfg=cfg(composed_modules)");
    println!("cargo:rerun-if-changed=.selected-modules");
    if std::path::Path::new(".selected-modules").is_file() {
        println!("cargo:rustc-cfg=composed_modules");
    }
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=build_support/openapi_composition.rs");
    println!("cargo:rerun-if-changed=../../xtask/src/modules.rs");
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
    let one_shot = configure_offload();
    compose_openapi(one_shot);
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
            let descriptor = modules::module_root(id)
                .expect("known feature")
                .join("module.properties");
            println!("cargo:rerun-if-changed={}", descriptor.display());
            selected.push(id.clone());
        }
    }
    let requested: Vec<&str> = selected.iter().map(String::as_str).collect();
    let validated = modules::validate(&requested)
        .unwrap_or_else(|error| panic!("invalid module feature combination: {error}"));
    modules::ensure_buildable(&validated, modules::IMPLEMENTED_MODULES).unwrap_or_else(|error| {
        panic!("Cargo features select a module without an implementation: {error}")
    });
    if env::var_os("CARGO_FEATURE_CONTAINERD_DEPLOYMENT_PROVIDER").is_some()
        && env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("linux")
    {
        panic!("containerd-deployment-provider requires a Linux target");
    }
}

fn configure_offload() -> bool {
    println!("cargo:rustc-check-cfg=cfg(offload_one_shot)");
    println!("cargo:rustc-check-cfg=cfg(offload_profiles)");
    let one_shot_recipe = [
        "CARGO_FEATURE_OFFLOAD",
        "CARGO_FEATURE_CONTAINER_DEPLOYMENT_PROVIDER",
        "CARGO_FEATURE_FORECASTING",
        "CARGO_FEATURE_P2P_DISCOVERY",
    ]
    .iter()
    .all(|feature| env::var_os(feature).is_some());
    let one_shot =
        one_shot_recipe || env::var_os("CARGO_FEATURE_OFFLOAD_RUNTIME_PREVIEW").is_some();
    if one_shot {
        println!("cargo:rustc-cfg=offload_one_shot");
    }
    if one_shot || env::var_os("CARGO_FEATURE_OFFLOAD_PROFILE_API").is_some() {
        println!("cargo:rustc-cfg=offload_profiles");
    }
    one_shot
}

fn compose_openapi(one_shot: bool) {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let core_path = manifest_dir.join("src/openapi/core.json");
    println!("cargo:rerun-if-changed={}", core_path.display());
    let core = read_json(&core_path);

    let mut fragments = Vec::new();
    if env::var_os("CARGO_FEATURE_BUILD_METADATA").is_some() {
        let fragment_path =
            manifest_dir.join("../../platform/modules/build-metadata/openapi/build-metadata.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("build-metadata".to_string(), read_json(&fragment_path)));
    }
    if env::var_os("CARGO_FEATURE_ASYNC_QUEUE").is_some() {
        let fragment_path =
            manifest_dir.join("../../platform/modules/async-queue/openapi/async-queue.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("async-queue".to_string(), read_json(&fragment_path)));
    }
    if env::var_os("CARGO_FEATURE_SYNC_QUEUE").is_some() {
        let fragment_path =
            manifest_dir.join("../../platform/modules/sync-queue/openapi/sync-queue.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("sync-queue".to_string(), read_json(&fragment_path)));
    }

    if env::var_os("CARGO_FEATURE_FORECASTING").is_some() {
        let fragment_path =
            manifest_dir.join("../../platform/modules/forecasting/openapi/forecasting.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        let mut fragment = read_json(&fragment_path);
        if env::var_os("CARGO_FEATURE_FORECASTING_WASM").is_some() {
            let properties = &mut fragment["components"]["schemas"]["ForecastingRuntimeConfigNamespace"]
                ["properties"];
            for ids in [
                &["provider", "enum"][..],
                &["available", "items", "enum"][..],
            ] {
                let allowed = ids
                    .iter()
                    .fold(&mut *properties, |node, key| &mut node[*key]);
                allowed
                    .as_array_mut()
                    .expect("forecast provider list")
                    .push(Value::String("holt_wasm".to_owned()));
            }
        }
        fragments.push(("forecasting".to_string(), fragment));
    }

    if env::var_os("CARGO_FEATURE_RUNTIME_CONFIG").is_some() {
        let fragment_path =
            manifest_dir.join("../../platform/modules/runtime-config/openapi/runtime-config.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("runtime-config".to_string(), read_json(&fragment_path)));
    }

    // The private membership preview does not publish the admin OpenAPI. Only
    // the public module selects the pinned fragment.
    if env::var_os("CARGO_FEATURE_P2P_DISCOVERY").is_some() {
        let fragment_path =
            manifest_dir.join("../../platform/modules/p2p-discovery/openapi/p2p-discovery.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("p2p-discovery".to_string(), read_json(&fragment_path)));
    }

    // Both profiles describe the same invocation operation. The one-shot
    // fragment includes the ordinary forwarding responses and adds its API.
    let offload_fragment = if one_shot {
        Some("offload-one-shot")
    } else if env::var_os("CARGO_FEATURE_ORDINARY_OFFLOAD_PREVIEW").is_some() {
        Some("ordinary-offload")
    } else {
        None
    };
    if let Some(fragment) = offload_fragment {
        let fragment_path = manifest_dir.join(format!(
            "../../platform/modules/offload/openapi/{fragment}.json"
        ));
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push((fragment.to_owned(), read_json(&fragment_path)));
    }

    let provider = if env::var_os("CARGO_FEATURE_K8S_DEPLOYMENT_PROVIDER").is_some() {
        Some("k8s-deployment-provider")
    } else if env::var_os("CARGO_FEATURE_CONTAINER_DEPLOYMENT_PROVIDER").is_some() {
        Some("container-deployment-provider")
    } else if env::var_os("CARGO_FEATURE_CONTAINERD_DEPLOYMENT_PROVIDER").is_some() {
        Some("containerd-deployment-provider")
    } else {
        None
    };
    if let Some(provider) = provider {
        let fragment_path = manifest_dir
            .join("src/modules/deployment_provider/openapi/managed-deployment-provider.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push((provider.to_owned(), read_json(&fragment_path)));
    }

    let composed = openapi_composition::compose(&core, &fragments)
        .unwrap_or_else(|error| panic!("cannot compose OpenAPI document: {error}"));
    let composed_bytes =
        serde_json::to_vec_pretty(&composed).expect("serialize composed OpenAPI document");
    fs::write(out_dir.join("openapi-composed.yaml"), composed_bytes)
        .expect("write composed OpenAPI document");
}

fn read_json(path: &Path) -> Value {
    let text = fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
    serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("{} is not valid JSON/YAML: {error}", path.display()))
}
