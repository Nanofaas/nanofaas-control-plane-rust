mod common;

use common::{TestServer, request};
use nanofaas_control_plane::Config;
#[cfg(feature = "build-metadata")]
use serde_json::Value;
#[cfg(feature = "build-metadata")]
use std::collections::BTreeSet;

fn experimental_config() -> Config {
    Config {
        experimental_in_memory: true,
        ..Config::default()
    }
}

#[cfg(not(feature = "build-metadata"))]
#[tokio::test]
async fn metadata_endpoint_is_absent_from_the_core_build() {
    let server = TestServer::start(experimental_config()).await;
    let response = request(server.api_addr, "GET", "/modules/build-metadata", &[], &[]).await;
    assert_eq!(response.status, 404);
    assert_eq!(response.json()["error"], "NOT_FOUND");
    server.shutdown().await;
}

#[cfg(feature = "build-metadata")]
#[tokio::test]
async fn metadata_endpoint_has_the_java_field_shape_and_nullable_values() {
    let server = TestServer::start(experimental_config()).await;
    let response = request(server.api_addr, "GET", "/modules/build-metadata", &[], &[]).await;
    assert_eq!(response.status, 200, "{}", response.text());
    let content_type = response
        .header("content-type")
        .expect("Content-Type header");
    assert!(
        content_type.starts_with("application/json"),
        "unexpected Content-Type: {content_type}"
    );
    let metadata = response.json();
    let view: &nanofaas_control_plane::build_metadata::api::BuildMetadata =
        nanofaas_control_plane::build_metadata::metadata();
    assert_eq!(metadata, serde_json::to_value(view).unwrap());

    assert_eq!(
        object_keys(&metadata),
        BTreeSet::from([
            "build".to_string(),
            "dirty".to_string(),
            "modules".to_string(),
            "revision".to_string(),
            "runtime".to_string(),
            "version".to_string(),
        ])
    );
    assert_eq!(metadata["version"], env!("CARGO_PKG_VERSION"));

    // The test can also be compiled with explicit artifact identity inputs.
    let revision = option_env!("NANOFAAS_BUILD_REVISION").filter(|value| !value.trim().is_empty());
    let dirty = option_env!("NANOFAAS_BUILD_DIRTY").and_then(|value| {
        if value.eq_ignore_ascii_case("true") {
            Some(true)
        } else if value.eq_ignore_ascii_case("false") {
            Some(false)
        } else {
            None
        }
    });
    let mut modules: Vec<_> = option_env!("NANOFAAS_BUILD_MODULES")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .collect();
    modules.sort_unstable();
    assert_eq!(metadata["revision"], serde_json::json!(revision));
    assert_eq!(metadata["dirty"], serde_json::json!(dirty));
    assert_eq!(
        metadata["modules"],
        serde_json::json!((!modules.is_empty()).then_some(modules))
    );

    let build = &metadata["build"];
    assert_eq!(
        object_keys(build),
        BTreeSet::from([
            "baseImages".to_string(),
            "optimization".to_string(),
            "type".to_string(),
            "variant".to_string(),
        ])
    );
    assert_eq!(build["type"], "rust");
    let variant = build["variant"].as_str().expect("actual Cargo profile");
    assert!(!variant.is_empty());
    let optimization = build["optimization"]
        .as_str()
        .expect("actual Cargo optimization level");
    assert!(
        matches!(optimization, "0" | "1" | "2" | "3" | "s" | "z"),
        "unexpected optimization level: {optimization}"
    );
    assert_eq!(
        build["baseImages"],
        serde_json::json!({"builder": null, "runtime": null})
    );

    let runtime = &metadata["runtime"];
    assert_eq!(
        object_keys(runtime),
        BTreeSet::from([
            "architecture".to_string(),
            "garbageCollectors".to_string(),
            "javaVersion".to_string(),
            "kernelVersion".to_string(),
            "vm".to_string(),
        ])
    );
    match runtime["architecture"].as_str() {
        Some("x86_64") | Some("arm64") => {}
        None => assert_eq!(runtime["architecture"], Value::Null),
        other => panic!("unexpected architecture: {other:?}"),
    }
    let kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease").ok();
    let kernel = kernel
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    assert_eq!(runtime["kernelVersion"], serde_json::json!(kernel));
    assert_eq!(runtime["javaVersion"], Value::Null);
    assert_eq!(runtime["vm"], Value::Null);
    assert_eq!(runtime["garbageCollectors"], Value::Null);

    server.shutdown().await;
}

#[cfg(feature = "build-metadata")]
fn object_keys(value: &Value) -> BTreeSet<String> {
    value
        .as_object()
        .expect("JSON object")
        .keys()
        .cloned()
        .collect()
}
