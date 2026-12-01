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
    assert!(response.body.is_empty());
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
    assert!(
        metadata["version"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );

    // These tests run under direct Cargo, without xtask's compile-time
    // identity environment: the honest answer is null, never a guessed HEAD.
    assert_eq!(metadata["revision"], Value::Null);
    assert_eq!(metadata["dirty"], Value::Null);
    assert_eq!(metadata["modules"], Value::Null);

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
    assert_eq!(build["baseImages"]["builder"], Value::Null);
    assert_eq!(build["baseImages"]["runtime"], Value::Null);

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
    assert!(
        runtime["kernelVersion"].is_null()
            || runtime["kernelVersion"]
                .as_str()
                .is_some_and(|value| !value.is_empty())
    );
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
