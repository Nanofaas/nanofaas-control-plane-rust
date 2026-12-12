#![cfg(feature = "server")]

use nanofaas_build_metadata::{BuildMetadata, MetadataSources};
use serde_json::json;

#[test]
fn server_metadata_normalizes_build_and_runtime_sources() {
    let metadata = BuildMetadata::from_sources(MetadataSources {
        version: Some("0.1.0".into()),
        revision: Some("a".repeat(40)),
        dirty_raw: Some("false".into()),
        modules_raw: Some("build-metadata, async-queue".into()),
        profile: Some("release".into()),
        opt_level: Some("3".into()),
        architecture: Some("aarch64".into()),
        ..MetadataSources::default()
    });
    let value = serde_json::to_value(metadata).unwrap();
    assert_eq!(value["version"], "0.1.0");
    assert_eq!(value["dirty"], false);
    assert_eq!(value["modules"], json!(["async-queue", "build-metadata"]));
    assert_eq!(value["build"]["type"], "rust");
    assert_eq!(value["runtime"]["architecture"], "arm64");
}
