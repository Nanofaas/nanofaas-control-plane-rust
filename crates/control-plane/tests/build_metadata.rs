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
include!("../../../platform/modules/build-metadata/tests/http/build_metadata.rs");
