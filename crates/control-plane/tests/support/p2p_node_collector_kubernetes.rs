use serde_json::json;
use std::sync::Arc;

use crate::{
    AppState, Config, p2p_node_collector::collect, p2p_node_information::CategoryStatus,
    p2p_settings::Sharing,
};

#[tokio::test]
async fn node_information_queries_the_existing_provider_only_when_images_are_shared() {
    use crate::{
        kubernetes_client::SharedTokenClient,
        kubernetes_http_fixture::{Fixture, Reply},
        kubernetes_provider::KubernetesProvider,
        kubernetes_resources::KubernetesResourceBuilder,
    };

    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "/api/v1/nodes",
        Reply::Json(
            200,
            json!({
                "apiVersion": "v1",
                "kind": "NodeList",
                "metadata": {},
                "items": [{
                    "metadata": {"name": "worker"},
                    "status": {"images": [{"names": ["repo/function:edge", "repo/function:edge"]}]}
                }]
            }),
        ),
    );
    let client = SharedTokenClient::from_config(kube::Config::new(
        format!("http://{}", fixture.addr).parse().unwrap(),
    ))
    .unwrap();
    let provider = Arc::new(KubernetesProvider::new(
        client,
        "fixture".into(),
        KubernetesResourceBuilder::new(None, None),
    ));
    let state = AppState::new_with_managed_provider(
        Config {
            experimental_in_memory: true,
            ..Config::default()
        },
        provider,
    )
    .await
    .unwrap();

    let disabled = collect(&state, "rust-peer", Sharing::default()).await;
    assert_eq!(disabled.images.status, CategoryStatus::Disabled);
    assert!(fixture.requests().is_empty());

    let enabled = collect(
        &state,
        "rust-peer",
        Sharing {
            images: true,
            ..Sharing::default()
        },
    )
    .await;
    assert_eq!(fixture.requests().len(), 1);
    assert_eq!(enabled.images.status, CategoryStatus::Partial);
    assert_eq!(
        enabled.images.reason_code.as_deref(),
        Some("SOURCE_AGE_UNKNOWN")
    );
    let images = enabled.images.data.unwrap();
    assert_eq!(images.backend, "k8s");
    assert_eq!(images.scope, "kubernetes-node-status");
    assert_eq!(images.entries[0].node_id.as_deref(), Some("worker"));
    assert_eq!(images.entries[0].references, ["repo/function:edge"]);
    fixture.shutdown().await;
}
