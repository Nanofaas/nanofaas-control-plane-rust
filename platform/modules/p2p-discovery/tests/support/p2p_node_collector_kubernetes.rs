use serde_json::json;
use std::sync::Arc;

use crate::{
    AppState, Config,
    kubernetes_client::SharedTokenClient,
    kubernetes_http_fixture::{Fixture, Reply},
    kubernetes_provider::KubernetesProvider,
    kubernetes_resources::KubernetesResourceBuilder,
    p2p_node_collector::{HostInformationSource, collect},
    p2p_node_information::CategoryStatus,
    p2p_settings::Sharing,
};

fn node_images(reference: &str) -> Reply {
    Reply::Json(
        200,
        json!({
            "apiVersion": "v1",
            "kind": "NodeList",
            "metadata": {},
            "items": [{
                "metadata": {"name": "worker"},
                "status": {"images": [{"names": [reference, reference]}]}
            }]
        }),
    )
}

async fn state_with_kubernetes(fixture: &Fixture) -> AppState {
    let client = SharedTokenClient::from_config(kube::Config::new(
        format!("http://{}", fixture.addr).parse().unwrap(),
    ))
    .unwrap();
    let provider = Arc::new(KubernetesProvider::new(
        client,
        "fixture".into(),
        KubernetesResourceBuilder::new(None),
    ));
    AppState::new_with_managed_provider(
        Config {
            experimental_in_memory: true,
            ..Config::default()
        },
        provider,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn node_information_queries_the_existing_provider_only_when_images_are_shared() {
    let fixture = Fixture::start().await;
    fixture.push_contains("GET", "/api/v1/nodes", node_images("repo/function:edge"));
    let state = state_with_kubernetes(&fixture).await;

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

#[cfg(feature = "p2p-membership-preview")]
#[tokio::test]
async fn timed_out_image_collection_cannot_publish_after_sharing_changes() {
    use crate::{
        kubernetes_http_fixture::Gate,
        p2p_node_cache::LocalNodeInformation,
        p2p_node_information::{NodeInformation, decode},
    };
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    const WAIT: Duration = Duration::from_secs(5);
    let stale = Arc::new(Gate::new(2));
    let retired = Arc::new(Gate::new(2));
    let fresh = Arc::new(Gate::new(2));
    let fixture = Fixture::start().await;
    for (gate, reference) in [
        (&stale, "repo/late:edge"),
        (&retired, "repo/retired:edge"),
        (&fresh, "repo/current:edge"),
    ] {
        fixture.push_contains(
            "GET",
            "/api/v1/nodes",
            Reply::Gate {
                gate: Arc::clone(gate),
                response: Box::new(node_images(reference)),
            },
        );
    }
    let state = state_with_kubernetes(&fixture).await;
    let functions_only = Sharing {
        functions: true,
        ..Sharing::default()
    };
    let with_images = Sharing {
        images: true,
        ..functions_only
    };
    let mut information = LocalNodeInformation::start(
        HostInformationSource(state.clone()),
        "rust-peer".into(),
        functions_only,
    );
    let reader = information.reader();
    let read = || decode(&reader.encode().unwrap(), "rust-peer").unwrap();
    let wait_for = |ready: fn(&NodeInformation) -> bool| {
        let read = &read;
        timeout(WAIT, async move {
            loop {
                let snapshot = read();
                if ready(&snapshot) {
                    break snapshot;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
    };

    let starting = wait_for(|info| info.functions.status == CategoryStatus::Available)
        .await
        .expect("an enabled collector has already published");
    assert_eq!(starting.images.status, CategoryStatus::Disabled);
    assert!(fixture.requests().is_empty());

    information.apply_sharing(with_images);
    timeout(WAIT, stale.wait_for_arrivals(1)).await.unwrap();
    let timed_out = wait_for(|info| info.images.reason_code.as_deref() == Some("TIMEOUT"))
        .await
        .expect("held Kubernetes request reaches the collector deadline");
    assert_eq!(timed_out.images.status, CategoryStatus::Unavailable);
    assert!(timed_out.images.data.is_none());
    information.apply_sharing(with_images);
    assert!(
        timeout(Duration::from_millis(100), retired.wait_for_arrivals(1))
            .await
            .is_err()
    );
    assert_eq!(fixture.requests().len(), 1);

    information.apply_sharing(functions_only);
    timeout(WAIT, stale.arrive_and_wait()).await.unwrap();
    let disabled = read();
    assert_eq!(disabled.images.status, CategoryStatus::Disabled);
    assert!(disabled.images.data.is_none());

    information.apply_sharing(with_images);
    timeout(WAIT, retired.wait_for_arrivals(1)).await.unwrap();
    let started = fixture.requests()[1].received_at;
    // This request has not timed out. Changing the sharing epoch must fence
    // its result without starting another collection while it runs.
    information.apply_sharing(functions_only);
    information.apply_sharing(with_images);
    assert!(
        timeout(Duration::from_millis(100), fresh.wait_for_arrivals(1))
            .await
            .is_err()
    );
    assert_eq!(fixture.requests().len(), 2);
    timeout(WAIT, retired.arrive_and_wait()).await.unwrap();
    timeout(Duration::from_secs(1), fresh.wait_for_arrivals(1))
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    let pending = read();
    assert_eq!(pending.images.reason_code.as_deref(), Some("NOT_COLLECTED"));
    assert!(pending.images.data.is_none());
    timeout(WAIT, fresh.arrive_and_wait()).await.unwrap();
    let current = wait_for(|info| info.images.data.is_some()).await.unwrap();
    assert_eq!(current.images.status, CategoryStatus::Partial);
    let inventory = current.images.data.unwrap();
    assert_eq!(inventory.entries.len(), 1);
    assert_eq!(inventory.entries[0].references, ["repo/current:edge"]);
    assert_eq!(fixture.requests().len(), 3);

    information.close().await.unwrap();
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}
