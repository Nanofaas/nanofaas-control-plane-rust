use crate::deployment_result::ImageInventoryError;
use crate::kubernetes_http_fixture::{Fixture, Reply};
use crate::kubernetes_resource_manager::KubernetesResourceManager;
use kube::{Client, Config};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};

fn manager(fixture: &Fixture) -> KubernetesResourceManager {
    let mut config = Config::new(format!("http://{}", fixture.addr).parse().unwrap());
    config.default_retry = false;
    KubernetesResourceManager::new(Client::try_from(config).unwrap(), "function-namespace")
}

fn node(name: &str, images: Value) -> Value {
    json!({"metadata":{"name":name}, "status":{"images":images}})
}

fn page(token: &str, nodes: Vec<Value>) -> Reply {
    Reply::Json(
        200,
        json!({
            "apiVersion":"v1", "kind":"NodeList",
            "metadata":{"continue":token}, "items":nodes,
        }),
    )
}

#[tokio::test]
async fn image_inventory_paginates_node_cache_and_retains_unique_references_in_order() {
    let fixture = Fixture::start().await;
    fixture.push_contains(
        "GET",
        "limit=100",
        page(
            "next+/=",
            vec![node(
                "worker-1",
                json!([{"names":["repo/fn:v1","repo/fn@sha256:abc","repo/fn:v1"]}]),
            )],
        ),
    );
    fixture.push_contains(
        "GET",
        "limit=100",
        page(
            "",
            vec![node("worker-2", json!([{"names":["repo/other:v3"]}]))],
        ),
    );
    let started = SystemTime::now();
    let inventory = manager(&fixture)
        .image_inventory(Duration::from_secs(2), 5)
        .await
        .unwrap();
    assert!(inventory.collected_at >= started);
    assert_eq!(inventory.entries.len(), 2);
    assert_eq!(inventory.entries[0].node_id.as_deref(), Some("worker-1"));
    assert_eq!(
        inventory.entries[0].references,
        ["repo/fn:v1", "repo/fn@sha256:abc"]
    );
    assert_eq!(inventory.entries[1].node_id.as_deref(), Some("worker-2"));
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2);
    for (request, expected) in requests.iter().zip([None, Some("next+/=")]) {
        let url = url::Url::parse(&format!("http://fixture{}", request.target)).unwrap();
        assert_eq!(url.path(), "/api/v1/nodes");
        let query = url
            .query_pairs()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(query.get("limit").map(|value| value.as_ref()), Some("100"));
        assert_eq!(query.get("continue").map(|value| value.as_ref()), expected);
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn image_inventory_limit_counts_only_entries_that_would_be_returned() {
    let fixture = Fixture::start().await;
    let first = json!({"names":["repo/fn:v1"]});
    let empty = page(
        "",
        vec![node("worker", json!([first.clone(), {"names":[]}]))],
    );
    fixture.push_contains("GET", "/api/v1/nodes", empty);
    fixture.push_contains(
        "GET",
        "/api/v1/nodes",
        page(
            "",
            vec![node("worker", json!([first, {"names":["repo/other:v1"]}]))],
        ),
    );
    let manager = manager(&fixture);
    let limit = Duration::from_secs(2);
    assert_eq!(
        manager
            .image_inventory(limit, 1)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert!(matches!(
        manager.image_inventory(limit, 1).await,
        Err(ImageInventoryError::LimitExceeded)
    ));
    fixture.shutdown().await;
}

#[tokio::test]
async fn image_inventory_times_out_inside_a_page_and_distinguishes_backend_error() {
    let fixture = Fixture::start().await;
    fixture.push_contains("GET", "/api/v1/nodes", Reply::Hold);
    fixture.push_contains(
        "GET",
        "/api/v1/nodes",
        page(
            "next",
            vec![node("worker", json!([{"names":["repo/fn:v1"]}]))],
        ),
    );
    fixture.push_contains("GET", "/api/v1/nodes", Reply::Status(403));
    let manager = manager(&fixture);
    assert!(matches!(
        manager.image_inventory(Duration::from_millis(100), 5).await,
        Err(ImageInventoryError::Timeout)
    ));
    assert!(matches!(
        manager.image_inventory(Duration::from_secs(2), 5).await,
        Err(ImageInventoryError::Backend)
    ));
    assert_eq!(fixture.requests().len(), 3);
    fixture.shutdown().await;
}
