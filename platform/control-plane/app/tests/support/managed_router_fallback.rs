use crate::{
    AppState, Config, api,
    catalog::CatalogEntry,
    execution_runtime_api::FunctionGeneration,
    http_pool_fixture::{Fixture as Backend, Mode},
    kubernetes_client::SharedTokenClient,
    kubernetes_http_fixture::Fixture,
    kubernetes_provider::KubernetesProvider,
    kubernetes_resources::KubernetesResourceBuilder,
    registry::DispatchLookup,
};
use axum::{body::Body, http::Request};
use nanofaas_protocol::ExecutionMode;
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

#[tokio::test]
async fn managed_dispatch_does_not_fall_back_to_an_explicit_endpoint() {
    let kube = Fixture::start().await;
    let kube_config = kube::Config::new(format!("http://{}", kube.addr).parse().unwrap());
    let provider = KubernetesProvider::new(
        SharedTokenClient::for_watch(kube_config).unwrap(),
        "default".into(),
        KubernetesResourceBuilder::new(None),
    );
    let state = AppState::new_with_managed_provider(
        Config {
            experimental_in_memory: true,
            ..Config::default()
        },
        Arc::new(provider),
    )
    .await
    .unwrap();
    assert!(
        state.module_records().is_none(),
        "a provider must not enable storage in memory-only mode"
    );
    let backend = Backend::start(Mode::Normal).await;
    let endpoint = backend.url("/invoke");

    // Normal Kubernetes registration supplies its own endpoint metadata.
    // Seed this dispatch state to exercise an explicit alternate URL.
    let entry = CatalogEntry::new(
        serde_json::from_value(json!({
            "name": "managed", "image": "unused", "executionMode": "DEPLOYMENT",
            "endpointUrl": endpoint, "concurrency": 1, "queueSize": 4,
            "timeoutMs": 1_000, "maxRetries": 0
        }))
        .unwrap(),
        None,
    );
    let id = state.with_registry(|registry| {
        registry.register_entry(entry, 1, 64 * 1024).unwrap();
        registry.generation("managed").unwrap()
    });
    let generation = FunctionGeneration::new("managed", id).unwrap();
    let capacity = state.invocation().capacity();
    let (installed, _) = capacity.install_generation("managed", generation.clone(), 1, 4);
    assert_eq!(installed, generation);
    assert!(capacity.is_active(&generation));
    let DispatchLookup::Available(spec, dispatch_id) = state.dispatch_lookup("managed") else {
        panic!("managed dispatch must see the seeded entry");
    };
    assert_eq!(dispatch_id, id);
    assert_eq!(spec.execution_mode, ExecutionMode::Deployment);
    assert_eq!(spec.endpoint_url.as_deref(), Some(endpoint.as_str()));

    let router = api::router(state.clone());
    let invoke = |name| {
        router.clone().oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":1}"#))
                .unwrap(),
        )
    };
    let refused = invoke("managed").await.unwrap();
    assert_eq!(refused.status(), 503);
    let bytes = axum::body::to_bytes(refused.into_body(), 4096)
        .await
        .unwrap();
    let refusal: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(refusal["error"]["code"], "RUNTIME_HANDLER_SATURATED");
    assert_eq!(refusal["error"]["message"], "No admissible managed replica");
    assert!(backend.paths().is_empty());

    let registered = router
        .clone()
        .oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "external", "image": "unused", "executionMode": "EXTERNAL",
                        "endpointUrl": endpoint, "timeoutMs": 1_000, "maxRetries": 0
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(registered.status(), 201);
    let result = invoke("external").await.unwrap();
    assert_eq!(result.status(), 200);
    let bytes = axum::body::to_bytes(result.into_body(), 4096)
        .await
        .unwrap();
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(reply["status"], "success");
    assert_eq!(backend.paths(), ["/invoke"]);

    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
    backend.shutdown().await;
    kube.shutdown().await;
}
