use super::{Assignment, BTreeMap, Instant, PlanRouter, RoutePublication, RouteView, watch};
use std::sync::Arc;

#[tokio::test]
async fn offload_ready_assignment_crosses_http_once() {
    use crate::kubernetes_http_fixture::{Fixture, Reply};
    use crate::offload_auction_state::RoundEnvelope;
    use crate::offload_invocation::{IngressRoute, OffloadIngress};
    use crate::offload_routing_plan::{FunctionPlan, RoutingPlan};
    use crate::offload_settings::OneShotSettings;
    use crate::p2p_endpoint::Endpoint;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::{Value, json};
    use std::time::Duration;
    use tower::ServiceExt;

    let backend = Fixture::start().await;
    backend.push(
        "POST",
        "/seller",
        Reply::Json(200, json!({"served":"seller"})),
    );
    let make_node = |path| {
        let endpoint = format!("http://{}{path}", backend.addr);
        async move {
            let state = crate::AppState::new(crate::Config {
                experimental_in_memory: true,
                ..crate::Config::default()
            })
            .await
            .unwrap();
            state.start_background();
            let app = crate::router(state.clone());
            let response = app
                .clone()
                .oneshot(
                    Request::post("/v1/functions")
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({
                                "name":"f","image":"unused","executionMode":"EXTERNAL",
                                "endpointUrl":endpoint,
                                "concurrency":1,"queueSize":1,"timeoutMs":2000,"maxRetries":0
                            })
                            .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            let crate::registry::DispatchLookup::Available(_, generation) =
                state.dispatch_lookup("f")
            else {
                panic!("registered function missing");
            };
            (state, app, i64::try_from(generation).unwrap())
        }
    };
    let (buyer, buyer_app, buyer_generation) = make_node("/unexpected-buyer").await;
    let (seller, seller_app, seller_generation) = make_node("/seller").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let seller_uri = format!("http://{}", listener.local_addr().unwrap());
    let buyer_endpoint = Arc::new(Endpoint::new("buyer", "buyer-run", "http://buyer").unwrap());
    let seller_endpoint = Arc::new(Endpoint::new("seller", "seller-run", &seller_uri).unwrap());
    let (stop, closed) = tokio::sync::oneshot::channel::<()>();
    let seller_http = tokio::spawn(async move {
        axum::serve(listener, seller_app)
            .with_graceful_shutdown(async {
                let _ = closed.await;
            })
            .await
            .unwrap();
    });
    let settings = || {
        let mut settings = OneShotSettings::decode(include_bytes!(
            "../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap();
        settings.cloud_uri = format!("http://{}/unexpected-cloud", backend.addr);
        settings
    };
    let version = settings().functions["f"].image_digest.clone();
    let grant = Assignment {
        id: "buyer-grant".into(),
        buyer: "buyer".into(),
        buyer_incarnation: "buyer-run".into(),
        seller: "seller".into(),
        seller_incarnation: "seller-run".into(),
        function: "f".into(),
        version: version.clone(),
        buyer_generation,
        seller_generation,
        epoch: 7,
        quantity: 1,
        ready: true,
    };
    let attach = |state: &crate::AppState,
                  generation,
                  endpoint: Arc<Endpoint>,
                  neighbor: Arc<Endpoint>,
                  buys: bool| {
        let store = state.offload_inputs();
        let mut settings = settings();
        let calibrated = settings.functions.get_mut("f").unwrap();
        calibrated.generation = generation;
        calibrated.input_hash =
            "sha256:43258cff783fe7036d8a43033f830adfc60ec037382473548ac742b888292777".into();
        let snapshot = store.replace(0, settings, true, true).unwrap();
        let plan = RoutingPlan {
            local: RoundEnvelope {
                epoch: 7,
                revision: snapshot.revision,
                sender: endpoint.node_id.clone(),
                incarnation: endpoint.incarnation.clone(),
                start: 0,
                end: 100,
                round: 1,
                message: "route".into(),
                target: String::new(),
            },
            quantum: 1.0,
            functions: BTreeMap::from([(
                "f".into(),
                FunctionPlan {
                    version: version.clone(),
                    generation,
                    ready_replicas: i32::from(!buys),
                    local_rate: if buys { 0.0 } else { 1.0 },
                    cloud_rate: 0.0,
                    forecast_rate: 1.0,
                    memory_mib: 1,
                    demand_seconds: 1.0,
                    utilization: 1.0,
                    inbound: if buys {
                        Vec::new()
                    } else {
                        vec![grant.clone()]
                    },
                    outbound: if buys {
                        vec![grant.clone()]
                    } else {
                        Vec::new()
                    },
                },
            )]),
        };
        let (owner, view) = watch::channel(RoutePublication::Active(
            Arc::new(
                PlanRouter::new(plan, false, Some(Instant::now() + Duration::from_secs(30)))
                    .unwrap(),
            ),
            Some(snapshot),
        ));
        let (peer_owner, peers) = watch::channel(vec![neighbor]);
        state.attach_offload_ingress(
            OffloadIngress::new(Arc::clone(store), RouteView(view), move || {
                Some(Arc::clone(&endpoint))
            })
            .with_peer_endpoints(move || peers.borrow().clone()),
        );
        (owner, peer_owner)
    };
    let (_seller_routes, _seller_peers) = attach(
        &seller,
        seller_generation,
        Arc::clone(&seller_endpoint),
        Arc::clone(&buyer_endpoint),
        false,
    );
    let (_buyer_routes, buyer_peers) = attach(
        &buyer,
        buyer_generation,
        buyer_endpoint,
        seller_endpoint,
        true,
    );
    let response = buyer_app
        .oneshot(
            Request::post("/v1/functions/f:invoke")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":{"b":2,"a":1}}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 8192).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let response: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(response["output"]["served"], "seller");
    let requests = backend.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path(), "/seller");

    let target = crate::generation::FunctionGeneration::new("f", buyer_generation as u64).unwrap();
    let select = || {
        buyer
            .offload_ingress()
            .unwrap()
            .select(
                "f",
                target.id,
                serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap(),
                &axum::http::HeaderMap::new(),
            )
            .unwrap()
    };
    let Some(IngressRoute::Remote(selected)) = select() else {
        panic!("expected peer assignment");
    };
    assert!(selected.fence.admit(&target, || true));
    buyer_peers.send_replace(Vec::new());
    assert!(
        !selected
            .fence
            .admit(&target, || panic!("removed seller was contacted"))
    );
    let Some(IngressRoute::Remote(fallback)) = select() else {
        panic!("expected cloud fallback");
    };
    assert!(
        fallback
            .endpoint
            .ends_with("/unexpected-cloud/v1/functions/f:invoke")
    );
    assert_eq!(fallback.headers["x-nanofaas-offload-assignment"], "cloud");
    stop.send(()).unwrap();
    seller_http.await.unwrap();
    for state in [buyer, seller] {
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }
    backend.shutdown().await;
}
