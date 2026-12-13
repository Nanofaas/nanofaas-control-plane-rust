use super::{Assignment, BTreeMap, Instant, PlanRouter, RoutePublication, RouteView, watch};
use std::sync::Arc;

use crate::p2p_api::Endpoint;

async fn external_peer(endpoint: String) -> (crate::AppState, axum::Router, i64) {
    let state = crate::AppState::new(crate::Config {
        experimental_in_memory: true,
        ..crate::Config::default()
    })
    .await
    .unwrap();
    state.start_background();
    let app = crate::router(state.clone());
    let generation = register_external(&state, &app, "f", &endpoint).await;
    (state, app, generation)
}

async fn register_external(
    state: &crate::AppState,
    app: &axum::Router,
    name: &str,
    endpoint: &str,
) -> i64 {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use serde_json::json;
    use tower::ServiceExt;
    let response = app
        .clone()
        .oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "name":name,"image":"unused","executionMode":"EXTERNAL",
                        "endpointUrl":endpoint,
                        "concurrency":1,"queueSize":1,"timeoutMs":5000,"maxRetries":0
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let crate::registry::DispatchLookup::Available(_, generation) = state.dispatch_lookup(name)
    else {
        panic!("registered function missing");
    };
    i64::try_from(generation).unwrap()
}

type PeerRouteOwners = (
    watch::Sender<RoutePublication>,
    watch::Sender<Vec<Arc<Endpoint>>>,
);

fn install_ready_grant(
    buyer: &crate::AppState,
    buyer_generation: i64,
    seller: &crate::AppState,
    seller_generation: i64,
    seller_uri: &str,
    cloud_uri: &str,
) -> (PeerRouteOwners, PeerRouteOwners) {
    use crate::offload_auction_state::RoundEnvelope;
    use crate::offload_invocation::OffloadIngress;
    use crate::offload_routing_plan::{FunctionPlan, RoutingPlan};
    use crate::offload_settings::OneShotSettings;
    use std::time::Duration;

    let buyer_endpoint = Arc::new(Endpoint::new("buyer", "buyer-run", "http://buyer").unwrap());
    let seller_endpoint = Arc::new(Endpoint::new("seller", "seller-run", seller_uri).unwrap());
    let settings = || {
        let mut settings = OneShotSettings::decode(include_bytes!(
            "../../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
        ))
        .unwrap();
        settings.cloud_uri = cloud_uri.to_owned();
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
    (
        attach(
            seller,
            seller_generation,
            Arc::clone(&seller_endpoint),
            Arc::clone(&buyer_endpoint),
            false,
        ),
        attach(
            buyer,
            buyer_generation,
            buyer_endpoint,
            seller_endpoint,
            true,
        ),
    )
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn offload_local_and_neighbor_requests_queue_with_function_isolation() {
    use crate::config::{AdmissionProfile, Config, LogFormat, LoggingConfig, SyncQueueConfig};
    use crate::kubernetes_http_fixture::{Fixture, Reply};
    use crate::sync_queue_api::SyncQueueRejectReason;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::timeout;
    use tower::ServiceExt;

    for neighbor in [false, true] {
        let backend = Fixture::start().await;
        let url = |path| format!("http://{}/{path}", backend.addr);
        for path in ["/f", "/g"] {
            backend.set_method_reply("POST", path, Reply::Json(200, json!({"served":path})));
        }
        let (buyer, _, buyer_generation) = external_peer(url("unexpected-buyer")).await;
        let seller = crate::AppState::new(Config {
            experimental_in_memory: true,
            admission_profile: AdmissionProfile::SyncQueue,
            initial_strategy: "shared-queue".into(),
            logging: LoggingConfig {
                format: LogFormat::Json,
                queue_observation: true,
                ..LoggingConfig::default()
            },
            sync_queue: SyncQueueConfig {
                enabled: true,
                admission_enabled: false,
                max_depth: 2,
                ..SyncQueueConfig::default()
            },
            ..Config::default()
        })
        .await
        .unwrap();
        seller.start_background();
        let app = crate::router(seller.clone());
        let seller_generation = register_external(&seller, &app, "f", &url("f")).await;
        register_external(&seller, &app, "g", &url("g")).await;
        let _routes = install_ready_grant(
            &buyer,
            buyer_generation,
            &seller,
            seller_generation,
            &url("seller"),
            &url("unexpected-cloud"),
        );
        let capacity = seller.invocation().capacity();
        capacity.set_effective_concurrency("f", 0);
        capacity.set_effective_concurrency("g", 0);
        let invoke = |function, forwarded| {
            let origin = if neighbor {
                "neighbor-case"
            } else {
                "local-case"
            };
            let mut request = Request::post(format!("/v1/functions/{function}:invoke"))
                .header("content-type", "application/json")
                .header("x-trace-id", format!("{origin}-{function}"));
            if forwarded {
                for (name, value) in [
                    ("x-nanofaas-offload-hop", "1"),
                    ("x-nanofaas-offload-version", "1"),
                    ("x-nanofaas-offload-origin", "buyer@buyer-run"),
                    ("x-nanofaas-offload-epoch", "7"),
                    ("x-nanofaas-offload-assignment", "buyer-grant"),
                ] {
                    request = request.header(name, value);
                }
            }
            app.clone().oneshot(
                request
                    .body(Body::from(r#"{"input":{"b":2,"a":1}}"#))
                    .unwrap(),
            )
        };
        let reservation = |function: &str| {
            seller
                .queue()
                .reserved_counts()
                .get(function)
                .copied()
                .unwrap_or(0)
        };
        let await_reservation = |function: &'static str| async move {
            timeout(Duration::from_secs(2), async {
                while reservation(function) != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        };

        let first = tokio::spawn(invoke("f", neighbor));
        await_reservation("f").await;
        let overflow = invoke("f", neighbor).await.unwrap();
        assert_eq!(overflow.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(reservation("f"), 1);
        let metrics = capacity.sync_metric_snapshot();
        assert_eq!(
            metrics["f"].counters.rejected_by_reason[SyncQueueRejectReason::Depth.index()],
            1
        );
        assert!(!first.is_finished());
        assert!(backend.requests().is_empty());

        let other = tokio::spawn(invoke("g", false));
        await_reservation("g").await;
        assert_eq!(reservation("f"), 1);
        assert!(!other.is_finished());
        assert!(backend.requests().is_empty());
        capacity.set_effective_concurrency("g", 1);
        assert_eq!(
            timeout(Duration::from_secs(2), other)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert!(!first.is_finished());
        assert_eq!(reservation("f"), 1);
        assert_eq!(backend.requests()[0].path(), "/g");

        capacity.set_effective_concurrency("f", 1);
        let first = timeout(Duration::from_secs(2), first)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let later = invoke("f", neighbor).await.unwrap();
        for response in [first, later] {
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["x-nanofaas-execution-node"], "seller");
        }
        let requests = backend.requests();
        let paths: Vec<_> = requests.iter().map(|request| request.path()).collect();
        assert_eq!(paths, ["/g", "/f", "/f"]);
        let metrics = capacity.sync_metric_snapshot();
        assert_eq!(metrics["f"].counters.admitted, 2);
        assert_eq!(metrics["g"].counters.admitted, 1);
        for state in [buyer, seller] {
            state.begin_shutdown();
            state.join_shutdown().await.unwrap();
        }
        backend.shutdown().await;
    }
}

#[cfg(feature = "sync-queue")]
#[test]
fn offload_queue_logs_correlate_local_and_neighbor_attempts() {
    use std::collections::{BTreeMap, BTreeSet};

    // Capture the real stdout of the offload fixture, including the native worker.
    let (_, module) = module_path!().split_once("::").unwrap();
    let test =
        format!("{module}::offload_local_and_neighbor_requests_queue_with_function_isolation");
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        // A serial libtest run otherwise prefixes the first JSON line with the test name.
        .args(["--exact", &test, "--nocapture", "--quiet"])
        .output()
        .unwrap();
    let stdout = std::str::from_utf8(&child.stdout).unwrap();
    assert!(
        child.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(stdout.contains("1 passed; 0 failed"), "{stdout}");
    let events: Vec<serde_json::Value> = stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|value| value["logger"] == "it.unimib.datai.nanofaas.scheduler.QueueObservation")
        .collect();
    assert_eq!(events.len(), 12, "{stdout}");
    let mut pairs = BTreeMap::<(&str, i64), BTreeMap<&str, &serde_json::Value>>::new();
    let mut process_ids = BTreeSet::new();
    for event in &events {
        assert_eq!(event["level"], "INFO");
        let fields = &event["attributes"];
        let execution = fields["executionId"].as_str().unwrap();
        let id = (execution, fields["attempt"].as_i64().unwrap());
        let kind = fields["event"].as_str().unwrap();
        assert!(pairs.entry(id).or_default().insert(kind, fields).is_none());
        let process_id = fields["processId"].as_str().unwrap();
        assert!(!process_id.is_empty());
        process_ids.insert(process_id);
    }
    assert_eq!(process_ids.len(), 1);
    let mut traces = BTreeMap::<&str, usize>::new();
    for ((_, attempt), pair) in pairs {
        assert_eq!(attempt, 1);
        assert_eq!(pair.len(), 2);
        let queued = pair["QUEUED"];
        let dispatched = pair["DISPATCH"];
        assert!(
            dispatched["monotonicNanos"].as_u64().unwrap()
                >= queued["monotonicNanos"].as_u64().unwrap()
        );
        for field in ["processId", "originalId", "function"] {
            assert_eq!(queued[field], dispatched[field]);
        }
        let trace = queued["originalId"].as_str().unwrap();
        assert!(trace.ends_with(queued["function"].as_str().unwrap()));
        *traces.entry(trace).or_default() += 1;
    }
    assert_eq!(
        traces,
        BTreeMap::from([
            ("local-case-f", 2),
            ("local-case-g", 1),
            ("neighbor-case-f", 2),
            ("neighbor-case-g", 1),
        ])
    );
}

#[tokio::test]
async fn offload_managed_errors_preserve_physical_attribution_on_buyer_replay() {
    use crate::docker_engine_tests::ManagedErrorWorker;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use serde_json::Value;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt;

    for (status, error, incarnation, expected_status, attributed) in [
        (500, "HANDLER_ERROR", Some("current"), 502, true),
        (500, "RUNTIME_HANDLER_BUSY", None, 502, false),
        (500, "HANDLER_ERROR", Some("retired"), 502, false),
        (429, "RUNTIME_HANDLER_SATURATED", None, 429, false),
        (503, "RUNTIME_STOPPING", None, 503, false),
    ] {
        let (seller, worker) =
            ManagedErrorWorker::start("f", status, error, incarnation, 5_000, 0).await;
        let crate::registry::DispatchLookup::Available(_, seller_generation) =
            seller.dispatch_lookup("f")
        else {
            panic!("seller did not recover its Docker deployment");
        };
        let (buyer, buyer_app, buyer_generation) =
            external_peer(format!("http://{}/unexpected-buyer", worker.runtime.addr)).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seller_uri = format!("http://{}", listener.local_addr().unwrap());
        let _routes = install_ready_grant(
            &buyer,
            buyer_generation,
            &seller,
            i64::try_from(seller_generation).unwrap(),
            &seller_uri,
            &format!("http://{}/unexpected-cloud", worker.runtime.addr),
        );
        seller.start_background();
        let (stop, closed) = tokio::sync::oneshot::channel::<()>();
        let seller_requests = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&seller_requests);
        let seller_app = crate::router(seller.clone()).layer(axum::middleware::from_fn(
            move |request: Request<Body>, next: axum::middleware::Next| {
                count.fetch_add(1, Ordering::Relaxed);
                next.run(request)
            },
        ));
        let seller_http = tokio::spawn(async move {
            axum::serve(listener, seller_app)
                .with_graceful_shutdown(async {
                    let _ = closed.await;
                })
                .await
                .unwrap();
        });

        let invoke = || {
            buyer_app.clone().oneshot(
                Request::post("/v1/functions/f:invoke")
                    .header("content-type", "application/json")
                    .header("idempotency-key", "managed-error")
                    .body(Body::from(r#"{"input":{"b":2,"a":1}}"#))
                    .unwrap(),
            )
        };
        let first = tokio::spawn(invoke());
        let seller_id = worker.complete().await;
        let first = first.await.unwrap().unwrap();
        let buyer_id = first.headers()["x-execution-id"].clone();
        assert_ne!(buyer_id.to_str().unwrap(), seller_id);
        let replay = invoke().await.unwrap();
        for response in [first, replay] {
            assert_eq!(response.status(), expected_status, "{error}");
            assert_eq!(response.headers()["x-execution-id"], buyer_id);
            assert_eq!(
                response
                    .headers()
                    .get("x-nanofaas-execution-node")
                    .map(|v| v.to_str().unwrap()),
                attributed.then_some("seller"),
                "{error}",
            );
            assert!(
                !response
                    .headers()
                    .contains_key("x-nanofaas-function-status")
            );
            let body: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap())
                    .unwrap();
            assert_eq!(body["executionId"], buyer_id.to_str().unwrap());
            assert_eq!(
                body["headers"]["x-nanofaas-terminal-execution-id"],
                seller_id
            );
            assert_eq!(body["status"], "error");
            assert!(body["headers"].get("x-nanofaas-execution-node").is_none());
            if status != 500 {
                assert_eq!(body["error"]["code"], error);
            }
        }
        let archive = buyer_app
            .clone()
            .oneshot(
                Request::get(format!("/v1/executions/{}", buyer_id.to_str().unwrap()))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(archive.status(), 200);
        let archive: Value =
            serde_json::from_slice(&to_bytes(archive.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(archive["executionId"], buyer_id.to_str().unwrap());
        assert_eq!(
            archive["headers"]["x-nanofaas-terminal-execution-id"],
            seller_id
        );
        assert_eq!(archive["status"], "error");
        assert_eq!(seller_requests.load(Ordering::Relaxed), 1);
        let requests = worker.runtime.requests();
        let posts: Vec<_> = requests
            .iter()
            .filter(|request| request.method == "POST")
            .map(|request| request.path())
            .collect();
        assert_eq!(
            posts,
            ["/invoke"],
            "replay and fallback must not send another POST"
        );

        stop.send(()).unwrap();
        seller_http.await.unwrap();
        for state in [buyer, seller] {
            state.begin_shutdown();
            state.join_shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn waiter_timeout_during_managed_retry_reports_the_last_confirmed_node() {
    use crate::{
        docker_engine_tests::ManagedErrorWorker,
        kubernetes_http_fixture::{Gate, Reply},
        registry::DispatchLookup,
    };
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::{Value, json};
    use std::time::Duration;
    use tokio::time::timeout;
    use tower::ServiceExt;

    let (seller, worker) =
        ManagedErrorWorker::start("f", 500, "HANDLER_ERROR", Some("current"), 5_000, 1).await;
    let DispatchLookup::Available(_, generation) = seller.dispatch_lookup("f") else {
        panic!("seller did not recover its Docker deployment");
    };
    let (buyer, _, buyer_generation) =
        external_peer(format!("http://{}/unexpected-buyer", worker.runtime.addr)).await;
    let _routes = install_ready_grant(
        &buyer,
        buyer_generation,
        &seller,
        i64::try_from(generation).unwrap(),
        "http://seller",
        &format!("http://{}/unexpected-cloud", worker.runtime.addr),
    );
    let retry = Arc::new(Gate::new(2));
    worker.runtime.push(
        "POST",
        "/invoke",
        Reply::Gate {
            gate: Arc::clone(&retry),
            response: Box::new(Reply::Json(200, json!({"retried":true}))),
        },
    );
    seller.start_background();
    let app = crate::router(seller.clone());
    let invoke = |deadline| {
        app.clone().oneshot(
            Request::post("/v1/functions/f:invoke")
                .header("content-type", "application/json")
                .header("idempotency-key", "managed-retry")
                .header("x-timeout-ms", deadline)
                .body(Body::from(r#"{"input":{"b":2,"a":1}}"#))
                .unwrap(),
        )
    };
    let owner = tokio::spawn(invoke("10000"));
    let id = worker.complete().await;
    let limit = Duration::from_secs(3);
    timeout(limit, retry.wait_for_arrivals(1)).await.unwrap();
    let short = invoke("20").await.unwrap();
    assert_eq!(short.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(short.headers()["x-execution-id"], id);
    assert_eq!(
        short
            .headers()
            .get("x-nanofaas-execution-node")
            .and_then(|value| value.to_str().ok()),
        Some("seller")
    );
    assert!(!short.headers().contains_key("x-nanofaas-function-status"));
    let short: Value =
        serde_json::from_slice(&to_bytes(short.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(short["executionId"], id);
    assert_eq!(short["status"], "timeout");
    assert!(!owner.is_finished());

    worker.runtime.set_method_reply(
        "GET",
        &format!("/runtime/executions/{id}"),
        Reply::Json(
            200,
            json!({
                "state":"RELEASED", "incarnation":"current", "executionId":id,
                "dispatchAttempt":"2", "handlerStarted":true, "occupancySeconds":0.001
            }),
        ),
    );
    timeout(limit, retry.arrive_and_wait()).await.unwrap();
    let answer = timeout(limit, owner).await.unwrap().unwrap().unwrap();
    let replay = invoke("10000").await.unwrap();
    for response in [answer, replay] {
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-execution-id"], id);
        assert_eq!(response.headers()["x-nanofaas-execution-node"], "seller");
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(body["status"], "success");
        assert_eq!(body["output"], json!({"retried":true}));
    }
    let requests = worker.runtime.requests();
    let attempts: Vec<_> = requests
        .iter()
        .filter(|request| request.path() == "/invoke")
        .map(|request| {
            request
                .headers
                .iter()
                .find(|(name, _)| name == "x-dispatch-attempt")
                .unwrap()
                .1
                .as_str()
        })
        .collect();
    assert_eq!(attempts, ["1", "2"]);
    for state in [buyer, seller] {
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn offload_ready_assignment_crosses_http_once() {
    use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};
    use crate::offload_invocation::{IngressRoute, RouteRefusal};
    use axum::http::{HeaderMap, HeaderValue};
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::{Value, json};
    use std::time::Duration;
    use tower::ServiceExt;

    let backend = Fixture::start().await;
    let remote_result = Arc::new(Gate::new(2));
    backend.push(
        "POST",
        "/seller",
        Reply::Gate {
            gate: Arc::clone(&remote_result),
            response: Box::new(Reply::Json(200, json!({"served":"seller"}))),
        },
    );
    let (buyer, buyer_app, buyer_generation) =
        external_peer(format!("http://{}/unexpected-buyer", backend.addr)).await;
    let (seller, seller_app, seller_generation) =
        external_peer(format!("http://{}/seller", backend.addr)).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let seller_uri = format!("http://{}", listener.local_addr().unwrap());
    let (stop, closed) = tokio::sync::oneshot::channel::<()>();
    let seller_http = tokio::spawn(async move {
        axum::serve(listener, seller_app)
            .with_graceful_shutdown(async {
                let _ = closed.await;
            })
            .await
            .unwrap();
    });
    let ((seller_routes, _seller_peers), (_buyer_routes, buyer_peers)) = install_ready_grant(
        &buyer,
        buyer_generation,
        &seller,
        seller_generation,
        &seller_uri,
        &format!("http://{}/unexpected-cloud", backend.addr),
    );
    let seller_ingress = seller.offload_ingress().unwrap();
    let select_neighbor = |origin: &'static str, epoch: &'static str, body: &str| {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("x-nanofaas-offload-hop", "1"),
            ("x-nanofaas-offload-version", "1"),
            ("x-nanofaas-offload-origin", origin),
            ("x-nanofaas-offload-epoch", epoch),
            ("x-nanofaas-offload-assignment", "obsolete-grant"),
        ] {
            headers.insert(name, HeaderValue::from_static(value));
        }
        seller_ingress.select(
            "f",
            seller_generation as u64,
            serde_json::from_str(body).unwrap(),
            &headers,
        )
    };
    let calibrated = r#"{"b":2,"a":1}"#;
    let Ok(Some(IngressRoute::Local(fence))) = select_neighbor("buyer@buyer-run", "6", calibrated)
    else {
        panic!("a prior epoch from a live neighbor must use local admission");
    };
    let seller_target =
        crate::execution_runtime_api::FunctionGeneration::new("f", seller_generation as u64)
            .unwrap();
    assert!(fence.admit(&seller_target, || true));
    for (origin, epoch, reason) in [
        ("unknown@buyer-run", "6", "native ready assignment required"),
        ("buyer@retired-run", "6", "native ready assignment required"),
        ("buyer@buyer-run", "7", "inbound assignment absent"),
        ("buyer@buyer-run", "8", "native ready assignment required"),
    ] {
        assert!(matches!(
            select_neighbor(origin, epoch, calibrated),
            Err(RouteRefusal::Admission(actual)) if actual == reason
        ));
    }
    assert!(matches!(
        select_neighbor("buyer@buyer-run", "6", r#"{"a":1,"b":3}"#),
        Err(RouteRefusal::Calibration)
    ));
    let buyer_timing = || {
        buyer
            .invocation()
            .capacity()
            .function_timer_snapshot("f")
            .unwrap()
    };
    assert_eq!(buyer_timing().e2e.count, 0);
    let invoke = |timeout_ms: &'static str, key: Option<&'static str>| {
        let mut request = Request::post("/v1/functions/f:invoke")
            .header("content-type", "application/json")
            .header("x-timeout-ms", timeout_ms);
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        buyer_app.clone().oneshot(
            request
                .body(Body::from(r#"{"input":{"b":2,"a":1}}"#))
                .unwrap(),
        )
    };
    let key = Some("shared-offload");
    let owner = tokio::spawn(invoke("5000", key));
    tokio::time::timeout(Duration::from_secs(2), async {
        while backend.requests().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the owner must reach the seller backend");
    let short = invoke("40", key).await.unwrap();
    assert_eq!(short.status(), StatusCode::REQUEST_TIMEOUT);
    assert!(!short.headers().contains_key("x-nanofaas-function-status"));
    assert!(!short.headers().contains_key("x-nanofaas-execution-node"));
    let id = short.headers()["x-execution-id"].clone();
    let short_body = to_bytes(short.into_body(), 8192).await.unwrap();
    let short_body: Value = serde_json::from_slice(&short_body).unwrap();
    assert_eq!(short_body["status"], "timeout");
    assert_eq!(short_body["executionId"], id.to_str().unwrap());
    assert!(short_body.get("waiterTimedOut").is_none());
    assert!(!owner.is_finished());
    assert_eq!(buyer_timing().e2e.count, 0);

    tokio::time::timeout(Duration::from_secs(1), remote_result.arrive_and_wait())
        .await
        .unwrap();
    let response = owner.await.unwrap().unwrap();
    assert_eq!(response.headers()["x-execution-id"], id);
    assert_eq!(
        response.headers().get("x-nanofaas-execution-node"),
        Some(&HeaderValue::from_static("seller"))
    );
    let status = response.status();
    let body = to_bytes(response.into_body(), 8192).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let response: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(response["output"]["served"], "seller");
    assert!(
        response["headers"]
            .get("x-nanofaas-execution-node")
            .is_none()
    );
    let replay = invoke("5000", key).await.unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(replay.headers()["x-execution-id"], id);
    assert_eq!(
        replay.headers().get("x-nanofaas-execution-node"),
        Some(&HeaderValue::from_static("seller"))
    );
    let replay = to_bytes(replay.into_body(), 8192).await.unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&replay).unwrap(), response);
    let timing = buyer_timing();
    assert_eq!(timing.e2e.count, 1, "the buyer records one terminal sample");
    assert!(timing.e2e.sum_nanos > 0);
    let requests = backend.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path(), "/seller");

    backend.push(
        "POST",
        "/seller",
        Reply::Json(200, json!({"served":"seller again"})),
    );
    let fresh = invoke("5000", None).await.unwrap();
    assert_eq!(fresh.status(), StatusCode::OK);
    assert_ne!(fresh.headers()["x-execution-id"], id);
    assert_eq!(fresh.headers()["x-nanofaas-execution-node"], "seller");
    let requests = backend.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].path(), "/seller");

    let (mut plan, snapshot) = {
        let publication = seller_routes.borrow();
        let RoutePublication::Active(router, snapshot) = &*publication else {
            panic!("expected active seller plan");
        };
        (router.plan().as_ref().clone(), snapshot.clone())
    };
    plan.functions.get_mut("f").unwrap().inbound.clear();
    seller_routes.send_replace(RoutePublication::Active(
        Arc::new(
            PlanRouter::new(plan, false, Some(Instant::now() + Duration::from_secs(30))).unwrap(),
        ),
        snapshot,
    ));
    let refusal = invoke("5000", Some("missing-grant")).await.unwrap();
    assert_eq!(refusal.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(refusal.headers()["x-nanofaas-offloaded"], seller_uri);
    assert!(!refusal.headers().contains_key("x-execution-id"));
    assert!(
        !refusal
            .headers()
            .contains_key("x-nanofaas-terminal-execution-id")
    );
    let body: Value =
        serde_json::from_slice(&to_bytes(refusal.into_body(), 8192).await.unwrap()).unwrap();
    let message = body["message"].as_str().unwrap();
    assert_eq!(body["error"], "OFFLOAD_FAILED");
    let reason: Value = serde_json::from_str(
        message
            .strip_prefix(&format!("remote {seller_uri} returned 429: "))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        reason,
        json!({"error":"ONE_SHOT_ADMISSION_REJECTED", "message":"inbound assignment absent"})
    );
    let replay = invoke("5000", Some("missing-grant")).await.unwrap();
    assert_eq!(replay.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(
        !replay
            .headers()
            .contains_key("x-nanofaas-terminal-execution-id")
    );
    let replay: Value =
        serde_json::from_slice(&to_bytes(replay.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(
        replay["error"],
        json!({"code":"OFFLOAD_FAILED", "message":message})
    );
    assert!(replay["executionId"].as_str().is_some());
    assert_eq!(backend.requests().len(), 2);

    let target =
        crate::execution_runtime_api::FunctionGeneration::new("f", buyer_generation as u64)
            .unwrap();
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
