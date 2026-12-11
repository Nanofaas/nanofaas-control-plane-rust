//! Worker integration with the Kubernetes replica observation boundary.

use super::*;

#[tokio::test]
async fn autoscaler_restarts_idle_window_after_failed_observations_and_immediate_replacement() {
    use crate::{
        catalog::CatalogEntry,
        execution_runtime_api::FunctionGeneration,
        kubernetes_client::SharedTokenClient,
        kubernetes_http_fixture::{Fixture, Reply},
        kubernetes_provider::KubernetesProvider,
        kubernetes_resources::KubernetesResourceBuilder,
    };
    use serde_json::json;
    use std::sync::Arc;

    const DEPLOYMENT: &str = "/apis/apps/v1/namespaces/probe/deployments/fn-echo";
    let fixture = Fixture::start().await;
    let mut kube_config = kube::Config::new(format!("http://{}", fixture.addr).parse().unwrap());
    kube_config.default_namespace = "probe".into();
    kube_config.default_retry = false;
    kube_config.read_timeout = None;
    let provider = KubernetesProvider::new(
        SharedTokenClient::for_watch(kube_config).unwrap(),
        "probe".into(),
        KubernetesResourceBuilder::new(None, None),
    );
    let state = AppState::new_with_managed_provider(
        crate::Config {
            experimental_in_memory: true,
            ..crate::Config::default()
        },
        Arc::new(provider),
    )
    .await
    .unwrap();
    let entry = CatalogEntry::new(
        serde_json::from_value(json!({
            "name": "echo", "image": "unused", "executionMode": "DEPLOYMENT",
            "scalingConfig": {"strategy": "INTERNAL", "minReplicas": 0, "maxReplicas": 1,
                "metrics": [{"type": "rps", "target": "100"}]}
        }))
        .unwrap(),
        None,
    );
    let capacity = state.invocation().capacity();
    let register = || {
        let id = state.with_registry(|registry| {
            registry
                .register_entry(entry.clone(), 1, 64 * 1024)
                .unwrap();
            registry.generation("echo").unwrap()
        });
        let generation = FunctionGeneration::new("echo", id).unwrap();
        let (installed, _) = capacity.install_generation("echo", generation.clone(), 1, 4);
        assert_eq!(installed, generation);
        assert!(capacity.is_active(&generation));
        generation
    };
    let healthy = Reply::Json(
        200,
        json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "fn-echo", "namespace": "probe", "generation": 1},
            "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "echo"}},
                "template": {"metadata": {"labels": {"app": "echo"}},
                    "spec": {"containers": [{"name": "fn", "image": "unused"}]}}},
            "status": {"observedGeneration": 1, "readyReplicas": 1}
        }),
    );
    let original = register();
    let started = Instant::now();
    let mut functions = HashMap::new();
    fixture.set_method_reply("GET", DEPLOYMENT, healthy.clone());
    evaluate(&state, &mut functions, started).await;
    assert!(functions[&original.id].idle_since.is_some());

    let verify_fresh_window = |history: &mut FunctionScaling, before_sample| {
        let idle_since = history
            .idle_since
            .expect("a healthy quiet sample starts a window");
        assert!(idle_since >= before_sample);
        let deadline = idle_since + SCALE_TO_ZERO_IDLE;
        let zero = calculate(
            entry.spec.scaling_config.as_ref().unwrap(),
            1,
            crate::scaling_decision::ScalingMetrics::default(),
        )
        .unwrap();
        assert_eq!(zero.desired_replicas, 0);
        assert!(!history.should_apply(deadline - Duration::from_nanos(1), 1, 1, zero, false));
        assert!(history.should_apply(deadline, 1, 1, zero, false));
    };
    for (interruption, times_out) in [(Reply::Status(503), false), (Reply::Hold, true)] {
        // Make the last healthy window eligible for zero before the fault.
        functions.get_mut(&original.id).unwrap().idle_since =
            Some(Instant::now() - SCALE_TO_ZERO_IDLE);
        let requests_before = fixture.requests().len();
        fixture.push("GET", DEPLOYMENT, interruption);
        let observing = Instant::now();
        evaluate(&state, &mut functions, started).await;
        if times_out {
            assert!(observing.elapsed() >= OBSERVATION_TIMEOUT);
        }
        assert_eq!(fixture.requests().len(), requests_before + 1);
        assert!(functions[&original.id].idle_since.is_none());
        let before_sample = Instant::now();
        evaluate(&state, &mut functions, started).await;
        verify_fresh_window(functions.get_mut(&original.id).unwrap(), before_sample);
    }

    functions.get_mut(&original.id).unwrap().idle_since = Some(Instant::now() - SCALE_TO_ZERO_IDLE);
    state.with_registry(|registry| assert!(registry.detach("echo").is_some()));
    capacity.retire_generation(&original);
    let replacement = register();
    assert_ne!(replacement, original);
    assert!(
        functions.contains_key(&original.id),
        "no worker tick saw the gap"
    );
    let before_sample = Instant::now();
    evaluate(&state, &mut functions, started).await;
    assert!(!functions.contains_key(&original.id));
    verify_fresh_window(functions.get_mut(&replacement.id).unwrap(), before_sample);
    assert!(
        fixture
            .requests()
            .iter()
            .all(|request| request.method == "GET" && request.path() == DEPLOYMENT)
    );

    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
    fixture.shutdown().await;
}
