use super::*;
use crate::autoscaler_module::worker::ROLLOUT_PROGRESS_WINDOW;

#[test]
fn retired_generation_cannot_publish_scaling_gauges_for_its_replacement() {
    use crate::capacity::CapacityRegistry;
    use crate::execution_runtime_api::FunctionGeneration;

    let capacity = CapacityRegistry::new();
    let first = FunctionGeneration::new("echo", 1).unwrap();
    let replacement = FunctionGeneration::new("echo", 2).unwrap();
    capacity.install_generation("echo", first.clone(), 20, 100);
    capacity.record_scaling_decision(&first, recommendation(3, false));
    assert_eq!(
        capacity.scaling_decision_snapshot()["echo"].desired_replicas,
        3
    );

    capacity.retire_generation(&first);
    capacity.install_generation("echo", replacement.clone(), 20, 100);
    capacity.record_scaling_decision(&first, recommendation(4, false));
    assert!(capacity.scaling_decision_snapshot().is_empty());

    capacity.record_scaling_decision(&replacement, recommendation(2, false));
    capacity.record_scaling_decision(&first, recommendation(5, false));
    assert_eq!(
        capacity.scaling_decision_snapshot()["echo"].desired_replicas,
        2
    );
}

fn recommendation(replicas: i32, downscale_signal: bool) -> ScalingDecision {
    ScalingDecision {
        current_replicas: 2,
        recommended_replicas: replicas,
        desired_replicas: replicas,
        effective_replicas: 2,
        max_ratio: 1.0,
        downscale_signal,
        incomplete: false,
    }
}

#[tokio::test]
async fn autoscaler_removes_rollout_history_and_cooldowns_before_name_reuse() {
    use crate::catalog::CatalogEntry;

    let state = AppState::new(crate::Config {
        experimental_in_memory: true,
        ..crate::Config::default()
    })
    .await
    .unwrap();
    let entry = CatalogEntry::new(
        serde_json::from_value(serde_json::json!({
            "name": "echo", "image": "unused", "executionMode": "DEPLOYMENT",
            "scalingConfig": {"strategy": "INTERNAL", "minReplicas": 1, "maxReplicas": 5}
        }))
        .unwrap(),
        None,
    );
    let register = || {
        state.with_registry(|registry| {
            registry
                .register_entry(entry.clone(), 1, 64 * 1024)
                .unwrap();
            registry.generation("echo").unwrap()
        })
    };
    let first = register();
    let start = Instant::now();
    let mut functions = HashMap::new();
    evaluate(&state, &mut functions, start).await;
    let history = functions
        .get_mut(&first)
        .expect("the worker sees the first registration");
    assert!(!history.rollout_stuck(start, 4, 1));
    assert!(!history.zero_window_elapsed(start, true));
    let reused = start + ROLLOUT_PROGRESS_WINDOW;
    assert!(history.rollout_stuck(reused, 4, 1));
    assert!(history.zero_window_elapsed(reused, true));
    history.applied(reused, true);
    let grow = recommendation(3, false);
    assert!(!history.should_apply(reused, 2, 2, grow, false));

    state.with_registry(|registry| assert!(registry.detach("echo").is_some()));
    evaluate(&state, &mut functions, start).await;
    assert!(functions.is_empty());
    let replacement = register();
    assert_ne!(replacement, first);
    evaluate(&state, &mut functions, start).await;
    let history = functions
        .get_mut(&replacement)
        .expect("the worker sees the recreated function");
    assert!(!history.rollout_stuck(reused, 4, 1));
    assert!(!history.should_apply(reused, 2, 2, recommendation(0, true), false));
    assert!(history.should_apply(reused, 2, 2, grow, false));
    assert_eq!(functions.len(), 1);

    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}
