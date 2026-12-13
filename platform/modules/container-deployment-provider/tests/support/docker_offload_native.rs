use super::{DockerLifecycle, FunctionSpec, Value, generation_of, json, negotiate_echo};

#[tokio::test]
#[ignore = "requires a private local Docker socket and the original SDK fixture image"]
async fn docker_native_one_shot_epoch_opens_and_retires_real_replicas() {
    use crate::offload_actuation::EpochActuation;
    use crate::{AppState, Config};
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use http_body_util::BodyExt;
    use std::{collections::BTreeMap, sync::Arc, time::Duration};
    use tower::ServiceExt;

    let socket = std::env::var("NANOFAAS_NATIVE_OFFLOAD_DOCKER_SOCKET").unwrap();
    let image = std::env::var("NANOFAAS_NATIVE_OFFLOAD_IMAGE_ID").unwrap();
    assert!(socket.starts_with('/'));
    assert!(image.starts_with("sha256:") && image.len() == 71);
    let docker_host = format!("unix://{socket}");
    let catalog_path = std::path::Path::new(&socket).with_file_name("offload-catalog.json");
    assert!(!catalog_path.exists());
    let mut config = Config {
        catalog_path,
        ..Config::default()
    };
    config.container_local.runtime_adapter = "docker-java".into();
    let provider = Arc::new(
        crate::docker_lifecycle::from_config(
            &config.container_local,
            Some(std::ffi::OsStr::new(&docker_host)),
        )
        .await
        .unwrap(),
    );
    let spec: FunctionSpec = serde_json::from_value(json!({
        "name": "echo", "image": image, "executionMode": "DEPLOYMENT", "runtimeMode": "HTTP",
        "timeoutMs": 5_000, "concurrency": 2, "maxRetries": 0,
        "env": {"PORT": "8080", "NANOFAAS_ONE_SHOT_PROFILE": "true", "NANOFAAS_MAX_CONCURRENT_HANDLERS": "1"},
        "scalingConfig": {"minReplicas": 0, "maxReplicas": 2}
    })).unwrap();
    let spec =
        crate::resolve::resolve(spec, config.function_defaults, config.max_lifetime).unwrap();
    let state = AppState::new_with_container_provider(config, Arc::clone(&provider))
        .await
        .unwrap();
    state.register_function(spec).await.unwrap();
    let target = generation_of(&state, "echo");
    let capacity = state.invocation().capacity();
    let start = tokio::time::Instant::now();
    let period = Duration::from_secs(60);
    let mut coordinator = negotiate_echo(target.id, 2, 1, "native-session", start, period);
    let mut epoch =
        EpochActuation::from_logical_auction(&mut coordinator, Duration::from_secs(5)).unwrap();
    epoch
        .stage_local(
            &state,
            coordinator.auction(),
            &BTreeMap::from([("echo", 2.0)]),
            false,
        )
        .await
        .unwrap();
    assert!(epoch.router().is_some());
    let physical = provider.replica_status("echo", 2).await.unwrap();
    assert_eq!(physical.ready_replicas, 2);
    assert!(!capacity.can_dispatch(&target));
    let app = crate::router(state.clone());
    let invocation = || {
        Request::post("/v1/functions/echo:invoke")
            .header("Content-Type", "application/json")
            .body(Body::from(
                r#"{"input":{"iterations":0,"working_set_bytes":0,"seed":37}}"#,
            ))
            .unwrap()
    };
    let blocked = app.clone().oneshot(invocation()).await.unwrap();
    assert!(
        matches!(
            blocked.status(),
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        ),
        "staged replicas must reject API admission, got {}",
        blocked.status()
    );

    epoch.open_local(&state).await.unwrap();
    epoch.finish(&state, true).unwrap();
    assert!(epoch.readiness().is_some());
    let answer = app.clone().oneshot(invocation()).await.unwrap();
    assert_eq!(answer.status(), StatusCode::OK);
    let reply: Value =
        serde_json::from_slice(&answer.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(reply["status"], "success");
    assert_eq!(reply["output"], 37);

    epoch.retire(&state).await.unwrap();
    assert!(epoch.router().is_none());
    assert!(provider.acquire("echo", "after-retire", 1).is_none());
    let replicas = app
        .clone()
        .oneshot(
            Request::get("/v1/functions/echo/replicas")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replicas.status(), StatusCode::OK);
    let replicas: Value =
        serde_json::from_slice(&replicas.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(replicas["readyReplicas"], 0);
    let deleted = app
        .oneshot(
            Request::delete("/v1/functions/echo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    state.join_shutdown().await.unwrap();
}
