//! Durable lifecycle regressions for outbound pool Slice 3b.
//!
//! Included privately inside `state` under `cfg(test)` so the existing owned
//! mutation pause/fault hooks remain test-only. No public testing interface is
//! added. Socket reuse and EOF are observed against a real loopback fixture.
use super::*;
use crate::catalog_coordinator::TestPause;
use crate::http_pool_fixture::{Fixture, Mode};
use axum::body::Body;
use axum::http::Request;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::time::{Instant, sleep, timeout};
use tower::ServiceExt;

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-pool-durable-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("create durable test directory");
        Self(path)
    }

    fn catalog(&self) -> PathBuf {
        self.0.join("functions.json")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn durable_config(catalog: PathBuf) -> Config {
    Config {
        experimental_in_memory: false,
        catalog_path: catalog,
        http_pool_max_connections: 1,
        http_pool_pending_acquire_max_count: 2,
        http_pool_pending_acquire_timeout_ms: 5_000,
        ..Config::default()
    }
}

fn resolved(name: &str, endpoint: &str) -> ResolvedFunctionSpec {
    crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name": name,
            "image": "unused",
            "executionMode": "EXTERNAL",
            "endpointUrl": endpoint,
            "timeoutMs": 3_000,
            "concurrency": 2,
            "queueSize": 4,
            "maxRetries": 0
        }))
        .expect("spec JSON"),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(30 * 60),
    )
    .expect("valid spec")
}

async fn invoke(state: &AppState, name: &str) -> u16 {
    let response = crate::api::router(state.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":1}"#))
                .expect("invoke request"),
        )
        .await
        .expect("router response");
    response.status().as_u16()
}

async fn wait_until(mut predicate: impl FnMut() -> bool, label: &str) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if predicate() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {label}");
        sleep(Duration::from_millis(2)).await;
    }
}

struct ReleasePause(Arc<TestPause>);

impl Drop for ReleasePause {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn canceled_accepted_durable_delete_still_retires_destination() {
    let fixture = Fixture::start(Mode::Normal).await;
    let scratch = Scratch::new("canceled-delete");
    let state = AppState::new(durable_config(scratch.catalog()))
        .await
        .expect("persistent state");
    state
        .register_function(resolved("durable_delete", &fixture.url("/delete")))
        .await
        .expect("registration");
    assert_eq!(invoke(&state, "durable_delete").await, 200);
    wait_until(|| fixture.accepts() >= 1, "warmed durable socket").await;

    let pause = TestPause::new();
    let _release = ReleasePause(Arc::clone(&pause));
    state.arm_catalog_pause(Arc::clone(&pause));
    let caller = {
        let state = state.clone();
        tokio::spawn(async move { state.remove_function("durable_delete").await })
    };
    timeout(Duration::from_secs(2), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the durable delete must reach its owned save");

    caller.abort();
    assert!(caller.await.expect_err("aborted caller").is_cancelled());
    pause.release();
    state
        .join_catalog_mutations()
        .await
        .expect("accepted delete must finish after caller cancellation");
    assert!(state.get_function("durable_delete").is_none());
    wait_until(|| fixture.eofs() >= 1, "retired durable idle socket").await;

    state.begin_shutdown();
    state.join_shutdown().await.expect("owned shutdown");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_durable_delete_save_leaves_destination_reusable() {
    let fixture = Fixture::start(Mode::Normal).await;
    let scratch = Scratch::new("failed-delete");
    let state = AppState::new(durable_config(scratch.catalog()))
        .await
        .expect("persistent state");
    state
        .register_function(resolved("durable_kept", &fixture.url("/kept")))
        .await
        .expect("registration");
    assert_eq!(invoke(&state, "durable_kept").await, 200);
    wait_until(|| fixture.accepts() >= 1, "warmed durable socket").await;

    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterFileSync);
    let error = state
        .remove_function("durable_kept")
        .await
        .expect_err("the injected pre-rename failure must reject the delete");
    assert!(
        matches!(error, MutationError::SaveFailed(_)),
        "a failed save is not a committed delete: {error:?}"
    );
    assert!(state.get_function("durable_kept").is_some());

    assert_eq!(invoke(&state, "durable_kept").await, 200);
    assert_eq!(
        fixture.accepts(),
        1,
        "a rejected durable delete must not retire the destination"
    );
    assert_eq!(
        fixture.connection_paths()[0].len(),
        2,
        "the function must remain dispatchable over the retained socket"
    );
    assert_eq!(
        fixture.eofs(),
        0,
        "a rejected durable delete must not close the idle socket"
    );

    state.begin_shutdown();
    state.join_shutdown().await.expect("owned shutdown");
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_supported_and_noop_patches_keep_reference_and_last_delete_retires() {
    let fixture = Fixture::start(Mode::Normal).await;
    let scratch = Scratch::new("durable-patch");
    let state = AppState::new(durable_config(scratch.catalog()))
        .await
        .expect("persistent state");
    state
        .register_function(resolved("durable_patch", &fixture.url("/patched")))
        .await
        .expect("registration");
    assert_eq!(invoke(&state, "durable_patch").await, 200);
    wait_until(|| fixture.accepts() >= 1, "warmed durable socket").await;

    let supported = FunctionUpdateRequest {
        concurrency: None,
        timeout_ms: Some(2_500),
        max_retries: None,
        concurrency_control: None,
        ..Default::default()
    };
    state
        .update_function("durable_patch", supported)
        .await
        .expect("supported durable patch");
    assert_eq!(invoke(&state, "durable_patch").await, 200);
    assert_eq!(
        fixture.accepts(),
        1,
        "a supported durable PATCH must not retire the address pool"
    );
    assert_eq!(
        fixture.connection_paths()[0].len(),
        2,
        "the post-PATCH durable invocation must reuse the retained socket"
    );

    let noop = FunctionUpdateRequest {
        concurrency: None,
        timeout_ms: Some(2_500),
        max_retries: None,
        concurrency_control: None,
        ..Default::default()
    };
    state
        .update_function("durable_patch", noop)
        .await
        .expect("no-op durable patch");
    assert_eq!(invoke(&state, "durable_patch").await, 200);
    assert_eq!(
        fixture.accepts(),
        1,
        "a no-op durable PATCH must neither retire nor double-count the address reference"
    );
    assert_eq!(
        fixture.connection_paths()[0].len(),
        3,
        "the no-op PATCH invocation must reuse the same durable socket"
    );

    state
        .remove_function("durable_patch")
        .await
        .expect("durable delete")
        .expect("registered function");
    wait_until(
        || fixture.eofs() >= 1,
        "retired durable socket after supported and no-op PATCHes",
    )
    .await;

    state.begin_shutdown();
    state.join_shutdown().await.expect("owned shutdown");
    fixture.shutdown().await;
}
