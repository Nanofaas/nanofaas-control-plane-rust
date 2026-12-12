//! Include inside catalog_coordinator: observations must not perform cleanup.
use super::*;

#[tokio::test]
async fn sequential_mutations_do_not_retain_completed_tasks_without_test_cleanup() {
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let mut scratch = None;
    for suffix in 0..32 {
        let path = std::env::temp_dir().join(format!(
            "nanofaas-coordinator-review-{}-{suffix}",
            std::process::id()
        ));
        match std::fs::create_dir(&path) {
            Ok(()) => {
                scratch = Some(Scratch(path));
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("create test directory: {error}"),
        }
    }
    let scratch = scratch.expect("unique owned test directory");
    let coordinator = CatalogCoordinator::new(
        Some(Catalog::new(scratch.0.join("functions.json"))),
        #[cfg(feature = "k8s-deployment-provider")]
        None,
        #[cfg(all(unix, feature = "container-deployment-provider"))]
        None,
        #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
        None,
        CatalogLimits {
            max_functions: 8,
            max_bytes: 1024 * 1024,
        },
        Arc::new(Mutex::new(Registry::new())),
        1024 * 1024,
        std::time::Duration::from_secs(30 * 60),
        crate::config::FunctionDefaults::default(),
        crate::invocation::InvocationShared::new(crate::Config {
            experimental_in_memory: true,
            ..crate::Config::default()
        })
        .unwrap(),
        Arc::new(crate::capacity::CapacityRegistry::new()),
    );
    for _ in 0..32 {
        let spec = crate::resolve::resolve(
            serde_json::from_value(serde_json::json!({
                "name":"churn", "image":"unused", "executionMode":"EXTERNAL",
                "endpointUrl":"http://127.0.0.1:1/", "maxRetries":0
            }))
            .unwrap(),
            crate::config::FunctionDefaults::default(),
            std::time::Duration::from_secs(30 * 60),
        )
        .unwrap();
        coordinator.register(spec).await.unwrap();
        coordinator
            .remove("churn")
            .await
            .unwrap()
            .expect("registered function");
        tokio::task::yield_now().await;
    }
    // Deliberately do not use retained_task_count(): a measurement must not
    // prune tasks and thereby hide retention in the production path.
    let raw_count = coordinator.inner.lock().unwrap().tasks.len();
    coordinator.join().await.unwrap();
    assert!(
        raw_count <= MAX_PENDING_MUTATIONS + 1,
        "{raw_count} task handles retained after 64 completed mutations; observation did not clean them"
    );
}

#[tokio::test]
async fn body_started_before_uncertain_commit_cannot_admit_an_invocation_after_it() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};
    use tower::ServiceExt;

    struct PausedBody {
        receiver: oneshot::Receiver<()>,
        entered: Arc<AtomicBool>,
        sent: bool,
    }
    impl hyper::body::Body for PausedBody {
        type Data = axum::body::Bytes;
        type Error = std::convert::Infallible;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
            if self.sent {
                return Poll::Ready(None);
            }
            self.entered.store(true, Ordering::SeqCst);
            match Pin::new(&mut self.receiver).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(_) => {
                    self.sent = true;
                    Poll::Ready(Some(Ok(hyper::body::Frame::data(
                        axum::body::Bytes::from_static(br#"{"input":1}"#),
                    ))))
                }
            }
        }
    }
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let mut scratch = None;
    for suffix in 0..32 {
        let path = std::env::temp_dir().join(format!(
            "nanofaas-failclosed-review-{}-{suffix}",
            std::process::id()
        ));
        match std::fs::create_dir(&path) {
            Ok(()) => {
                scratch = Some(Scratch(path));
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("create test directory: {error}"),
        }
    }
    let scratch = scratch.unwrap();
    let state = crate::AppState::new(crate::Config {
        catalog_path: scratch.0.join("functions.json"),
        ..crate::Config::default()
    })
    .await
    .unwrap();
    let make_spec = |name| {
        crate::resolve::resolve(
            serde_json::from_value(serde_json::json!({
                "name":name,"image":"unused","executionMode":"EXTERNAL",
                "endpointUrl":"http://127.0.0.1:1/","timeoutMs":100,"maxRetries":0
            }))
            .unwrap(),
            crate::config::FunctionDefaults::default(),
            std::time::Duration::from_secs(30 * 60),
        )
        .unwrap()
    };
    state
        .register_function(make_spec("slow-body"))
        .await
        .unwrap();
    let (release, receiver) = oneshot::channel();
    let entered = Arc::new(AtomicBool::new(false));
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/functions/slow-body:invoke")
        .header("Content-Type", "application/json")
        .body(axum::body::Body::new(PausedBody {
            receiver,
            entered: entered.clone(),
            sent: false,
        }))
        .unwrap();
    let router = crate::router(state.clone());
    let response = tokio::spawn(async move { router.oneshot(request).await.unwrap() });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !entered.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("request must pass initial checks and begin reading its body");
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterRename);
    assert!(matches!(
        state.register_function(make_spec("uncertain")).await,
        Err(MutationError::CommitUncertain(_))
    ));
    assert!(state.catalog_failed());
    release.send(()).unwrap();
    let response = response.await.unwrap();
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    assert_eq!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "a request paused while reading its body bypassed the failed-catalog admission gate"
    );
}

#[tokio::test]
async fn blocking_task_panic_after_rename_is_not_reported_as_an_uncommitted_save() {
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let mut scratch = None;
    for suffix in 0..32 {
        let path = std::env::temp_dir().join(format!(
            "nanofaas-commit-panic-review-{}-{suffix}",
            std::process::id()
        ));
        match std::fs::create_dir(&path) {
            Ok(()) => {
                scratch = Some(Scratch(path));
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("create test directory: {error}"),
        }
    }
    let scratch = scratch.unwrap();
    let path = scratch.0.join("functions.json");
    let state = crate::AppState::new(crate::Config {
        catalog_path: path.clone(),
        ..crate::Config::default()
    })
    .await
    .unwrap();
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::PanicAfterRename);
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name":"renamed","image":"unused","executionMode":"EXTERNAL",
            "endpointUrl":"http://127.0.0.1:1/","maxRetries":0
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        std::time::Duration::from_secs(30 * 60),
    )
    .unwrap();
    let result = state.register_function(spec).await;
    let failed = state.catalog_failed();
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    assert!(
        std::fs::read_to_string(path).unwrap().contains("renamed"),
        "rename really happened before panic"
    );
    assert!(
        matches!(result, Err(MutationError::CommitUncertain(_))),
        "unknown save stage cannot promise noncommit: {result:?}"
    );
    assert!(
        failed,
        "a failed blocking task after rename must close admission"
    );
}

#[tokio::test]
async fn server_shutdown_does_not_abandon_catalog_save_at_transport_drain_deadline() {
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    struct Release(Arc<TestPause>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let mut scratch = None;
    for suffix in 0..32 {
        let path = std::env::temp_dir().join(format!(
            "nanofaas-shutdown-catalog-review-{}-{suffix}",
            std::process::id()
        ));
        match std::fs::create_dir(&path) {
            Ok(()) => {
                scratch = Some(Scratch(path));
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("create test directory: {error}"),
        }
    }
    let scratch = scratch.unwrap();
    let state = crate::AppState::new(crate::Config {
        catalog_path: scratch.0.join("functions.json"),
        shutdown_drain_ms: 1,
        ..crate::Config::default()
    })
    .await
    .unwrap();
    let pause = TestPause::new();
    let _release_on_failure = Release(pause.clone());
    state.arm_catalog_pause(pause.clone());
    let caller = {
        let state = state.clone();
        tokio::spawn(async move {
            let spec = crate::resolve::resolve(
                serde_json::from_value(serde_json::json!({
                    "name":"shutdown-owned","image":"unused","executionMode":"EXTERNAL",
                    "endpointUrl":"http://127.0.0.1:1/","maxRetries":0
                }))
                .unwrap(),
                crate::config::FunctionDefaults::default(),
                std::time::Duration::from_secs(30 * 60),
            )
            .unwrap();
            state.register_function(spec).await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let api = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let management = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let serving = crate::serve_with_shutdown(state.clone(), api, management, async {});
    tokio::pin!(serving);
    // The shutdown signal is already ready. Closing sockets may be bounded,
    // but the accepted filesystem transaction remains explicitly paused.
    let early = tokio::time::timeout(std::time::Duration::from_millis(30), &mut serving).await;
    let abandoned = early.is_ok();
    pause.release();
    let result = match early {
        Ok(result) => result,
        Err(_) => serving.await,
    };
    caller.await.unwrap().unwrap();
    assert!(state.get_function("shutdown-owned").is_some());
    assert!(
        !abandoned,
        "server returned before its accepted catalog transaction completed: {result:?}"
    );
    result.unwrap();
}

#[path = "catalog_capacity_root_review.rs"]
mod production_capacity_review;
