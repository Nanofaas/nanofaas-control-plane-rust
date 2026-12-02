//! Independent ownership check: deletion includes retirement, not just disk.
use super::*;

#[tokio::test]
async fn canceled_delete_caller_does_not_leave_its_retry_waiting() {
    use crate::catalog_coordinator::TestPause;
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
            "nanofaas-delete-review-{}-{suffix}",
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
    let state = crate::AppState::new(Config {
        catalog_path: scratch.0.join("functions.json"),
        ..Config::default()
    })
    .await
    .unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name":"deleted","image":"unused","executionMode":"EXTERNAL",
            "endpointUrl":"http://127.0.0.1:1/","maxRetries":1
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        std::time::Duration::from_secs(30 * 60),
    )
    .unwrap();
    state.register_function(spec).await.unwrap();
    let generation = match state.dispatch_lookup("deleted") {
        crate::registry::DispatchLookup::Available(_, generation) => generation,
        _ => panic!("registered function must be available"),
    };
    let shared = state.invocation();
    let (sender, _receiver) = oneshot::channel();
    assert!(shared.publish_live(
        "pending-delete",
        "deleted",
        generation,
        1,
        SystemTime::now(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Notify::new()),
        sender
    ));
    {
        let mut inner = shared.lock_inner();
        let record = inner.live.get_mut("pending-delete").unwrap();
        record.attempt = 2;
        record.retry_due = Some(Instant::now() + Duration::from_secs(60));
        record.retry_answer = Some(Arc::new(TerminalAnswer::error(
            "EXTERNAL_ERROR",
            "previous".into(),
            Some(503),
        )));
        inner.retry_jobs = 1;
    }
    let pause = TestPause::new();
    let _release_on_failure = Release(pause.clone());
    state.arm_catalog_pause(pause.clone());
    let caller = {
        let state = state.clone();
        tokio::spawn(async move { state.remove_function("deleted").await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while !pause.has_entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("delete must reach owned disk save");
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    pause.release();
    state.join_catalog_mutations().await.unwrap();
    assert!(state.get_function("deleted").is_none());
    let retained_retries = shared.snapshot().retry_waiting;
    state.begin_shutdown();
    assert_eq!(
        retained_retries, 0,
        "disk and registry delete committed, but caller cancellation skipped retry retirement"
    );
}

#[tokio::test]
async fn a_retry_cannot_start_after_its_delete_has_an_uncertain_commit() {
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let mut scratch = None;
    for suffix in 0..32 {
        let path = std::env::temp_dir().join(format!(
            "nanofaas-uncertain-retry-review-{}-{suffix}",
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
    let state = crate::AppState::new(Config {
        catalog_path: scratch.0.join("functions.json"),
        ..Config::default()
    })
    .await
    .unwrap();
    let spec = crate::resolve::resolve(
        serde_json::from_value(serde_json::json!({
            "name":"uncertain-delete","image":"unused","executionMode":"EXTERNAL",
            "endpointUrl":"http://127.0.0.1:1/","maxRetries":1
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        std::time::Duration::from_secs(30 * 60),
    )
    .unwrap();
    state.register_function(spec).await.unwrap();
    let generation = match state.dispatch_lookup("uncertain-delete") {
        crate::registry::DispatchLookup::Available(_, generation) => generation,
        _ => panic!("registered function must be available"),
    };
    let shared = state.invocation();
    let (sender, _receiver) = oneshot::channel();
    assert!(shared.publish_live(
        "pending-uncertain-delete",
        "uncertain-delete",
        generation,
        1,
        SystemTime::now(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Notify::new()),
        sender
    ));
    {
        let mut inner = shared.lock_inner();
        let record = inner.live.get_mut("pending-uncertain-delete").unwrap();
        record.attempt = 2;
        record.retry_due = Some(Instant::now());
        record.retry_answer = Some(Arc::new(TerminalAnswer::error(
            "EXTERNAL_ERROR",
            "previous".into(),
            Some(503),
        )));
        inner.retry_jobs = 1;
    }
    state.arm_catalog_fault(crate::catalog::test_hooks::FaultPoint::AfterRename);
    assert!(matches!(
        state.remove_function("uncertain-delete").await,
        Err(crate::catalog_coordinator::MutationError::CommitUncertain(
            _
        ))
    ));
    assert!(state.catalog_failed());
    let started = matches!(
        shared.begin_retry("pending-uncertain-delete", 2),
        RetryStart::Started
    );
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    assert!(
        !started,
        "retry was admitted from old registry after its DELETE was renamed with uncertain durability"
    );
}
