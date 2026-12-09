//! Controlled callback interleavings while a retry enters the real engine.
use super::*;
use crate::config::Config;
use std::sync::atomic::AtomicBool;
use std::time::SystemTime;

#[tokio::test]
async fn retry_published_after_terminal_callback_does_not_leave_a_ticket() {
    publication_race(1, None).await;
}

#[tokio::test]
async fn stale_retry_publication_preserves_the_newer_attempt_ticket() {
    publication_race(2, Some(3)).await;
}

async fn publication_race(max_retries: i32, expected_attempt: Option<i32>) {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        admission_profile: crate::config::AdmissionProfile::FunctionQueue,
        ..Config::default()
    })
    .unwrap();
    let capacity = Arc::clone(shared.capacity());
    let generation = capacity.register("publication-race", 1).unwrap();
    let interleave = Arc::new(AtomicBool::new(true));
    let clock_interleave = Arc::clone(&interleave);
    let clock_shared = Arc::downgrade(&shared);
    let now = Instant::now();
    let control = Arc::new(OnceLock::new());
    // SchedulerEngine already accepts a clock. Its admission-time read occurs
    // before taking the engine gate: use it to deliver a callback at the exact
    // gap between retry preparation and ticket publication, without a race.
    let engine = Arc::new(SchedulerEngine::new(
        DEFAULT_MAX_PENDING,
        StrategyKind::PerFunction,
        Arc::clone(&capacity),
        Box::new(QueueDispatch {
            #[cfg(feature = "sync-queue")]
            capacity: Arc::clone(&capacity),
            #[cfg(not(feature = "sync-queue"))]
            capacity,
            shared: Arc::downgrade(&shared),
            control: Arc::clone(&control),
            observation: None,
            #[cfg(feature = "sync-queue")]
            sync: None,
        }),
        Arc::new(move || {
            if clock_interleave.swap(false, Ordering::SeqCst) {
                let shared = clock_shared.upgrade().unwrap();
                let answer = Arc::new(TerminalAnswer::error(
                    "SECOND",
                    "callback during publication".into(),
                    Some(503),
                ));
                assert!(
                    shared
                        .complete_callback("publication-id", None, &answer)
                        .is_empty()
                );
            }
            now
        }),
    ));
    let _ = control.set(engine.worker_control());
    let worker = SchedulerWorker::start(Arc::clone(&engine)).unwrap();
    let runtime = Arc::new(QueueRuntime {
        engine,
        worker: tokio::sync::Mutex::new(Some(worker)),
        sequence: AtomicI64::new(0),
        observation: None,
        #[cfg(feature = "sync-queue")]
        capacity,
        #[cfg(feature = "sync-queue")]
        sync: None,
        #[cfg(feature = "sync-queue")]
        profile: crate::config::AdmissionProfile::FunctionQueue,
        #[cfg(feature = "sync-queue")]
        before_fresh_admitted: OnceLock::new(),
        #[cfg(feature = "sync-queue")]
        retry_admission_now: OnceLock::new(),
    });
    shared.install_queue_runtime(Arc::downgrade(&runtime));
    let owner = Arc::new(
        shared
            .admit_execution("publication-race", generation.id, 16)
            .unwrap(),
    );
    let (sender, _receiver) = mpsc::channel(64);
    shared
        .insert_live_queued(
            "publication-id",
            "publication-race",
            generation.id,
            max_retries,
            SystemTime::now(),
            owner.logical_released(),
            owner.input_references(),
            Arc::new(tokio::sync::Notify::new()),
            None,
            true,
            None,
            None,
            Arc::downgrade(&owner),
            sender,
            4,
            crate::invocation::InvocationKind::Async,
        )
        .unwrap();
    // No await before this call: the current-thread worker has not polled.
    // First failure prepares attempt 2; the clock callback either completes it
    // terminally or publishes attempt 3 before attempt 2 reaches the engine.
    let first = Arc::new(TerminalAnswer::error(
        "FIRST",
        "prepare retry".into(),
        Some(503),
    ));
    assert!(
        shared
            .complete_callback("publication-id", None, &first)
            .is_empty()
    );
    assert!(!interleave.load(Ordering::SeqCst));
    let expected: Vec<_> = expected_attempt
        .into_iter()
        .map(|attempt| TicketId::new("publication-id", attempt).unwrap())
        .collect();
    assert_eq!(
        runtime.engine.pending_ticket_ids(),
        expected,
        "late publication retained a stale ticket or removed the newer retry"
    );
    assert_eq!(
        shared.execution_finished("publication-id"),
        expected_attempt.is_none()
    );
    shared.begin_shutdown();
    runtime.dispose();
    runtime.close().await.unwrap();
    drop(owner);
    assert_eq!(shared.snapshot().input_references, 0);
    assert_eq!(shared.snapshot().input_bytes_global, 0);
}
