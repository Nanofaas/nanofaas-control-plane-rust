//! Deterministic expiry checks without depending on the maintenance task's tick.
use super::*;

fn expired_record() -> Arc<InvocationShared> {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        max_lifetime: Duration::from_millis(100),
        ..Config::default()
    })
    .unwrap();
    let (sender, _receiver) = oneshot::channel();
    assert!(shared.publish_live(
        "expired",
        "fn",
        1,
        1,
        SystemTime::now(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Notify::new()),
        sender
    ));
    shared
        .lock_inner()
        .live
        .get_mut("expired")
        .unwrap()
        .admitted_at = Instant::now() - Duration::from_secs(1);
    shared
}

#[tokio::test]
async fn delayed_retry_cannot_start_after_lifetime_before_the_next_maintenance_tick() {
    let shared = expired_record();
    {
        let mut inner = shared.lock_inner();
        let record = inner.live.get_mut("expired").unwrap();
        record.attempt = 2;
        // The retry was eligible before expiry, but its task was scheduled late.
        record.retry_due = Some(record.admitted_at + Duration::from_millis(50));
        record.retry_answer = Some(TerminalAnswer::error(
            "EXTERNAL_ERROR",
            "previous".into(),
            Some(503),
        ));
        inner.retry_jobs = 1;
    }
    let decision = shared.begin_retry("expired", 2);
    assert!(
        !matches!(decision, RetryStart::Started),
        "preparation-time eligibility does not authorize dispatch after expiry"
    );
    if matches!(decision, RetryStart::Refused) {
        // This is the coordinator's current refusal path. Expiry must not be
        // converted into the previous attempt's503 before maintenance can win.
        shared.refuse_retry("expired", 2);
    }
    shared.sweep();
    assert_eq!(
        shared
            .status("expired")
            .unwrap()
            .error
            .unwrap()
            .code
            .as_deref(),
        Some("EXECUTION_EXPIRED")
    );
    shared.begin_shutdown();
}

#[tokio::test]
async fn delayed_transport_submission_rechecks_lifetime_before_starting_io() {
    let shared = expired_record();
    assert!(
        matches!(shared.begin_attempt("expired", 1), AttemptStart::Suppressed),
        "dispatch must not depend on maintenance having removed the expired record first"
    );
    shared.begin_shutdown();
}

struct ReplacementGeneration;

impl GenerationGate for ReplacementGeneration {
    fn is_current(&self, _name: &str, generation: u64) -> bool {
        generation == 2
    }
}

#[tokio::test]
async fn delayed_removal_notification_cannot_retire_a_replacement_generations_retry() {
    let shared = InvocationShared::with_gate(
        Config {
            experimental_in_memory: true,
            ..Config::default()
        },
        Arc::new(ReplacementGeneration),
    )
    .unwrap();
    for (id, generation) in [("old", 1), ("replacement", 2)] {
        let (sender, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            id,
            "fn",
            generation,
            1,
            SystemTime::now(),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Notify::new()),
            sender
        ));
        let mut inner = shared.lock_inner();
        let record = inner.live.get_mut(id).unwrap();
        record.attempt = 2;
        record.retry_due = Some(Instant::now() + Duration::from_secs(60));
        record.retry_answer = Some(TerminalAnswer::error(
            "EXTERNAL_ERROR",
            "previous".into(),
            Some(503),
        ));
        inner.retry_jobs += 1;
    }
    // Rust releases the registry lock between removing a function and notifying
    // retries. A new registration/admission may occupy that gap; the old
    // notification must not conclude the new generation's execution.
    shared.retire_function("fn");
    assert!(shared.pending_retry("old").is_none());
    assert!(
        shared.pending_retry("replacement").is_some(),
        "name-only retirement cancelled work belonging to a newer registration"
    );
    assert_eq!(shared.snapshot().retry_waiting, 1);
    shared.begin_shutdown();
}

#[tokio::test]
async fn aborting_coordinator_keeps_input_charged_until_transport_future_is_dropped() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ownership = Arc::new(shared.admit_execution("fn", 1, 65).unwrap());
    let (sender, _receiver) = oneshot::channel();
    assert!(shared.publish_live(
        "owned",
        "fn",
        1,
        0,
        SystemTime::now(),
        ownership.logical_released(),
        Arc::new(Notify::new()),
        sender
    ));
    let context = ExecutionContext {
        execution_id: "owned".into(),
        dispatch: DispatchSpec {
            execution_mode: ExecutionMode::External,
            timeout_ms: 30_000,
            concurrency: 1,
            max_retries: 0,
            endpoint_url: Some(format!("http://{}/invoke", listener.local_addr().unwrap())),
        },
        generation: 1,
        input: DispatchInput::External(Bytes::from_static(br#"{"input":0}"#)),
        trace_id: None,
        started_at: SystemTime::now(),
    };
    let slot = shared.try_concurrency(1, 1).unwrap();
    let mut transports = JoinSet::new();
    // Codex-approved private API adjustment: the physical task receives shared
    // input ownership. Keep all cancellation/drain assertions below unchanged.
    spawn_attempt(
        &mut transports,
        &shared,
        &context,
        1,
        slot,
        Arc::clone(&ownership),
    );
    let (_socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    // On this single-thread runtime the child cannot process its abort until
    // we await. Dropping JoinSet/requesting abort is not physical drain yet.
    transports.abort_all();
    drop(context);
    drop(ownership);
    assert_eq!(
        shared.snapshot().input_bytes_global,
        65,
        "coordinator cancellation released input while a transport still retained it"
    );
    assert_eq!(
        shared.snapshot().concurrency_by_generation.get(&1),
        Some(&1)
    );
    while transports.join_next().await.is_some() {}
    assert_eq!(shared.snapshot().input_bytes_global, 0);
    assert!(shared.snapshot().concurrency_by_generation.is_empty());
    shared.begin_shutdown();
}
