//! Retry expiry, answer sharing and ownership regression checks.
use super::*;

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[tokio::test]
async fn containerd_dispatch_requires_selection_and_a_published_containerd_deployment() {
    let generation = FunctionGeneration::new("probe", 1).unwrap();
    for (selected, owned) in [(true, false), (false, true)] {
        let mut shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .unwrap();
        Arc::get_mut(&mut shared).unwrap().containerd_admission = selected.then(Arc::default);
        let context = AttemptContext {
            execution_id: "probe".to_owned(),
            attempt: 1,
            spec: DispatchSpec {
                execution_mode: ExecutionMode::Deployment,
                timeout_ms: 500,
                concurrency: 1,
                max_retries: 0,
                queue_size: 1,
                endpoint_url: Some("http://127.0.0.1:1/invoke".to_owned()),
                #[cfg(feature = "ordinary-offload-preview")]
                offload: None,
                containerd_deployment: owned,
            },
            input: DispatchInput::External(Bytes::from_static(br#"{"input":0}"#)),
            idempotency_header: None,
            trace_id: None,
        };
        let answer = dispatch(&shared, context, &generation).await;
        assert_eq!(answer.status_code, Some(501));
        assert_eq!(
            answer.error.unwrap().code.as_deref(),
            Some("EXECUTION_MODE_UNAVAILABLE")
        );
    }
}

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
        record.retry_answer = Some(Arc::new(TerminalAnswer::error(
            "EXTERNAL_ERROR",
            "previous".into(),
            Some(503),
        )));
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
        record.retry_answer = Some(Arc::new(TerminalAnswer::error(
            "EXTERNAL_ERROR",
            "previous".into(),
            Some(503),
        )));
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
            queue_size: 100,
            endpoint_url: Some(format!("http://{}/invoke", listener.local_addr().unwrap())),
            #[cfg(feature = "ordinary-offload-preview")]
            offload: None,
            #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
            containerd_deployment: false,
        },
        generation: 1,
        input: DispatchInput::External(Bytes::from_static(br#"{"input":0}"#)),
        idempotency_header: None,
        trace_id: None,
        started_at: SystemTime::now(),
        kind: InvocationKind::Sync,
    };
    let slot = shared.try_concurrency_direct("fn", 1).unwrap();
    let physical_generation = slot.generation().id;
    let mut transports = JoinSet::new();
    // Codex-approved private API adjustment: the physical task receives shared
    // input ownership. Keep all cancellation/drain assertions below unchanged.
    spawn_attempt(
        &mut transports,
        &shared,
        &context,
        1,
        Some(slot),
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
        shared
            .snapshot()
            .concurrency_by_generation
            .get(&physical_generation),
        Some(&1)
    );
    while transports.join_next().await.is_some() {}
    assert_eq!(shared.snapshot().input_bytes_global, 0);
    assert!(shared.snapshot().concurrency_by_generation.is_empty());
    shared.begin_shutdown();
}

/// A retryable failure retains the triggering answer for the next attempt.
/// That retention must share the existing `Arc<TerminalAnswer>` rather than
/// deep-cloning large error and header strings under the record lock.
#[test]
fn retry_preparation_shares_the_terminal_answer_instead_of_copying_it() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        retry_initial_backoff: Duration::from_secs(60),
        retry_max_backoff: Duration::from_secs(60),
        ..Config::default()
    })
    .expect("client");
    let (waiter, _receiver) = oneshot::channel();
    assert!(shared.publish_live(
        "shared-retry",
        "fn",
        1,
        3,
        SystemTime::now(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Notify::new()),
        waiter,
    ));

    let message = "retry-error-".repeat(8_192);
    let header = "retry-header-".repeat(4_096);
    let mut answer = TerminalAnswer::error("EXTERNAL_ERROR", message.clone(), Some(503));
    answer.headers = Some(BTreeMap::from([("x-large".to_string(), header.clone())]));
    answer.cold_start = true;
    answer.init_duration_ms = Some(42);
    let answer = Arc::new(answer);

    let conclusion = shared.conclude_attempt("shared-retry", Some(1), &answer);
    assert!(
        matches!(conclusion, AttemptConclusion::RetryPrepared { .. }),
        "a retryable failure must prepare the next attempt"
    );

    let inner = shared.lock_inner();
    let record = inner.live.get("shared-retry").expect("live record");
    assert!(!record.completed, "a prepared retry must not settle");
    assert_eq!(record.status, "queued");
    assert_eq!(record.attempt, 2);
    assert!(record.retry_due.is_some());
    assert_eq!(inner.retry_jobs, 1);

    let stored = record.retry_answer.as_ref().expect("pending retry answer");
    assert_eq!(stored.state, TerminalState::Error);
    assert_eq!(stored.status_code, Some(503));
    let stored_error = stored
        .error
        .as_ref()
        .expect("stored error")
        .message
        .as_deref()
        .expect("stored message");
    let original_error = answer
        .error
        .as_ref()
        .expect("original error")
        .message
        .as_deref()
        .expect("original message");
    assert_eq!(stored_error, message);
    assert_eq!(
        stored_error.as_ptr(),
        original_error.as_ptr(),
        "the pending retry must share the original error allocation"
    );
    let stored_header = stored
        .headers
        .as_ref()
        .expect("stored headers")
        .get("x-large")
        .expect("stored header");
    let original_header = answer
        .headers
        .as_ref()
        .expect("original headers")
        .get("x-large")
        .expect("original header");
    assert_eq!(stored_header, &header);
    assert_eq!(
        stored_header.as_ptr(),
        original_header.as_ptr(),
        "the pending retry must share the original header allocation"
    );

    drop(inner);
    shared.begin_shutdown();
}

fn live_retry_record(shared: &Arc<InvocationShared>, id: &str, max_retries: i32) {
    let (waiter, _receiver) = oneshot::channel();
    assert!(shared.publish_live(
        id,
        "fn",
        1,
        max_retries,
        SystemTime::now(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Notify::new()),
        waiter,
    ));
}

fn install_pending_retry(
    shared: &Arc<InvocationShared>,
    id: &str,
    attempt: i32,
    answer: Arc<TerminalAnswer>,
) {
    let mut inner = shared.lock_inner();
    let record = inner.live.get_mut(id).expect("live record");
    record.attempt = attempt;
    record.retry_due = Some(Instant::now() + Duration::from_secs(60));
    record.retry_answer = Some(answer);
    inner.retry_jobs += 1;
}

fn large_error_answer() -> (Arc<TerminalAnswer>, String, String) {
    let message = "retry-error-".repeat(8_192);
    let header = "retry-header-".repeat(4_096);
    let mut answer = TerminalAnswer::error("EXTERNAL_ERROR", message.clone(), Some(503));
    answer.headers = Some(BTreeMap::from([("x-large".to_string(), header.clone())]));
    answer.cold_start = true;
    answer.init_duration_ms = Some(42);
    (Arc::new(answer), message, header)
}

/// Refusal keeps the failed attempt's error, status and headers while
/// clearing cold metadata. Because the original answer is still shared by
/// its producer, this is the necessary copy-on-write case: the returned
/// answer is a distinct allocation and the original stays unchanged.
#[test]
fn retry_refusal_preserves_error_status_headers_and_leaves_the_original_unchanged() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .expect("client");
    live_retry_record(&shared, "refused", 3);
    let (original, message, header) = large_error_answer();
    let original_error_ptr = original
        .error
        .as_ref()
        .expect("original error")
        .message
        .as_deref()
        .expect("original message")
        .as_ptr();
    let original_header_ptr = original
        .headers
        .as_ref()
        .expect("original headers")
        .get("x-large")
        .expect("original header")
        .as_ptr();
    install_pending_retry(&shared, "refused", 2, Arc::clone(&original));

    let (returned, waiters) = shared.refuse_retry("refused", 2).expect("refusal");
    assert_eq!(waiters.len(), 1);
    assert_eq!(returned.state, TerminalState::Error);
    assert_eq!(returned.status_code, Some(503));
    let returned_error = returned
        .error
        .as_ref()
        .expect("returned error")
        .message
        .as_deref()
        .expect("returned message");
    assert_eq!(returned_error, message);
    assert_eq!(
        returned
            .headers
            .as_ref()
            .expect("returned headers")
            .get("x-large")
            .expect("returned header"),
        &header
    );
    assert!(!returned.cold_start);
    assert_eq!(returned.init_duration_ms, None);
    assert!(
        !Arc::ptr_eq(&returned, &original),
        "a shared original requires a copy-on-write answer"
    );

    assert!(original.cold_start);
    assert_eq!(original.init_duration_ms, Some(42));
    assert_eq!(
        original
            .error
            .as_ref()
            .expect("original error")
            .message
            .as_deref()
            .expect("original message")
            .as_ptr(),
        original_error_ptr,
        "the original error allocation must remain unchanged"
    );
    assert_eq!(
        original
            .headers
            .as_ref()
            .expect("original headers")
            .get("x-large")
            .expect("original header")
            .as_ptr(),
        original_header_ptr,
        "the original header allocation must remain unchanged"
    );

    let inner = shared.lock_inner();
    let record = inner.live.get("refused").expect("live record");
    assert!(record.completed);
    assert!(record.retry_due.is_none());
    assert!(record.retry_answer.is_none());
    assert_eq!(inner.retry_jobs, 0);
    drop(inner);
    shared.begin_shutdown();
}

struct NoCurrentGeneration;

impl GenerationGate for NoCurrentGeneration {
    fn is_current(&self, _name: &str, _generation: u64) -> bool {
        false
    }
}

/// Function retirement delivers the failed attempt's error, status and
/// headers without cold metadata, and leaves the shared original intact.
#[tokio::test]
async fn retry_retirement_preserves_error_status_headers_and_clears_cold_metadata() {
    let shared = InvocationShared::with_gate(
        Config {
            experimental_in_memory: true,
            ..Config::default()
        },
        Arc::new(NoCurrentGeneration),
    )
    .expect("client");
    let (waiter, receiver) = oneshot::channel();
    assert!(shared.publish_live(
        "retired",
        "fn",
        1,
        3,
        SystemTime::now(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Notify::new()),
        waiter,
    ));
    let (original, message, header) = large_error_answer();
    install_pending_retry(&shared, "retired", 2, Arc::clone(&original));

    shared.retire_function("fn");
    assert!(shared.pending_retry("retired").is_none());
    assert_eq!(shared.snapshot().retry_waiting, 0);

    let delivered = receiver.await.expect("retirement must wake the waiter");
    assert_eq!(delivered.state, TerminalState::Error);
    assert_eq!(delivered.status_code, Some(503));
    let delivered_error = delivered
        .error
        .as_ref()
        .expect("delivered error")
        .message
        .as_deref()
        .expect("delivered message");
    assert_eq!(delivered_error, message);
    assert_eq!(
        delivered
            .headers
            .as_ref()
            .expect("delivered headers")
            .get("x-large")
            .expect("delivered header"),
        &header
    );
    assert!(!delivered.cold_start);
    assert_eq!(delivered.init_duration_ms, None);

    // The keyless archived outcome keeps the error/status but compacts the
    // body headers, matching the existing keyless outcome contract.
    let status = shared.status("retired").expect("archived terminal status");
    assert_eq!(status.status, "error");
    assert_eq!(status.status_code, Some(503));
    let error = status.error.as_ref().expect("archived error");
    assert_eq!(error.code.as_deref(), Some("EXTERNAL_ERROR"));
    assert_eq!(error.message.as_deref(), Some(message.as_str()));
    assert!(!status.cold_start);
    assert_eq!(status.init_duration_ms, None);

    assert!(original.cold_start);
    assert_eq!(original.init_duration_ms, Some(42));
    assert_eq!(
        original
            .error
            .as_ref()
            .expect("original error")
            .message
            .as_deref(),
        Some(message.as_str())
    );
    shared.begin_shutdown();
}

/// When the pending answer is uniquely owned, clearing cold metadata must
/// mutate it in place instead of copying the large error and header strings.
#[test]
fn uniquely_owned_cold_metadata_clear_does_not_copy_large_strings() {
    let (answer, _message, _header) = large_error_answer();
    let error_ptr = answer
        .error
        .as_ref()
        .expect("error")
        .message
        .as_deref()
        .expect("message")
        .as_ptr();
    let header_ptr = answer
        .headers
        .as_ref()
        .expect("headers")
        .get("x-large")
        .expect("header")
        .as_ptr();
    let cleared = without_cold_start(answer);
    assert!(!cleared.cold_start);
    assert_eq!(cleared.init_duration_ms, None);
    assert_eq!(
        cleared
            .error
            .as_ref()
            .expect("error")
            .message
            .as_deref()
            .expect("message")
            .as_ptr(),
        error_ptr,
        "a uniquely owned answer must not copy its error string"
    );
    assert_eq!(
        cleared
            .headers
            .as_ref()
            .expect("headers")
            .get("x-large")
            .expect("header")
            .as_ptr(),
        header_ptr,
        "a uniquely owned answer must not copy its header string"
    );
}

/// Every transition that discards a pending retry must release its retained
/// failure. `retire_function`/refusal are covered above; this checks start,
/// replacement, terminal settlement and shutdown.
#[test]
fn pending_retry_answer_is_released_on_start_replace_settle_and_shutdown() {
    let config = || Config {
        experimental_in_memory: true,
        retry_initial_backoff: Duration::from_secs(60),
        retry_max_backoff: Duration::from_secs(60),
        ..Config::default()
    };

    let shared = InvocationShared::new(config()).expect("client");
    live_retry_record(&shared, "start", 3);
    let pending = Arc::new(TerminalAnswer::error("RETRY_ME", "start".into(), Some(503)));
    let weak = Arc::downgrade(&pending);
    install_pending_retry(&shared, "start", 2, pending);
    assert!(matches!(
        shared.begin_retry("start", 2),
        RetryStart::Started
    ));
    assert!(
        weak.upgrade().is_none(),
        "starting the retry must release the pending failure"
    );
    assert_eq!(shared.snapshot().retry_waiting, 0);
    shared.begin_shutdown();

    let shared = InvocationShared::new(config()).expect("client");
    live_retry_record(&shared, "replace", 3);
    let previous = Arc::new(TerminalAnswer::error(
        "RETRY_ME",
        "previous".into(),
        Some(503),
    ));
    let previous_weak = Arc::downgrade(&previous);
    install_pending_retry(&shared, "replace", 2, previous);
    let replacement = Arc::new(TerminalAnswer::error(
        "RETRY_AGAIN",
        "replacement".into(),
        Some(503),
    ));
    let conclusion = shared.conclude_attempt("replace", Some(2), &replacement);
    assert!(matches!(
        conclusion,
        AttemptConclusion::RetryPrepared { .. }
    ));
    assert!(
        previous_weak.upgrade().is_none(),
        "replacing the pending retry must release the previous failure"
    );
    {
        let inner = shared.lock_inner();
        let record = inner.live.get("replace").expect("live record");
        let stored = record.retry_answer.as_ref().expect("replacement answer");
        assert!(Arc::ptr_eq(stored, &replacement));
        assert_eq!(record.attempt, 3);
    }
    shared.begin_shutdown();

    let shared = InvocationShared::new(config()).expect("client");
    live_retry_record(&shared, "settle", 3);
    let pending = Arc::new(TerminalAnswer::error(
        "RETRY_ME",
        "settle".into(),
        Some(503),
    ));
    let weak = Arc::downgrade(&pending);
    install_pending_retry(&shared, "settle", 2, pending);
    let success = Arc::new(TerminalAnswer::success());
    let conclusion = shared.conclude_attempt("settle", Some(2), &success);
    assert!(matches!(conclusion, AttemptConclusion::Terminal { .. }));
    assert!(
        weak.upgrade().is_none(),
        "terminal settlement must release the pending failure"
    );
    assert_eq!(shared.snapshot().retry_waiting, 0);
    shared.begin_shutdown();

    let shared = InvocationShared::new(config()).expect("client");
    live_retry_record(&shared, "shutdown", 3);
    let pending = Arc::new(TerminalAnswer::error(
        "RETRY_ME",
        "shutdown".into(),
        Some(503),
    ));
    let weak = Arc::downgrade(&pending);
    install_pending_retry(&shared, "shutdown", 2, pending);
    shared.begin_shutdown();
    assert!(
        weak.upgrade().is_none(),
        "shutdown must release the pending failure"
    );
}

#[cfg(feature = "async-queue")]
#[tokio::test]
async fn queued_retry_preparations_do_not_consume_the_direct_scheduler_limit() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        retry_max_outstanding: 1,
        ..Config::default()
    })
    .unwrap();
    for id in ["preparing-one", "preparing-two"] {
        let (sender, _receiver) = oneshot::channel();
        assert!(shared.publish_live(
            id,
            "fn",
            1,
            1,
            SystemTime::now(),
            Arc::new(AtomicBool::new(false)),
            Arc::new(Notify::new()),
            sender,
        ));
        shared.lock_inner().live.get_mut(id).unwrap().queued = true;
    }
    let failure = Arc::new(TerminalAnswer::error("RETRY_ME", "retry".into(), Some(503)));
    // Pause the first completion between preparation and outside-lock queue
    // publication. Another callback can reach that same point concurrently.
    assert!(matches!(
        shared.conclude_attempt("preparing-one", None, &failure),
        AttemptConclusion::RetryPrepared { queued: true }
    ));
    assert!(
        matches!(
            shared.conclude_attempt("preparing-two", None, &failure),
            AttemptConclusion::RetryPrepared { queued: true }
        ),
        "queued preparation incorrectly inherited the direct executor's limit"
    );
    shared.begin_shutdown();
    assert_eq!(shared.snapshot().input_references, 0);
}
