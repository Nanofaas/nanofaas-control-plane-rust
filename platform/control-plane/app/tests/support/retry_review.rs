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

#[cfg(all(feature = "containerd-backend", target_os = "linux"))]
#[tokio::test]
async fn containerd_dispatch_waits_for_the_previous_transport_receipt() {
    use crate::container_one_shot::OneShotReplica;
    use crate::container_readiness::ReadinessProbe;
    use crate::kubernetes_http_fixture::{Fixture, Reply};
    use serde_json::json;

    let runtime = Fixture::start().await;
    let mut shared = InvocationShared::new(Config::default()).unwrap();
    let admission = Arc::new(ContainerdAdmission::default());
    Arc::get_mut(&mut shared).unwrap().containerd_admission = Some(Arc::clone(&admission));
    let generation = shared.capacity().register("probe", 1).unwrap();
    let slot = Arc::new(
        OneShotReplica::adopt_with_incarnation_and_wake(
            "container".into(),
            format!("http://{}", runtime.addr),
            "incarnation".into(),
            admission.one_shot_wake(),
        )
        .unwrap(),
    );
    assert!(admission.install_one_shot(
        "probe",
        vec![slot],
        &ReadinessProbe::new().unwrap(),
        Duration::from_millis(5)
    ));
    let mut previous = admission.acquire("probe", "previous", 1).unwrap();
    assert!(previous.mark_dispatched());
    drop(previous);

    let input = Bytes::from_static(br#"{"input":2}"#);
    let owner = shared
        .admit_execution("probe", generation.id, input.len())
        .unwrap();
    shared
        .insert_live(
            "next",
            "probe",
            generation.id,
            0,
            SystemTime::now(),
            owner.logical_released(),
            owner.input_references(),
            Arc::new(Notify::new()),
            None,
            true,
            None,
            None,
            InvocationKind::Sync,
        )
        .unwrap();
    let context = AttemptContext {
        execution_id: "next".into(),
        attempt: 1,
        spec: DispatchSpec {
            execution_mode: ExecutionMode::Deployment,
            timeout_ms: 1000,
            concurrency: 1,
            max_retries: 0,
            queue_size: 1,
            endpoint_url: None,
            #[cfg(feature = "ordinary-offload-preview")]
            offload: None,
            containerd_deployment: true,
        },
        input: DispatchInput::External(input),
        idempotency_header: None,
        trace_id: None,
    };
    let next = dispatch(&shared, context, &generation);
    tokio::pin!(next);
    tokio::select! {
        biased;
        answer = &mut next => panic!("the second dispatch completed before the receipt: {:?}", answer.status_code),
        () = std::future::ready(()) => {},
    }
    assert!(
        runtime
            .requests()
            .iter()
            .all(|request| request.path() != "/invoke")
    );
    runtime.push("POST", "/invoke", Reply::Json(200, json!(2)));
    runtime.set_method_reply(
        "GET",
        "/runtime/executions/previous",
        Reply::Json(
            200,
            json!({
                "state": "RELEASED", "executionId": "previous", "incarnation": "incarnation",
                "dispatchAttempt": "1", "handlerStarted": true, "occupancySeconds": 0.1
            }),
        ),
    );
    let answer = next.await;
    assert_eq!(answer.state, TerminalState::Success);
    let requests: Vec<_> = runtime
        .requests()
        .into_iter()
        .filter(|request| request.path() == "/invoke")
        .collect();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].json()["input"], 2);
    admission.join_shutdown().await.unwrap();
    runtime.shutdown().await;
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

#[test]
fn administrative_expiry_keeps_its_answer_after_duplicate_retry_refusals() {
    let lifetime = Duration::from_secs(10);
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        max_lifetime: lifetime,
        ..Config::default()
    })
    .unwrap();
    let id = "expire-prepared-retry";
    let (sender, mut waiter) = oneshot::channel();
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
    let deadline = shared.lock_inner().live[id].admitted_at + lifetime;
    let mut previous = TerminalAnswer::error("ORIGINAL", "busy".into(), Some(503));
    previous.retry_hint = Some(RetryHint::At(deadline - Duration::from_secs(1)));
    assert!(matches!(
        shared.conclude_attempt(id, Some(1), &Arc::new(previous)),
        AttemptConclusion::RetryPrepared { .. }
    ));
    let (attempt, due) = shared.pending_retry(id).expect("retry must be pending");
    assert_eq!(attempt, 2);
    assert!(due < deadline);
    assert_eq!(shared.snapshot().retry_waiting, 1);
    assert!(matches!(
        waiter.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));

    shared.sweep_at(deadline);
    let selected = waiter.try_recv().expect("expiry must conclude the waiter");
    assert_eq!(selected.state, TerminalState::Error);
    assert_eq!(
        selected.error.as_ref().unwrap().code.as_deref(),
        Some("EXECUTION_EXPIRED")
    );
    let archived = || match shared.status_snapshot(id).unwrap() {
        ExecutionStatusSnapshot::Terminal { answer, .. } => answer,
        _ => panic!("expired execution must remain available in the archive"),
    };
    let first_archive = archived();
    assert_eq!(first_archive.state, selected.state);
    assert_eq!(
        first_archive.error.as_ref().unwrap().code,
        selected.error.as_ref().unwrap().code
    );
    assert!(shared.refuse_retry(id, attempt).is_none());
    assert!(shared.refuse_retry(id, attempt).is_none());
    assert_eq!(shared.snapshot().retry_waiting, 0);
    assert!(Arc::ptr_eq(&archived(), &first_archive));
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

#[tokio::test]
async fn dispatch_releases_its_lease_after_the_execution_record_disappears() {
    let lifetime = Duration::from_secs(2);
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        max_lifetime: lifetime,
        ..Config::default()
    })
    .unwrap();
    let generation = shared.capacity().register("fn", 1).unwrap();
    let input = Bytes::from_static(br#"{"input":0}"#);
    let owner = Arc::new(
        shared
            .admit_execution("fn", generation.id, input.len())
            .unwrap(),
    );
    let transport = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let context = ExecutionContext {
        execution_id: "removed-before-send".into(),
        dispatch: DispatchSpec {
            execution_mode: ExecutionMode::External,
            timeout_ms: 5000,
            concurrency: 1,
            max_retries: 0,
            queue_size: 1,
            endpoint_url: Some(format!("http://{}/invoke", transport.local_addr().unwrap())),
            #[cfg(feature = "ordinary-offload-preview")]
            offload: None,
            #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
            containerd_deployment: false,
        },
        generation: generation.id,
        input: DispatchInput::External(input),
        idempotency_header: None,
        trace_id: None,
        started_at: SystemTime::now(),
        kind: InvocationKind::Sync,
    };
    let id = &context.execution_id;
    shared
        .insert_live(
            id,
            "fn",
            generation.id,
            0,
            context.started_at,
            owner.logical_released(),
            owner.input_references(),
            Arc::new(Notify::new()),
            None,
            true,
            None,
            None,
            InvocationKind::Sync,
        )
        .unwrap();
    let slot = shared.try_concurrency_direct("fn", 1).unwrap();
    assert!(shared.try_concurrency_direct("fn", 1).is_err());
    let deadline = shared.lock_inner().live[id].admitted_at + lifetime;
    shared.sweep_at(deadline);
    assert!(!shared.lock_inner().live.contains_key(id));
    let before = shared.capacity().application_metric_snapshot()["fn"];
    let archive = match shared.status_snapshot(id).unwrap() {
        ExecutionStatusSnapshot::Terminal { answer, .. } => answer,
        _ => panic!("the removed execution must have a terminal archive"),
    };

    let mut attempts = JoinSet::new();
    spawn_attempt(&mut attempts, &shared, &context, 1, Some(slot), owner);
    let result = tokio::time::timeout(Duration::from_secs(1), attempts.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(result.answer.is_none());
    assert!(futures_util::poll!(Box::pin(transport.accept()).as_mut()).is_pending());
    assert_eq!(
        shared.capacity().application_metric_snapshot()["fn"],
        before
    );
    let after = shared.snapshot();
    assert_eq!(after.outcomes, 1);
    assert_eq!(after.input_bytes_global, 0);
    assert_eq!(after.executions_global, 0);
    assert!(after.concurrency_by_generation.is_empty());
    assert!(shared.try_concurrency_direct("fn", 1).is_ok());
    match shared.status_snapshot(id).unwrap() {
        ExecutionStatusSnapshot::Terminal { answer, .. } => assert!(Arc::ptr_eq(&archive, &answer)),
        _ => panic!("a suppressed dispatch cannot alter the terminal response"),
    }
}

#[tokio::test]
async fn administrative_expiry_rejects_late_attachment_before_the_task_can_start() {
    let shared = expired_record();
    let (start_tx, start_rx) = oneshot::channel::<()>();
    let (observed_tx, observed_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = observed_tx.send(start_rx.await.is_ok());
    });
    let completion = task.abort_handle();

    shared.sweep_now();
    assert!(!shared.attach_task("expired", task));
    shared.cleanup_spawned_admission("expired", "fn", None);
    // Both coordinators leave the start gate closed after failed attachment.
    drop(start_tx);
    assert!(
        !tokio::time::timeout(Duration::from_secs(2), observed_rx)
            .await
            .expect("the detached task must exit")
            .expect("the task must observe its closed start gate"),
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while !completion.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("no task should remain after the start gate closes");

    let Some(ExecutionStatusSnapshot::Terminal { answer, .. }) = shared.status_snapshot("expired")
    else {
        panic!("expiry must still be archived after admission cleanup");
    };
    assert_eq!(answer.state, TerminalState::Error);
    assert_eq!(
        answer.error.as_ref().unwrap().code.as_deref(),
        Some("EXECUTION_EXPIRED")
    );
    assert_eq!(shared.snapshot().live, 0);
    shared.begin_shutdown();
}

#[cfg(queue_runtime)]
#[tokio::test]
async fn administrative_expiry_keeps_prepared_ticket_input_until_drop() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .unwrap();
    let owner = Arc::new(shared.admit_execution("fn", 1, 65).unwrap());
    let (waiter, mut answer) = oneshot::channel();
    let (sender, _grants) = tokio::sync::mpsc::channel(1);
    shared
        .insert_live_queued(
            "queued",
            "fn",
            1,
            0,
            SystemTime::now(),
            owner.logical_released(),
            owner.input_references(),
            Arc::new(Notify::new()),
            Some(waiter),
            true,
            None,
            None,
            Arc::downgrade(&owner),
            sender.clone(),
            1,
            InvocationKind::Sync,
        )
        .unwrap();
    let input = owner.retain_queued_input().unwrap();
    let ticket = crate::queue::QueuedTicket::new(input, owner, sender);
    assert_eq!(shared.snapshot().input_bytes_global, 65);

    let deadline = shared.lock_inner().live["queued"].admitted_at + shared.config.max_lifetime;
    shared.sweep_at(deadline);
    assert_eq!(answer.try_recv().unwrap().state, TerminalState::Error);
    let settled = shared.snapshot();
    assert_eq!(settled.live, 0);
    assert_eq!(settled.executions_global, 0);
    assert_eq!(settled.input_bytes_global, 65);
    assert_eq!(settled.outcomes, 1);

    drop(ticket);
    assert_eq!(shared.snapshot().input_bytes_global, 0);
    assert_eq!(shared.snapshot().input_references, 0);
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

#[tokio::test]
async fn dispatch_after_record_removal_releases_the_acquired_lease_without_connecting() {
    use std::sync::atomic::AtomicUsize;

    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .unwrap();
    let capacity = shared.capacity();
    let generation = capacity.register("fn", 1).unwrap();
    let owner = Arc::new(shared.admit_execution("fn", generation.id, 16).unwrap());
    let (sender, _waiter) = oneshot::channel();
    shared
        .insert_live(
            "removed",
            "fn",
            generation.id,
            0,
            SystemTime::now(),
            owner.logical_released(),
            owner.input_references(),
            Arc::new(Notify::new()),
            Some(sender),
            true,
            None,
            None,
            InvocationKind::Sync,
        )
        .unwrap();
    assert!(shared.status("removed").is_some());
    assert_eq!(shared.snapshot().input_references, 1);

    let releases = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&releases);
    let slot = capacity
        .try_acquire(&generation, move || {
            observed.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    assert_eq!(capacity.in_flight("fn"), 1);
    shared.cleanup_spawned_admission("removed", "fn", None);
    assert!(shared.status("removed").is_none());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let context = ExecutionContext {
        execution_id: "removed".into(),
        dispatch: DispatchSpec {
            execution_mode: ExecutionMode::External,
            timeout_ms: 1000,
            concurrency: 1,
            max_retries: 0,
            queue_size: 1,
            endpoint_url: Some(format!("http://{}/invoke", listener.local_addr().unwrap())),
            #[cfg(feature = "ordinary-offload-preview")]
            offload: None,
            #[cfg(all(test, feature = "containerd-backend", target_os = "linux"))]
            containerd_deployment: false,
        },
        generation: generation.id,
        input: DispatchInput::External(Bytes::from_static(br#"{"input":0}"#)),
        idempotency_header: None,
        trace_id: None,
        started_at: SystemTime::now(),
        kind: InvocationKind::Sync,
    };
    let mut attempts = JoinSet::new();
    spawn_attempt(&mut attempts, &shared, &context, 1, Some(slot), owner);
    let result = tokio::time::timeout(Duration::from_secs(2), attempts.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(result.attempt, 1);
    assert!(result.answer.is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(25), listener.accept())
            .await
            .is_err()
    );
    assert_eq!(releases.load(Ordering::SeqCst), 1);
    assert_eq!(capacity.in_flight("fn"), 0);
    assert_eq!(capacity.application_metric_snapshot()["fn"].dispatch, 0);
    assert_eq!(shared.snapshot().input_bytes_global, 0);
    assert_eq!(shared.snapshot().input_references, 0);
    assert_eq!(shared.snapshot().executions_global, 0);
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

#[test]
fn competing_attempt_completions_choose_one_retry_and_keep_its_hint() {
    let shared = InvocationShared::new(Config::default()).unwrap();
    live_retry_record(&shared, "race", 3);
    let now = Instant::now();
    let answers = [("callback", 10), ("transport", 20)].map(|(name, seconds)| {
        let mut answer = TerminalAnswer::error("EXTERNAL_ERROR", name.into(), Some(503));
        answer.retry_hint = Some(RetryHint::At(now + Duration::from_secs(seconds)));
        Arc::new(answer)
    });
    let start = std::sync::Barrier::new(2);
    let prepared = std::thread::scope(|scope| {
        let workers = answers.each_ref().map(|answer| {
            let shared = &shared;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                shared.conclude_attempt("race", Some(1), answer)
            })
        });
        workers.map(|worker| worker.join().unwrap())
    });
    let winner = match prepared {
        [
            AttemptConclusion::RetryPrepared { .. },
            AttemptConclusion::Ignored,
        ] => &answers[0],
        [
            AttemptConclusion::Ignored,
            AttemptConclusion::RetryPrepared { .. },
        ] => &answers[1],
        _ => panic!("exactly one completion must prepare a retry"),
    };
    let Some(RetryHint::At(due)) = winner.retry_hint else {
        unreachable!();
    };
    assert_eq!(shared.pending_retry("race"), Some((2, due)));
    assert_eq!(shared.snapshot().retry_waiting, 1);
    assert!(matches!(
        shared.conclude_attempt("race", Some(1), &answers[0]),
        AttemptConclusion::Ignored
    ));
    let inner = shared.lock_inner();
    assert!(Arc::ptr_eq(
        inner.live["race"].retry_answer.as_ref().unwrap(),
        winner
    ));
    assert_eq!(inner.live["race"].retry_due, Some(due));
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

#[cfg(queue_runtime)]
#[tokio::test]
async fn queued_retry_publishes_configured_backoff_once_or_preserves_the_original_error() {
    use crate::config::AdmissionProfile;
    use crate::queue::QueueRuntime;

    let backoff = Duration::from_secs(4);
    for closed in [false, true] {
        let config = Config {
            experimental_in_memory: true,
            admission_profile: AdmissionProfile::FunctionQueue,
            retry_initial_backoff: backoff,
            retry_max_backoff: backoff,
            ..Config::default()
        };
        let shared = InvocationShared::new(config.clone()).unwrap();
        let capacity = shared.capacity();
        let generation = capacity.register("fn", 1).unwrap();
        let owner = Arc::new(shared.admit_execution("fn", generation.id, 16).unwrap());
        let runtime = QueueRuntime::start(&shared, Arc::clone(capacity), &config).unwrap();
        let (grants, mut dispatch) = tokio::sync::mpsc::channel(1);
        let (waiter, mut result) = oneshot::channel();
        let id = "retry-publication";
        shared
            .insert_live_queued(
                id,
                "fn",
                generation.id,
                3,
                SystemTime::now(),
                owner.logical_released(),
                owner.input_references(),
                Arc::new(Notify::new()),
                Some(waiter),
                true,
                None,
                None,
                Arc::downgrade(&owner),
                grants,
                1,
                InvocationKind::Sync,
            )
            .unwrap();
        let AttemptStart::Started(reader) = shared.begin_attempt(id, 1) else {
            panic!("the initial attempt must be running");
        };
        let answer = Arc::new(TerminalAnswer::error("ORIGINAL", "busy".into(), Some(503)));
        let observations = || capacity.application_metric_snapshot()["fn"];
        let before = Instant::now();
        assert!(matches!(
            shared.conclude_attempt(id, Some(1), &answer),
            AttemptConclusion::RetryPrepared { queued: true }
        ));
        let after = Instant::now();
        let (attempt, due) = shared.pending_retry(id).unwrap();
        assert_eq!(attempt, 2);
        assert!(due >= before + backoff / 2 && due <= after + backoff);
        assert_eq!(
            (
                observations().retry,
                observations().enqueue,
                observations().error
            ),
            (1, 0, 0)
        );
        assert_eq!(runtime.snapshot().pending, 0);
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        if closed {
            runtime.dispose();
            let (selected, waiters) = shared
                .publish_prepared_retry(id)
                .expect("closed queue refuses publication");
            assert_eq!(waiters.len(), 1);
            for waiter in waiters {
                waiter.send(Arc::clone(&selected)).unwrap();
            }
            assert!(Arc::ptr_eq(&result.try_recv().unwrap(), &selected));
            assert_eq!(selected.state, TerminalState::Error);
            assert_eq!(selected.status_code, Some(503));
            assert_eq!(
                selected.error.as_ref().unwrap().code.as_deref(),
                Some("ORIGINAL")
            );
            assert_eq!(
                selected.error.as_ref().unwrap().message.as_deref(),
                Some("busy")
            );
            let published = observations();
            assert_eq!(
                (
                    published.retry,
                    published.enqueue,
                    published.error,
                    published.queue_rejected
                ),
                (1, 0, 1, 1)
            );
            assert!(shared.conclude_retry_refusal(id, 2, &answer).is_none());
            assert!(shared.publish_prepared_retry(id).is_none());
            assert_eq!(shared.lock_inner().live[id].attempt, 2);
            assert_eq!(observations(), published);
            assert_eq!(shared.snapshot().outcomes, 1);
            assert_eq!(shared.snapshot().executions_global, 0);
            assert_eq!(runtime.snapshot().pending, 0);
        } else {
            assert!(shared.publish_prepared_retry(id).is_none());
            let published = observations();
            assert_eq!(
                (published.retry, published.enqueue, published.error),
                (1, 1, 0)
            );
            let queue = runtime.snapshot();
            assert_eq!((queue.pending, queue.delayed), (1, 1));
            assert!(shared.publish_prepared_retry(id).is_none());
            assert_eq!(observations(), published);
            assert_eq!(runtime.snapshot(), queue);
            assert!(matches!(
                result.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        assert!(matches!(
            dispatch.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        drop(reader);
        shared.begin_shutdown();
        runtime.dispose();
        runtime.close().await.unwrap();
        drop(owner);
        assert_eq!(shared.snapshot().input_bytes_global, 0);
        assert_eq!(shared.snapshot().input_references, 0);
    }
}

#[cfg(queue_runtime)]
#[tokio::test]
async fn retry_publication_rejects_stale_attempts_and_reclaims_tickets_after_terminal_selection() {
    use crate::{config::AdmissionProfile, queue::QueueRuntime};

    for superseded_after_enqueue in [false, true] {
        let config = Config {
            experimental_in_memory: true,
            admission_profile: AdmissionProfile::FunctionQueue,
            retry_initial_backoff: Duration::from_secs(4),
            retry_max_backoff: Duration::from_secs(4),
            ..Config::default()
        };
        let shared = InvocationShared::new(config.clone()).unwrap();
        let capacity = shared.capacity();
        let generation = capacity.register("fn", 1).unwrap();
        let owner = Arc::new(shared.admit_execution("fn", generation.id, 16).unwrap());
        let runtime = QueueRuntime::start(&shared, Arc::clone(capacity), &config).unwrap();
        let (grants, mut dispatch) = tokio::sync::mpsc::channel(1);
        let (waiter, mut result) = oneshot::channel();
        let id = "terminal-race";
        shared
            .insert_live_queued(
                id,
                "fn",
                generation.id,
                2,
                SystemTime::now(),
                owner.logical_released(),
                owner.input_references(),
                Arc::new(Notify::new()),
                Some(waiter),
                true,
                None,
                None,
                Arc::downgrade(&owner),
                grants,
                1,
                InvocationKind::Sync,
            )
            .unwrap();
        let AttemptStart::Started(reader) = shared.begin_attempt(id, 1) else {
            panic!("initial attempt must start");
        };
        let failure = Arc::new(TerminalAnswer::error("FIRST", "retry".into(), Some(503)));
        assert!(matches!(
            shared.conclude_attempt(id, Some(1), &failure),
            AttemptConclusion::RetryPrepared { queued: true }
        ));
        let prepared = shared.pending_retry(id).unwrap();
        assert_eq!(prepared.0, 2);

        let success = Arc::new(TerminalAnswer::success());
        assert!(shared.complete_callback(id, Some(1), &success).is_empty());
        assert_eq!(shared.pending_retry(id), Some(prepared));
        assert_eq!(capacity.application_metric_snapshot()["fn"].enqueue, 0);
        assert!(runtime.reserved_counts().is_empty());
        assert!(matches!(
            result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        let terminal_attempt = if superseded_after_enqueue {
            let callback_shared = Arc::downgrade(&shared);
            let queue = Arc::clone(&runtime);
            *shared.after_retry_enqueue.lock().unwrap() = Some(Box::new(move || {
                let shared = callback_shared.upgrade().unwrap();
                assert!(matches!(
                    shared.conclude_attempt(id, Some(2), &failure),
                    AttemptConclusion::RetryPrepared { queued: true }
                ));
                assert_eq!(queue.reserved_counts().get("fn"), Some(&1));
            }));
            assert!(shared.publish_prepared_retry(id).is_none());
            assert!(runtime.reserved_counts().is_empty());
            assert_eq!(shared.pending_retry(id).unwrap().0, 3);
            3
        } else {
            2
        };
        let waiters = shared.complete_callback(id, Some(terminal_attempt), &success);
        assert_eq!(waiters.len(), 1);
        for waiter in waiters {
            waiter.send(Arc::clone(&success)).unwrap();
        }
        assert!(shared.publish_prepared_retry(id).is_none());
        assert_eq!(
            capacity.application_metric_snapshot()["fn"].enqueue,
            u64::from(superseded_after_enqueue)
        );
        assert!(runtime.reserved_counts().is_empty());
        assert_eq!(runtime.snapshot().pending, 0);
        assert_eq!(runtime.snapshot().delayed, 0);
        assert!(shared.pending_retry(id).is_none());
        assert!(matches!(
            dispatch.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert!(Arc::ptr_eq(&result.try_recv().unwrap(), &success));
        let ExecutionStatusSnapshot::Terminal { answer, .. } = shared.status_snapshot(id).unwrap()
        else {
            panic!("the terminal outcome must remain readable");
        };
        assert!(Arc::ptr_eq(&answer, &success));
        drop(reader);
        shared.begin_shutdown();
        runtime.dispose();
        runtime.close().await.unwrap();
        drop(owner);
        assert_eq!(shared.snapshot().input_bytes_global, 0);
        assert_eq!(shared.snapshot().input_references, 0);
    }
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn sync_retry_cannot_publish_into_a_same_name_replacement() {
    use crate::{
        config::{AdmissionProfile, SyncQueueConfig},
        queue::{QueueRuntime, QueuedTicket},
    };

    let config = Config {
        experimental_in_memory: true,
        admission_profile: AdmissionProfile::SyncQueue,
        initial_strategy: "shared-queue".into(),
        retry_initial_backoff: Duration::from_secs(2),
        retry_max_backoff: Duration::from_secs(2),
        sync_queue: SyncQueueConfig {
            max_queue_wait_nanos: 10_000_000_000,
            ..Default::default()
        },
        ..Config::default()
    };
    let shared = InvocationShared::new(config.clone()).unwrap();
    let capacity = shared.capacity();
    let old = capacity.register("echo", 1).unwrap();
    let runtime = QueueRuntime::start(&shared, Arc::clone(capacity), &config).unwrap();
    let owner = Arc::new(shared.admit_execution("echo", old.id, 16).unwrap());
    let (grants, mut dispatch) = tokio::sync::mpsc::channel(1);
    let (waiter, mut result) = oneshot::channel();
    let id = "old-execution";
    shared
        .insert_live_queued(
            id,
            "echo",
            old.id,
            1,
            SystemTime::now(),
            owner.logical_released(),
            owner.input_references(),
            Arc::new(Notify::new()),
            Some(waiter),
            true,
            None,
            None,
            Arc::downgrade(&owner),
            grants,
            3,
            InvocationKind::Sync,
        )
        .unwrap();
    let AttemptStart::Started(reader) = shared.begin_attempt(id, 1) else {
        panic!("the original attempt must start");
    };
    let failure = Arc::new(TerminalAnswer::error(
        "FIRST",
        "original answer".into(),
        Some(503),
    ));
    assert!(matches!(
        shared.conclude_attempt(id, Some(1), &failure),
        AttemptConclusion::RetryPrepared { queued: true }
    ));
    assert_eq!(shared.pending_retry(id).unwrap().0, 2);
    assert!(capacity.is_active(&old));
    let replacement_capacity = Arc::clone(capacity);
    let retiring = old.clone();
    *shared.before_retry_enqueue.lock().unwrap() = Some(Box::new(move || {
        replacement_capacity.retire_generation(&retiring);
        let replacement = replacement_capacity.register("echo", 1).unwrap();
        assert_ne!(replacement, retiring);
    }));

    let (answer, waiters) = shared
        .publish_prepared_retry(id)
        .expect("the gateway refuses the old generation");
    assert_eq!(answer.status_code, Some(503));
    assert_eq!(
        answer.error.as_ref().unwrap().code.as_deref(),
        Some("FIRST")
    );
    assert_eq!(
        answer.error.as_ref().unwrap().message.as_deref(),
        Some("original answer")
    );
    assert_eq!(waiters.len(), 1);
    for waiter in waiters {
        waiter.send(Arc::clone(&answer)).unwrap();
    }
    assert!(Arc::ptr_eq(&result.try_recv().unwrap(), &answer));
    let replacement = capacity.active_generation("echo").unwrap();
    assert_ne!(replacement, old);
    assert!(shared.pending_retry(id).is_none());
    assert_eq!(runtime.reserved_total(), 0);
    assert_eq!(capacity.application_metric_snapshot()["echo"].enqueue, 0);
    assert!(matches!(
        dispatch.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));

    let new_owner = Arc::new(shared.admit_execution("echo", replacement.id, 16).unwrap());
    let queued = new_owner.retain_queued_input().unwrap();
    let (grants, mut current_dispatch) = tokio::sync::mpsc::channel(1);
    let new_id = "replacement-execution";
    shared
        .insert_live_queued(
            new_id,
            "echo",
            replacement.id,
            0,
            SystemTime::now(),
            new_owner.logical_released(),
            new_owner.input_references(),
            Arc::new(Notify::new()),
            None,
            true,
            None,
            None,
            Arc::downgrade(&new_owner),
            grants.clone(),
            3,
            InvocationKind::Sync,
        )
        .unwrap();
    let ticket = QueuedTicket::new(queued, Arc::clone(&new_owner), grants);
    assert!(
        runtime
            .sync_enqueue_fresh(new_id, 1, "echo", 3, ticket)
            .is_ok()
    );
    let grant = tokio::time::timeout(Duration::from_secs(2), current_dispatch.recv())
        .await
        .unwrap()
        .expect("only the replacement receives a grant");
    assert_eq!(grant.lease.generation(), &replacement);
    assert_eq!(grant.attempt, 1);
    assert!(dispatch.try_recv().is_err());
    drop(grant);
    drop(reader);
    shared.begin_shutdown();
    runtime.dispose();
    runtime.close().await.unwrap();
    drop(owner);
    drop(new_owner);
    assert_eq!(shared.snapshot().input_bytes_global, 0);
    assert_eq!(shared.snapshot().input_references, 0);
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

#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn sync_retry_at_or_after_its_gateway_deadline_preserves_the_original_error() {
    use crate::{
        config::{AdmissionProfile, SyncQueueConfig},
        queue::QueueRuntime,
        sync_queue_api::SyncQueueRejectReason,
    };

    let max_wait = Duration::from_millis(100);
    for after_deadline in [Duration::ZERO, Duration::from_millis(1)] {
        let config = Config {
            experimental_in_memory: true,
            admission_profile: AdmissionProfile::SyncQueue,
            initial_strategy: "shared-queue".into(),
            retry_initial_backoff: Duration::from_secs(2),
            retry_max_backoff: Duration::from_secs(2),
            sync_queue: SyncQueueConfig {
                max_queue_wait_nanos: max_wait.as_nanos() as i128,
                ..Default::default()
            },
            ..Config::default()
        };
        let shared = InvocationShared::new(config.clone()).unwrap();
        let capacity = shared.capacity();
        let generation = capacity.register("echo", 1).unwrap();
        let runtime = QueueRuntime::start(&shared, Arc::clone(capacity), &config).unwrap();
        let owner = Arc::new(shared.admit_execution("echo", generation.id, 16).unwrap());
        let (grants, mut dispatch) = tokio::sync::mpsc::channel(1);
        let id = "retry-deadline";
        shared
            .insert_live_queued(
                id,
                "echo",
                generation.id,
                1,
                SystemTime::now(),
                owner.logical_released(),
                owner.input_references(),
                Arc::new(Notify::new()),
                None,
                true,
                None,
                None,
                Arc::downgrade(&owner),
                grants,
                3,
                InvocationKind::Sync,
            )
            .unwrap();
        let AttemptStart::Started(reader) = shared.begin_attempt(id, 1) else {
            panic!("the original attempt must start");
        };
        let failure = Arc::new(TerminalAnswer::error(
            "FIRST",
            "original answer".into(),
            Some(503),
        ));
        assert!(matches!(
            shared.conclude_attempt(id, Some(1), &failure),
            AttemptConclusion::RetryPrepared { queued: true }
        ));
        let (attempt, eligible_at) = shared.pending_retry(id).unwrap();
        assert_eq!(attempt, 2);
        runtime
            .retry_admission_now
            .set(eligible_at - max_wait - after_deadline)
            .unwrap();

        let (answer, _) = shared
            .publish_prepared_retry(id)
            .unwrap_or_else(|| panic!("accepted retry {after_deadline:?} past its deadline"));
        assert_eq!(answer.status_code, failure.status_code);
        assert_eq!(
            answer.error.as_ref().unwrap().code.as_deref(),
            Some("FIRST")
        );
        assert_eq!(
            answer.error.as_ref().unwrap().message.as_deref(),
            Some("original answer")
        );
        assert!(capacity.is_active(&generation));
        assert!(shared.pending_retry(id).is_none());
        assert_eq!(runtime.reserved_total(), 0);
        assert_eq!(capacity.application_metric_snapshot()["echo"].enqueue, 0);
        assert!(dispatch.try_recv().is_err());
        let counters = capacity.sync_metric_snapshot()["echo"].counters;
        assert_eq!(counters.admitted, 0);
        assert_eq!(counters.rejected, 1);
        let mut expected = [0; 3];
        expected[SyncQueueRejectReason::Timeout.index()] = 1;
        assert_eq!(counters.rejected_by_reason, expected);

        drop(reader);
        shared.begin_shutdown();
        runtime.dispose();
        runtime.close().await.unwrap();
        drop(owner);
        assert_eq!(shared.snapshot().input_references, 0);
        assert_eq!(shared.snapshot().input_bytes_global, 0);
    }
}

#[cfg(not(queue_runtime))]
#[test]
fn direct_terminal_selection_blocks_retry_publication_for_the_same_attempt() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .unwrap();
    let capacity = shared.capacity();
    let generation = capacity.register("fn", 1).unwrap();
    let owner = shared.admit_execution("fn", generation.id, 16).unwrap();
    let (sender, mut receiver) = oneshot::channel();
    let id = "settled-before-retry";
    assert!(shared.publish_live(
        id,
        "fn",
        generation.id,
        1,
        SystemTime::now(),
        owner.logical_released(),
        Arc::new(Notify::new()),
        sender,
    ));
    let AttemptStart::Started(reader) = shared.begin_attempt(id, 1) else {
        panic!("the original transport must still be owned");
    };
    let success = Arc::new(TerminalAnswer::success());
    let listeners = shared.complete_callback(id, Some(1), &success);
    assert_eq!(listeners.len(), 1);
    for listener in listeners {
        listener.send(Arc::clone(&success)).unwrap();
    }
    assert!(Arc::ptr_eq(&receiver.try_recv().unwrap(), &success));
    assert!(shared.lock_inner().live[id].completed);
    let archived = || match shared.status_snapshot(id).unwrap() {
        ExecutionStatusSnapshot::Terminal { answer, .. } => answer,
        _ => panic!("the delivered success must remain readable"),
    };
    let before = archived();
    assert_eq!(before.state, TerminalState::Success);

    let failure = Arc::new(TerminalAnswer::error(
        "LATE",
        "late failure".into(),
        Some(503),
    ));
    assert!(shared.complete_callback(id, Some(1), &failure).is_empty());
    assert!(shared.pending_retry(id).is_none());
    assert_eq!(shared.snapshot().retry_waiting, 0);
    assert!(Arc::ptr_eq(&archived(), &before));
    let metrics = capacity.application_metric_snapshot()["fn"];
    assert_eq!(metrics.retry, 0);
    assert_eq!(metrics.enqueue, 0);
    assert_eq!(metrics.queue_rejected, 0);
    assert_eq!(metrics.dispatch, 0);

    drop(reader);
    drop(owner);
    shared.begin_shutdown();
    assert_eq!(shared.snapshot().input_bytes_global, 0);
    assert_eq!(shared.snapshot().input_references, 0);
}

#[cfg(feature = "sync-queue")]
#[tokio::test]
async fn shutdown_during_retry_publication_refuses_the_ticket_and_releases_input() {
    use crate::{AppState, config::AdmissionProfile};

    let state = Arc::new(
        AppState::new(Config {
            experimental_in_memory: true,
            admission_profile: AdmissionProfile::FunctionQueue,
            initial_strategy: "shared-queue".into(),
            ..Config::default()
        })
        .await
        .unwrap(),
    );
    let shared = state.invocation();
    let capacity = shared.capacity();
    let generation = capacity.register("echo", 1).unwrap();
    let owner = Arc::new(shared.admit_execution("echo", generation.id, 16).unwrap());
    let (sender, mut grants) = tokio::sync::mpsc::channel(1);
    let (waiter, mut result) = oneshot::channel();
    let id = "retry-before-shutdown";
    shared
        .insert_live_queued(
            id,
            "echo",
            generation.id,
            1,
            SystemTime::now(),
            owner.logical_released(),
            owner.input_references(),
            Arc::new(Notify::new()),
            Some(waiter),
            true,
            None,
            None,
            Arc::downgrade(&owner),
            sender,
            3,
            InvocationKind::Sync,
        )
        .unwrap();
    let AttemptStart::Started(reader) = shared.begin_attempt(id, 1) else {
        panic!("the initial attempt must start");
    };
    let failed = Arc::new(TerminalAnswer::error(
        "TRY_AGAIN",
        "transient".into(),
        Some(503),
    ));
    assert!(matches!(
        shared.conclude_attempt(id, Some(1), &failed),
        AttemptConclusion::RetryPrepared { queued: true }
    ));
    assert_eq!(shared.pending_retry(id).unwrap().0, 2);
    assert_eq!(shared.snapshot().input_references, 3);

    let state_for_shutdown = Arc::downgrade(&state);
    *shared.before_retry_enqueue.lock().unwrap() = Some(Box::new(move || {
        state_for_shutdown.upgrade().unwrap().begin_shutdown();
    }));
    assert!(shared.publish_prepared_retry(id).is_none());
    assert!(shared.is_closed());
    assert!(shared.pending_retry(id).is_none());
    assert!(matches!(
        result.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    assert!(grants.try_recv().is_err());
    assert_eq!(capacity.application_metric_snapshot()["echo"].enqueue, 0);
    assert_eq!(state.queue().reserved_total(), 0);
    assert!(matches!(
        shared.admit_execution("echo", generation.id, 16),
        Err(AdmissionError::Closed)
    ));

    drop(reader);
    drop(owner);
    tokio::time::timeout(Duration::from_secs(2), state.join_shutdown())
        .await
        .expect("the worker must close without waiting for the retry deadline")
        .unwrap();
    let drained = shared.snapshot();
    assert_eq!(drained.input_bytes_global, 0);
    assert_eq!(drained.input_references, 0);
    assert_eq!(drained.executions_global, 0);
}
