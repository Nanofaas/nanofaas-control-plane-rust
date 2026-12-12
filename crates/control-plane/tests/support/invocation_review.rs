//! Private-store regressions for independent clock and terminal-state review.
use super::*;

#[path = "retry_review.rs"]
mod retry_review;

#[cfg(feature = "sync-queue")]
#[path = "../../../../platform/core/scheduler/tests/support/queued_attempt_model.rs"]
mod queued_attempt_model;

#[cfg(feature = "autoscaler")]
impl InvocationShared {
    pub(crate) fn sweep_at_first_execution_deadline_for_test(&self) -> String {
        let (id, admitted_at) = {
            let inner = self.lock_inner();
            let (id, first) = inner
                .live
                .iter()
                .min_by_key(|(_, entry)| entry.admitted_at)
                .unwrap();
            (id.clone(), first.admitted_at)
        };
        self.sweep_at(admitted_at + self.config.max_lifetime);
        id
    }
}

#[tokio::test]
async fn concurrent_admissions_enforce_execution_and_input_budgets_atomically() {
    const CONTENDERS: usize = 16;
    const INPUT_BYTES: usize = 32;

    for (limits, expected_refusal) in [
        (
            Config {
                executions_global: 5,
                executions_per_function: 3,
                ..Config::default()
            },
            AdmissionError::Execution,
        ),
        (
            Config {
                input_bytes_global: 5 * INPUT_BYTES,
                input_bytes_per_function: 3 * INPUT_BYTES,
                retained_input_max_bytes: INPUT_BYTES,
                ..Config::default()
            },
            AdmissionError::Input,
        ),
    ] {
        let shared = InvocationShared::new(limits).unwrap();
        let start = std::sync::Barrier::new(CONTENDERS);
        let held = std::thread::scope(|scope| {
            let contenders: Vec<_> = (0..CONTENDERS)
                .map(|index| {
                    let name = if index % 2 == 0 { "first" } else { "second" };
                    let start = &start;
                    let shared = &shared;
                    scope.spawn(move || {
                        start.wait();
                        shared.admit_execution(name, 1, INPUT_BYTES)
                    })
                })
                .collect();
            contenders
                .into_iter()
                .filter_map(|worker| match worker.join().unwrap() {
                    Ok(reservation) => Some(reservation),
                    Err(error) => {
                        assert_eq!(error, expected_refusal);
                        None
                    }
                })
                .collect::<Vec<_>>()
        });

        assert_eq!(held.len(), 5);
        let snapshot = shared.snapshot();
        assert_eq!(snapshot.executions_global, 5);
        assert_eq!(snapshot.input_bytes_global, 5 * INPUT_BYTES);
        for name in ["first", "second"] {
            let count = snapshot.executions_by_name[name];
            assert!((2..=3).contains(&count));
            assert_eq!(snapshot.input_bytes_by_name[name], count * INPUT_BYTES);
        }

        drop(held);
        let drained = shared.snapshot();
        assert_eq!(drained.executions_global, 0);
        assert_eq!(drained.input_bytes_global, 0);
        assert!(drained.executions_by_name.is_empty());
        assert!(drained.input_bytes_by_name.is_empty());
    }
}

#[tokio::test]
async fn old_generation_guards_still_charge_named_budgets_and_spare_replacement() {
    let shared = InvocationShared::new(Config {
        executions_per_function: 2,
        input_bytes_per_function: 96,
        retained_input_max_bytes: 96,
        waiters_per_function: 2,
        ..Config::default()
    })
    .unwrap();
    let capacity = shared.capacity();
    let old = capacity.register("fn", 1).unwrap();
    let old_execution = shared.admit_execution("fn", old.id, 32).unwrap();
    let old_waiter = shared.reserve_waiter("fn").unwrap();

    capacity.remove("fn");
    let replacement = capacity.register("fn", 1).unwrap();
    assert_ne!(replacement, old);
    assert!(matches!(
        shared.admit_execution("fn", replacement.id, 65),
        Err(AdmissionError::Input)
    ));
    let execution = shared.admit_execution("fn", replacement.id, 48).unwrap();
    let waiter = shared.reserve_waiter("fn").unwrap();
    assert!(matches!(
        shared.admit_execution("fn", replacement.id, 1),
        Err(AdmissionError::Execution)
    ));
    assert!(matches!(
        shared.reserve_waiter("fn"),
        Err(AdmissionError::Waiter)
    ));

    let held = shared.snapshot();
    assert_eq!(held.executions_by_name["fn"], 2);
    assert_eq!(held.input_bytes_by_name["fn"], 80);
    assert_eq!(held.waiters_by_name["fn"], 2);
    drop(old_execution);
    drop(old_waiter);

    let remaining = shared.snapshot();
    assert_eq!(remaining.executions_by_name["fn"], 1);
    assert_eq!(remaining.input_bytes_by_name["fn"], 48);
    assert_eq!(remaining.waiters_by_name["fn"], 1);
    drop(execution);
    drop(waiter);

    let drained = shared.snapshot();
    assert_eq!(drained.executions_global, 0);
    assert_eq!(drained.input_bytes_global, 0);
    assert_eq!(drained.waiters_global, 0);
}

#[cfg(feature = "runtime-config")]
#[tokio::test]
async fn increasing_limits_preserves_ownership_across_replacement() {
    let shared = InvocationShared::new(Config {
        executions_global: 1,
        executions_per_function: 1,
        input_bytes_global: 3,
        input_bytes_per_function: 3,
        ..Config::default()
    })
    .unwrap();
    let capacity = shared.capacity();
    let original = capacity.register("fn", 1).unwrap();
    let original_charge = shared.admit_execution("fn", original.id, 3).unwrap();
    capacity.remove("fn");
    let replacement = capacity.register("fn", 1).unwrap();
    assert_ne!(original, replacement);
    assert!(matches!(
        shared.admit_execution("fn", replacement.id, 5),
        Err(AdmissionError::Execution)
    ));

    shared.replace_admission_limits(InvocationLimits {
        executions_global: 2,
        executions_per_function: 2,
        input_bytes_global: 8,
        input_bytes_per_function: 8,
        ..shared.admission_limits()
    });
    let replacement_charge = shared.admit_execution("fn", replacement.id, 5).unwrap();
    let occupied = shared.snapshot();
    assert_eq!(occupied.executions_by_name["fn"], 2);
    assert_eq!(occupied.input_bytes_by_name["fn"], 8);

    drop(original_charge);
    let remaining = shared.snapshot();
    assert_eq!(remaining.executions_by_name["fn"], 1);
    assert_eq!(remaining.input_bytes_by_name["fn"], 5);
    drop(replacement_charge);
    let drained = shared.snapshot();
    assert_eq!(drained.executions_global, 0);
    assert_eq!(drained.input_bytes_global, 0);
}

#[tokio::test]
async fn shutdown_racing_waiter_reservations_fences_new_callers_and_drains_guards() {
    const ARRIVALS: usize = 8;
    let shared = shared();
    let existing = shared.reserve_waiter("first").unwrap();
    let start = std::sync::Barrier::new(ARRIVALS + 1);
    let admitted = std::thread::scope(|scope| {
        let arrivals: Vec<_> = (0..ARRIVALS)
            .map(|_| {
                let start = &start;
                let shared = &shared;
                scope.spawn(move || {
                    start.wait();
                    shared.reserve_waiter("second")
                })
            })
            .collect();
        start.wait();
        shared.begin_shutdown();
        arrivals
            .into_iter()
            .filter_map(|worker| match worker.join().unwrap() {
                Ok(guard) => Some(guard),
                Err(error) => {
                    assert_eq!(error, AdmissionError::Closed);
                    None
                }
            })
            .collect::<Vec<_>>()
    });

    assert!(matches!(
        shared.reserve_waiter("first"),
        Err(AdmissionError::Closed)
    ));
    assert_eq!(shared.snapshot().waiters_global, 1 + admitted.len());
    drop(existing);
    drop(admitted);
    let drained = shared.snapshot();
    assert_eq!(drained.waiters_global, 0);
    assert!(drained.waiters_by_name.is_empty());
}

fn shared() -> Arc<InvocationShared> {
    InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .unwrap()
}

fn publish(shared: &Arc<InvocationShared>, execution_id: &str, started_at: SystemTime) -> bool {
    let (waiter, _receiver) = oneshot::channel();
    shared.publish_live(
        execution_id,
        "fn",
        1,
        0,
        started_at,
        Arc::new(AtomicBool::new(false)),
        Arc::new(Notify::new()),
        waiter,
    )
}

#[tokio::test]
async fn public_wall_clock_timestamp_does_not_expire_new_live_ownership() {
    let shared = shared();
    // Simulates a wall-clock discontinuity between timestamp creation and
    // maintenance. No system clock is changed; elapsed ownership is near zero.
    assert!(publish(&shared, "clock", UNIX_EPOCH));
    shared.sweep();
    assert!(
        shared.lock_inner().live.contains_key("clock"),
        "public timestamps must not drive elapsed lifetime deadlines"
    );
    shared.begin_shutdown();
}

#[tokio::test]
async fn a_late_terminal_publication_cannot_replace_the_first_outcome() {
    let shared = InvocationShared::new(Config {
        max_lifetime: Duration::from_secs(1),
        ..Config::default()
    })
    .unwrap();
    let started = SystemTime::now();
    assert!(publish(&shared, "once", started));
    assert!(
        shared
            .complete_task(
                "once",
                None,
                &TerminalAnswer::error("FIRST", "first outcome".into(), None)
            )
            .is_some()
    );
    let first_weight = shared.snapshot().outcome_bytes;
    assert!(matches!(shared.begin_retry("once", 2), RetryStart::Changed));
    assert!(matches!(
        shared.begin_attempt("once", 1),
        AttemptStart::Suppressed
    ));
    assert!(
        shared
            .complete_task("once", None, &TerminalAnswer::success())
            .is_none(),
        "the first completion already selected the outcome"
    );
    // The logical record is terminal even if its physical owner has not
    // drained. The lifetime sweep must leave the archived answer untouched.
    shared.sweep_at(Instant::now() + Duration::from_secs(2));
    let inner = shared.lock_inner();
    assert_eq!(
        inner.outcomes["once"]
            .answer
            .error
            .as_ref()
            .and_then(|error| error.code.as_deref()),
        Some("FIRST")
    );
    assert_eq!(inner.outcome_bytes, first_weight);
    assert_eq!(inner.outcome_order.len(), 1);
}

#[tokio::test]
async fn elapsed_lifetime_expires_despite_a_future_public_timestamp_and_late_answer() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        max_lifetime: Duration::from_millis(50),
        ..Config::default()
    })
    .unwrap();
    let future_timestamp = SystemTime::now() + Duration::from_secs(3600);
    assert!(publish(&shared, "expired", future_timestamp));
    shared
        .lock_inner()
        .live
        .get_mut("expired")
        .unwrap()
        .admitted_at = Instant::now() - Duration::from_secs(1);
    shared.sweep();
    assert!(
        shared
            .complete_task("expired", None, &TerminalAnswer::success())
            .is_none(),
        "the expired record was removed before the late answer"
    );
    let inner = shared.lock_inner();
    assert!(inner.live.is_empty());
    assert_eq!(inner.outcomes["expired"].answer.state, TerminalState::Error);
    assert_eq!(
        inner.outcomes["expired"]
            .answer
            .error
            .as_ref()
            .unwrap()
            .code
            .as_deref(),
        Some("EXECUTION_EXPIRED")
    );
    assert_eq!(inner.outcome_order.len(), 1);
}

#[path = "idempotency_lifecycle_review.rs"]
mod idempotency_lifecycle_review;

#[tokio::test]
async fn completion_and_administrative_expiry_settle_the_keyed_execution_once() {
    let lifetime = Duration::from_secs(2);
    for first in [
        Some(TerminalState::Success),
        Some(TerminalState::Error),
        None,
    ] {
        let shared = InvocationShared::new(Config {
            experimental_in_memory: true,
            max_lifetime: lifetime,
            ..Config::default()
        })
        .unwrap();
        let id = "racing";
        let name = "fn";
        let key = "claim";
        let generation = shared.capacity().register(name, 1).unwrap();
        let owner = shared.admit_execution(name, generation.id, 32).unwrap();
        let slot = shared.try_concurrency_direct(name, 1).unwrap();
        let waiter = shared.reserve_waiter(name).unwrap();
        let KeyedLookup::Fresh { token } = shared.keyed_lookup(name, key, Instant::now()) else {
            panic!("new admission must claim the key");
        };
        let (sender, receiver) = oneshot::channel();
        shared
            .insert_live(
                id,
                name,
                generation.id,
                0,
                SystemTime::now(),
                owner.logical_released(),
                owner.input_references(),
                Arc::new(Notify::new()),
                Some(sender),
                true,
                Some(key),
                Some(&token),
                InvocationKind::Sync,
            )
            .unwrap();
        let AttemptStart::Started(reader) = shared.begin_attempt(id, 1) else {
            panic!("physical attempt must start before either terminal event");
        };
        let deadline = Instant::now() + lifetime;
        let complete = || {
            let success = Arc::new(TerminalAnswer::success());
            match shared.conclude_attempt(id, Some(1), &success) {
                AttemptConclusion::Terminal { waiters, answer } => {
                    for waiter in waiters {
                        waiter.send(Arc::clone(&answer)).unwrap();
                    }
                }
                AttemptConclusion::Ignored => {}
                AttemptConclusion::RetryPrepared { .. } => {
                    panic!("a success cannot prepare a retry")
                }
            }
        };
        let expire = || shared.sweep_at(deadline);
        match first {
            Some(TerminalState::Success) => {
                complete();
                expire();
            }
            Some(TerminalState::Error) => {
                expire();
                complete();
            }
            Some(_) => unreachable!(),
            None => {
                let start = std::sync::Barrier::new(2);
                std::thread::scope(|scope| {
                    let completion = scope.spawn(|| {
                        start.wait();
                        complete();
                    });
                    start.wait();
                    expire();
                    completion.join().unwrap();
                });
            }
        }
        let selected = tokio::time::timeout(Duration::from_secs(1), receiver)
            .await
            .unwrap()
            .unwrap();
        drop(waiter);
        if let Some(expected) = first {
            assert_eq!(selected.state, expected);
        }
        let completed = selected.state == TerminalState::Success;
        if !completed {
            assert_eq!(selected.state, TerminalState::Error);
            assert_eq!(
                selected.error.as_ref().unwrap().code.as_deref(),
                Some("EXECUTION_EXPIRED")
            );
        }
        let counters = shared.capacity().application_metric_snapshot()[name];
        assert_eq!(counters.success, u64::from(completed));
        assert_eq!(counters.error, u64::from(!completed));
        let settled = shared.snapshot();
        assert_eq!(settled.outcomes, 1);
        assert_eq!(settled.idempotency_keys_held, usize::from(completed));
        assert_eq!(settled.executions_global, 0);
        assert_eq!(settled.waiters_global, 0);
        assert_eq!(settled.input_bytes_global, 32);
        assert_eq!(settled.concurrency_by_generation[&generation.id], 1);
        complete();
        assert_eq!(shared.snapshot(), settled);
        {
            let inner = shared.lock_inner();
            assert_eq!(inner.outcome_order.len(), 1);
            assert!(Arc::ptr_eq(&inner.outcomes[id].answer, &selected));
        }

        drop(reader);
        drop(slot);
        drop(owner);
        shared.remove_completed(id);
        assert!(shared.lock_inner().live.is_empty());
        let drained = shared.snapshot();
        assert_eq!(drained.input_bytes_global, 0);
        assert!(drained.concurrency_by_generation.is_empty());
        assert_eq!(drained.outcomes, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn background_retention_expires_unstarted_execution_without_requests() {
    let lifetime = Duration::from_secs(30);
    let state = crate::state::AppState::new(Config {
        experimental_in_memory: true,
        max_lifetime: lifetime,
        ..Config::default()
    })
    .await
    .unwrap();
    let shared = state.invocation();
    assert!(publish(shared, "unstarted", SystemTime::now()));
    let waiter = shared.reserve_waiter("fn").unwrap();
    let (sender, receiver) = oneshot::channel();
    assert!(shared.subscribe_live("unstarted", sender));
    state.start_background();
    tokio::time::sleep(Duration::from_millis(1)).await;

    // The timer is virtual, but invocation deadlines use std::time::Instant.
    // Age just this record without running maintenance or advancing both clocks.
    shared
        .lock_inner()
        .live
        .get_mut("unstarted")
        .unwrap()
        .admitted_at = Instant::now() - lifetime;
    assert_eq!(state.invocation_snapshot().live, 1);
    assert_eq!(state.invocation_snapshot().outcomes, 0);

    let answer = tokio::time::timeout(Duration::from_secs(1), receiver)
        .await
        .expect("an owned maintenance tick must notify the waiter without a request")
        .expect("maintenance must send the terminal answer");
    drop(waiter);

    {
        let inner = shared.lock_inner();
        assert!(inner.live.is_empty());
        let archived = inner.outcomes["unstarted"].answer.as_ref();
        for result in [answer.as_ref(), archived] {
            assert_eq!(result.state, TerminalState::Error);
            assert_eq!(
                result
                    .error
                    .as_ref()
                    .and_then(|error| error.code.as_deref()),
                Some("EXECUTION_EXPIRED")
            );
        }
    }

    state.begin_shutdown();
    tokio::time::timeout(Duration::from_secs(1), state.join_shutdown())
        .await
        .expect("shutdown must join the owned maintenance task")
        .unwrap();
}

#[path = "catalog_delete_review.rs"]
mod catalog_delete_review;

#[tokio::test]
async fn fixed_live_lifetime_outlasts_variable_cache_horizon() {
    // Exact boundaries from the independently executed Caffeine ticker probe.
    let full = Duration::from_nanos(i64::MAX as u64);
    let horizon = Duration::from_nanos((i64::MAX as u64) >> 1);
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        max_lifetime: full,
        ..Config::default()
    })
    .unwrap();
    assert!(publish(&shared, "long-live", SystemTime::now()));
    let admitted = shared.lock_inner().live["long-live"].admitted_at;
    shared.sweep_at(admitted + horizon);
    assert!(shared.lock_inner().live.contains_key("long-live"));
    shared.sweep_at(admitted + full - Duration::from_nanos(1));
    assert!(shared.lock_inner().live.contains_key("long-live"));
    shared.sweep_at(admitted + full);
    assert!(!shared.lock_inner().live.contains_key("long-live"));
}

#[path = "response_buffer_review.rs"]
mod response_buffer_review;

#[tokio::test]
async fn shutdown_accepts_its_own_late_attachment_cancellation() {
    let state = crate::state::AppState::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .await
    .unwrap();
    let shared = state.invocation();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (dropped_tx, mut dropped_rx) = tokio::sync::oneshot::channel();
    struct OnDrop(Option<tokio::sync::oneshot::Sender<()>>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            let _ = self.0.take().unwrap().send(());
        }
    }
    let task = tokio::spawn(async move {
        let _owned = OnDrop(Some(dropped_tx));
        let _ = started_tx.send(());
        std::future::pending::<()>().await;
    });
    started_rx.await.unwrap();
    state.begin_shutdown();
    assert!(!shared.attach_task("already-drained", task));
    let joined = state.join_shutdown().await;
    assert!(
        dropped_rx.try_recv().is_ok(),
        "join must observe actual task drop"
    );
    assert!(
        joined.is_ok(),
        "intentional cancellation is successful shutdown: {joined:?}"
    );
}

#[path = "production_capacity_root_review.rs"]
mod production_capacity_review;
