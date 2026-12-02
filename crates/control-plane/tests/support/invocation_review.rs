//! Private-store regressions for independent clock and terminal-state review.
use super::*;

#[path = "retry_review.rs"]
mod retry_review;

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
    let shared = shared();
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
    assert!(
        shared
            .complete_task("once", None, &TerminalAnswer::success())
            .is_none(),
        "the live record was removed by the first completion"
    );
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
    assert_eq!(
        inner.outcomes["expired"].answer.state,
        TerminalState::Timeout
    );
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
