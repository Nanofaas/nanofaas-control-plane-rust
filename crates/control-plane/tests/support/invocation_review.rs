//! Private-store regressions for independent clock and terminal-state review.
use super::*;

fn shared() -> Arc<InvocationShared> {
    InvocationShared::new(Config {
        experimental_in_memory: true,
        ..Config::default()
    })
    .unwrap()
}

#[tokio::test]
async fn public_wall_clock_timestamp_does_not_expire_new_live_ownership() {
    let shared = shared();
    // Simulates a wall-clock discontinuity between timestamp creation and
    // maintenance. No system clock is changed; elapsed ownership is near zero.
    assert!(shared.publish_live("clock", UNIX_EPOCH));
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
    assert!(shared.publish_live("once", started));
    shared.publish_terminal(
        "once",
        &TerminalAnswer::error("FIRST", "first outcome".into(), None),
        started,
        started,
    );
    let first_weight = shared.snapshot().outcome_bytes;
    shared.publish_terminal("once", &TerminalAnswer::success(), started, started);
    let inner = shared.lock_inner();
    assert_eq!(
        inner.outcomes["once"]
            .answer
            .error
            .as_ref()
            .map(|error| error.code.as_str()),
        Some("FIRST")
    );
    assert_eq!(inner.outcome_bytes, first_weight);
    assert_eq!(inner.outcome_order.len(), 1);
}

#[tokio::test]
async fn elapsed_lifetime_expires_despite_a_future_public_timestamp_and_late_answer() {
    let shared = InvocationShared::new(Config {
        experimental_in_memory: true,
        max_lifetime_ms: 50,
        ..Config::default()
    })
    .unwrap();
    let future_timestamp = SystemTime::now() + Duration::from_secs(3600);
    assert!(shared.publish_live("expired", future_timestamp));
    shared
        .lock_inner()
        .live
        .get_mut("expired")
        .unwrap()
        .admitted_at = Instant::now() - Duration::from_secs(1);
    shared.sweep();
    assert!(!shared.publish_terminal(
        "expired",
        &TerminalAnswer::success(),
        future_timestamp,
        SystemTime::now()
    ));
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
            .code,
        "EXECUTION_EXPIRED"
    );
    assert_eq!(inner.outcome_order.len(), 1);
}
