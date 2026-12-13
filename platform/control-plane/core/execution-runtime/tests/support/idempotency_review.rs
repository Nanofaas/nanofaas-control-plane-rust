//! Independent store transition/expiry review; included by the private module.
use super::*;
use std::time::{Duration, Instant};

fn claim(store: &mut IdempotencyStore, function: &str, key: &str, now: Instant) -> String {
    match store.acquire_or_get(function, key, now) {
        AcquireResult::Claimed { token } => token,
        other => panic!("expected a fresh claim, got {other:?}"),
    }
}

#[test]
fn review_clear_does_not_reuse_pending_tokens_or_let_old_guard_release_new_claim() {
    let now = Instant::now();
    let mut store =
        IdempotencyStore::new(Duration::from_secs(60), Duration::from_secs(5), 1).unwrap();
    let old = claim(&mut store, "fn", "key", now);
    store.clear();
    let new = claim(&mut store, "fn", "key", now);
    assert_ne!(old, new);
    assert!(!store.abandon_claim("fn", "key", &old, now));
    assert!(
        store
            .publish_claim("fn", "key", &old, "old-execution", now)
            .is_err()
    );
    assert_eq!(store.occupied(), 1);
    assert_eq!(
        store.acquire_or_get("fn", "key", now),
        AcquireResult::Pending
    );
    store
        .publish_claim("fn", "key", &new, "new-execution", now)
        .unwrap();
}

#[test]
fn review_abandon_reclaim_and_publication_each_restart_only_their_own_window() {
    let now = Instant::now();
    let live = Duration::from_secs(10);
    let mut store = IdempotencyStore::new(live, Duration::from_secs(3), 1).unwrap();
    let token = claim(&mut store, "fn", "key", now);
    store
        .publish_claim("fn", "key", &token, "old", now + Duration::from_secs(8))
        .unwrap();
    assert_eq!(store.sweep(now + live), 0);
    assert!(store.mark_reclaimable("fn", "key", "old", now + Duration::from_secs(16)));
    assert_eq!(store.sweep(now + Duration::from_secs(18)), 0);
    let AcquireResult::Claimed { token } =
        store.claim_if_matches("fn", "key", "old", now + Duration::from_secs(24))
    else {
        panic!("abandonment must retain a reclaimable binding for its own live window");
    };
    assert_eq!(store.sweep(now + Duration::from_secs(26)), 0);
    store
        .publish_claim("fn", "key", &token, "new", now + Duration::from_secs(32))
        .unwrap();
    assert_eq!(store.sweep(now + Duration::from_secs(34)), 0);
    assert!(!store.mark_terminal("fn", "key", "old", now + Duration::from_secs(40)));
    assert_eq!(
        store.sweep(now + Duration::from_secs(42)),
        1,
        "stale completion must not extend or shorten replacement expiry"
    );
    assert_eq!(store.occupied(), 0);
}

#[test]
fn review_key_contents_are_exact_and_expiry_at_equality_does_not_touch_other_keys() {
    let now = Instant::now();
    let mut store =
        IdempotencyStore::new(Duration::from_secs(10), Duration::from_secs(3), 4).unwrap();
    let first = claim(&mut store, "fn", "key", now);
    let second = claim(&mut store, "fn", " key ", now + Duration::from_secs(1));
    let third = claim(&mut store, "fn", "KEY", now + Duration::from_secs(2));
    let fourth = claim(&mut store, "fn", "key\u{a0}", now + Duration::from_secs(3));
    assert_eq!(store.occupied(), 4);
    let replacement = claim(&mut store, "fn", "key", now + Duration::from_secs(10));
    assert_ne!(first, replacement);
    assert_eq!(store.occupied(), 4);
    for (key, token) in [(" key ", second), ("KEY", third), ("key\u{a0}", fourth)] {
        store
            .publish_claim("fn", key, &token, key, now + Duration::from_secs(10))
            .unwrap();
    }
    assert_eq!(store.occupied(), 4);
}
