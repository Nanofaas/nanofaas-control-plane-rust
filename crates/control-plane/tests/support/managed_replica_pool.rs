//! Private ordinary Kubernetes Pod pool tests.
//!
//! Unit ownership only: no HTTP, provider, catalog, executor, probe or runtime
//! slot machinery. All six original Java oracle scenarios are reproduced, plus
//! Drop, close fencing, membership churn retention, readiness between acquire
//! and send, re-add of an occupied address, limit reduction and synchronized
//! bounded concurrent acquire/release.

use std::sync::{Arc, Barrier};
use std::thread;

use crate::managed_replica_pool::{ManagedReplicaLease, ManagedReplicaPool};

fn pool(global: usize, per_pod: usize) -> ManagedReplicaPool {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into(), "http://b".into()]);
    pool.update_limits(global, per_pod).expect("valid limits");
    pool
}

fn acquire(pool: &ManagedReplicaPool) -> ManagedReplicaLease {
    pool.acquire().expect("expected admission")
}

#[test]
fn round_robin_global_cap_lowered_limit_and_idempotent_release() {
    let pool = pool(3, 2);
    let mut a = acquire(&pool);
    let mut b = acquire(&pool);
    let mut c = acquire(&pool);
    assert_eq!(
        vec![a.backend(), b.backend(), c.backend()],
        vec!["http://a", "http://b", "http://a"],
        "round robin"
    );
    assert!(pool.acquire().is_none(), "global cap");

    a.release();
    a.release();
    pool.update_limits(1, 1).expect("valid limits");
    assert!(
        pool.acquire().is_none(),
        "lowered cap keeps outstanding leases"
    );
    assert!(
        b.mark_dispatched(),
        "limit reduction does not cancel an outstanding lease"
    );

    b.release();
    c.release();
    let mut next = acquire(&pool);
    assert_eq!(next.endpoint_url(), "http://b/invoke", "cursor preserved");
    assert_eq!(pool.in_flight(), 1);
    next.release();
    assert_eq!(pool.in_flight(), 0);
}

#[test]
fn per_pod_limit_and_no_runtime_probe() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into()]);
    pool.update_limits(4, 1).expect("valid limits");

    let mut a = acquire(&pool);
    assert!(a.is_ready(), "ordinary target is immediately ready");
    assert!(
        !a.execution_evidence(),
        "ordinary evidence is false without a probe"
    );
    assert!(
        pool.acquire().is_none(),
        "per-Pod cap independent of global"
    );
    a.release();
    assert_eq!(pool.in_flight(), 0);
}

#[test]
fn removed_backend_retains_global_lease() {
    let pool = pool(1, 1);
    let mut a = acquire(&pool);
    assert_eq!(a.backend(), "http://a");

    pool.update_backends(vec!["http://b".into()]);
    assert!(!a.mark_dispatched(), "removed target cannot dispatch");
    assert!(pool.acquire().is_none(), "removed lease counts globally");
    assert_eq!(pool.retained_slot_count(), 2);

    a.release();
    assert_eq!(
        pool.retained_slot_count(),
        1,
        "empty removed slot is cleaned"
    );
    let mut b = acquire(&pool);
    assert_eq!(
        b.backend(),
        "http://b",
        "new backend admitted after release"
    );
    assert!(b.mark_dispatched());
    b.release();
}

#[test]
fn remove_readd_preserves_occupied_slot() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into(), "http://b".into()]);
    pool.update_limits(4, 1).expect("valid limits");
    pool.update_backends(vec!["http://a".into()]);

    let mut a = acquire(&pool);
    pool.update_backends(Vec::new());
    pool.update_backends(vec!["http://a".into()]);

    assert!(
        pool.acquire().is_none(),
        "readded backend retains per-Pod lease"
    );
    assert!(a.mark_dispatched(), "readded backend is routable again");
    assert!(!a.mark_dispatched(), "dispatch once");
    a.release();

    let mut next = acquire(&pool);
    assert!(next.mark_dispatched(), "release restores admission");
    next.release();
}

#[test]
fn readiness_drain_and_close_fence_dispatch() {
    let pool = pool(2, 1);
    let mut a = acquire(&pool);
    let mut b = acquire(&pool);
    assert_eq!(a.backend(), "http://a");
    assert_eq!(b.backend(), "http://b");

    pool.update_ready_backends(vec!["http://b".into()]);
    assert!(!a.mark_dispatched(), "readiness rechecked at dispatch");
    pool.begin_drain("http://b");
    assert!(!b.mark_dispatched(), "draining rechecked at dispatch");

    a.release();
    b.release();
    assert!(pool.acquire().is_none(), "unready and draining skipped");

    pool.update_backends(vec!["http://a".into(), "http://b".into()]);
    let mut next = acquire(&pool);
    pool.close();
    assert!(!next.mark_dispatched(), "close fences unsent lease");
    next.release();
    next.release();
    assert!(pool.acquire().is_none(), "closed pool remains closed");
    assert!(pool.is_closed());
}

#[test]
fn concurrent_admission_respects_both_limits() {
    let pool = Arc::new(ManagedReplicaPool::new());
    pool.update_backends(vec!["http://a".into(), "http://b".into()]);
    pool.update_limits(2, 1).expect("valid limits");

    let start = Arc::new(Barrier::new(33));
    let mut workers = Vec::new();
    for _ in 0..32 {
        let pool = Arc::clone(&pool);
        let start = Arc::clone(&start);
        workers.push(thread::spawn(move || {
            start.wait();
            pool.acquire()
        }));
    }
    start.wait();

    let mut admitted: Vec<ManagedReplicaLease> = workers
        .into_iter()
        .filter_map(|worker| worker.join().expect("acquisition worker"))
        .collect();
    assert_eq!(admitted.len(), 2, "parallel admission bounded");
    assert_ne!(
        admitted[0].backend(),
        admitted[1].backend(),
        "parallel per-Pod capacity"
    );
    assert_eq!(pool.in_flight(), 2);

    let release_start = Arc::new(Barrier::new(3));
    let mut releasers = Vec::new();
    for mut lease in admitted.drain(..) {
        let release_start = Arc::clone(&release_start);
        releasers.push(thread::spawn(move || {
            release_start.wait();
            lease.release();
        }));
    }
    release_start.wait();
    for releaser in releasers {
        releaser.join().expect("release worker");
    }

    assert_eq!(pool.in_flight(), 0);
    let mut next = pool.acquire().expect("release restores admission");
    assert!(next.mark_dispatched());
    next.release();
}

#[test]
fn drop_releases_both_counts_exactly_once() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into()]);
    pool.update_limits(1, 1).expect("valid limits");

    let a = acquire(&pool);
    assert_eq!(pool.in_flight(), 1);
    assert_eq!(pool.slot_in_flight("http://a"), Some(1));
    drop(a);
    assert_eq!(pool.in_flight(), 0);
    assert_eq!(pool.slot_in_flight("http://a"), Some(0));

    let mut next = acquire(&pool);
    assert!(next.mark_dispatched());
    next.release();
}

#[test]
fn close_fences_unsent_lease_and_outstanding_release_remains_safe() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into()]);
    pool.update_limits(1, 1).expect("valid limits");

    let mut lease = acquire(&pool);
    pool.close();
    assert!(pool.is_closed());
    assert!(!lease.mark_dispatched());
    assert!(pool.acquire().is_none());

    lease.release();
    assert_eq!(pool.in_flight(), 0);
    assert_eq!(pool.slot_in_flight("http://a"), Some(0));
}

#[test]
fn repeated_membership_churn_retains_no_history() {
    let pool = ManagedReplicaPool::new();
    pool.update_limits(4, 1).expect("valid limits");

    for generation in 0..50 {
        let a = format!("http://a-{generation}");
        let b = format!("http://b-{generation}");
        pool.update_backends(vec![a.clone(), b.clone()]);
        pool.update_backends(vec![b]);
        pool.update_backends(Vec::new());
        pool.update_backends(vec![a]);
        assert_eq!(pool.retained_slot_count(), 1, "historical addresses freed");
    }
    assert_eq!(pool.backend_order(), vec!["http://a-49"]);
    assert_eq!(pool.retained_slot_count(), 1);
    assert_eq!(pool.slot_in_flight("http://a-49"), Some(0));
    assert_eq!(pool.slot_in_flight("http://b-49"), None);

    // An active removed slot is retained only while its lease exists.
    let mut lease = acquire(&pool);
    assert_eq!(lease.backend(), "http://a-49");
    pool.update_backends(Vec::new());
    assert_eq!(pool.retained_slot_count(), 1);
    assert_eq!(pool.slot_in_flight("http://a-49"), Some(1));
    assert_eq!(pool.in_flight(), 1);
    assert!(pool.acquire().is_none());

    lease.release();
    assert_eq!(pool.retained_slot_count(), 0);
    assert_eq!(pool.in_flight(), 0);
}

#[test]
fn immutable_backend_key_separates_replacement_leases_and_counts() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["engine-old".into()]);
    pool.update_limits(2, 1).unwrap();
    let mut retired = acquire(&pool);

    pool.update_backends(vec!["engine-new".into()]);
    assert!(!retired.mark_dispatched());
    let mut replacement = acquire(&pool);
    assert_eq!(replacement.backend(), "engine-new");
    assert!(replacement.mark_dispatched());
    assert!(pool.acquire().is_none());

    retired.release();
    assert_eq!(pool.slot_in_flight("engine-old"), None);
    assert_eq!(pool.slot_in_flight("engine-new"), Some(1));
    assert_eq!(pool.in_flight(), 1);
    assert!(pool.acquire().is_none());
    replacement.release();
    assert_eq!(pool.in_flight(), 0);
}

#[tokio::test(start_paused = true)]
async fn ordinary_drain_observes_release_before_short_deadline() {
    use std::time::Duration;
    use tokio::time::{Instant, sleep};

    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["departing".into(), "retained".into()]);
    let mut lease = acquire(&pool);
    assert_eq!(lease.backend(), "departing");
    assert!(lease.mark_dispatched());
    pool.begin_drain("departing");

    let deadline = Instant::now() + Duration::from_millis(40);
    let (first, second, ()) = tokio::join!(
        pool.wait_drained("departing", deadline),
        pool.wait_drained("departing", deadline),
        async {
            sleep(Duration::from_millis(20)).await;
            let mut retained = acquire(&pool);
            assert_eq!(retained.backend(), "retained");
            assert!(retained.mark_dispatched());
            drop(lease);
        }
    );
    assert!(
        first && second,
        "the departing lease ended before the deadline"
    );
    let mut retained = acquire(&pool);
    assert_eq!(retained.backend(), "retained");
    assert!(retained.mark_dispatched());
}

#[tokio::test(start_paused = true)]
async fn ordinary_drain_uses_one_deadline_for_multiple_leases() {
    use std::time::Duration;
    use tokio::time::{Instant, sleep};

    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["engine-first".into(), "engine-second".into()]);
    let mut first = acquire(&pool);
    let mut second = acquire(&pool);
    assert!(first.mark_dispatched());
    assert!(second.mark_dispatched());
    pool.begin_drain("engine-first");
    pool.begin_drain("engine-second");

    let deadline = Instant::now() + Duration::from_millis(75);
    let (drained, ()) = tokio::join!(pool.wait_drained("engine-first", deadline), async {
        sleep(Duration::from_millis(10)).await;
        drop(first);
    });
    assert!(drained);
    assert!(!pool.wait_drained("engine-second", deadline).await);
    assert!(Instant::now() >= deadline);
    assert_eq!(pool.slot_in_flight("engine-second"), Some(1));
    assert!(pool.acquire().is_none());
    drop(second);
    assert!(
        pool.wait_drained("engine-second", Instant::now() + Duration::from_millis(10))
            .await
    );
}

#[tokio::test(start_paused = true)]
async fn republishing_after_drain_timeout_reopens_ordinary_admission() {
    use std::time::Duration;
    use tokio::time::Instant;

    let pool = ManagedReplicaPool::new();
    let backend = "engine-a";
    pool.update_backends(vec![backend.into()]);
    pool.update_limits(1, 1).unwrap();
    let mut active = acquire(&pool);
    assert!(active.mark_dispatched());
    pool.begin_drain(backend);
    let deadline = Instant::now() + Duration::from_millis(1);
    assert!(!pool.wait_drained(backend, deadline).await);

    pool.update_backends(vec![backend.into()]);
    assert!(
        pool.acquire().is_none(),
        "the original lease keeps its slot"
    );
    drop(active);
    let mut next = acquire(&pool);
    assert_eq!(next.backend(), backend);
    assert!(next.mark_dispatched());
}

#[test]
fn readiness_change_between_acquire_and_send_fences_dispatch() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into()]);
    pool.update_limits(1, 1).expect("valid limits");

    let mut lease = acquire(&pool);
    pool.update_ready_backends(Vec::new());
    assert!(!lease.mark_dispatched());
    assert_eq!(
        pool.backend_order(),
        vec!["http://a"],
        "readiness-only update keeps membership"
    );
    pool.update_ready_backends(vec!["http://a".into()]);
    assert!(lease.mark_dispatched());
    lease.release();

    let mut draining = acquire(&pool);
    pool.begin_drain("http://a");
    assert!(!draining.mark_dispatched());
    draining.release();
}

#[test]
fn invalid_limits_do_not_mutate_state() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into()]);
    pool.update_limits(2, 1).expect("valid limits");
    assert_eq!(pool.limits(), (2, 1));

    let mut lease = acquire(&pool);
    assert!(pool.update_limits(0, 1).is_err());
    assert!(pool.update_limits(1, 0).is_err());
    assert_eq!(pool.limits(), (2, 1), "failed validation must not mutate");
    assert_eq!(pool.in_flight(), 1);

    lease.release();
    let mut next = pool.acquire().expect("unchanged limits still admit");
    assert!(next.mark_dispatched());
    next.release();
}

#[test]
fn caller_membership_order_is_preserved() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://b".into(), "http://a".into()]);
    pool.update_limits(2, 2).expect("valid limits");
    assert_eq!(pool.backend_order(), vec!["http://b", "http://a"]);

    let mut first = acquire(&pool);
    let mut second = acquire(&pool);
    assert_eq!(first.backend(), "http://b");
    assert_eq!(second.backend(), "http://a");
    first.release();
    second.release();
}

#[test]
fn readiness_clear_does_not_remove_current_membership_on_release() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into()]);
    pool.update_limits(1, 1).expect("valid limits");

    let mut lease = acquire(&pool);
    pool.update_ready_backends(Vec::new());
    lease.release();

    assert_eq!(
        pool.retained_slot_count(),
        1,
        "a current member slot must remain after readiness changes"
    );
    assert_eq!(pool.slot_in_flight("http://a"), Some(0));
    pool.update_ready_backends(vec!["http://a".into()]);
    let mut next = pool.acquire().expect("readiness restore admits the member");
    assert!(next.mark_dispatched());
    next.release();
}

#[test]
fn dropping_the_last_pool_owner_closes_outstanding_leases() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into()]);
    pool.update_limits(1, 1).expect("valid limits");

    let mut lease = acquire(&pool);
    drop(pool);
    assert!(
        !lease.mark_dispatched(),
        "pool owner Drop closes the admission authority"
    );
    lease.release();
}

#[test]
fn duplicate_membership_is_preserved_for_round_robin() {
    let pool = ManagedReplicaPool::new();
    pool.update_backends(vec!["http://a".into(), "http://a".into()]);
    pool.update_limits(2, 4).expect("valid limits");
    assert_eq!(pool.backend_order(), vec!["http://a", "http://a"]);
    assert_eq!(pool.retained_slot_count(), 1);

    let mut first = acquire(&pool);
    let mut second = acquire(&pool);
    assert_eq!(first.backend(), "http://a");
    assert_eq!(second.backend(), "http://a");
    assert_eq!(pool.slot_in_flight("http://a"), Some(2));
    first.release();
    second.release();
    assert_eq!(pool.slot_in_flight("http://a"), Some(0));
}
