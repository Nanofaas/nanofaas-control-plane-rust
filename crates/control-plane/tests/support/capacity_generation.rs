//! Behavioral tests for the private, test-only capacity/generation foundation.
//!
//! Included from `lib.rs` under `#[cfg(test)]`; this is not production code. The
//! tests exercise observable snapshots and owned release outcomes rather than
//! mirroring implementation details. Concurrency is proved with barriers and held
//! overlapping leases, never with sleeps.

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use crate::capacity::{
    CapacityError, CapacityRegistry, CapacitySnapshot, DispatchLease, GenerationPhase,
};
use crate::execution_runtime_api::FunctionGeneration;

fn register(registry: &CapacityRegistry, name: &str, configured: i32) -> FunctionGeneration {
    registry.register(name, configured).expect("register")
}

fn acquire(registry: &CapacityRegistry, generation: &FunctionGeneration) -> DispatchLease {
    registry
        .try_acquire(generation, || {})
        .expect("generation lease")
}

fn snapshot(registry: &CapacityRegistry, generation: &FunctionGeneration) -> CapacitySnapshot {
    registry
        .generation_state(generation)
        .expect("generation snapshot")
}

fn count() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

fn counter_callback(counter: Arc<AtomicUsize>) -> impl FnOnce() + Send + 'static {
    move || {
        counter.fetch_add(1, Ordering::SeqCst);
    }
}

fn listener_counter(counter: Arc<AtomicUsize>) -> impl Fn(&str) + Send + Sync + 'static {
    move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn fresh_generation_is_active_and_empty() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 2);
    assert!(generation.id > 0);

    let active = snapshot(&registry, &generation);
    assert_eq!(active.phase, GenerationPhase::Active);
    assert_eq!(active.in_flight, 0);
    assert_eq!(active.configured, 2);
    assert_eq!(active.effective, 2);
    assert!(active.can_dispatch);
    assert_eq!(registry.state("echo"), Some(active.clone()));
    assert_eq!(registry.active_generation("echo"), Some(generation.clone()));
    assert_eq!(registry.in_flight("echo"), 0);
    assert_eq!(registry.entry_count(), 1);
    assert_eq!(registry.retired_generation_count(), 0);

    assert!(GenerationPhase::Active.admits_new_work());
    assert!(!GenerationPhase::Retiring.admits_new_work());
    assert!(GenerationPhase::Closed.is_closed());

    assert_eq!(registry.register(" ", 1), Err(CapacityError::BlankFunction));
}

#[test]
fn retiring_an_empty_generation_closes_at_once() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 1);

    registry.remove("echo");

    assert_eq!(registry.state("echo"), None);
    assert_eq!(registry.active_generation("echo"), None);
    assert_eq!(registry.generation_state(&generation), None);
    assert_eq!(registry.entry_count(), 0);
    assert_eq!(registry.retired_generation_count(), 0);
    assert!(registry.try_acquire(&generation, || {}).is_none());
}

#[test]
fn retiring_generation_drains_on_last_lease_release_exactly_once() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 2);
    let releases = count();
    let mut first = registry
        .try_acquire(&generation, counter_callback(Arc::clone(&releases)))
        .expect("first lease");
    let drop_releases = count();
    let second = registry
        .try_acquire(&generation, counter_callback(Arc::clone(&drop_releases)))
        .expect("second lease");
    assert_eq!(registry.in_flight("echo"), 2);

    registry.remove("echo");

    let retired = snapshot(&registry, &generation);
    assert_eq!(retired.phase, GenerationPhase::Retiring);
    assert_eq!(retired.in_flight, 2);
    // The active-generation gauge reports only the active generation.
    assert_eq!(registry.in_flight("echo"), 0);
    assert_eq!(registry.retired_generation_count(), 1);
    assert_eq!(registry.state("echo"), None);

    first.release();
    assert_eq!(releases.load(Ordering::SeqCst), 1);
    assert_eq!(
        snapshot(&registry, &generation).phase,
        GenerationPhase::Retiring
    );
    assert_eq!(registry.retired_generation_count(), 1);

    drop(second);
    assert_eq!(drop_releases.load(Ordering::SeqCst), 1);
    assert_eq!(registry.generation_state(&generation), None);
    assert_eq!(registry.entry_count(), 0);
    assert_eq!(registry.retired_generation_count(), 0);

    first.release();
    drop(first);
    assert_eq!(releases.load(Ordering::SeqCst), 1);
}

#[test]
fn concurrent_retired_releases_drain_without_reopening_the_replacement() {
    const LEASES: usize = 16;
    let registry = CapacityRegistry::new();
    let old = register(&registry, "echo", LEASES as i32);
    let releases = count();
    let old_leases: Vec<_> = (0..LEASES)
        .map(|_| {
            registry
                .try_acquire(&old, counter_callback(Arc::clone(&releases)))
                .unwrap()
        })
        .collect();
    registry.remove("echo");
    assert_eq!(registry.retired_generation_count(), 1);
    assert_eq!(snapshot(&registry, &old).in_flight, LEASES);

    let replacement = register(&registry, "echo", 1);
    let mut current_lease = registry.try_acquire_direct("echo", 1).unwrap();
    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));

    let start = Barrier::new(LEASES);
    std::thread::scope(|scope| {
        for mut lease in old_leases {
            let start = &start;
            scope.spawn(move || {
                start.wait();
                lease.release();
                lease.release();
            });
        }
    });

    assert_eq!(releases.load(Ordering::SeqCst), LEASES);
    assert!(registry.generation_state(&old).is_none());
    assert_eq!(registry.retired_generation_count(), 0);
    assert_eq!(registry.active_generation("echo"), Some(replacement));
    assert_eq!(registry.in_flight("echo"), 1);
    assert_eq!(notifications.load(Ordering::SeqCst), 0);
    assert!(registry.try_acquire_direct("echo", 1).is_none());

    current_lease.release();
    assert_eq!(registry.in_flight("echo"), 0);
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
}

#[test]
fn only_the_active_generation_admits_and_old_release_does_not_touch_replacement() {
    let registry = CapacityRegistry::new();
    let old = register(&registry, "echo", 1);
    let mut old_lease = acquire(&registry, &old);
    registry.remove("echo");

    let new = register(&registry, "echo", 1);
    assert_ne!(old, new);
    assert!(new.id > old.id);
    assert!(registry.try_acquire(&old, || {}).is_none());

    let mut new_lease = acquire(&registry, &new);
    assert_eq!(registry.in_flight("echo"), 1);

    old_lease.release();
    assert_eq!(registry.in_flight("echo"), 1);
    assert_eq!(registry.active_generation("echo"), Some(new.clone()));
    assert_eq!(snapshot(&registry, &new).phase, GenerationPhase::Active);

    new_lease.release();
    assert_eq!(registry.in_flight("echo"), 0);
}

#[test]
fn active_re_registration_preserves_generation_and_updates_configured() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 1);
    let mut lease = acquire(&registry, &generation);

    let same = registry.register("echo", 3).expect("re-register");

    assert_eq!(same, generation);
    assert_eq!(registry.configured_concurrency("echo"), 3);
    assert_eq!(registry.effective_concurrency("echo"), 3);
    assert_eq!(registry.in_flight("echo"), 1);
    lease.release();
}

#[test]
fn effective_concurrency_clamps_and_lowering_never_evicts_held_leases() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 0);
    assert_eq!(registry.configured_concurrency("echo"), 1);
    assert_eq!(registry.effective_concurrency("echo"), 1);

    let mut first = acquire(&registry, &generation);
    registry.set_effective_concurrency("echo", 99);
    assert_eq!(registry.effective_concurrency("echo"), 1);
    registry.set_effective_concurrency("echo", -5);
    assert_eq!(registry.effective_concurrency("echo"), 0);
    assert!(!snapshot(&registry, &generation).can_dispatch);
    first.release();
    assert_eq!(registry.in_flight("echo"), 0);
    assert!(!snapshot(&registry, &generation).can_dispatch);

    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 4);
    let mut a = acquire(&registry, &generation);
    let mut b = acquire(&registry, &generation);
    assert_eq!(registry.in_flight("echo"), 2);

    registry.set_effective_concurrency("echo", 1);
    assert_eq!(registry.effective_concurrency("echo"), 1);
    assert_eq!(registry.in_flight("echo"), 2);
    assert!(registry.try_acquire(&generation, || {}).is_none());
    assert!(!snapshot(&registry, &generation).can_dispatch);

    a.release();
    assert_eq!(registry.in_flight("echo"), 1);
    assert!(!snapshot(&registry, &generation).can_dispatch);

    b.release();
    assert_eq!(registry.in_flight("echo"), 0);
    assert!(snapshot(&registry, &generation).can_dispatch);
}

#[test]
fn configured_raises_follow_effective_unless_throttled() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 4);
    registry.set_effective_concurrency("echo", 2);

    registry.register("echo", 8).expect("raise");
    assert_eq!(registry.configured_concurrency("echo"), 8);
    assert_eq!(registry.effective_concurrency("echo"), 2);

    registry.register("echo", 1).expect("lower");
    assert_eq!(registry.configured_concurrency("echo"), 1);
    assert_eq!(registry.effective_concurrency("echo"), 1);

    registry
        .register("echo", 3)
        .expect("raise from unthrottled");
    assert_eq!(registry.configured_concurrency("echo"), 3);
    assert_eq!(registry.effective_concurrency("echo"), 3);
    assert_eq!(registry.active_generation("echo"), Some(generation));
}

#[test]
fn concurrent_acquisition_never_exceeds_the_ceiling() {
    assert_concurrent_acquisition_ceiling(4, 4);
    assert_concurrent_acquisition_ceiling(8, 2);
}

fn assert_concurrent_acquisition_ceiling(configured: i32, effective: usize) {
    const THREADS: usize = 16;

    let registry = Arc::new(CapacityRegistry::new());
    let generation = register(&registry, "concurrent", configured);
    registry.set_effective_concurrency("concurrent", effective as i32);
    let barrier = Arc::new(Barrier::new(THREADS + 1));
    let leases: Arc<Mutex<Vec<DispatchLease>>> = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::new();

    for _ in 0..THREADS {
        let registry = Arc::clone(&registry);
        let generation = generation.clone();
        let barrier = Arc::clone(&barrier);
        let leases = Arc::clone(&leases);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            if let Some(lease) = registry.try_acquire(&generation, || {}) {
                leases.lock().expect("lease store").push(lease);
            }
            barrier.wait();
            barrier.wait();
        }));
    }

    barrier.wait();
    barrier.wait();

    {
        let held = leases.lock().expect("lease store");
        assert_eq!(held.len(), effective);
        assert_eq!(registry.in_flight("concurrent"), effective);
        assert_eq!(snapshot(&registry, &generation).in_flight, effective);
        assert!(!snapshot(&registry, &generation).can_dispatch);
    }

    leases.lock().expect("lease store").clear();
    assert_eq!(registry.in_flight("concurrent"), 0);
    barrier.wait();

    for handle in handles {
        handle.join().expect("worker");
    }
}

#[test]
fn lease_release_is_idempotent_and_drop_releases_exactly_once() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 1);
    let releases = count();
    let mut lease = registry
        .try_acquire(&generation, counter_callback(Arc::clone(&releases)))
        .expect("lease");

    assert_eq!(registry.in_flight("echo"), 1);
    assert!(!lease.is_released());

    lease.release();
    assert!(lease.is_released());
    assert_eq!(registry.in_flight("echo"), 0);

    lease.release();
    drop(lease);
    assert_eq!(releases.load(Ordering::SeqCst), 1);
    assert_eq!(registry.in_flight("echo"), 0);

    // Drop alone releases a lease that was never explicitly released.
    let drop_only_releases = count();
    {
        let _drop_only = registry
            .try_acquire(
                &generation,
                counter_callback(Arc::clone(&drop_only_releases)),
            )
            .expect("drop-only lease");
        assert_eq!(registry.in_flight("echo"), 1);
    }
    assert_eq!(drop_only_releases.load(Ordering::SeqCst), 1);
    assert_eq!(registry.in_flight("echo"), 0);
}

#[test]
fn effective_raise_opens_once_and_no_op_raise_does_not_spam() {
    let registry = CapacityRegistry::new();
    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));

    let generation = register(&registry, "echo", 3);
    assert_eq!(notifications.load(Ordering::SeqCst), 0);

    let mut first = acquire(&registry, &generation);
    let mut second = acquire(&registry, &generation);

    registry.set_effective_concurrency("echo", 2);
    assert_eq!(notifications.load(Ordering::SeqCst), 0);

    registry.set_effective_concurrency("echo", 3);
    assert_eq!(notifications.load(Ordering::SeqCst), 1);

    registry.set_effective_concurrency("echo", 3);
    assert_eq!(notifications.load(Ordering::SeqCst), 1);

    first.release();
    second.release();
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
}

#[test]
fn re_registration_raise_opens_once() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 1);
    let mut lease = acquire(&registry, &generation);
    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));

    registry.register("echo", 1).expect("no-op update");
    assert_eq!(notifications.load(Ordering::SeqCst), 0);

    registry.register("echo", 2).expect("raise");
    assert_eq!(notifications.load(Ordering::SeqCst), 1);

    registry.register("echo", 3).expect("already dispatchable");
    registry.register("echo", 1).expect("lowering");
    assert_eq!(notifications.load(Ordering::SeqCst), 1);

    lease.release();
}

#[test]
fn direct_lease_release_opens_once_and_retired_release_does_not_signal() {
    let registry = CapacityRegistry::new();
    register(&registry, "echo", 2);
    let mut first = registry
        .try_acquire_direct("echo", 2)
        .expect("first direct lease");
    let mut second = registry
        .try_acquire_direct("echo", 2)
        .expect("second direct lease");
    assert!(registry.try_acquire_direct("echo", 2).is_none());

    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));

    first.release();
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
    first.release();
    second.release();
    assert_eq!(notifications.load(Ordering::SeqCst), 1);

    let mut old = registry
        .try_acquire_direct("echo", 2)
        .expect("old direct lease");
    registry.remove("echo");
    let new = register(&registry, "echo", 1);
    let mut current = registry
        .try_acquire_direct("echo", 1)
        .expect("current direct lease");
    let before = notifications.load(Ordering::SeqCst);

    old.release();
    assert_eq!(notifications.load(Ordering::SeqCst), before);
    assert_eq!(registry.in_flight("echo"), 1);
    assert_eq!(registry.active_generation("echo"), Some(new));

    current.release();
    assert_eq!(notifications.load(Ordering::SeqCst), before + 1);
}

#[test]
fn retired_generation_release_reports_to_its_callback_but_never_signals_replacement() {
    let registry = CapacityRegistry::new();
    let old = register(&registry, "echo", 1);
    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));
    let callbacks = count();
    let mut old_lease = registry
        .try_acquire(&old, counter_callback(Arc::clone(&callbacks)))
        .expect("old lease");

    registry.remove("echo");
    let new = register(&registry, "echo", 1);
    let mut new_lease = registry.try_acquire(&new, || {}).expect("new lease");
    let before = notifications.load(Ordering::SeqCst);

    old_lease.release();
    assert_eq!(callbacks.load(Ordering::SeqCst), 1);
    assert_eq!(notifications.load(Ordering::SeqCst), before);
    assert_eq!(registry.in_flight("echo"), 1);
    assert_eq!(registry.active_generation("echo"), Some(new));

    new_lease.release();
    assert_eq!(notifications.load(Ordering::SeqCst), before);
    assert_eq!(registry.in_flight("echo"), 0);
}

#[test]
fn callbacks_reenter_the_registry_without_holding_capacity_locks() {
    let registry = Arc::new(CapacityRegistry::new());
    let generation = register(&registry, "echo", 2);
    let listener_reentries = count();
    let weak_registry = Arc::downgrade(&registry);
    registry.add_capacity_listener({
        let weak_registry = weak_registry;
        let listener_reentries = Arc::clone(&listener_reentries);
        move |name| {
            let registry = weak_registry.upgrade().expect("registry alive");
            let snapshot = registry.state(name).expect("active snapshot");
            assert_eq!(snapshot.phase, GenerationPhase::Active);
            listener_reentries.fetch_add(1, Ordering::SeqCst);
        }
    });

    let mut first = acquire(&registry, &generation);
    registry.set_effective_concurrency("echo", 1);
    registry.set_effective_concurrency("echo", 2);
    assert_eq!(listener_reentries.load(Ordering::SeqCst), 1);

    let callback_reentries = count();
    let mut second = registry
        .try_acquire(&generation, {
            let registry = Arc::clone(&registry);
            let callback_reentries = Arc::clone(&callback_reentries);
            move || {
                let snapshot = registry.state("echo").expect("active snapshot");
                assert!(snapshot.can_dispatch);
                callback_reentries.fetch_add(1, Ordering::SeqCst);
            }
        })
        .expect("second lease");

    assert_eq!(registry.in_flight("echo"), 2);
    second.release();
    assert_eq!(callback_reentries.load(Ordering::SeqCst), 1);
    assert_eq!(registry.in_flight("echo"), 1);
    first.release();
    let weak = Arc::downgrade(&registry);
    drop(registry);
    assert!(
        weak.upgrade().is_none(),
        "a listener must not keep its owner alive"
    );
}

#[test]
fn idle_pause_blocks_generation_and_direct_acquisition_until_resumed() {
    let registry = Arc::new(CapacityRegistry::new());
    let generation = register(&registry, "echo", 1);
    let other = register(&registry, "other", 1);
    let (entered_tx, entered) = mpsc::channel();
    let (finish, finish_rx) = mpsc::channel();
    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));

    let worker = {
        let registry = Arc::clone(&registry);
        let generation = generation.clone();
        std::thread::spawn(move || {
            registry.run_if_idle(&generation, || {
                entered_tx.send(()).unwrap();
                finish_rx.recv().is_ok()
            })
        })
    };

    entered.recv_timeout(Duration::from_secs(3)).unwrap();
    let (inspected_tx, inspected) = mpsc::channel();
    let inspector = {
        let registry = Arc::clone(&registry);
        let generation = generation.clone();
        std::thread::spawn(move || {
            assert_eq!(registry.active_generation("echo"), Some(generation.clone()));
            let paused = snapshot(&registry, &generation);
            assert!(paused.dispatch_paused);
            assert!(!paused.can_dispatch);
            assert!(registry.try_acquire(&generation, || {}).is_none());
            assert!(registry.try_acquire_direct("echo", 1).is_none());
            assert!(!registry.run_if_idle(&generation, || panic!("overlapping idle operation")));
            let mut other_lease = acquire(&registry, &other);
            other_lease.release();
            inspected_tx.send(()).unwrap();
        })
    };
    let progress = inspected.recv_timeout(Duration::from_secs(3));
    finish.send(()).unwrap();
    inspector.join().expect("capacity reader");
    assert!(worker.join().expect("idle worker"));
    progress.expect("reads and the other function must progress while the idle operation is held");
    let resumed_state = snapshot(&registry, &generation);
    assert!(!resumed_state.dispatch_paused);
    assert!(resumed_state.can_dispatch);
    assert_eq!(notifications.load(Ordering::SeqCst), 1);

    let mut resumed = acquire(&registry, &generation);
    assert!(registry.try_acquire(&generation, || {}).is_none());
    assert!(!registry.run_if_idle(&generation, || panic!(
        "idle operation with an active lease"
    )));
    resumed.release();
    assert!(registry.run_if_idle(&generation, || true));
}

#[test]
fn replica_pause_is_independent_of_temporary_idle_pause() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 1);
    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));

    assert!(registry.set_replica_dispatch_paused(&generation, true));
    assert!(snapshot(&registry, &generation).replica_paused);
    assert!(!snapshot(&registry, &generation).can_dispatch);
    assert!(registry.try_acquire(&generation, || {}).is_none());

    assert!(registry.run_if_idle(&generation, || true));
    let paused_after_idle = snapshot(&registry, &generation);
    assert!(paused_after_idle.replica_paused);
    assert!(!paused_after_idle.dispatch_paused);
    assert!(!paused_after_idle.can_dispatch);
    assert_eq!(notifications.load(Ordering::SeqCst), 0);

    assert!(registry.set_replica_dispatch_paused(&generation, false));
    assert!(!snapshot(&registry, &generation).replica_paused);
    assert!(snapshot(&registry, &generation).can_dispatch);
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_idle_operations_resume_dispatch() {
    let registry = CapacityRegistry::new();
    let generation = register(&registry, "echo", 1);

    assert!(!registry.run_if_idle(&generation, || false));
    assert!(snapshot(&registry, &generation).can_dispatch);

    let panicked = panic::catch_unwind(AssertUnwindSafe(|| {
        registry.run_if_idle(&generation, || panic!("provider failed"));
    }));
    assert!(panicked.is_err());
    assert!(snapshot(&registry, &generation).can_dispatch);

    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));
    assert!(!registry.run_if_idle(&generation, || {
        registry.set_effective_concurrency("echo", 0);
        false
    }));
    assert!(!snapshot(&registry, &generation).can_dispatch);
    assert_eq!(notifications.load(Ordering::SeqCst), 0);

    registry.set_effective_concurrency("echo", 1);
    assert!(snapshot(&registry, &generation).can_dispatch);
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
}

#[test]
fn idle_operation_resumes_its_captured_generation_without_touching_replacement() {
    let registry = CapacityRegistry::new();
    let old = register(&registry, "echo", 1);
    let notifications = count();
    registry.add_capacity_listener(listener_counter(Arc::clone(&notifications)));

    assert!(!registry.run_if_idle(&old, || {
        registry.remove("echo");
        let replacement = register(&registry, "echo", 1);
        assert_ne!(replacement, old);
        registry.set_effective_concurrency("echo", 0);
        false
    }));

    assert_eq!(notifications.load(Ordering::SeqCst), 0);
    let replacement = registry.active_generation("echo").expect("replacement");
    assert_ne!(replacement, old);
    assert!(!snapshot(&registry, &replacement).can_dispatch);
    assert_eq!(registry.generation_state(&old), None);
    assert!(!registry.run_if_idle(&old, || panic!("stale generation must not pause")));

    registry.set_effective_concurrency("echo", 1);
    assert!(snapshot(&registry, &replacement).can_dispatch);
    assert_eq!(notifications.load(Ordering::SeqCst), 1);
}

#[test]
fn multiple_retired_generations_drain_independently_and_clean_up() {
    let registry = CapacityRegistry::new();
    let first = register(&registry, "echo", 1);
    let mut first_lease = acquire(&registry, &first);
    registry.remove("echo");
    let second = register(&registry, "echo", 1);
    let mut second_lease = acquire(&registry, &second);
    registry.remove("echo");
    register(&registry, "echo", 1);

    assert_eq!(registry.retired_generation_count(), 2);
    assert_eq!(registry.entry_count(), 1);
    assert_eq!(registry.in_flight("echo"), 0);
    assert_eq!(snapshot(&registry, &first).phase, GenerationPhase::Retiring);
    assert_eq!(
        snapshot(&registry, &second).phase,
        GenerationPhase::Retiring
    );

    second_lease.release();
    assert_eq!(registry.retired_generation_count(), 1);
    assert_eq!(registry.generation_state(&second), None);
    assert_eq!(registry.entry_count(), 1);

    for _ in 0..100 {
        let retiring = registry.active_generation("echo").unwrap();
        registry.retire_generation(&retiring);
        assert!(registry.active_generation("echo").is_none());
        assert_eq!(registry.entry_count(), 1);
        assert!(!registry.application_metric_snapshot().contains_key("echo"));
        assert_eq!(snapshot(&registry, &first).in_flight, 1);
        register(&registry, "echo", 1);
        assert!(registry.generation_state(&retiring).is_none());
        assert_eq!(registry.retired_generation_count(), 1);
    }
    let current = registry.active_generation("echo").unwrap();
    first_lease.release();
    assert_eq!(registry.retired_generation_count(), 0);
    assert_eq!(registry.entry_count(), 1);
    assert_eq!(registry.active_generation("echo"), Some(current.clone()));

    registry.remove("echo");
    assert_eq!(registry.entry_count(), 0);
}

#[test]
fn removed_functions_do_not_retain_lifecycle_entries() {
    let registry = CapacityRegistry::new();
    for i in 0..256 {
        let name = format!("function-{i}");
        registry.register(&name, 1).expect("register");
        registry.remove(&name);
    }
    assert_eq!(registry.entry_count(), 0);
    assert_eq!(registry.retired_generation_count(), 0);
}

#[test]
fn generation_ids_are_positive_and_unique_across_independent_registries() {
    let mut ids = Vec::new();
    for _ in 0..8 {
        let registry = CapacityRegistry::new();
        for name in ["a", "b", "c"] {
            ids.push(register(&registry, name, 1).id);
        }
    }
    assert!(ids.iter().all(|id| *id >= 1));
    let mut unique = ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), ids.len());

    let one = CapacityRegistry::new();
    let other = CapacityRegistry::new();
    assert_ne!(register(&one, "fn", 1), register(&other, "fn", 1));
}

#[test]
fn a_lease_releases_only_its_own_registry_and_generation() {
    let one = CapacityRegistry::new();
    let other = CapacityRegistry::new();
    let one_generation = register(&one, "fn", 1);
    let other_generation = register(&other, "fn", 1);
    assert_ne!(one_generation, other_generation);

    let mut one_lease = acquire(&one, &one_generation);
    let mut other_lease = acquire(&other, &other_generation);

    one_lease.release();
    assert_eq!(one.in_flight("fn"), 0);
    assert_eq!(other.in_flight("fn"), 1);

    other_lease.release();
}

#[test]
fn direct_acquisition_auto_registers_and_lifecycle_registration_owns_configuration() {
    let registry = CapacityRegistry::new();

    let mut auto = registry
        .try_acquire_direct("auto", 2)
        .expect("auto-registered lease");
    assert_eq!(registry.configured_concurrency("auto"), 2);
    assert_eq!(registry.effective_concurrency("auto"), 2);
    assert_eq!(registry.in_flight("auto"), 1);
    auto.release();
    assert_eq!(registry.in_flight("auto"), 0);
    // D17 accepted edge cleanup: an auto-created entry without a lifecycle
    // owner is pruned when its last physical lease returns. Java would keep
    // the empty entry; the public name-based admission outcome is unchanged.
    assert_eq!(registry.entry_count(), 0);

    let generation = register(&registry, "owned", 3);
    let mut direct = registry
        .try_acquire_direct("owned", 1)
        .expect("direct lease");
    assert_eq!(direct.generation(), &generation);
    assert_eq!(registry.configured_concurrency("owned"), 3);
    assert_eq!(registry.effective_concurrency("owned"), 3);
    direct.release();

    let mut auto_update = registry
        .try_acquire_direct("auto", 4)
        .expect("auto-registered update");
    assert_eq!(registry.configured_concurrency("auto"), 4);
    auto_update.release();
}

#[test]
fn replica_pause_is_generation_scoped() {
    let registry = CapacityRegistry::new();
    let old = register(&registry, "echo", 1);
    registry.remove("echo");
    let new = register(&registry, "echo", 1);

    assert!(!registry.set_replica_dispatch_paused(&old, true));
    assert!(snapshot(&registry, &new).can_dispatch);

    assert!(registry.set_replica_dispatch_paused(&new, true));
    assert!(!snapshot(&registry, &new).can_dispatch);
    assert!(registry.set_replica_dispatch_paused(&new, false));
    assert!(snapshot(&registry, &new).can_dispatch);
}
