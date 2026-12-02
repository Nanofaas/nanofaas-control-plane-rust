//! Independent regressions for the retained-entry sequence reported in Java #288.
use super::*;

#[test]
fn last_old_generation_release_prunes_the_fully_retired_entry_in_either_order() {
    for newest_first in [false, true] {
        let registry = CapacityRegistry::new();
        let old = registry.register("fn", 1).unwrap();
        let mut old_lease = registry.try_acquire_direct("fn", 1).unwrap();
        registry.remove("fn");
        let new = registry.register("fn", 1).unwrap();
        let mut new_lease = registry.try_acquire_direct("fn", 1).unwrap();
        registry.remove("fn");
        assert_ne!(old, new);
        assert!(registry.state("fn").is_none());
        if newest_first {
            new_lease.release();
            old_lease.release();
        } else {
            old_lease.release();
            new_lease.release();
        }
        assert_eq!(registry.entry_count(), 0, "newest_first={newest_first}");
        assert_eq!(registry.retired_generation_count(), 0);
        assert!(registry.generation_state(&old).is_none());
        assert!(registry.generation_state(&new).is_none());
    }
}

#[test]
fn old_drain_preserves_an_active_idle_replacement_and_its_governor_limit() {
    let registry = CapacityRegistry::new();
    registry.register("fn", 1).unwrap();
    let old_lease = registry.try_acquire_direct("fn", 1).unwrap();
    registry.remove("fn");
    let replacement = registry.register("fn", 4).unwrap();
    registry.set_effective_concurrency("fn", 2);
    drop(old_lease);
    assert_eq!(registry.entry_count(), 1);
    assert_eq!(registry.retired_generation_count(), 0);
    assert_eq!(registry.active_generation("fn"), Some(replacement));
    assert_eq!(registry.configured_concurrency("fn"), 4);
    assert_eq!(registry.effective_concurrency("fn"), 2);
    let first = registry.try_acquire_direct("fn", 99).unwrap();
    let second = registry.try_acquire_direct("fn", 99).unwrap();
    assert!(registry.try_acquire_direct("fn", 99).is_none());
    drop((first, second));
    registry.remove("fn");
    assert_eq!(registry.entry_count(), 0);
}

#[test]
fn delayed_standalone_initialization_does_not_override_lifecycle_configuration() {
    let registry = CapacityRegistry::new();
    let generation = registry.register("fn", 1).unwrap();
    // Controlled interleaving: the standalone path observed absence, but lifecycle
    // registration won before its register_inner(..., false) call acquired the lock.
    let observed = registry.register_inner("fn", 99, false).unwrap();
    assert_eq!(observed, generation);
    assert_eq!(registry.configured_concurrency("fn"), 1);
    assert_eq!(registry.effective_concurrency("fn"), 1);
}
