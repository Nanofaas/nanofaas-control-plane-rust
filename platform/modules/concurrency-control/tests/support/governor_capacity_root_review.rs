//! Independent lifecycle checks for the governor's capacity authority.
use super::*;

#[test]
fn stale_controller_grants_cannot_repopulate_a_retired_or_replaced_generation() {
    let registry = CapacityRegistry::with_profile(MetricsProfile::Advanced);
    let old = registry.register("fn", 4).unwrap();
    let held = registry.try_acquire(&old, || {}).unwrap();
    assert!(
        registry
            .controller_budgeted_grant("fn", old.id, 3)
            .is_some()
    );
    registry.remove("fn");
    assert!(
        registry
            .controller_budgeted_grant("fn", old.id, 4)
            .is_none()
    );
    assert!(registry.controller_decision_snapshot().is_empty());
    {
        let entries = registry.inner.entries();
        let retired = entries["fn"].find(&old).unwrap();
        assert!(retired.controller.is_none());
        assert!(retired.decision.is_none());
    }
    let new = registry.register("fn", 2).unwrap();
    assert_ne!(new.id, old.id);
    assert!(
        registry
            .controller_budgeted_grant("fn", old.id, 4)
            .is_none()
    );
    assert_eq!(registry.effective_concurrency("fn"), 2);
    assert!(registry.controller_decision_snapshot().is_empty());
    assert!(registry.controller_fixed("fn", new.id, 2).is_some());
    assert_eq!(
        registry.controller_decision_snapshot()["fn"].mode,
        ConcurrencyControlMode::Fixed
    );
    assert_eq!(registry.retired_generation_count(), 1);
    drop(held);
    assert_eq!(registry.retired_generation_count(), 0);
}

#[test]
fn a_budget_grant_calculated_before_patch_cannot_exceed_current_capacity_ceiling() {
    let registry = CapacityRegistry::with_profile(MetricsProfile::Advanced);
    let generation = registry.register("fn", 8).unwrap();
    let same = registry.register("fn", 2).unwrap();
    assert_eq!(same, generation);
    assert!(
        registry
            .controller_budgeted_grant("fn", generation.id, 8)
            .is_some()
    );
    assert_eq!(registry.effective_concurrency("fn"), 2);
    let first = registry.try_acquire(&generation, || {}).unwrap();
    let second = registry.try_acquire(&generation, || {}).unwrap();
    assert!(registry.try_acquire(&generation, || {}).is_none());
    drop((first, second));
}
