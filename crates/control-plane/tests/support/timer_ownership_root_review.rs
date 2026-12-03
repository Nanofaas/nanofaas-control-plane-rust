//! Removed metric owners do not need to follow old physical transports.
use super::*;

#[test]
fn timer_owner_is_released_at_retirement_while_physical_capacity_still_drains() {
    for replacement in [false, true] {
        let registry = CapacityRegistry::with_profile(MetricsProfile::Advanced);
        let generation = registry.register("fn", 1).unwrap();
        let lease = registry.try_acquire(&generation, || {}).unwrap();
        let owner = {
            let entries = registry.inner.entries();
            Arc::downgrade(
                entries["fn"]
                    .current
                    .as_ref()
                    .unwrap()
                    .timers
                    .as_ref()
                    .unwrap(),
            )
        };
        assert!(owner.upgrade().is_some());
        registry.remove("fn");
        if replacement {
            let next = FunctionGeneration::new("fn", generation.id + 1).unwrap();
            registry.install_generation("fn", next, 1, 16);
        }
        assert!(
            owner.upgrade().is_none(),
            "retired histograms must not wait for an old physical transport"
        );
        assert_eq!(registry.retired_generation_count(), 1);
        drop(lease);
        assert_eq!(registry.retired_generation_count(), 0);
    }
}
