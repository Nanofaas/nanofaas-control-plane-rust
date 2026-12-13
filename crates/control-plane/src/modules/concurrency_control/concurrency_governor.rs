//! Bind the module's serial governor to the process-owned generation fences.
use crate::capacity::CapacityRegistry;
pub(crate) use crate::concurrency_control::governor::ConcurrencyGovernor;
#[cfg(test)]
pub(crate) use crate::concurrency_control::governor::govern_once;
use crate::concurrency_control::{
    api::{ControlSnapshot, Demand},
    governor::{Capacity, Catalog, Reservations},
};
use crate::queue::QueueRuntime;
use crate::registry::Registry;
use std::sync::Mutex;

pub(crate) struct HostCatalog(pub std::sync::Arc<Mutex<Registry>>);

impl Catalog for HostCatalog {
    fn snapshots(&self) -> Vec<ControlSnapshot> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .control_snapshot()
    }
    fn now_millis(&self) -> i64 {
        crate::timer::wall_clock_millis()
    }
}
impl Reservations for QueueRuntime {
    fn counts(&self) -> std::collections::HashMap<String, usize> {
        self.reserved_counts()
    }
}

impl Capacity for CapacityRegistry {
    fn fixed(&self, s: &ControlSnapshot) -> Option<bool> {
        self.controller_fixed(&s.name, s.generation, s.concurrency)
    }
    fn per_pod(&self, s: &ControlSnapshot, ready: i32) -> Option<bool> {
        self.controller_static(
            &s.name,
            s.generation,
            s.concurrency,
            s.control.as_ref(),
            ready,
        )
    }
    fn adaptive(&self, s: &ControlSnapshot, ready: i32, target: i32, now: i64) -> Option<bool> {
        let m = self.metric_snapshot(&s.name, s.generation)?;
        self.controller_adaptive(
            &s.name,
            s.generation,
            s.concurrency,
            s.control.as_ref(),
            target,
            ready,
            m.service.count as i64,
            m.service.total_millis,
            now,
        )
    }
    fn demand(&self, s: &ControlSnapshot, now: i64) -> Option<Demand> {
        let m = self.metric_snapshot(&s.name, s.generation)?;
        self.controller_budgeted_demand(
            &s.name,
            s.generation,
            s.concurrency,
            s.control.as_ref(),
            m.in_flight,
            m.service.count as i64,
            m.service.total_millis,
            now,
        )
    }
    fn sojourn(&self, s: &ControlSnapshot, depth: i32, now: i64) -> Option<bool> {
        let m = self.metric_snapshot(&s.name, s.generation)?;
        self.controller_sojourn(
            &s.name,
            s.generation,
            s.concurrency,
            s.control.as_ref(),
            s.queue_size,
            m.in_flight,
            m.end_to_end.count as i64,
            m.end_to_end.total_millis,
            m.service.count as i64,
            m.service.total_millis,
            depth,
            now,
        )
    }
    fn grant(&self, name: &str, generation: u64, grant: i32) -> Option<bool> {
        self.controller_budgeted_grant(name, generation, grant)
    }
    fn notify_capacity_available(&self, name: &str) {
        CapacityRegistry::notify_capacity_available(self, name)
    }
}
