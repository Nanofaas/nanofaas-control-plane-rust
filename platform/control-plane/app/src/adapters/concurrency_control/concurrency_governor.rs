//! Bind the module's serial governor to the process-owned generation fences.
use crate::capacity::{CapacityRegistry, DurationTotals};
pub(crate) use crate::concurrency_control::governor::ConcurrencyGovernor;
#[cfg(test)]
pub(crate) use crate::concurrency_control::governor::govern_once;
use crate::concurrency_control::{
    api::{ControlSnapshot, Demand},
    governor::{Capacity, Catalog, Reservations},
};
use crate::prometheus::{Collecting, Exposition, MetricSource, collected};
use crate::queue::QueueRuntime;
use crate::registry::Registry;
use nanofaas_core_api::metrics::{Family, Level, TimerReading};
use nanofaas_protocol::ConcurrencyControlMode;
use std::sync::{Arc, Mutex};

pub(crate) struct HostCatalog(pub Arc<Mutex<Registry>>);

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

fn reading(s: &ControlSnapshot, totals: DurationTotals, now: i64) -> TimerReading {
    TimerReading {
        generation: s.generation,
        count: totals.count,
        total_ms: totals.total_millis,
        at_ms: now,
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
            reading(s, m.service, now),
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
            reading(s, m.service, now),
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
            reading(s, m.end_to_end, now),
            reading(s, m.service, now),
            depth,
        )
    }
    fn grant(&self, name: &str, generation: u64, grant: i32) -> Option<bool> {
        self.controller_budgeted_grant(name, generation, grant)
    }
    fn notify_capacity_available(&self, name: &str) {
        CapacityRegistry::notify_capacity_available(self, name)
    }
}

/// The governor's decisions. A function has none before its first one.
pub(crate) struct ControllerMetrics(pub(crate) Arc<CapacityRegistry>);

impl MetricSource for ControllerMetrics {
    fn families(&self) -> &'static [Family] {
        const {
            &[
                Family::gauge(
                    "function_target_inflight_per_pod",
                    "Per-replica target chosen by the concurrency controller.",
                )
                .level(Level::Advanced),
                Family::gauge(
                    "function_concurrency_controller_mode",
                    "Concurrency controller mode; one-hot across all five modes.",
                )
                .level(Level::Advanced),
            ]
        }
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        for (function, decision) in &self.0.controller_decision_snapshot() {
            let labels = [("function", function.as_str())];
            out.sample(
                "function_target_inflight_per_pod",
                &labels,
                decision.gauge_value(),
            );
            for (mode, label) in [
                (ConcurrencyControlMode::Fixed, "FIXED"),
                (ConcurrencyControlMode::StaticPerPod, "STATIC_PER_POD"),
                (ConcurrencyControlMode::AdaptivePerPod, "ADAPTIVE_PER_POD"),
                (ConcurrencyControlMode::Budgeted, "BUDGETED"),
                (ConcurrencyControlMode::Sojourn, "SOJOURN"),
            ] {
                let labels = [("function", function.as_str()), ("mode", label)];
                let active = u8::from(mode == decision.mode);
                out.sample("function_concurrency_controller_mode", &labels, active);
            }
        }
        collected()
    }
}
