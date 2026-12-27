//! Metrics of the scheduler engine and of the queues it serves.

use crate::core_api::WorkloadMetricsSource;
use crate::prometheus::{Collecting, Exposition, MetricSource, collected};
use crate::queue::QueueRuntime;
use nanofaas_core_api::metrics::{Family, Level};
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) struct QueueMetrics<W> {
    pub(crate) queue: Arc<QueueRuntime>,
    pub(crate) workload: Arc<W>,
}

const SCHEDULER: &[Family] = &[
    Family::gauge(
        "scheduler_pending",
        "Engine tickets currently eligible or delayed and undispatched.",
    )
    .level(Level::Advanced),
    Family::gauge(
        "scheduler_claimed",
        "Engine tickets provisionally claimed before a capacity lease.",
    )
    .level(Level::Advanced),
    Family::gauge(
        "scheduler_submitting",
        "Engine tickets committed to a submit in progress.",
    )
    .level(Level::Advanced),
    Family::gauge(
        "scheduler_delayed",
        "Engine tickets waiting for their retry not-before instant.",
    )
    .level(Level::Advanced),
    Family::gauge(
        "scheduler_active",
        "Registered scheduling strategy; one for the active strategy.",
    ),
    Family::counter("scheduler_switch_total", "Scheduler switch outcomes."),
    Family::summary(
        "scheduler_switch_duration_seconds",
        "Scheduler switch duration in seconds.",
    )
    .meter("scheduler_switch_duration")
    .histogram_from(Level::Advanced),
    Family::gauge(
        "function_queue_depth",
        "Engine reservations for this function (pending, claimed and submitting).",
    ),
    Family::gauge(
        "function_inFlight",
        "Current in-flight slots of the active generation.",
    ),
    Family::gauge(
        "function_effective_concurrency",
        "Current effective concurrency of the active generation.",
    )
    .level(Level::Advanced),
    Family::gauge(
        "function_dispatchable_backlog",
        "Reservations when the active generation can dispatch, otherwise zero.",
    ),
];

impl<W: WorkloadMetricsSource + Send + Sync> MetricSource for QueueMetrics<W> {
    fn families(&self) -> &'static [Family] {
        SCHEDULER
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        let engine = self.queue.snapshot();
        out.sample("scheduler_pending", &[], engine.pending);
        out.sample("scheduler_claimed", &[], engine.claimed);
        out.sample("scheduler_submitting", &[], engine.submitting);
        out.sample("scheduler_delayed", &[], engine.delayed);
        let active = self.queue.active_strategy_id();
        for strategy in self.queue.registered_strategy_ids() {
            let labels = [("strategy", strategy.id())];
            out.sample(
                "scheduler_active",
                &labels,
                usize::from(strategy.id() == active),
            );
        }
        switches(out, self.queue.switch_counts());
        let switch = self.queue.switch_timer_snapshot();
        out.timer("scheduler_switch_duration_seconds", &[], &switch);

        let workload = self.workload.queue_metric_snapshot();
        let reserved = self.queue.reserved_counts();
        // A deleted function keeps its gauges only while the engine still owns one
        // of its reservations. A call in progress alone does not preserve them.
        let functions: BTreeSet<&String> = workload
            .iter()
            .filter(|(_, snapshot)| snapshot.lifecycle_owned)
            .map(|(function, _)| function)
            .chain(reserved.keys())
            .collect();
        for function in functions {
            let labels = [("function", function.as_str())];
            let depth = reserved.get(function).copied().unwrap_or(0);
            let snapshot = workload.get(function);
            let in_flight = snapshot.map_or(0, |snapshot| snapshot.in_flight);
            let effective = snapshot.map_or(0, |snapshot| snapshot.effective.max(0));
            let dispatchable = snapshot.is_some_and(|snapshot| snapshot.can_dispatch);
            let backlog = if dispatchable { depth } else { 0 };
            out.sample("function_queue_depth", &labels, depth);
            out.sample("function_inFlight", &labels, in_flight);
            out.sample("function_effective_concurrency", &labels, effective);
            out.sample("function_dispatchable_backlog", &labels, backlog);
        }
        collected()
    }
}

/// Java creates an outcome's counter on its first switch, so a zero is absent.
fn switches(out: &mut Exposition, counts: [u64; 3]) {
    for (outcome, count) in ["committed", "noop", "refused"].into_iter().zip(counts) {
        if count > 0 {
            out.sample("scheduler_switch_total", &[("outcome", outcome)], count);
        }
    }
}

/// The total has an empty function label. A removed function disappears at once.
#[cfg(feature = "sync-queue")]
pub(crate) struct SyncQueueMetrics {
    pub(crate) queue: Arc<QueueRuntime>,
    pub(crate) max_depth: i32,
}

#[cfg(feature = "sync-queue")]
const SYNC_QUEUE: &[Family] = &[
    Family::gauge(
        "sync_queue_depth",
        "Engine reservations for the sync queue; zero outside SYNC_QUEUE.",
    )
    .per_function(Level::Advanced),
    Family::gauge("sync_queue_capacity", "Configured sync queue max-depth.")
        .per_function(Level::Advanced),
    Family::counter(
        "sync_queue_admitted_total",
        "Sync gateway admissions, including retry publications.",
    )
    .level(Level::Advanced),
    Family::counter("sync_queue_rejected_total", "Sync gateway refusals.").level(Level::Advanced),
    Family::counter(
        "sync_queue_rejected_by_reason_total",
        "Sync gateway refusals by source reason.",
    )
    .level(Level::Advanced),
];

#[cfg(feature = "sync-queue")]
impl MetricSource for SyncQueueMetrics {
    fn families(&self) -> &'static [Family] {
        SYNC_QUEUE
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        use crate::sync_queue_api::SyncQueueRejectReason;

        out.sample(
            "sync_queue_depth",
            &[("function", "")],
            self.queue.sync_depth(),
        );
        out.sample("sync_queue_capacity", &[("function", "")], self.max_depth);
        if !out.shows_functions(
            &SYNC_QUEUE
                .iter()
                .map(|family| family.name)
                .collect::<Vec<_>>(),
        ) {
            return collected();
        }
        let depths = self.queue.sync_depths();
        for (function, snapshot) in &self.queue.sync_functions() {
            let labels = [("function", function.as_str())];
            let counters = &snapshot.counters;
            let depth = depths.get(function).copied().unwrap_or(0);
            out.sample("sync_queue_depth", &labels, depth);
            out.sample("sync_queue_capacity", &labels, snapshot.capacity);
            out.sample("sync_queue_admitted_total", &labels, counters.admitted);
            out.sample("sync_queue_rejected_total", &labels, counters.rejected);
            for reason in [
                SyncQueueRejectReason::Depth,
                SyncQueueRejectReason::EstWait,
                SyncQueueRejectReason::Timeout,
            ] {
                let labels = [("function", function.as_str()), ("reason", reason.label())];
                let rejected = counters.rejected_by_reason[reason.index()];
                out.sample("sync_queue_rejected_by_reason_total", &labels, rejected);
            }
        }
        collected()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prometheus::written;

    #[test]
    fn switch_outcome_series_are_lazy_and_labeled() {
        let output = written(SCHEDULER, Level::Basic, |out| switches(out, [0, 0, 0]));
        assert!(output.is_empty(), "no series before the first switch");

        let output = written(SCHEDULER, Level::Basic, |out| switches(out, [2, 1, 0]));
        assert!(output.contains("# TYPE scheduler_switch_total counter"));
        assert!(output.contains("scheduler_switch_total{outcome=\"committed\"} 2"));
        assert!(output.contains("scheduler_switch_total{outcome=\"noop\"} 1"));
        assert!(
            !output.contains("scheduler_switch_total{outcome=\"refused\"}"),
            "a zero outcome cell stays lazy"
        );
    }
}
