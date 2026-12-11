//! Sampler owned by one function in the internal scaler. The capacity and
//! queue owners supply detached counts; the sampler retains one dispatch
//! counter and does not own timers, invocation state or a background task.

use crate::capacity::FunctionMetricSnapshot;
use crate::scaling_decision::ScalingMetrics;

#[derive(Default)]
pub(crate) struct ScalingObservation {
    previous: Option<DispatchSample>,
}

struct DispatchSample {
    generation: u64,
    count: u64,
    epoch_ms: i64,
}

impl ScalingObservation {
    pub(crate) fn read(
        &mut self,
        metric: Option<&FunctionMetricSnapshot>,
        queue_depth: usize,
        wants_rps: bool,
        epoch_ms: i64,
    ) -> Option<ScalingMetrics> {
        let Some(metric) = metric else {
            self.previous = None;
            return None;
        };
        let rps = if wants_rps {
            self.rate(metric, epoch_ms)
        } else {
            0.0
        };
        Some(ScalingMetrics {
            queue_depth: queue_depth as f64,
            in_flight: f64::from(metric.in_flight),
            rps,
        })
    }

    fn rate(&mut self, metric: &FunctionMetricSnapshot, epoch_ms: i64) -> f64 {
        let previous = self.previous.replace(DispatchSample {
            generation: metric.generation.id,
            count: metric.dispatched,
            epoch_ms,
        });
        let Some(previous) = previous.filter(|sample| sample.generation == metric.generation.id)
        else {
            return 0.0;
        };
        let elapsed_ms = epoch_ms.saturating_sub(previous.epoch_ms);
        let dispatched = metric.dispatched.saturating_sub(previous.count);
        if elapsed_ms <= 0 {
            return 0.0;
        }
        dispatched as f64 / (elapsed_ms as f64 / 1000.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capacity::{ApplicationMetric, CapacityRegistry};

    #[test]
    fn scaling_observations_follow_the_active_generation_and_dispatch_counter() {
        let capacity = CapacityRegistry::new();
        let first = capacity.register("echo", 2).unwrap();
        let mut sampler = ScalingObservation::default();
        let read = |sampler: &mut ScalingObservation, id, queued, now| {
            let metric = capacity.metric_snapshot("echo", id);
            sampler.read(metric.as_ref(), queued, true, now)
        };

        assert_eq!(read(&mut sampler, first.id, 0, 1000).unwrap().rps, 0.0);
        let lease = capacity.try_acquire_direct("echo", 2).unwrap();
        for _ in 0..3 {
            capacity.record_application_metric("echo", ApplicationMetric::Dispatch);
        }
        let busy = read(&mut sampler, first.id, 2, 1500).unwrap();
        assert_eq!(
            (busy.queue_depth, busy.in_flight, busy.rps),
            (2.0, 1.0, 6.0)
        );
        drop(lease);
        capacity.retire_generation(&first);
        let next = capacity.register("echo", 2).unwrap();
        for _ in 0..5 {
            capacity.record_application_metric("echo", ApplicationMetric::Dispatch);
        }
        // No intervening poll sees the removal. The new counter exceeds the
        // old one, so only the generation fence can prevent a false rate.
        assert_eq!(read(&mut sampler, next.id, 0, 1700).unwrap().rps, 0.0);
        capacity.record_application_metric("echo", ApplicationMetric::Dispatch);
        assert_eq!(read(&mut sampler, next.id, 0, 1950).unwrap().rps, 4.0);
        assert!(read(&mut sampler, first.id, 0, 2000).is_none());
    }
}
