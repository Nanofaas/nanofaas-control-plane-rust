//! Sampler owned by one function in the internal scaler. The capacity and
//! queue owners supply detached counts; the sampler retains one dispatch
//! counter and does not own timers, invocation state or a background task.

use super::api::Workload;
use super::scaling_decision::ScalingMetrics;
use nanofaas_core_api::metrics::TimerReading;

#[derive(Default)]
pub struct ScalingObservation {
    previous: Option<TimerReading>,
}

impl ScalingObservation {
    pub fn read(
        &mut self,
        metric: Option<&Workload>,
        queue_depth: usize,
        epoch_ms: i64,
    ) -> Option<ScalingMetrics> {
        let dispatched = metric.map(|metric| TimerReading {
            generation: metric.generation,
            count: metric.dispatched,
            total_ms: 0.0,
            at_ms: epoch_ms,
        });
        let previous = std::mem::replace(&mut self.previous, dispatched);
        Some(ScalingMetrics {
            queue_depth: queue_depth as f64,
            in_flight: f64::from(metric?.in_flight),
            rps: dispatched?.per_second_since(previous.as_ref()),
        })
    }
}
