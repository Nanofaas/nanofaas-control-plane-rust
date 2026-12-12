//! Sampler owned by one function in the internal scaler. The capacity and
//! queue owners supply detached counts; the sampler retains one dispatch
//! counter and does not own timers, invocation state or a background task.

use super::api::Workload;
use super::scaling_decision::ScalingMetrics;

#[derive(Default)]
pub struct ScalingObservation {
    previous: Option<DispatchSample>,
}

struct DispatchSample {
    generation: u64,
    count: u64,
    epoch_ms: i64,
}

impl ScalingObservation {
    pub fn read(
        &mut self,
        metric: Option<&Workload>,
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

    fn rate(&mut self, metric: &Workload, epoch_ms: i64) -> f64 {
        let previous = self.previous.replace(DispatchSample {
            generation: metric.generation,
            count: metric.dispatched,
            epoch_ms,
        });
        let Some(previous) = previous.filter(|sample| sample.generation == metric.generation)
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
