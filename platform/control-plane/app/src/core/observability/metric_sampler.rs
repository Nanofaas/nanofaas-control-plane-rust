//! Reads the metrics to keep every five seconds.

use crate::config::{LogLevel, LoggingConfig};
use crate::log_event::LogEvent;
use crate::metric_history::{Configuration, LATE, MetricHistory, TICK_SECONDS};
use crate::prometheus::{MetricSource, read};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinSet;
use tokio::time::Instant;

const LOGGER: &str = "it.unimib.datai.nanofaas.metrics.MetricHistory";

/// Runs until the returned set is dropped. Nothing runs when there is nothing to keep.
/// `functions` gives the registered ones.
pub(crate) fn start(
    history: Arc<MetricHistory>,
    sources: Arc<[Arc<dyn MetricSource>]>,
    functions: impl Fn() -> HashMap<String, Configuration> + Send + 'static,
    logging: LoggingConfig,
) -> JoinSet<()> {
    let mut running = JoinSet::new();
    if !history.keep().is_empty() {
        running.spawn(async move {
            let now = || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
            };
            let mut ticks = Ticks { now, last: None };
            loop {
                let tick = ticks.next().await;
                if let Some(warning) = sample(&history, &sources, functions(), tick).await {
                    LogEvent::new(LogLevel::Warn, LOGGER, &warning).emit(&logging);
                }
            }
        });
    }
    running
}

/// Returns what to log.
async fn sample(
    history: &MetricHistory,
    sources: &[Arc<dyn MetricSource>],
    functions: HashMap<String, Configuration>,
    tick: u64,
) -> Option<String> {
    let started = Instant::now();
    let mut samples = read(sources, history.keep()).await;
    if started.elapsed() > LATE {
        samples = HashMap::new();
    }
    history.record(tick, samples, functions)
}

/// The multiples of five seconds since the epoch, by number, each when it comes. A tick
/// reached too late is left out: its values would be those of another moment.
struct Ticks<N> {
    now: N,
    last: Option<u64>,
}

impl<N: Fn() -> Duration> Ticks<N> {
    async fn next(&mut self) -> u64 {
        let tick = Duration::from_secs(TICK_SECONDS);
        loop {
            tokio::time::sleep(tick - into_tick((self.now)())).await;
            let now = (self.now)();
            let number = now.as_secs() / TICK_SECONDS;
            // A timer may fire just before its tick, or long after it when the computer was
            // suspended.
            if self.last != Some(number) && into_tick(now) <= LATE {
                self.last = Some(number);
                return number;
            }
        }
    }
}

fn into_tick(now: Duration) -> Duration {
    now - Duration::from_secs(now.as_secs() / TICK_SECONDS * TICK_SECONDS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prometheus::{Collecting, Exposition};
    use nanofaas_core_api::metrics::Family;
    use tokio::time::timeout;

    /// Takes this many seconds to say that the level is 7.
    struct Level(u64);

    impl MetricSource for Level {
        fn families(&self) -> &'static [Family] {
            const { &[Family::gauge("level", "Level.")] }
        }

        fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(self.0)).await;
                out.sample("level", &[], 7);
            })
        }
    }

    #[tokio::test]
    async fn nothing_runs_when_there_is_nothing_to_keep() {
        let running = |keep: &[&str]| {
            let keep = keep.iter().map(|it| (*it).to_owned()).collect();
            let history = Arc::new(MetricHistory::new(keep));
            let logging = crate::config::Config::default().logging;
            !start(history, Arc::new([]), HashMap::new, logging).is_empty()
        };
        assert!(!running(&[]));
        assert!(running(&["level"]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_reading_is_not_kept() {
        let names = ["level".to_owned()];
        let history = MetricHistory::new(names.clone().into());
        for (tick, seconds) in [(120_000, 0), (120_003, 0), (120_006, 1)] {
            let sources: [Arc<dyn MetricSource>; 1] = [Arc::new(Level(seconds))];
            sample(&history, &sources, HashMap::new(), tick).await;
        }
        let rows = history.rows(&names, &Default::default(), 600, 15).unwrap();
        let values = rows.into_iter().map(|row| row.values[0]);
        assert_eq!(Vec::from_iter(values), [Some(7.0), None]);
    }

    const T: Duration = Duration::from_secs(600_000);

    /// The ticks that come in `seconds`, when the clock starts `after` T and `wall` distorts
    /// it. Reading the first one takes `reading` seconds.
    async fn ticks(
        after: u64,
        seconds: u64,
        reading: u64,
        wall: impl Fn(Duration) -> Duration,
    ) -> Vec<u64> {
        let start = tokio::time::Instant::now();
        let now = || T + wall(Duration::from_millis(after) + start.elapsed());
        let mut ticks = Ticks { now, last: None };
        let mut read = Vec::new();
        let run = async {
            loop {
                read.push(ticks.next().await - 120_000);
                if read.len() == 1 {
                    tokio::time::sleep(Duration::from_secs(reading)).await;
                }
            }
        };
        let _: Result<(), _> = timeout(Duration::from_secs(seconds), run).await;
        read
    }

    #[tokio::test(start_paused = true)]
    async fn readings_fall_on_multiples_of_five_seconds() {
        assert_eq!(ticks(1300, 14, 0, |now| now).await, [1, 2, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_timer_that_fires_early_waits_for_its_tick() {
        // The clock of the computer is a little slower than the timer.
        let slow = |now: Duration| now.mul_f64(0.999);
        assert_eq!(ticks(0, 21, 0, slow).await, [1, 2, 3, 4]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_tick_reached_too_late_is_skipped() {
        // The computer was suspended for 7.9 seconds, so tick 4 began long ago.
        let suspended = |now: Duration| {
            let lost = if now >= Duration::from_secs(13) {
                7900
            } else {
                0
            };
            now + Duration::from_millis(lost)
        };
        assert_eq!(ticks(0, 20, 0, suspended).await, [1, 2, 5]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reading_longer_than_a_tick_leaves_out_the_next() {
        assert_eq!(ticks(0, 21, 8, |now| now).await, [1, 3, 4]);
    }
}
