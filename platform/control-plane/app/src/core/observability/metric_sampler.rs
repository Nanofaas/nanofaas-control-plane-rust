//! Reads the metrics to keep every five seconds.

use crate::config::{LogLevel, LoggingConfig};
use crate::function_usage::{self, FunctionUsageMetrics};
use crate::log_event::LogEvent;
use crate::metric_history::{Configuration, LATE, MetricHistory, TICK_SECONDS, USAGE_TICK_SECONDS};
use crate::prometheus::{MetricSource, Series, read};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinSet;

const LOGGER: &str = "it.unimib.datai.nanofaas.metrics.MetricHistory";

/// Runs until the returned set is dropped. Nothing runs when there is nothing to read.
/// `usage` is given when someone sees it, `functions` gives the registered ones.
pub(crate) fn start(
    history: Arc<MetricHistory>,
    sources: Arc<[Arc<dyn MetricSource>]>,
    usage: Option<Arc<FunctionUsageMetrics>>,
    functions: impl Fn() -> HashMap<String, Configuration> + Send + 'static,
    logging: LoggingConfig,
) -> JoinSet<()> {
    let mut running = JoinSet::new();
    if usage.is_some() || !ordinary(&history).is_empty() {
        running.spawn(async move {
            let now = || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
            };
            let mut ticks = Ticks { now, last: None };
            loop {
                let tick = ticks.next().await;
                let log = sample(&history, &sources, usage.as_deref(), functions(), tick).await;
                for (level, logger, message) in log {
                    LogEvent::new(level, logger, &message).emit(&logging);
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
    usage: Option<&FunctionUsageMetrics>,
    functions: HashMap<String, Configuration>,
    tick: u64,
) -> Vec<(LogLevel, &'static str, String)> {
    let ordinary = ordinary(history);
    // Kubernetes measures it no more often, and other backends would not be comparable.
    let usage = usage.filter(|_| tick.is_multiple_of(USAGE_TICK_SECONDS / TICK_SECONDS));
    let used = async { Some(usage?.read(tick, &functions).await) };
    let (mut samples, used) = tokio::join!(read(sources, &ordinary, LATE), used);
    let (mut log, mut warnings) = (Vec::new(), Vec::new());
    // Not at the ticks in between: they do not say what is still awaited.
    if let Some(mut used) = used {
        let keep = |series: &Series| history.keep().contains(&series.name);
        used.awaited.retain(|series, _| keep(series));
        for samples in used.known.values_mut() {
            samples.retain(|series, _| keep(series));
        }
        samples.extend(used.known.remove(&tick).unwrap_or_default());
        warnings.extend(history.complete(used.known, used.awaited));
        log = used.log;
    }
    warnings.extend(history.record(tick, samples, functions));
    log.into_iter()
        .map(|(level, message)| (level, function_usage::LOGGER, message))
        .chain(warnings.into_iter().map(|it| (LogLevel::Warn, LOGGER, it)))
        .collect()
}

/// The metrics to keep, without the usage of functions, which has its own times.
fn ordinary(history: &MetricHistory) -> BTreeSet<String> {
    let names = history.keep().iter();
    names
        .filter(|name| !function_usage::publishes(name))
        .cloned()
        .collect()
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
    use crate::metric_history::at;
    use crate::prometheus::{Collecting, Exposition};
    use nanofaas_core_api::metrics::Family;
    use nanofaas_execution_runtime::usage::{FunctionUsage, ReplicaUsage};
    use std::future::ready;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tokio::time::{Instant, timeout};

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

    const CPU: &str = "function_cpu_seconds_total";

    fn history(keep: &[&str]) -> MetricHistory {
        MetricHistory::new(keep.iter().map(|it| (*it).to_owned()).collect())
    }

    /// Every function has used one second more each time it is asked, from tick 120,000 on.
    fn usage(asked: Arc<AtomicU32>) -> Arc<FunctionUsageMetrics> {
        measured(asked, 0)
    }

    /// Each time the measurement is some seconds older than the tick.
    fn measured(asked: Arc<AtomicU32>, before: u64) -> Arc<FunctionUsageMetrics> {
        Arc::new(FunctionUsageMetrics::new(Box::new(move |_, _| {
            let reading = asked.fetch_add(1, Ordering::Relaxed);
            let at = at(120_000 + 3 * u64::from(reading)) - Duration::from_secs(before);
            let replica = ReplicaUsage {
                replica_id: "a".to_owned(),
                at,
                cpu_seconds: f64::from(reading),
                memory_bytes: 5,
            };
            let (replicas, missing) = (vec![replica], None);
            Box::pin(ready(Some(FunctionUsage { replicas, missing })))
        })))
    }

    #[tokio::test]
    async fn nothing_runs_when_there_is_nothing_to_read() {
        let running = |keep: &[&str], usage| {
            let logging = crate::config::Config::default().logging;
            let history = Arc::new(history(keep));
            !start(history, Arc::new([]), usage, HashMap::new, logging).is_empty()
        };
        assert!(!running(&[], None));
        assert!(!running(&[CPU], None), "no backend gives it");
        assert!(running(&["level"], None));
        assert!(running(&[], Some(usage(Arc::default()))));
    }

    /// Kubernetes measures it no more often, and other backends would not be comparable.
    #[tokio::test]
    async fn the_usage_of_functions_is_read_every_fifteen_seconds() {
        let asked = Arc::new(AtomicU32::new(0));
        let usage = usage(Arc::clone(&asked));
        let sources: [Arc<dyn MetricSource>; 2] = [Arc::new(Level(0)), Arc::clone(&usage) as _];
        let history = history(&[CPU, "level"]);
        let configuration = Configuration {
            generation: 1,
            backend: Some("container-local".to_owned()),
            cpu_limit: Some(0.5),
            memory_limit_mib: None,
            settings: String::new(),
        };
        let functions = HashMap::from([("f".to_owned(), configuration)]);
        for tick in 120_000..=120_006 {
            sample(&history, &sources, Some(&usage), functions.clone(), tick).await;
        }
        assert_eq!(asked.load(Ordering::Relaxed), 3);
        let f = [("function".to_owned(), "f".to_owned())].into();
        let rows = history.rows(&[CPU.to_owned()], &f, 600, 15).unwrap();
        let values = rows.into_iter().map(|row| row.values[0]);
        assert_eq!(Vec::from_iter(values), [Some(1.0), Some(1.0)]);
        let level = history.rows(&["level".to_owned()], &Default::default(), 600, 5);
        assert_eq!(level.unwrap().len(), 6);
        let unasked = ["function_cpu_limit_cores".to_owned()];
        assert!(
            history.rows(&unasked, &f, 600, 15).is_err(),
            "it is not kept"
        );
    }

    #[tokio::test]
    async fn what_is_known_later_completes_its_tick() {
        let usage = measured(Arc::default(), 5);
        let history = history(&[CPU]);
        let configuration = Configuration {
            generation: 1,
            backend: Some("container-local".to_owned()),
            cpu_limit: None,
            memory_limit_mib: None,
            settings: String::new(),
        };
        let functions = HashMap::from([("f".to_owned(), configuration)]);
        // The ticks in between read only the other metrics.
        for tick in 120_000..=120_009 {
            sample(&history, &[], Some(&usage), functions.clone(), tick).await;
        }
        let f = [("function".to_owned(), "f".to_owned())].into();
        let rows = history.rows(&[CPU.to_owned()], &f, 600, 15).unwrap();
        assert_eq!(rows.iter().map(|row| row.to / 5).max(), Some(120_006));
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert!((row.values[0].unwrap() - 1.0).abs() < 1e-9, "{row:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_reading_is_not_kept() {
        let names = ["level".to_owned()];
        let history = history(&["level"]);
        for (tick, seconds) in [(120_000, 0), (120_003, 0), (120_006, 1)] {
            let sources: [Arc<dyn MetricSource>; 1] = [Arc::new(Level(seconds))];
            sample(&history, &sources, None, HashMap::new(), tick).await;
        }
        let rows = history.rows(&names, &Default::default(), 600, 15).unwrap();
        let values = rows.into_iter().map(|row| row.values[0]);
        assert_eq!(Vec::from_iter(values), [Some(7.0), None]);
    }

    /// One gauge, ready at once.
    struct Depth;

    impl MetricSource for Depth {
        fn families(&self) -> &'static [Family] {
            const { &[Family::gauge("depth", "Depth.")] }
        }

        fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
            out.sample("depth", &[], 3);
            crate::prometheus::collected()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_source_hides_only_its_own_metrics() {
        let history = history(&["level", "depth"]);
        let sources: [Arc<dyn MetricSource>; 2] = [Arc::new(Level(60)), Arc::new(Depth)];
        let started = Instant::now();
        for tick in 120_000..=120_001 {
            sample(&history, &sources, None, HashMap::new(), tick).await;
        }
        assert_eq!(started.elapsed(), 2 * LATE, "nobody waits for what is late");
        let names = ["level", "depth"].map(str::to_owned);
        let rows = history.rows(&names, &Default::default(), 600, 5).unwrap();
        assert_eq!(rows[0].values, [None, Some(3.0)]);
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
