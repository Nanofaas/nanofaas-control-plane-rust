//! The CPU and memory of every managed function, whichever backend runs it.
//!
//! The backend answers for its replicas and this adds them up. When one replica is missing
//! the sum is unknown, not lower.

use crate::config::LogLevel;
use crate::log_event::single_line;
use crate::metric_history::Configuration;
use crate::prometheus::{Collecting, Exposition, MetricSource, Sample, Series, collected};
use crate::usage_timeline::{UsageTimeline, WAIT};
use nanofaas_core_api::metrics::{Family, Level};
use nanofaas_execution_runtime::usage::{FunctionUsage, ReplicaUsage};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};

pub(crate) const LOGGER: &str = "it.unimib.datai.nanofaas.metrics.FunctionUsageProducer";

const CPU: &str = "function_cpu_seconds_total";
const MEMORY: &str = "function_memory_working_set_bytes";
const MEMORY_MAX: &str = "function_memory_working_set_max_bytes";
const MEASURED: &str = "function_replicas_measured";
const CPU_LIMIT: &str = "function_cpu_limit_cores";
const MEMORY_LIMIT: &str = "function_memory_limit_bytes";

/// They cost a call to the backend, so the basic profile leaves them out.
pub(crate) const FAMILIES: &[Family] = &[
    Family::counter(CPU, "CPU time used by the replicas of the function").level(Level::Advanced),
    Family::gauge(MEMORY, "Memory the replicas use").level(Level::Advanced),
    Family::gauge(MEMORY_MAX, "Memory of the replica that uses most").level(Level::Advanced),
    Family::gauge(MEASURED, "Replicas that were read").level(Level::Advanced),
    Family::gauge(CPU_LIMIT, "CPU limit of one replica").level(Level::Advanced),
    Family::gauge(MEMORY_LIMIT, "Memory limit of one replica").level(Level::Advanced),
];

pub(crate) fn publishes(name: &str) -> bool {
    FAMILIES.iter().any(|family| family.name == name)
}

/// When a backend must answer, with what it knows by then.
const TIMEOUT: Duration = Duration::from_secs(4);
/// One that is later than this is left there.
const GRACE: Duration = Duration::from_millis(250);
const AT_A_TIME: usize = 4;
const MEBIBYTE: f64 = 1024.0 * 1024.0;

type Answer = Pin<Box<dyn Future<Output = Option<FunctionUsage>> + Send>>;

/// Asks the backend what a function uses. `None` when the backend cannot tell for any.
pub(crate) type Ask = Box<dyn Fn(String, Instant) -> Answer + Send + Sync>;

/// The last reading of a function.
#[derive(Default)]
struct Usage {
    timeline: UsageTimeline,
    /// Of all replicas, and of the one that uses most. Unknown when one is missing.
    memory: Option<(u64, u64)>,
    measured: usize,
    cpu_limit: Option<f64>,
    memory_limit: Option<f64>,
    failing: bool,
}

pub(crate) struct FunctionUsageMetrics {
    ask: Arc<Ask>,
    usages: Mutex<BTreeMap<String, Usage>>,
    unmeasured: Mutex<BTreeSet<String>>,
}

/// What a reading adds to the history.
#[derive(Default)]
pub(crate) struct Reading {
    /// The values that became known, by the tick they are of.
    pub(crate) known: BTreeMap<u64, HashMap<Series, Sample>>,
    /// The oldest tick each series is still unknown at.
    pub(crate) awaited: HashMap<Series, u64>,
    pub(crate) log: Vec<(LogLevel, String)>,
}

impl FunctionUsageMetrics {
    pub(crate) fn new(ask: Ask) -> Self {
        Self {
            ask: Arc::new(ask),
            usages: Mutex::default(),
            unmeasured: Mutex::default(),
        }
    }

    /// Reads every function at a tick of the history and publishes the result.
    pub(crate) async fn read(
        &self,
        tick: u64,
        functions: &HashMap<String, Configuration>,
    ) -> Reading {
        let managed = functions.iter().filter_map(|(name, configuration)| {
            let backend = configuration.backend.as_ref()?;
            Some((name, backend, configuration))
        });
        let mut answers = self.answers(managed.clone().map(|it| it.0.clone())).await;
        let mut reading = Reading::default();
        reading.known.insert(tick, HashMap::new());
        let mut usages = self.usages.lock().unwrap_or_else(PoisonError::into_inner);
        usages.retain(|name, _| functions.get(name).is_some_and(|it| it.backend.is_some()));
        for (name, backend, configuration) in managed {
            let usage = usages.entry(name.clone()).or_default();
            self.update(
                usage,
                tick,
                name,
                backend,
                answers.remove(name),
                &mut reading.log,
            );
            usage.cpu_limit = configuration.cpu_limit;
            usage.memory_limit = configuration
                .memory_limit_mib
                .map(|it| f64::from(it) * MEBIBYTE);
            let limits = [
                (CPU_LIMIT, usage.cpu_limit),
                (MEMORY_LIMIT, usage.memory_limit),
            ];
            for (metric, value) in limits {
                if let Some(value) = value {
                    reading.add(tick, metric, name, value);
                }
            }
            usage.settle(tick, name, &mut reading);
        }
        reading
    }

    /// Adds one answer to the usage of its function.
    fn update(
        &self,
        usage: &mut Usage,
        tick: u64,
        name: &str,
        backend: &str,
        answer: Option<Option<FunctionUsage>>,
        log: &mut Vec<(LogLevel, String)>,
    ) {
        usage.timeline.forget_from(tick);
        match answer {
            Some(None) => {
                usage.unknown(0);
                let mut unmeasured = self
                    .unmeasured
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if unmeasured.insert(backend.to_owned()) {
                    log.push((LogLevel::Warn, format!(
                        "The backend {backend} does not report the CPU and memory of its functions"
                    )));
                }
            }
            Some(Some(answer)) if answer.missing.is_none() => usage.add(tick, &answer.replicas),
            incomplete => {
                let answer = incomplete.flatten().unwrap_or_else(|| {
                    FunctionUsage::unavailable(format!("no answer in {} ms", TIMEOUT.as_millis()))
                });
                usage.unknown(answer.replicas.len());
                usage.warn(name, &answer.missing.unwrap_or_default(), log);
            }
        }
    }

    /// The answer for each function. The ones that never came are missing.
    async fn answers(
        &self,
        functions: impl Iterator<Item = String>,
    ) -> HashMap<String, Option<FunctionUsage>> {
        let deadline = Instant::now() + TIMEOUT;
        let turns = Arc::new(Semaphore::new(AT_A_TIME));
        let mut asked = JoinSet::new();
        for name in functions {
            let (ask, turns) = (Arc::clone(&self.ask), Arc::clone(&turns));
            asked.spawn(async move {
                let _turn = turns.acquire().await;
                let answer = ask(name.clone(), deadline).await;
                (name, answer)
            });
        }
        let mut answers = HashMap::new();
        while let Ok(Some(answer)) = timeout_at(deadline + GRACE, asked.join_next()).await {
            answers.extend(answer);
        }
        answers
    }
}

impl Reading {
    fn add(&mut self, tick: u64, metric: &'static str, function: &str, value: f64) {
        let sample = Sample {
            value,
            counter: metric == CPU,
        };
        let samples = self.known.entry(tick).or_default();
        samples.insert(Series::new(metric, &[("function", function)]), sample);
    }
}

impl Usage {
    /// Gives the history the totals that became known.
    fn settle(&mut self, now: u64, function: &str, reading: &mut Reading) {
        while let Some((tick, total)) = self.timeline.next(now) {
            let Some(total) = total else {
                let reason = format!("no measurement in {} seconds", WAIT.as_secs());
                self.warn(function, &reason, &mut reading.log);
                continue;
            };
            self.failing = false;
            for (metric, value) in [
                (CPU, total.cpu_seconds),
                (MEMORY, total.memory_bytes),
                (MEMORY_MAX, total.memory_max_bytes),
                (MEASURED, total.replicas as f64),
            ] {
                reading.add(tick, metric, function, value);
            }
        }
        if let Some(oldest) = self.timeline.awaited() {
            let series = [CPU, MEMORY, MEMORY_MAX, MEASURED]
                .map(|metric| (Series::new(metric, &[("function", function)]), oldest));
            reading.awaited.extend(series);
        }
    }

    /// Once, until it works again.
    fn warn(&mut self, function: &str, reason: &str, log: &mut Vec<(LogLevel, String)>) {
        if !std::mem::replace(&mut self.failing, true) {
            let message = format!(
                "The CPU and memory of function {} are unknown: {}",
                single_line(function),
                single_line(reason)
            );
            log.push((LogLevel::Warn, message));
        }
    }

    fn add(&mut self, tick: u64, replicas: &[ReplicaUsage]) {
        self.timeline.add(tick, replicas);
        let memory = || replicas.iter().map(|it| it.memory_bytes);
        self.memory = Some((memory().sum(), memory().max().unwrap_or_default()));
        self.measured = replicas.len();
    }

    fn unknown(&mut self, measured: usize) {
        self.memory = None;
        self.measured = measured;
    }

    /// A total never read and a limit not declared have no series.
    fn values(&self) -> [(&'static str, Option<f64>); 6] {
        let (memory, largest) = self.memory.map_or((f64::NAN, f64::NAN), |(all, largest)| {
            (all as f64, largest as f64)
        });
        [
            (CPU, self.timeline.cpu_seconds()),
            (MEMORY, Some(memory)),
            (MEMORY_MAX, Some(largest)),
            (MEASURED, Some(self.measured as f64)),
            (CPU_LIMIT, self.cpu_limit),
            (MEMORY_LIMIT, self.memory_limit),
        ]
    }
}

impl MetricSource for FunctionUsageMetrics {
    fn families(&self) -> &'static [Family] {
        FAMILIES
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        let usages = self.usages.lock().unwrap_or_else(PoisonError::into_inner);
        for (function, usage) in &*usages {
            for (name, value) in usage.values() {
                if let Some(value) = value {
                    out.sample(name, &[("function", function)], value);
                }
            }
        }
        collected()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metric_history::at;
    use crate::prometheus::read;
    use std::future::{pending, ready};
    use tokio::sync::Barrier;
    use tokio::time::sleep;

    const DOCKER: &str = "container-local";
    const T: u64 = 120_000;

    type Values = BTreeMap<&'static str, f64>;

    fn managed(cpu_limit: Option<f64>, memory_limit_mib: Option<i32>) -> Configuration {
        Configuration {
            generation: 1,
            backend: Some(DOCKER.to_owned()),
            cpu_limit,
            memory_limit_mib,
            settings: String::new(),
        }
    }

    /// Measured at T, or at the tick it is given for by [`Fixture::read_when`].
    fn used(replica_id: &str, cpu_seconds: f64, memory_bytes: u64) -> ReplicaUsage {
        ReplicaUsage {
            replica_id: replica_id.to_owned(),
            at: at(T),
            cpu_seconds,
            memory_bytes,
        }
    }

    /// Three seconds before.
    fn stale(cpu_seconds: f64, memory_bytes: u64) -> Option<FunctionUsage> {
        let mut replica = used("a", cpu_seconds, memory_bytes);
        replica.at -= Duration::from_secs(3);
        all([replica])
    }

    fn all<const N: usize>(replicas: [ReplicaUsage; N]) -> Option<FunctionUsage> {
        Some(FunctionUsage {
            replicas: replicas.into(),
            missing: None,
        })
    }

    fn unavailable(reason: &str) -> Option<FunctionUsage> {
        Some(FunctionUsage::unavailable(reason))
    }

    /// The function `f` on a backend that gives the answer set last.
    struct Fixture {
        answer: Arc<Mutex<Option<FunctionUsage>>>,
        functions: HashMap<String, Configuration>,
        metrics: Arc<FunctionUsageMetrics>,
        log: Vec<(LogLevel, String)>,
        /// The next one. Docker measures when it is asked.
        tick: u64,
    }

    impl Fixture {
        fn new() -> Self {
            let answer = Arc::new(Mutex::new(None));
            let given = Arc::clone(&answer);
            Self::with(answer, move |_, _| {
                Box::pin(ready(given.lock().unwrap().clone()))
            })
        }

        fn asking(ask: impl Fn(String, Instant) -> Answer + Send + Sync + 'static) -> Self {
            Self::with(Arc::default(), ask)
        }

        fn with(
            answer: Arc<Mutex<Option<FunctionUsage>>>,
            ask: impl Fn(String, Instant) -> Answer + Send + Sync + 'static,
        ) -> Self {
            Self {
                answer,
                functions: [("f".to_owned(), managed(Some(0.5), Some(256)))].into(),
                metrics: Arc::new(FunctionUsageMetrics::new(Box::new(ask))),
                log: Vec::new(),
                tick: T,
            }
        }

        /// What the history is given at once of `f` at the tick it is asked for.
        async fn read(&mut self) -> Values {
            let tick = self.tick;
            self.reading().await.0.remove(&tick).unwrap_or_default()
        }

        /// What becomes known of `f` for each tick, and the oldest tick still unknown.
        async fn reading(&mut self) -> (BTreeMap<u64, Values>, Option<u64>) {
            let reading = self.metrics.read(self.tick, &self.functions).await;
            self.tick += 3;
            self.log = reading.log;
            let f = |series: &Series| series.labels["function"] == "f";
            let values = |samples: HashMap<Series, Sample>| {
                let samples = samples.into_iter().filter(|(series, _)| f(series));
                let samples = samples.map(|(series, sample)| {
                    assert_eq!(sample.counter, series.name == CPU, "{}", series.name);
                    (name(&series), sample.value)
                });
                samples.collect()
            };
            let known = reading.known.into_iter();
            let awaited = BTreeMap::from_iter(
                reading
                    .awaited
                    .iter()
                    .filter(|(series, _)| f(series))
                    .map(|(series, tick)| (name(series), *tick)),
            );
            let oldest = awaited.values().next().copied();
            if let Some(tick) = oldest {
                let all = [CPU, MEMORY, MEMORY_MAX, MEASURED].map(|name| (name, tick));
                assert_eq!(awaited, all.into());
            }
            (known.map(|(tick, it)| (tick, values(it))).collect(), oldest)
        }

        /// Measured as long after the tick as the answer is after T.
        fn answer(&mut self, mut answer: Option<FunctionUsage>) {
            for replica in answer.iter_mut().flat_map(|it| &mut it.replicas) {
                replica.at = replica.at + Duration::from_secs((720 + self.tick - T) * 5)
                    - Duration::from_secs(3600);
            }
            *self.answer.lock().unwrap() = answer;
        }

        async fn read_when(&mut self, answer: Option<FunctionUsage>) -> Values {
            self.answer(answer);
            self.read().await
        }

        /// The CPU total, which Prometheus and the history must agree on.
        async fn cpu_when(&mut self, answer: Option<FunctionUsage>) -> f64 {
            let kept = self.read_when(answer).await[CPU];
            assert_eq!(self.published().await[CPU], kept);
            kept
        }

        /// What Prometheus is given for `f`.
        async fn published(&self) -> Values {
            let names = FAMILIES.iter().map(|family| family.name.to_owned());
            let sources = [Arc::clone(&self.metrics) as _];
            let samples = read(&sources, &names.collect(), Duration::from_secs(1)).await;
            let samples = samples.into_iter();
            samples
                .filter(|(series, _)| series.labels["function"] == "f")
                .map(|(series, sample)| (name(&series), sample.value))
                .collect()
        }
    }

    fn name(series: &Series) -> &'static str {
        let mut names = FAMILIES.iter().map(|family| family.name);
        names.find(|name| *name == series.name).unwrap()
    }

    const LIMITS: [(&str, f64); 2] = [(CPU_LIMIT, 0.5), (MEMORY_LIMIT, 256.0 * MEBIBYTE)];

    #[tokio::test]
    async fn replicas_are_added_up() {
        let mut f = Fixture::new();
        f.read_when(all([used("a", 1.0, 100), used("b", 0.5, 300)]))
            .await;
        let kept = f
            .read_when(all([used("a", 1.5, 100), used("b", 3.5, 300)]))
            .await;
        let mut expected = Values::from([
            (CPU, 3.5),
            (MEMORY, 400.0),
            (MEMORY_MAX, 300.0),
            (MEASURED, 2.0),
        ]);
        expected.extend(LIMITS);
        assert_eq!(kept, expected);
        assert_eq!(f.published().await, expected);
    }

    /// After a restart Prometheus would add up again what the replicas still running had used
    /// before.
    #[tokio::test]
    async fn what_was_used_before_the_first_reading_is_not_counted() {
        let mut f = Fixture::new();
        assert_eq!(f.cpu_when(all([used("a", 1010.0, 1)])).await, 0.0);
        let next = all([used("a", 1025.0, 1), used("b", 2.0, 1)]);
        assert_eq!(f.cpu_when(next).await, 17.0);
    }

    #[tokio::test]
    async fn the_total_never_goes_down() {
        let mut f = Fixture::new();
        let first = all([used("a", 10.0, 1), used("b", 5.0, 1)]);
        assert_eq!(f.cpu_when(first).await, 0.0);
        // b restarted, c is new, a went on.
        let next = all([used("a", 11.0, 1), used("b", 2.0, 1), used("c", 4.0, 1)]);
        assert_eq!(f.cpu_when(next).await, 1.0 + 2.0 + 4.0);
        // a is gone.
        let fewer = all([used("b", 3.0, 1), used("c", 4.0, 1)]);
        assert_eq!(f.cpu_when(fewer).await, 8.0);
        assert_eq!(f.cpu_when(all([])).await, 8.0);
    }

    #[tokio::test]
    async fn a_function_scaled_to_zero_uses_no_memory() {
        let mut f = Fixture::new();
        f.read_when(all([used("a", 4.0, 700)])).await;
        f.read_when(all([used("a", 10.0, 700)])).await;
        let kept = f.read_when(all([])).await;
        let mut expected = Values::from([
            (CPU, 6.0),
            (MEMORY, 0.0),
            (MEMORY_MAX, 0.0),
            (MEASURED, 0.0),
        ]);
        expected.extend(LIMITS);
        assert_eq!(kept, expected);
    }

    #[tokio::test]
    async fn a_missing_replica_makes_the_reading_unknown_and_the_next_one_makes_up_for_it() {
        let mut f = Fixture::new();
        let both = |a, b| all([used("a", a, 700), used("b", b, 700)]);
        f.read_when(both(10.0, 10.0)).await;

        let partial = Some(FunctionUsage {
            replicas: vec![used("a", 12.0, 700)],
            missing: Some("b is\nnot running".to_owned()),
        });
        assert_eq!(f.read_when(partial.clone()).await, LIMITS.into());
        let published = f.published().await;
        assert_eq!((published[CPU], published[MEASURED]), (0.0, 1.0));
        assert!(published[MEMORY].is_nan() && published[MEMORY_MAX].is_nan());
        let warning = "The CPU and memory of function f are unknown: b is\\nnot running";
        assert_eq!(f.log, [(LogLevel::Warn, warning.to_owned())]);
        f.read_when(partial).await;
        assert_eq!(f.log, [], "one warning is enough");

        assert_eq!(
            f.read_when(unavailable("Docker is down")).await,
            LIMITS.into()
        );
        let published = f.published().await;
        assert_eq!((published[CPU], published[MEASURED]), (0.0, 0.0));

        assert_eq!(f.cpu_when(both(15.0, 11.0)).await, 6.0);
        f.read_when(unavailable("Docker is down")).await;
        assert_eq!(f.log.len(), 1, "it had worked again");
    }

    #[tokio::test]
    async fn a_total_never_read_is_not_zero() {
        let mut f = Fixture::new();
        f.read_when(unavailable("Docker is down")).await;
        let published = f.published().await;
        assert!(!published.contains_key(CPU));
        assert_eq!(published[MEASURED], 0.0);
    }

    #[tokio::test]
    async fn a_backend_that_does_not_measure_is_unavailable() {
        let mut f = Fixture::new();
        f.functions = [("f", None), ("g", None)]
            .map(|(name, limit)| (name.to_owned(), managed(limit, None)))
            .into();
        assert_eq!(f.read_when(None).await, Values::new());
        let warning =
            "The backend container-local does not report the CPU and memory of its functions";
        assert_eq!(f.log, [(LogLevel::Warn, warning.to_owned())]);
        let published = f.published().await;
        assert_eq!(
            Vec::from_iter(published.keys()),
            [&MEMORY, &MEMORY_MAX, &MEASURED]
        );
        assert!(published[MEMORY].is_nan());
        assert_eq!(published[MEASURED], 0.0);
        f.read().await;
        assert_eq!(f.log, []);
    }

    #[tokio::test]
    async fn limits_follow_the_ones_in_force() {
        let mut f = Fixture::new();
        f.read_when(all([])).await;
        f.functions
            .insert("f".to_owned(), managed(Some(2.0), Some(256)));
        assert_eq!(f.read().await[CPU_LIMIT], 2.0);
        f.functions.insert("f".to_owned(), managed(None, None));
        for values in [f.read().await, f.published().await] {
            assert!(!values.contains_key(CPU_LIMIT) && !values.contains_key(MEMORY_LIMIT));
            assert!(values.contains_key(MEMORY));
        }
    }

    #[tokio::test]
    async fn a_removed_function_leaves_nothing() {
        let mut f = Fixture::new();
        f.read_when(all([used("a", 1.0, 1)])).await;
        assert!(!f.published().await.is_empty());
        f.functions.clear();
        assert_eq!(f.read().await, Values::new());
        assert_eq!(f.published().await, Values::new());
    }

    #[tokio::test]
    async fn functions_that_run_elsewhere_are_ignored() {
        let mut f = Fixture::asking(|name, _| panic!("{name} was asked"));
        f.functions.get_mut("f").unwrap().backend = None;
        assert_eq!(f.read().await, Values::new());
        assert_eq!(f.published().await, Values::new());
        assert_eq!(f.log, []);
    }

    /// The names of the functions `f` measured.
    async fn measured(f: &Fixture) -> Vec<String> {
        let mut known = f.metrics.read(T, &f.functions).await.known;
        let samples = known.remove(&T).unwrap().into_keys();
        let mut names = Vec::from_iter(samples.filter(|it| it.name == CPU));
        names.sort_by(|left, right| left.labels.cmp(&right.labels));
        let names = names.into_iter();
        names
            .map(|mut it| it.labels.remove("function").unwrap())
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn four_functions_are_read_at_a_time() {
        let together = Arc::new(Barrier::new(4));
        let running = Arc::new(Mutex::new((0, 0)));
        let mut f = {
            let running = Arc::clone(&running);
            Fixture::asking(move |_, _| {
                let (together, running) = (Arc::clone(&together), Arc::clone(&running));
                Box::pin(async move {
                    {
                        let mut running = running.lock().unwrap();
                        running.0 += 1;
                        running.1 = running.0.max(running.1);
                    }
                    together.wait().await;
                    sleep(Duration::from_millis(1)).await;
                    running.lock().unwrap().0 -= 1;
                    all([used("x", 1.0, 1)])
                })
            })
        };
        let names = ["a", "b", "c", "d", "e", "g", "h", "i"];
        f.functions = names
            .map(|name| (name.to_owned(), managed(None, None)))
            .into();
        assert_eq!(measured(&f).await, names);
        assert_eq!(running.lock().unwrap().1, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn a_backend_that_never_answers_only_loses_its_own_reading() {
        let mut f = Fixture::asking(|name, _| match name.as_str() {
            "stuck" => Box::pin(pending()),
            "bug" => Box::pin(async { panic!("a bug") }),
            _ => Box::pin(ready(all([used("a", 1.0, 1)]))),
        });
        for name in ["stuck", "bug"] {
            f.functions.insert(name.to_owned(), managed(None, None));
        }
        let log = f.metrics.read(T, &f.functions).await.log;
        assert_eq!(log.len(), 2);
        for (_, reason) in log {
            assert!(reason.ends_with("no answer in 4000 ms"), "{reason}");
        }
        for _ in 0..3 {
            let start = Instant::now();
            assert_eq!(measured(&f).await, ["f"]);
            assert!(start.elapsed() < Duration::from_secs(5));
        }
    }

    /// What was read by the deadline is worth more than nothing.
    #[tokio::test(start_paused = true)]
    async fn a_backend_can_answer_at_the_deadline() {
        let mut f = Fixture::asking(|_, deadline| {
            Box::pin(async move {
                tokio::time::sleep_until(deadline).await;
                Some(FunctionUsage {
                    replicas: vec![used("a", 1.0, 1)],
                    missing: Some("b did not answer".to_owned()),
                })
            })
        });
        assert_eq!(f.read().await, LIMITS.into());
        assert_eq!(f.published().await[MEASURED], 1.0);
        assert!(f.log[0].1.ends_with("b did not answer"), "{:?}", f.log);
    }

    /// The total is right whenever it is read, but a row says exactly from when to when.
    #[tokio::test]
    async fn what_was_measured_at_another_moment_is_published_and_waits_for_the_next_measurement() {
        let mut f = Fixture::new();
        f.answer(stale(10.0, 100));
        let (known, awaited) = f.reading().await;
        assert_eq!(known, [(T, LIMITS.into())].into());
        assert_eq!(awaited, Some(T));
        let published = f.published().await;
        let values = [CPU, MEMORY, MEASURED].map(|name| published[name]);
        assert_eq!(values, [0.0, 100.0, 1.0]);

        f.answer(stale(25.0, 400));
        let (known, awaited) = f.reading().await;
        let expected = [
            (CPU, 3.0),
            (MEMORY, 160.0),
            (MEMORY_MAX, 160.0),
            (MEASURED, 1.0),
        ];
        assert_eq!(known[&T], expected.into());
        assert_eq!(awaited, Some(T + 3));
        let published = f.published().await;
        assert_eq!((published[CPU], published[MEMORY]), (15.0, 400.0));
    }

    #[tokio::test]
    async fn a_failed_reading_leaves_the_tick_before_waiting() {
        let mut f = Fixture::new();
        f.answer(stale(10.0, 100));
        f.reading().await;
        f.answer(unavailable("no answer"));
        assert_eq!(f.reading().await.1, Some(T));
        f.answer(stale(40.0, 100));
        let (known, awaited) = f.reading().await;
        assert_eq!(known[&T][CPU], 3.0);
        assert!(!known.contains_key(&(T + 3)));
        assert_eq!(awaited, Some(T + 6));
    }

    /// Rows end where the oldest unknown tick is, so it cannot be waited for without end.
    #[tokio::test]
    async fn a_tick_is_unknown_after_half_a_minute_without_a_measurement() {
        let mut f = Fixture::new();
        f.answer(stale(10.0, 100));
        assert_eq!(f.reading().await.1, Some(T));
        assert_eq!(f.reading().await.1, Some(T));
        assert_eq!(f.log, []);
        let (known, awaited) = f.reading().await;
        assert_eq!(Vec::from_iter(known.into_keys()), [T + 6]);
        assert_eq!(awaited, Some(T + 3));
        let warning = "The CPU and memory of function f are unknown: no measurement in 30 seconds";
        assert_eq!(f.log, [(LogLevel::Warn, warning.to_owned())]);
    }

    #[tokio::test]
    async fn a_clock_set_back_leaves_no_tick_waiting_in_the_future() {
        let mut f = Fixture::new();
        f.answer(stale(10.0, 100));
        f.reading().await;
        f.tick = T - 720;
        f.answer(stale(11.0, 100));
        assert_eq!(f.reading().await.1, Some(T - 720));
        assert_eq!(f.published().await[CPU], 1.0);
    }
}
