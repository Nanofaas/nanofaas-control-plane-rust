//! The last ten minutes of the metrics listed in `nanofaas.metrics.keep`, as rows.
//!
//! Every reading is taken at one tick for all metrics, so the columns of a row always
//! describe the same interval. What was not read is unknown, never zero.

use crate::prometheus::{Labels, Sample, Series};
use crate::usage_timeline::WAIT;
use nanofaas_core_api::metrics::increase;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How often the metrics are read.
pub(crate) const TICK_SECONDS: u64 = 5;
/// How often the usage of functions is read, and the default step of a row.
pub(crate) const USAGE_TICK_SECONDS: u64 = 15;
pub(crate) const KEPT_SECONDS: u64 = 600;
/// A reading later than this belongs to no tick: a row of 15 seconds would be wrong by more
/// than 5%.
pub(crate) const LATE: Duration = Duration::from_millis(750);

const MAX_SERIES: usize = 5000;
const KEPT_TICKS: u64 = KEPT_SECONDS / TICK_SECONDS;
/// Rows start on multiples of their step, so the oldest one can begin a whole step earlier, and
/// they end before a tick that is still awaited.
const SLOTS: usize = (2 * KEPT_TICKS + WAIT.as_secs() / TICK_SECONDS) as usize;
const FUNCTION: &str = "function";

/// What makes two readings of the same function comparable.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Configuration {
    pub(crate) generation: u64,
    /// The provider that runs it; absent for a function that runs elsewhere.
    pub(crate) backend: Option<String>,
    pub(crate) cpu_limit: Option<f64>,
    pub(crate) memory_limit_mib: Option<i32>,
    /// Anything else that changes how it performs, such as its image; only compared.
    pub(crate) settings: String,
}

/// What happened between two readings, in seconds since the epoch.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Row {
    pub(crate) from: u64,
    pub(crate) to: u64,
    /// The version of the function; absent for a metric of no function.
    pub(crate) generation: Option<u64>,
    pub(crate) configuration_changed: bool,
    /// One for each name: the increase of a counter, the last reading of any other metric.
    pub(crate) values: Vec<Option<f64>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RowsError {
    /// No name has a series with these labels.
    NoSeries(String),
    /// A name has several; the text names the labels to add.
    Ambiguous(String),
}

struct Readings {
    values: Box<[f64]>,
    counter: bool,
    written: u64,
    /// The oldest tick at which it is unknown and may still become known.
    awaited: Option<u64>,
}

impl Readings {
    fn put(&mut self, tick: u64, sample: Sample) {
        self.values[slot(tick)] = sample.value;
        self.counter = sample.counter;
        self.written = self.written.max(tick);
    }

    /// Whether no row has reached that tick: the clock may have been set back.
    fn unseen(&self, tick: u64, newest: Option<u64>) -> bool {
        newest.is_none_or(|newest| tick > newest) || self.awaited.is_some_and(|it| tick >= it)
    }
}

type Functions = Arc<HashMap<String, Arc<Configuration>>>;

#[derive(Default)]
struct Kept {
    series: HashMap<String, HashMap<Labels, Readings>>,
    /// The tick each slot holds and the functions registered then.
    slots: Vec<(u64, Functions)>,
    first: u64,
    last: Option<u64>,
    size: usize,
    full: bool,
}

#[derive(Default)]
pub(crate) struct MetricHistory {
    keep: BTreeSet<String>,
    kept: Mutex<Kept>,
}

impl MetricHistory {
    pub(crate) fn new(keep: BTreeSet<String>) -> Self {
        Self {
            keep,
            ..Self::default()
        }
    }

    /// The names in `nanofaas.metrics.keep`.
    pub(crate) fn keep(&self) -> &BTreeSet<String> {
        &self.keep
    }

    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ticks only grow: one that is not after the last is ignored, so the past never changes.
    /// Only a clock set back beyond the whole history starts it again. Returns what to log.
    pub(crate) fn record(
        &self,
        tick: u64,
        samples: HashMap<Series, Sample>,
        functions: HashMap<String, Configuration>,
    ) -> Option<String> {
        let mut kept = self.kept();
        let kept = &mut *kept;
        let mut warning = None;
        if kept.last.is_some_and(|last| tick + KEPT_TICKS <= last) {
            *kept = Kept::default();
            warning = Some("The clock went back: the metrics history starts again".to_owned());
        }
        if kept.last.is_some_and(|last| tick <= last) {
            return None;
        }
        let slot = slot(tick);
        kept.series.retain(|_, by_labels| {
            by_labels.retain(|_, readings| {
                readings.values[slot] = f64::NAN;
                tick - readings.written < KEPT_TICKS
            });
            !by_labels.is_empty()
        });
        kept.size = kept.series.values().map(HashMap::len).sum();
        for (series, sample) in samples {
            if let Some(readings) = kept.readings(series, &mut warning) {
                readings.put(tick, sample);
            }
        }
        if kept.slots.is_empty() {
            kept.first = tick;
            kept.slots = vec![(u64::MAX, Functions::default()); SLOTS];
        }
        // The functions rarely change, so ticks share those that are still the same.
        let before = kept.last.map(|last| &kept.slots[self::slot(last)].1);
        let before = before.map(Arc::clone).unwrap_or_default();
        let shared = functions.into_iter().map(|(name, now)| {
            let same = before.get(&name).filter(|it| ***it == now);
            let now = same.map_or_else(|| Arc::new(now), Arc::clone);
            (name, now)
        });
        let shared = shared.collect();
        kept.slots[slot] = match *before == shared {
            true => (tick, before),
            false => (tick, Arc::new(shared)),
        };
        kept.last = Some(tick);
        warning
    }

    /// Adds what became known of earlier ticks, and says from which tick on each series is
    /// still unknown: no row reaches it until then, so a row never changes. To be called before
    /// [`Self::record`] for the same tick, or a reader in between would see that tick without a
    /// value. Returns what to log.
    pub(crate) fn complete(
        &self,
        known: BTreeMap<u64, HashMap<Series, Sample>>,
        awaited: HashMap<Series, u64>,
    ) -> Option<String> {
        let mut kept = self.kept();
        let kept = &mut *kept;
        let (newest, mut warning) = (kept.last, None);
        for (tick, samples) in known {
            if kept.functions(tick).is_none() {
                continue;
            }
            for (series, sample) in samples {
                let by_labels = kept.series.get_mut(&series.name);
                if let Some(readings) = by_labels.and_then(|it| it.get_mut(&series.labels))
                    && readings.unseen(tick, newest)
                {
                    readings.put(tick, sample);
                }
            }
        }
        let mut still = awaited;
        still.retain(|series, tick| {
            kept.readings(series.clone(), &mut warning)
                .is_some_and(|it| it.unseen(*tick, newest))
        });
        let all = kept.series.values_mut().flat_map(HashMap::values_mut);
        all.for_each(|readings| readings.awaited = None);
        for (series, tick) in still {
            if let Some(readings) = kept.readings(series, &mut warning) {
                readings.awaited = Some(tick);
                readings.written = readings.written.max(tick);
            }
        }
        warning
    }

    /// The rows of `period` up to the last reading of every name, from the oldest. Each starts
    /// on a multiple of `step`, so the same row asked twice has the same values.
    pub(crate) fn rows(
        &self,
        names: &[String],
        labels: &Labels,
        period: u64,
        step: u64,
    ) -> Result<Vec<Row>, RowsError> {
        let mut asked = labels.clone();
        asked.retain(|_, value| !value.is_empty());
        let kept = self.kept();
        let columns: Vec<_> = names
            .iter()
            .map(|name| kept.series(name, &asked))
            .collect::<Result<_, _>>()?;
        let Some(last) = kept.last.filter(|_| columns.iter().any(Option::is_some)) else {
            let names = names.join(", ");
            let labels = asked
                .iter()
                .map(|(label, value)| format!("{label}={value}"));
            let labels = Vec::from_iter(labels).join(", ");
            return Err(RowsError::NoSeries(format!(
                "No reading of {names} with labels {{{labels}}}"
            )));
        };
        let length = step / TICK_SECONDS;
        let awaited = columns.iter().flatten().filter_map(|it| it.awaited).min();
        let end = awaited.map_or(last, |tick| last.min(tick.saturating_sub(1))) / length * length;
        let count = period / TICK_SECONDS / length;
        let starts = (1..=count).rev().map(|back| end.checked_sub(back * length));
        let function = asked.get(FUNCTION).map(String::as_str);
        Ok(starts
            .flatten()
            .filter(|from| *from >= kept.first)
            .map(|from| kept.row(from, from + length, &columns, function))
            .collect())
    }
}

impl Kept {
    /// Makes room for a new series, if there is any left.
    fn readings(&mut self, series: Series, warning: &mut Option<String>) -> Option<&mut Readings> {
        let known = self.series.get(&series.name);
        if !known.is_some_and(|by_labels| by_labels.contains_key(&series.labels)) {
            if self.size >= MAX_SERIES {
                if !std::mem::replace(&mut self.full, true) {
                    *warning = Some(format!(
                        "The metrics history already keeps {MAX_SERIES} series: {} and any \
                         other new one is left out",
                        series.name
                    ));
                }
                return None;
            }
            self.size += 1;
        }
        let by_labels = self.series.entry(series.name).or_default();
        Some(by_labels.entry(series.labels).or_insert_with(|| Readings {
            values: vec![f64::NAN; SLOTS].into(),
            counter: false,
            written: 0,
            awaited: None,
        }))
    }

    fn functions(&self, tick: u64) -> Option<&HashMap<String, Arc<Configuration>>> {
        let (held, functions) = self.slots.get(slot(tick))?;
        (*held == tick).then_some(&**functions)
    }

    fn row(
        &self,
        from: u64,
        to: u64,
        columns: &[Option<&Readings>],
        function: Option<&str>,
    ) -> Row {
        let mut seen: Option<Option<&Arc<Configuration>>> = None;
        let (mut same_version, mut same_limits) = (true, true);
        if let Some(function) = function {
            for functions in (from..=to).filter_map(|tick| self.functions(tick)) {
                let now = functions.get(function);
                if let Some(before) = seen {
                    same_version &= before.map(|it| it.generation) == now.map(|it| it.generation);
                    same_limits &= before == now;
                }
                seen = Some(now);
            }
        }
        Row {
            from: from * TICK_SECONDS,
            to: to * TICK_SECONDS,
            generation: seen.flatten().map(|it| it.generation),
            configuration_changed: !(same_version && same_limits),
            values: columns
                .iter()
                .map(|column| self.value((*column)?, from, to, same_version))
                .collect(),
        }
    }

    fn value(&self, readings: &Readings, from: u64, to: u64, same_version: bool) -> Option<f64> {
        let at = |tick| self.functions(tick).map(|_| readings.values[slot(tick)]);
        let mut value = at(to)?;
        if readings.counter {
            value = increase(at(from)?, value).filter(|_| same_version)?;
        }
        value.is_finite().then_some(value)
    }

    /// The series with exactly these labels or, failing that, the only one that has them all.
    fn series(&self, name: &str, asked: &Labels) -> Result<Option<&Readings>, RowsError> {
        let Some(by_labels) = self.series.get(name) else {
            return Ok(None);
        };
        if let Some(exact) = by_labels.get(asked) {
            return Ok(Some(exact));
        }
        let has_all = |labels: &Labels| asked.iter().all(|(key, it)| labels.get(key) == Some(it));
        let candidates: Vec<_> = by_labels.iter().filter(|(it, _)| has_all(it)).collect();
        let Some((only, readings)) = candidates.first() else {
            return Ok(None);
        };
        // The only function must be named too, or the same request would fail with a second one.
        let unnamed = |label: &str| label == FUNCTION && !asked.contains_key(FUNCTION);
        if candidates.len() == 1 && !only.keys().any(|label| unnamed(label)) {
            return Ok(Some(readings));
        }
        let missing: BTreeSet<&str> = candidates
            .iter()
            .flat_map(|(labels, _)| labels.keys().map(String::as_str))
            .filter(|label| {
                unnamed(label) || {
                    let first = only.get(*label);
                    candidates.iter().any(|(it, _)| it.get(*label) != first)
                }
            })
            .collect();
        let missing = Vec::from_iter(missing).join(" or ");
        Err(RowsError::Ambiguous(format!(
            "{name} has more than one series: add {missing}"
        )))
    }
}

pub(crate) fn at(tick: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(tick * TICK_SECONDS)
}

fn slot(tick: u64) -> usize {
    (tick % SLOTS as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A multiple of 120 ticks, so every step used here starts on it.
    const T: u64 = 120_000;
    const F: &[(&str, &str)] = &[("function", "f")];
    const V1: Configuration = Configuration {
        generation: 1,
        backend: None,
        cpu_limit: Some(0.5),
        memory_limit_mib: Some(256),
        settings: String::new(),
    };

    #[derive(Default)]
    struct Fixture(MetricHistory);

    impl Fixture {
        fn record(&self, tick: u64, value: f64, counter: bool, configuration: Configuration) {
            let sample = Sample { value, counter };
            let samples = [(Series::new("calls_total", F), sample)].into();
            self.0
                .record(tick, samples, [("f".to_owned(), configuration)].into());
        }

        fn calls(&self, tick: u64, value: f64) {
            self.record(tick, value, true, V1);
        }

        fn gauges(&self, tick: u64, samples: &[(&[(&str, &str)], f64)]) {
            let samples = samples.iter().map(|(labels, value)| {
                let sample = Sample {
                    value: *value,
                    counter: false,
                };
                (Series::new("depth", labels), sample)
            });
            self.0
                .record(tick, samples.collect(), [("f".to_owned(), V1)].into());
        }

        fn ask(
            &self,
            name: &str,
            labels: &[(&str, &str)],
            period: u64,
            step: u64,
        ) -> Result<Vec<Row>, RowsError> {
            let names: Vec<_> = name.split(',').map(str::to_owned).collect();
            self.0
                .rows(&names, &Series::new("", labels).labels, period, step)
        }

        fn rows(&self, step: u64) -> Vec<Row> {
            self.ask("calls_total", F, 600, step).unwrap()
        }

        fn values(&self, step: u64) -> Vec<Option<f64>> {
            firsts(&self.rows(step))
        }
    }

    fn firsts(rows: &[Row]) -> Vec<Option<f64>> {
        rows.iter().map(|row| row.values[0]).collect()
    }

    #[test]
    fn a_counter_gives_its_increase_and_another_metric_its_last_reading() {
        let history = Fixture::default();
        history.calls(T, 10.0);
        history.calls(T + 1, 25.0);
        history.calls(T + 2, 25.0);
        assert_eq!(history.values(5), [Some(15.0), Some(0.0)]);

        history.gauges(T + 3, &[(&[], 4.0)]);
        history.gauges(T + 4, &[(&[], 3.0)]);
        let depth = history.ask("depth", &[], 600, 5).unwrap();
        assert_eq!(firsts(&depth).last(), Some(&Some(3.0)));
    }

    #[test]
    fn a_row_says_when_it_starts_and_ends() {
        let history = Fixture::default();
        history.calls(T, 1.0);
        history.calls(T + 3, 2.0);
        let row = Row {
            from: T * 5,
            to: T * 5 + 15,
            generation: Some(1),
            configuration_changed: false,
            values: vec![Some(1.0)],
        };
        assert_eq!(history.rows(15), [row]);
    }

    #[test]
    fn a_metric_never_written_is_unknown_not_zero() {
        let history = Fixture::default();
        history.calls(T, 1.0);
        history.calls(T + 1, 1.0);
        let rows = history.ask("calls_total,other_total", F, 600, 5).unwrap();
        assert_eq!(rows[0].values, [Some(0.0), None]);
    }

    #[test]
    fn an_increase_needs_only_the_two_ends_of_its_row() {
        let history = Fixture::default();
        for (after, value) in [
            (0, 10.0),
            (2, 14.0),
            (3, 16.0),
            (4, 17.0),
            (5, 18.0),
            (7, 30.0),
            (9, 40.0),
        ] {
            history.calls(T + after, value);
        }
        // One reading in the middle of the first row is missing, and one end of the other two.
        assert_eq!(history.values(15), [Some(6.0), None, None]);
    }

    #[test]
    fn values_of_two_versions_are_never_subtracted() {
        let history = Fixture::default();
        history.calls(T, 10.0);
        let second = Configuration {
            generation: 2,
            ..V1
        };
        history.record(T + 1, 500.0, true, second);
        let row = &history.rows(5)[0];
        assert_eq!(row.values, [None]);
        assert!(row.configuration_changed);
        assert_eq!(row.generation, Some(2));
    }

    #[test]
    fn a_function_missing_in_the_middle_is_another_one() {
        let history = Fixture::default();
        history.calls(T, 10.0);
        history.0.record(T + 1, HashMap::new(), HashMap::new());
        history.calls(T + 3, 50.0);
        let row = &history.rows(15)[0];
        assert_eq!(row.values, [None]);
        assert!(row.configuration_changed);
    }

    #[test]
    fn limits_changed_at_any_moment_are_reported_and_the_values_kept() {
        let history = Fixture::default();
        history.calls(T, 10.0);
        let resized = Configuration {
            cpu_limit: Some(2.0),
            ..V1
        };
        history.record(T + 1, 12.0, true, resized);
        history.calls(T + 3, 16.0);
        history.calls(T + 6, 20.0);
        assert_eq!(history.values(15), [Some(6.0), Some(4.0)]);
        let changed: Vec<_> = history
            .rows(15)
            .iter()
            .map(|it| it.configuration_changed)
            .collect();
        assert_eq!(changed, [true, false]);
    }

    #[test]
    fn a_new_image_is_a_change_even_if_the_function_is_the_same() {
        let history = Fixture::default();
        history.calls(T, 10.0);
        let updated = Configuration {
            settings: "image:2".to_owned(),
            ..V1
        };
        history.record(T + 1, 12.0, true, updated);
        let row = &history.rows(5)[0];
        assert!(row.configuration_changed);
        assert_eq!(row.values, [Some(2.0)]);
    }

    #[test]
    fn a_counter_that_goes_down_is_unknown() {
        let history = Fixture::default();
        history.calls(T, 10.0);
        history.calls(T + 1, 3.0);
        assert_eq!(history.values(5), [None]);
    }

    #[test]
    fn a_value_that_is_not_a_number_is_unknown() {
        let history = Fixture::default();
        for (after, value) in [(0, 1.0), (1, f64::NAN), (2, f64::INFINITY)] {
            history.record(T + after, value, false, V1);
        }
        assert_eq!(history.values(5), [None, None]);
    }

    #[test]
    fn the_clock_going_back_does_not_rewrite_the_past() {
        let history = Fixture::default();
        for (after, value) in [(0, 10.0), (1, 20.0), (1, 90.0), (0, 99.0), (2, 25.0)] {
            history.calls(T + after, value);
        }
        assert_eq!(history.values(5), [Some(10.0), Some(5.0)]);
    }

    /// Otherwise a clock corrected by an hour would stop the history for an hour.
    #[test]
    fn a_clock_set_back_beyond_the_history_starts_it_again() {
        let history = Fixture::default();
        for (tick, value) in [(T, 10.0), (T + 1, 20.0), (T - 120, 30.0), (T - 119, 37.0)] {
            history.calls(tick, value);
        }
        assert_eq!(history.values(5), [Some(7.0)]);
    }

    #[test]
    fn a_suspended_computer_leaves_unknown_rows() {
        let history = Fixture::default();
        for (after, value) in [(0, 10.0), (1, 20.0), (120, 30.0), (121, 40.0)] {
            history.calls(T + after, value);
        }
        let values = history.values(5);
        assert_eq!(values.len(), 120);
        assert_eq!(values[119], Some(10.0));
        assert!(values[..119].iter().all(Option::is_none));
    }

    #[test]
    fn rows_start_from_the_first_reading() {
        let history = Fixture::default();
        for tick in T..=T + 12 {
            history.calls(tick, tick as f64);
        }
        assert_eq!(history.rows(15).len(), 4);
        assert_eq!(history.ask("calls_total", F, 30, 15).unwrap().len(), 2);
    }

    #[test]
    fn the_longest_step_has_its_row_whatever_the_moment_it_is_asked() {
        let history = Fixture::default();
        for tick in T..=T + 120 + 119 {
            history.calls(tick, tick as f64);
        }
        assert_eq!(history.values(600), [Some(120.0)]);
        assert_eq!(history.rows(15).len(), 40);
    }

    #[test]
    fn beyond_the_limit_a_new_series_is_not_kept() {
        let history = Fixture::default();
        let one = Sample {
            value: 1.0,
            counter: true,
        };
        let functions = || HashMap::from([("f".to_owned(), V1)]);
        let many = (0..5000).map(|i| (Series::new("calls_total", &[("i", &i.to_string())]), one));
        assert_eq!(history.0.record(T, many.collect(), HashMap::new()), None);
        let late = || HashMap::from([(Series::new("late_total", F), one)]);
        let warning = history.0.record(T + 1, late(), functions()).unwrap();
        assert!(warning.contains("late_total"), "{warning}");
        assert_eq!(history.0.record(T + 2, late(), functions()), None);
        let asked = history.ask("late_total", F, 600, 5);
        assert!(matches!(asked, Err(RowsError::NoSeries(_))), "{asked:?}");

        // Ten minutes later the first series are gone, and there is room again.
        history.0.record(T + 120, late(), functions());
        assert!(!history.ask("late_total", F, 600, 5).unwrap().is_empty());
    }

    #[test]
    fn a_total_is_read_without_a_function() {
        let history = Fixture::default();
        history.gauges(T, &[(&[("function", "")], 7.0), (F, 2.0)]);
        history.gauges(T + 1, &[(&[("function", "")], 8.0), (F, 3.0)]);
        let total = history.ask("depth", &[], 600, 5).unwrap();
        assert_eq!(firsts(&total), [Some(8.0)]);
        assert_eq!(total[0].generation, None);
        let single = history.ask("depth", F, 600, 5).unwrap();
        assert_eq!(firsts(&single), [Some(3.0)]);
    }

    #[test]
    fn several_series_of_one_name_ask_for_the_label_that_tells_them_apart() {
        let history = Fixture::default();
        let sync = [("function", "f"), ("path", "sync")];
        let asynchronous = [("function", "f"), ("path", "async")];
        for tick in T..=T + 1 {
            history.gauges(tick, &[(&sync, tick as f64), (&asynchronous, 1.0)]);
        }
        let Err(RowsError::Ambiguous(message)) = history.ask("depth", F, 600, 5) else {
            panic!("two series match");
        };
        assert!(
            message.contains("depth") && message.contains("path"),
            "{message}"
        );
        assert!(!message.contains("function"), "{message}");
        let one = history.ask("depth", &sync, 600, 5).unwrap();
        assert_eq!(firsts(&one), [Some((T + 1) as f64)]);
    }

    /// Otherwise the same request would answer today and fail when a second function is
    /// registered.
    #[test]
    fn the_only_function_must_be_named_too() {
        let history = Fixture::default();
        history.calls(T, 1.0);
        let asked = history.ask("calls_total", &[], 600, 5);
        assert!(
            matches!(&asked, Err(RowsError::Ambiguous(it)) if it.contains("function")),
            "{asked:?}"
        );
    }

    #[test]
    fn labels_that_no_series_has_are_reported() {
        let history = Fixture::default();
        history.calls(T, 1.0);
        let labels = [("path", "sync"), ("function", "g")];
        let asked = history.ask("calls_total,depth", &labels, 600, 5);
        let message = "No reading of calls_total, depth with labels {function=g, path=sync}";
        assert_eq!(asked, Err(RowsError::NoSeries(message.to_owned())));
    }

    /// Values of the series `cpu` of `f`.
    fn cpu<T: Copy>(value: T) -> HashMap<Series, T> {
        [(Series::new("cpu", F), value)].into()
    }

    fn total(value: f64) -> HashMap<Series, Sample> {
        cpu(Sample {
            value,
            counter: true,
        })
    }

    impl Fixture {
        /// Of `cpu`, what is known of earlier ticks and the tick from which it is awaited.
        fn complete(&self, known: Option<(u64, f64)>, awaited: Option<u64>) {
            let known = known.map(|(tick, value)| (tick, total(value)));
            let known = known.into_iter().collect();
            let awaited = awaited.map(cpu).unwrap_or_default();
            assert_eq!(self.0.complete(known, awaited), None);
        }

        fn ends(&self, names: &str) -> Vec<u64> {
            let rows = self.ask(names, F, 600, 15).unwrap();
            rows.iter().map(|row| row.to / 5).collect()
        }
    }

    #[test]
    fn a_row_ends_before_a_tick_that_is_still_unknown() {
        let history = Fixture::default();
        for tick in [T, T + 3, T + 6] {
            history.complete(None, (tick >= T + 3).then_some(T + 3));
            history.calls(tick, 1.0);
        }
        assert_eq!(history.ends("calls_total"), [T + 3, T + 6]);
        assert!(history.ends("cpu").is_empty(), "the first value is awaited");
        assert!(history.ends("calls_total,cpu").is_empty());
    }

    /// Until its last value is there, the row to show is the one before, which starts a whole
    /// step earlier.
    #[test]
    fn the_longest_step_has_its_row_while_the_next_is_awaited() {
        let history = Fixture::default();
        for tick in T..=T + 245 {
            if tick >= T + 240 {
                history.complete(None, Some(T + 240));
            }
            let functions = [("f".to_owned(), V1)].into();
            history.0.record(tick, total(tick as f64), functions);
            if tick >= T + 120 {
                let rows = history.ask("cpu", F, 600, 600).unwrap();
                assert_eq!(firsts(&rows), [Some(120.0)], "tick {}", tick - T);
            }
        }
    }

    #[test]
    fn a_value_known_later_adds_rows_and_changes_none() {
        let history = Fixture::default();
        let mut seen: Vec<Row> = Vec::new();
        for i in 0..12 {
            let tick = T + 3 * i;
            // As the kubelet does: at each tick the one before becomes known.
            let known = i.checked_sub(1).map(|before| (tick - 3, before as f64));
            history.complete(known, Some(tick));
            history.calls(tick, i as f64);
            let rows = history.ask("calls_total,cpu", F, 600, 15).unwrap();
            assert_eq!(rows.len() as u64, i.saturating_sub(1));
            assert_eq!(rows[..seen.len()], seen);
            seen = rows;
        }
        assert!(seen.iter().all(|row| row.values == [Some(1.0), Some(1.0)]));
    }

    #[test]
    fn a_tick_given_up_is_unknown() {
        let history = Fixture::default();
        history.complete(None, Some(T));
        history.calls(T, 0.0);
        history.complete(None, Some(T + 3));
        history.calls(T + 3, 1.0);
        history.complete(Some((T + 3, 5.0)), None);
        history.calls(T + 6, 2.0);
        let rows = history.ask("cpu", F, 600, 15).unwrap();
        assert_eq!(firsts(&rows), [None, None]);
    }

    /// Someone may have read it already.
    #[test]
    fn a_tick_that_is_not_awaited_never_changes() {
        let history = Fixture::default();
        for (tick, value) in [(T, 1.0), (T + 3, 2.0)] {
            let functions = [("f".to_owned(), V1)].into();
            history.0.record(tick, total(value), functions);
        }
        history.complete(Some((T + 3, 9.0)), Some(T));
        let rows = history.ask("cpu", F, 600, 15).unwrap();
        assert_eq!(firsts(&rows), [Some(1.0)]);
    }

    #[test]
    fn a_value_for_a_tick_no_longer_kept_is_ignored() {
        let history = Fixture::default();
        history.complete(None, Some(T));
        history.calls(T, 0.0);
        history.calls(T + 246, 1.0);
        history.complete(Some((T, 9.0)), None);
        history.calls(T + 249, 2.0);
        let rows = history.ask("calls_total,cpu", F, 600, 15).unwrap();
        assert!(!rows.is_empty() && rows.iter().all(|row| row.values[1].is_none()));
    }

    /// Two hundred functions whose limits change at every tick would fill the memory with copies.
    #[test]
    fn a_change_of_one_function_copies_no_other() {
        let history = Fixture::default();
        for (tick, limit) in [(T, 1.0), (T + 1, 2.0)] {
            let f = Configuration {
                cpu_limit: Some(limit),
                ..V1
            };
            let functions = [("f".to_owned(), f), ("g".to_owned(), V1)];
            history.0.record(tick, HashMap::new(), functions.into());
        }
        let kept = history.0.kept();
        let shared = |name| {
            let at = |tick| &kept.functions(tick).unwrap()[name];
            Arc::ptr_eq(at(T), at(T + 1))
        };
        assert!(shared("g"));
        assert!(!shared("f"));
    }
}
