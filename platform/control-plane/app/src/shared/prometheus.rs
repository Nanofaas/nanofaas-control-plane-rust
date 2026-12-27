//! What Prometheus is shown and how it is written, and the same metrics read as values.

use nanofaas_core_api::metrics::{Family, Kind, Level};
use nanofaas_execution_runtime::timer::{BUCKET_LABELS, FINITE_BUCKETS, TimerSnapshot};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{Display, Write};
use std::future::ready;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};

/// A component that writes metrics.
pub(crate) trait MetricSource: Send + Sync {
    /// Everything the source may write. When none of it is shown, nothing is collected.
    fn families(&self) -> &'static [Family];

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a>;
}

pub(crate) type Collecting<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// What a source with nothing to wait for returns.
pub(crate) fn collected<'a>() -> Collecting<'a> {
    Box::pin(ready(()))
}

/// Asks every source for the metrics the selection shows.
pub(crate) async fn expose(sources: &[Arc<dyn MetricSource>], selection: Selection<'_>) -> String {
    let mut out = Exposition::default();
    for source in sources {
        if out.declare(source.families(), selection) {
            source.collect(&mut out).await;
        }
    }
    out.finish()
}

pub(crate) type Labels = BTreeMap<String, String>;

/// One time series, under the name Prometheus is given.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Series {
    pub(crate) name: String,
    pub(crate) labels: Labels,
}

impl Series {
    /// An empty label is no label.
    pub(crate) fn new(name: impl Into<String>, labels: &[(&str, &str)]) -> Self {
        let given = labels.iter().filter(|(_, value)| !value.is_empty());
        Self {
            name: name.into(),
            labels: given.map(|(k, v)| ((*k).into(), (*v).into())).collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Sample {
    pub(crate) value: f64,
    pub(crate) counter: bool,
}

/// Reads the metrics with these names, shown or not. Sources that write none of them are
/// not asked, and what one says after `limit` is left out.
pub(crate) async fn read(
    sources: &[Arc<dyn MetricSource>],
    names: &BTreeSet<String>,
    limit: Duration,
) -> HashMap<Series, Sample> {
    let deadline = Instant::now() + limit;
    let mut readings = JoinSet::new();
    for source in sources {
        let mut out = Exposition {
            read: Some(HashMap::new()),
            ..Exposition::default()
        };
        if out.declare_read(source.families(), names) {
            // Each waits on its own: a slow one takes no time from the others.
            let source = Arc::clone(source);
            readings.spawn(async move {
                source.collect(&mut out).await;
                out.read
            });
        }
    }
    let mut values = HashMap::new();
    while Instant::now() < deadline
        && let Ok(Some(read)) = timeout_at(deadline, readings.join_next()).await
    {
        values.extend(read.into_iter().flatten().flatten());
    }
    values.retain(|series, _| names.contains(&series.name));
    values
}

/// Whether one of these names is written by the family.
fn writes(family: &Family, names: &BTreeSet<String>) -> bool {
    names
        .iter()
        .any(|name| match name.strip_prefix(family.name) {
            Some("") => family.kind != Kind::Summary,
            Some("_count" | "_sum" | "_max") => family.kind == Kind::Summary,
            _ => false,
        })
}

/// The profile, the `management.metrics.enable` settings and the metrics to keep.
#[derive(Clone, Copy)]
pub(crate) struct Selection<'a> {
    pub(crate) profile: Level,
    pub(crate) enable: &'a BTreeMap<String, bool>,
    pub(crate) keep: &'a BTreeSet<String>,
}

impl Selection<'_> {
    /// Whether Prometheus is shown the metric. A setting that names it or its group wins
    /// over the profile; `all` says nothing about one metric, so it can only hide the rest.
    pub(crate) fn shows(self, family: &Family) -> bool {
        self.shows_from(family, family.level)
    }

    /// Whether Prometheus is shown the series of single functions.
    pub(crate) fn shows_functions(self, family: &Family) -> bool {
        self.shows_from(family, family.per_function.unwrap_or(family.level))
    }

    /// Whether the history keeps the metric, which Prometheus may not be shown.
    pub(crate) fn keeps(self, family: &Family) -> bool {
        writes(family, self.keep)
    }

    pub(crate) fn histogram(self, family: &Family) -> bool {
        family
            .histogram_from
            .is_some_and(|level| level <= self.profile)
    }

    fn shows_from(self, family: &Family, level: Level) -> bool {
        let mut group = family.meter;
        loop {
            if let Some(&chosen) = self.enable.get(group) {
                return chosen;
            }
            match group.rsplit_once('.') {
                Some((parent, _)) => group = parent,
                None => break,
            }
        }
        level <= self.profile && self.enable.get("all") != Some(&false)
    }
}

/// The text of one scrape, or the values of one reading. Sources write by name; what is not
/// shown is dropped here.
#[derive(Default)]
pub(crate) struct Exposition {
    /// Declared families by name, `None` when hidden.
    families: BTreeMap<&'static str, Option<Shown>>,
    /// The values, when they are read instead of written as text.
    read: Option<HashMap<Series, Sample>>,
}

struct Shown {
    family: &'static Family,
    histogram: bool,
    shared: bool,
    functions: bool,
    samples: String,
    maxima: String,
}

impl Exposition {
    /// Whether Prometheus asks, and not the history. A value measured since the previous
    /// question must tell the two apart.
    pub(crate) fn is_scrape(&self) -> bool {
        self.read.is_none()
    }

    /// Accepts the families of one source and tells whether any of them is shown.
    fn declare(&mut self, families: &'static [Family], selection: Selection<'_>) -> bool {
        self.accept(families, |family| {
            (
                selection.shows(family),
                selection.shows_functions(family),
                selection.histogram(family),
            )
        })
    }

    fn declare_read(&mut self, families: &'static [Family], names: &BTreeSet<String>) -> bool {
        self.accept(families, |family| {
            let asked = writes(family, names);
            (asked, asked, false)
        })
    }

    /// `choose` tells whether to take the shared series, those of functions and the buckets.
    fn accept(
        &mut self,
        families: &'static [Family],
        choose: impl Fn(&Family) -> (bool, bool, bool),
    ) -> bool {
        let mut any = false;
        for family in families {
            let (shared, functions, histogram) = choose(family);
            let shown = (shared || functions).then(|| Shown {
                family,
                histogram,
                shared,
                functions,
                samples: String::new(),
                maxima: String::new(),
            });
            any |= shown.is_some();
            let other = self.families.insert(family.name, shown);
            debug_assert!(other.is_none(), "{} is written by two sources", family.name);
        }
        any
    }

    /// Whether the series of single functions are shown for any of these families. A source
    /// asks before it walks the functions.
    #[cfg(any(test, feature = "sync-queue", feature = "autoscaler"))]
    pub(crate) fn shows_functions(&self, names: &[&str]) -> bool {
        names.iter().any(|name| {
            let family = self.families.get(name);
            debug_assert!(family.is_some(), "{name} is not declared");
            matches!(family, Some(Some(shown)) if shown.functions)
        })
    }

    fn shown(&mut self, name: &str, labels: &[(&str, &str)]) -> Option<Output<'_>> {
        let family = self.families.get_mut(name);
        debug_assert!(family.is_some(), "{name} is not declared");
        let family = family?.as_mut()?;
        let function = labels
            .iter()
            .any(|(key, value)| *key == "function" && !value.is_empty());
        let shown = if function {
            family.functions
        } else {
            family.shared
        };
        shown.then_some(Output {
            shown: family,
            read: self.read.as_mut(),
        })
    }

    pub(crate) fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: impl Display) {
        if let Some(mut out) = self.shown(name, labels) {
            out.write("", labels, value);
        }
    }

    pub(crate) fn summary<V: Display>(
        &mut self,
        name: &str,
        labels: &[(&str, &str)],
        count: u64,
        sum: V,
        max: Option<V>,
    ) {
        let Some(mut out) = self.shown(name, labels) else {
            return;
        };
        out.write("_count", labels, count);
        out.write("_sum", labels, sum);
        if let Some(max) = max {
            out.write(MAX, labels, max);
        }
    }

    pub(crate) fn timer(&mut self, name: &str, labels: &[(&str, &str)], timer: &TimerSnapshot) {
        if let Some(Output { shown, .. }) = self.shown(name, labels)
            && shown.histogram
        {
            if let Some(buckets) = &timer.buckets {
                let mut cumulative = 0u64;
                for index in 0..FINITE_BUCKETS {
                    cumulative = cumulative.saturating_add(buckets[index]);
                    let boundary = BUCKET_LABELS[index];
                    bucket_sample(&mut shown.samples, name, labels, boundary, cumulative);
                }
            }
            bucket_sample(&mut shown.samples, name, labels, "+Inf", timer.count);
        }
        let max = Some(timer.max_seconds());
        self.summary(name, labels, timer.count, timer.sum_seconds(), max);
    }

    fn finish(self) -> String {
        let mut output = String::new();
        for (name, shown) in self.families {
            let Some(shown) = shown.filter(|shown| !shown.samples.is_empty()) else {
                continue;
            };
            let kind = match shown.family.kind {
                Kind::Counter => "counter",
                Kind::Gauge => "gauge",
                Kind::Summary if shown.histogram => "histogram",
                Kind::Summary => "summary",
            };
            labeled_header(&mut output, name, shown.family.help, kind);
            output.push_str(&shown.samples);
            if !shown.maxima.is_empty() {
                writeln!(output, "# TYPE {name}_max gauge")
                    .expect("writing to a String cannot fail");
                output.push_str(&shown.maxima);
            }
        }
        output
    }
}

const MAX: &str = "_max";

/// Where the samples of one family go.
struct Output<'a> {
    shown: &'a mut Shown,
    read: Option<&'a mut HashMap<Series, Sample>>,
}

impl Output<'_> {
    fn write(&mut self, suffix: &str, labels: &[(&str, &str)], value: impl Display) {
        let family = self.shown.family;
        if let Some(read) = &mut self.read {
            let counter = match family.kind {
                Kind::Counter => true,
                Kind::Gauge => false,
                Kind::Summary => suffix != MAX,
            };
            // Prometheus gets the same digits, so both see the same number.
            let value = value.to_string().parse().unwrap_or(f64::NAN);
            let series = Series::new(format!("{}{suffix}", family.name), labels);
            read.insert(series, Sample { value, counter });
            return;
        }
        let text = if suffix == MAX {
            &mut self.shown.maxima
        } else {
            &mut self.shown.samples
        };
        labeled_sample(text, family.name, suffix, labels, value);
    }
}

/// Writes one bucket sample without allocating a temporary label vector.
fn bucket_sample(output: &mut String, name: &str, labels: &[(&str, &str)], le: &str, value: u64) {
    write!(output, "{name}_bucket{{").expect("writing to a String cannot fail");
    for (key, label) in labels {
        write!(output, "{key}=\"{}\",", escape_label(label))
            .expect("writing to a String cannot fail");
    }
    writeln!(output, "le=\"{le}\"}} {value}").expect("writing to a String cannot fail");
}

fn labeled_header(output: &mut String, name: &str, help: &str, kind: &str) {
    writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}")
        .expect("writing to a String cannot fail");
}

fn labeled_sample(
    output: &mut String,
    name: &str,
    suffix: &str,
    labels: &[(&str, &str)],
    value: impl Display,
) {
    if labels.is_empty() {
        writeln!(output, "{name}{suffix} {value}").expect("writing to a String cannot fail");
        return;
    }
    write!(output, "{name}{suffix}{{").expect("writing to a String cannot fail");
    for (index, (key, label)) in labels.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        write!(output, "{key}=\"{}\"", escape_label(label))
            .expect("writing to a String cannot fail");
    }
    writeln!(output, "}} {value}").expect("writing to a String cannot fail");
}

fn escape_label(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            other => escaped.push(other),
        }
    }
    escaped
}

/// The text one source writes under a profile.
#[cfg(test)]
pub(crate) fn written(
    families: &'static [Family],
    profile: Level,
    write: impl FnOnce(&mut Exposition),
) -> String {
    let mut out = Exposition::default();
    let enable = BTreeMap::new();
    out.declare(
        families,
        Selection {
            profile,
            enable: &enable,
            keep: &BTreeSet::new(),
        },
    );
    write(&mut out);
    out.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAMILIES: &[Family] = &[
        Family::counter("calls_total", "Calls."),
        Family::summary("latency_seconds", "Latency.")
            .meter("latency")
            .histogram_from(Level::Advanced),
        Family::gauge("target", "Target.").level(Level::Advanced),
        Family::gauge("waiters", "Waiters.").level(Level::Soak),
        Family::gauge("sync_queue_depth", "Depth.").per_function(Level::Advanced),
        Family::gauge("process_cpu_usage", "Load.").meter("process.cpu.usage"),
        Family::gauge("process_uptime_seconds", "Uptime.").meter("process.uptime"),
    ];
    const PROFILES: [Level; 3] = [Level::Basic, Level::Advanced, Level::Soak];

    fn family(name: &str) -> &'static Family {
        FAMILIES.iter().find(|family| family.name == name).unwrap()
    }

    fn settings(enable: &[(&str, bool)]) -> BTreeMap<String, bool> {
        enable
            .iter()
            .map(|(name, on)| ((*name).to_owned(), *on))
            .collect()
    }

    fn shown(profile: Level, enable: &[(&str, bool)], name: &str) -> bool {
        let enable = settings(enable);
        Selection {
            profile,
            enable: &enable,
            keep: &BTreeSet::new(),
        }
        .shows(family(name))
    }

    fn shown_per_function(profile: Level, name: &str) -> bool {
        let enable = BTreeMap::new();
        Selection {
            profile,
            enable: &enable,
            keep: &BTreeSet::new(),
        }
        .shows_functions(family(name))
    }

    #[test]
    fn a_profile_shows_its_own_level_and_the_ones_below() {
        for (name, expected) in [
            ("calls_total", [true, true, true]),
            ("target", [false, true, true]),
            ("waiters", [false, false, true]),
        ] {
            assert_eq!(
                PROFILES.map(|profile| shown(profile, &[], name)),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn an_explicit_setting_wins_over_every_profile() {
        for profile in PROFILES {
            let enable = [("calls_total", false), ("waiters", true)];
            assert!(!shown(profile, &enable, "calls_total"));
            assert!(shown(profile, &enable, "waiters"));
        }
    }

    #[test]
    fn a_group_covers_its_dotted_names_only() {
        let enable = [
            ("process", false),
            ("process.cpu", true),
            ("sync_queue", false),
        ];
        assert!(!shown(Level::Basic, &enable, "process_uptime_seconds"));
        assert!(shown(Level::Basic, &enable, "process_cpu_usage"));
        assert!(shown(Level::Basic, &enable, "sync_queue_depth"));
        // The name to use is the meter's, not the exported one.
        assert!(!shown(
            Level::Basic,
            &[("latency", false)],
            "latency_seconds"
        ));
        assert!(shown(
            Level::Basic,
            &[("latency_seconds", false)],
            "latency_seconds"
        ));
    }

    #[test]
    fn the_series_of_one_function_may_have_their_own_level() {
        assert!(shown(Level::Basic, &[], "sync_queue_depth"));
        assert!(!shown_per_function(Level::Basic, "sync_queue_depth"));
        assert!(shown_per_function(Level::Advanced, "sync_queue_depth"));
        // Without a level of their own, they follow the metric.
        assert!(shown_per_function(Level::Basic, "calls_total"));
    }

    #[test]
    fn a_source_can_skip_the_functions_nobody_is_shown() {
        for (profile, expected) in [(Level::Basic, false), (Level::Advanced, true)] {
            let mut out = Exposition::default();
            let enable = BTreeMap::new();
            out.declare(
                FAMILIES,
                Selection {
                    profile,
                    enable: &enable,
                    keep: &BTreeSet::new(),
                },
            );
            assert_eq!(
                out.shows_functions(&["sync_queue_depth", "target"]),
                expected
            );
            assert!(out.shows_functions(&["target", "calls_total"]));
        }
    }

    #[test]
    fn all_is_not_a_choice_about_one_metric() {
        assert!(!shown(Level::Basic, &[("all", true)], "target"));
        let none = [("all", false), ("target", true)];
        assert!(!shown(Level::Advanced, &none, "calls_total"));
        assert!(shown(Level::Advanced, &none, "target"));
    }

    #[test]
    fn histograms_follow_the_profile_and_not_the_switch() {
        let on = settings(&[("latency", true)]);
        let histogram = |profile, name| {
            Selection {
                profile,
                enable: &on,
                keep: &BTreeSet::new(),
            }
            .histogram(family(name))
        };
        assert!(!histogram(Level::Basic, "latency_seconds"));
        assert!(histogram(Level::Advanced, "latency_seconds"));
        assert!(histogram(Level::Soak, "latency_seconds"));
        assert!(!histogram(Level::Soak, "calls_total"));
    }

    fn sampled(profile: Level, enable: &[(&str, bool)]) -> String {
        let enable = settings(enable);
        let mut out = Exposition::default();
        assert!(out.declare(
            FAMILIES,
            Selection {
                profile,
                enable: &enable,
                keep: &BTreeSet::new(),
            }
        ));
        let latency = TimerSnapshot {
            count: 2,
            sum_nanos: 3_000_000_000,
            max_nanos: 2_000_000_000,
            buckets: None,
        };
        for function in ["a", "b\""] {
            let labels = [("function", function)];
            out.timer("latency_seconds", &labels, &latency);
            out.sample("sync_queue_depth", &labels, 1);
            out.sample("target", &labels, 5);
        }
        out.sample("sync_queue_depth", &[("function", "")], 2);
        out.finish()
    }

    #[test]
    fn a_hidden_metric_leaves_neither_header_nor_series() {
        assert_eq!(
            sampled(Level::Basic, &[]),
            "# HELP latency_seconds Latency.\n\
             # TYPE latency_seconds summary\n\
             latency_seconds_count{function=\"a\"} 2\n\
             latency_seconds_sum{function=\"a\"} 3\n\
             latency_seconds_count{function=\"b\\\"\"} 2\n\
             latency_seconds_sum{function=\"b\\\"\"} 3\n\
             # TYPE latency_seconds_max gauge\n\
             latency_seconds_max{function=\"a\"} 2\n\
             latency_seconds_max{function=\"b\\\"\"} 2\n\
             # HELP sync_queue_depth Depth.\n\
             # TYPE sync_queue_depth gauge\n\
             sync_queue_depth{function=\"\"} 2\n"
        );
        let hidden = sampled(Level::Advanced, &[("latency", false)]);
        assert!(!hidden.contains("latency"), "{hidden}");
        assert!(hidden.contains("sync_queue_depth{function=\"a\"} 1\n"));
        assert!(hidden.contains("target{function=\"a\"} 5\n"));
    }

    #[test]
    #[should_panic(expected = "calls_total is written by two sources")]
    fn two_sources_must_not_write_the_same_metric() {
        const OTHER: &[Family] = &[Family::gauge("calls_total", "Other.").level(Level::Soak)];
        let enable = BTreeMap::new();
        let selection = Selection {
            profile: Level::Basic,
            enable: &enable,
            keep: &BTreeSet::new(),
        };
        let mut out = Exposition::default();
        out.declare(FAMILIES, selection);
        out.declare(OTHER, selection);
    }

    #[test]
    #[should_panic(expected = "unknown is not declared")]
    fn a_source_must_declare_what_it_writes() {
        Exposition::default().sample("unknown", &[], 1);
    }

    struct Fixed(&'static [Family], std::sync::atomic::AtomicU64);

    impl MetricSource for Fixed {
        fn families(&self) -> &'static [Family] {
            self.0
        }

        fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            for family in self.0 {
                let labels = [("function", "f")];
                match family.kind {
                    Kind::Summary => {
                        let timer = TimerSnapshot {
                            count: 2,
                            sum_nanos: 3_500_000_000,
                            max_nanos: 2_000_000_000,
                            buckets: None,
                        };
                        out.timer(family.name, &labels, &timer);
                    }
                    _ => out.sample(family.name, &labels, 7),
                }
            }
            out.shows_functions(&[self.0[0].name]);
            collected()
        }
    }

    #[tokio::test]
    async fn chosen_metrics_are_read_under_the_names_prometheus_gets() {
        const OTHERS: &[Family] = &[Family::gauge("jvm_memory", "Memory.")];
        let asked = Arc::new(Fixed(FAMILIES, 0.into()));
        let other = Arc::new(Fixed(OTHERS, 0.into()));
        let names = |names: &[&str]| names.iter().map(|it| (*it).to_owned()).collect();
        let read = read(
            &[Arc::clone(&asked) as _, Arc::clone(&other) as _],
            &names(&[
                "calls_total",
                "latency_seconds_sum",
                "latency_seconds_max",
                "latency_seconds",
                "target",
            ]),
            Duration::from_secs(1),
        )
        .await;
        let series = |name| Series::new(name, &[("function", "f")]);
        let sample = |value, counter| Sample { value, counter };
        // The profile hides `target` from Prometheus and the history reads it all the same.
        let expected = [
            (series("calls_total"), sample(7.0, true)),
            (series("latency_seconds_sum"), sample(3.5, true)),
            (series("latency_seconds_max"), sample(2.0, false)),
            (series("target"), sample(7.0, false)),
        ];
        assert_eq!(read, expected.into());
        let times = |source: &Fixed| source.1.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!((times(&asked), times(&other)), (1, 0));
    }

    #[test]
    fn a_hidden_metric_to_keep_is_recorded() {
        let (enable, keep) = (BTreeMap::new(), ["target".to_owned()].into());
        let selection = Selection {
            profile: Level::Basic,
            enable: &enable,
            keep: &keep,
        };
        assert!(!selection.shows(family("target")));
        assert!(selection.keeps(family("target")));
        assert!(!selection.keeps(family("waiters")));
    }
}
