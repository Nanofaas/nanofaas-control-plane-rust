//! What Prometheus is shown and how it is written.

use nanofaas_core_api::metrics::{Family, Kind, Level};
use nanofaas_execution_runtime::timer::{BUCKET_LABELS, FINITE_BUCKETS, TimerSnapshot};
use std::collections::BTreeMap;
use std::fmt::{Display, Write};
use std::future::ready;
use std::pin::Pin;
use std::sync::Arc;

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

/// The profile and the `management.metrics.enable` settings.
#[derive(Clone, Copy)]
pub(crate) struct Selection<'a> {
    pub(crate) profile: Level,
    pub(crate) enable: &'a BTreeMap<String, bool>,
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

/// The text of one scrape. Sources write by name; what is not shown is dropped here.
#[derive(Default)]
pub(crate) struct Exposition {
    /// Declared families by name, `None` when hidden.
    families: BTreeMap<&'static str, Option<Shown>>,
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
    /// Accepts the families of one source and tells whether any of them is shown.
    fn declare(&mut self, families: &'static [Family], selection: Selection<'_>) -> bool {
        let mut any = false;
        for family in families {
            let (shared, functions) = (selection.shows(family), selection.shows_functions(family));
            let shown = (shared || functions).then(|| Shown {
                family,
                histogram: selection.histogram(family),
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

    fn shown(&mut self, name: &str, labels: &[(&str, &str)]) -> Option<&mut Shown> {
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
        shown.then_some(family)
    }

    pub(crate) fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: impl Display) {
        if let Some(shown) = self.shown(name, labels) {
            labeled_sample(&mut shown.samples, name, labels, value);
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
        let Some(shown) = self.shown(name, labels) else {
            return;
        };
        labeled_sample(&mut shown.samples, &format!("{name}_count"), labels, count);
        labeled_sample(&mut shown.samples, &format!("{name}_sum"), labels, sum);
        if let Some(max) = max {
            labeled_sample(&mut shown.maxima, &format!("{name}_max"), labels, max);
        }
    }

    pub(crate) fn timer(&mut self, name: &str, labels: &[(&str, &str)], timer: &TimerSnapshot) {
        if let Some(shown) = self.shown(name, labels)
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

pub(crate) fn emit_timer_family(output: &mut String, name: &str, help: &str, histogram: bool) {
    writeln!(
        output,
        "# HELP {name} {help}\n# TYPE {name} {}",
        if histogram { "histogram" } else { "summary" }
    )
    .expect("writing to a String cannot fail");
    writeln!(output, "# TYPE {name}_max gauge").expect("writing to a String cannot fail");
}

pub(crate) fn render_timer_series(
    output: &mut String,
    name: &str,
    labels: &[(&str, &str)],
    snapshot: &TimerSnapshot,
    histogram: bool,
) {
    if histogram {
        if let Some(buckets) = &snapshot.buckets {
            let mut cumulative = 0u64;
            for index in 0..FINITE_BUCKETS {
                cumulative = cumulative.saturating_add(buckets[index]);
                bucket_sample(output, name, labels, BUCKET_LABELS[index], cumulative);
            }
        }
        bucket_sample(output, name, labels, "+Inf", snapshot.count);
    }
    labeled_sample(output, &format!("{name}_count"), labels, snapshot.count);
    labeled_sample(
        output,
        &format!("{name}_sum"),
        labels,
        snapshot.sum_seconds(),
    );
    labeled_sample(
        output,
        &format!("{name}_max"),
        labels,
        snapshot.max_seconds(),
    );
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

pub(crate) fn labeled_header(output: &mut String, name: &str, help: &str, kind: &str) {
    writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}")
        .expect("writing to a String cannot fail");
}

pub(crate) fn labeled_sample(
    output: &mut String,
    name: &str,
    labels: &[(&str, &str)],
    value: impl Display,
) {
    if labels.is_empty() {
        writeln!(output, "{name} {value}").expect("writing to a String cannot fail");
        return;
    }
    write!(output, "{name}{{").expect("writing to a String cannot fail");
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
        }
        .shows(family(name))
    }

    fn shown_per_function(profile: Level, name: &str) -> bool {
        let enable = BTreeMap::new();
        Selection {
            profile,
            enable: &enable,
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
                enable: &enable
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
}
