//! Shared Prometheus text formatting for management scrapes.

use nanofaas_execution_runtime::timer::{BUCKET_LABELS, FINITE_BUCKETS, TimerSnapshot};
use std::fmt::Write;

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
    value: impl std::fmt::Display,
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
