//! Process-wide count of written log events, exported as `logback_events_total`.
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

const LABELS: [&str; 5] = ["trace", "debug", "info", "warn", "error"];
static WRITTEN: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];

pub fn record(level: Level) {
    WRITTEN[level as usize].fetch_add(1, Ordering::Relaxed);
}

/// Writes one diagnostic line to stderr and counts it.
pub fn stderr(level: Level, message: std::fmt::Arguments<'_>) {
    record(level);
    eprintln!("{message}");
}

pub fn counts() -> [(&'static str, u64); 5] {
    std::array::from_fn(|index| (LABELS[index], WRITTEN[index].load(Ordering::Relaxed)))
}
