//! Replica status reads under the names of Java's replica snapshot.
//!
//! Java caches observations and refreshes them on two executors. Rust reads the
//! provider directly, so each family describes those reads: `periodic` for the
//! autoscaler and concurrency governor, `freshness` for an API request.

use crate::prometheus::{Collecting, Exposition, MetricSource, collected};
use crate::registry::Registry;
use nanofaas_core_api::metrics::Family;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadPath {
    Periodic,
    Freshness,
}

#[derive(Default)]
struct PathStats {
    queued: AtomicUsize,
    active: AtomicUsize,
    failed: AtomicU64,
    completed: AtomicU64,
    nanos: AtomicU64,
}

#[derive(Default)]
pub(crate) struct ReplicaReads {
    periodic: PathStats,
    freshness: PathStats,
    /// Generation and time of the last successful read of each function.
    observed: Mutex<HashMap<String, (u64, Instant)>>,
}

/// One read in progress. A dropped (timed-out) read counts as failed.
pub(crate) struct Read<'a> {
    stats: &'a PathStats,
    started: Instant,
    succeeded: bool,
}

impl Drop for Read<'_> {
    fn drop(&mut self) {
        let nanos = u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.stats.active.fetch_sub(1, Ordering::Relaxed);
        self.stats.completed.fetch_add(1, Ordering::Relaxed);
        self.stats.nanos.fetch_add(nanos, Ordering::Relaxed);
        if !self.succeeded {
            self.stats.failed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl ReplicaReads {
    fn stats(&self, path: ReadPath) -> &PathStats {
        match path {
            ReadPath::Periodic => &self.periodic,
            ReadPath::Freshness => &self.freshness,
        }
    }

    pub(crate) fn begin(&self, path: ReadPath) -> Read<'_> {
        let stats = self.stats(path);
        stats.active.fetch_add(1, Ordering::Relaxed);
        Read {
            stats,
            started: Instant::now(),
            succeeded: false,
        }
    }

    pub(crate) fn succeed(&self, mut read: Read<'_>, function: &str, generation: u64) {
        read.succeeded = true;
        let mut observed = self
            .observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let seen = (generation, Instant::now());
        match observed.get_mut(function) {
            Some(entry) => *entry = seen,
            None => {
                observed.insert(function.to_owned(), seen);
            }
        }
    }

    /// Autoscaler targets waiting for one of its bounded probe slots.
    #[cfg(feature = "autoscaler")]
    pub(crate) fn set_waiting(&self, targets: usize) {
        self.periodic.queued.store(targets, Ordering::Relaxed);
    }

    /// Forgets functions that are gone or replaced, then reports the rest.
    fn write(&self, out: &mut Exposition, current: impl Fn(&str, u64) -> bool) {
        let (entries, age) = {
            let mut observed = self
                .observed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            observed.retain(|function, (generation, _)| current(function, *generation));
            let oldest = observed.values().map(|(_, at)| *at).min();
            (
                observed.len(),
                oldest.map_or(0.0, |at| at.elapsed().as_secs_f64()),
            )
        };
        out.sample("replica_snapshot_entries", &[], entries);
        out.sample("replica_snapshot_observation_age_seconds_max", &[], age);
        for (path, stats) in [("freshness", &self.freshness), ("periodic", &self.periodic)] {
            let labels = [("path", path)];
            let queued = stats.queued.load(Ordering::Relaxed);
            let active = stats.active.load(Ordering::Relaxed);
            let failed = stats.failed.load(Ordering::Relaxed);
            let completed = stats.completed.load(Ordering::Relaxed);
            let seconds = stats.nanos.load(Ordering::Relaxed) as f64 / 1e9;
            out.sample("replica_snapshot_refresh_queue_depth", &labels, queued);
            out.sample("replica_snapshot_refresh_active", &labels, active);
            // Waiting targets are unbounded here: no read is ever refused.
            out.sample("replica_snapshot_refresh_rejected_total", &labels, 0);
            out.sample("replica_snapshot_refresh_failed_total", &labels, failed);
            out.summary(
                "replica_snapshot_refresh_seconds",
                &labels,
                completed,
                seconds,
                None,
            );
        }
    }
}

pub(crate) struct ReplicaMetrics {
    pub(crate) reads: Arc<ReplicaReads>,
    pub(crate) registry: Arc<Mutex<Registry>>,
}

const FAMILIES: &[Family] = &[
    Family::gauge(
        "replica_snapshot_entries",
        "Functions with an observed replica status.",
    ),
    Family::gauge(
        "replica_snapshot_observation_age_seconds_max",
        "Age of the oldest last replica observation.",
    ),
    Family::gauge(
        "replica_snapshot_refresh_queue_depth",
        "Replica reads waiting for a probe slot.",
    ),
    Family::gauge(
        "replica_snapshot_refresh_active",
        "Replica reads in progress.",
    ),
    Family::counter(
        "replica_snapshot_refresh_rejected_total",
        "Replica reads refused by a full queue.",
    ),
    Family::counter(
        "replica_snapshot_refresh_failed_total",
        "Replica reads that failed or timed out.",
    ),
    Family::summary(
        "replica_snapshot_refresh_seconds",
        "Time spent reading replica status.",
    ),
];

impl MetricSource for ReplicaMetrics {
    fn families(&self) -> &'static [Family] {
        FAMILIES
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        self.reads.write(out, |function, generation| {
            let registry = self
                .registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            registry.generation(function) == Some(generation)
        });
        collected()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prometheus::written;
    use nanofaas_core_api::metrics::Level;

    #[test]
    fn reads_are_counted_by_path_and_forgotten_with_their_function() {
        let reads = ReplicaReads::default();
        reads.succeed(reads.begin(ReadPath::Periodic), "echo", 1);
        drop(reads.begin(ReadPath::Freshness));
        let pending = reads.begin(ReadPath::Periodic);
        let text = written(FAMILIES, Level::Basic, |out| reads.write(out, |_, _| true));
        for line in [
            "replica_snapshot_entries 1",
            "replica_snapshot_refresh_active{path=\"periodic\"} 1",
            "replica_snapshot_refresh_failed_total{path=\"freshness\"} 1",
            "replica_snapshot_refresh_failed_total{path=\"periodic\"} 0",
            "replica_snapshot_refresh_seconds_count{path=\"periodic\"} 1",
        ] {
            assert!(text.lines().any(|found| found == line), "{line}\n{text}");
        }
        drop(pending);
        let text = written(FAMILIES, Level::Basic, |out| {
            reads.write(out, |_, generation| generation == 2);
        });
        assert!(
            text.contains("replica_snapshot_entries 0\n"),
            "a replaced generation"
        );
        assert!(text.contains("replica_snapshot_observation_age_seconds_max 0\n"));
    }
}
