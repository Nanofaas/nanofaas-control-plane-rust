//! Replica status reads under the names of Java's replica snapshot.
//!
//! Java caches observations and refreshes them on two executors. Rust reads the
//! provider directly, so each family describes those reads: `periodic` for the
//! autoscaler and concurrency governor, `freshness` for an API request.

use crate::prometheus::{labeled_header, labeled_sample};
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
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
    pub(crate) fn render(&self, output: &mut String, current: impl Fn(&str, u64) -> bool) {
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
        let name = "replica_snapshot_entries";
        labeled_header(
            output,
            name,
            "Functions with an observed replica status.",
            "gauge",
        );
        labeled_sample(output, name, &[], entries);
        let name = "replica_snapshot_observation_age_seconds_max";
        labeled_header(
            output,
            name,
            "Age of the oldest last replica observation.",
            "gauge",
        );
        labeled_sample(output, name, &[], age);

        type Pick = fn(&PathStats) -> u64;
        let families: [(&str, &str, &str, Pick); 4] = [
            (
                "replica_snapshot_refresh_queue_depth",
                "Replica reads waiting for a probe slot.",
                "gauge",
                |stats| stats.queued.load(Ordering::Relaxed) as u64,
            ),
            (
                "replica_snapshot_refresh_active",
                "Replica reads in progress.",
                "gauge",
                |stats| stats.active.load(Ordering::Relaxed) as u64,
            ),
            (
                // Waiting targets are unbounded here: no read is ever refused.
                "replica_snapshot_refresh_rejected_total",
                "Replica reads refused by a full queue.",
                "counter",
                |_| 0,
            ),
            (
                "replica_snapshot_refresh_failed_total",
                "Replica reads that failed or timed out.",
                "counter",
                |stats| stats.failed.load(Ordering::Relaxed),
            ),
        ];
        let paths = [("freshness", &self.freshness), ("periodic", &self.periodic)];
        for (name, help, kind, pick) in families {
            labeled_header(output, name, help, kind);
            for (path, stats) in paths {
                labeled_sample(output, name, &[("path", path)], pick(stats));
            }
        }
        let name = "replica_snapshot_refresh_seconds";
        labeled_header(
            output,
            name,
            "Time spent reading replica status.",
            "summary",
        );
        for (path, stats) in paths {
            let labels = [("path", path)];
            let completed = stats.completed.load(Ordering::Relaxed);
            let seconds = stats.nanos.load(Ordering::Relaxed) as f64 / 1e9;
            labeled_sample(output, &format!("{name}_count"), &labels, completed);
            labeled_sample(output, &format!("{name}_sum"), &labels, seconds);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_are_counted_by_path_and_forgotten_with_their_function() {
        let reads = ReplicaReads::default();
        reads.succeed(reads.begin(ReadPath::Periodic), "echo", 1);
        drop(reads.begin(ReadPath::Freshness));
        let pending = reads.begin(ReadPath::Periodic);
        let mut text = String::new();
        reads.render(&mut text, |_, _| true);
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
        let mut text = String::new();
        reads.render(&mut text, |_, generation| generation == 2);
        assert!(
            text.contains("replica_snapshot_entries 0\n"),
            "a replaced generation"
        );
        assert!(text.contains("replica_snapshot_observation_age_seconds_max 0\n"));
    }
}
