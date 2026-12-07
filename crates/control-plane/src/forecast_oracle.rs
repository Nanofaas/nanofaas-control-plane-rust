//! Bounded immutable oracle trace store for externally supplied forecast rows.
//!
//! This is a native port of the pinned Java `OracleForecastStore`. The store
//! owns one immutable current trace and a row index grouped by function and
//! generation. Times are UTC epoch nanoseconds supplied as `i128`; the caller
//! supplies evaluation time and maps HTTP DTOs, request byte limits and
//! configuration. This module deliberately depends only on the standard
//! library and the crate's Java text predicate.
//!
//! Every replacement is validated before publication. Readers clone the current
//! immutable snapshot under a short lock. The old snapshot is dropped after
//! releasing the write lock. Rows are grouped by name and sorted by generation
//! and time so lookups avoid temporary keys and scans of older rows.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crate::java_text::java_is_blank;

/// Java `OracleForecastStore.MAX_ENTRIES`.
pub(crate) const MAX_ENTRIES: usize = 100_000;
/// Java `OracleForecastStore` accepted provider.
pub(crate) const PROVIDER: &str = "oracle";
const UNIT: &str = "requests/s";
const MAX_TEXT_UTF16_UNITS: usize = 256;
const NANOS_PER_SECOND: i128 = 1_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OracleStatus {
    Available,
    Missing,
    Stale,
}

/// Detached result of an oracle query.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OracleSnapshot {
    pub(crate) status: OracleStatus,
    pub(crate) rate: Option<f64>,
    pub(crate) revision: u64,
    pub(crate) produced_at: Option<i128>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OracleSummary {
    pub(crate) revision: u64,
    pub(crate) entry_count: usize,
    pub(crate) node_id: Option<String>,
    pub(crate) produced_at: Option<i128>,
}

#[derive(Debug, Clone)]
pub(crate) struct OracleEntry {
    pub(crate) function: String,
    pub(crate) generation: u64,
    pub(crate) start: i128,
    pub(crate) end: i128,
    pub(crate) rate: f64,
    pub(crate) unit: String,
}

#[derive(Debug, Clone)]
pub(crate) struct OracleTrace {
    pub(crate) schema_version: i32,
    pub(crate) node_id: String,
    pub(crate) revision: u64,
    pub(crate) provider: String,
    pub(crate) produced_at: i128,
    pub(crate) entries: Vec<OracleEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OracleQuery<'a> {
    node_id: &'a str,
    function: &'a str,
    generation: u64,
    start: i128,
    end: i128,
}

impl<'a> OracleQuery<'a> {
    pub(crate) fn new(
        node_id: &'a str,
        function: &'a str,
        generation: u64,
        start: i128,
        end: i128,
    ) -> Option<Self> {
        if java_is_blank(node_id)
            || java_is_blank(function)
            || generation == 0
            || end
                .checked_sub(start)
                .filter(|difference| *difference > 0)
                .is_none()
        {
            return None;
        }
        Some(Self {
            node_id,
            function,
            generation,
            start,
            end,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OracleReplaceError {
    RevisionConflict,
    InvalidTrace,
}

struct StoredRow {
    start: i128,
    end: i128,
    rate: f64,
    generation: u64,
}

struct Stored {
    node_id: String,
    revision: u64,
    produced_at: i128,
    entry_count: usize,
    rows: HashMap<String, Vec<StoredRow>>,
}

impl Stored {
    fn from_trace(expected_revision: u64, trace: OracleTrace) -> Result<Self, OracleReplaceError> {
        let OracleTrace {
            schema_version,
            node_id,
            revision,
            provider,
            produced_at,
            entries,
        } = trace;
        if schema_version != 1
            || !valid_text(&node_id)
            || provider != PROVIDER
            || revision <= expected_revision
            || entries.len() > MAX_ENTRIES
        {
            return Err(OracleReplaceError::InvalidTrace);
        }
        let entry_count = entries.len();
        let mut rows = HashMap::<_, Vec<StoredRow>>::new();
        for entry in entries {
            if !valid_text(&entry.function)
                || entry.generation == 0
                || entry.start >= entry.end
                || !entry.rate.is_finite()
                || entry.rate < 0.0
                || entry.unit != UNIT
            {
                return Err(OracleReplaceError::InvalidTrace);
            }
            rows.entry(entry.function).or_default().push(StoredRow {
                start: entry.start,
                end: entry.end,
                rate: entry.rate,
                generation: entry.generation,
            });
        }
        for group in rows.values_mut() {
            group.sort_unstable_by_key(|row| (row.generation, row.start));
            if group
                .windows(2)
                .any(|pair| pair[1].generation == pair[0].generation && pair[1].start < pair[0].end)
            {
                return Err(OracleReplaceError::InvalidTrace);
            }
        }
        Ok(Self {
            node_id,
            revision,
            produced_at,
            entry_count,
            rows,
        })
    }

    /// Projects this immutable trace into the detached admin summary.
    fn summary(&self) -> OracleSummary {
        OracleSummary {
            revision: self.revision,
            entry_count: self.entry_count,
            node_id: Some(self.node_id.clone()),
            produced_at: Some(self.produced_at),
        }
    }
}

pub(crate) struct OracleForecastStore {
    current: RwLock<Option<Arc<Stored>>>,
    max_age_nanos: i128,
}

impl OracleForecastStore {
    /// Rejects the Java constructor's only invalid duration: a zero max age.
    pub(crate) fn new(max_age: Duration) -> Option<Self> {
        if max_age.is_zero() {
            return None;
        }
        let max_age_nanos = i128::try_from(max_age.as_nanos()).ok()?;
        Some(Self {
            current: RwLock::new(None),
            max_age_nanos,
        })
    }

    pub(crate) fn revision(&self) -> u64 {
        let guard = self
            .current
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.as_ref().map_or(0, |stored| stored.revision)
    }

    pub(crate) fn summary(&self) -> OracleSummary {
        match self.snapshot_state() {
            Some(stored) => stored.summary(),
            None => OracleSummary {
                revision: 0,
                entry_count: 0,
                node_id: None,
                produced_at: None,
            },
        }
    }

    /// Atomically replaces the current trace when `expected_revision` matches.
    /// Validation and replacement construction happen before the write lock;
    /// the revision is rechecked under the lock at publication. Returns the
    /// summary of the trace committed by this call, so a later replacement
    /// cannot change the caller's installed-revision report.
    pub(crate) fn replace(
        &self,
        expected_revision: u64,
        trace: OracleTrace,
    ) -> Result<OracleSummary, OracleReplaceError> {
        if expected_revision != self.revision() {
            return Err(OracleReplaceError::RevisionConflict);
        }
        let replacement = Arc::new(Stored::from_trace(expected_revision, trace)?);
        let committed = Arc::clone(&replacement);
        let mut guard = self
            .current
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.as_ref().map_or(0, |stored| stored.revision) != expected_revision {
            drop(guard);
            return Err(OracleReplaceError::RevisionConflict);
        }
        let replaced = guard.replace(replacement);
        drop(guard);
        drop(replaced);
        Ok(committed.summary())
    }

    pub(crate) fn forecast(&self, query: &OracleQuery<'_>, evaluated_at: i128) -> OracleSnapshot {
        let total_seconds = seconds(query.end - query.start);
        let mut average = 0.0;
        let result = self.visit_segments(query, evaluated_at, |rate, nanos| {
            average += rate * (seconds(nanos) / total_seconds);
        });
        match result {
            Ok((revision, produced_at)) if average.is_finite() => OracleSnapshot {
                status: OracleStatus::Available,
                rate: Some(average),
                revision,
                produced_at: Some(produced_at),
            },
            Ok((revision, produced_at)) => missing_snapshot(revision, Some(produced_at)),
            Err(snapshot) => snapshot,
        }
    }

    /// Visits the clipped segments of one immutable trace. A gap or a stale
    /// trace fails the whole query. Consumers discard any accumulated segments
    /// on error and use the returned revision only when coverage is complete.
    pub(crate) fn visit_segments(
        &self,
        query: &OracleQuery<'_>,
        evaluated_at: i128,
        mut visit: impl FnMut(f64, i128),
    ) -> Result<(u64, i128), OracleSnapshot> {
        let Some(stored) = self.snapshot_state() else {
            return Err(missing_snapshot(0, None));
        };
        if stored.node_id != query.node_id {
            return Err(missing_snapshot(stored.revision, Some(stored.produced_at)));
        }
        if stored.produced_at > evaluated_at
            || evaluated_at.saturating_sub(stored.produced_at) > self.max_age_nanos
        {
            return Err(OracleSnapshot {
                status: OracleStatus::Stale,
                rate: None,
                revision: stored.revision,
                produced_at: Some(stored.produced_at),
            });
        }
        let rows = stored
            .rows
            .get(query.function)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        // Non-overlapping rows have increasing ends within each generation.
        let first = rows
            .partition_point(|row| (row.generation, row.end) <= (query.generation, query.start));
        let mut cursor = query.start;
        for row in &rows[first..] {
            if row.generation != query.generation || row.start > cursor {
                break;
            }
            let until = row.end.min(query.end);
            visit(row.rate, until - cursor);
            cursor = until;
            if cursor == query.end {
                return Ok((stored.revision, stored.produced_at));
            }
        }
        Err(missing_snapshot(stored.revision, Some(stored.produced_at)))
    }

    /// Clones the current immutable state under the read lock so computation
    /// continues after the lock is released.
    fn snapshot_state(&self) -> Option<Arc<Stored>> {
        let guard = self
            .current
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    }
}

/// Java `String.isBlank` plus Java `String.length() <= 256`, where length is
/// counted in UTF-16 code units.
fn valid_text(value: &str) -> bool {
    !java_is_blank(value) && value.encode_utf16().count() <= MAX_TEXT_UTF16_UNITS
}

fn missing_snapshot(revision: u64, produced_at: Option<i128>) -> OracleSnapshot {
    OracleSnapshot {
        status: OracleStatus::Missing,
        rate: None,
        revision,
        produced_at,
    }
}

/// Java `Duration.getSeconds() + getNano() / 1e9` for a signed nanosecond
/// difference. `div_euclid`/`rem_euclid` reproduce Java's normalized Duration
/// representation, preserving sub-second precision.
fn seconds(nanos: i128) -> f64 {
    let whole = nanos.div_euclid(NANOS_PER_SECOND);
    let subsecond = nanos.rem_euclid(NANOS_PER_SECOND);
    whole as f64 + subsecond as f64 / NANOS_PER_SECOND as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    const SECOND: i128 = NANOS_PER_SECOND;
    const START: i128 = 1_796_000_000 * SECOND;
    const MAX_AGE_SECONDS: u64 = 600;

    fn secs(value: i128) -> i128 {
        value * SECOND
    }

    fn store() -> OracleForecastStore {
        OracleForecastStore::new(Duration::from_secs(MAX_AGE_SECONDS)).unwrap()
    }

    fn row(function: &str, generation: u64, start: i128, end: i128, rate: f64) -> OracleEntry {
        OracleEntry {
            function: function.into(),
            generation,
            start,
            end,
            rate,
            unit: UNIT.into(),
        }
    }

    fn trace(revision: u64, produced_at: i128, entries: Vec<OracleEntry>) -> OracleTrace {
        OracleTrace {
            schema_version: 1,
            node_id: "edge".into(),
            revision,
            provider: PROVIDER.into(),
            produced_at,
            entries,
        }
    }

    fn query<'a>(
        node_id: &'a str,
        function: &'a str,
        generation: u64,
        start: i128,
        end: i128,
    ) -> OracleQuery<'a> {
        OracleQuery::new(node_id, function, generation, start, end).unwrap()
    }

    #[test]
    fn forecast_snapshots_match_the_original_java_store() {
        let cases = include_str!("../../../tools/java-oracles/forecasting-oracle/results.tsv");
        let store = OracleForecastStore::new(Duration::from_secs(10)).unwrap();
        let rows = vec![
            row("f", 1, START + 1, START + 3, 10.0),
            row("f", 1, START, START + 1, 40.0),
            row("f", 1, START + 4, START + 5, 0.0),
            row("f", 2, START, START + 4, 1.0),
        ];
        let mut actual = String::new();
        let mut check = |label, node, generation, start, end| {
            use std::fmt::Write as _;
            let query = query(node, "f", generation, START + start, START + end);
            let result = store.forecast(&query, START);
            let status = match result.status {
                OracleStatus::Available => "AVAILABLE",
                OracleStatus::Missing => "MISSING",
                OracleStatus::Stale => "STALE",
            };
            let rate = result
                .rate
                .map_or_else(|| "-".into(), |rate| format!("{:016x}", rate.to_bits()));
            let age = result.produced_at.map_or_else(
                || "-".into(),
                |produced_at| (START - produced_at).to_string(),
            );
            writeln!(
                actual,
                "{label}\t{status}\t{}\t{rate}\t{age}",
                result.revision
            )
            .unwrap();
        };

        check("empty", "edge", 1, 0, 3);
        store
            .replace(0, trace(1, START - secs(10), rows.clone()))
            .unwrap();
        check("adjacent_unsorted", "edge", 1, 0, 3);
        check("clipped", "edge", 1, 0, 2);
        check("touching_boundary", "edge", 1, 1, 3);
        check("gap", "edge", 1, 2, 5);
        check("partial", "edge", 1, 1, 4);
        check("zero", "edge", 1, 4, 5);
        check("other_generation", "edge", 2, 0, 4);
        check("missing_generation", "edge", 3, 0, 3);
        store
            .replace(1, trace(3, START - secs(10) - 1, rows.clone()))
            .unwrap();
        check("stale", "edge", 1, 0, 3);
        check("stale_missing_generation", "edge", 3, 0, 3);
        check("stale_wrong_node", "other", 1, 0, 3);
        store.replace(3, trace(4, START + 1, rows)).unwrap();
        check("future", "edge", 1, 0, 3);
        assert_eq!(actual, cases);
    }

    #[test]
    fn store_rejects_zero_max_age() {
        assert!(OracleForecastStore::new(Duration::ZERO).is_none());
        assert!(OracleForecastStore::new(Duration::from_nanos(1)).is_some());
    }

    #[test]
    fn initial_state_and_revisioned_replacement_preserve_delivered_snapshots() {
        let store = store();
        assert_eq!(store.revision(), 0);
        let summary = store.summary();
        assert_eq!(summary.revision, 0);
        assert_eq!(summary.entry_count, 0);
        assert_eq!(summary.node_id, None);
        assert_eq!(summary.produced_at, None);

        let query = query("edge", "f", 1, START, START + secs(300));
        assert_eq!(store.forecast(&query, START).status, OracleStatus::Missing);

        store
            .replace(
                0,
                trace(1, START, vec![row("f", 1, START, START + secs(300), 10.0)]),
            )
            .unwrap();
        let old = store.forecast(&query, START);
        assert_eq!(old.status, OracleStatus::Available);
        assert_eq!(old.rate, Some(10.0));
        assert_eq!(old.revision, 1);

        store
            .replace(
                1,
                trace(2, START, vec![row("f", 1, START, START + secs(300), 20.0)]),
            )
            .unwrap();
        assert_eq!(old.rate, Some(10.0));
        let new = store.forecast(&query, START);
        assert_eq!(new.rate, Some(20.0));
        assert_eq!(new.revision, 2);

        assert_eq!(
            store.replace(1, trace(3, START, Vec::new())),
            Err(OracleReplaceError::RevisionConflict)
        );
        assert_eq!(store.revision(), 2);
        let summary = store.summary();
        assert_eq!(summary.revision, 2);
        assert_eq!(summary.entry_count, 1);
        assert_eq!(summary.node_id.as_deref(), Some("edge"));
        assert_eq!(summary.produced_at, Some(START));

        store.replace(2, trace(3, START, Vec::new())).unwrap();
        assert_eq!(store.revision(), 3);
        assert_eq!(store.summary().entry_count, 0);
        assert_eq!(store.forecast(&query, START).status, OracleStatus::Missing);
    }

    #[test]
    fn replace_reports_the_trace_it_installed() {
        let store = store();
        let installed = store
            .replace(
                0,
                trace(1, START, vec![row("f", 1, START, START + secs(100), 10.0)]),
            )
            .unwrap();
        let next = store
            .replace(1, trace(2, START + secs(1), Vec::new()))
            .unwrap();

        assert_eq!(
            installed,
            OracleSummary {
                revision: 1,
                entry_count: 1,
                node_id: Some("edge".into()),
                produced_at: Some(START),
            }
        );
        assert_eq!(next.revision, 2);
        assert_eq!(next.entry_count, 0);
        assert_eq!(store.summary(), next);
    }

    #[test]
    fn competing_same_revision_replacements_publish_exactly_one_trace() {
        let store = Arc::new(store());
        let barrier = Arc::new(Barrier::new(3));
        let mut handles = Vec::new();
        for rate in [10.0, 20.0] {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                store.replace(
                    0,
                    trace(1, START, vec![row("f", 1, START, START + secs(300), rate)]),
                )
            }));
        }
        barrier.wait();
        let results: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| { matches!(**result, Err(OracleReplaceError::RevisionConflict)) })
                .count(),
            1
        );
        assert_eq!(store.revision(), 1);
        let snapshot = store.forecast(&query("edge", "f", 1, START, START + secs(300)), START);
        assert_eq!(snapshot.revision, 1);
        assert_eq!(snapshot.status, OracleStatus::Available);
        assert!(matches!(snapshot.rate, Some(rate) if rate == 10.0 || rate == 20.0));
    }

    #[test]
    fn invalid_traces_are_rejected_without_publishing_a_partial_trace() {
        let store = store();
        let baseline = row("f", 1, START, START + secs(300), 10.0);
        store
            .replace(0, trace(1, START, vec![baseline.clone()]))
            .unwrap();
        let query = query("edge", "f", 1, START, START + secs(300));

        let invalid_rows = vec![
            vec![baseline.clone(), baseline.clone()],
            vec![
                baseline.clone(),
                row("f", 1, START + secs(200), START + secs(400), 20.0),
            ],
            vec![row("f", 1, START, START + secs(300), f64::NAN)],
            vec![row("f", 1, START, START + secs(300), f64::INFINITY)],
            vec![row("f", 1, START, START + secs(300), -1.0)],
            vec![OracleEntry {
                unit: "requests".into(),
                ..row("f", 1, START, START + secs(300), 1.0)
            }],
            vec![row(" ", 1, START, START + secs(300), 1.0)],
            vec![row("f", 0, START, START + secs(300), 1.0)],
            vec![row("f", 1, START, START, 1.0)],
            vec![row("f", 1, START + 1, START, 1.0)],
            vec![
                row("f", 1, START, START + secs(100), 1.0),
                row("f", 1, START + secs(100), START + secs(100), 2.0),
            ],
        ];
        for entries in invalid_rows {
            assert_eq!(
                store.replace(1, trace(2, START, entries)),
                Err(OracleReplaceError::InvalidTrace)
            );
            assert_eq!(store.revision(), 1);
            assert_eq!(store.summary().entry_count, 1);
            let snapshot = store.forecast(&query, START);
            assert_eq!(snapshot.status, OracleStatus::Available);
            assert_eq!(snapshot.rate, Some(10.0));
        }

        let invalid_traces = vec![
            OracleTrace {
                schema_version: 2,
                ..trace(2, START, vec![baseline.clone()])
            },
            OracleTrace {
                provider: "other".into(),
                ..trace(2, START, vec![baseline.clone()])
            },
            OracleTrace {
                node_id: " ".into(),
                ..trace(2, START, vec![baseline.clone()])
            },
            trace(1, START, vec![baseline.clone()]),
        ];
        for invalid in invalid_traces {
            assert_eq!(
                store.replace(1, invalid),
                Err(OracleReplaceError::InvalidTrace)
            );
            assert_eq!(store.revision(), 1);
            assert_eq!(store.summary().entry_count, 1);
        }

        // Java checks the expected revision before validating the trace.
        assert_eq!(
            store.replace(
                0,
                trace(
                    2,
                    START,
                    vec![row("f", 1, START, START + secs(1), f64::NAN)],
                ),
            ),
            Err(OracleReplaceError::RevisionConflict)
        );
    }

    #[test]
    fn entry_limit_is_enforced_before_publication() {
        let store = store();
        let entries = (0..=MAX_ENTRIES)
            .map(|index| {
                let start = START + index as i128 * 2;
                row("f", 1, start, start + 1, 0.0)
            })
            .collect();
        assert_eq!(
            store.replace(0, trace(1, START, entries)),
            Err(OracleReplaceError::InvalidTrace)
        );
        assert_eq!(store.revision(), 0);
        assert_eq!(store.summary().entry_count, 0);
    }

    #[test]
    fn freshness_is_inclusive_at_max_age_and_rejects_future_traces() {
        let store = store();
        store
            .replace(
                0,
                trace(1, START, vec![row("f", 1, START, START + secs(100), 10.0)]),
            )
            .unwrap();
        let query = query("edge", "f", 1, START, START + secs(100));
        let at_max_age = START + secs(MAX_AGE_SECONDS as i128);
        assert_eq!(
            store.forecast(&query, at_max_age).status,
            OracleStatus::Available
        );
        let stale = store.forecast(&query, at_max_age + 1);
        assert_eq!(stale.status, OracleStatus::Stale);
        assert_eq!(stale.rate, None);
        assert_eq!(stale.revision, 1);
        assert_eq!(stale.produced_at, Some(START));
        let future = store.forecast(&query, START - 1);
        assert_eq!(future.status, OracleStatus::Stale);
    }

    #[test]
    fn available_requires_half_open_adjacency_and_full_coverage() {
        let store = store();
        store
            .replace(
                0,
                trace(
                    1,
                    START,
                    vec![
                        row("f", 1, START, START + secs(100), 10.0),
                        row("f", 1, START + secs(100), START + secs(200), 20.0),
                    ],
                ),
            )
            .unwrap();

        let full = store.forecast(&query("edge", "f", 1, START, START + secs(200)), START);
        assert_eq!(full.status, OracleStatus::Available);
        assert_eq!(full.rate, Some(15.0));

        let second = store.forecast(
            &query("edge", "f", 1, START + secs(100), START + secs(200)),
            START,
        );
        assert_eq!(second.rate, Some(20.0));

        let trailing = store.forecast(
            &query("edge", "f", 1, START + secs(100), START + secs(300)),
            START,
        );
        assert_eq!(trailing.status, OracleStatus::Missing);
        assert_eq!(trailing.rate, None);
        assert_eq!(trailing.revision, 1);
        assert_eq!(trailing.produced_at, Some(START));

        let leading = store.forecast(
            &query("edge", "f", 1, START - secs(50), START + secs(50)),
            START,
        );
        assert_eq!(leading.status, OracleStatus::Missing);

        let clipped = store.forecast(
            &query("edge", "f", 1, START + secs(50), START + secs(150)),
            START,
        );
        assert_eq!(clipped.status, OracleStatus::Available);
        assert_eq!(clipped.rate, Some(15.0));

        let outside = store.forecast(
            &query("edge", "f", 1, START + secs(200), START + secs(300)),
            START,
        );
        assert_eq!(outside.status, OracleStatus::Missing);

        let gap_store = self::store();
        gap_store
            .replace(
                0,
                trace(
                    1,
                    START,
                    vec![
                        row("f", 1, START, START + secs(100), 10.0),
                        row("f", 1, START + secs(150), START + secs(250), 20.0),
                    ],
                ),
            )
            .unwrap();
        let gap = gap_store.forecast(&query("edge", "f", 1, START, START + secs(250)), START);
        assert_eq!(gap.status, OracleStatus::Missing);
    }

    #[test]
    fn interval_differences_keep_nanosecond_precision() {
        let store = store();
        store
            .replace(
                0,
                trace(
                    1,
                    START,
                    vec![
                        row("f", 1, START, START + 1, 1.0),
                        row("f", 1, START + 1, START + 2, 3.0),
                    ],
                ),
            )
            .unwrap();
        let snapshot = store.forecast(&query("edge", "f", 1, START, START + 2), START);
        assert_eq!(snapshot.status, OracleStatus::Available);
        assert_eq!(snapshot.rate, Some(2.0));
    }

    #[test]
    fn rows_are_isolated_by_node_function_and_generation() {
        let store = store();
        store
            .replace(
                0,
                trace(
                    1,
                    START,
                    vec![
                        row("f", 1, START, START + secs(100), 10.0),
                        row("f", 2, START, START + secs(100), 20.0),
                        row("other", 1, START, START + secs(100), 30.0),
                    ],
                ),
            )
            .unwrap();
        let read = |function, generation| {
            store.forecast(
                &query("edge", function, generation, START, START + secs(100)),
                START,
            )
        };
        assert_eq!(read("f", 1).rate, Some(10.0));
        assert_eq!(read("f", 2).rate, Some(20.0));
        assert_eq!(read("other", 1).rate, Some(30.0));
        assert_eq!(read("f", 3).status, OracleStatus::Missing);
        let other_node = store.forecast(
            &query("other-node", "f", 1, START, START + secs(100)),
            START + secs(MAX_AGE_SECONDS as i128) + 1,
        );
        assert_eq!(other_node.status, OracleStatus::Missing);
        assert_eq!(other_node.revision, 1);
        assert_eq!(other_node.produced_at, Some(START));
    }

    #[test]
    fn query_validation_uses_java_blank_and_nonempty_interval() {
        assert!(OracleQuery::new(" ", "f", 1, 0, 1).is_none());
        assert!(OracleQuery::new("edge", "\u{001C}", 1, 0, 1).is_none());
        assert!(OracleQuery::new("edge", "f", 0, 0, 1).is_none());
        assert!(OracleQuery::new("edge", "f", 1, 1, 1).is_none());
        assert!(OracleQuery::new("edge", "f", 1, 1, 0).is_none());
        assert!(OracleQuery::new("edge", "f", 1, i128::MIN, i128::MAX).is_none());
        assert!(OracleQuery::new("edge", "f", 1, 0, 1).is_some());
        assert!(OracleQuery::new("edge", &"a".repeat(300), 1, 0, 1).is_some());
    }

    #[test]
    fn trace_text_uses_java_utf16_length_and_whitespace() {
        let store = store();
        let ascii_256 = "a".repeat(256);
        let ascii_257 = "a".repeat(257);
        let utf16_256 = "𐐀".repeat(128);
        let utf16_258 = "𐐀".repeat(129);

        store
            .replace(
                0,
                trace(1, START, vec![row(&utf16_256, 1, START, START + 1, 1.0)]),
            )
            .unwrap();

        let mut long_node = trace(2, START, vec![row("f", 1, START, START + 1, 1.0)]);
        long_node.node_id = ascii_256;
        store.replace(1, long_node).unwrap();

        assert_eq!(
            store.replace(
                2,
                trace(3, START, vec![row(&ascii_257, 1, START, START + 1, 1.0)]),
            ),
            Err(OracleReplaceError::InvalidTrace)
        );
        assert_eq!(
            store.replace(
                2,
                trace(3, START, vec![row(&utf16_258, 1, START, START + 1, 1.0)]),
            ),
            Err(OracleReplaceError::InvalidTrace)
        );

        store
            .replace(
                2,
                trace(3, START, vec![row("\u{00A0}", 1, START, START + 1, 1.0)]),
            )
            .unwrap();

        assert_eq!(
            store.replace(
                3,
                trace(4, START, vec![row("\u{001C}", 1, START, START + 1, 1.0)],),
            ),
            Err(OracleReplaceError::InvalidTrace)
        );

        let mut blank_node = trace(4, START, vec![row("f", 1, START, START + 1, 1.0)]);
        blank_node.node_id = "\u{001C}".into();
        assert_eq!(
            store.replace(3, blank_node),
            Err(OracleReplaceError::InvalidTrace)
        );
        assert_eq!(store.revision(), 3);
    }

    #[test]
    fn one_shot_grid_uses_complete_clipped_oracle_segments() {
        let store = store();
        let start = START + secs(1);
        let end = START + secs(3);
        let query = query("edge", "f", 1, start, end);
        let rows = vec![
            row("f", 1, START, start + SECOND, 0.1),
            row("f", 1, start + SECOND, end + SECOND, 0.7),
        ];
        store.replace(0, trace(1, START, rows)).unwrap();
        let grid = crate::flow_units::FlowUnits::new(0.1).unwrap();
        let mut exact = grid.oracle_grid();
        let approximate = store.forecast(&query, START);
        assert_eq!(approximate.rate, Some(0.39999999999999997));
        assert!(grid.convert(approximate.rate.unwrap(), 1.0, true).is_err());
        let revision = store.visit_segments(&query, START, |rate, nanos| exact.record(rate, nanos));
        assert_eq!(revision, Ok((1, START)));
        assert_eq!(exact.finish(1.0).unwrap().units, 4);

        let gap = vec![
            row("f", 1, START, start + SECOND, 0.1),
            row("f", 1, start + SECOND + 1, end + SECOND, 0.7),
        ];
        store.replace(1, trace(2, START, gap)).unwrap();
        let result = store.visit_segments(&query, START, |_, _| {});
        assert_eq!(result.unwrap_err().status, OracleStatus::Missing);
        let stale = store.visit_segments(&query, START + secs(601), |_, _| {
            panic!("a stale trace has no segments")
        });
        assert_eq!(stale.unwrap_err().status, OracleStatus::Stale);
    }
}
