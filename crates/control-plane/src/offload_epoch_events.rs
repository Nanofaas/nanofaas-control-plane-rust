//! Bounded, process-local history of one-shot epoch events.
//!
//! One FIFO retains samples across all epochs. A short lock covers cursor
//! allocation, append and page snapshots.

use std::{
    borrow::Cow,
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use jiff::Timestamp;

/// One observed phase outcome, supplied by the epoch owner.
///
/// Regular outcomes borrow their existing status literal; catch-up outcomes
/// own one formatted status.
pub(super) struct Sample {
    pub(super) epoch: i64,
    pub(super) node_id: Arc<str>,
    pub(super) incarnation: Arc<str>,
    pub(super) status: Cow<'static, str>,
    pub(super) censored: bool,
    pub(super) elapsed: Duration,
    pub(super) at: Timestamp,
}

impl Sample {
    /// Record the epochs skipped before resuming at `epoch`.
    pub(super) fn catch_up(epoch: i64, last_prepared: Option<i64>, at: Timestamp) -> Self {
        let skipped = (i128::from(epoch) - i128::from(last_prepared.unwrap_or(-1)) - 1).max(0);
        Self {
            epoch,
            node_id: Arc::from("unbound"),
            incarnation: Arc::from("unbound"),
            status: Cow::Owned(format!("CATCH_UP_SKIPPED_{skipped}")),
            censored: true,
            elapsed: Duration::ZERO,
            at,
        }
    }
}

/// A retained sample together with its process-global cursor.
pub(super) struct Entry {
    pub(super) cursor: i64,
    pub(super) sample: Sample,
}

struct State {
    cursor: i64,
    entries: VecDeque<Arc<Entry>>,
}

/// A bounded FIFO shared by the epoch owner (writer) and HTTP readers.
pub(super) struct EventLog {
    capacity: usize,
    state: Mutex<State>,
}

impl EventLog {
    /// `capacity` is trusted: callers pass a nonzero bound (10,000 in
    /// production, small values in tests). The deque is lazily allocated.
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Mutex::new(State {
                cursor: 0,
                entries: VecDeque::new(),
            }),
        }
    }

    /// Append one sample, evicting the oldest entry once the bound is reached.
    pub(super) fn record(&self, sample: Sample) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let cursor = state.cursor.checked_add(1).expect("event cursor overflow");
        state.cursor = cursor;
        if state.entries.len() == self.capacity {
            state.entries.pop_front();
        }
        state.entries.push_back(Arc::new(Entry { cursor, sample }));
    }

    /// Snapshot entries for `epoch` whose cursor is strictly greater than
    /// `after`, in ascending cursor order, at most `limit` of them.
    ///
    /// The caller validates `limit` (`1..=1000`). Only the `Arc` handles are
    /// cloned while the lock is held, so repeated strings and full entries are
    /// not copied under it.
    pub(super) fn page(&self, epoch: i64, after: i64, limit: usize) -> Vec<Arc<Entry>> {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state
            .entries
            .iter()
            .filter(|entry| entry.sample.epoch == epoch && entry.cursor > after)
            .take(limit)
            .map(Arc::clone)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(epoch: i64, node: &str) -> Sample {
        Sample {
            epoch,
            node_id: Arc::from(node),
            incarnation: Arc::from("incarnation"),
            status: Cow::Borrowed("completed"),
            censored: false,
            elapsed: Duration::from_millis(1),
            at: Timestamp::UNIX_EPOCH,
        }
    }

    fn cursors(entries: &[Arc<Entry>]) -> Vec<i64> {
        entries.iter().map(|entry| entry.cursor).collect()
    }

    #[test]
    fn alternates_epochs_with_global_cursors_exclusive_after_eviction_and_limit() {
        let log = EventLog::new(4);
        // Interleave epochs so retained order is not grouped by epoch.
        for (epoch, node) in [(1, "a"), (2, "b"), (1, "c"), (2, "d"), (1, "e"), (2, "f")] {
            log.record(sample(epoch, node));
        }
        // Cursors are global across epochs: 1..=6. Capacity 4 evicts the two
        // oldest entries (cursors 1 and 2), never reusing them.
        assert_eq!(cursors(&log.page(1, 0, 10)), vec![3, 5]);
        assert_eq!(cursors(&log.page(2, 0, 10)), vec![4, 6]);
        // `after` is exclusive: cursor 3 itself is skipped.
        assert_eq!(cursors(&log.page(1, 3, 10)), vec![5]);
        // An evicted cursor still acts as a valid exclusive bound.
        assert_eq!(cursors(&log.page(1, 2, 10)), vec![3, 5]);
        // The limit is applied to the filtered, ascending sequence.
        assert_eq!(cursors(&log.page(1, 0, 1)), vec![3]);
        assert_eq!(cursors(&log.page(2, 6, 10)), Vec::<i64>::new());
        // An existing page keeps its records after eviction.
        let prior = log.page(1, 0, 1);
        log.record(sample(1, "g"));
        assert_eq!(prior[0].cursor, 3);
        assert_eq!(cursors(&log.page(1, 0, 10)), vec![5, 7]);
        assert_eq!(
            log.page(1, 0, 10)
                .iter()
                .map(|entry| entry.sample.node_id.as_ref())
                .collect::<Vec<_>>(),
            vec!["e", "g"]
        );
    }

    #[test]
    fn offload_catch_up_records_the_gap_and_censors_the_sample() {
        let at = Timestamp::new(1_700_000_000, 123_456_789).unwrap();
        let sample = Sample::catch_up(5, Some(2), at);
        assert_eq!(sample.epoch, 5);
        assert_eq!(sample.status, "CATCH_UP_SKIPPED_2");
        assert_eq!(sample.node_id.as_ref(), "unbound");
        assert_eq!(sample.incarnation.as_ref(), "unbound");
        assert!(sample.censored);
        assert_eq!(sample.elapsed, Duration::ZERO);
        assert_eq!(sample.at, at);

        for (epoch, previous, expected) in [
            (0, None, 0),
            (5, None, 5),
            (4, Some(3), 0),
            (3, Some(10), 0),
            (i64::MAX, None, i64::MAX),
        ] {
            assert_eq!(
                Sample::catch_up(epoch, previous, at).status,
                format!("CATCH_UP_SKIPPED_{expected}")
            );
        }
    }
}
