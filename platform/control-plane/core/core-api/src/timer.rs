//! Detached measurements shared by timer producers and consumers.

/// Number of finite histogram buckets. The +Inf bucket is the timer count.
pub const FINITE_BUCKETS: usize = 68;

/// Counts for individual finite buckets, ordered by ascending boundary.
pub type HistogramBuckets = Box<[u64; FINITE_BUCKETS]>;

/// Detached timer snapshot with owned bucket counts.
#[derive(Debug)]
pub struct TimerSnapshot {
    pub count: u64,
    pub sum_nanos: u128,
    pub max_nanos: u64,
    pub buckets: Option<HistogramBuckets>,
}

impl TimerSnapshot {
    pub fn sum_seconds(&self) -> f64 {
        self.sum_nanos as f64 / 1_000_000_000.0
    }

    pub fn max_seconds(&self) -> f64 {
        self.max_nanos as f64 / 1_000_000_000.0
    }

    /// Cumulative count at an ascending numeric boundary index.
    pub fn cumulative_at(&self, index: usize) -> u64 {
        self.buckets
            .as_deref()
            .map_or(0, |buckets| buckets[..=index].iter().sum())
    }
}
