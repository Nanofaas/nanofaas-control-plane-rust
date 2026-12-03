//! Fixed per-series timer primitives matching the original Micrometer semantics.
//!
//! Count, sum and finite histogram buckets are cumulative. The maximum is the
//! actual `TimeWindowMax` algorithm: three wall-clock slots rotating every 60
//! seconds (the Prometheus registry step), with the rotation phase fixed at
//! timer construction. Sum accumulation is the approved D20 `u128` range; each
//! individual millisecond sample is converted to nanoseconds with signed-i64
//! saturation first, and negative samples are ignored by callers.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// The source-derived finite percentile-histogram boundaries, in ascending
/// nanosecond order, with the exact Prometheus label spelling observed from the
/// published oracle. `+Inf` is exported separately as the timer count.
pub(crate) const FINITE_BUCKETS: usize = 68;

pub(crate) const BUCKET_LABELS: [&str; FINITE_BUCKETS] = [
    "0.001",
    "0.001048576",
    "0.001398101",
    "0.001747626",
    "0.002097151",
    "0.002446676",
    "0.002796201",
    "0.003145726",
    "0.003495251",
    "0.003844776",
    "0.004194304",
    "0.005592405",
    "0.006990506",
    "0.008388607",
    "0.009786708",
    "0.011184809",
    "0.01258291",
    "0.013981011",
    "0.015379112",
    "0.016777216",
    "0.022369621",
    "0.027962026",
    "0.033554431",
    "0.039146836",
    "0.044739241",
    "0.050331646",
    "0.055924051",
    "0.061516456",
    "0.067108864",
    "0.089478485",
    "0.111848106",
    "0.134217727",
    "0.156587348",
    "0.178956969",
    "0.20132659",
    "0.223696211",
    "0.246065832",
    "0.268435456",
    "0.357913941",
    "0.447392426",
    "0.536870911",
    "0.626349396",
    "0.715827881",
    "0.805306366",
    "0.894784851",
    "0.984263336",
    "1.073741824",
    "1.431655765",
    "1.789569706",
    "2.147483647",
    "2.505397588",
    "2.863311529",
    "3.22122547",
    "3.579139411",
    "3.937053352",
    "4.294967296",
    "5.726623061",
    "7.158278826",
    "8.589934591",
    "10.021590356",
    "11.453246121",
    "12.884901886",
    "14.316557651",
    "15.748213416",
    "17.179869184",
    "22.906492245",
    "28.633115306",
    "30.0",
];

const BUCKET_NANOS: [u64; FINITE_BUCKETS] = [
    1_000_000,
    1_048_576,
    1_398_101,
    1_747_626,
    2_097_151,
    2_446_676,
    2_796_201,
    3_145_726,
    3_495_251,
    3_844_776,
    4_194_304,
    5_592_405,
    6_990_506,
    8_388_607,
    9_786_708,
    11_184_809,
    12_582_910,
    13_981_011,
    15_379_112,
    16_777_216,
    22_369_621,
    27_962_026,
    33_554_431,
    39_146_836,
    44_739_241,
    50_331_646,
    55_924_051,
    61_516_456,
    67_108_864,
    89_478_485,
    111_848_106,
    134_217_727,
    156_587_348,
    178_956_969,
    201_326_590,
    223_696_211,
    246_065_832,
    268_435_456,
    357_913_941,
    447_392_426,
    536_870_911,
    626_349_396,
    715_827_881,
    805_306_366,
    894_784_851,
    984_263_336,
    1_073_741_824,
    1_431_655_765,
    1_789_569_706,
    2_147_483_647,
    2_505_397_588,
    2_863_311_529,
    3_221_225_470,
    3_579_139_411,
    3_937_053_352,
    4_294_967_296,
    5_726_623_061,
    7_158_278_826,
    8_589_934_591,
    10_021_590_356,
    11_453_246_121,
    12_884_901_886,
    14_316_557_651,
    15_748_213_416,
    17_179_869_184,
    22_906_492_245,
    28_633_115_306,
    30_000_000_000,
];

const ROTATION_PERIOD_MS: i64 = 60_000;
const ROTATION_SLOTS: usize = 3;

/// Wall clock in whole milliseconds, the clock `TimeWindowMax` rotates on.
pub(crate) fn wall_clock_millis() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_millis()).unwrap_or(i64::MAX),
        Err(error) => -i64::try_from(error.duration().as_millis()).unwrap_or(i64::MAX),
    }
}

/// Converts whole milliseconds to nanoseconds with the source's signed-i64
/// saturation. The caller has already discarded negative samples.
pub(crate) fn millis_to_nanos(ms: u128) -> u64 {
    ms.saturating_mul(1_000_000).min(i64::MAX as u128) as u64
}

/// Micrometer `TimeWindowMax`: three slots, 60-second wall-clock rotation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MaxWindow {
    ring: [u64; ROTATION_SLOTS],
    current: usize,
    last_rotate_wall_ms: i64,
}

impl MaxWindow {
    fn new(wall_ms: i64) -> Self {
        Self {
            ring: [0; ROTATION_SLOTS],
            current: 0,
            last_rotate_wall_ms: wall_ms,
        }
    }

    /// Exact `rotate()` from the pinned 1.18 bytecode. The full-clear branch
    /// runs at `>= period * bufferLength`; the incremental branch advances one
    /// slot per elapsed period. Backwards wall time never rotates.
    fn rotate(&mut self, wall_ms: i64) {
        let mut since = wall_ms - self.last_rotate_wall_ms;
        if since < ROTATION_PERIOD_MS {
            return;
        }
        if since >= ROTATION_PERIOD_MS * ROTATION_SLOTS as i64 {
            self.ring = [0; ROTATION_SLOTS];
            self.current = 0;
            self.last_rotate_wall_ms = wall_ms - (since % ROTATION_PERIOD_MS);
            return;
        }
        loop {
            self.ring[self.current] = 0;
            self.current += 1;
            if self.current >= ROTATION_SLOTS {
                self.current = 0;
            }
            since -= ROTATION_PERIOD_MS;
            self.last_rotate_wall_ms += ROTATION_PERIOD_MS;
            if since < ROTATION_PERIOD_MS {
                break;
            }
        }
    }

    fn record(&mut self, sample_nanos: u64, wall_ms: i64) {
        self.rotate(wall_ms);
        for slot in &mut self.ring {
            *slot = (*slot).max(sample_nanos);
        }
    }

    fn poll(&mut self, wall_ms: i64) -> u64 {
        self.rotate(wall_ms);
        self.ring[self.current]
    }
}

/// Fixed 68-bucket storage. One increment lands in the first finite boundary
/// `>= sample`; cumulative values are derived at render time. A sample above
/// the maximum finite boundary counts only in `+Inf`. All mutation happens
/// under the owning function's timer mutex, so plain counters suffice.
type HistogramBuckets = Box<[u64; FINITE_BUCKETS]>;

fn new_histogram() -> HistogramBuckets {
    Box::new([0; FINITE_BUCKETS])
}

/// One timer series: cumulative count/sum, wall-clock maximum and an optional
/// fixed histogram allocated only for detailed profiles. The histogram is a
/// pointer so BASIC pays no bucket storage inline.
#[derive(Debug)]
pub(crate) struct TimerState {
    count: u64,
    sum_nanos: u128,
    max: MaxWindow,
    histogram: Option<HistogramBuckets>,
}

impl TimerState {
    pub(crate) fn new(wall_ms: i64, histogram: bool) -> Self {
        Self {
            count: 0,
            sum_nanos: 0,
            max: MaxWindow::new(wall_ms),
            histogram: histogram.then(new_histogram),
        }
    }

    /// Records one already-nonnegative sample in nanoseconds. Count and sum are
    /// cumulative and independent of max-window expiry.
    pub(crate) fn record(&mut self, sample_nanos: u64, wall_ms: i64) {
        self.count = self.count.saturating_add(1);
        self.sum_nanos = self.sum_nanos.saturating_add(sample_nanos as u128);
        self.max.record(sample_nanos, wall_ms);
        if let Some(buckets) = &mut self.histogram {
            let index = BUCKET_NANOS.partition_point(|boundary| *boundary < sample_nanos);
            if index < FINITE_BUCKETS {
                buckets[index] = buckets[index].saturating_add(1);
            }
        }
    }

    /// Cheap scalar read for the future governor; no histogram access.
    pub(crate) fn count(&self) -> u64 {
        self.count
    }

    pub(crate) fn sum_nanos(&self) -> u128 {
        self.sum_nanos
    }

    /// Detached coherent snapshot: copies count/sum/max and the bucket array
    /// while the owning mutex is held, so a later record cannot change it.
    pub(crate) fn snapshot(&mut self, wall_ms: i64) -> TimerSnapshot {
        TimerSnapshot {
            count: self.count,
            sum_nanos: self.sum_nanos,
            max_nanos: self.max.poll(wall_ms),
            buckets: self.histogram.as_deref().map(|buckets| Box::new(*buckets)),
        }
    }
}

/// Detached timer snapshot. Bucket counts are owned copies, not a live view.
#[derive(Debug)]
pub(crate) struct TimerSnapshot {
    pub(crate) count: u64,
    pub(crate) sum_nanos: u128,
    pub(crate) max_nanos: u64,
    pub(crate) buckets: Option<HistogramBuckets>,
}

impl TimerSnapshot {
    pub(crate) fn sum_seconds(&self) -> f64 {
        self.sum_nanos as f64 / 1_000_000_000.0
    }

    pub(crate) fn max_seconds(&self) -> f64 {
        self.max_nanos as f64 / 1_000_000_000.0
    }

    /// Cumulative count at an ascending numeric boundary index.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn cumulative_at(&self, index: usize) -> u64 {
        self.buckets
            .as_deref()
            .map_or(0, |buckets| buckets[..=index].iter().sum())
    }
}

/// Which public door admitted the execution; decides the completion `path` tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimerPath {
    Sync,
    Async,
}

impl TimerPath {
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Sync => 0,
            Self::Async => 1,
        }
    }

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Sync => "sync",
            Self::Async => "async",
        }
    }
}

/// Source `Metrics.completion` outcome classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimerOutcome {
    Success,
    Error,
    Timeout,
}

impl TimerOutcome {
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Success => 0,
            Self::Error => 1,
            Self::Timeout => 2,
        }
    }

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::Timeout => "timeout",
        }
    }
}

/// Terminal e2e/completion observation derived while the answer is borrowed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TerminalTiming {
    pub(crate) admitted_at: Instant,
    pub(crate) settled_at: Instant,
    pub(crate) path: TimerPath,
    pub(crate) outcome: TimerOutcome,
}

/// One active attempt's measurable timing state.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AttemptTiming {
    pub(crate) enqueued_at: Instant,
    pub(crate) started_at: Option<Instant>,
    pub(crate) cold: bool,
    pub(crate) init_ms: Option<i64>,
}

/// `NO_ATTEMPT` versus a real attempt. Retry exhaustion, administrative expiry
/// and passive queue settlements use `NoAttempt` and skip attempt timers.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ActiveTiming {
    NoAttempt,
    Attempt(AttemptTiming),
}

/// Per-generation timer ownership. BASIC allocates only the two required
/// summaries; detailed profiles allocate the remaining timers and fixed
/// histograms once per function.
#[derive(Debug)]
pub(crate) struct FunctionTimers {
    latency: TimerState,
    e2e: TimerState,
    detailed: Option<Box<DetailedTimers>>,
}

impl FunctionTimers {
    pub(crate) fn new(wall_ms: i64, detailed: bool) -> Self {
        let detailed_storage = detailed.then(|| {
            Box::new(DetailedTimers {
                init: TimerState::new(wall_ms, true),
                queue_wait: TimerState::new(wall_ms, true),
                completion: [
                    [
                        TimerState::new(wall_ms, true),
                        TimerState::new(wall_ms, true),
                        TimerState::new(wall_ms, true),
                    ],
                    [
                        TimerState::new(wall_ms, true),
                        TimerState::new(wall_ms, true),
                        TimerState::new(wall_ms, true),
                    ],
                ],
            })
        });
        Self {
            latency: TimerState::new(wall_ms, detailed),
            e2e: TimerState::new(wall_ms, detailed),
            detailed: detailed_storage,
        }
    }

    /// Records one terminal settlement. E2e and the path/outcome completion
    /// series always fire; attempt timers fire only for a real active attempt.
    pub(crate) fn record_terminal(
        &mut self,
        wall_ms: i64,
        terminal: TerminalTiming,
        active: ActiveTiming,
    ) {
        let e2e_nanos = millis_to_nanos(
            terminal
                .settled_at
                .saturating_duration_since(terminal.admitted_at)
                .as_millis(),
        );
        self.e2e.record(e2e_nanos, wall_ms);
        if let Some(detailed) = &mut self.detailed {
            detailed.completion[terminal.path.index()][terminal.outcome.index()]
                .record(e2e_nanos, wall_ms);
        }
        let ActiveTiming::Attempt(attempt) = active else {
            return;
        };
        if attempt.cold
            && let Some(init_ms) = attempt.init_ms
            && init_ms >= 0
            && let Some(detailed) = &mut self.detailed
        {
            detailed
                .init
                .record(millis_to_nanos(init_ms as u128), wall_ms);
        }
        let Some(started_at) = attempt.started_at else {
            return;
        };
        if let Some(service) = terminal.settled_at.checked_duration_since(started_at) {
            self.latency
                .record(millis_to_nanos(service.as_millis()), wall_ms);
        }
        if let Some(wait) = started_at.checked_duration_since(attempt.enqueued_at)
            && let Some(detailed) = &mut self.detailed
        {
            detailed
                .queue_wait
                .record(millis_to_nanos(wait.as_millis()), wall_ms);
        }
    }

    /// Detached coherent snapshot of the whole function timer owner. Callers
    /// hold the function's timer mutex for this call and render after release.
    pub(crate) fn snapshot(&mut self, wall_ms: i64) -> FunctionTimerSnapshot {
        let detailed = self.detailed.as_mut().map(|detailed| {
            let sync = [
                detailed.completion[0][0].snapshot(wall_ms),
                detailed.completion[0][1].snapshot(wall_ms),
                detailed.completion[0][2].snapshot(wall_ms),
            ];
            let async_ = [
                detailed.completion[1][0].snapshot(wall_ms),
                detailed.completion[1][1].snapshot(wall_ms),
                detailed.completion[1][2].snapshot(wall_ms),
            ];
            DetailedTimerSnapshot {
                init: detailed.init.snapshot(wall_ms),
                queue_wait: detailed.queue_wait.snapshot(wall_ms),
                completion: [sync, async_],
            }
        });
        FunctionTimerSnapshot {
            latency: self.latency.snapshot(wall_ms),
            e2e: self.e2e.snapshot(wall_ms),
            detailed,
        }
    }

    /// Cheap governor scalars from the same timer authority as export.
    #[allow(dead_code)] // consumed by the forthcoming governor increment
    pub(crate) fn service_totals(&self) -> (u64, u128) {
        (self.latency.count(), self.latency.sum_nanos())
    }

    #[allow(dead_code)] // consumed by the forthcoming governor increment
    pub(crate) fn e2e_totals(&self) -> (u64, u128) {
        (self.e2e.count(), self.e2e.sum_nanos())
    }
}

/// One optional detailed allocation: init, queue wait and the six completion
/// series. BASIC never constructs it.
#[derive(Debug)]
struct DetailedTimers {
    init: TimerState,
    queue_wait: TimerState,
    completion: [[TimerState; 3]; 2],
}

/// Detached per-function snapshot. Every bucket array is an owned copy.
#[derive(Debug)]
pub(crate) struct FunctionTimerSnapshot {
    pub(crate) latency: TimerSnapshot,
    pub(crate) e2e: TimerSnapshot,
    pub(crate) detailed: Option<DetailedTimerSnapshot>,
}

#[derive(Debug)]
pub(crate) struct DetailedTimerSnapshot {
    pub(crate) init: TimerSnapshot,
    pub(crate) queue_wait: TimerSnapshot,
    pub(crate) completion: [[TimerSnapshot; 3]; 2],
}

#[cfg(test)]
mod tests {
    use super::*;

    fn max_nanos(timer: &mut TimerState, wall_ms: i64) -> u64 {
        timer.snapshot(wall_ms).max_nanos
    }

    #[test]
    fn negative_samples_are_rejected_by_the_caller_and_zero_counts() {
        let mut timer = TimerState::new(0, true);
        // Callers never pass negative samples; the primitive accepts u64.
        timer.record(0, 0);
        assert_eq!(timer.count(), 1);
        assert_eq!(timer.sum_nanos(), 0);
        assert_eq!(max_nanos(&mut timer, 0), 0);
    }

    #[test]
    fn finite_bucket_labels_are_the_source_derived_68() {
        assert_eq!(BUCKET_LABELS.len(), 68);
        assert_eq!(BUCKET_LABELS[0], "0.001");
        assert_eq!(BUCKET_LABELS[67], "30.0");
        assert!(BUCKET_NANOS.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(BUCKET_LABELS[19], "0.016777216");
        assert_eq!(BUCKET_LABELS[59], "10.021590356");
    }

    #[test]
    fn histogram_buckets_are_cumulative_like_the_oracle() {
        let mut timer = TimerState::new(0, true);
        for sample in [
            0,
            1,
            999_999,
            1_000_000,
            2_000_000,
            60_000_000_000,
            61_000_000_000,
        ] {
            timer.record(sample, 0);
        }
        let snapshot = timer.snapshot(0);
        assert!(snapshot.buckets.is_some(), "detailed histogram");
        // 0/1/999999/1ms <= 1ms; 2ms <= 2.097151ms.
        assert_eq!(snapshot.cumulative_at(0), 4);
        assert_eq!(snapshot.cumulative_at(4), 5);
        assert_eq!(snapshot.count, 7);
        assert_eq!(snapshot.max_nanos, 61_000_000_000);
    }

    #[test]
    fn snapshot_is_detached_from_later_records() {
        let mut timer = TimerState::new(0, true);
        timer.record(1_000_000, 0);
        let snapshot = timer.snapshot(0);
        assert_eq!(snapshot.count, 1);
        assert_eq!(snapshot.cumulative_at(0), 1);
        assert_eq!(snapshot.sum_nanos, 1_000_000);

        // A later record must not mutate the already captured snapshot.
        timer.record(1_000_000, 0);
        assert_eq!(snapshot.count, 1);
        assert_eq!(snapshot.cumulative_at(0), 1);
        assert_eq!(snapshot.sum_nanos, 1_000_000);

        let fresh = timer.snapshot(0);
        assert_eq!(fresh.count, 2);
        assert_eq!(fresh.cumulative_at(0), 2);
        assert_eq!(fresh.sum_nanos, 2_000_000);
        assert_eq!(
            fresh.cumulative_at(FINITE_BUCKETS - 1),
            2,
            "finite buckets never exceed the frozen +Inf count"
        );
    }

    #[test]
    fn staged_max_expiry_matches_the_published_oracle() {
        let mut timer = TimerState::new(0, false);
        timer.record(61_000_000_000, 0);
        timer.record(2_000_000, 100_000);
        assert_eq!(max_nanos(&mut timer, 100_000), 61_000_000_000);
        assert_eq!(max_nanos(&mut timer, 179_999), 61_000_000_000);
        assert_eq!(max_nanos(&mut timer, 180_000), 2_000_000);
        assert_eq!(max_nanos(&mut timer, 239_999), 2_000_000);
        assert_eq!(max_nanos(&mut timer, 240_000), 0);
        // Count and sum remain cumulative when the maximum expires.
        assert_eq!(timer.count(), 2);
        assert_eq!(timer.sum_nanos(), 61_002_000_000);
    }

    #[test]
    fn wall_rollback_preserves_wall_boundaries() {
        let mut timer = TimerState::new(0, false);
        timer.record(61_000_000_000, 0);
        timer.record(2_000_000, 100_000);
        assert_eq!(max_nanos(&mut timer, 100_000), 61_000_000_000);
        assert_eq!(max_nanos(&mut timer, 40_000), 61_000_000_000);
        assert_eq!(max_nanos(&mut timer, 179_999), 61_000_000_000);
        assert_eq!(max_nanos(&mut timer, 180_000), 2_000_000);
        assert_eq!(max_nanos(&mut timer, 239_999), 2_000_000);
        assert_eq!(max_nanos(&mut timer, 240_000), 0);
    }

    #[test]
    fn nonzero_construction_phase_matches_the_published_oracle() {
        let mut timer = TimerState::new(7_000, false);
        timer.record(61_000_000_000, 7_000);
        assert_eq!(max_nanos(&mut timer, 107_000), 61_000_000_000);
        timer.record(2_000_000, 107_000);
        assert_eq!(max_nanos(&mut timer, 180_000), 61_000_000_000);
        assert_eq!(max_nanos(&mut timer, 186_999), 61_000_000_000);
        assert_eq!(max_nanos(&mut timer, 187_000), 2_000_000);
        assert_eq!(max_nanos(&mut timer, 246_999), 2_000_000);
        assert_eq!(max_nanos(&mut timer, 247_000), 0);
        timer.record(3_000_000, 600_000);
        assert_eq!(max_nanos(&mut timer, 600_000), 3_000_000);
        assert_eq!(max_nanos(&mut timer, 599_000), 3_000_000);
        assert_eq!(max_nanos(&mut timer, 726_999), 3_000_000);
        assert_eq!(max_nanos(&mut timer, 727_000), 0);
    }

    #[test]
    fn approved_d20_overflow_keeps_a_positive_u128_sum() {
        let mut timer = TimerState::new(0, true);
        timer.record(millis_to_nanos(i64::MAX as u128), 0);
        timer.record(millis_to_nanos(1), 0);
        assert_eq!(timer.count(), 2);
        let seconds = timer.snapshot(0).sum_seconds();
        assert!(
            (seconds - 9.223_372_036_855_776e9).abs() < 1.0,
            "positive D20 sum, got {seconds}"
        );
    }

    #[test]
    fn measured_state_sizes() {
        let function = std::mem::size_of::<FunctionTimers>();
        let detailed = std::mem::size_of::<DetailedTimers>();
        let timer = std::mem::size_of::<TimerState>();
        let snapshot = std::mem::size_of::<FunctionTimerSnapshot>();
        let buckets = FINITE_BUCKETS * std::mem::size_of::<u64>();
        // Printed for the handoff document; not an RSS claim.
        println!(
            "FunctionTimers={function} DetailedTimers={detailed} TimerState={timer} FunctionTimerSnapshot={snapshot} buckets={buckets}"
        );
        assert!(function > 0 && timer >= 40 && buckets == 544);
    }
}
