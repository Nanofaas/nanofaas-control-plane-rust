//! How a component describes the metrics it writes, and compares two readings of them.

/// The profile a metric belongs to. Each profile shows its own metrics and those of
/// the profiles before it.
/// No metric of the platform is at `Soak`: the profile shows what `Advanced` does, and
/// keeps its name for who sets it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    #[default]
    Basic,
    Advanced,
    Soak,
}

impl Level {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Basic => "basic",
            Self::Advanced => "advanced",
            Self::Soak => "soak",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Counter,
    Gauge,
    /// Count and sum. A recorded maximum becomes a gauge of its own, `<name>_max`.
    Summary,
}

/// One metric, declared next to the code that writes it.
#[derive(Clone, Copy, Debug)]
pub struct Family {
    /// The name `management.metrics.enable` uses, the same as on the Java server.
    pub meter: &'static str,
    /// The name Prometheus sees.
    pub name: &'static str,
    pub help: &'static str,
    pub kind: Kind,
    pub level: Level,
    /// The level of the series of single functions, when it is not `level`.
    pub per_function: Option<Level>,
    /// A summary becomes a histogram from this level on.
    pub histogram_from: Option<Level>,
}

impl Family {
    pub const fn counter(name: &'static str, help: &'static str) -> Self {
        Self::new(Kind::Counter, name, help)
    }

    pub const fn gauge(name: &'static str, help: &'static str) -> Self {
        Self::new(Kind::Gauge, name, help)
    }

    pub const fn summary(name: &'static str, help: &'static str) -> Self {
        Self::new(Kind::Summary, name, help)
    }

    const fn new(kind: Kind, name: &'static str, help: &'static str) -> Self {
        Self {
            meter: name,
            name,
            help,
            kind,
            level: Level::Basic,
            per_function: None,
            histogram_from: None,
        }
    }

    pub const fn meter(mut self, meter: &'static str) -> Self {
        self.meter = meter;
        self
    }

    pub const fn level(mut self, level: Level) -> Self {
        self.level = level;
        self
    }

    pub const fn per_function(mut self, level: Level) -> Self {
        self.per_function = Some(level);
        self
    }

    pub const fn histogram_from(mut self, level: Level) -> Self {
        self.histogram_from = Some(level);
        self
    }
}

/// How much a counter grew. None when it went down: it started again, and nobody knows.
pub fn increase(earlier: f64, later: f64) -> Option<f64> {
    (later >= earlier).then_some(later - earlier)
}

/// What a timer of one function had counted at one moment. A plain counter has no total.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TimerReading {
    pub generation: u64,
    pub count: u64,
    pub total_ms: f64,
    pub at_ms: i64,
}

/// None means that nobody knows, and is not zero: there is no earlier reading, it is of another
/// version of the function, a count went down, or no time passed.
impl TimerReading {
    /// How many in a second: zero when nothing happened.
    pub fn per_second_since(&self, earlier: Option<&Self>) -> Option<f64> {
        let earlier = self.comparable(earlier)?;
        let elapsed_ms = self.at_ms.saturating_sub(earlier.at_ms) as f64;
        Some(self.ended_since(earlier)? * 1000.0 / elapsed_ms)
    }

    /// How long what ended took on average. None also when nothing ended.
    pub fn mean_ms_since(&self, earlier: Option<&Self>) -> Option<f64> {
        let earlier = self.comparable(earlier)?;
        let ended = self.ended_since(earlier)?;
        let total_ms = increase(earlier.total_ms, self.total_ms)?;
        (ended > 0.0).then(|| total_ms / ended)
    }

    fn comparable<'a>(&self, earlier: Option<&'a Self>) -> Option<&'a Self> {
        earlier.filter(|it| it.generation == self.generation && it.at_ms < self.at_ms)
    }

    fn ended_since(&self, earlier: &Self) -> Option<f64> {
        increase(earlier.count as f64, self.count as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EARLIER: TimerReading = TimerReading {
        generation: 1,
        count: 10,
        total_ms: 100.0,
        at_ms: 1000,
    };

    fn later(count: u64, total_ms: f64) -> TimerReading {
        TimerReading {
            count,
            total_ms,
            at_ms: 3000,
            ..EARLIER
        }
    }

    #[test]
    fn a_counter_that_went_down_says_nothing() {
        assert_eq!(increase(3.0, 8.0), Some(5.0));
        assert_eq!(increase(3.0, 3.0), Some(0.0));
        assert_eq!(increase(3.0, 2.0), None);
        assert_eq!(increase(f64::NAN, 2.0), None);
        assert_eq!(increase(2.0, f64::NAN), None);
    }

    #[test]
    fn two_readings_say_what_happened_in_between() {
        let now = later(16, 220.0);
        assert_eq!(now.per_second_since(Some(&EARLIER)), Some(3.0));
        assert_eq!(now.mean_ms_since(Some(&EARLIER)), Some(20.0));
    }

    #[test]
    fn nothing_happened_is_a_rate_of_zero_without_a_mean() {
        let now = later(10, 100.0);
        assert_eq!(now.per_second_since(Some(&EARLIER)), Some(0.0));
        assert_eq!(now.mean_ms_since(Some(&EARLIER)), None);
    }

    #[test]
    fn what_cannot_be_compared_is_unknown() {
        let now = later(16, 220.0);
        let replaced = TimerReading {
            generation: 2,
            ..now
        };
        let restarted = later(9, 90.0);
        let same_moment = TimerReading {
            at_ms: EARLIER.at_ms,
            ..now
        };
        let clock_went_back = TimerReading { at_ms: 500, ..now };
        for (reading, earlier) in [
            (now, None),
            (replaced, Some(&EARLIER)),
            (restarted, Some(&EARLIER)),
            (same_moment, Some(&EARLIER)),
            (clock_went_back, Some(&EARLIER)),
        ] {
            assert_eq!(reading.per_second_since(earlier), None, "{reading:?}");
            assert_eq!(reading.mean_ms_since(earlier), None, "{reading:?}");
        }
    }
}
