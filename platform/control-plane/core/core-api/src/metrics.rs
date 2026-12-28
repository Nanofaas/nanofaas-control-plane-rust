//! How a component describes the metrics it writes.

/// The profile a metric belongs to. Each profile shows its own metrics and those of
/// the profiles before it.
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
