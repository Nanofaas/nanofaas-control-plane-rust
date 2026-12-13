//! Shared admission triggers used even when no forwarding strategy is installed.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffloadTrigger {
    Eager,
    Depth,
    EstWait,
}

impl OffloadTrigger {
    pub const ALL: [Self; 3] = [Self::Eager, Self::Depth, Self::EstWait];

    pub fn label(self) -> &'static str {
        match self {
            Self::Eager => "eager",
            Self::Depth => "depth",
            Self::EstWait => "est_wait",
        }
    }
}
