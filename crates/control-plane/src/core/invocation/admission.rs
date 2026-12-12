//! Shared admission triggers used even when no forwarding strategy is installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OffloadTrigger {
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    Eager,
    Depth,
    #[cfg(any(
        feature = "sync-queue",
        offload_profiles,
        feature = "ordinary-offload-preview"
    ))]
    EstWait,
}

#[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
impl OffloadTrigger {
    pub(crate) const ALL: [Self; 3] = [Self::Eager, Self::Depth, Self::EstWait];

    pub(crate) fn label(self) -> &'static str {
        ["eager", "depth", "est_wait"][self as usize]
    }
}
