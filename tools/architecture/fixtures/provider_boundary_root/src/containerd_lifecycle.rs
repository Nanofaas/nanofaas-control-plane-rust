use crate::container_one_shot::OneShotReplica as LocalSlot;
pub use crate::container_one_shot::OneShotReplica;
use crate::container_ports::HostPortAllocator;
use crate::container_readiness::ReadinessProbe;
use crate::containerd_recovery::AttemptRecord;

pub struct ContainerdConfig;
pub struct PreparedAttempt;

fn probe() {
    let _ = ReadinessProbe::new();
}

fn slot() -> Option<LocalSlot> {
    None
}

pub fn from_settings() -> ContainerdConfig {
    ContainerdConfig
}
