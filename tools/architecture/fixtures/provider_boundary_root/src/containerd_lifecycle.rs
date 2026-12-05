use crate::container_ports::HostPortAllocator;
use crate::container_readiness::ReadinessProbe;
use crate::containerd_recovery::AttemptRecord;

pub struct ContainerdConfig;
pub struct PreparedAttempt;

fn probe() {
    let _ = ReadinessProbe::new();
}
