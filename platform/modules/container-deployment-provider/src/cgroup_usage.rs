//! What the kernel has counted for a container, in version 2 of cgroups.

use nanofaas_execution_runtime::usage::ReplicaUsage;
use std::path::Path;
use std::time::SystemTime;

/// These files are answers of the kernel, not of a disk: reading them does not wait.
pub fn read(cgroup: &Path, replica_id: &str) -> Result<ReplicaUsage, String> {
    let micros = entry(&cgroup.join("cpu.stat"), "usage_usec ")?;
    let memory = entry(&cgroup.join("memory.current"), "")?;
    let cache = entry(&cgroup.join("memory.stat"), "inactive_file ")?;
    Ok(ReplicaUsage {
        replica_id: replica_id.to_owned(),
        at: SystemTime::now(),
        cpu_seconds: micros as f64 / 1e6,
        memory_bytes: memory.saturating_sub(cache),
    })
}

fn entry(file: &Path, name: &str) -> Result<u64, String> {
    let content = std::fs::read_to_string(file);
    let content = content.map_err(|error| format!("{}: {error}", file.display()))?;
    let mut values = content.lines().filter_map(|line| line.strip_prefix(name));
    values
        .find_map(|value| value.parse().ok())
        .ok_or_else(|| format!("no {}in {}", name, file.display()))
}
