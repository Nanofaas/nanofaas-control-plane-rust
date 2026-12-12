#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildError {
    CpuPrecision,
    CpuQuantity,
    HpaMaxReplicasMissing,
}
