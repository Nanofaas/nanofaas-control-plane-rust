/// A started container with an address supplied by the runtime adapter.
#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerHandle {
    pub id: String,
    pub name: String,
    pub replica_index: i32,
    pub base_url: String,
}

/// An owned container from the runtime inventory. The immutable ID remains
/// usable for cleanup when the container is stopped or has no address.
#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedReplica {
    pub id: String,
    pub name: String,
    pub replica_index: i32,
    pub base_url: Option<String>,
    pub running: bool,
}
