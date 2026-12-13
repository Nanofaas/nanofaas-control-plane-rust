//! Shared durable atomic file publication.

pub(crate) use nanofaas_core_services::atomic_file::{
    ReplaceError, create_exclusive, create_private_dirs, create_temporary, replace, sync_directory,
};
#[cfg(test)]
pub(crate) use nanofaas_core_services::atomic_file::test_hooks;
#[cfg(all(unix, any(test, feature = "containerd-backend")))]
pub(crate) use crate::bounded_json::{JsonEncodeError, serialize_json_bounded};
