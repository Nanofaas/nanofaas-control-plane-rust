//! Shared durable atomic file publication.

pub(crate) use nanofaas_core_services::atomic_file::{ReplaceError, replace};
#[cfg(test)]
pub(crate) use nanofaas_core_services::atomic_file::{create_temporary, test_hooks};
