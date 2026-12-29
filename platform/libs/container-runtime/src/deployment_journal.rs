//! Catalog journal records exchanged with a managed provider.

use std::collections::BTreeMap;

pub enum JournalPreparationFailure {
    ImagePull(String),
    Catalog(String),
    Provider,
}

pub struct PreparedJournal<P> {
    pub deployment: P,
    pub pending: BTreeMap<String, String>,
    pub published: BTreeMap<String, String>,
}

pub enum RecoveryAction {
    Cleanup,
    Restore,
    Unavailable(&'static str),
}

pub struct RecoveredJournal<R> {
    pub membership: R,
    pub endpoint: Option<String>,
    pub changed: bool,
}

pub struct JournaledReplicaTarget<'a> {
    pub function: &'a str,
    pub objects: &'a BTreeMap<String, String>,
    pub max_bytes: usize,
}

pub struct JournaledScale<'a> {
    pub name: &'a str,
    pub spec: &'a nanofaas_protocol::FunctionSpec,
    pub desired: u32,
    pub concurrency: i32,
    pub durable_objects: BTreeMap<String, String>,
    pub current_endpoint: Option<String>,
    pub saved_desired: Option<u32>,
    pub ownership_objects: &'a [BTreeMap<String, String>],
    pub max_bytes: usize,
}

pub enum JournaledScaleFailure<E> {
    Persistence(E),
    Catalog(String),
    Unavailable(String),
    Provider,
    Closed,
}
