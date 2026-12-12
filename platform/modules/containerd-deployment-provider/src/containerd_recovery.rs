//! Private durable identity for containerd attempts. The catalog owns
//! persistence and the lifecycle owns runtime validation and side effects.
//!
//! Version 2 stores a function-level intent and attempts keyed by replica
//! index. Version 1, the original single-attempt draft, is read at the same
//! catalog key and migrated in memory to index 1. Writes are always version 2.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::Path,
};

use serde::{
    Deserialize, Serialize,
    de::{self, MapAccess, Visitor},
};

use nanofaas_core_api::CONTAINERD_ATTEMPT_RECORD_KEY;

const VERSION_V1: u64 = 1;
const VERSION_V2: u64 = 2;

const DUPLICATE_INDEX: &str = "duplicate containerd replica index";
const INVALID_INDEX: &str = "invalid containerd replica index";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AttemptPhase {
    Pending,
    /// The previous attempt was cleaned and the function remains desired. The
    /// recorded identity is reserved for a replacement that may still need to
    /// be launched or published.
    Replacing,
    Published,
}

/// Function-level role of the durable record. `Cleanup` never permits
/// readoption; `Desired` keeps the function even when it has no attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AttemptIntent {
    Cleanup,
    Desired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecoveryLocation {
    pub socket_path: String,
    pub namespace: String,
    pub state_directory: String,
    pub receipt_directory: String,
}

impl RecoveryLocation {
    pub fn validate(&self) -> Result<(), RecordError> {
        for path in [
            &self.socket_path,
            &self.state_directory,
            &self.receipt_directory,
        ] {
            if !Path::new(path).is_absolute() || path.contains('\0') {
                return Err(RecordError::InvalidIdentity);
            }
        }
        if self.namespace.trim().is_empty() || self.namespace.contains('\0') {
            return Err(RecordError::InvalidIdentity);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AttemptIdentity {
    pub container_id: String,
    pub snapshot_key: String,
    pub parent_chain_id: String,
    pub lease_id: String,
    #[serde(with = "hex_token")]
    pub token: [u8; 16],
}

impl AttemptIdentity {
    fn validate(&self) -> Result<(), RecordError> {
        let mut lease_id = self.lease_id.bytes();
        if [
            &self.container_id,
            &self.snapshot_key,
            &self.parent_chain_id,
        ]
        .iter()
        .any(|value| value.trim().is_empty() || value.contains('\0'))
            || self.snapshot_key == self.parent_chain_id
            || !lease_id
                .next()
                .is_some_and(|byte| byte.is_ascii_alphanumeric())
            || !lease_id.all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            return Err(RecordError::InvalidIdentity);
        }
        Ok(())
    }
}

/// One replica attempt. The phase remains per attempt; the intent remains
/// function-level.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AttemptRecord {
    pub phase: AttemptPhase,
    pub location: RecoveryLocation,
    pub identity: AttemptIdentity,
}

impl AttemptRecord {
    pub fn pending(location: RecoveryLocation, identity: AttemptIdentity) -> Self {
        Self {
            phase: AttemptPhase::Pending,
            location,
            identity,
        }
    }

    pub fn verify_location(&self, configured: &RecoveryLocation) -> Result<(), RecordError> {
        if &self.location != configured {
            return Err(RecordError::LocationMismatch);
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), RecordError> {
        self.location.validate()?;
        self.identity.validate()
    }
}

/// Version 2 catalog envelope. The version field is private so callers can
/// only construct the current version; deserialization accepts the field but
/// validation rejects anything other than version 2.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AttemptsRecord {
    version: u64,
    pub intent: AttemptIntent,
    #[serde(deserialize_with = "deserialize_attempts")]
    pub attempts: BTreeMap<u32, AttemptRecord>,
}

impl AttemptsRecord {
    pub fn new(intent: AttemptIntent, attempts: BTreeMap<u32, AttemptRecord>) -> Self {
        Self {
            version: VERSION_V2,
            intent,
            attempts,
        }
    }

    pub fn single(intent: AttemptIntent, record: AttemptRecord) -> Self {
        Self::new(intent, BTreeMap::from([(1, record)]))
    }

    pub fn single_attempt(&self) -> Result<&AttemptRecord, RecordError> {
        if self.attempts.len() != 1 {
            return Err(RecordError::NotSingle);
        }
        self.attempts.get(&1).ok_or(RecordError::NotSingle)
    }

    pub fn validate(&self) -> Result<(), RecordError> {
        if self.version != VERSION_V2 {
            return Err(RecordError::UnsupportedVersion(self.version));
        }
        for (index, attempt) in &self.attempts {
            if *index == 0 {
                return Err(RecordError::InvalidIndex);
            }
            attempt.validate()?;
        }
        validate_unique(self.attempts.values())
    }
}

/// Original version-1 shape, accepted only when read from the catalog.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LegacyAttemptRecord {
    #[serde(rename = "version")]
    _version: u64,
    phase: AttemptPhase,
    location: RecoveryLocation,
    identity: AttemptIdentity,
}

impl LegacyAttemptRecord {
    fn into_current(self) -> AttemptRecord {
        AttemptRecord {
            phase: self.phase,
            location: self.location,
            identity: self.identity,
        }
    }
}

pub use super::api::RecordError;

/// Absence can denote a legacy catalog. A present malformed record always fails.
/// Version 1 is migrated to a version-2 envelope with the original attempt at
/// index 1 and its function-level intent derived from the phase.
pub fn read(
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<Option<AttemptsRecord>, RecordError> {
    let record = decode_for_startup(objects, max_bytes)?;
    if let Some(record) = &record {
        record.validate()?;
    }
    Ok(record)
}

/// Retain the decoded ownership claims even if validation later rejects a
/// record. Startup checks their uniqueness across the whole catalog.
pub fn decode_for_startup(
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<Option<AttemptsRecord>, RecordError> {
    let Some(value) = objects.get(CONTAINERD_ATTEMPT_RECORD_KEY) else {
        return Ok(None);
    };
    if value.len() > max_bytes {
        return Err(RecordError::TooLarge);
    }
    #[derive(Deserialize)]
    struct Version {
        version: u64,
    }
    let version: Version = serde_json::from_str(value).map_err(|_| RecordError::InvalidJson)?;
    match version.version {
        VERSION_V1 => {
            let legacy: LegacyAttemptRecord =
                serde_json::from_str(value).map_err(|_| RecordError::InvalidJson)?;
            let intent = match legacy.phase {
                AttemptPhase::Pending => AttemptIntent::Cleanup,
                AttemptPhase::Replacing | AttemptPhase::Published => AttemptIntent::Desired,
            };
            Ok(Some(AttemptsRecord::single(intent, legacy.into_current())))
        }
        VERSION_V2 => {
            let record: AttemptsRecord = serde_json::from_str(value).map_err(map_json_error)?;
            Ok(Some(record))
        }
        other => Err(RecordError::UnsupportedVersion(other)),
    }
}

/// Checked projection used by the current single-replica runtime paths. It
/// never selects an arbitrary attempt: the envelope must contain exactly
/// replica index 1.
pub fn read_single(
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<Option<AttemptRecord>, RecordError> {
    read(objects, max_bytes)?
        .map(|record| record.single_attempt().cloned())
        .transpose()
}

pub fn store(
    objects: &mut BTreeMap<String, String>,
    record: &AttemptsRecord,
    max_bytes: usize,
) -> Result<(), RecordError> {
    record.validate()?;
    let encoded = serde_json::to_string(record).map_err(|_| RecordError::InvalidJson)?;
    if encoded.len() > max_bytes {
        return Err(RecordError::TooLarge);
    }
    objects.insert(CONTAINERD_ATTEMPT_RECORD_KEY.to_owned(), encoded);
    Ok(())
}

/// Encode one attempt under replica index 1. The intent is supplied by the
/// caller because it is a function-level role, not an attempt phase.
pub fn store_single(
    objects: &mut BTreeMap<String, String>,
    intent: AttemptIntent,
    record: &AttemptRecord,
    max_bytes: usize,
) -> Result<(), RecordError> {
    store(
        objects,
        &AttemptsRecord::single(intent, record.clone()),
        max_bytes,
    )
}

/// Call on all attempts for one validated recovery location before runtime I/O.
pub fn validate_unique<'a>(
    records: impl IntoIterator<Item = &'a AttemptRecord>,
) -> Result<(), RecordError> {
    let mut tokens = BTreeSet::new();
    let mut containers = BTreeSet::new();
    let mut snapshots = BTreeSet::new();
    let mut leases = BTreeSet::new();
    for record in records {
        let identity = &record.identity;
        for (unique, field) in [
            (tokens.insert(identity.token), "token"),
            (containers.insert(&identity.container_id), "container ID"),
            (snapshots.insert(&identity.snapshot_key), "snapshot key"),
            (leases.insert(&identity.lease_id), "lease ID"),
        ] {
            if !unique {
                return Err(RecordError::Duplicate(field));
            }
        }
    }
    Ok(())
}

fn map_json_error(error: serde_json::Error) -> RecordError {
    let message = error.to_string();
    if message.starts_with(DUPLICATE_INDEX) {
        RecordError::DuplicateIndex
    } else if message.starts_with(INVALID_INDEX) {
        RecordError::InvalidIndex
    } else {
        RecordError::InvalidJson
    }
}

fn deserialize_attempts<'de, D>(deserializer: D) -> Result<BTreeMap<u32, AttemptRecord>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct AttemptsVisitor;

    impl<'de> Visitor<'de> for AttemptsVisitor {
        type Value = BTreeMap<u32, AttemptRecord>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a map from replica index to attempt")
        }

        fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
        where
            A: MapAccess<'de>,
        {
            let mut attempts = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, AttemptRecord>()? {
                let index = key
                    .parse::<u32>()
                    .map_err(|_| de::Error::custom(INVALID_INDEX))?;
                if index == 0 || index.to_string() != key {
                    return Err(de::Error::custom(INVALID_INDEX));
                }
                if attempts.insert(index, value).is_some() {
                    return Err(de::Error::custom(DUPLICATE_INDEX));
                }
            }
            Ok(attempts)
        }
    }

    deserializer.deserialize_map(AttemptsVisitor)
}

mod hex_token {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(token: &[u8; 16], out: S) -> Result<S::Ok, S::Error> {
        out.serialize_str(&format!("{:032x}", u128::from_be_bytes(*token)))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<[u8; 16], D::Error> {
        let value = String::deserialize(input)?;
        if value.len() != 32
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(D::Error::custom("expected 32 lowercase hex digits"));
        }
        u128::from_str_radix(&value, 16)
            .map(u128::to_be_bytes)
            .map_err(D::Error::custom)
    }
}
