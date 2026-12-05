//! Private durable identity for one containerd attempt. The catalog owns
//! persistence and the lifecycle owns runtime validation and side effects.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::Path,
};

use serde::{Deserialize, Serialize};

use crate::deployment_result::CONTAINERD_ATTEMPT_RECORD_KEY;

const VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum AttemptPhase {
    Pending,
    /// The previous attempt was cleaned and the function remains desired. The
    /// recorded identity is reserved for a replacement that may still need to
    /// be launched or published.
    Replacing,
    Published,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct RecoveryLocation {
    pub(crate) socket_path: String,
    pub(crate) namespace: String,
    pub(crate) state_directory: String,
    pub(crate) receipt_directory: String,
}

impl RecoveryLocation {
    pub(crate) fn validate(&self) -> Result<(), RecordError> {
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
pub(crate) struct AttemptIdentity {
    pub(crate) container_id: String,
    pub(crate) snapshot_key: String,
    pub(crate) parent_chain_id: String,
    pub(crate) lease_id: String,
    #[serde(with = "hex_token")]
    pub(crate) token: [u8; 16],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct AttemptRecord {
    version: u32,
    pub(crate) phase: AttemptPhase,
    pub(crate) location: RecoveryLocation,
    pub(crate) identity: AttemptIdentity,
}

impl AttemptRecord {
    pub(crate) fn pending(location: RecoveryLocation, identity: AttemptIdentity) -> Self {
        Self {
            version: VERSION,
            phase: AttemptPhase::Pending,
            location,
            identity,
        }
    }

    pub(crate) fn verify_location(&self, configured: &RecoveryLocation) -> Result<(), RecordError> {
        if &self.location != configured {
            return Err(RecordError::LocationMismatch);
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<(), RecordError> {
        if self.version != VERSION {
            return Err(RecordError::UnsupportedVersion(self.version));
        }
        self.location.validate()?;
        let identity = &self.identity;
        let mut lease_id = identity.lease_id.bytes();
        if [
            &identity.container_id,
            &identity.snapshot_key,
            &identity.parent_chain_id,
        ]
        .iter()
        .any(|value| value.trim().is_empty() || value.contains('\0'))
            || identity.snapshot_key == identity.parent_chain_id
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

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RecordError {
    TooLarge,
    InvalidJson,
    UnsupportedVersion(u32),
    InvalidIdentity,
    LocationMismatch,
    Duplicate(&'static str),
}

impl fmt::Display for RecordError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => {
                out.write_str("containerd attempt record exceeds the catalog byte budget")
            }
            Self::InvalidJson => out.write_str("invalid containerd attempt JSON"),
            Self::UnsupportedVersion(version) => {
                write!(out, "unsupported containerd attempt version {version}")
            }
            Self::InvalidIdentity => out.write_str("invalid containerd attempt identity"),
            Self::LocationMismatch => {
                out.write_str("containerd socket, namespace or private directories changed")
            }
            Self::Duplicate(field) => write!(out, "duplicate containerd attempt {field}"),
        }
    }
}

impl std::error::Error for RecordError {}

/// Absence can denote a legacy catalog. A present malformed record always fails.
pub(crate) fn read(
    objects: &BTreeMap<String, String>,
    max_bytes: usize,
) -> Result<Option<AttemptRecord>, RecordError> {
    let Some(value) = objects.get(CONTAINERD_ATTEMPT_RECORD_KEY) else {
        return Ok(None);
    };
    if value.len() > max_bytes {
        return Err(RecordError::TooLarge);
    }
    let record: AttemptRecord =
        serde_json::from_str(value).map_err(|_| RecordError::InvalidJson)?;
    record.validate()?;
    Ok(Some(record))
}

pub(crate) fn store(
    objects: &mut BTreeMap<String, String>,
    record: &AttemptRecord,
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

/// Call on the records for one validated recovery location before runtime I/O.
pub(crate) fn validate_unique<'a>(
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
