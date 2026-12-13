//! Durable CNI data for one catalog-owned containerd attempt.
//!
//! The catalog writer serializes operations for each token under a private
//! state directory. Create the receipt before ADD. Keep it until the task,
//! CNI chain and namespace have been released. Only the ADD result can change.

use std::{
    fmt,
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use nanofaas_core_services::atomic_file::{self, ReplaceError};
use nanofaas_core_services::bounded_json::{JsonEncodeError, serialize_json_bounded};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CniAttachmentRecord {
    token: String,
    namespace: String,
    container_id: String,
    pub conflist: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add_result: Option<Value>,
}

#[derive(Debug)]
pub enum CniAttachmentError {
    Missing,
    InvalidToken,
    InvalidInput(&'static str),
    InvalidContents,
    IdentityMismatch,
    AlreadyExists,
    TooLarge { limit: usize },
    Io(io::Error),
    Serialize(serde_json::Error),
    NotCommitted(io::Error),
    CommitUncertain(io::Error),
}

pub struct CniAttachmentStore {
    state_directory: PathBuf,
    max_bytes: usize,
}

impl CniAttachmentStore {
    pub fn new(state_directory: impl Into<PathBuf>, max_bytes: usize) -> Self {
        Self {
            state_directory: state_directory.into(),
            max_bytes,
        }
    }

    pub fn create(
        &self,
        token: &str,
        namespace: &str,
        container_id: &str,
        conflist: Value,
    ) -> Result<(), CniAttachmentError> {
        let path = self.record_path(token)?;
        if namespace.trim().is_empty() || container_id.trim().is_empty() || !conflist.is_object() {
            return Err(CniAttachmentError::InvalidInput(
                "requires a namespace, a container ID and a conflist object",
            ));
        }
        match fs::symlink_metadata(&path) {
            Ok(_) => return Err(CniAttachmentError::AlreadyExists),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(CniAttachmentError::Io(error)),
        }
        self.save(
            &path,
            &CniAttachmentRecord {
                token: token.to_owned(),
                namespace: namespace.to_owned(),
                container_id: container_id.to_owned(),
                conflist,
                add_result: None,
            },
        )
    }

    pub fn read_owned(
        &self,
        token: &str,
        namespace: &str,
        container_id: &str,
    ) -> Result<CniAttachmentRecord, CniAttachmentError> {
        let path = self.record_path(token)?;
        self.read_matching(&path, token, namespace, container_id)
    }

    pub fn update_result(
        &self,
        token: &str,
        namespace: &str,
        container_id: &str,
        add_result: Value,
    ) -> Result<(), CniAttachmentError> {
        if !add_result.is_object() {
            return Err(CniAttachmentError::InvalidInput(
                "ADD result must be an object",
            ));
        }
        let path = self.record_path(token)?;
        let mut record = self.read_matching(&path, token, namespace, container_id)?;
        record.add_result = Some(add_result);
        self.save(&path, &record)
    }

    pub fn remove(
        &self,
        token: &str,
        namespace: &str,
        container_id: &str,
    ) -> Result<(), CniAttachmentError> {
        let path = self.record_path(token)?;
        self.read_matching(&path, token, namespace, container_id)?;
        fs::remove_file(path).map_err(CniAttachmentError::NotCommitted)?;
        atomic_file::sync_directory(&self.state_directory)
            .map_err(CniAttachmentError::CommitUncertain)
    }

    fn record_path(&self, token: &str) -> Result<PathBuf, CniAttachmentError> {
        if token.len() != 32
            || !token
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(CniAttachmentError::InvalidToken);
        }
        Ok(self.state_directory.join(format!("{token}.json")))
    }

    fn read_matching(
        &self,
        path: &Path,
        token: &str,
        namespace: &str,
        container_id: &str,
    ) -> Result<CniAttachmentRecord, CniAttachmentError> {
        let metadata = fs::symlink_metadata(path).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                CniAttachmentError::Missing
            } else {
                CniAttachmentError::Io(error)
            }
        })?;
        if !metadata.is_file() {
            return Err(CniAttachmentError::InvalidContents);
        }

        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|file| {
                file.take(self.max_bytes.saturating_add(1) as u64)
                    .read_to_end(&mut bytes)
            })
            .map_err(CniAttachmentError::Io)?;
        if bytes.len() > self.max_bytes {
            return Err(CniAttachmentError::TooLarge {
                limit: self.max_bytes,
            });
        }
        let record: CniAttachmentRecord =
            serde_json::from_slice(&bytes).map_err(|_| CniAttachmentError::InvalidContents)?;
        if record.token != token
            || record.namespace.trim().is_empty()
            || record.container_id.trim().is_empty()
            || !record.conflist.is_object()
            || record
                .add_result
                .as_ref()
                .is_some_and(|result| !result.is_object())
        {
            return Err(CniAttachmentError::InvalidContents);
        }
        if record.namespace != namespace || record.container_id != container_id {
            return Err(CniAttachmentError::IdentityMismatch);
        }
        Ok(record)
    }

    fn save(&self, path: &Path, record: &CniAttachmentRecord) -> Result<(), CniAttachmentError> {
        let bytes =
            serialize_json_bounded(record, self.max_bytes).map_err(|error| match error {
                JsonEncodeError::TooLarge { limit } => CniAttachmentError::TooLarge { limit },
                JsonEncodeError::Serialize(error) => CniAttachmentError::Serialize(error),
            })?;
        atomic_file::replace(path, &bytes, ".cni-attachment-", ".json.tmp").map_err(|error| {
            match error {
                ReplaceError::NotCommitted(error) => CniAttachmentError::NotCommitted(error),
                ReplaceError::CommitUncertain(error) => CniAttachmentError::CommitUncertain(error),
            }
        })
    }
}

impl fmt::Display for CniAttachmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("CNI attachment record is missing"),
            Self::InvalidToken => f.write_str("attempt token must be 32 lowercase hex digits"),
            Self::InvalidInput(reason) => write!(f, "invalid CNI attachment input: {reason}"),
            Self::InvalidContents => f.write_str("invalid CNI attachment record contents"),
            Self::IdentityMismatch => f.write_str("CNI attachment record has a different identity"),
            Self::AlreadyExists => f.write_str("CNI attachment record already exists"),
            Self::TooLarge { limit } => write!(f, "CNI attachment record exceeds {limit} bytes"),
            Self::Io(error) => write!(f, "cannot access CNI attachment record: {error}"),
            Self::Serialize(error) => write!(f, "cannot serialize CNI attachment record: {error}"),
            Self::NotCommitted(error) => write!(f, "CNI attachment change did not commit: {error}"),
            Self::CommitUncertain(error) => {
                write!(f, "CNI attachment commit is uncertain: {error}")
            }
        }
    }
}

impl std::error::Error for CniAttachmentError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) | Self::NotCommitted(error) | Self::CommitUncertain(error) => {
                Some(error)
            }
            Self::Serialize(error) => Some(error),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nanofaas_core_services::atomic_file::test_hooks::{FaultPoint, arm};
    use serde_json::json;
    use std::{
        os::unix::fs::symlink,
        sync::atomic::{AtomicU64, Ordering},
    };

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";
    const NAMESPACE: &str = "test-daemon";
    const CONTAINER: &str = "test-r1";

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static SEQUENCE: AtomicU64 = AtomicU64::new(0);
            loop {
                let serial = SEQUENCE.fetch_add(1, Ordering::Relaxed);
                let path = std::env::temp_dir().join(format!(
                    "nanofaas-cni-attachment-{}-{serial}",
                    std::process::id()
                ));
                match fs::create_dir(&path) {
                    Ok(()) => return Self(path),
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(error) => panic!("create fixture directory: {error}"),
                }
            }
        }

        fn store(&self) -> CniAttachmentStore {
            CniAttachmentStore::new(&self.0, 4096)
        }

        fn record_path(&self) -> PathBuf {
            self.0.join(format!("{TOKEN}.json"))
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn conflist() -> Value {
        json!({
            "cniVersion": "1.0.0",
            "name": "../../not-a-path",
            "plugins": [{"type": "bridge"}]
        })
    }

    #[test]
    fn keeps_original_network_from_creation_through_release() {
        let fixture = Fixture::new();
        let store = fixture.store();
        store
            .create(TOKEN, NAMESPACE, CONTAINER, conflist())
            .unwrap();
        assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
        assert!(fixture.record_path().is_file());
        assert!(
            store
                .read_owned(TOKEN, NAMESPACE, CONTAINER)
                .unwrap()
                .add_result
                .is_none(),
            "a receipt before ADD has no result"
        );

        let result = json!({"ips": [{"address": "10.90.10.2/24"}]});
        store
            .update_result(TOKEN, NAMESPACE, CONTAINER, result.clone())
            .unwrap();
        let recovered = fixture
            .store()
            .read_owned(TOKEN, NAMESPACE, CONTAINER)
            .unwrap();
        assert_eq!(recovered.conflist, conflist());
        assert_eq!(recovered.add_result, Some(result));
        store.remove(TOKEN, NAMESPACE, CONTAINER).unwrap();
        assert!(matches!(
            store.read_owned(TOKEN, NAMESPACE, CONTAINER),
            Err(CniAttachmentError::Missing)
        ));
    }

    #[test]
    fn exact_identity_is_required_for_recovery_and_mutation() {
        let fixture = Fixture::new();
        let store = fixture.store();
        store
            .create(TOKEN, NAMESPACE, CONTAINER, conflist())
            .unwrap();
        let original = fs::read(fixture.record_path()).unwrap();
        assert!(matches!(
            store.create(TOKEN, "other-daemon", CONTAINER, json!({})),
            Err(CniAttachmentError::AlreadyExists)
        ));
        for (namespace, container) in [("other-daemon", CONTAINER), (NAMESPACE, "other-r1")] {
            assert!(matches!(
                store.read_owned(TOKEN, namespace, container),
                Err(CniAttachmentError::IdentityMismatch)
            ));
            assert!(matches!(
                store.update_result(TOKEN, namespace, container, json!({})),
                Err(CniAttachmentError::IdentityMismatch)
            ));
            assert!(matches!(
                store.remove(TOKEN, namespace, container),
                Err(CniAttachmentError::IdentityMismatch)
            ));
        }
        assert_eq!(fs::read(fixture.record_path()).unwrap(), original);
    }

    #[test]
    fn only_a_lowercase_hex_token_can_select_a_record_path() {
        let fixture = Fixture::new();
        for token in ["../other", "0123456789ABCDEF0123456789abcdef", "short"] {
            assert!(matches!(
                fixture
                    .store()
                    .create(token, NAMESPACE, CONTAINER, conflist()),
                Err(CniAttachmentError::InvalidToken)
            ));
        }
        assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
    }

    #[test]
    fn preserves_corrupt_records_and_does_not_follow_symlinks() {
        let fixture = Fixture::new();
        let store = fixture.store();
        let path = fixture.record_path();
        fs::write(&path, b"invalid JSON").unwrap();
        assert!(matches!(
            store.remove(TOKEN, NAMESPACE, CONTAINER),
            Err(CniAttachmentError::InvalidContents)
        ));
        assert_eq!(fs::read(&path).unwrap(), b"invalid JSON");

        fs::remove_file(&path).unwrap();
        store
            .create(TOKEN, NAMESPACE, CONTAINER, conflist())
            .unwrap();
        let moved = fixture.0.join("moved-record");
        fs::rename(&path, &moved).unwrap();
        symlink(&moved, &path).unwrap();
        assert!(matches!(
            store.read_owned(TOKEN, NAMESPACE, CONTAINER),
            Err(CniAttachmentError::InvalidContents)
        ));
        assert!(matches!(
            store.remove(TOKEN, NAMESPACE, CONTAINER),
            Err(CniAttachmentError::InvalidContents)
        ));
        assert!(path.is_symlink() && moved.is_file());
    }

    #[test]
    fn read_and_write_use_the_same_byte_limit() {
        let fixture = Fixture::new();
        let store = CniAttachmentStore::new(&fixture.0, 64);
        assert!(matches!(
            store.create(TOKEN, NAMESPACE, CONTAINER, conflist()),
            Err(CniAttachmentError::TooLarge { limit: 64 })
        ));
        assert!(!fixture.record_path().exists());
        fixture
            .store()
            .create(TOKEN, NAMESPACE, CONTAINER, conflist())
            .unwrap();
        assert!(matches!(
            store.read_owned(TOKEN, NAMESPACE, CONTAINER),
            Err(CniAttachmentError::TooLarge { limit: 64 })
        ));
    }

    #[test]
    fn distinguishes_precommit_failure_from_uncertain_commit() {
        let fixture = Fixture::new();
        let store = fixture.store();
        store
            .create(TOKEN, NAMESPACE, CONTAINER, conflist())
            .unwrap();

        arm(FaultPoint::AfterFileSync);
        assert!(matches!(
            store.update_result(TOKEN, NAMESPACE, CONTAINER, json!({})),
            Err(CniAttachmentError::NotCommitted(_))
        ));
        assert!(
            store
                .read_owned(TOKEN, NAMESPACE, CONTAINER)
                .unwrap()
                .add_result
                .is_none()
        );

        arm(FaultPoint::AfterRename);
        assert!(matches!(
            store.update_result(TOKEN, NAMESPACE, CONTAINER, json!({})),
            Err(CniAttachmentError::CommitUncertain(_))
        ));
        let record = store.read_owned(TOKEN, NAMESPACE, CONTAINER).unwrap();
        assert_eq!(record.add_result, Some(json!({})));
        assert_eq!(record.conflist, conflist());
    }
}
