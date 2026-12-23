//! Bounded P2P file I/O. The caller serializes saves and owns startup fallback.

use std::{
    ffi::OsString,
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use nanofaas_core_api::persistence::{ModuleRecordStore, RecordStoreError};
use nanofaas_core_services::atomic_file::{self, ReplaceError};

use crate::p2p_file_format::{FileState, P2pFile};

const MAX_BYTES: u64 = 4 * 1024 * 1024;

const SPACE: &str = "p2p-discovery";

pub enum P2pStateFile {
    File(PathBuf),
    Record {
        records: Arc<dyn ModuleRecordStore>,
        key: String,
    },
}

impl P2pStateFile {
    pub fn new(path: PathBuf) -> Self {
        Self::File(path)
    }

    /// Missing and empty files use the default model. Report invalid files
    /// so the caller can log the failure and continue with defaults.
    pub fn load(&self) -> io::Result<P2pFile> {
        match self {
            Self::File(path) => Self::read_bounded(path)?
                .as_deref()
                .map_or_else(|| Ok(P2pFile::default()), decode),
            Self::Record { records, key } => {
                let Some(bytes) = records.get(SPACE, key).map_err(io::Error::other)? else {
                    return Ok(P2pFile::default());
                };
                let text = std::str::from_utf8(&bytes).map_err(io::Error::other)?;
                let state = serde_saphyr::from_str(text).map_err(io::Error::other)?;
                Ok(P2pFile {
                    state,
                    ..P2pFile::default()
                })
            }
        }
    }

    pub fn save(&self, state: FileState) -> Result<(), ReplaceError> {
        let path = match self {
            Self::File(path) => path,
            Self::Record { records, key } => {
                let yaml = serde_saphyr::to_string(&state)
                    .map_err(|e| ReplaceError::NotCommitted(io::Error::other(e)))?;
                return records
                    .put(SPACE, key, yaml.as_bytes())
                    .map_err(|e| match e {
                        RecordStoreError::Io(e) | RecordStoreError::NotCommitted(e) => {
                            ReplaceError::NotCommitted(e)
                        }
                        RecordStoreError::CommitUncertain(e) => ReplaceError::CommitUncertain(e),
                    });
            }
        };
        let bytes = Self::read_bounded(path).map_err(ReplaceError::NotCommitted)?;
        let mut corrupt = None;
        let mut document = bytes.as_deref().map_or_else(P2pFile::default, |bytes| {
            decode(bytes).unwrap_or_else(|_| {
                corrupt = Some(bytes);
                P2pFile::default()
            })
        });
        document.state = state;
        let output = document
            .encode()
            .map_err(|error| ReplaceError::NotCommitted(io::Error::other(error)))?;
        if output.len() as u64 > MAX_BYTES {
            return Err(ReplaceError::NotCommitted(too_large()));
        }
        if let Some(bytes) = corrupt {
            Self::back_up(path, bytes).map_err(ReplaceError::NotCommitted)?;
        }
        atomic_file::replace(path, output.as_bytes(), ".p2p-state-", ".yaml.tmp")
    }

    fn read_bounded(path: &Path) -> io::Result<Option<Vec<u8>>> {
        match fs::metadata(path) {
            Ok(metadata) if !metadata.is_file() => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "P2P state path is not a regular file",
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        }
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut bytes = Vec::new();
        file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(too_large());
        }
        Ok(Some(bytes))
    }

    fn back_up(path: &Path, bytes: &[u8]) -> io::Result<()> {
        let file_name = path.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "P2P state path has no file name",
            )
        })?;
        for index in 0u64.. {
            let mut name = OsString::from(file_name);
            name.push(".corrupt");
            if index != 0 {
                name.push(format!(".{index}"));
            }
            let backup = path.with_file_name(name);
            let mut file = match atomic_file::create_exclusive(&backup) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            };
            let written = file.write_all(bytes).and_then(|()| file.sync_all());
            drop(file);
            if let Err(error) = written {
                let _ = fs::remove_file(&backup);
                return Err(error);
            }
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            return atomic_file::sync_directory(parent);
        }
        unreachable!("backup counter exhausted");
    }
}

fn decode(bytes: &[u8]) -> io::Result<P2pFile> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    P2pFile::decode(text).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn too_large() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "P2P state file exceeds 4 MiB")
}

/// Runs the bounded file update on the blocking pool. The writer owns save
/// order and retries, whether publication failed before or after rename.
pub async fn save_snapshot(store: Arc<P2pStateFile>, state: FileState) -> io::Result<()> {
    tokio::task::spawn_blocking(move || {
        store.save(state).map_err(|error| match error {
            ReplaceError::NotCommitted(error) | ReplaceError::CommitUncertain(error) => error,
        })
    })
    .await
    .map_err(io::Error::other)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "nanofaas-p2p-state-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed),
            ));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn p2p_state_save_preserves_operator_config_and_unowned_temporary_files() {
        let dir = Directory::new();
        let path = dir.0.join("p2p.yaml");
        let store = P2pStateFile::new(path.clone());
        let missing = store.load().unwrap();
        assert!(missing.config.seeds.is_empty());
        assert!(missing.state.peers.is_empty());
        assert!(missing.state.node_id.is_none());
        let operator_tmp = dir.0.join("p2p.yaml.operator.tmp");
        let other_tmp = dir.0.join("p2p.yaml-peer5678.tmp");
        fs::write(&operator_tmp, "operator").unwrap();
        fs::write(&other_tmp, "other owner").unwrap();
        fs::write(&path, "config:\n  seeds: [10.0.0.5:7946]\n  maxNeighbors: 4\nstate:\n  nodeId: node-1\n  overrides: {maxLatencyMs: null}\n").unwrap();

        let mut state = store.load().unwrap().state;
        state.node_id = Some("node-2".into());
        store.save(state).unwrap();
        let saved = store.load().unwrap();
        assert_eq!(saved.config.seeds, ["10.0.0.5:7946"]);
        assert_eq!(saved.config.max_neighbors, Some(4));
        assert_eq!(saved.state.node_id.as_deref(), Some("node-2"));
        assert_eq!(
            saved.state.overrides.get("maxLatencyMs"),
            Some(&Value::Null)
        );
        assert_eq!(fs::read_to_string(operator_tmp).unwrap(), "operator");
        assert_eq!(fs::read_to_string(other_tmp).unwrap(), "other owner");
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 3);
    }

    #[test]
    fn p2p_state_creates_the_missing_parent_without_leaving_a_temporary_file() {
        let dir = Directory::new();
        let parent = dir.0.join("first").join("second");
        let store = P2pStateFile::new(parent.join("p2p.yaml"));
        assert!(!parent.exists());
        store.save(FileState::default()).unwrap();
        assert!(parent.join("p2p.yaml").is_file());
        assert_eq!(fs::read_dir(parent).unwrap().count(), 1);
        assert!(store.load().unwrap().state.node_id.is_none());
    }

    #[test]
    fn p2p_state_preserves_corrupt_operator_bytes_before_replacing_the_file() {
        let dir = Directory::new();
        let path = dir.0.join("p2p.yaml");
        let store = P2pStateFile::new(path.clone());
        for (contents, suffix) in [
            ("config: [unclosed\n", "p2p.yaml.corrupt"),
            ("config: {maxNeigbors: 2}\n", "p2p.yaml.corrupt.1"),
        ] {
            fs::write(&path, contents).unwrap();
            assert!(store.load().is_err());
            assert_eq!(fs::read_to_string(&path).unwrap(), contents);
            store
                .save(FileState {
                    node_id: Some("node".into()),
                    ..FileState::default()
                })
                .unwrap();
            assert_eq!(fs::read_to_string(dir.0.join(suffix)).unwrap(), contents);
            assert_eq!(store.load().unwrap().state.node_id.as_deref(), Some("node"));
        }
        assert_eq!(
            fs::read_to_string(dir.0.join("p2p.yaml.corrupt")).unwrap(),
            "config: [unclosed\n"
        );
    }

    #[test]
    fn p2p_state_distinguishes_failure_before_and_after_rename() {
        use nanofaas_core_services::atomic_file::test_hooks::{self, FaultPoint};
        let dir = Directory::new();
        let store = P2pStateFile::new(dir.0.join("p2p.yaml"));
        let state = |name: &str| FileState {
            node_id: Some(name.into()),
            ..FileState::default()
        };
        store.save(state("previous")).unwrap();
        test_hooks::arm(FaultPoint::AfterFileSync);
        let before = store.save(state("next"));
        test_hooks::disarm();
        assert!(matches!(
            before,
            Err(nanofaas_core_services::atomic_file::ReplaceError::NotCommitted(_))
        ));
        assert_eq!(
            store.load().unwrap().state.node_id.as_deref(),
            Some("previous")
        );
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
        test_hooks::arm(FaultPoint::AfterRename);
        let after = store.save(state("next"));
        test_hooks::disarm();
        assert!(matches!(
            after,
            Err(nanofaas_core_services::atomic_file::ReplaceError::CommitUncertain(_))
        ));
        assert_eq!(store.load().unwrap().state.node_id.as_deref(), Some("next"));
    }

    #[test]
    fn p2p_state_refuses_oversized_input_without_copying_or_replacing_it() {
        let dir = Directory::new();
        let path = dir.0.join("p2p.yaml");
        let store = P2pStateFile::new(path.clone());
        fs::File::create(&path)
            .unwrap()
            .set_len(MAX_BYTES + 1)
            .unwrap();
        assert_eq!(
            store.load().unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        assert!(matches!(
            store.save(FileState::default()),
            Err(nanofaas_core_services::atomic_file::ReplaceError::NotCommitted(_))
        ));
        assert_eq!(fs::metadata(path).unwrap().len(), MAX_BYTES + 1);
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    }
}
