use crate::atomic_file::{self, ReplaceError};
use nanofaas_core_api::persistence::{
    MAX_RECORD_BYTES, MAX_RECORDS, ModuleRecordStore, RecordStoreError,
};
use std::{
    fs::{self, OpenOptions},
    io::{self, ErrorKind, Read},
    path::{Path, PathBuf},
    sync::Mutex,
};

/// Filesystem implementation shared by the host and modules with a pinned recovery directory.
pub struct FileModuleRecordStore {
    root: PathBuf,
    json_namespace: Option<&'static str>,
    max_bytes: usize,
    // Keep the quota check and publication together across all module handles.
    writer: Mutex<()>,
}

impl FileModuleRecordStore {
    pub fn new(catalog: &Path) -> Self {
        let mut root = catalog.as_os_str().to_owned();
        root.push(".records");
        Self {
            root: root.into(),
            json_namespace: None,
            max_bytes: MAX_RECORD_BYTES,
            writer: Mutex::new(()),
        }
    }

    /// Existing recovery journals pin a single namespace to <directory>/<key>.json.
    pub fn json_directory(root: PathBuf, namespace: &'static str, max_bytes: usize) -> Self {
        Self {
            root,
            json_namespace: Some(namespace),
            max_bytes: max_bytes.min(MAX_RECORD_BYTES),
            writer: Mutex::new(()),
        }
    }

    fn suffix(&self) -> &'static str {
        if self.json_namespace.is_some() {
            ".json"
        } else {
            ".record"
        }
    }

    fn directory(&self, namespace: &str) -> io::Result<PathBuf> {
        if !valid_name(namespace, false) || self.json_namespace.is_some_and(|ns| ns != namespace) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid record namespace",
            ));
        }
        let directory = self
            .json_namespace
            .is_none()
            .then(|| self.root.join(namespace));
        for path in std::iter::once(&self.root).chain(&directory) {
            match fs::symlink_metadata(path) {
                Ok(meta) if meta.is_dir() => (),
                Ok(_) => return Err(io::Error::other("expected a record directory")),
                Err(e) if e.kind() == ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
        }
        Ok(directory.unwrap_or_else(|| self.root.clone()))
    }

    fn record(&self, namespace: &str, key: &str) -> io::Result<PathBuf> {
        if !valid_name(key, true) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid record key",
            ));
        }
        Ok(self
            .directory(namespace)?
            .join(format!("{key}{}", self.suffix())))
    }
}

fn valid_name(name: &str, key: bool) -> bool {
    let alnum = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    name.len() <= if key { 128 } else { 64 }
        && name.as_bytes().first().is_some_and(|&c| alnum(c))
        && name
            .bytes()
            .all(|c| alnum(c) || matches!(c, b'_' | b'-') || (key && c == b'.'))
}

fn is_record(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(true),
        Ok(_) => Err(io::Error::new(
            ErrorKind::InvalidData,
            "expected a regular record file",
        )),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn keys(directory: &Path, suffix: &str) -> io::Result<Vec<String>> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut keys = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        if let Some(key) = name.to_str().and_then(|s| s.strip_suffix(suffix))
            && valid_name(key, true)
            && is_record(&entry.path())?
        {
            if keys.len() == MAX_RECORDS {
                return Err(io::Error::new(ErrorKind::StorageFull, "too many records"));
            }
            keys.push(key.to_owned());
        }
    }
    Ok(keys)
}

fn update_error(error: ReplaceError) -> RecordStoreError {
    match error {
        ReplaceError::NotCommitted(e) => RecordStoreError::NotCommitted(e),
        ReplaceError::CommitUncertain(e) => RecordStoreError::CommitUncertain(e),
    }
}

impl ModuleRecordStore for FileModuleRecordStore {
    fn put(&self, namespace: &str, key: &str, value: &[u8]) -> Result<(), RecordStoreError> {
        if value.len() > self.max_bytes {
            return Err(io::Error::new(ErrorKind::InvalidInput, "record too large").into());
        }
        let _guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let file = self.record(namespace, key)?;
        if !is_record(&file)?
            // The externally configured journal is governed by the catalog's attempt budget.
            && self.json_namespace.is_none()
            && keys(file.parent().expect("record namespace"), self.suffix())?.len() >= MAX_RECORDS
        {
            return Err(io::Error::new(ErrorKind::StorageFull, "record limit reached").into());
        }
        atomic_file::replace(&file, value, ".record-", ".tmp").map_err(update_error)
    }

    fn get(&self, namespace: &str, key: &str) -> Result<Option<Vec<u8>>, RecordStoreError> {
        let file = self.record(namespace, key)?;
        if !is_record(&file)? {
            return Ok(None);
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let input = match options.open(file) {
            Ok(input) => input,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut bytes = Vec::new();
        input
            .take(self.max_bytes as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > self.max_bytes {
            return Err(io::Error::new(ErrorKind::FileTooLarge, "oversized record").into());
        }
        Ok(Some(bytes))
    }

    fn delete(&self, namespace: &str, key: &str) -> Result<bool, RecordStoreError> {
        let _guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let file = self.record(namespace, key)?;
        if !is_record(&file)? {
            return Ok(false);
        }
        atomic_file::delete_if_exists(&file).map_err(update_error)
    }

    fn list(&self, namespace: &str) -> Result<Vec<String>, RecordStoreError> {
        let _guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let mut result = keys(&self.directory(namespace)?, self.suffix())?;
        result.sort_unstable();
        Ok(result)
    }
}
