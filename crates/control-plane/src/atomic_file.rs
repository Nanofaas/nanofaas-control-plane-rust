//! Publish bytes with file sync, atomic rename, and directory sync.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

const TEMP_CREATE_ATTEMPTS: u32 = 32;

#[derive(Debug)]
pub(crate) enum ReplaceError {
    NotCommitted(io::Error),
    CommitUncertain(io::Error),
}

pub(crate) fn replace(
    path: &Path,
    bytes: &[u8],
    prefix: &str,
    suffix: &str,
) -> Result<(), ReplaceError> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    create_private_dirs(parent).map_err(ReplaceError::NotCommitted)?;
    let (temporary, file) =
        create_temporary(parent, prefix, suffix).map_err(ReplaceError::NotCommitted)?;
    let outcome = write_and_commit(file, &temporary, parent, path, bytes);
    // After rename we no longer own the temporary pathname.
    if matches!(&outcome, Err(ReplaceError::NotCommitted(_))) {
        let _ = fs::remove_file(&temporary);
    }
    outcome
}

pub(crate) fn create_private_dirs(path: &Path) -> io::Result<()> {
    if path.as_os_str().is_empty() || path.exists() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        create_private_dirs(parent)?;
    }
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(path) {
        Ok(()) => {
            // Persist each newly created ancestor entry too, before publishing
            // a catalog below it. Existing parent permissions remain untouched.
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            sync_directory(parent)
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Exclusively create a new private file at `path`. The caller generates the
/// name and retries on `AlreadyExists`.
pub(super) fn create_exclusive(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

pub(super) fn create_temporary(
    parent: &Path,
    prefix: &str,
    suffix: &str,
) -> io::Result<(PathBuf, File)> {
    let process = std::process::id();
    for _ in 0..TEMP_CREATE_ATTEMPTS {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!("{prefix}{process}-{sequence}{suffix}"));
        match create_exclusive(&path) {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not create a unique temporary file",
    ))
}

fn write_and_commit(
    mut file: File,
    temporary: &Path,
    parent: &Path,
    target: &Path,
    bytes: &[u8],
) -> Result<(), ReplaceError> {
    file.write_all(bytes).map_err(ReplaceError::NotCommitted)?;
    file.sync_all().map_err(ReplaceError::NotCommitted)?;
    #[cfg(test)]
    test_hooks::record_file_sync();
    #[cfg(test)]
    test_hooks::fault(test_hooks::FaultPoint::AfterFileSync).map_err(ReplaceError::NotCommitted)?;
    // Close before replacing the target so the same code path works on
    // platforms that refuse to rename an open file.
    drop(file);
    fs::rename(temporary, target).map_err(ReplaceError::NotCommitted)?;
    #[cfg(test)]
    test_hooks::fault(test_hooks::FaultPoint::AfterRename)
        .map_err(ReplaceError::CommitUncertain)?;
    sync_directory(parent).map_err(ReplaceError::CommitUncertain)?;
    #[cfg(test)]
    test_hooks::record_parent_sync();
    Ok(())
}

pub(crate) fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

pub(crate) enum JsonEncodeError {
    TooLarge { limit: usize },
    Serialize(serde_json::Error),
}

pub(crate) fn serialize_json_bounded(
    value: &impl serde::Serialize,
    limit: usize,
) -> Result<Vec<u8>, JsonEncodeError> {
    let mut output = BoundedJson {
        bytes: Vec::new(),
        limit,
        exceeded: false,
    };
    if let Err(error) = serde_json::to_writer(&mut output, value) {
        return Err(if output.exceeded {
            JsonEncodeError::TooLarge { limit }
        } else {
            JsonEncodeError::Serialize(error)
        });
    }
    Ok(output.bytes)
}

/// Stops the serializer when its next write would exceed the document budget.
/// Grow geometrically, capped at the limit, without reserving the whole limit
/// for a small document. This bounds the output buffer, not the caller's input.
struct BoundedJson {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            self.exceeded = true;
            return Err(io::Error::other("JSON byte limit exceeded"));
        }
        let needed = self.bytes.len() + bytes.len();
        if needed > self.bytes.capacity() {
            let capacity = needed
                .max(self.bytes.capacity().saturating_mul(2))
                .min(self.limit);
            self.bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .map_err(io::Error::other)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Test-only fault injection at the concrete file-sync/rename boundaries and
/// counters proving the production save path reached both syncs. Thread-local,
/// so parallel unit tests cannot interfere with each other.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::Cell;
    use std::io;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum FaultPoint {
        AfterFileSync = 1,
        AfterRename = 2,
        PanicAfterRename = 3,
    }

    thread_local! {
        static FAULT: Cell<u8> = const { Cell::new(0) };
        static FILE_SYNCS: Cell<u32> = const { Cell::new(0) };
        static PARENT_SYNCS: Cell<u32> = const { Cell::new(0) };
    }

    pub(crate) fn arm(point: FaultPoint) {
        FAULT.with(|fault| fault.set(point as u8));
    }

    pub(crate) fn disarm() {
        FAULT.with(|fault| fault.set(0));
    }

    pub(crate) fn fault(point: FaultPoint) -> io::Result<()> {
        if point == FaultPoint::AfterRename
            && FAULT.with(|fault| fault.get()) == FaultPoint::PanicAfterRename as u8
        {
            FAULT.with(|fault| fault.set(0));
            panic!("injected catalog panic after rename");
        }
        if FAULT.with(|fault| fault.get()) == point as u8 {
            FAULT.with(|fault| fault.set(0));
            return Err(io::Error::other("injected catalog fault"));
        }
        Ok(())
    }

    pub(crate) fn record_file_sync() {
        FILE_SYNCS.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn record_parent_sync() {
        PARENT_SYNCS.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn reset_counts() {
        FILE_SYNCS.with(|count| count.set(0));
        PARENT_SYNCS.with(|count| count.set(0));
    }

    pub(crate) fn sync_counts() -> (u32, u32) {
        (FILE_SYNCS.with(Cell::get), PARENT_SYNCS.with(Cell::get))
    }
}
