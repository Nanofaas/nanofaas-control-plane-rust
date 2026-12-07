//! Translate an OCI image user using account files supplied from its rootfs.

use std::{collections::BTreeSet, fmt};

#[cfg(target_os = "linux")]
use std::{
    ffi::CString,
    fs::{self, File},
    io::{self, Read},
    os::fd::AsRawFd,
    path::Path,
};

#[cfg(target_os = "linux")]
use containerd_client::types::Mount;

#[cfg(target_os = "linux")]
use rustix::{
    fd::OwnedFd,
    fs::{FileType, Mode, OFlags, ResolveFlags, fstat, open, openat2},
    io::Errno,
    mount::{MountFlags, UnmountFlags, mount, unmount},
};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ImageUser {
    pub uid: u32,
    pub gid: u32,
    pub additional_gids: Vec<u32>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ImageUserError {
    InvalidIdentity,
    InvalidAccounts,
    UnknownUser,
    UnknownGroup,
}

impl fmt::Display for ImageUserError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::InvalidIdentity => "invalid OCI user identity",
            Self::InvalidAccounts => "invalid image account information",
            Self::UnknownUser => "declared user is missing from the image",
            Self::UnknownGroup => "declared group is missing from the image",
        })
    }
}

impl std::error::Error for ImageUserError {}

/// Resolve the declared user in a rootfs mount owned by the caller.
/// Account lookup follows links within that mount and reads only regular files.
#[cfg(target_os = "linux")]
pub fn resolve_rootfs_user(
    rootfs: &Path,
    user: Option<&str>,
    max_account_bytes: usize,
) -> io::Result<ImageUser> {
    if user.is_none_or(str::is_empty) {
        return Ok(ImageUser::default());
    }
    let root = open(
        rootfs,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    let passwd = read_account_file(&root, "etc/passwd", max_account_bytes)?;
    let group = read_account_file(&root, "etc/group", max_account_bytes)?;
    resolve_image_user(user, &passwd, &group).map_err(io::Error::other)
}

/// A scratch mount used to read the prepared image rootfs. Account failures
/// retain the explicit unmount outcome; a failed unmount is never ignored.
#[cfg(target_os = "linux")]
#[derive(Debug)]
pub enum MountedUserError {
    /// The prepared snapshot is not the supported single overlayfs mount.
    UnsupportedMounts,
    /// A mount argument cannot be represented as a C string.
    InvalidMountInput,
    /// The scratch mount failed. No unmount was attempted.
    Mount(io::Error),
    /// Account lookup failed. `unmount` records the explicit cleanup outcome.
    Resolve {
        error: io::Error,
        unmount: Result<(), io::Error>,
    },
    /// The account was resolved but the scratch mount could not be removed.
    Unmount(io::Error),
}

#[cfg(target_os = "linux")]
impl fmt::Display for MountedUserError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedMounts => {
                out.write_str("prepared snapshot is not a single overlayfs mount")
            }
            Self::InvalidMountInput => {
                out.write_str("overlayfs mount arguments contain a NUL byte")
            }
            Self::Mount(error) => write!(out, "overlayfs scratch mount failed ({error})"),
            Self::Resolve { error, unmount } => {
                write!(out, "image account lookup failed ({error})")?;
                match unmount {
                    Ok(()) => out.write_str("; scratch mount was unmounted"),
                    Err(error) => write!(out, "; scratch unmount also failed ({error})"),
                }
            }
            Self::Unmount(error) => {
                write!(
                    out,
                    "image user resolved but scratch unmount failed ({error})"
                )
            }
        }
    }
}

#[cfg(target_os = "linux")]
impl std::error::Error for MountedUserError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Mount(error) | Self::Unmount(error) => Some(error),
            Self::Resolve { error, .. } => Some(error),
            Self::UnsupportedMounts | Self::InvalidMountInput => None,
        }
    }
}

/// Mount one prepared overlayfs snapshot at the caller's owned scratch
/// mountpoint, resolve the declared user from that same rootfs and explicitly
/// unmount before returning. The caller creates and owns the mountpoint; this
/// function never creates, removes or inspects other directories.
///
/// Run this synchronous function in one blocking task so dropping the caller's
/// future cannot leave the mount behind between resolution and cleanup.
#[cfg(target_os = "linux")]
pub fn resolve_user_in_overlayfs_mount(
    mounts: &[Mount],
    mountpoint: &Path,
    user: Option<&str>,
    max_account_bytes: usize,
) -> Result<ImageUser, MountedUserError> {
    if user.is_none_or(str::is_empty) {
        return Ok(ImageUser::default());
    }
    let [overlay] = mounts else {
        return Err(MountedUserError::UnsupportedMounts);
    };
    if overlay.r#type != "overlay" {
        return Err(MountedUserError::UnsupportedMounts);
    }
    let options =
        CString::new(overlay.options.join(",")).map_err(|_| MountedUserError::InvalidMountInput)?;
    mount(
        overlay.source.as_str(),
        mountpoint,
        c"overlay",
        MountFlags::RDONLY | MountFlags::NODEV | MountFlags::NOSUID | MountFlags::NOEXEC,
        options.as_c_str(),
    )
    .map_err(|error| MountedUserError::Mount(error.into()))?;

    let resolved = resolve_rootfs_user(mountpoint, user, max_account_bytes);
    let unmounted = unmount(mountpoint, UnmountFlags::NOFOLLOW);
    match (resolved, unmounted) {
        (Ok(user), Ok(())) => Ok(user),
        (Ok(_), Err(error)) => Err(MountedUserError::Unmount(error.into())),
        (Err(error), Ok(())) => Err(MountedUserError::Resolve {
            error,
            unmount: Ok(()),
        }),
        (Err(error), Err(unmount)) => Err(MountedUserError::Resolve {
            error,
            unmount: Err(unmount.into()),
        }),
    }
}

/// Releases a scratch path reserved for this attempt under private state.
/// The caller serializes access and owns the exact path.
#[cfg(target_os = "linux")]
pub fn release_scratch_mountpoint(mountpoint: &Path) -> io::Result<()> {
    match fs::remove_dir(mountpoint) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {
            unmount(mountpoint, UnmountFlags::NOFOLLOW)?;
            fs::remove_dir(mountpoint)
        }
        result => result,
    }
}

#[cfg(target_os = "linux")]
fn read_account_file(root: &OwnedFd, path: &str, max_bytes: usize) -> io::Result<String> {
    let entry = match openat2(
        root,
        path,
        OFlags::PATH | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::IN_ROOT | ResolveFlags::NO_MAGICLINKS | ResolveFlags::NO_XDEV,
    ) {
        Ok(entry) => entry,
        Err(Errno::NOENT) => return Ok(String::new()),
        Err(error) => return Err(error.into()),
    };
    if FileType::from_raw_mode(fstat(&entry)?.st_mode) != FileType::RegularFile {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "image account data is not a regular file",
        ));
    }
    // Reopen the already verified file descriptor. The image controls neither
    // the procfs directory nor a new lookup of the image path.
    let file = File::open(format!("/proc/self/fd/{}", entry.as_raw_fd()))?;
    let mut contents = String::new();
    file.take((max_bytes as u64).saturating_add(1))
        .read_to_string(&mut contents)?;
    if contents.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "image account data exceeds its byte limit",
        ));
    }
    Ok(contents)
}

/// The caller supplies bounded /etc/passwd and /etc/group from the selected
/// image rootfs. A declared name must be found in those files.
pub fn resolve_image_user(
    user: Option<&str>,
    passwd: &str,
    group: &str,
) -> Result<ImageUser, ImageUserError> {
    let Some(user) = user.filter(|user| !user.is_empty()) else {
        return Ok(ImageUser::default());
    };
    let (user_selector, group_selector) = match user.split_once(':') {
        Some((user, group)) => (user, Some(group)),
        None => (user, None),
    };
    let requested_uid = numeric_selector(user_selector)?;
    let requested_gid = group_selector.map(numeric_selector).transpose()?.flatten();

    let account = passwd.lines().find_map(|line| {
        let mut fields = line.split(':');
        let name = fields.next()?;
        let ids = fields.nth(1).zip(fields.next());
        let matches = match requested_uid {
            Some(uid) => ids.is_some_and(|(id, _)| read_id(id) == Some(uid)),
            None => name == user_selector,
        };
        matches.then_some((name, ids))
    });
    let (name, uid, primary_gid) = match (account, requested_uid) {
        (Some((name, fields)), _) => {
            let (uid, gid) = fields
                .and_then(|(uid, gid)| read_id(uid).zip(read_id(gid)))
                .ok_or(ImageUserError::InvalidAccounts)?;
            (Some(name), uid, gid)
        }
        (None, Some(uid)) => (None, uid, 0),
        (None, None) => return Err(ImageUserError::UnknownUser),
    };

    let group_entries = || {
        group.lines().filter_map(|line| {
            let mut fields = line.split(':');
            let name = fields.next()?;
            Some((name, fields.nth(1)?, fields.next().unwrap_or_default()))
        })
    };
    if let Some(group_name) = group_selector {
        let gid = match requested_gid {
            Some(gid) => gid,
            None => {
                let (_, gid, _) = group_entries()
                    .find(|(name, _, _)| *name == group_name)
                    .ok_or(ImageUserError::UnknownGroup)?;
                read_id(gid).ok_or(ImageUserError::InvalidAccounts)?
            }
        };
        return Ok(ImageUser {
            uid,
            gid,
            additional_gids: Vec::new(),
        });
    }
    let mut additional = BTreeSet::new();
    if let Some(name) = name {
        for (_, gid, members) in group_entries() {
            if members.split(',').any(|member| member == name) {
                let gid = read_id(gid).ok_or(ImageUserError::InvalidAccounts)?;
                if gid != primary_gid {
                    additional.insert(gid);
                }
            }
        }
    }
    Ok(ImageUser {
        uid,
        gid: primary_gid,
        additional_gids: additional.into_iter().collect(),
    })
}

fn numeric_selector(selector: &str) -> Result<Option<u32>, ImageUserError> {
    if selector.is_empty()
        || selector.contains([':', '\0'])
        || selector.chars().any(char::is_whitespace)
    {
        return Err(ImageUserError::InvalidIdentity);
    }
    if selector.bytes().all(|byte| byte.is_ascii_digit()) {
        return read_id(selector)
            .map(Some)
            .ok_or(ImageUserError::InvalidIdentity);
    }
    Ok(None)
}

fn read_id(value: &str) -> Option<u32> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok().filter(|id| *id != u32::MAX)
}
