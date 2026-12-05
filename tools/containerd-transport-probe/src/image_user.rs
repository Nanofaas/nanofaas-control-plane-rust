//! Translate an OCI image user using account files supplied from its rootfs.

use std::{collections::BTreeSet, fmt};

#[cfg(target_os = "linux")]
use std::{
    fs::File,
    io::{self, Read},
    os::fd::AsRawFd,
    path::Path,
};

#[cfg(target_os = "linux")]
use rustix::{
    fd::OwnedFd,
    fs::{FileType, Mode, OFlags, ResolveFlags, fstat, open, openat2},
    io::Errno,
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
    let (selector, group_selector) = match user.split_once(':') {
        Some((user, group)) => (user, Some(group)),
        None => (user, None),
    };
    let uid = numeric_selector(selector)?;
    let explicit_gid = group_selector.map(numeric_selector).transpose()?;

    let account = passwd.lines().find_map(|line| {
        let mut fields = line.split(':');
        let name = fields.next()?;
        let ids = fields.nth(1).zip(fields.next());
        let matches = match uid {
            Some(uid) => ids.is_some_and(|(id, _)| read_id(id) == Some(uid)),
            None => name == selector,
        };
        matches.then_some((name, ids))
    });
    let (name, uid, primary_gid) = match (account, uid) {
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
    if let Some(selector) = group_selector {
        let gid = match explicit_gid.flatten() {
            Some(gid) => gid,
            None => {
                let (_, gid, _) = group_entries()
                    .find(|(name, _, _)| *name == selector)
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
