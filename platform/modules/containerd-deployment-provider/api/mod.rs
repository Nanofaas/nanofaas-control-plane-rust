use std::fmt;

#[derive(Debug, PartialEq, Eq)]
pub enum RecordError {
    TooLarge,
    InvalidJson,
    UnsupportedVersion(u64),
    InvalidIdentity,
    LocationMismatch,
    Duplicate(&'static str),
    DuplicateIndex,
    InvalidIndex,
    /// A single-replica runtime path received an empty or multi-attempt
    /// envelope, or an attempt outside replica index 1.
    NotSingle,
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
            Self::DuplicateIndex => out.write_str("duplicate containerd replica index"),
            Self::InvalidIndex => out.write_str("invalid containerd replica index"),
            Self::NotSingle => {
                out.write_str("containerd record is not a single replica index-1 attempt")
            }
        }
    }
}

impl std::error::Error for RecordError {}
