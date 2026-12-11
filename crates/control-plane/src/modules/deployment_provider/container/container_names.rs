//! Container identities used across the local provider and runtime adapters.
//! The adapter receives the complete names. The lifecycle validates the saved
//! prefix before comparing the discovered replica indices and ownership labels.

use aws_lc_rs::digest::{SHA256, digest};
use std::fmt::Write;

#[cfg(unix)]
pub(crate) const MANAGED_LABEL: &str = "io.nanofaas.managed";
#[cfg(unix)]
pub(crate) const FUNCTION_LABEL: &str = "io.nanofaas.function";

/// A started container with an address supplied by the runtime adapter.
#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContainerHandle {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) replica_index: i32,
    pub(crate) base_url: String,
}

/// An owned container from the runtime inventory. The immutable ID remains
/// usable for cleanup when the container is stopped or has no address.
#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnedReplica {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) replica_index: i32,
    pub(crate) base_url: Option<String>,
    pub(crate) running: bool,
}

/// Catalog identity tied to the selected backend namespace. The original
/// function name scopes labels even when different names normalize alike.
#[cfg(unix)]
pub(crate) struct ContainerIdentity {
    label: String,
    prefix: String,
}

#[cfg(unix)]
impl ContainerIdentity {
    pub(crate) fn for_saved(
        function: &str,
        namespace: Option<&str>,
        saved_prefix: &str,
    ) -> Result<Self, &'static str> {
        if let Some(namespace) = namespace {
            validate_namespace(namespace)?;
        }
        if !matches_saved_prefix(function, namespace, saved_prefix) {
            return Err("persisted container prefix does not match the function and namespace");
        }
        let label = match namespace {
            Some(namespace) => format!("{namespace}/{function}"),
            None => function.to_owned(),
        };
        Ok(Self {
            label,
            prefix: saved_prefix.to_owned(),
        })
    }

    pub(crate) fn label(&self) -> &str {
        &self.label
    }

    pub(crate) fn prefix(&self) -> &str {
        &self.prefix
    }
}

/// Java local provider namespace format. Absence is represented by `None`;
/// an explicitly configured empty namespace is invalid.
#[cfg(unix)]
pub(crate) fn validate_namespace(namespace: &str) -> Result<(), &'static str> {
    let bytes = namespace.as_bytes();
    let alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    if bytes.len() <= 63
        && bytes.first().copied().is_some_and(alphanumeric)
        && bytes.iter().all(|&byte| alphanumeric(byte) || byte == b'-')
    {
        Ok(())
    } else {
        Err("invalid local container namespace")
    }
}

pub(crate) fn container_prefix(function: &str, namespace: Option<&str>) -> String {
    let slug = normalized_slug(function);
    // The slug is ASCII. Keep Java's truncation even if byte 44 is a dash.
    let mut prefix = namespaced_slug(&slug[..slug.len().min(44)], namespace);
    prefix.push('-');
    for byte in &digest(&SHA256, function.as_bytes()).as_ref()[..8] {
        write!(prefix, "{byte:02x}").expect("writing to a String is infallible");
    }
    prefix
}

pub(crate) fn matches_saved_prefix(function: &str, namespace: Option<&str>, saved: &str) -> bool {
    saved == container_prefix(function, namespace) || saved == legacy_prefix(function, namespace)
}

/// Validates the exact name before adoption. The saved prefix must first be
/// checked against the function and namespace by `matches_saved_prefix`.
pub(crate) fn replica_index(saved_prefix: &str, name: &str) -> Option<i32> {
    let index = name.strip_prefix(saved_prefix)?.strip_prefix("-r")?;
    if !matches!(index.as_bytes().first(), Some(b'1'..=b'9'))
        || !index.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    index.parse().ok()
}

fn legacy_prefix(function: &str, namespace: Option<&str>) -> String {
    namespaced_slug(&normalized_slug(function), namespace)
}

fn namespaced_slug(slug: &str, namespace: Option<&str>) -> String {
    match namespace {
        Some(namespace) => format!("{namespace}-nanofaas-{slug}"),
        None => format!("nanofaas-{slug}"),
    }
}

fn normalized_slug(function: &str) -> String {
    let mut slug = String::new();
    for letter in function.to_lowercase().chars() {
        if letter.is_ascii_alphanumeric() {
            slug.push(letter);
        } else if !slug.is_empty() && !slug.ends_with('-') {
            slug.push('-');
        }
    }
    if slug.ends_with('-') {
        slug.pop();
    }
    if slug.is_empty() {
        slug.push_str("fn");
    }
    slug
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_and_legacy_prefixes_match_the_java_catalog() {
        let cases = [
            ("Word_Stats", "word-stats", "word-stats-f1153f98e2d7b875"),
            ("Echo", "echo", "echo-8335e4c92c40556a"),
            ("echo", "echo", "echo-092c79e8f80e559e"),
            ("foo_bar", "foo-bar", "foo-bar-4928cae8b37b3d11"),
            ("foo-bar", "foo-bar", "foo-bar-7d89c4f517e3bd4b"),
            ("Écho", "cho", "cho-8c2817f1b10d848f"),
            ("écho", "cho", "cho-37a8e8ea18c2f742"),
            ("İx", "i-x", "i-x-3020b9f2332133f8"),
            ("!!!", "fn", "fn-e84c538e7fe25073"),
            (
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-B-C-D",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-b-c-d",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa--763fbc0801bcca5f",
            ),
        ];
        for (name, legacy, current) in cases {
            assert_eq!(legacy_prefix(name, None), format!("nanofaas-{legacy}"));
            assert_eq!(
                container_prefix(name, Some("lab")),
                format!("lab-nanofaas-{current}")
            );
        }
    }

    #[test]
    fn recovery_accepts_only_the_namespaced_current_or_legacy_identity() {
        let current = container_prefix("echo", Some("lab"));
        let legacy = legacy_prefix("echo", Some("lab"));
        assert!(matches_saved_prefix("echo", Some("lab"), &current));
        assert!(matches_saved_prefix("echo", Some("lab"), &legacy));
        assert!(!matches_saved_prefix("echo", Some("lab"), "nanofaas-echo"));
        assert!(!matches_saved_prefix("Echo", Some("lab"), &current));
    }

    #[cfg(unix)]
    #[test]
    fn saved_prefix_does_not_authorize_an_invalid_configured_namespace() {
        for namespace in ["", "-edge", "Edge", "edge_a", "edge/a", "edge ", "èdge"] {
            let prefix = container_prefix("echo", Some(namespace));
            let error = ContainerIdentity::for_saved("echo", Some(namespace), &prefix).err();
            assert_eq!(
                error,
                Some("invalid local container namespace"),
                "{namespace:?}"
            );
        }
        let accepted = format!("0{}", "-".repeat(62));
        let prefix = container_prefix("echo", Some(&accepted));
        assert!(ContainerIdentity::for_saved("echo", Some(&accepted), &prefix).is_ok());
        let too_long = format!("{accepted}0");
        let prefix = container_prefix("echo", Some(&too_long));
        assert!(ContainerIdentity::for_saved("echo", Some(&too_long), &prefix).is_err());
    }

    #[test]
    fn recovered_replica_names_require_the_exact_prefix_and_canonical_index() {
        let saved = "lab-nanofaas-echo";
        assert_eq!(replica_index(saved, "lab-nanofaas-echo-r1"), Some(1));
        assert_eq!(
            replica_index(saved, "lab-nanofaas-echo-r2147483647"),
            Some(i32::MAX)
        );
        for candidate in [
            "nanofaas-echo-r1",
            "lab-nanofaas-echo-other-r1",
            "lab-nanofaas-echo-r0",
            "lab-nanofaas-echo-r-1",
            "lab-nanofaas-echo-r01",
            "lab-nanofaas-echo-r+1",
            "lab-nanofaas-echo-r2147483648",
            "lab-nanofaas-echo-r1-r2",
        ] {
            assert_eq!(replica_index(saved, candidate), None, "{candidate}");
        }
    }
}
