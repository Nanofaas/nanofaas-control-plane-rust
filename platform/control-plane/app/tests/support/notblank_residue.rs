//! Internal residue checks for the shared Java text predicates. Included from
//! `lib.rs` under `#[cfg(test)]`; the expected rows come from the pinned
//! Hibernate Validator oracle, never from re-deriving the implementation range.

use crate::catalog::{
    Catalog, CatalogEntry, CatalogLimits, CatalogLoadError, CatalogRejection, CatalogSaveError,
};
use crate::registry::{Registry, RegistryError};
use crate::resolve::validate_spec;
use nanofaas_protocol::FunctionSpec;
use serde_json::json;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

const ORACLE: &str = include_str!("../../../../../tools/java-oracles/notblank-results.tsv");

fn oracle_rows() -> Vec<(Option<String>, bool)> {
    ORACLE
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut fields = line.split('\t');
            let label = fields.next().expect("oracle label");
            let valid = fields.next().expect("oracle validity") == "true";
            let value = match label {
                "null" => None,
                "empty" => Some(String::new()),
                label => {
                    let mut text = String::new();
                    for code_point in label.split_whitespace() {
                        let hex = code_point
                            .strip_prefix("U+")
                            .expect("oracle code point label");
                        let value = u32::from_str_radix(hex, 16).expect("hex code point");
                        text.push(char::from_u32(value).expect("Unicode scalar"));
                    }
                    Some(text)
                }
            };
            (value, valid)
        })
        .collect()
}

fn spec(name: Option<&str>, image: Option<&str>) -> FunctionSpec {
    serde_json::from_value(json!({ "name": name, "image": image }))
        .expect("minimal FunctionSpec deserializes")
}

fn limits() -> CatalogLimits {
    CatalogLimits {
        max_functions: 8,
        max_bytes: 8192,
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        for attempt in 0..64 {
            let path = std::env::temp_dir().join(format!(
                "nanofaas-notblank-residue-{label}-{}-{attempt}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("create test directory: {error}"),
            }
        }
        panic!("no unique test directory");
    }

    fn catalog(&self) -> PathBuf {
        self.0.join("functions.json")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn load_json(
    path: &PathBuf,
    name: Option<&str>,
    image: Option<&str>,
) -> Result<Vec<CatalogEntry>, CatalogLoadError> {
    std::fs::write(
        path,
        serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "functions": [{"spec": {"name": name, "image": image}}],
        }))
        .expect("catalog JSON"),
    )
    .expect("write catalog");
    Catalog::new(path).load(limits())
}

/// Resolver validation uses the shared predicate for both `@NotBlank` fields.
#[test]
fn resolver_name_and_image_use_pinned_hibernate_notblank_rows() {
    for (value, valid) in oracle_rows() {
        let name_details = validate_spec(&spec(value.as_deref(), Some("img")));
        if valid {
            assert!(name_details.is_empty(), "name {value:?}: {name_details:?}");
        } else {
            assert_eq!(
                name_details,
                vec!["name: must not be blank".to_string()],
                "name {value:?}"
            );
        }

        let image_details = validate_spec(&spec(Some("valid"), value.as_deref()));
        if valid {
            assert!(
                image_details.is_empty(),
                "image {value:?}: {image_details:?}"
            );
        } else {
            assert_eq!(
                image_details,
                vec!["image: must not be blank".to_string()],
                "image {value:?}"
            );
        }
    }
}

/// Catalog load and save validate the same predicate without panicking on a
/// missing name; accepted exotic nonblank metadata survives a save/load cycle.
#[test]
fn catalog_load_and_save_match_pinned_blank_name_and_image_rows() {
    let dir = TempDir::new("catalog");
    let path = dir.catalog();

    for (value, valid) in oracle_rows() {
        let loaded = load_json(&path, value.as_deref(), Some("img"));
        if valid {
            assert!(loaded.is_ok(), "load name {value:?}: {loaded:?}");
        } else {
            assert!(
                matches!(loaded, Err(CatalogLoadError::InvalidFunction { .. })),
                "load name {value:?}: {loaded:?}"
            );
        }

        let loaded = load_json(&path, Some("valid"), value.as_deref());
        if valid {
            assert!(loaded.is_ok(), "load image {value:?}: {loaded:?}");
        } else {
            assert!(
                matches!(loaded, Err(CatalogLoadError::InvalidFunction { .. })),
                "load image {value:?}: {loaded:?}"
            );
        }

        let name_entry = CatalogEntry::new(spec(value.as_deref(), Some("img")), None);
        let saved = Catalog::new(&path).save(&[name_entry], limits());
        if valid {
            assert!(saved.is_ok(), "save name {value:?}: {saved:?}");
        } else {
            assert!(
                matches!(
                    saved,
                    Err(CatalogSaveError::Rejected(
                        CatalogRejection::InvalidFunction { .. }
                    ))
                ),
                "save name {value:?}: {saved:?}"
            );
        }

        let image_entry = CatalogEntry::new(spec(Some("valid"), value.as_deref()), None);
        let saved = Catalog::new(&path).save(&[image_entry], limits());
        if valid {
            assert!(saved.is_ok(), "save image {value:?}: {saved:?}");
        } else {
            assert!(
                matches!(
                    saved,
                    Err(CatalogSaveError::Rejected(
                        CatalogRejection::InvalidFunction { .. }
                    ))
                ),
                "save image {value:?}: {saved:?}"
            );
        }
    }

    // Round-trip a nonblank exotic name and image through save and load.
    let name = "\u{00A0}round-trip\u{2007}";
    let image = "\u{0085}image\u{202F}";
    let entry = CatalogEntry::new(spec(Some(name), Some(image)), None);
    Catalog::new(&path)
        .save(&[entry], limits())
        .expect("nonblank exotic metadata saves");
    let loaded = Catalog::new(&path).load(limits()).expect("round-trip load");
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].spec.name.as_deref(), Some(name));
    assert_eq!(loaded[0].spec.image.as_deref(), Some(image));
}

/// `Registry::restore` uses the same predicate for the name it can order. A
/// blank name is refused before any registry entry is built; NBSP and other
/// nonblank exotic names are restored.
#[test]
fn registry_restore_name_prefilter_uses_pinned_notblank_rows() {
    for (value, valid) in oracle_rows() {
        let entry = CatalogEntry::new(spec(value.as_deref(), Some("img")), None);
        let restored = Registry::restore(vec![entry], 8, 8192);
        if valid {
            let registry = restored.expect("nonblank name restores");
            let name = value.expect("valid row has a value");
            assert!(registry.generation(&name).is_some(), "generation {name:?}");
        } else {
            assert!(
                matches!(restored, Err(RegistryError::NotFound)),
                "blank name {value:?}: {restored:?}"
            );
        }
    }
}
