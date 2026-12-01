//! Independent storage review, included privately after the catalog is wired for tests.
use crate::catalog::{Catalog, CatalogLimits, CatalogLoadError};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let parent = std::env::temp_dir();
        for _ in 0..32 {
            let path = parent.join(format!(
                "nanofaas-catalog-review-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create test scratch: {error}"),
            }
        }
        panic!("could not create unique scratch directory");
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn entry_limit_stops_decoding_before_constructing_excess_records() {
    let scratch = Scratch::new();
    let path = scratch.0.join("catalog.json");
    // The second element is valid JSON but not a record. Once capacity is
    // exhausted it must not be constructed or validated as a FunctionSpec.
    let bytes = br#"{"schemaVersion":1,"functions":[{"spec":{"name":"one","image":"test:latest"}},"do-not-decode-as-record"]}"#;
    fs::write(&path, bytes).unwrap();
    let result = Catalog::new(&path).load(CatalogLimits {
        max_functions: 1,
        max_bytes: 4096,
    });
    assert!(
        matches!(result, Err(CatalogLoadError::TooManyFunctions { .. })),
        "count enforcement must precede decoding excess entries, got {result:?}"
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
}
