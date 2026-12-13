//! Independent proof that the serialization limit stops work during encoding.
use super::*;
use serde::ser::SerializeSeq;
use std::cell::Cell;

struct Oversized<'a>(&'a Cell<bool>);
impl Serialize for Oversized<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(2))?;
        sequence.serialize_element(&"x".repeat(4096))?;
        self.0.set(true);
        sequence.serialize_element("this element must never be reached")?;
        sequence.end()
    }
}

#[test]
fn oversized_serialization_stops_before_materializing_the_rest_of_the_snapshot() {
    let traversed_remainder = Cell::new(false);
    assert!(matches!(
        serialize_bounded(&Oversized(&traversed_remainder), 128),
        Err(CatalogRejection::TooLarge { .. })
    ));
    assert!(
        !traversed_remainder.get(),
        "serialization kept allocating/traversing after the byte cap was exceeded"
    );
}

#[cfg(unix)]
#[test]
fn a_temporary_is_private_at_creation_before_any_chmod() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{SystemTime, UNIX_EPOCH};
    let parent = std::env::temp_dir().join(format!(
        "nanofaas-private-create-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&parent).unwrap();
    let (path, file) =
        crate::atomic_file::create_temporary(&parent, TEMP_PREFIX, TEMP_SUFFIX).unwrap();
    let initial_mode = file.metadata().unwrap().permissions().mode();
    drop(file);
    fs::remove_file(path).unwrap();
    fs::remove_dir(parent).unwrap();
    assert_eq!(
        initial_mode & 0o077,
        0,
        "temporary was initially readable by other users"
    );
}
