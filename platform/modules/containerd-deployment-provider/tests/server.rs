#![cfg(feature = "server")]
use nanofaas_containerd_deployment_provider::containerd_recovery::{RecordError, read};
use nanofaas_core_api::CONTAINERD_ATTEMPT_RECORD_KEY;
use std::collections::BTreeMap;
#[test]
fn recovery_distinguishes_absence_from_unsupported_or_corrupt_records() {
    let mut objects = BTreeMap::new();
    assert_eq!(read(&objects, 100), Ok(None));
    objects.insert(
        CONTAINERD_ATTEMPT_RECORD_KEY.into(),
        r#"{"version":1}"#.into(),
    );
    assert_eq!(read(&objects, 100), Err(RecordError::UnsupportedVersion(1)));
    objects.insert(CONTAINERD_ATTEMPT_RECORD_KEY.into(), "{".into());
    assert_eq!(read(&objects, 100), Err(RecordError::InvalidJson));
}

#[cfg(target_os = "linux")]
#[test]
fn server_crate_owns_startup_and_admission() {
    use nanofaas_containerd_deployment_provider::containerd_lifecycle::{
        ContainerdAdmission, supports_ordinary_dispatch,
    };
    let admission = ContainerdAdmission::default();
    assert!(admission.acquire("missing", "execution", 1).is_none());
    let spec = serde_json::from_str(r#"{"name":"echo","image":"fixture"}"#).unwrap();
    assert!(supports_ordinary_dispatch(&spec));
}
