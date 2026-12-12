#![cfg(feature = "server")]
use nanofaas_containerd_deployment_provider::containerd_recovery::{RecordError, read};
use nanofaas_core_api::CONTAINERD_ATTEMPT_RECORD_KEY;
use std::collections::BTreeMap;
#[test]
fn missing_is_legacy_but_corrupt_is_rejected() {
    let mut objects = BTreeMap::new();
    assert_eq!(read(&objects, 100), Ok(None));
    objects.insert(CONTAINERD_ATTEMPT_RECORD_KEY.into(), "{".into());
    assert_eq!(read(&objects, 100), Err(RecordError::InvalidJson));
}
