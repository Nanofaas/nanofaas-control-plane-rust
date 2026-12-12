use nanofaas_containerd_deployment_provider::api::RecordError;
#[test]
fn unsupported_version_reports_the_version() {
    assert!(
        RecordError::UnsupportedVersion(42)
            .to_string()
            .contains("42")
    );
}
