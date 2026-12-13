#![cfg(feature = "server")]
use nanofaas_container_deployment_provider::container_names::{
    ContainerIdentity, container_prefix,
};
#[test]
fn recovery_cannot_adopt_another_namespace() {
    let saved = container_prefix("echo", Some("tenant-a"));
    assert!(ContainerIdentity::for_saved("echo", Some("tenant-a"), &saved).is_ok());
    assert!(ContainerIdentity::for_saved("echo", Some("tenant-b"), &saved).is_err());
}

#[test]
fn cli_adapter_rejects_named_network_before_touching_the_runtime() {
    use nanofaas_container_deployment_provider::docker_lifecycle::{
        DockerLifecycle, DockerSettings,
    };
    use std::time::Duration;

    let runner = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runner.block_on(DockerLifecycle::from_settings(
        DockerSettings {
            runtime_adapter: "unused-cli",
            namespace: Some("tenant-a"),
            network_name: Some("network"),
            bind_host: "invalid-host",
            readiness_timeout: Duration::from_secs(2),
            readiness_poll_interval: Duration::from_millis(10),
            cpuset: None,
            strict_memory: false,
        },
        None,
    ));
    assert_eq!(
        result.err().unwrap().to_string(),
        "invalid specification: container-local named network requires docker-java"
    );
}
