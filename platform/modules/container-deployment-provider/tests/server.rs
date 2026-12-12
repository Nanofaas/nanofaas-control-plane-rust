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
