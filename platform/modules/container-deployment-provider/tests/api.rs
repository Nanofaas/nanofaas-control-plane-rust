use nanofaas_container_deployment_provider::api::OwnedReplica;
#[test]
fn stopped_replica_retains_identity() {
    let owned = OwnedReplica {
        id: "abc".into(),
        name: "echo-1".into(),
        replica_index: 1,
        base_url: None,
        running: false,
    };
    assert_eq!(owned.id, "abc");
    assert_eq!(owned.base_url, None);
}
