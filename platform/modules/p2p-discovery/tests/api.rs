use nanofaas_p2p_discovery::api::Peer;

#[test]
fn peer_view_serializes_as_camel_case_membership_contract() {
    let value = serde_json::to_value(Peer {
        id: "node-1".into(),
        address: "127.0.0.1:7946".into(),
        namespace: "default".into(),
        status: "ALIVE".into(),
    })
    .unwrap();
    assert_eq!(value["id"], "node-1");
    assert_eq!(value["address"], "127.0.0.1:7946");
    assert_eq!(value["namespace"], "default");
}
