use super::contract::{ReplicaRequest, ResourcesRequest};
use serde_json::{from_value, json};

#[test]
fn accepts_zero_replicas_and_rejects_unknown_resource_fields() {
    let request: ReplicaRequest = from_value(json!({"replicas": 0})).unwrap();
    assert_eq!(request.replicas, Some(0));
    assert!(from_value::<ResourcesRequest>(json!({"memory": 5})).is_err());
    let request: ResourcesRequest = from_value(json!({"limits": {"memoryMiB": 256}})).unwrap();
    assert_eq!(request.limits.unwrap().memory_mib, Some(256));
}
