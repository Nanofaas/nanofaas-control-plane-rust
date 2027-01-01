#[derive(serde::Deserialize)]
pub(super) struct ReplicaRequest {
    pub(super) replicas: Option<i32>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResourcesRequest {
    pub(super) limits: Option<nanofaas_protocol::ResourceQuantity>,
}
