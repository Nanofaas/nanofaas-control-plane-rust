use super::*;
use serde::Deserialize;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReplicaStatus {
    name: String,
    pub(crate) desired_replicas: i32,
    ready_replicas: i32,
}

impl ControlPlaneClient {
    pub(crate) async fn require_replica_management(&self) -> Result<(), ClientError> {
        self.require_capability(
            |caps| caps.replicas,
            "Replica management is not supported by this control-plane build",
        )
        .await
    }

    pub(crate) async fn require_resource_control(&self) -> Result<(), ClientError> {
        self.require_capability(
            |caps| caps.resources,
            "resource control is not supported by this control-plane build",
        )
        .await
    }

    pub(crate) async fn get_replicas(&self, name: &str) -> Result<ReplicaStatus, ClientError> {
        self.function_management(Method::GET, name, "/replicas", None, "get replicas")
            .await
    }

    pub(crate) async fn set_replicas(
        &self,
        name: &str,
        replicas: i32,
    ) -> Result<serde_json::Map<String, Value>, ClientError> {
        let body = serde_json::to_vec(&serde_json::json!({"replicas":replicas}))
            .map_err(|_| ClientError::Parse("Failed to serialize replica count"))?;
        self.function_management(Method::PUT, name, "/replicas", Some(body), "set replicas")
            .await
    }

    /// Sets the limits when there are some, and reads the status otherwise.
    pub(crate) async fn resources(
        &self,
        name: &str,
        limits: &serde_json::Map<String, Value>,
    ) -> Result<serde_json::Map<String, Value>, ClientError> {
        if limits.is_empty() {
            return self
                .function_management(Method::GET, name, "/resources", None, "get resources")
                .await;
        }
        let body = serde_json::to_vec(&serde_json::json!({"limits":limits}))
            .map_err(|_| ClientError::Parse("Failed to serialize resource limits"))?;
        self.function_management(Method::PUT, name, "/resources", Some(body), "set resources")
            .await
    }
}
