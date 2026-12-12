use super::*;

impl ControlPlaneClient {
    pub(crate) async fn build_metadata(
        &self,
    ) -> Result<Option<serde_json::Map<String, Value>>, ClientError> {
        let url = self.endpoint("modules/build-metadata")?;
        let response = self
            .send(Method::GET, url.clone(), None, &[], MANAGEMENT_TIMEOUT)
            .await?;
        match response.status {
            404 => Ok(None),
            200 => serde_json::from_slice(&response.body)
                .map_err(|_| ClientError::Parse("Failed to parse build metadata JSON")),
            status => Err(http_error(
                status,
                "get build metadata",
                &url,
                &response.body,
            )),
        }
    }
}
