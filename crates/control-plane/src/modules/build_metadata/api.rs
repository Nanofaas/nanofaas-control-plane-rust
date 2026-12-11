//! Build identity and runtime metadata exposed by this module.

use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildMetadata {
    pub version: Option<String>,
    pub revision: Option<String>,
    pub dirty: Option<bool>,
    pub modules: Option<Vec<String>>,
    pub build: Build,
    pub runtime: Runtime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Build {
    pub r#type: String,
    pub variant: Option<String>,
    pub optimization: Option<String>,
    pub base_images: BaseImages,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BaseImages {
    pub builder: Option<String>,
    pub runtime: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Runtime {
    pub architecture: Option<String>,
    pub kernel_version: Option<String>,
    pub java_version: Option<String>,
    pub vm: Option<String>,
    pub garbage_collectors: Option<Vec<String>>,
}
