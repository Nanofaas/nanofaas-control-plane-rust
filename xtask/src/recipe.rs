use std::fs::File;
use std::path::Path;

use serde::Deserialize;
use xtask::{Profile, modules};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RecipeFile {
    kind: RecipeKind,
    schema_version: u32,
    name: String,
    control_plane: ControlPlane,
}

#[derive(Deserialize)]
enum RecipeKind {
    #[serde(rename = "nanofaas-rust")]
    Rust,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlPlane {
    modules: Vec<String>,
    profile: String,
}

pub(crate) struct Recipe {
    pub(crate) name: String,
    pub(crate) modules: Vec<String>,
    pub(crate) profile: Profile,
}

impl Recipe {
    pub(crate) fn load(path: &Path) -> Result<Self, String> {
        Self::parse(path).map_err(|error| format!("{}: {error}", path.display()))
    }

    fn parse(path: &Path) -> Result<Self, String> {
        let reader = File::open(path).map_err(|error| error.to_string())?;
        let RecipeFile {
            kind: RecipeKind::Rust,
            schema_version,
            name,
            control_plane,
        } = serde_yaml::from_reader(reader).map_err(|error| error.to_string())?;
        if schema_version != 1 {
            return Err(format!(
                "unsupported Rust recipe schemaVersion {schema_version}"
            ));
        }
        if !name.split('-').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        }) {
            return Err(
                "name must contain lowercase ASCII letters or digits separated by hyphens".into(),
            );
        }
        let requested: Vec<_> = control_plane.modules.iter().map(String::as_str).collect();
        let modules = modules::validate(&requested)
            .map_err(|error| format!("controlPlane.modules: {error}"))?;
        let profile = Profile::parse(&control_plane.profile)
            .map_err(|error| format!("controlPlane.profile: {error}"))?;
        Ok(Self {
            name,
            modules,
            profile,
        })
    }
}
