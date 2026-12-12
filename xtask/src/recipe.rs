use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_yaml::Mapping;
use xtask::{
    Profile,
    selection::{Entry, Selection},
};

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RecipeFile {
    kind: RecipeKind,
    schema_version: u32,
    name: String,
    control_plane: ControlPlane,
}

#[derive(Deserialize, Serialize)]
enum RecipeKind {
    #[serde(rename = "nanofaas-rust")]
    Rust,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ControlPlane {
    modules: Vec<Entry>,
    profile: String,
    #[serde(default, skip_serializing_if = "is_false")]
    cli: bool,
}

fn is_false(value: &bool) -> bool {
    !value
}

pub(crate) struct Recipe {
    pub(crate) name: String,
    pub(crate) modules: Selection,
    pub(crate) profile: Profile,
    pub(crate) cli: bool,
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
        validate_name(&name)?;
        let modules = Selection::resolve(&control_plane.modules, path)
            .map_err(|e| format!("controlPlane.modules: {e}"))?;
        let profile = Profile::parse(&control_plane.profile)
            .map_err(|error| format!("controlPlane.profile: {error}"))?;
        Ok(Self {
            name,
            modules,
            profile,
            cli: control_plane.cli,
        })
    }
}

fn validate_name(name: &str) -> Result<(), String> {
    if name.split('-').all(|segment| {
        !segment.is_empty()
            && segment
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    }) {
        Ok(())
    } else {
        Err("name must contain lowercase ASCII letters or digits separated by hyphens".into())
    }
}

pub(crate) fn convert(source: &Path, profile: &str, output: &Path) -> Result<(), String> {
    let profile = Profile::parse(profile).map_err(|error| format!("--profile: {error}"))?;
    let (recipe, omissions) =
        project_java(source, profile).map_err(|error| format!("{}: {error}", source.display()))?;
    let yaml = serde_yaml::to_string(&recipe).map_err(|error| error.to_string())?;
    write_new(output, yaml.as_bytes()).map_err(|error| format!("{}: {error}", output.display()))?;

    for field in omissions {
        eprintln!("warning: {field}: omitted from the Rust control-plane recipe");
    }
    println!("converted recipe: {}", output.display());
    Ok(())
}

fn project_java(source: &Path, profile: Profile) -> Result<(RecipeFile, Vec<String>), String> {
    let reader = File::open(source).map_err(|error| error.to_string())?;
    let mut document: Mapping =
        serde_yaml::from_reader(reader).map_err(|error| error.to_string())?;
    if document.contains_key("kind") {
        return Err("expected a Java recipe without a kind field".into());
    }
    let version: u32 = take_field(&mut document, "", "schemaVersion")?;
    if !matches!(version, 1 | 2) {
        return Err(format!(
            "unsupported Java recipe schemaVersion {version}; expected 1 or 2"
        ));
    }

    let name: String = take_field(&mut document, "", "name")?;
    validate_name(&name).map_err(|error| format!("name: {error}"))?;
    let mut control_plane: Mapping = take_field(&mut document, "", "controlPlane")?;
    let mut modules: Vec<Entry> = take_field(&mut control_plane, "controlPlane.", "modules")?;
    let selected =
        Selection::resolve(&modules, source).map_err(|e| format!("controlPlane.modules: {e}"))?;
    if selected.external.is_empty() {
        modules = selected.ids.into_iter().map(Entry::Official).collect();
    } else {
        for entry in &mut modules {
            if let Entry::External(ext) = entry
                && let Some(path) = &mut ext.path
            {
                *path = source
                    .parent()
                    .unwrap_or(Path::new("."))
                    .join(&*path)
                    .canonicalize()
                    .map_err(|e| e.to_string())?;
            }
        }
    }
    if !control_plane
        .get("build")
        .is_some_and(serde_yaml::Value::is_mapping)
    {
        return Err("controlPlane.build: expected the Java build mapping".into());
    }

    let mut omissions = Vec::new();
    for (prefix, fields) in [("", &document), ("controlPlane.", &control_plane)] {
        for key in fields.keys() {
            let key = key
                .as_str()
                .ok_or_else(|| format!("{prefix}expected a string field name"))?;
            omissions.push(format!("{prefix}{}", key.escape_debug()));
        }
    }
    omissions.sort_unstable();

    let recipe = RecipeFile {
        kind: RecipeKind::Rust,
        schema_version: 1,
        name,
        control_plane: ControlPlane {
            modules,
            profile: profile.as_str().to_owned(),
            cli: false,
        },
    };
    Ok((recipe, omissions))
}

fn take_field<T: DeserializeOwned>(
    fields: &mut Mapping,
    prefix: &str,
    name: &str,
) -> Result<T, String> {
    let value = fields
        .remove(name)
        .ok_or_else(|| format!("{prefix}{name}: required"))?;
    serde_yaml::from_value(value).map_err(|error| format!("{prefix}{name}: {error}"))
}

fn write_new(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    if let Err(error) = file.write_all(bytes) {
        drop(file);
        let _ = std::fs::remove_file(path);
        return Err(error);
    }
    Ok(())
}
