//! Resolve only the source entries present in this recipe. The dependency
//! rules see qualified identities, never a catalogue of other checkouts.
use crate::{modules, origins};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Entry {
    Official(String),
    External(Box<origins::ExternalModule>),
}

#[derive(Debug)]
pub struct Selection {
    pub ids: Vec<String>,
    pub external: BTreeMap<String, External>,
}

#[derive(Debug)]
pub struct External {
    pub strong: Vec<String>,
    pub package: String,
    pub role: String,
    digest: String,
    pub source: origins::ResolvedSource,
    pub version: String,
    pub cli: bool,
}

fn read_field(root: &Path, field: &str) -> Result<String, String> {
    let path = root.join("Cargo.toml");
    let file = std::fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let manifest: toml::Value = toml::from_str(&file).map_err(|e| e.to_string())?;
    let package = &manifest["package"];
    if field == "role" {
        let role = package
            .get("metadata")
            .and_then(|v| v.get("nanofaas"))
            .and_then(|v| v.get("role"))
            .and_then(|v| v.as_str())
            .unwrap_or("extension");
        if !matches!(role, "queue" | "autoscaler" | "extension") {
            return Err(format!(
                "{}: unsupported module role {role}",
                path.display()
            ));
        }
        Ok(role.to_owned())
    } else {
        package
            .get(field)
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .ok_or_else(|| format!("{} missing package.{field}", path.display()))
    }
}

impl Selection {
    pub fn official_ids(&self) -> Vec<String> {
        self.ids
            .iter()
            .filter(|id| !self.external.contains_key(*id))
            .cloned()
            .collect()
    }
    pub fn has_external_queue(&self) -> bool {
        self.external.values().any(|m| m.role == "queue")
    }
    pub fn server_features(&self) -> String {
        let mut features = self.official_ids();
        if self.has_external_queue() {
            features.push("external-queue-runtime".into());
        }
        features.join(",")
    }
    pub fn check_sources(&self) -> Result<(), String> {
        for (id, m) in &self.external {
            if origins::content_fingerprint(&m.source.root)? != m.digest {
                return Err(format!("{id} changed after selection"));
            }
        }
        Ok(())
    }
    pub fn sources(&self, commit: &str) -> Vec<serde_json::Value> {
        self.ids.iter().map(|identity| match self.external.get(identity) {
            Some(m) => serde_json::json!({"id":identity.split_once('@').unwrap().0,"origin":m.source.origin,
                "version":m.version, "revision":m.source.fingerprint}),
            None => serde_json::json!({"id":identity,"origin":"official","version":env!("CARGO_PKG_VERSION"),"revision":commit}),
        }).collect()
    }

    pub fn from_file(path: &Path) -> Result<Self, String> {
        let input = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let entries: Vec<Entry> =
            serde_json::from_slice(&input).map_err(|e| format!("{}: {e}", path.display()))?;
        Self::resolve(&entries, path)
    }

    pub fn resolve(entries: &[Entry], file: &Path) -> Result<Self, String> {
        let mut descriptors = BTreeMap::new();
        let mut external = BTreeMap::new();
        for entry in entries {
            let (identity, descriptor) = match entry {
                Entry::Official(id) => {
                    let root = modules::module_root(id)?;
                    (id.clone(), read_descriptor(id, &root)?)
                }
                Entry::External(spec) => {
                    let id = &spec.id;
                    if !id.split('-').all(|part| {
                        !part.is_empty()
                            && part
                                .bytes()
                                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                    }) {
                        return Err(format!("Invalid external module id {id}"));
                    }
                    let source = origins::resolve(
                        spec,
                        file.parent().unwrap_or(Path::new(".")),
                        &modules::repository_root()?.join("target/module-sources"),
                    )
                    .map_err(|err| format!("Cannot resolve {id}: {err}"))?;
                    let key = format!("{id}@{}", source.origin);
                    let descriptor = read_descriptor(id, &source.root)?;
                    check_core(&key, descriptor.core.as_deref())?;
                    let repo = modules::repository_root()?;
                    crate::external::projected_manifest(&source.root, &repo, &repo)
                        .map_err(|e| format!("{key}: {e}"))?;
                    external.insert(
                        key.clone(),
                        External {
                            strong: descriptor.strong.clone(),
                            package: read_field(&source.root, "name")?,
                            role: read_field(&source.root, "role")?,
                            digest: origins::content_fingerprint(&source.root)?,
                            source,
                            version: spec.version.clone(),
                            cli: descriptor.cli,
                        },
                    );
                    (key, descriptor)
                }
            };
            if descriptors.insert(identity.clone(), descriptor).is_some() {
                return Err(format!("Duplicate requested module {identity}"));
            }
        }
        let requested: Vec<_> = descriptors.keys().map(String::as_str).collect();
        let ids = modules::validate_selection(&descriptors, &requested)?;
        for (identity, module) in &external {
            if module.role == "autoscaler"
                && !external.iter().any(|(key, queue)| {
                    queue.role == "queue"
                        && module
                            .strong
                            .iter()
                            .any(|dep| dep == key || Some(dep.as_str()) == key.split('@').next())
                })
            {
                return Err(format!(
                    "{identity} must declare the selected external queue as a strong dependency"
                ));
            }
        }
        Ok(Self { ids, external })
    }

    pub fn official(ids: Vec<String>) -> Self {
        Self {
            ids,
            external: BTreeMap::new(),
        }
    }
}

fn read_descriptor(id: &str, root: &Path) -> Result<modules::Module, String> {
    let path: PathBuf = root.join("module.properties");
    let descriptor = std::fs::read_to_string(&path)
        .map_err(|e| format!("Module {id} at {}: {e}", path.display()))?;
    modules::parse_descriptor(id, &descriptor).map_err(|e| format!("{}: {e}", path.display()))
}

fn check_core(identity: &str, requirement: Option<&str>) -> Result<(), String> {
    let core = semver::Version::parse(env!("CARGO_PKG_VERSION")).map_err(|e| e.to_string())?;
    let error = || {
        format!(
            "{identity}: core {core} incompatible with requires.core={}",
            requirement.unwrap_or("<missing>")
        )
    };
    let req = semver::VersionReq::parse(requirement.ok_or_else(error)?).map_err(|_| error())?;
    if !req.matches(&core) {
        return Err(error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn core_constraint_is_mandatory_and_upper_bound_exclusive() {
        for req in [None, Some("bad"), Some("<0.1.0"), Some(">=0.1.1")] {
            assert!(check_core("a@b", req).is_err());
        }
        assert!(check_core("a@b", Some(">=0.1.0, <0.2.0")).is_ok());
    }
}
