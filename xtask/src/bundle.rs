//! Publish a server and CLI only once both builders agree on the inputs.
use crate::{
    Profile, SourceState, preflight_output, read_source_state, run_selected_build,
    run_selected_cli, selection::Selection, verify_source_unchanged,
};
use serde_json::{Value, json};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

const MANIFEST: &str = "artifact-manifest.json";
struct Stage(PathBuf);

impl Stage {
    fn new(parent: &Path) -> io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        fs::create_dir_all(parent)?;
        loop {
            let path = parent.join(format!(
                ".nanofaas-bundle-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
    }
}
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn validate(
    server: &Value,
    cli: &Value,
    selection: &Selection,
    profile: Profile,
    before: &SourceState,
) -> Result<(), String> {
    for key in [
        "sourceCommit",
        "lockfileSha256",
        "target",
        "rustcVersion",
        "profile",
        "moduleSources",
    ] {
        if server[key].is_null() || server[key] != cli[key] {
            return Err(format!("server and CLI disagree on {key}"));
        }
    }
    let ids = json!(selection.ids);
    if server["sourceCommit"] != before.commit
        || server["lockfileSha256"] != before.lockfile_sha256
        || server["profile"] != profile.as_str()
        || server["moduleSources"] != json!(selection.sources(&before.commit))
        || server["requestedModules"] != ids
        || server["effectiveModules"] != ids
        || cli["modules"] != ids
    {
        return Err("bundle inputs changed during assembly".into());
    }
    Ok(())
}

pub fn assemble(
    selection: &Selection,
    profile: Profile,
    output: &Path,
    repo: &Path,
) -> Result<(PathBuf, PathBuf), String> {
    preflight_output(output)?;
    let before = read_source_state(repo)?;
    if before.dirty {
        return Err("source tree is dirty; a distribution build requires a clean tree".into());
    }
    let stage = Stage::new(&repo.join("target")).map_err(|e| e.to_string())?;
    let server = run_selected_build(selection, profile, &stage.0.join("control-plane"), repo)?;
    let cli = run_selected_cli(selection, profile, &stage.0.join("cli"), repo)?;
    let cli = serde_json::from_slice(&fs::read(cli).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    validate(
        &server.manifest.to_json(),
        &cli,
        selection,
        profile,
        &before,
    )?;
    selection.check_sources()?;
    verify_source_unchanged(&before, &read_source_state(repo)?)?;
    fs::create_dir_all(output.parent().ok_or("missing output parent")?)
        .map_err(|e| e.to_string())?;
    fs::rename(&stage.0, output).map_err(|e| e.to_string())?;
    Ok((
        output.join("control-plane").join(MANIFEST),
        output.join("cli").join(MANIFEST),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn changed_revision_is_rejected() {
        let before = SourceState {
            commit: "a".into(),
            lockfile_sha256: "lock".into(),
            dirty: false,
        };
        let error = validate(
            &json!({"sourceCommit":"a"}),
            &json!({"sourceCommit":"b"}),
            &Selection::official(vec![]),
            Profile::Dev,
            &before,
        )
        .unwrap_err();
        assert!(error.contains("sourceCommit"));
    }
}
