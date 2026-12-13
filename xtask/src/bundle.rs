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
    check_output(output)?;
    let before = read_source_state(repo)?;
    if before.dirty {
        return Err("source tree is dirty; a distribution build requires a clean tree".into());
    }
    assemble_at(selection, profile, output, repo, &before)
}

pub fn assemble_at(
    selection: &Selection,
    profile: Profile,
    output: &Path,
    repo: &Path,
    before: &SourceState,
) -> Result<(PathBuf, PathBuf), String> {
    let stage = Stage::new(&repo.join("target")).map_err(|e| e.to_string())?;
    let server = run_selected_build(
        selection,
        profile,
        &stage.0.join("control-plane"),
        repo,
        Some(before),
    )?;
    let cli = run_selected_cli(selection, profile, &stage.0.join("cli"), repo, Some(before))?;
    let cli = serde_json::from_slice(&fs::read(cli).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    validate(&server.manifest.to_json(), &cli, selection, profile, before)?;
    selection.check_sources()?;
    verify_source_unchanged(before, &read_source_state(repo)?)?;
    publish_bundle(&stage.0, output)?;
    Ok((
        output.join("control-plane").join(MANIFEST),
        output.join("cli").join(MANIFEST),
    ))
}

const PRODUCTS: [(&str, &str); 2] = [
    ("control-plane", "nanofaas-control-plane"),
    ("cli", "nanofaas"),
];

fn check_output(output: &Path) -> Result<(), String> {
    if output.is_symlink() {
        return Err("bundle output must not be a symbolic link".into());
    }
    preflight_output(output)
}

fn publish_bundle(staged: &Path, output: &Path) -> Result<(), String> {
    let parent = output.parent().ok_or("missing output parent")?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    // Only the final rename needs the destination filesystem. Copying after
    // both Git checks also supports non-ignored output inside the checkout.
    let local =
        Stage::new(parent).map_err(|e| format!("cannot create bundle staging directory: {e}"))?;
    let ready = local.0.join("ready");
    fs::create_dir(&ready).map_err(|e| e.to_string())?;
    for (product, binary) in PRODUCTS {
        let src = staged.join(product);
        let dest = ready.join(product);
        fs::create_dir(&dest).map_err(|e| e.to_string())?;
        let bytes = fs::read(src.join(MANIFEST)).map_err(|e| e.to_string())?;
        let manifest: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        fs::copy(src.join(binary), dest.join(binary))
            .map_err(|e| format!("copying {product}: {e}"))?;
        if crate::hash_file(&dest.join(binary))? != manifest["binarySha256"] {
            return Err(format!("digest mismatch for {product}"));
        }
        fs::write(dest.join(MANIFEST), bytes).map_err(|e| e.to_string())?;
    }
    // Serialize the short check-and-rename section across processes. Locking
    // the parent leaves no stale lock file after a crash.
    let lock = fs::File::open(parent).map_err(|e| e.to_string())?;
    lock.lock()
        .map_err(|e| format!("cannot reserve bundle destination: {e}"))?;
    check_output(output)?;
    fs::rename(&ready, output).map_err(|e| format!("cannot publish bundle: {e}"))?;
    Ok(())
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

    fn sample(parent: &Path) -> Stage {
        let stage = Stage::new(parent).unwrap();
        for (dir, binary) in PRODUCTS {
            let path = stage.0.join(dir);
            fs::create_dir(&path).unwrap();
            fs::write(path.join(binary), binary).unwrap();
            let hash = crate::hash_file(&path.join(binary)).unwrap();
            fs::write(
                path.join(MANIFEST),
                json!({"binarySha256":hash}).to_string(),
            )
            .unwrap();
        }
        stage
    }

    #[test]
    fn concurrent_publish_has_one_winner() {
        let root = Stage::new(&std::env::temp_dir()).unwrap();
        let data = sample(&root.0);
        let output = root.0.join("out");
        fs::create_dir(&output).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let write = || {
            barrier.wait();
            publish_bundle(&data.0, &output)
        };
        let wins = std::thread::scope(|scope| {
            let other = scope.spawn(write);
            [write(), other.join().unwrap()]
                .into_iter()
                .filter(Result::is_ok)
                .count()
        });
        assert_eq!(wins, 1);
        assert!(output.join("cli/nanofaas").is_file());
    }

    #[test]
    fn occupied_output_survives() {
        let root = Stage::new(&std::env::temp_dir()).unwrap();
        let data = sample(&root.0);
        let output = root.0.join("out");
        fs::create_dir(&output).unwrap();
        let sentinel = output.join("sentinel");
        fs::write(&sentinel, b"keep").unwrap();
        assert!(publish_bundle(&data.0, &output).is_err());
        assert_eq!(fs::read(sentinel).unwrap(), b"keep");
        #[cfg(unix)]
        {
            let link = root.0.join("link");
            std::os::unix::fs::symlink(root.0.join("absent"), &link).unwrap();
            assert!(publish_bundle(&data.0, &link).is_err());
            assert!(link.is_symlink());
        }
    }

    #[test]
    fn copy_failure_is_retryable() {
        let root = Stage::new(&std::env::temp_dir()).unwrap();
        let data = sample(&root.0);
        let output = root.0.join("out");
        let binary = data.0.join("cli/nanofaas");
        fs::write(&binary, "corrupt").unwrap();
        assert!(publish_bundle(&data.0, &output).is_err());
        assert!(!output.exists());
        fs::create_dir(&output).unwrap();
        assert!(publish_bundle(&data.0, &output).is_err());
        assert_eq!(fs::read_dir(&output).unwrap().count(), 0);
        fs::write(&binary, "nanofaas").unwrap();
        publish_bundle(&data.0, &output).unwrap();
    }
}
