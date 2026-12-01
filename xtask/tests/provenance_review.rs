//! Independent provenance regression: an untracked source file cannot be
//! attributed to a clean Git commit, while ignored build output can.
use std::fs;
use std::path::Path;
use std::process::Command;

fn git(repo: &Path, args: &[&str]) {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn untracked_source_is_dirty_but_ignored_build_output_is_not() {
    struct Repo(std::path::PathBuf);
    impl Drop for Repo {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let path = std::env::temp_dir().join(format!(
        "nanofaas-provenance-review-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&path).unwrap();
    let repo = Repo(path);
    git(&repo.0, &["init", "--quiet"]);
    fs::write(repo.0.join("Cargo.lock"), "version = 4\n").unwrap();
    fs::write(repo.0.join(".gitignore"), "artifacts/\n").unwrap();
    git(&repo.0, &["add", "Cargo.lock", ".gitignore"]);
    git(
        &repo.0,
        &[
            "-c",
            "user.name=Provenance test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--quiet",
            "-m",
            "fixture",
        ],
    );
    assert!(!xtask::read_source_state(&repo.0).unwrap().dirty);
    fs::create_dir(repo.0.join("artifacts")).unwrap();
    fs::write(repo.0.join("artifacts/server"), b"ignored build artifact").unwrap();
    assert!(!xtask::read_source_state(&repo.0).unwrap().dirty);
    fs::write(
        repo.0.join("untracked_module.rs"),
        b"pub const VALUE: u8 = 1;\n",
    )
    .unwrap();
    assert!(
        xtask::read_source_state(&repo.0).unwrap().dirty,
        "untracked source must not be certified as belonging to HEAD"
    );
}

#[test]
fn existing_artifact_pair_is_not_silently_overwritten() {
    let path = std::env::temp_dir().join(format!(
        "nanofaas-output-review-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&path).unwrap();
    fs::write(path.join("nanofaas-control-plane"), b"existing binary").unwrap();
    fs::write(path.join("artifact-manifest.json"), b"existing manifest").unwrap();
    let refused = xtask::preflight_output(&path).is_err();
    let preserved = fs::read(path.join("nanofaas-control-plane")).unwrap() == b"existing binary"
        && fs::read(path.join("artifact-manifest.json")).unwrap() == b"existing manifest";
    fs::remove_dir_all(&path).unwrap();
    assert!(
        refused,
        "use a new or empty output directory instead of replacing an existing pair"
    );
    assert!(preserved);
}
