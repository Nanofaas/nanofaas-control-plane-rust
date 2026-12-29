use std::ffi::OsString;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use ring::digest::{SHA256, digest};
use xtask::origins::{ExternalModule, resolve};

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let unique = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-registry-test-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct CargoEnvironment {
    home: Option<OsString>,
    offline: Option<OsString>,
}

impl CargoEnvironment {
    fn use_home(home: &Path) -> Self {
        let saved = Self {
            home: std::env::var_os("CARGO_HOME"),
            offline: std::env::var_os("CARGO_NET_OFFLINE"),
        };
        // This integration binary contains one test, so no peer test can observe
        // the temporary Cargo home. It contains only the local registry config.
        unsafe {
            std::env::set_var("CARGO_HOME", home);
            // Cargo must read the local file:// index. This cannot access a remote host.
            std::env::set_var("CARGO_NET_OFFLINE", "false");
        }
        saved
    }
}

impl Drop for CargoEnvironment {
    fn drop(&mut self) {
        unsafe {
            match self.home.take() {
                Some(home) => std::env::set_var("CARGO_HOME", home),
                None => std::env::remove_var("CARGO_HOME"),
            }
            match self.offline.take() {
                Some(offline) => std::env::set_var("CARGO_NET_OFFLINE", offline),
                None => std::env::remove_var("CARGO_NET_OFFLINE"),
            }
        }
    }
}

fn checked(command: &mut Command) {
    let output = command.output().expect("command must start");
    assert!(
        output.status.success(),
        "local fixture command failed with status {} ({})",
        output.status,
        cargo_reason(&String::from_utf8_lossy(&output.stderr))
    );
}

fn cargo_reason(stderr: &str) -> &'static str {
    if stderr.contains("no matching package") {
        "registry package name was not found"
    } else if stderr.contains("failed to select a version")
        || stderr.contains("no matching version")
    {
        "registry package version was not found"
    } else if stderr.contains("failed to download") || stderr.contains("unable to download") {
        "registry crate archive could not be downloaded"
    } else if stderr.contains("checksum") {
        "registry crate checksum did not match"
    } else if stderr.contains("unpack") || stderr.contains("archive") || stderr.contains("tar") {
        "registry crate archive could not be unpacked"
    } else if stderr.contains("parse manifest") {
        "registry crate manifest could not be parsed"
    } else if stderr.contains("file://") {
        "Cargo rejected a local file URL"
    } else {
        "Cargo reported another resolution error"
    }
}

fn git(path: &Path, args: &[&str]) {
    let mut command = Command::new("git");
    command.arg("-C").arg(path).args(args);
    checked(&mut command);
}

fn package_archive(root: &Path, cargo_home: &Path) -> Vec<u8> {
    let package_dir = root.join("actual-package-1.2.3");
    fs::create_dir_all(package_dir.join("src")).unwrap();
    fs::write(
        package_dir.join("Cargo.toml"),
        "[package]\nname = \"actual-package\"\nversion = \"1.2.3\"\nedition = \"2024\"\n",
    )
    .unwrap();
    fs::write(package_dir.join("src/lib.rs"), "pub fn module() {}\n").unwrap();
    let target_dir = root.join("package-target");
    let mut command = Command::new("cargo");
    command
        .args([
            "package",
            "--allow-dirty",
            "--no-verify",
            "--offline",
            "--manifest-path",
        ])
        .arg(package_dir.join("Cargo.toml"))
        .arg("--target-dir")
        .arg(&target_dir)
        .env("CARGO_HOME", cargo_home)
        .env("CARGO_NET_OFFLINE", "true");
    checked(&mut command);
    fs::read(target_dir.join("package/actual-package-1.2.3.crate")).unwrap()
}

struct DownloadServer {
    address: String,
    shutdown: Arc<AtomicBool>,
    requests: Arc<Mutex<Vec<String>>>,
    thread: Option<JoinHandle<()>>,
}

impl DownloadServer {
    fn new(crate_archive: Vec<u8>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        listener.set_nonblocking(true).unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_shutdown = Arc::clone(&shutdown);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let thread_requests = Arc::clone(&requests);
        let thread = thread::spawn(move || {
            while !thread_shutdown.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let mut request = [0; 4096];
                        let count = stream.read(&mut request).unwrap_or(0);
                        let request_line = String::from_utf8_lossy(&request[..count]);
                        let path = request_line
                            .lines()
                            .next()
                            .and_then(|line| line.split_whitespace().nth(1))
                            .unwrap_or("/");
                        thread_requests.lock().unwrap().push(path.to_owned());
                        let successful = path == "/actual-package/1.2.3/download";
                        let (status, body) = if successful {
                            ("200 OK", crate_archive.as_slice())
                        } else {
                            ("404 Not Found", &[][..])
                        };
                        let _ = write!(
                            stream,
                            "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(body);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            address,
            shutdown,
            requests,
            thread: Some(thread),
        }
    }
}

impl Drop for DownloadServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[test]
fn resolves_registry_package_alias_in_isolated_cargo_home() {
    let temp = TempDir::new();
    let cargo_home = temp.0.join("cargo-home");
    let index = temp.0.join("registry-index");
    let archive_root = temp.0.join("downloads");
    fs::create_dir_all(&cargo_home).unwrap();
    fs::create_dir_all(index.join("ac/tu")).unwrap();
    let _cargo_environment = CargoEnvironment::use_home(&cargo_home);
    let archive = package_archive(&archive_root, &cargo_home);
    let checksum = digest(&SHA256, &archive);
    let checksum = checksum
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();

    let download_server = DownloadServer::new(archive.clone());
    let download_url = format!(
        "http://{}/{{crate}}/{{version}}/download",
        download_server.address
    );
    fs::write(
        index.join("config.json"),
        format!("{{\"dl\":\"{download_url}\"}}"),
    )
    .unwrap();
    fs::write(
        index.join("ac/tu/actual-package"),
        format!(
            "{{\"name\":\"actual-package\",\"vers\":\"1.2.3\",\"deps\":[],\"cksum\":\"{checksum}\",\"features\":{{}},\"yanked\":false}}\n"
        ),
    )
    .unwrap();
    git(&index, &["init", "--quiet"]);
    git(&index, &["config", "user.email", "test@example.invalid"]);
    git(&index, &["config", "user.name", "NanoFaaS tests"]);
    git(&index, &["add", "."]);
    git(&index, &["commit", "--quiet", "-m", "local registry index"]);
    fs::write(
        cargo_home.join("config.toml"),
        format!(
            "[registries.local-test]\nindex = \"file://{}\"\n",
            index.display()
        ),
    )
    .unwrap();

    let recipe_dir = temp.0.join("recipe");
    let cache_dir = temp.0.join("source-cache");
    fs::create_dir_all(&recipe_dir).unwrap();
    fs::create_dir_all(recipe_dir.join("src")).unwrap();
    fs::write(recipe_dir.join("src/lib.rs"), "").unwrap();
    fs::write(
        recipe_dir.join("Cargo.toml"),
        "[package]\nname = \"registry-fixture\"\nversion = \"0.0.0\"\nedition = \"2024\"\n\n[workspace]\n\n[dependencies.module-alias]\nversion = \"=1.2.3\"\nregistry = \"local-test\"\npackage = \"actual-package\"\n",
    )
    .unwrap();
    let mut cargo_metadata = Command::new("cargo");
    cargo_metadata
        .args(["metadata", "--format-version", "1", "--manifest-path"])
        .arg(recipe_dir.join("Cargo.toml"));
    let output = cargo_metadata.output().unwrap();
    assert!(
        output.status.success(),
        "local registry Cargo metadata failed ({}) with download paths {:?}",
        cargo_reason(&String::from_utf8_lossy(&output.stderr)),
        download_server.requests.lock().unwrap()
    );
    fs::remove_dir_all(recipe_dir.join("src")).unwrap();
    fs::remove_file(recipe_dir.join("Cargo.toml")).unwrap();
    let spec = ExternalModule {
        id: "module-alias".into(),
        version: "1.2.3".into(),
        path: None,
        git: None,
        rev: None,
        registry: Some("local-test".into()),
        package: Some("actual-package".into()),
        subdir: None,
    };

    let resolved = resolve(&spec, &recipe_dir, &cache_dir).unwrap();
    assert_eq!(resolved.origin, "local-test/actual-package");
    assert!(resolved.root.join("Cargo.toml").is_file());
    assert_eq!(resolved.fingerprint.len(), 64);
    let manifest = fs::read_to_string(resolved.root.join("Cargo.toml")).unwrap();
    assert!(manifest.contains("name = \"actual-package\""));
    assert!(!resolved.root.starts_with(cache_dir));
}
