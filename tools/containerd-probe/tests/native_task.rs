#![cfg(target_os = "linux")]

use std::{
    env,
    net::IpAddr,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use containerd_client::{
    services::v1::{Container, ListPidsRequest, ListResourcesRequest, container::Runtime},
    tonic::{Code, Request, metadata::AsciiMetadataValue},
    types::{Platform, v1::Status},
};
use nanofaas_containerd::{
    ContainerRecord, LeaseError, LeaseRecord, MetadataError, OciProcessOverrides,
    OciResourceSettings, Owner, RuntimeOptions, Snapshot, Task, TaskStatus, compose_oci_spec_any,
    connect_version, first_task_address, load_image, pull_overlayfs, resolve_rootfs_user,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const TIMEOUT: Duration = Duration::from_secs(8);
const NAMESPACE: &str = "nanofaas-test";
const ID: &str = "native-task-example-r1";

fn owner(byte: u8) -> Owner<'static> {
    Owner {
        label_prefix: "org.example",
        token: [byte; 16],
    }
}

#[tokio::test]
#[ignore = "requires a disposable containerd daemon, OCI registry and crun"]
async fn starts_an_image_process_and_removes_the_exited_task() {
    let dir = env::var_os("NANOFAAS_NATIVE_CONTAINERD_DIR")
        .map(PathBuf::from)
        .expect("missing disposable containerd fixture directory");
    let crun = env::var("NANOFAAS_NATIVE_CRUN").expect("missing fixture crun path");
    let sdk = env::var_os("NANOFAAS_NATIVE_ONE_SHOT_ROOTFS").is_some_and(|path| !path.is_empty());
    let image_reference = if sdk {
        "registry.invalid/nanofaas/probe:sdk"
    } else {
        "registry.invalid/nanofaas/probe:task"
    };
    let namespace = NAMESPACE.parse::<AsciiMetadataValue>().unwrap();
    let socket = dir.join("containerd.sock");
    let (mut client, daemon_version) = connect_version(&socket, &namespace, TIMEOUT).await.unwrap();
    assert!(!daemon_version.is_empty());
    let (arch, variant) = match env::consts::ARCH {
        "x86_64" => ("amd64", ""),
        "aarch64" => ("arm64", "v8"),
        _ => panic!("provide a registry fixture for this test architecture"),
    };
    let platform = Platform {
        os: "linux".to_owned(),
        architecture: arch.to_owned(),
        variant: variant.to_owned(),
        ..Platform::default()
    };
    pull_overlayfs(
        &client,
        &namespace,
        image_reference,
        Some(&dir.join("registry-hosts")),
        platform.clone(),
        TIMEOUT,
    )
    .await
    .unwrap();
    let image = load_image(
        &client,
        NAMESPACE,
        image_reference,
        &platform,
        1024 * 1024,
        TIMEOUT,
    )
    .await
    .unwrap();
    let lease_id = "nanofaas-task-test-lease";
    let lease = LeaseRecord::new(&namespace, lease_id, owner(1)).unwrap();
    let foreign_lease = LeaseRecord::new(&namespace, lease_id, owner(2)).unwrap();
    lease.create(&client, TIMEOUT).await.unwrap();
    assert!(matches!(
        foreign_lease.create(&client, TIMEOUT).await,
        Err(LeaseError::Rpc(Code::AlreadyExists))
    ));
    let snapshot = Snapshot::new(NAMESPACE, ID, &image.snapshot_parent, owner(1)).unwrap();
    let mounts = snapshot.prepare(&client, lease_id, TIMEOUT).await.unwrap();

    // Read the account files from this synthetic overlayfs before giving the
    // same snapshot to the task. This mount lives only in the test namespace.
    let rootfs = dir.join("inspect-rootfs");
    std::fs::create_dir(&rootfs).unwrap();
    let [overlay] = mounts.as_slice() else {
        panic!("expected one overlayfs mount")
    };
    assert_eq!(overlay.r#type, "overlay");
    let task_ready = overlay
        .options
        .iter()
        .find_map(|option| option.strip_prefix("upperdir="))
        .map(|upper| PathBuf::from(upper).join("app/task-ready"));
    assert!(
        Command::new("mount")
            .args([
                "-t",
                "overlay",
                "-o",
                &overlay.options.join(","),
                &overlay.source
            ])
            .arg(&rootfs)
            .status()
            .unwrap()
            .success()
    );
    let account = resolve_rootfs_user(&rootfs, Some("app"), 65_536);
    let user = resolve_rootfs_user(&rootfs, image.process.user.as_deref(), 65_536);
    nanofaas_containerd::release_scratch_mountpoint(&rootfs).unwrap();
    assert!(!rootfs.exists());
    nanofaas_containerd::release_scratch_mountpoint(&rootfs).unwrap();
    let account = account.unwrap();
    assert_eq!(
        (account.uid, account.gid, account.additional_gids),
        (1000, 1001, vec![1002])
    );
    let user = user.unwrap();
    let namespace_path = env::var("NANOFAAS_NATIVE_NETNS").ok();
    let cgroup = env::var("NANOFAAS_NATIVE_CGROUP").ok();
    let resources = if cgroup.is_some() {
        OciResourceSettings {
            cpu_shares: Some(512),
            cpu_quota: Some(50_000),
            memory_reservation: Some(16 * 1024 * 1024),
            memory_limit: Some(32 * 1024 * 1024),
        }
    } else {
        OciResourceSettings::default()
    };
    let spec = compose_oci_spec_any(
        &image.process,
        &user,
        OciProcessOverrides {
            network_namespace: namespace_path.as_deref(),
            cgroups_path: cgroup.as_deref(),
            resources,
            ..OciProcessOverrides::default()
        },
    )
    .unwrap();
    let runtime = RuntimeOptions {
        no_new_keyring: true,
        binary_name: crun,
        root: dir.join("crun").to_str().unwrap().to_owned(),
        ..RuntimeOptions::default()
    };
    let record = ContainerRecord::new(&namespace, ID, ID, owner(1)).unwrap();
    let foreign = ContainerRecord::new(&namespace, ID, ID, owner(2)).unwrap();
    let container = Container {
        id: ID.to_owned(),
        image: image_reference.to_owned(),
        snapshotter: "overlayfs".to_owned(),
        snapshot_key: ID.to_owned(),
        spec: Some(spec),
        runtime: Some(Runtime {
            name: "io.containerd.runc.v2".to_owned(),
            options: Some(runtime.to_any()),
        }),
        ..Container::default()
    };
    record
        .create(&client, container.clone(), TIMEOUT)
        .await
        .unwrap();
    assert!(matches!(
        foreign.create(&client, container, TIMEOUT).await,
        Err(MetadataError::Rpc(Code::AlreadyExists))
    ));
    assert!(matches!(
        foreign.remove_checked(&client, TIMEOUT).await,
        Err(MetadataError::OwnershipMismatch)
    ));
    assert!(matches!(
        foreign_lease.release_checked(&client, TIMEOUT).await,
        Err(LeaseError::OwnershipMismatch)
    ));
    lease.release_checked(&client, TIMEOUT).await.unwrap();
    let removed = client
        .leases()
        .list_resources(scoped(
            &namespace,
            ListResourcesRequest {
                id: lease_id.to_owned(),
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(removed.code(), Code::NotFound);
    lease.release_checked(&client, TIMEOUT).await.unwrap();

    let task = Task::new(&namespace, ID).unwrap();
    let unstarted = task.create(&client, mounts.clone(), TIMEOUT).await.unwrap();
    let observed = task.observe(&client, TIMEOUT).await.unwrap().unwrap();
    assert_eq!(
        (observed.status, observed.pid),
        (TaskStatus::Created, unstarted)
    );
    task.delete_exited(&client, TIMEOUT).await.unwrap();
    assert!(task.observe(&client, TIMEOUT).await.unwrap().is_none());

    let created = task.create(&client, mounts, TIMEOUT).await.unwrap();
    assert_ne!(created, 0);
    assert_eq!(task.start(&client, TIMEOUT).await.unwrap(), created);
    if let Some(path) = &cgroup {
        let pids = client
            .tasks()
            .list_pids(scoped(
                &namespace,
                ListPidsRequest {
                    container_id: ID.to_owned(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .processes;
        assert!(pids.iter().any(|process| process.pid == created));
        let directory = Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/'));
        let weight: u16 = std::fs::read_to_string(directory.join("cpu.weight"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            (1..100).contains(&weight),
            "expected CPU weight below its default, got {weight}"
        );
        for (file, expected) in [
            ("cpu.max", "50000 100000"),
            ("memory.low", "16777216"),
            ("memory.max", "33554432"),
        ] {
            assert_eq!(
                std::fs::read_to_string(directory.join(file))
                    .unwrap()
                    .trim(),
                expected,
                "{file}"
            );
        }
    }
    if let Ok(mode) = env::var("NANOFAAS_NATIVE_STOP") {
        wait_task_ready(task_ready.as_ref().unwrap()).await;
        let grace = if mode == "kill" {
            Duration::from_millis(500)
        } else {
            Duration::from_secs(2)
        };
        let exit = task.stop_owned(&client, TIMEOUT, grace).await.unwrap();
        assert_eq!(exit, Some(if mode == "kill" { 137 } else { 43 }));
    } else {
        if env::var("NANOFAAS_NATIVE_CNI_INGRESS").as_deref() == Ok("1") {
            let netns = Path::new(namespace_path.as_ref().unwrap());
            let result = std::fs::read(env::var_os("NANOFAAS_NATIVE_CNI_RESULT").unwrap()).unwrap();
            let result = serde_json::from_slice(&result).unwrap();
            let address = first_task_address(&result, netns, "eth0").unwrap().unwrap();
            let sdk_status = if sdk {
                Some(wait_sdk_ready(address).await)
            } else {
                wait_task_ready(task_ready.as_ref().unwrap()).await;
                None
            };
            if env::var("NANOFAAS_NATIVE_RESTART").as_deref() == Ok("1") {
                std::fs::write(dir.join("restart-request"), b"").unwrap();
                wait_task_ready(&dir.join("daemon-restarted")).await;
            }
            drop(client);
            let (reconnected, version) =
                connect_version(&socket, &namespace, TIMEOUT).await.unwrap();
            assert_eq!(version, daemon_version);
            client = reconnected;
            assert!(
                record
                    .observe_owned(&client, TIMEOUT)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(matches!(
                foreign.observe_owned(&client, TIMEOUT).await,
                Err(MetadataError::OwnershipMismatch)
            ));
            let observed = task.observe(&client, TIMEOUT).await.unwrap();
            assert_eq!(
                observed.map(|process| (process.status, process.pid)),
                Some((Status::Running, created))
            );
            assert_eq!(
                observed_inventory(&socket, &daemon_version),
                serde_json::json!([{"id": ID, "running": true, "pid": created}])
            );
            if let Some(before) = sdk_status {
                assert_sdk_invocation(address, &before["incarnation"]).await;
                assert!(
                    task.stop_owned(&client, TIMEOUT, TIMEOUT)
                        .await
                        .unwrap()
                        .is_some()
                );
            } else {
                assert_task_http(address, "/health", "ready\n").await;
                assert_task_http(address, "/cgi-bin/echo", "nanofaas-task-http\n").await;
            }
        }
        if !sdk {
            assert_eq!(task.wait(&client, TIMEOUT).await.unwrap(), 42);
        }
    }
    task.delete_exited(&client, TIMEOUT).await.unwrap();
    task.delete_exited(&client, TIMEOUT).await.unwrap();
    assert_eq!(
        observed_inventory(&socket, &daemon_version),
        serde_json::json!([{"id": ID, "running": false, "pid": null}])
    );
    record.remove_checked(&client, TIMEOUT).await.unwrap();
    record.remove_checked(&client, TIMEOUT).await.unwrap();
    snapshot.remove_checked(&client, TIMEOUT).await.unwrap();
    assert_eq!(
        observed_inventory(&socket, &daemon_version),
        serde_json::json!([])
    );
}

fn observed_inventory(socket: &Path, daemon_version: &str) -> serde_json::Value {
    let output = Command::new(env!("CARGO_BIN_EXE_containerd-probe"))
        .arg(socket)
        .args([NAMESPACE, "--json"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    let mut inventory: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(inventory["version"], daemon_version);
    inventory["containers"].take()
}

async fn wait_task_ready(marker: &std::path::Path) {
    tokio::time::timeout(TIMEOUT, async {
        while !marker.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("task prepared its test endpoint or signal handler");
}

async fn assert_task_http(address: IpAddr, path: &str, expected_body: &str) {
    let response = task_http(address, &format!("GET {path} HTTP/1.0\r\n\r\n"))
        .await
        .unwrap();
    assert_eq!(ok_body(&response), expected_body, "{path}");
}

async fn task_http(address: IpAddr, request: &str) -> std::io::Result<String> {
    let response = tokio::time::timeout(TIMEOUT, async {
        let mut connection = TcpStream::connect((address, 8080)).await?;
        connection.write_all(request.as_bytes()).await?;
        let mut response = Vec::new();
        connection
            .take(64 * 1024)
            .read_to_end(&mut response)
            .await?;
        Ok::<_, std::io::Error>(response)
    })
    .await
    .map_err(std::io::Error::other)??;
    String::from_utf8(response).map_err(std::io::Error::other)
}

fn ok_body(response: &str) -> &str {
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .expect("valid HTTP response");
    let status = headers.lines().next().unwrap();
    assert_eq!(
        status.split_ascii_whitespace().nth(1),
        Some("200"),
        "{status}: {body}"
    );
    body
}

async fn wait_sdk_ready(address: IpAddr) -> serde_json::Value {
    let response = tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Ok(response) = task_http(address, "GET /health HTTP/1.0\r\n\r\n").await
                && response
                    .lines()
                    .next()
                    .is_some_and(|line| line.split_ascii_whitespace().nth(1) == Some("200"))
            {
                return task_http(address, "GET /runtime/status HTTP/1.0\r\n\r\n")
                    .await
                    .unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("SDK becomes healthy over CNI");
    let status: serde_json::Value = serde_json::from_str(ok_body(&response)).unwrap();
    assert_eq!(status["maxConcurrentHandlers"], 1);
    assert_eq!(status["activeHandlers"], 0);
    assert_eq!(status["physicalReleaseProof"], true);
    assert!(
        status["incarnation"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    status
}

async fn assert_sdk_invocation(address: IpAddr, incarnation: &serde_json::Value) {
    assert_eq!(&wait_sdk_ready(address).await["incarnation"], incarnation);
    for seed in [23, 24] {
        let id = format!("native-sdk-{seed}");
        let input = serde_json::json!({
            "input": {"iterations": 0, "working_set_bytes": 0, "seed": seed}
        })
        .to_string();
        let request = format!(
            "POST /invoke HTTP/1.0\r\nContent-Type: application/json\r\nX-Execution-Id: {id}\r\nX-Dispatch-Attempt: 1\r\nContent-Length: {}\r\n\r\n{input}",
            input.len()
        );
        let response = task_http(address, &request).await.unwrap();
        let value: u64 = serde_json::from_str(ok_body(&response)).unwrap();
        assert_eq!(value, seed);
        let receipt = task_http(
            address,
            &format!("GET /runtime/executions/{id} HTTP/1.0\r\n\r\n"),
        )
        .await
        .unwrap();
        let receipt: serde_json::Value = serde_json::from_str(ok_body(&receipt)).unwrap();
        assert_eq!(receipt["state"], "RELEASED");
        assert_eq!(receipt["executionId"], id);
        assert_eq!(receipt["dispatchAttempt"], "1");
        assert_eq!(&receipt["incarnation"], incarnation);
    }
}

fn scoped<T>(namespace: &AsciiMetadataValue, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("containerd-namespace", namespace.clone());
    request.set_timeout(TIMEOUT);
    request
}
