#![cfg(target_os = "linux")]

use std::{env, path::PathBuf, process::Command, time::Duration};

use containerd_client::{
    Client,
    services::v1::{Container, CreateRequest, DeleteRequest, container::Runtime},
    tonic::{Code, Request, metadata::AsciiMetadataValue},
    types::Platform,
};
use nanofaas_containerd_transport_probe::{
    ContainerRecord, MetadataError, Snapshot, Task, load_image, pull_overlayfs, resolve_rootfs_user,
};
use prost::Message;
use prost_types::Any;
use serde_json::json;

const TIMEOUT: Duration = Duration::from_secs(8);
const NAMESPACE: &str = "nanofaas-test";
const ID: &str = "native-task-example-r1";
const IMAGE: &str = "registry.invalid/nanofaas/probe:task";

#[derive(Message)]
struct RuntimeOptions {
    #[prost(bool, tag = "2")]
    no_new_keyring: bool,
    #[prost(string, tag = "6")]
    binary_name: String,
    #[prost(string, tag = "7")]
    root: String,
}

#[tokio::test]
#[ignore = "requires a disposable containerd daemon, OCI registry and crun"]
async fn starts_an_image_process_and_removes_the_exited_task() {
    let dir = env::var_os("NANOFAAS_NATIVE_CONTAINERD_DIR")
        .map(PathBuf::from)
        .expect("missing disposable containerd fixture directory");
    let crun = env::var("NANOFAAS_NATIVE_CRUN").expect("missing fixture crun path");
    let client = Client::from_path(dir.join("containerd.sock"))
        .await
        .unwrap();
    let namespace = NAMESPACE.parse::<AsciiMetadataValue>().unwrap();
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
        IMAGE,
        Some(&dir.join("registry-hosts")),
        platform.clone(),
        TIMEOUT,
    )
    .await
    .unwrap();
    let image = load_image(&client, NAMESPACE, IMAGE, &platform, 1024 * 1024, TIMEOUT)
        .await
        .unwrap();
    let lease_id = "nanofaas-task-test-lease";
    client
        .leases()
        .create(scoped(
            &namespace,
            CreateRequest {
                id: lease_id.to_owned(),
                ..CreateRequest::default()
            },
        ))
        .await
        .unwrap();
    let snapshot = Snapshot::new(NAMESPACE, ID, &image.snapshot_parent, [1; 16]).unwrap();
    let mounts = snapshot.prepare(&client, lease_id, TIMEOUT).await.unwrap();

    let mut args = image.process.entrypoint;
    args.extend(image.process.command);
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
    assert!(
        Command::new("umount")
            .arg(&rootfs)
            .status()
            .unwrap()
            .success()
    );
    let account = account.unwrap();
    assert_eq!(
        (account.uid, account.gid, account.additional_gids),
        (1000, 1001, vec![1002])
    );
    let user = user.unwrap();
    let mut namespaces = vec![
        json!({"type":"mount"}),
        json!({"type":"pid"}),
        json!({"type":"ipc"}),
        json!({"type":"uts"}),
    ];
    if let Ok(path) = env::var("NANOFAAS_NATIVE_NETNS") {
        namespaces.push(json!({"type":"network", "path":path}));
    }
    let spec = json!({
        "ociVersion": "1.0.0",
        "root": {"path": "rootfs"},
        "process": {
            "args": args,
            "env": image.process.environment,
            "cwd": image.process.working_dir.unwrap(),
            "user": {"uid": user.uid, "gid": user.gid, "additionalGids": user.additional_gids},
            "noNewPrivileges": true
        },
        "mounts": [
            {"destination": "/proc", "type": "proc", "source": "proc"},
            {"destination": "/dev", "type": "tmpfs", "source": "tmpfs"}
        ],
        "linux": {"namespaces": namespaces}
    });
    let runtime = RuntimeOptions {
        no_new_keyring: true,
        binary_name: crun,
        root: dir.join("crun").to_str().unwrap().to_owned(),
    };
    let record = ContainerRecord::new(&namespace, ID, ID, [1; 16]).unwrap();
    let foreign = ContainerRecord::new(&namespace, ID, ID, [2; 16]).unwrap();
    let container = Container {
        id: ID.to_owned(),
        image: IMAGE.to_owned(),
        snapshotter: "overlayfs".to_owned(),
        snapshot_key: ID.to_owned(),
        spec: Some(Any {
            type_url: "types.containerd.io/opencontainers/runtime-spec/1/Spec".to_owned(),
            value: serde_json::to_vec(&spec).unwrap(),
        }),
        runtime: Some(Runtime {
            name: "io.containerd.runc.v2".to_owned(),
            options: Some(Any {
                type_url: "containerd.runc.v1.Options".to_owned(),
                value: runtime.encode_to_vec(),
            }),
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
    client
        .leases()
        .delete(scoped(
            &namespace,
            DeleteRequest {
                id: lease_id.to_owned(),
                sync: true,
            },
        ))
        .await
        .unwrap();

    let task = Task::new(&namespace, ID).unwrap();
    let created = task.create(&client, mounts, TIMEOUT).await.unwrap();
    assert_ne!(created, 0);
    assert_eq!(task.start(&client, TIMEOUT).await.unwrap(), created);
    if let Ok(mode) = env::var("NANOFAAS_NATIVE_STOP") {
        let task_ready = task_ready.expect("overlayfs must have a writable upper directory");
        tokio::time::timeout(TIMEOUT, async {
            while !task_ready.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("task installs its signal handler before the test stops it");
        let grace = if mode == "kill" {
            Duration::from_millis(500)
        } else {
            Duration::from_secs(2)
        };
        let exit = task.stop_owned(&client, grace).await.unwrap();
        assert_eq!(exit, Some(if mode == "kill" { 137 } else { 43 }));
    } else {
        assert_eq!(task.wait(&client, TIMEOUT).await.unwrap(), 42);
    }
    task.delete_exited(&client, TIMEOUT).await.unwrap();
    task.delete_exited(&client, TIMEOUT).await.unwrap();
    record.remove_checked(&client, TIMEOUT).await.unwrap();
    record.remove_checked(&client, TIMEOUT).await.unwrap();
    snapshot.remove_checked(&client, TIMEOUT).await.unwrap();
}

fn scoped<T>(namespace: &AsciiMetadataValue, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("containerd-namespace", namespace.clone());
    request.set_timeout(TIMEOUT);
    request
}
