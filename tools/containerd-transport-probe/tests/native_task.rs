use std::{env, path::PathBuf, time::Duration};

use containerd_client::{
    Client,
    services::v1::{
        Container, CreateContainerRequest, CreateRequest, CreateTaskRequest,
        DeleteContainerRequest, DeleteRequest, DeleteTaskRequest, StartRequest, WaitRequest,
        container::Runtime,
    },
    tonic::{Request, metadata::AsciiMetadataValue},
    types::Platform,
};
use nanofaas_containerd_transport_probe::{Snapshot, load_image, pull_overlayfs};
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
    assert_eq!(image.process.user.as_deref(), Some("0:0"));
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
            "user": {"uid": 0, "gid": 0},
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
    let own = client
        .containers()
        .create(scoped(
            &namespace,
            CreateContainerRequest {
                container: Some(Container {
                    id: ID.to_owned(),
                    image: IMAGE.to_owned(),
                    snapshotter: "overlayfs".to_owned(),
                    snapshot_key: ID.to_owned(),
                    spec: Some(Any {
                        type_url: "types.containerd.io/opencontainers/runtime-spec/1/Spec"
                            .to_owned(),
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
                }),
            },
        ))
        .await
        .unwrap();
    assert_eq!(own.into_inner().container.unwrap().id, ID);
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

    let mut tasks = client.tasks();
    let created = tasks
        .create(scoped(
            &namespace,
            CreateTaskRequest {
                container_id: ID.to_owned(),
                rootfs: mounts,
                ..CreateTaskRequest::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(created.pid, 0);
    let started = tasks
        .start(scoped(
            &namespace,
            StartRequest {
                container_id: ID.to_owned(),
                ..StartRequest::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(started.pid, created.pid);
    let exited = tasks
        .wait(scoped(
            &namespace,
            WaitRequest {
                container_id: ID.to_owned(),
                ..WaitRequest::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(exited.exit_status, 42);
    tasks
        .delete(scoped(
            &namespace,
            DeleteTaskRequest {
                container_id: ID.to_owned(),
            },
        ))
        .await
        .unwrap();
    client
        .containers()
        .delete(scoped(
            &namespace,
            DeleteContainerRequest { id: ID.to_owned() },
        ))
        .await
        .unwrap();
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
