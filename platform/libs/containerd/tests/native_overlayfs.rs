use std::{env, path::PathBuf, time::Duration};

use containerd_client::{
    Client,
    services::v1::{CreateRequest, DeleteRequest, ListResourcesRequest},
    tonic::Request,
    types::Platform,
};
use nanofaas_containerd::{Owner, Snapshot, load_image, pull_overlayfs};

const TIMEOUT: Duration = Duration::from_secs(8);
const IMAGE: &str = "registry.invalid/nanofaas/probe:fixture";
const SINGLE_IMAGE: &str = "registry.invalid/nanofaas/probe:single";

fn owner(byte: u8) -> Owner<'static> {
    Owner {
        label_prefix: "org.example",
        token: [byte; 16],
    }
}

// Run through tests/native-overlayfs.sh, which owns the daemon and registry.
#[tokio::test]
#[ignore = "requires a disposable containerd daemon and OCI registry"]
async fn pulls_and_prepares_an_owned_overlayfs_snapshot() {
    let dir = env::var_os("NANOFAAS_NATIVE_CONTAINERD_DIR")
        .map(PathBuf::from)
        .expect("missing disposable containerd fixture directory");
    let client = Client::from_path(dir.join("containerd.sock"))
        .await
        .unwrap();
    let namespace = "nanofaas-test".parse().unwrap();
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

    let digest = std::fs::read_to_string(dir.join("config-digest")).unwrap();
    let diff_id = std::fs::read_to_string(dir.join("diff-id")).unwrap();
    let image = load_image(
        &client,
        "nanofaas-test",
        IMAGE,
        &platform,
        1024 * 1024,
        TIMEOUT,
    )
    .await
    .unwrap();
    assert_eq!(image.config_digest, digest);
    assert_ne!(
        image.config_digest,
        std::fs::read_to_string(dir.join("foreign-config-digest")).unwrap()
    );
    assert_eq!(image.snapshot_parent, diff_id);
    assert_eq!(image.process.entrypoint, ["/fixture"]);
    assert_eq!(image.process.command, [arch]);
    assert_eq!(image.process.environment, ["MODE=fixture"]);
    assert_eq!(image.process.working_dir.as_deref(), Some("/app"));
    assert_eq!(image.process.user.as_deref(), Some("1000:1000"));
    let parent = image.snapshot_parent;

    pull_overlayfs(
        &client,
        &namespace,
        SINGLE_IMAGE,
        Some(&dir.join("registry-hosts")),
        platform.clone(),
        TIMEOUT,
    )
    .await
    .unwrap();
    let direct = load_image(
        &client,
        "nanofaas-test",
        SINGLE_IMAGE,
        &platform,
        1024 * 1024,
        TIMEOUT,
    )
    .await
    .unwrap();
    assert_eq!(direct.config_digest, digest);
    assert_eq!(direct.snapshot_parent, parent);

    let lease_id = "nanofaas-fixture-lease";
    let mut lease = Request::new(CreateRequest {
        id: lease_id.to_owned(),
        ..CreateRequest::default()
    });
    lease
        .metadata_mut()
        .insert("containerd-namespace", namespace.clone());
    lease.set_timeout(TIMEOUT);
    client.leases().create(lease).await.unwrap();
    let snapshot = Snapshot::new("nanofaas-test", "example-r1", &parent, owner(1)).unwrap();
    let mounts = snapshot.prepare(&client, lease_id, TIMEOUT).await.unwrap();
    assert_eq!(mounts.len(), 1);
    assert_eq!(mounts[0].r#type, "overlay");
    let mut list = Request::new(ListResourcesRequest {
        id: lease_id.to_owned(),
    });
    list.metadata_mut()
        .insert("containerd-namespace", namespace.clone());
    list.set_timeout(TIMEOUT);
    let resources = client
        .leases()
        .list_resources(list)
        .await
        .unwrap()
        .into_inner();
    assert!(resources.resources.iter().any(|resource| {
        resource.id == "example-r1" && resource.r#type == "snapshots/overlayfs"
    }));
    let foreign = Snapshot::new("nanofaas-test", "example-r1", &parent, owner(2)).unwrap();
    assert!(matches!(
        foreign.remove_checked(&client, TIMEOUT).await,
        Err(nanofaas_containerd::SnapshotError::OwnershipMismatch)
    ));
    snapshot.remove_checked(&client, TIMEOUT).await.unwrap();
    snapshot.remove_checked(&client, TIMEOUT).await.unwrap();
    let mut release = Request::new(DeleteRequest {
        id: lease_id.to_owned(),
        sync: true,
    });
    release
        .metadata_mut()
        .insert("containerd-namespace", namespace);
    release.set_timeout(TIMEOUT);
    client.leases().delete(release).await.unwrap();
}
