use std::{path::PathBuf, time::Duration};

use nanofaas_containerd::{
    ContainerRecord, ImageProcess, MetadataError, MountedUserError, OciProcessOverrides,
    RuntimeOptions, Task, TaskStatus,
};

use crate::containerd_replica::{
    AttemptError, CleanupFailure, CleanupRequest, LaunchFailure, LaunchRequest, MayExist,
    begin_attempt, cleanup_attempt, launch, observe_running_attempt, owner, quiesce_owned_task,
    release_runtime_artifacts, scratch_path,
};

#[tokio::test]
#[ignore = "requires an isolated native containerd and registry fixture"]
async fn product_launch_on_native_daemon() {
    use crate::containerd_cni_attachment::{CniAttachmentError, CniAttachmentStore};
    use crate::containerd_cni_lifecycle::{NetworkError, NetworkRequest, attach, release};
    use crate::containerd_lifecycle::{ContainerdConfig, LifecycleError, cleanup, prepare};
    use crate::containerd_recovery::{
        AttemptIntent, AttemptPhase, RecordError, RecoveryLocation, read_single, store_single,
    };
    use nanofaas_containerd::{
        Platform, connect_version, first_task_address, load_image, pull_overlayfs,
    };
    use std::env;

    let dir = PathBuf::from(env::var_os("NANOFAAS_NATIVE_CONTAINERD_DIR").unwrap());
    let timeout = Duration::from_secs(8);
    let namespace = "nanofaas-test";
    let metadata_namespace = namespace.parse().unwrap();
    let (client, _) = connect_version(&dir.join("containerd.sock"), &metadata_namespace, timeout)
        .await
        .unwrap();
    let image_id = "registry.invalid/nanofaas/probe:task";
    let (architecture, variant) = match env::consts::ARCH {
        "x86_64" => ("amd64", ""),
        "aarch64" => ("arm64", "v8"),
        _ => panic!("provide a registry fixture for this test architecture"),
    };
    let platform = Platform {
        os: "linux".into(),
        architecture: architecture.into(),
        variant: variant.into(),
        ..Platform::default()
    };
    pull_overlayfs(
        &client,
        &metadata_namespace,
        image_id,
        Some(&dir.join("registry-hosts")),
        platform.clone(),
        timeout,
    )
    .await
    .unwrap();
    let image = load_image(&client, namespace, image_id, &platform, 1_048_576, timeout)
        .await
        .unwrap();
    let id = "product-launch-r1";
    let lease_id = "product-launch-lease";
    let plugin_directory = PathBuf::from(
        env::var_os("NANOFAAS_NATIVE_CNI")
            .expect("the control-plane fixture must supply the CNI plugin directory"),
    );
    let state_directory = PathBuf::from(
        env::var_os("NANOFAAS_NATIVE_CNI_STATE")
            .expect("the control-plane fixture must supply a private CNI state directory"),
    );
    let config_directory = PathBuf::from(
        env::var_os("NANOFAAS_NATIVE_CNI_CONFIG")
            .expect("the control-plane fixture must supply the synthetic CNI configuration"),
    );
    let cgroup = env::var("NANOFAAS_NATIVE_CGROUP").ok();

    // The fixture supplies the identity that the coordinator will persist.
    let receipt_directory = dir.join("cni-receipts");
    let request = NetworkRequest {
        namespace,
        container_id: id,
        token: [1; 16],
        state_directory: &state_directory,
        receipt_directory: &receipt_directory,
        plugin_directory: &plugin_directory,
        config_directory: &config_directory,
        network_name: "nanofaas-test",
        interface: "eth0",
        timeout,
        max_conflist_bytes: 4096,
        max_receipt_bytes: 4096,
    };
    let store = CniAttachmentStore::new(&receipt_directory, 4096);
    let runtime = env::var("NANOFAAS_NATIVE_CRUN").unwrap();
    let invalid_image = ImageProcess {
        user: Some("missing-image-account".into()),
        ..ImageProcess::default()
    };
    let runtime_options = RuntimeOptions {
        no_new_keyring: true,
        binary_name: runtime.clone(),
        root: dir.join("crun").to_str().unwrap().into(),
        ..RuntimeOptions::default()
    };
    let launch_request = |owner, image_process| LaunchRequest {
        namespace,
        container_id: id,
        owner,
        snapshot_id: id,
        lease_id,
        image_reference: image_id,
        image_process,
        snapshot_parent: &image.snapshot_parent,
        max_account_bytes: 65_536,
        overrides: OciProcessOverrides {
            cgroups_path: cgroup.as_deref(),
            ..OciProcessOverrides::default()
        },
        resources: None,
        runtime: &runtime_options,
        timeout,
    };
    let cleanup_request = |owner| CleanupRequest {
        namespace,
        container_id: id,
        snapshot_id: id,
        owner,
        timeout,
        stop_timeout: timeout,
    };

    let started = begin_attempt(&client, &request, launch_request([1; 16], &image.process))
        .await
        .expect("the control plane begins one replica attempt");
    assert_eq!(started.address.to_string(), "10.90.10.2");
    assert_ne!(started.pid, 0);
    assert!(request.namespace_path().is_file());

    // A release with an unrelated daemon namespace or container prefix must be
    // rejected before any mutation, leaving this attempt's namespace intact.
    for (foreign_namespace, foreign_container) in
        [("another-daemon", id), (namespace, "unrelated-prefix-r1")]
    {
        let foreign = NetworkRequest {
            namespace: foreign_namespace,
            container_id: foreign_container,
            ..request
        };
        assert!(matches!(
            release(&foreign).await,
            Err(NetworkError::Receipt(CniAttachmentError::IdentityMismatch))
        ));
        assert!(request.namespace_path().is_file());
    }

    let peer = NetworkRequest {
        namespace: "unrelated-daemon",
        container_id: "unrelated-prefix-r1",
        token: [9; 16],
        ..request
    };
    let peer_attachment = attach(&peer).await.unwrap();
    let ipam_directory = dir.join("ipam/nanofaas-test");
    let own_allocation = ipam_directory.join(started.address.to_string());
    let peer_allocation = ipam_directory.join(peer_attachment.address.to_string());
    assert!(own_allocation.exists() && peer_allocation.exists());

    // A launch with a foreign owner cannot create its own lease.
    let foreign = launch(
        &client,
        launch_request([2; 16], &image.process),
        &scratch_path(&request),
    )
    .await
    .unwrap_err();
    assert!(matches!(foreign.detail, LaunchFailure::Lease(_)));
    assert_eq!(
        foreign.may_exist,
        MayExist {
            lease: true,
            ..MayExist::default()
        }
    );
    let record = ContainerRecord::new(&metadata_namespace, id, id, owner([1; 16])).unwrap();
    assert!(
        record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_some()
    );
    let task = Task::new(&metadata_namespace, id).unwrap();
    // Exit 42 proves the image process also reached the fixture registry
    // through the CNI gateway at 10.90.10.1:5284.
    assert_eq!(task.wait(&client, timeout).await.unwrap(), 42);
    assert_eq!(
        task.observe(&client, timeout)
            .await
            .unwrap()
            .map(|observed| observed.status),
        Some(TaskStatus::Stopped)
    );

    // A foreign token must be refused before any task mutation. The owned task
    // is still present and stopped after the refusal.
    let foreign_quiesce = quiesce_owned_task(&client, cleanup_request([2; 16]))
        .await
        .unwrap_err();
    assert!(matches!(
        foreign_quiesce,
        CleanupFailure::Metadata(MetadataError::OwnershipMismatch)
    ));
    // The cleanup boundary also rejects mismatched persisted identities before
    // any side effect.
    let foreign_cleanup = cleanup_attempt(
        &client,
        &request,
        cleanup_request([2; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .unwrap_err();
    assert!(matches!(foreign_cleanup, AttemptError::IdentityMismatch));
    assert!(
        record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_some()
    );
    assert!(request.namespace_path().is_file());
    assert!(
        store
            .read_owned(&request.attempt_key(), namespace, id)
            .is_ok()
    );
    assert_eq!(
        task.observe(&client, timeout)
            .await
            .unwrap()
            .map(|observed| observed.status),
        Some(TaskStatus::Stopped)
    );
    // A foreign owner cannot remove the runtime artifacts either.
    assert!(matches!(
        release_runtime_artifacts(
            &client,
            cleanup_request([2; 16]),
            &image.snapshot_parent,
            lease_id,
        )
        .await,
        Err(CleanupFailure::Metadata(MetadataError::OwnershipMismatch))
    ));

    // Remove the operator's conflist before cleanup. The durable receipt is
    // the only source for the reverse-order DEL, so the saved original
    // configuration must still release the host-local lease.
    let config_path = config_directory.join("10-nanofaas.conflist");
    let conflist_bytes = std::fs::read(&config_path).unwrap();
    std::fs::remove_file(&config_path).unwrap();
    cleanup_attempt(
        &client,
        &request,
        cleanup_request([1; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .expect("cleanup quiesces the stopped task, releases the receipt and artifacts");
    assert!(
        !own_allocation.exists(),
        "host-local lease was not released"
    );
    assert!(!request.namespace_path().exists());
    assert!(matches!(
        store.read_owned(&request.attempt_key(), namespace, id),
        Err(CniAttachmentError::Missing)
    ));
    assert!(
        record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert!(task.observe(&client, timeout).await.unwrap().is_none());
    assert!(peer_allocation.exists() && peer_attachment.namespace_path.is_file());

    // Repeating cleanup against the same persisted attempt is idempotent.
    cleanup_attempt(
        &client,
        &request,
        cleanup_request([1; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .expect("repeated cleanup also succeeds after the artifacts are gone");
    release(&peer).await.unwrap();
    assert!(!peer_allocation.exists());

    if cgroup.is_some() {
        std::fs::write(&config_path, &conflist_bytes).unwrap();
        let live_request = NetworkRequest {
            token: [4; 16],
            ..request
        };
        let sleep = ["/bin/busybox".into(), "sleep".into(), "60".into()];
        let mut running = launch_request(live_request.token, &image.process);
        running.overrides.command = Some(&sleep);
        let live_started = begin_attempt(&client, &live_request, running)
            .await
            .unwrap();
        let observed = task.observe(&client, timeout).await.unwrap().unwrap();
        assert_eq!(
            (observed.pid, observed.status),
            (live_started.pid, TaskStatus::Running)
        );
        std::fs::remove_file(&config_path).unwrap();
        let expected = cleanup_request(live_request.token);
        assert_eq!(
            observe_running_attempt(&client, &live_request, expected)
                .await
                .unwrap(),
            Some(live_started)
        );
        let foreign = NetworkRequest {
            token: [5; 16],
            ..live_request
        };
        assert!(matches!(
            observe_running_attempt(&client, &foreign, cleanup_request(foreign.token)).await,
            Err(AttemptError::ObserveTask(CleanupFailure::Metadata(
                MetadataError::OwnershipMismatch
            )))
        ));
        let other_directory = dir.join("other-live-network-state");
        let displaced = NetworkRequest {
            state_directory: &other_directory,
            ..live_request
        };
        assert!(matches!(
            observe_running_attempt(&client, &displaced, expected).await,
            Err(AttemptError::ObserveNetwork(
                NetworkError::NamespaceNotMounted
            ))
        ));
        cleanup_attempt(
            &client,
            &live_request,
            cleanup_request(live_request.token),
            &image.snapshot_parent,
            lease_id,
        )
        .await
        .unwrap();
        assert!(task.observe(&client, timeout).await.unwrap().is_none());
        assert!(
            observe_running_attempt(&client, &live_request, expected)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!live_request.namespace_path().exists());
        assert!(matches!(
            store.read_owned(&live_request.attempt_key(), namespace, id),
            Err(CniAttachmentError::Missing)
        ));
        assert!(
            ContainerRecord::new(&metadata_namespace, id, id, owner(live_request.token))
                .unwrap()
                .observe_owned(&client, timeout)
                .await
                .unwrap()
                .is_none()
        );
    }

    // A failed user resolution after the network attachment leaves the lease
    // and snapshot behind. Cleanup releases the network first and then the
    // owned artifacts, and can be retried against the same persisted attempt.
    std::fs::write(&config_path, &conflist_bytes).unwrap();
    let invalid_request = NetworkRequest {
        token: [3; 16],
        ..request
    };
    let invalid = begin_attempt(
        &client,
        &invalid_request,
        launch_request([3; 16], &invalid_image),
    )
    .await
    .unwrap_err();
    match invalid {
        AttemptError::Launch(error) => {
            assert!(matches!(
                error.detail,
                LaunchFailure::User(MountedUserError::Resolve {
                    unmount: Ok(()),
                    ..
                })
            ));
            assert_eq!(
                error.may_exist,
                MayExist {
                    lease: true,
                    snapshot: true,
                    ..MayExist::default()
                }
            );
        }
        other => panic!("unexpected begin failure: {other:?}"),
    }
    let invalid_record = ContainerRecord::new(&metadata_namespace, id, id, owner([3; 16])).unwrap();
    assert!(
        invalid_record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert!(task.observe(&client, timeout).await.unwrap().is_none());
    assert!(invalid_request.namespace_path().is_file());
    let receipt = store
        .read_owned(&invalid_request.attempt_key(), namespace, id)
        .unwrap();
    let invalid_address = first_task_address(
        receipt
            .add_result
            .as_ref()
            .expect("ADD result is persisted before user resolution"),
        &invalid_request.namespace_path(),
        request.interface,
    )
    .unwrap()
    .unwrap();
    let invalid_allocation = ipam_directory.join(invalid_address.to_string());
    assert!(invalid_allocation.exists());

    // Simulate retry with a scratch mount left behind after account lookup.
    let scratch = scratch_path(&invalid_request);
    let held = dir.join("held-scratch-fixture");
    std::fs::create_dir(&held).unwrap();
    assert!(
        std::process::Command::new("mount")
            .arg("--bind")
            .arg(&held)
            .arg(&scratch)
            .status()
            .unwrap()
            .success()
    );

    std::fs::remove_file(&config_path).unwrap();
    cleanup_attempt(
        &client,
        &invalid_request,
        cleanup_request([3; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .expect("cleanup releases the network and artifacts left by the failed user resolution");
    assert!(!invalid_allocation.exists());
    assert!(!scratch.exists());
    std::fs::remove_dir(held).unwrap();
    assert!(!invalid_request.namespace_path().exists());
    assert!(matches!(
        store.read_owned(&invalid_request.attempt_key(), namespace, id),
        Err(CniAttachmentError::Missing)
    ));
    assert!(
        invalid_record
            .observe_owned(&client, timeout)
            .await
            .unwrap()
            .is_none()
    );
    cleanup_attempt(
        &client,
        &invalid_request,
        cleanup_request([3; 16]),
        &image.snapshot_parent,
        lease_id,
    )
    .await
    .expect("cleanup is retryable after a failed user resolution");

    // Exercise the same native daemon through the coordinator-facing facade.
    let path_text = |path: &std::path::Path| path.to_str().unwrap().to_owned();
    let config = std::sync::Arc::new(ContainerdConfig {
        location: RecoveryLocation {
            socket_path: path_text(&dir.join("containerd.sock")),
            namespace: namespace.to_owned(),
            state_directory: path_text(&state_directory),
            receipt_directory: path_text(&receipt_directory),
        },
        plugin_directory,
        config_directory,
        network_name: "nanofaas-test".to_owned(),
        cpuset: None,
        timeout,
        availability_timeout: None,
        stop_timeout: Duration::from_secs(10),
        cni_plugin_timeout: Duration::from_secs(30),
        readiness_timeout: Duration::from_secs(20),
        readiness_poll_interval: Duration::from_millis(250),
        max_conflist_bytes: 4096,
        max_receipt_bytes: 4096,
        max_account_bytes: 65_536,
        max_blob_bytes: 1_048_576,
        registry_hosts: Some(dir.join("registry-hosts")),
        platform,
        runtime: RuntimeOptions {
            no_new_keyring: true,
            binary_name: runtime,
            root: path_text(&dir.join("crun")),
            ..RuntimeOptions::default()
        },
        cgroups_path: cgroup.clone(),
    });
    std::fs::write(&config_path, &conflist_bytes).unwrap();
    crate::containerd_catalog_intent_tests::verify_pending_catalog(&dir, &config, image_id).await;
    if cgroup.is_some() {
        // Drive each async fixture in its own task. Debug futures otherwise
        // accumulate on the native harness stack as the lifecycle suite grows.
        macro_rules! run_case {
            ($case:path, $image:expr) => {{
                let case_dir = dir.clone();
                let case_config = config.clone();
                tokio::spawn(async move { $case(&case_dir, case_config, $image).await })
                    .await
                    .unwrap();
            }};
        }
        run_case!(
            crate::containerd_catalog_intent_tests::verify_registration,
            image_id
        );
        run_case!(
            crate::containerd_one_shot_tests::verify_missing_one_shot_proof,
            image_id
        );
        if std::env::var_os("NANOFAAS_NATIVE_ONE_SHOT_ROOTFS").is_some_and(|path| !path.is_empty())
        {
            let sdk = "registry.invalid/nanofaas/probe:sdk";
            run_case!(
                crate::containerd_catalog_intent_tests::verify_http_dispatch,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_multi_replica_startup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_sparse_multi_startup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_multi_replica_delete,
                sdk
            );
            run_case!(
                crate::containerd_multi_registration_tests::verify_multi_registration,
                sdk
            );
            run_case!(
                crate::containerd_one_shot_tests::verify_one_shot_admission,
                sdk
            );
            run_case!(
                crate::containerd_one_shot_tests::verify_one_shot_repair,
                sdk
            );
            run_case!(crate::containerd_scaling_tests::verify_scaling, sdk);
            run_case!(crate::containerd_scaling_tests::verify_limits, sdk);
            run_case!(
                crate::containerd_catalog_intent_tests::verify_failed_start_cleanup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_published_startup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_replacement_startup,
                sdk
            );
            run_case!(
                crate::containerd_catalog_intent_tests::verify_pending_startup,
                sdk
            );
            run_case!(
                crate::containerd_startup_save_fault_tests::verify_startup_save_faults,
                sdk
            );
        }
    }
    // Run the adapter cleanup fixture outside the larger integration future.
    tokio::spawn(async move {
        let mut config = std::sync::Arc::into_inner(config).unwrap();
        let receipt_count = std::fs::read_dir(&receipt_directory).unwrap().count();
        let prepared = prepare(&config, image_id).await.unwrap();
        let mut objects = std::collections::BTreeMap::new();
        store_single(
            &mut objects,
            AttemptIntent::Cleanup,
            prepared.record(),
            4096,
        )
        .unwrap();
        let persisted = read_single(&objects, 4096).unwrap().unwrap();
        let identity = &persisted.identity;
        let metadata = ContainerRecord::new(
            &metadata_namespace,
            &identity.container_id,
            &identity.snapshot_key,
            owner(identity.token),
        )
        .unwrap();
        let task = Task::new(&metadata_namespace, &identity.container_id).unwrap();
        assert!(
            metadata
                .observe_owned(&client, timeout)
                .await
                .unwrap()
                .is_none()
        );
        assert!(task.observe(&client, timeout).await.unwrap().is_none());
        assert_eq!(
            std::fs::read_dir(&receipt_directory).unwrap().count(),
            receipt_count
        );

        let started = prepared
            .launch(&config, OciProcessOverrides::default(), None)
            .await
            .unwrap();
        assert_eq!(task.wait(&client, timeout).await.unwrap(), 42);
        let allocation = ipam_directory.join(started.address.to_string());
        assert!(allocation.exists());

        assert_eq!(persisted.phase, AttemptPhase::Pending);
        let actual_receipt_directory = std::mem::replace(
            &mut config.location.receipt_directory,
            path_text(&dir.join("unrelated-receipts")),
        );
        assert!(matches!(
            cleanup(&config, &persisted).await,
            Err(LifecycleError::Record(RecordError::LocationMismatch))
        ));
        assert!(allocation.exists());
        config.location.receipt_directory = actual_receipt_directory;
        config.platform = Platform::default();
        std::fs::remove_file(config_path).unwrap();
        cleanup(&config, &persisted).await.unwrap();
        cleanup(&config, &persisted).await.unwrap();
        assert!(!allocation.exists());
        assert!(task.observe(&client, timeout).await.unwrap().is_none());
        assert!(
            metadata
                .observe_owned(&client, timeout)
                .await
                .unwrap()
                .is_none()
        );
    })
    .await
    .unwrap();
}
