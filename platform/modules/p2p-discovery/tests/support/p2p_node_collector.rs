use std::time::Duration;

use nanofaas_protocol::ExecutionMode;
use serde_json::json;

use super::*;
use crate::{Config, p2p_node_information, resolve::resolve};

#[cfg(target_os = "linux")]
#[test]
fn constrained_cpu_preserves_zero_and_rejects_an_invalid_interval() {
    let group = (1, 123);
    let sample = |limit, usage, periods| {
        CgroupCpuSample::parse(
            group,
            limit,
            &format!("user_usec 1\nusage_usec {usage}\nnr_periods {periods}\n"),
        )
    };

    let baseline = sample("50000 100000\n", 200_000, 10).unwrap();
    let idle = sample("50000 100000\n", 200_000, 12).unwrap();
    assert_eq!(idle.ratio_since(&baseline), Some(0.0));
    let busy = sample("50000 100000\n", 225_000, 11).unwrap();
    assert_eq!(busy.ratio_since(&baseline), Some(0.5));
    assert_eq!(baseline.ratio_since(&busy), None);
    let backward_period = sample("50000 100000\n", 225_000, 9).unwrap();
    assert_eq!(backward_period.ratio_since(&baseline), None);

    let changed_limit = sample("25000 100000\n", 225_000, 11).unwrap();
    assert_eq!(changed_limit.ratio_since(&baseline), None);
    assert!(sample("max 100000\n", 225_000, 11).is_none());
    assert!(sample("50000 0\n", 225_000, 11).is_none());
    assert!(CgroupCpuSample::parse(group, "50000 100000", "usage_usec 0").is_none());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn collector_preserves_observed_zero_and_reports_unavailable_sources() {
    use crate::{catalog::test_hooks::FaultPoint, catalog_coordinator::MutationError};
    use std::{fs, path::PathBuf};

    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let dir = std::env::temp_dir().join(format!(
        "nanofaas-p2p-collector-{}-{:016x}",
        std::process::id(),
        rand::random::<u64>(),
    ));
    fs::create_dir(&dir).unwrap();
    let dir = Scratch(dir);
    let cgroup = dir.0.join("workload.slice");
    fs::create_dir(&cgroup).unwrap();
    let usage = cgroup.join("memory.current");
    fs::write(&usage, "0\n").unwrap();
    fs::write(cgroup.join("memory.max"), "100\n").unwrap();
    fs::write(cgroup.join("cpu.max"), "50000 100000\n").unwrap();
    let stats = cgroup.join("cpu.stat");
    fs::write(&stats, "usage_usec 200000\nnr_periods 10\n").unwrap();
    let platform_source = || {
        let mount = dir.0.clone();
        move || read_cgroup_resources("0::/workload.slice", &mount)
    };

    let state = AppState::new(Config {
        catalog_path: dir.0.join("catalog.json"),
        ..Config::default()
    })
    .await
    .unwrap();
    let empty = collect_functions(&state, Timestamp::now());
    assert_eq!(empty.status, CategoryStatus::Available);
    assert!(empty.data.unwrap().is_empty());

    let mut collector = ResourceCollector::default();
    let first = collector.collect_with(&state, platform_source()).await;
    assert_eq!(first.data.unwrap().environment_cpu_ratio, None);
    fs::write(&stats, "usage_usec 200000\nnr_periods 12\n").unwrap();
    let resources = collector.collect_with(&state, platform_source()).await;
    assert_eq!(resources.status, CategoryStatus::Partial);
    let wire = serde_json::to_value(resources.data.unwrap()).unwrap();
    assert_eq!(wire["environmentMemoryUsedBytes"], 0);
    assert_eq!(wire["environmentMemoryTotalBytes"], 100);
    assert_eq!(wire["environmentCpuRatio"], 0.0);
    for gauge in ["processCpuRatio", "jvmHeapUsedBytes"] {
        assert_eq!(wire.get(gauge), Some(&serde_json::Value::Null), "{gauge}");
    }
    fs::write(&stats, "usage_usec 210000\nnr_periods 12\n").unwrap();
    let mid_period = collector.collect_with(&state, platform_source()).await;
    assert_eq!(mid_period.data.unwrap().environment_cpu_ratio, None);
    fs::write(&stats, "usage_usec 225000\nnr_periods 13\n").unwrap();
    let complete_period = collector.collect_with(&state, platform_source()).await;
    assert_eq!(
        complete_period.data.unwrap().environment_cpu_ratio,
        Some(0.5)
    );

    fs::rename(&stats, cgroup.join("previous.cpu.stat")).unwrap();
    fs::write(&stats, "usage_usec 250000\nnr_periods 14\n").unwrap();
    let replaced = collector.collect_with(&state, platform_source()).await;
    assert_eq!(replaced.data.unwrap().environment_cpu_ratio, None);

    let mut collector = ResourceCollector::default();
    let reenabled = collector.collect_with(&state, platform_source()).await;
    assert_eq!(reenabled.data.unwrap().environment_cpu_ratio, None);
    let images = collect_images(&state).await;
    assert_eq!(images.status, CategoryStatus::Unavailable);
    assert_eq!(images.reason_code.as_deref(), Some("NO_PROVIDER"));
    assert!(images.data.is_none());

    // Exercise the real unavailable catalog path after a post-rename
    // failure, with the platform memory source still healthy.
    state.arm_catalog_fault(FaultPoint::AfterRename);
    let spec = resolve(
        serde_json::from_value(json!({
            "name": "uncommitted", "image": "unused", "executionMode": "LOCAL",
        }))
        .unwrap(),
        crate::config::FunctionDefaults::default(),
        Duration::from_secs(30 * 60),
    )
    .unwrap();
    assert!(matches!(
        state.register_function(spec).await,
        Err(MutationError::CommitUncertain(_))
    ));
    let unavailable = collect_functions(&state, Timestamp::now());
    assert_eq!(unavailable.status, CategoryStatus::Unavailable);
    assert_eq!(unavailable.reason_code.as_deref(), Some("NO_CATALOG"));
    assert!(unavailable.data.is_none());

    fs::write(&usage, "75\n").unwrap();
    fs::remove_file(&stats).unwrap();
    let partial = collector.collect_with(&state, platform_source()).await;
    assert_eq!(partial.status, CategoryStatus::Partial);
    let data = partial.data.unwrap();
    assert_eq!(data.environment_memory_used_bytes, Some(75));
    assert_eq!(data.environment_memory_total_bytes, Some(100));
    assert!(data.functions.is_empty());

    fs::remove_file(&usage).unwrap();
    let missing = collector.collect_with(&state, platform_source()).await;
    assert_eq!(missing.status, CategoryStatus::Unavailable);
    assert_eq!(missing.reason_code.as_deref(), Some("NO_MEASUREMENTS"));
    assert!(missing.data.is_none());
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}

#[tokio::test]
async fn node_information_samples_only_shared_catalog_and_workload_fields() {
    let config = Config {
        experimental_in_memory: true,
        ..Config::default()
    };
    let state = AppState::new(config).await.unwrap();
    for name in ["zeta", "alpha"] {
        let spec = resolve(
            serde_json::from_value(json!({
                "name": name,
                "image": "local/example:edge",
                "executionMode": "EXTERNAL",
                "endpointUrl": "http://127.0.0.1:1/",
                "concurrency": 3,
                "env": {"FIXTURE_PRIVATE_VALUE": "not-shared-with-peers"}
            }))
            .unwrap(),
            crate::config::FunctionDefaults::default(),
            Duration::from_secs(30 * 60),
        )
        .unwrap();
        state.register_function(spec).await.unwrap();
    }

    let disabled = collect(&state, "rust-peer", Sharing::default()).await;
    assert_eq!(
        disabled.functions.status,
        p2p_node_information::CategoryStatus::Disabled
    );
    assert!(disabled.functions.data.is_none());
    assert_eq!(
        disabled.images.status,
        p2p_node_information::CategoryStatus::Disabled
    );
    assert_eq!(
        disabled.resources.status,
        p2p_node_information::CategoryStatus::Disabled
    );

    let capacity = state.invocation().capacity();
    let generation = capacity.active_generation("alpha").unwrap();
    let leases = [
        capacity.try_acquire(&generation, || {}).unwrap(),
        capacity.try_acquire(&generation, || {}).unwrap(),
    ];
    #[cfg(queue_runtime)]
    {
        use crate::queue::QueuedTicket;
        use std::{sync::Arc, time::Instant};

        let (grant, _receiver) = tokio::sync::mpsc::channel(2);
        for id in ["queued-one", "queued-two"] {
            let owner = Arc::new(
                state
                    .invocation()
                    .admit_execution("alpha", generation.id, 0)
                    .unwrap(),
            );
            let ticket =
                QueuedTicket::new(owner.retain_queued_input().unwrap(), owner, grant.clone());
            assert!(
                state
                    .queue()
                    .enqueue(
                        id,
                        1,
                        generation.clone(),
                        Instant::now() + Duration::from_secs(60),
                        ticket,
                        10,
                    )
                    .is_ok()
            );
        }
    }

    let enabled = collect(
        &state,
        "rust-peer",
        Sharing {
            functions: true,
            images: true,
            resources: true,
        },
    )
    .await;
    let encoded = p2p_node_information::encode(&enabled).unwrap();
    let body = std::str::from_utf8(&encoded).unwrap();
    assert!(!body.contains("not-shared-with-peers"));
    assert!(!body.contains("127.0.0.1"));
    let decoded = p2p_node_information::decode(&encoded, "rust-peer").unwrap();
    let observed = decoded.functions.data.unwrap();
    assert_eq!(observed[0].name, "alpha");
    assert_eq!(observed[1].name, "zeta");
    assert_eq!(observed[0].execution_mode, ExecutionMode::External);
    assert_eq!(observed[0].image.as_deref(), Some("local/example:edge"));
    assert_eq!(decoded.images.reason_code.as_deref(), Some("NO_PROVIDER"));
    let workload = decoded.resources.data.unwrap();
    assert!(workload.jvm_heap_used_bytes.is_none());
    assert!(workload.jvm_heap_max_bytes.is_none());
    assert_eq!(workload.functions[0].name, "alpha");
    assert_eq!(workload.functions[0].effective_concurrency, 3);
    assert_eq!(workload.functions[0].in_flight, 2);
    let queued = if cfg!(queue_runtime) { 2 } else { 0 };
    assert_eq!(workload.functions[0].queue_depth, queued);
    assert_eq!(workload.functions[0].dispatchable_backlog, queued);

    assert!(state.remove_function("alpha").await.unwrap().is_some());
    // The retiring executions still own leases, but the deregistered
    // function must disappear from both exported categories immediately.
    let catalog = collect_functions(&state, Timestamp::now()).data.unwrap();
    let load = ResourceCollector::default()
        .collect(&state)
        .await
        .data
        .unwrap();
    assert_eq!(
        catalog
            .iter()
            .map(|view| view.name.as_str())
            .collect::<Vec<_>>(),
        ["zeta"]
    );
    assert_eq!(
        load.functions
            .iter()
            .map(|view| view.name.as_str())
            .collect::<Vec<_>>(),
        ["zeta"]
    );
    drop(leases);
    state.begin_shutdown();
    state.join_shutdown().await.unwrap();
}
