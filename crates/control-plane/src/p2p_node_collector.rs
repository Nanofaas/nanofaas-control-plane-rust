//! Collect the product's local observations without owning the catalog or provider.

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    all(unix, feature = "container-deployment-provider")
))]
use std::time::Duration;

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    all(unix, feature = "container-deployment-provider")
))]
use crate::{
    deployment_result::{ImageInventoryError, ImageInventoryKind},
    p2p_node_information::{Entry, ImageStatus},
};
#[cfg(test)]
use crate::{p2p_node_information::NodeInformation, p2p_settings::Sharing};

use jiff::Timestamp;

use crate::{
    AppState,
    core_api::{FunctionCatalogView, WorkloadMetricsSource},
    p2p_node_information::{
        Category, CategoryStatus, FunctionInfo, FunctionLoad, ImageInventory, MAX_ENTRIES,
        ResourceInfo,
    },
};

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    all(unix, feature = "container-deployment-provider")
))]
const IMAGE_DEADLINE: Duration = Duration::from_secs(2);

#[cfg(test)]
pub(crate) async fn collect(state: &AppState, id: &str, sharing: Sharing) -> NodeInformation {
    let functions = if sharing.functions {
        collect_functions(state, Timestamp::now())
    } else {
        Category::disabled()
    };
    let images = if sharing.images {
        collect_images(state).await
    } else {
        Category::disabled()
    };
    let resources = if sharing.resources {
        ResourceCollector::default().collect(state).await
    } else {
        Category::disabled()
    };
    NodeInformation {
        schema_version: 1,
        node_id: id.into(),
        sampled_at: Timestamp::now(),
        functions,
        images,
        resources,
    }
}

pub(crate) fn collect_functions(
    catalog: &impl FunctionCatalogView,
    now: Timestamp,
) -> Category<Vec<FunctionInfo>> {
    if catalog.catalog_failed() {
        return Category::unavailable("NO_CATALOG");
    }
    let Some(mut functions) =
        catalog.node_catalog_projection(MAX_ENTRIES, |response| FunctionInfo {
            name: response.name.clone(),
            execution_mode: response.effective_execution_mode,
            image: Some(response.image.clone()),
            backend: response.deployment_backend.clone(),
        })
    else {
        return Category::unavailable("LIMIT_EXCEEDED");
    };
    functions.sort_unstable_by(|a, b| a.name.encode_utf16().cmp(b.name.encode_utf16()));
    Category {
        status: CategoryStatus::Available,
        collected_at: Some(now),
        source: Some("function-catalog".into()),
        scope: Some("local-node".into()),
        reason_code: None,
        data: Some(functions),
        age_millis: 0,
    }
}

#[cfg(not(any(
    test,
    feature = "k8s-deployment-provider",
    all(unix, feature = "container-deployment-provider")
)))]
pub(crate) async fn collect_images(_: &AppState) -> Category<ImageInventory> {
    Category::unavailable("NO_PROVIDER")
}

#[cfg(any(
    test,
    feature = "k8s-deployment-provider",
    all(unix, feature = "container-deployment-provider")
))]
pub(crate) async fn collect_images(state: &AppState) -> Category<ImageInventory> {
    let Some((backend, observation)) = state
        .node_image_inventory(IMAGE_DEADLINE, MAX_ENTRIES)
        .await
    else {
        return Category::unavailable("NO_PROVIDER");
    };
    match observation {
        Ok(inventory) => {
            let Ok(collected_at) = Timestamp::try_from(inventory.collected_at) else {
                return Category::unavailable("BACKEND_ERROR");
            };
            let (scope, status, image_status, reason_code) = match inventory.kind {
                #[cfg(any(test, feature = "k8s-deployment-provider"))]
                ImageInventoryKind::KubernetesNodeStatus => (
                    "kubernetes-node-status",
                    CategoryStatus::Partial,
                    ImageStatus::Partial,
                    Some("SOURCE_AGE_UNKNOWN".to_owned()),
                ),
                #[cfg(all(unix, any(test, feature = "container-deployment-provider")))]
                ImageInventoryKind::LocalEngine => (
                    "local-engine",
                    CategoryStatus::Available,
                    ImageStatus::Available,
                    None,
                ),
            };
            let data = ImageInventory {
                backend: backend.into(),
                scope: scope.into(),
                collected_at,
                status: image_status,
                reason_code: reason_code.clone(),
                entries: inventory
                    .entries
                    .into_iter()
                    .map(|entry| Entry {
                        node_id: entry.node_id,
                        references: entry.references,
                        digest: entry.digest,
                        image_id: entry.image_id,
                    })
                    .collect(),
            };
            Category {
                status,
                collected_at: Some(collected_at),
                source: Some(data.backend.clone()),
                scope: Some(data.scope.clone()),
                reason_code: data.reason_code.clone(),
                data: Some(data),
                age_millis: 0,
            }
        }
        Err(ImageInventoryError::Timeout) => Category::unavailable("TIMEOUT"),
        Err(ImageInventoryError::LimitExceeded) => Category::unavailable("LIMIT_EXCEEDED"),
        Err(ImageInventoryError::Backend) => Category::unavailable("BACKEND_ERROR"),
    }
}

/// The resource refresh loop owns the previous sample. Never compare across
/// participation or sharing epochs, or across a missing platform read.
#[derive(Default)]
pub(crate) struct ResourceCollector {
    #[cfg(target_os = "linux")]
    previous_cpu: Option<CgroupCpuSample>,
}

impl ResourceCollector {
    pub(crate) async fn collect(&mut self, state: &AppState) -> Category<ResourceInfo> {
        self.collect_with(state, platform_resources).await
    }

    async fn collect_with(
        &mut self,
        state: &AppState,
        read: impl FnOnce() -> PlatformResources + Send + 'static,
    ) -> Category<ResourceInfo> {
        let platform = tokio::task::spawn_blocking(read).await.unwrap_or_default();
        #[cfg(target_os = "linux")]
        let cpu = {
            let samples = self.previous_cpu.as_ref().zip(platform.cpu.as_ref());
            let ratio = samples.and_then(|(before, now)| now.ratio_since(before));
            // Keep the baseline while usage accumulates in a period that the
            // kernel has not yet counted in the denominator.
            let awaiting_period = samples.is_some_and(|(before, now)| {
                now.same_source(before) && now.periods == before.periods && now.usage > before.usage
            });
            if !awaiting_period {
                self.previous_cpu = platform.cpu;
            }
            ratio
        };
        #[cfg(not(target_os = "linux"))]
        let cpu = None;
        collect_resources(state, platform.memory, cpu)
    }
}

fn collect_resources(
    state: &AppState,
    memory: Option<(i64, i64)>,
    cpu: Option<f64>,
) -> Category<ResourceInfo> {
    let load_available = !state.catalog_failed();
    let mut names = if load_available {
        let Some(names) =
            state.node_catalog_projection(MAX_ENTRIES, |response| response.name.clone())
        else {
            return Category::unavailable("LIMIT_EXCEEDED");
        };
        names
    } else {
        Vec::new()
    };
    names.sort_unstable_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
    let capacity = if load_available {
        state.workload_metrics().queue_metric_snapshot()
    } else {
        Default::default()
    };
    #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
    let reserved = if load_available {
        state.queue().reserved_counts()
    } else {
        Default::default()
    };
    let functions = names
        .into_iter()
        .map(|name| {
            let local = capacity.get(&name);
            #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
            let depth = reserved.get(&name).copied().unwrap_or(0);
            #[cfg(not(any(feature = "async-queue", feature = "sync-queue")))]
            let depth = 0;
            let queue_depth = counter_to_i32(depth);
            FunctionLoad {
                name,
                queue_depth,
                in_flight: counter_to_i32(local.map_or(0, |row| row.in_flight)),
                effective_concurrency: local.map_or(0, |row| row.effective.max(0)),
                dispatchable_backlog: if local.is_some_and(|row| row.can_dispatch) {
                    queue_depth
                } else {
                    0
                },
            }
        })
        .collect();
    if !load_available && memory.is_none() && cpu.is_none() {
        return Category::unavailable("NO_MEASUREMENTS");
    }
    Category {
        status: CategoryStatus::Partial,
        collected_at: Some(Timestamp::now()),
        source: Some("nanofaas-runtime-and-platform".into()),
        scope: Some("control-plane-visible-environment;nanofaas-workload".into()),
        reason_code: Some("MISSING_MEASUREMENTS".into()),
        data: Some(ResourceInfo {
            environment_cpu_ratio: cpu,
            environment_memory_used_bytes: memory.map(|(used, _)| used),
            environment_memory_total_bytes: memory.map(|(_, total)| total),
            process_cpu_ratio: None,
            jvm_heap_used_bytes: None,
            jvm_heap_max_bytes: None,
            functions,
        }),
        age_millis: 0,
    }
}

fn counter_to_i32(value: usize) -> i32 {
    i32::try_from(value).unwrap_or(i32::MAX)
}

#[derive(Default)]
struct PlatformResources {
    memory: Option<(i64, i64)>,
    #[cfg(target_os = "linux")]
    cpu: Option<CgroupCpuSample>,
}

fn platform_resources() -> PlatformResources {
    #[cfg(target_os = "linux")]
    if let Ok(cgroups) = std::fs::read_to_string("/proc/self/cgroup") {
        return read_cgroup_resources(&cgroups, std::path::Path::new("/sys/fs/cgroup"));
    }
    PlatformResources::default()
}

#[cfg(target_os = "linux")]
fn read_cgroup_resources(cgroups: &str, mount: &std::path::Path) -> PlatformResources {
    use std::path::{Component, Path};
    let Some(relative) = cgroups.lines().find_map(|line| line.strip_prefix("0::/")) else {
        return PlatformResources::default();
    };
    let relative = Path::new(relative);
    if relative
        .components()
        .any(|component| !matches!(component, Component::Normal(_)))
    {
        return PlatformResources::default();
    }
    let path = mount.join(relative);
    PlatformResources {
        memory: read_cgroup_memory(&path),
        cpu: CgroupCpuSample::read(&path),
    }
}

#[cfg(target_os = "linux")]
fn read_cgroup_memory(path: &std::path::Path) -> Option<(i64, i64)> {
    use std::fs;
    let used: i64 = fs::read_to_string(path.join("memory.current"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let total: i64 = fs::read_to_string(path.join("memory.max"))
        .ok()?
        .trim()
        .parse()
        .ok()?;
    (used >= 0 && total > 0 && used <= total).then_some((used, total))
}

#[cfg(target_os = "linux")]
struct CgroupCpuSample {
    device_inode: (u64, u64),
    quota: u64,
    period: u64,
    usage: u64,
    periods: u64,
}

#[cfg(target_os = "linux")]
impl CgroupCpuSample {
    fn read(path: &std::path::Path) -> Option<Self> {
        use std::{fs, io::Read, os::unix::fs::MetadataExt};

        let limit = fs::read_to_string(path.join("cpu.max")).ok()?;
        let mut file = fs::File::open(path.join("cpu.stat")).ok()?;
        let identity = file.metadata().ok()?;
        let mut stats = String::new();
        file.read_to_string(&mut stats).ok()?;
        Self::parse((identity.dev(), identity.ino()), &limit, &stats)
    }

    fn parse(device_inode: (u64, u64), limit: &str, stats: &str) -> Option<Self> {
        let mut limit = limit.split_ascii_whitespace();
        let quota = limit.next()?.parse().ok()?;
        let period = limit.next()?.parse().ok()?;
        if quota == 0 || period == 0 || limit.next().is_some() {
            return None;
        }
        let counter = |name| {
            let value = stats
                .lines()
                .filter_map(|line| line.split_once(' '))
                .find_map(|(key, value)| (key == name).then_some(value))?;
            value.trim().parse::<u64>().ok()
        };
        Some(Self {
            device_inode,
            quota,
            period,
            usage: counter("usage_usec")?,
            periods: counter("nr_periods")?,
        })
    }

    fn same_source(&self, other: &Self) -> bool {
        self.device_inode == other.device_inode
            && self.quota == other.quota
            && self.period == other.period
    }

    fn ratio_since(&self, before: &Self) -> Option<f64> {
        if !self.same_source(before) {
            return None;
        }
        let usage = self.usage.checked_sub(before.usage)?;
        let periods = self.periods.checked_sub(before.periods)?;
        if usage == 0 {
            return Some(0.0);
        }
        // Match OpenJDK's finite-quota denominator. With no elapsed quota
        // period, positive usage cannot yield a valid interval ratio.
        (periods > 0).then(|| (usage as f64 / (self.quota as f64 * periods as f64)).min(1.0))
    }
}

#[cfg(test)]
mod tests {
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
        #[cfg(any(feature = "async-queue", feature = "sync-queue"))]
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
        let queued = if cfg!(any(feature = "async-queue", feature = "sync-queue")) {
            2
        } else {
            0
        };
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
}
