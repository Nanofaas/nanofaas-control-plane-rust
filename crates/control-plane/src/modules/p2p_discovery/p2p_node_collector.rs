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
                ImageInventoryKind::KubernetesNodeStatus => (
                    "kubernetes-node-status",
                    CategoryStatus::Partial,
                    ImageStatus::Partial,
                    Some("SOURCE_AGE_UNKNOWN".to_owned()),
                ),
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
    #[cfg(queue_runtime)]
    let reserved = if load_available {
        state.queue().reserved_counts()
    } else {
        Default::default()
    };
    let functions = names
        .into_iter()
        .map(|name| {
            let local = capacity.get(&name);
            #[cfg(queue_runtime)]
            let depth = reserved.get(&name).copied().unwrap_or(0);
            #[cfg(not(queue_runtime))]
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

/// Adapts the host's catalog, image inventory and runtime statistics to P2P observations.
#[derive(Clone)]
pub(crate) struct HostInformationSource(pub(crate) AppState);

impl crate::p2p_node_cache::LocalInformationSource for HostInformationSource {
    type ResourceCollector = ResourceCollector;

    fn functions(&self, now: Timestamp) -> Category<Vec<FunctionInfo>> {
        collect_functions(&self.0, now)
    }

    async fn images(&self) -> Category<ImageInventory> {
        collect_images(&self.0).await
    }

    async fn resources(
        &self,
        mut collector: ResourceCollector,
    ) -> (Category<ResourceInfo>, ResourceCollector) {
        let category = collector.collect(&self.0).await;
        (category, collector)
    }
}

#[cfg(test)]
#[path = "../../../../../platform/modules/p2p-discovery/tests/support/p2p_node_collector.rs"]
mod tests;
