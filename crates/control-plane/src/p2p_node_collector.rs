//! Collect the product's local observations without owning the catalog or provider.

#[cfg(any(test, feature = "k8s-deployment-provider"))]
use std::time::Duration;

#[cfg(any(test, feature = "k8s-deployment-provider"))]
use crate::{
    deployment_result::ImageInventoryError,
    p2p_node_information::{Entry, ImageStatus},
};
#[cfg(test)]
use crate::{p2p_node_information::NodeInformation, p2p_settings::Sharing};

use jiff::Timestamp;

use crate::{
    AppState,
    p2p_node_information::{
        Category, CategoryStatus, FunctionInfo, FunctionLoad, ImageInventory, MAX_ENTRIES,
        ResourceInfo,
    },
};

#[cfg(any(test, feature = "k8s-deployment-provider"))]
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
        collect_resources(state).await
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

pub(crate) fn collect_functions(state: &AppState, now: Timestamp) -> Category<Vec<FunctionInfo>> {
    if state.catalog_failed() {
        return Category::unavailable("NO_CATALOG");
    }
    let Some(mut functions) = state.node_catalog_projection(MAX_ENTRIES, |response| FunctionInfo {
        name: response.name.clone(),
        execution_mode: response.effective_execution_mode,
        image: Some(response.image.clone()),
        backend: response.deployment_backend.clone(),
    }) else {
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

#[cfg(not(any(test, feature = "k8s-deployment-provider")))]
pub(crate) async fn collect_images(_: &AppState) -> Category<ImageInventory> {
    Category::unavailable("NO_PROVIDER")
}

#[cfg(any(test, feature = "k8s-deployment-provider"))]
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
            let data = ImageInventory {
                backend: backend.into(),
                scope: "kubernetes-node-status".into(),
                collected_at,
                status: ImageStatus::Partial,
                reason_code: Some("SOURCE_AGE_UNKNOWN".into()),
                entries: inventory
                    .entries
                    .into_iter()
                    .map(|entry| Entry {
                        node_id: entry.node_id,
                        references: entry.references,
                        digest: None,
                        image_id: None,
                    })
                    .collect(),
            };
            Category {
                status: CategoryStatus::Partial,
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

pub(crate) async fn collect_resources(state: &AppState) -> Category<ResourceInfo> {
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
        state.invocation().capacity().queue_metric_snapshot()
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
    let memory = tokio::task::spawn_blocking(constrained_memory)
        .await
        .ok()
        .flatten();
    if !load_available && memory.is_none() {
        return Category::unavailable("NO_MEASUREMENTS");
    }
    Category {
        status: CategoryStatus::Partial,
        collected_at: Some(Timestamp::now()),
        source: Some("nanofaas-runtime-and-platform".into()),
        scope: Some("control-plane-visible-environment;nanofaas-workload".into()),
        reason_code: Some("MISSING_MEASUREMENTS".into()),
        data: Some(ResourceInfo {
            environment_cpu_ratio: None,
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

#[cfg(target_os = "linux")]
fn constrained_memory() -> Option<(i64, i64)> {
    use std::{
        fs,
        path::{Component, Path},
    };
    let cgroups = fs::read_to_string("/proc/self/cgroup").ok()?;
    let relative = Path::new(cgroups.lines().find_map(|line| line.strip_prefix("0::/"))?);
    if relative
        .components()
        .any(|component| !matches!(component, Component::Normal(_)))
    {
        return None;
    }
    let path = Path::new("/sys/fs/cgroup").join(relative);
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

#[cfg(not(target_os = "linux"))]
fn constrained_memory() -> Option<(i64, i64)> {
    None
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nanofaas_protocol::ExecutionMode;
    use serde_json::json;

    use super::*;
    use crate::{Config, p2p_node_information, resolve::resolve};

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
        assert_eq!(workload.functions[0].in_flight, 0);
    }
}
