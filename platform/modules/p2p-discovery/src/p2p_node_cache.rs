//! Own one latest local observation per enabled category for the preview lifetime.

use std::{future::Future, io, sync::Arc, time::Duration};

use axum::{
    Router,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use jiff::Timestamp;
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, interval},
};

use crate::{
    p2p_node_information::{
        self, Category, CategoryData, FunctionInfo, ImageInventory, NodeInformation, ResourceInfo,
    },
    p2p_settings::Sharing,
};

const REFRESH: Duration = Duration::from_secs(5);

#[derive(Clone)]
struct Sample<T> {
    category: Arc<Category<T>>,
    started: Instant,
    enabled: bool,
    epoch: u64,
}

impl<T> Sample<T> {
    fn pending(enabled: bool, active: bool, started: Instant, epoch: u64) -> Self {
        let category = if !enabled {
            Category::disabled()
        } else if active {
            Category::unavailable("NOT_COLLECTED")
        } else {
            Category::unavailable("INACTIVE")
        };
        Self {
            category: Arc::new(category),
            started,
            enabled,
            epoch,
        }
    }
}

impl<T: Clone> Sample<T> {
    fn aged(&self, now: Instant) -> Category<T> {
        self.category
            .aged(now.saturating_duration_since(self.started))
    }
}

#[derive(Clone)]
struct Samples {
    active: bool,
    functions: Sample<Vec<FunctionInfo>>,
    images: Sample<ImageInventory>,
    resources: Sample<ResourceInfo>,
}

impl Samples {
    fn set_active(&mut self, active: bool, now: Instant) -> bool {
        if self.active == active {
            return false;
        }
        self.active = active;
        reset_sample(&mut self.functions, active, now);
        reset_sample(&mut self.images, active, now);
        reset_sample(&mut self.resources, active, now);
        true
    }
}

#[derive(Clone)]
pub struct LocalInformationReader {
    node_id: String,
    samples: watch::Receiver<Samples>,
}

impl LocalInformationReader {
    pub fn encode(&self) -> Result<Vec<u8>, p2p_node_information::CodecError> {
        let samples = self.samples.borrow().clone();
        let now = Instant::now();
        p2p_node_information::encode_bounded(&NodeInformation {
            schema_version: 1,
            node_id: self.node_id.clone(),
            sampled_at: Timestamp::now(),
            functions: samples.functions.aged(now),
            images: samples.images.aged(now),
            resources: samples.resources.aged(now),
        })
    }

    pub fn route(&self) -> Router {
        let reader = self.clone();
        Router::new().route(
            "/v1/admin/p2p/information",
            get(move || async move {
                match reader.encode() {
                    Ok(bytes) => {
                        ([(header::CONTENT_TYPE, "application/json")], bytes).into_response()
                    }
                    Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                }
            }),
        )
    }
}

/// Supplies detached observations while the cache owns sampling and publication.
/// The resource collector is recreated for each participation/sharing epoch.
pub trait LocalInformationSource: Clone + Send + Sync + 'static {
    type ResourceCollector: Default + Send;

    fn functions(&self, now: Timestamp) -> Category<Vec<FunctionInfo>>;
    fn images(&self) -> impl Future<Output = Category<ImageInventory>> + Send;
    fn resources(
        &self,
        collector: Self::ResourceCollector,
    ) -> impl Future<Output = (Category<ResourceInfo>, Self::ResourceCollector)> + Send;
}

pub struct LocalNodeInformation<S> {
    source: S,
    reader: LocalInformationReader,
    updates: watch::Sender<Samples>,
    stop: watch::Sender<()>,
    worker: Option<JoinHandle<()>>,
}

impl<S: LocalInformationSource> LocalNodeInformation<S> {
    pub fn start(source: S, node_id: String, sharing: Sharing) -> Self {
        let now = Instant::now();
        let (updates, samples) = watch::channel(Samples {
            active: true,
            functions: Sample::pending(sharing.functions, true, now, 0),
            images: Sample::pending(sharing.images, true, now, 0),
            resources: Sample::pending(sharing.resources, true, now, 0),
        });
        let (stop, _) = watch::channel(());
        let mut information = Self {
            source,
            reader: LocalInformationReader { node_id, samples },
            updates,
            stop,
            worker: None,
        };
        information.ensure_worker(sharing);
        information
    }

    /// Apply live Sharing flags to the existing sample authority. A category
    /// whose flag changes starts a new epoch; unchanged categories retain
    /// their current published sample. A category enabled while participation
    /// is inactive publishes `UNAVAILABLE`/`INACTIVE` and starts no collection.
    pub(crate) fn apply_sharing(&mut self, sharing: Sharing) {
        let now = Instant::now();
        self.updates.send_modify(|samples| {
            apply(
                &mut samples.functions,
                sharing.functions,
                samples.active,
                now,
            );
            apply(&mut samples.images, sharing.images, samples.active, now);
            apply(
                &mut samples.resources,
                sharing.resources,
                samples.active,
                now,
            );
        });
        self.ensure_worker(sharing);
    }

    /// Publish the participation projection for every category. Enabled
    /// categories become `UNAVAILABLE`/`INACTIVE` and discard their samples
    /// while the node is isolated or left; disabled categories stay disabled.
    /// Reactivation starts a fresh collection epoch.
    pub(crate) fn apply_participation(&mut self, active: bool) {
        let now = Instant::now();
        self.updates
            .send_if_modified(|samples| samples.set_active(active, now));
    }

    fn ensure_worker(&mut self, sharing: Sharing) {
        if self.worker.is_none() && sharing != Sharing::default() {
            let worker = self.spawn_worker();
            self.worker = Some(worker);
        }
    }

    fn spawn_worker(&self) -> JoinHandle<()> {
        let source = self.source.clone();
        let updates = self.updates.clone();
        let stopping = self.stop.subscribe();
        tokio::spawn(async move {
            tokio::join!(
                refresh(
                    updates.subscribe(),
                    stopping.clone(),
                    &updates,
                    |samples| &samples.functions,
                    |samples| &mut samples.functions,
                    |()| async { (source.functions(Timestamp::now()), ()) }
                ),
                refresh(
                    updates.subscribe(),
                    stopping.clone(),
                    &updates,
                    |samples| &samples.images,
                    |samples| &mut samples.images,
                    |()| async { (source.images().await, ()) }
                ),
                refresh(
                    updates.subscribe(),
                    stopping,
                    &updates,
                    |samples| &samples.resources,
                    |samples| &mut samples.resources,
                    |collector| source.resources(collector)
                ),
            );
        })
    }

    pub fn reader(&self) -> LocalInformationReader {
        self.reader.clone()
    }

    pub async fn close(self) -> io::Result<()> {
        drop(self.stop);
        if let Some(worker) = self.worker {
            worker.await.map_err(io::Error::other)?;
        }
        Ok(())
    }
}

/// Replace a category's published sample when its enable flag changes. The
/// epoch fences collectors started under an older flag value.
fn apply<T>(sample: &mut Sample<T>, enabled: bool, active: bool, now: Instant) {
    if sample.enabled != enabled {
        *sample = Sample::pending(enabled, active, now, sample.epoch.wrapping_add(1));
    }
}

fn reset_sample<T>(sample: &mut Sample<T>, active: bool, now: Instant) {
    *sample = Sample::pending(sample.enabled, active, now, sample.epoch.wrapping_add(1));
}

async fn refresh<T, S, F>(
    mut samples: watch::Receiver<Samples>,
    mut stop: watch::Receiver<()>,
    updates: &watch::Sender<Samples>,
    slot: fn(&Samples) -> &Sample<T>,
    slot_mut: fn(&mut Samples) -> &mut Sample<T>,
    collect: impl Fn(S) -> F,
) where
    T: CategoryData + serde::Serialize,
    S: Default,
    F: Future<Output = (Category<T>, S)>,
{
    loop {
        // Wait for this category's current enable and participation epoch.
        let epoch = loop {
            let enabled = {
                let current = samples.borrow();
                let sample = slot(&current);
                (sample.enabled && current.active).then_some(sample.epoch)
            };
            if let Some(epoch) = enabled {
                break epoch;
            }
            tokio::select! {
                biased;
                _ = stop.changed() => return,
                changed = samples.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        };
        let mut ticks = interval(REFRESH);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut collector = S::default();
        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => return,
                changed = samples.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    let restart = {
                        let current = samples.borrow();
                        let sample = slot(&current);
                        !sample.enabled || !current.active || sample.epoch != epoch
                    };
                    if restart {
                        break;
                    }
                }
                _ = ticks.tick() => {
                    {
                        let current = samples.borrow();
                        let sample = slot(&current);
                        if !sample.enabled || !current.active || sample.epoch != epoch {
                            break;
                        }
                    }
                    let started = Instant::now();
                    let (category, next) = collect(collector).await;
                    collector = next;
                    let category = Arc::new(p2p_node_information::bounded_category(category));
                    updates.send_if_modified(|current| {
                        let active = current.active;
                        let sample = slot_mut(current);
                        if sample.enabled && active && sample.epoch == epoch {
                            *sample = Sample {
                                category,
                                started,
                                enabled: true,
                                epoch,
                            };
                            true
                        } else {
                            false
                        }
                    });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p2p_node_information::CategoryStatus;

    #[derive(Clone, Copy)]
    struct TestSource;

    fn observed<T>(data: T, now: Timestamp) -> Category<T> {
        Category {
            status: CategoryStatus::Available,
            collected_at: Some(now),
            source: Some("fixture".into()),
            scope: Some("local-node".into()),
            reason_code: None,
            data: Some(data),
            age_millis: 0,
        }
    }

    impl LocalInformationSource for TestSource {
        type ResourceCollector = ();

        fn functions(&self, now: Timestamp) -> Category<Vec<FunctionInfo>> {
            observed(Vec::new(), now)
        }

        async fn images(&self) -> Category<ImageInventory> {
            Category::unavailable("NO_PROVIDER")
        }

        async fn resources(&self, _: ()) -> (Category<ResourceInfo>, ()) {
            (
                observed(
                    ResourceInfo {
                        environment_cpu_ratio: Some(0.0),
                        environment_memory_used_bytes: None,
                        environment_memory_total_bytes: None,
                        process_cpu_ratio: None,
                        jvm_heap_used_bytes: None,
                        jvm_heap_max_bytes: None,
                        functions: Vec::new(),
                    },
                    Timestamp::now(),
                ),
                (),
            )
        }
    }

    #[tokio::test(start_paused = true)]
    async fn enabling_images_preserves_function_and_resource_samples_and_cadence() {
        use tokio::time::{advance, timeout, timeout_at};

        let initial_sharing = Sharing {
            functions: true,
            images: false,
            resources: true,
        };
        let mut information =
            LocalNodeInformation::start(TestSource, "local".into(), initial_sharing);
        let mut samples = information.reader().samples;
        let before = timeout(
            Duration::from_secs(2),
            samples.wait_for(|snapshot| {
                snapshot.functions.category.data.is_some()
                    && snapshot.resources.category.data.is_some()
            }),
        )
        .await
        .expect("functions and resources must be collected")
        .unwrap()
        .clone();
        assert_eq!(before.functions.category.status, CategoryStatus::Available);
        assert_eq!(before.images.category.status, CategoryStatus::Disabled);
        let next_tick = before.functions.started.max(before.resources.started) + REFRESH;

        advance(REFRESH / 2).await;
        let sharing = Sharing {
            images: true,
            ..initial_sharing
        };
        information.apply_sharing(sharing);
        let after = timeout(
            Duration::from_secs(1),
            samples.wait_for(|snapshot| {
                snapshot.images.category.reason_code.as_deref() == Some("NO_PROVIDER")
            }),
        )
        .await
        .expect("enabling image sharing must start its sampler")
        .unwrap()
        .clone();

        assert!(Instant::now() < next_tick);
        // Collection publishes a new Arc on every result, even if its data
        // is identical. Both previously enabled samplers kept their sample.
        assert!(Arc::ptr_eq(
            &before.functions.category,
            &after.functions.category
        ));
        assert!(Arc::ptr_eq(
            &before.resources.category,
            &after.resources.category
        ));
        assert_eq!(before.functions.started, after.functions.started);
        assert_eq!(before.resources.started, after.resources.started);

        // A settings change without sharing changes also reapplies these flags.
        information.apply_sharing(sharing);
        assert!(Arc::ptr_eq(
            &before.functions.category,
            &samples.borrow().functions.category
        ));
        timeout_at(
            next_tick + Duration::from_millis(100),
            samples.wait_for(|snapshot| {
                snapshot.functions.started > before.functions.started
                    && snapshot.resources.started > before.resources.started
            }),
        )
        .await
        .expect("unchanged samplers must refresh on their original schedule")
        .unwrap();
        information.close().await.unwrap();
    }

    #[tokio::test]
    async fn the_same_local_reader_applies_all_eight_sharing_masks_immediately() {
        let mut information =
            LocalNodeInformation::start(TestSource, "local".into(), Sharing::default());
        let reader = information.reader();
        for mask in 0..8 {
            let sharing = Sharing {
                functions: mask & 1 != 0,
                images: mask & 2 != 0,
                resources: mask & 4 != 0,
            };
            information.apply_sharing(sharing);
            let wire = reader.encode().unwrap();
            let visible = p2p_node_information::decode(&wire, "local").unwrap();
            for (status, enabled) in [
                (visible.functions.status, sharing.functions),
                (visible.images.status, sharing.images),
                (visible.resources.status, sharing.resources),
            ] {
                assert_eq!(
                    status == CategoryStatus::Disabled,
                    !enabled,
                    "mask {mask:03b}"
                );
            }
            if !sharing.functions {
                assert!(visible.functions.data.is_none());
            }
            if !sharing.images {
                assert!(visible.images.data.is_none());
            }
            if !sharing.resources {
                assert!(visible.resources.data.is_none());
            }
        }
        information.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn local_inspection_applies_the_same_category_limit_as_peer_replies() {
        use axum::{
            body::{Body, to_bytes},
            http::Request,
        };
        use nanofaas_protocol::ExecutionMode;
        use serde_json::Value;
        use tower::ServiceExt;

        let wire = include_str!("../../../../tools/java-oracles/p2p-node-information/wire.jsonl")
            .lines()
            .next()
            .unwrap();
        let mut fixture = p2p_node_information::decode(wire.as_bytes(), "peer-a").unwrap();
        fixture.functions.data = Some(
            (0..100)
                .map(|index| FunctionInfo {
                    name: format!("fn{index}"),
                    execution_mode: ExecutionMode::External,
                    image: Some("x".repeat(4_000)),
                    backend: None,
                })
                .collect(),
        );
        let now = Instant::now();
        let functions = Sample::pending(true, true, now, 0);
        let mut images = Sample::pending(true, true, now, 0);
        images.category = Arc::new(fixture.images);
        let mut resources = Sample::pending(true, true, now, 0);
        resources.category = Arc::new(fixture.resources);
        let (updates, samples) = watch::channel(Samples {
            active: true,
            functions,
            images,
            resources,
        });
        let (stop, stopping) = watch::channel(());
        let collecting = refresh(
            samples.clone(),
            stopping,
            &updates,
            |snapshot| &snapshot.functions,
            |snapshot| &mut snapshot.functions,
            |()| std::future::ready((fixture.functions.clone(), ())),
        );
        let scenario = async {
            let reader = LocalInformationReader {
                node_id: "peer-a".into(),
                samples,
            };
            tokio::time::timeout(
                Duration::from_secs(2),
                reader.samples.clone().wait_for(|snapshot| {
                    snapshot.functions.category.reason_code.as_deref() != Some("NOT_COLLECTED")
                }),
            )
            .await
            .expect("the collector must publish a bounded sample")
            .unwrap();
            let response = reader
                .route()
                .oneshot(
                    Request::get("/v1/admin/p2p/information")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let local: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 8_192).await.unwrap())
                    .unwrap();
            let peer: Value = serde_json::from_slice(&reader.encode().unwrap()).unwrap();
            for category in ["functions", "images", "resources"] {
                assert_eq!(local[category], peer[category], "{category}");
            }
            assert_eq!(local["functions"]["status"], "UNAVAILABLE");
            assert_eq!(local["functions"]["reasonCode"], "LIMIT_EXCEEDED");
            assert_eq!(local["functions"].get("data"), Some(&Value::Null));
            for category in ["images", "resources"] {
                assert!(local[category]["data"].is_object(), "{category}");
                assert!(
                    local[category]["reasonCode"] != "LIMIT_EXCEEDED",
                    "{category}"
                );
            }
            drop(stop);
        };
        tokio::join!(collecting, scenario);
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_category_is_joined_without_starting_another_sample() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        let (stop, stopping) = watch::channel(());
        let now = Instant::now();
        let (updates, _samples) = watch::channel(Samples {
            active: true,
            functions: Sample::pending(true, true, now, 0),
            images: Sample::pending(false, true, now, 0),
            resources: Sample::pending(false, true, now, 0),
        });
        let attempts = AtomicUsize::new(0);
        let started = Notify::new();
        let finish = Notify::new();
        let collecting = refresh(
            updates.subscribe(),
            stopping,
            &updates,
            |samples| &samples.functions,
            |samples| &mut samples.functions,
            |()| async {
                attempts.fetch_add(1, Ordering::Relaxed);
                started.notify_one();
                finish.notified().await;
                (Category::unavailable("FIXTURE"), ())
            },
        );
        let scenario = async {
            started.notified().await;
            tokio::time::advance(REFRESH * 3).await;
            assert_eq!(attempts.load(Ordering::Relaxed), 1);
            drop(stop);
            finish.notify_one();
        };
        tokio::join!(collecting, scenario);
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn reenable_discards_a_sample_started_before_disable() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        let (stop, stopping) = watch::channel(());
        let now = Instant::now();
        let (updates, mut observed) = watch::channel(Samples {
            active: true,
            functions: Sample::pending(true, true, now, 0),
            images: Sample::pending(false, true, now, 0),
            resources: Sample::pending(false, true, now, 0),
        });
        let attempts = AtomicUsize::new(0);
        let started = Notify::new();
        let finish = Notify::new();
        let collecting = refresh(
            updates.subscribe(),
            stopping,
            &updates,
            |samples| &samples.functions,
            |samples| &mut samples.functions,
            |()| async {
                let attempt = attempts.fetch_add(1, Ordering::Relaxed);
                started.notify_one();
                finish.notified().await;
                (
                    Category::unavailable(if attempt == 0 {
                        "STALE_FIXTURE"
                    } else {
                        "FRESH_FIXTURE"
                    }),
                    (),
                )
            },
        );
        let scenario = async {
            started.notified().await;
            updates.send_modify(|current| {
                apply(
                    &mut current.functions,
                    false,
                    current.active,
                    Instant::now(),
                )
            });
            assert_eq!(
                observed.borrow().functions.category.status,
                CategoryStatus::Disabled
            );
            updates.send_modify(|current| {
                apply(&mut current.functions, true, current.active, Instant::now())
            });
            finish.notify_one();
            started.notified().await;
            assert_eq!(
                observed.borrow().functions.category.reason_code.as_deref(),
                Some("NOT_COLLECTED")
            );
            finish.notify_one();
            loop {
                observed.changed().await.unwrap();
                if observed.borrow().functions.category.reason_code.as_deref()
                    == Some("FRESH_FIXTURE")
                {
                    break;
                }
            }
            drop(stop);
        };
        tokio::join!(collecting, scenario);
        assert_eq!(attempts.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn only_observations_age_using_the_monotonic_clock() {
        let start = Instant::now();
        let now = start + Duration::from_secs(31);
        let pending = Sample::<Vec<FunctionInfo>>::pending(true, true, start, 0).aged(now);
        assert_eq!(pending.reason_code.as_deref(), Some("NOT_COLLECTED"));
        assert_eq!(pending.age_millis, 0);
        let disabled = Sample::<Vec<FunctionInfo>>::pending(false, true, start, 0).aged(now);
        assert_eq!(disabled.status, CategoryStatus::Disabled);
        assert_eq!(disabled.age_millis, 0);

        let sample = Sample {
            started: start,
            enabled: true,
            epoch: 0,
            category: Arc::new(Category {
                status: CategoryStatus::Partial,
                collected_at: Some(Timestamp::now()),
                source: Some("fixture".into()),
                scope: Some("local-node".into()),
                reason_code: Some("PARTIAL".into()),
                data: Some(Vec::<FunctionInfo>::new()),
                age_millis: 10,
            }),
        };
        assert_eq!(
            sample.aged(start + Duration::from_millis(50)).age_millis,
            60
        );
        let stale = sample.aged(now);
        assert_eq!(stale.status, CategoryStatus::Unavailable);
        assert_eq!(stale.reason_code.as_deref(), Some("STALE"));
        assert!(stale.data.is_none());
    }

    #[test]
    fn participation_deactivation_discards_enabled_samples_and_keeps_disabled() {
        let now = Instant::now();
        let mut enabled = Sample::<Vec<FunctionInfo>>::pending(true, true, now, 3);
        enabled.category = Arc::new(Category {
            status: CategoryStatus::Available,
            collected_at: Some(Timestamp::now()),
            source: Some("fixture".into()),
            scope: Some("local-node".into()),
            reason_code: None,
            data: Some(Vec::new()),
            age_millis: 0,
        });
        let mut samples = Samples {
            active: true,
            functions: enabled,
            images: Sample::pending(false, true, now, 0),
            resources: Sample::pending(false, true, now, 0),
        };
        assert!(samples.set_active(false, now));
        let enabled = &samples.functions;
        assert_eq!(enabled.epoch, 4);
        assert_eq!(enabled.category.status, CategoryStatus::Unavailable);
        assert_eq!(enabled.category.reason_code.as_deref(), Some("INACTIVE"));
        assert!(enabled.category.data.is_none());
        assert_eq!(samples.images.category.status, CategoryStatus::Disabled);
        assert!(samples.images.category.data.is_none());
        assert!(!samples.set_active(false, now));

        assert!(samples.set_active(true, now));
        let enabled = &samples.functions;
        assert_eq!(enabled.category.status, CategoryStatus::Unavailable);
        assert_eq!(
            enabled.category.reason_code.as_deref(),
            Some("NOT_COLLECTED")
        );
    }
}
