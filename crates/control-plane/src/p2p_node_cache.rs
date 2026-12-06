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
    AppState,
    p2p_node_collector::{collect_functions, collect_images, collect_resources},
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
pub(crate) struct LocalInformationReader {
    node_id: String,
    samples: watch::Receiver<Samples>,
}

impl LocalInformationReader {
    pub(crate) fn encode(&self) -> Result<Vec<u8>, p2p_node_information::CodecError> {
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

    pub(crate) fn route(&self) -> Router {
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

pub(crate) struct LocalNodeInformation {
    state: AppState,
    reader: LocalInformationReader,
    updates: watch::Sender<Samples>,
    stop: watch::Sender<()>,
    worker: Option<JoinHandle<()>>,
}

impl LocalNodeInformation {
    pub(crate) fn start(state: AppState, node_id: String, sharing: Sharing) -> Self {
        let now = Instant::now();
        let (updates, samples) = watch::channel(Samples {
            active: true,
            functions: Sample::pending(sharing.functions, true, now, 0),
            images: Sample::pending(sharing.images, true, now, 0),
            resources: Sample::pending(sharing.resources, true, now, 0),
        });
        let (stop, _) = watch::channel(());
        let mut information = Self {
            state,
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
        let state = self.state.clone();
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
                    || async { collect_functions(&state, Timestamp::now()) }
                ),
                refresh(
                    updates.subscribe(),
                    stopping.clone(),
                    &updates,
                    |samples| &samples.images,
                    |samples| &mut samples.images,
                    || collect_images(&state)
                ),
                refresh(
                    updates.subscribe(),
                    stopping,
                    &updates,
                    |samples| &samples.resources,
                    |samples| &mut samples.resources,
                    || collect_resources(&state)
                ),
            );
        })
    }

    pub(crate) fn reader(&self) -> LocalInformationReader {
        self.reader.clone()
    }

    pub(crate) async fn close(self) -> io::Result<()> {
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

async fn refresh<T: CategoryData + serde::Serialize, F: Future<Output = Category<T>>>(
    mut samples: watch::Receiver<Samples>,
    mut stop: watch::Receiver<()>,
    updates: &watch::Sender<Samples>,
    slot: fn(&Samples) -> &Sample<T>,
    slot_mut: fn(&mut Samples) -> &mut Sample<T>,
    collect: impl Fn() -> F,
) {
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
                    let category = Arc::new(p2p_node_information::bounded_category(collect().await));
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
            || async {
                attempts.fetch_add(1, Ordering::Relaxed);
                started.notify_one();
                finish.notified().await;
                Category::unavailable("FIXTURE")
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
            || async {
                let attempt = attempts.fetch_add(1, Ordering::Relaxed);
                started.notify_one();
                finish.notified().await;
                Category::unavailable(if attempt == 0 {
                    "STALE_FIXTURE"
                } else {
                    "FRESH_FIXTURE"
                })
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
