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
        self, Category, CategoryData, CategoryStatus, FunctionInfo, ImageInventory,
        NodeInformation, ResourceInfo,
    },
    p2p_settings::Sharing,
};

const REFRESH: Duration = Duration::from_secs(5);
const MAX_AGE_MILLIS: i64 = 15_000;

#[derive(Clone)]
struct Sample<T> {
    category: Arc<Category<T>>,
    started: Instant,
}

impl<T: Clone> Sample<T> {
    fn pending(enabled: bool, started: Instant) -> Self {
        let category = if enabled {
            Category::unavailable("NOT_COLLECTED")
        } else {
            Category::disabled()
        };
        Self {
            category: Arc::new(category),
            started,
        }
    }

    fn aged(&self, now: Instant) -> Category<T> {
        let mut category = self.category.as_ref().clone();
        if matches!(
            category.status,
            CategoryStatus::Available | CategoryStatus::Partial
        ) {
            let elapsed = now.saturating_duration_since(self.started).as_millis();
            category.age_millis = category
                .age_millis
                .saturating_add(elapsed.min(MAX_AGE_MILLIS as u128) as i64)
                .min(MAX_AGE_MILLIS);
        }
        category
    }
}

#[derive(Clone)]
struct Samples {
    functions: Sample<Vec<FunctionInfo>>,
    images: Sample<ImageInventory>,
    resources: Sample<ResourceInfo>,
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
}

pub(crate) struct LocalNodeInformation {
    reader: LocalInformationReader,
    stop: watch::Sender<()>,
    worker: Option<JoinHandle<()>>,
}

impl LocalNodeInformation {
    pub(crate) fn start(state: AppState, node_id: String, sharing: Sharing) -> Self {
        let now = Instant::now();
        let (updates, samples) = watch::channel(Samples {
            functions: Sample::pending(sharing.functions, now),
            images: Sample::pending(sharing.images, now),
            resources: Sample::pending(sharing.resources, now),
        });
        let (stop, stopping) = watch::channel(());
        let worker = (sharing != Sharing::default()).then(|| {
            tokio::spawn(async move {
                tokio::join!(
                    refresh(
                        sharing.functions,
                        stopping.clone(),
                        &updates,
                        |s| &mut s.functions,
                        || async { collect_functions(&state, Timestamp::now()) }
                    ),
                    refresh(
                        sharing.images,
                        stopping.clone(),
                        &updates,
                        |s| &mut s.images,
                        || collect_images(&state)
                    ),
                    refresh(
                        sharing.resources,
                        stopping,
                        &updates,
                        |s| &mut s.resources,
                        || collect_resources(&state)
                    ),
                );
            })
        });
        Self {
            reader: LocalInformationReader { node_id, samples },
            stop,
            worker,
        }
    }

    pub(crate) fn reader(&self) -> LocalInformationReader {
        self.reader.clone()
    }

    pub(crate) fn route(&self) -> Router {
        let reader = self.reader();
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

    pub(crate) async fn close(self) -> io::Result<()> {
        drop(self.stop);
        if let Some(worker) = self.worker {
            worker.await.map_err(io::Error::other)?;
        }
        Ok(())
    }
}

async fn refresh<T: CategoryData + serde::Serialize, F: Future<Output = Category<T>>>(
    enabled: bool,
    mut stop: watch::Receiver<()>,
    updates: &watch::Sender<Samples>,
    slot: fn(&mut Samples) -> &mut Sample<T>,
    collect: impl Fn() -> F,
) {
    if !enabled {
        return;
    }
    let mut ticks = interval(REFRESH);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = ticks.tick() => {}
        }
        let started = Instant::now();
        let category = Arc::new(p2p_node_information::bounded_category(collect().await));
        updates.send_modify(|samples| *slot(samples) = Sample { category, started });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_busy_category_is_joined_without_starting_another_sample() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        let (stop, stopping) = watch::channel(());
        let now = Instant::now();
        let (updates, _samples) = watch::channel(Samples {
            functions: Sample::pending(true, now),
            images: Sample::pending(false, now),
            resources: Sample::pending(false, now),
        });
        let attempts = AtomicUsize::new(0);
        let started = Notify::new();
        let finish = Notify::new();
        let collecting = refresh(
            true,
            stopping,
            &updates,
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

    #[test]
    fn only_observations_age_using_the_monotonic_clock() {
        let start = Instant::now();
        let now = start + Duration::from_secs(31);
        let pending = Sample::<Vec<FunctionInfo>>::pending(true, start).aged(now);
        assert_eq!(pending.reason_code.as_deref(), Some("NOT_COLLECTED"));
        assert_eq!(pending.age_millis, 0);
        let disabled = Sample::<Vec<FunctionInfo>>::pending(false, start).aged(now);
        assert_eq!(disabled.status, CategoryStatus::Disabled);
        assert_eq!(disabled.age_millis, 0);

        let sample = Sample {
            started: start,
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
        assert_eq!(sample.aged(now).age_millis, MAX_AGE_MILLIS);
    }
}
