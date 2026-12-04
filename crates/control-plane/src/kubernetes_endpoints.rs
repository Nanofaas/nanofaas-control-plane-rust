//! Compact EndpointSlice observation for tests and the optional provider.
//!
//! This module is compiled for the private test suite and the optional
//! `k8s-deployment-provider` feature. It uses kube-runtime's
//! native `watcher` for paginated list, watch, relist and 410 recovery, and
//! keeps only a compact per-slice projection: namespace/name identity, the
//! `kubernetes.io/service-name` label and ready backend URLs. Full typed
//! objects are dropped after projection. There is no public provider, Pod pool,
//! bootstrap or catalog integration here.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::kubernetes_client::{
    SharedTokenClient, WatchObserverRegistration, WatchRegistrationError,
};
use futures_util::StreamExt;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use kube::runtime::watcher;
use kube::{Api, Client};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

pub(crate) const SERVICE_NAME_LABEL: &str = "kubernetes.io/service-name";
const FUNCTION_PORT: u16 = 8080;
const RESYNC_INTERVAL: Duration = Duration::from_secs(30);
const RECONNECT_BASE: Duration = Duration::from_secs(1);
const RECONNECT_MAX_EXPONENT: u32 = 5;

pub(crate) type SliceKey = (String, String);
pub(crate) type SliceMap = HashMap<SliceKey, SliceEntry>;

/// Compact retained state for one slice. Deliberately excludes the full object,
/// annotations, ports and endpoint history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SliceEntry {
    pub(crate) service: Option<String>,
    pub(crate) ready_backends: Vec<String>,
}

#[derive(Default)]
struct Shared {
    closed: AtomicBool,
    slices: Mutex<SliceMap>,
}

impl Shared {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    fn clear(&self) {
        self.slices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }

    /// Inserts the new entry and returns the previous service label from the
    /// same map transaction. This lets Apply notify the old service without a
    /// second lookup or a second slice store.
    fn apply(&self, key: SliceKey, entry: SliceEntry) -> Option<String> {
        if self.is_closed() {
            return None;
        }
        let mut slices = self
            .slices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_closed() {
            return None;
        }
        slices
            .insert(key, entry)
            .and_then(|previous| previous.service)
    }

    fn delete(&self, key: &SliceKey) {
        if self.is_closed() {
            return;
        }
        let mut slices = self
            .slices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_closed() {
            return;
        }
        slices.remove(key);
    }

    /// Replaces the complete view atomically and returns the union of services
    /// in the previous and new snapshots, coalesced by name.
    fn replace(&self, new: SliceMap) -> Vec<String> {
        if self.is_closed() {
            return Vec::new();
        }
        let mut slices = self
            .slices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_closed() {
            return Vec::new();
        }
        let old = std::mem::replace(&mut *slices, new);
        let mut services = BTreeSet::new();
        for entry in old.values().chain(slices.values()) {
            if let Some(service) = &entry.service {
                services.insert(service.clone());
            }
        }
        services.into_iter().collect()
    }

    fn services(&self) -> Vec<String> {
        let slices = self
            .slices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut services = BTreeSet::new();
        for entry in slices.values() {
            if let Some(service) = &entry.service {
                services.insert(service.clone());
            }
        }
        services.into_iter().collect()
    }

    fn ready_backends(&self, service: &str) -> Vec<String> {
        let slices = self
            .slices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut backends = BTreeSet::new();
        for entry in slices.values() {
            if entry.service.as_deref() == Some(service) {
                backends.extend(entry.ready_backends.iter().cloned());
            }
        }
        backends.into_iter().collect()
    }
}

/// Projects one slice into the compact retained representation. Returns `None`
/// only when the slice has no name (identity cannot be formed).
pub(crate) fn project_slice(
    slice: &EndpointSlice,
    default_namespace: &str,
) -> Option<(SliceKey, SliceEntry)> {
    let name = slice.metadata.name.clone()?;
    let namespace = slice
        .metadata
        .namespace
        .clone()
        .unwrap_or_else(|| default_namespace.to_string());
    let service = service_label(slice);
    let ipv6 = slice.address_type == "IPv6";
    let mut ready = BTreeSet::new();
    for endpoint in &slice.endpoints {
        let admissible = match &endpoint.conditions {
            None => true,
            Some(conditions) => {
                conditions.ready != Some(false) && conditions.terminating != Some(true)
            }
        };
        if !admissible {
            continue;
        }
        for address in &endpoint.addresses {
            let url = if ipv6 {
                format!("http://[{address}]:{FUNCTION_PORT}")
            } else {
                format!("http://{address}:{FUNCTION_PORT}")
            };
            ready.insert(url);
        }
    }
    Some((
        (namespace, name),
        SliceEntry {
            service,
            ready_backends: ready.into_iter().collect(),
        },
    ))
}

fn service_label(slice: &EndpointSlice) -> Option<String> {
    slice
        .metadata
        .labels
        .as_ref()
        .and_then(|labels| labels.get(SERVICE_NAME_LABEL))
        .cloned()
}

fn slice_key(slice: &EndpointSlice, default_namespace: &str) -> Option<SliceKey> {
    let name = slice.metadata.name.clone()?;
    let namespace = slice
        .metadata
        .namespace
        .clone()
        .unwrap_or_else(|| default_namespace.to_string());
    Some((namespace, name))
}

fn reconnect_delay(retry_index: u32) -> Duration {
    RECONNECT_BASE * (1u32 << retry_index.min(RECONNECT_MAX_EXPONENT))
}

/// Read-only handle over the observer's existing compact slice store. Cloning
/// this view does not create a second store; it shares the same `Arc<Shared>`.
/// The provider callback reads this current view instead of an event payload.
#[derive(Clone)]
pub(crate) struct EndpointSliceView {
    shared: Arc<Shared>,
}

impl EndpointSliceView {
    pub(crate) fn ready_backends(&self, service: &str) -> Vec<String> {
        self.shared.ready_backends(service)
    }
}

/// Private namespace-wide observer. `start` owns one worker and returns only
/// after the complete initial list has been published. The provider will own
/// one observer per namespace, not per function.
pub(crate) struct EndpointSliceObserver {
    shared: Arc<Shared>,
    worker: Option<JoinHandle<()>>,
    cancel: Option<oneshot::Sender<()>>,
    _registration: WatchObserverRegistration,
}

impl EndpointSliceObserver {
    pub(crate) async fn start(
        client: &SharedTokenClient,
        namespace: String,
        changed_service: Arc<dyn Fn(&str) + Send + Sync>,
    ) -> Result<Self, watcher::Error> {
        let registration = match client.register_watch_observer(&namespace) {
            Ok(registration) => registration,
            Err(WatchRegistrationError::Unsupported) => return Err(unsupported_client_error()),
            Err(WatchRegistrationError::Duplicate) => return Err(registration_error()),
        };
        let recovery = registration.notify();
        let shared = Arc::new(Shared::default());
        let (ready_tx, ready_rx) = oneshot::channel();
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let worker = tokio::spawn(run(
            Arc::clone(&shared),
            client.client(),
            namespace,
            changed_service,
            recovery,
            cancel_rx,
            ready_tx,
        ));
        // Construct the observer before awaiting readiness so its existing
        // `Drop` owns cancellation if this future is cancelled. On startup
        // failure the same cancellation-safe shutdown joins the worker. The
        // registration guard is dropped with the observer, removing the
        // namespace-scoped recovery attachment.
        let observer = Self {
            shared,
            worker: Some(worker),
            cancel: Some(cancel_tx),
            _registration: registration,
        };

        match ready_rx.await {
            Ok(Ok(())) => Ok(observer),
            Ok(Err(error)) => {
                observer.shutdown().await;
                Err(error)
            }
            Err(_) => {
                observer.shutdown().await;
                Err(worker_stopped_error())
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn ready_backends(&self, service: &str) -> Vec<String> {
        self.shared.ready_backends(service)
    }

    pub(crate) fn view(&self) -> EndpointSliceView {
        EndpointSliceView {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Cancels the worker, joins it and clears the retained view.
    ///
    /// The `JoinHandle` stays owned by `self` while the join is awaited. If
    /// this future is cancelled, `Drop` still sees the handle and aborts the
    /// worker instead of detaching it.
    pub(crate) async fn shutdown(mut self) {
        self.shared.close();
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
        if let Some(worker) = self.worker.as_mut() {
            let _ = worker.await;
        }
        self.worker = None;
        self.shared.clear();
    }
}

impl Drop for EndpointSliceObserver {
    fn drop(&mut self) {
        self.shared.close();
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
        if let Some(worker) = self.worker.take() {
            worker.abort();
        }
        self.shared.clear();
    }
}

fn worker_stopped_error() -> watcher::Error {
    watcher::Error::InitialListFailed(kube::Error::Service(Box::new(std::io::Error::other(
        "endpoint slice observer stopped before publishing the initial list",
    ))))
}

fn registration_error() -> watcher::Error {
    watcher::Error::InitialListFailed(kube::Error::Service(Box::new(std::io::Error::other(
        "namespace already has an endpoint slice observer",
    ))))
}

fn unsupported_client_error() -> watcher::Error {
    watcher::Error::InitialListFailed(kube::Error::Service(Box::new(std::io::Error::other(
        "observer recovery requires the explicit shared facade client",
    ))))
}

async fn run(
    shared: Arc<Shared>,
    client: Client,
    namespace: String,
    changed_service: Arc<dyn Fn(&str) + Send + Sync>,
    recovery: Arc<Notify>,
    mut cancel: oneshot::Receiver<()>,
    ready: oneshot::Sender<Result<(), watcher::Error>>,
) {
    let api: Api<EndpointSlice> = Api::namespaced(client, &namespace);
    let config = watcher::Config::default().labels(SERVICE_NAME_LABEL);
    let mut stream = Box::pin(watcher::watcher(api.clone(), config.clone()));
    let mut pending: Option<SliceMap> = None;
    let mut initialized = false;
    let mut backoff_index = 0u32;
    let mut ready = Some(ready);
    let mut resync = tokio::time::interval_at(
        tokio::time::Instant::now() + RESYNC_INTERVAL,
        RESYNC_INTERVAL,
    );
    resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            biased;
            _ = &mut cancel => break,
            _ = recovery.notified() => {
                // A fast empty stale-version watch was detected. Apply an owned
                // cancellable reconnect delay before restarting the native
                // watcher, so repeated fast-empty closes cannot flood
                // list/watch. The old complete view stays published until
                // InitDone; partial pending state is discarded.
                if initialized {
                    tokio::select! {
                        biased;
                        _ = &mut cancel => break,
                        _ = tokio::time::sleep(RECONNECT_BASE) => {}
                    }
                    pending = None;
                    backoff_index = 0;
                    stream = Box::pin(watcher::watcher(api.clone(), config.clone()));
                }
            }
            _ = resync.tick() => {
                if initialized && !shared.is_closed() {
                    for service in shared.services() {
                        changed_service(&service);
                    }
                }
            }
            item = stream.next() => {
                match item {
                    Some(Ok(event)) => {
                        backoff_index = 0;
                        match event {
                            watcher::Event::Init => {
                                // Start a fresh pending snapshot; a previous
                                // partial relist is discarded.
                                pending = Some(SliceMap::new());
                            }
                            watcher::Event::InitApply(slice) => {
                                if let Some((key, entry)) = project_slice(&slice, &namespace) {
                                    pending
                                        .get_or_insert_with(SliceMap::new)
                                        .insert(key, entry);
                                }
                            }
                            watcher::Event::InitDone => {
                                let new = pending.take().unwrap_or_default();
                                let services = shared.replace(new);
                                initialized = true;
                                if let Some(tx) = ready.take() {
                                    let _ = tx.send(Ok(()));
                                }
                                if !shared.is_closed() {
                                    for service in services {
                                        changed_service(&service);
                                    }
                                }
                            }
                            watcher::Event::Apply(slice) => {
                                if let Some((key, entry)) = project_slice(&slice, &namespace) {
                                    let new_service = entry.service.clone();
                                    let previous_service = shared.apply(key, entry);
                                    if !shared.is_closed() {
                                        // D25: a label move invalidates the old
                                        // service's view first, then reports the
                                        // new one. Same-service updates notify once.
                                        if let Some(previous) = previous_service.as_deref()
                                            && new_service.as_deref() != Some(previous)
                                        {
                                            changed_service(previous);
                                        }
                                        if let Some(new_service) = new_service.as_deref() {
                                            changed_service(new_service);
                                        }
                                    }
                                }
                            }
                            watcher::Event::Delete(slice) => {
                                let service = service_label(&slice);
                                if let Some(key) = slice_key(&slice, &namespace) {
                                    shared.delete(&key);
                                }
                                if let Some(service) = service
                                    && !shared.is_closed()
                                {
                                    changed_service(&service);
                                }
                            }
                        }
                    }
                    Some(Err(error)) => {
                        if !initialized {
                            // Startup listing failure: report it and release
                            // the worker/stream without publishing readiness.
                            if let Some(tx) = ready.take() {
                                let _ = tx.send(Err(error));
                            }
                            return;
                        }
                        // Native watcher recovery plus owned bounded backoff.
                        // Fabric8 uses a 1 s reconnect base capped at exponent 5
                        // and reconnects indefinitely; no busy loop.
                        let delay = reconnect_delay(backoff_index);
                        backoff_index = backoff_index.saturating_add(1);
                        tokio::select! {
                            biased;
                            _ = &mut cancel => break,
                            _ = recovery.notified() => {
                                tokio::select! {
                                    biased;
                                    _ = &mut cancel => break,
                                    _ = tokio::time::sleep(RECONNECT_BASE) => {}
                                }
                                pending = None;
                                backoff_index = 0;
                                stream = Box::pin(watcher::watcher(api.clone(), config.clone()));
                            }
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                    None => break,
                }
            }
        }
    }
}
