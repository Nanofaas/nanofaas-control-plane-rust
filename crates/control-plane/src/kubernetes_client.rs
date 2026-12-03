//! Test-only shared token-file Kubernetes client foundation.
//!
//! This module is compiled only under `cfg(test)`. It wraps a native kube
//! `Client` in a shared facade that, for explicit token-file authentication,
//! rebuilds the inner client from the same `Config` on a 401 and replays the
//! request once. It does not implement bootstrap discovery, inline kubeconfig
//! token reload, exec/OIDC or a public capability. It does implement a
//! test-only watch-only clean-EOF pacing adapter in the facade.
//!
//! Fixed/non-file authentication uses the native client directly unless the
//! management policy or explicit `for_watch` path selects the facade, in which
//! case the bounded Fabric8 retries or watch pacing apply without kube's native
//! retry. For token-file authentication, `Client::new` wraps the facade service
//! in kube's bounded
//! 1024-message `Buffer` worker, while each native inner `Client` has its own
//! bounded `Buffer`. The facade therefore adds one buffer/worker over the
//! native client. Old inner clients are retained only while outstanding
//! requests/streams own them; there is no per-request task or unbounded client
//! list.

use crate::kubernetes_retry::{
    MAX_MANAGEMENT_RETRIES, backoff, is_retryable_transport, retry_delay, should_retry_status,
};
use hyper::body::{Body as HttpBody, Bytes, Frame, SizeHint};
use k8s_openapi::jiff::Timestamp;
use kube::client::Body;
use kube::{Client, Config};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::Notify;
use tower::service_fn;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Fabric8's default watch reconnect base (`Config.DEFAULT_WATCH_RECONNECT_INTERVAL`).
/// Used as a floor for native watcher reconnects after clean EOF.
const WATCH_RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// Fabric8's `STALE_RV_CLOSE_THRESHOLD_NS`: a clean, message-free watch closing
/// before this age is treated as a stale resourceVersion and triggers a relist.
const STALE_WATCH_THRESHOLD: Duration = Duration::from_secs(2);

/// Distinguishes a client without a facade registry from a namespace that
/// already has an active observer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WatchRegistrationError {
    /// The client was built with the static-auth native bypass and has no
    /// facade registry.
    Unsupported,
    /// The namespace already has an active observer.
    Duplicate,
}

/// Observer-scoped registration for the fast-empty-watch recovery signal.
/// Dropping it removes the namespace entry only if its `Arc<Notify>` is still
/// the registered one. A replacement observer gets a distinct `Arc`, so an old
/// response cannot notify the replacement.
pub(crate) struct WatchObserverRegistration {
    state: Arc<State>,
    namespace: String,
    notify: Arc<Notify>,
}

impl WatchObserverRegistration {
    pub(crate) fn notify(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }
}

impl Drop for WatchObserverRegistration {
    fn drop(&mut self) {
        let mut registry = self
            .state
            .watch_registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if registry
            .get(&self.namespace)
            .is_some_and(|current| Arc::ptr_eq(current, &self.notify))
        {
            registry.remove(&self.namespace);
        }
    }
}

/// Response body adapter for successful watch handshakes only. It forwards
/// frames unchanged and delays a clean EOF by the Java reconnect base. Errors
/// and non-watch bodies are passed through without added delay; an error frame
/// also disables the EOF delay so it cannot add a second wait after the
/// observer's own error backoff. For a successful, versioned watch it detects
/// whether any message delimiter arrived and, on a clean message-free EOF before
/// the 2 s stale threshold, sends one bounded observer-scoped notification so
/// the owned loop can restart the native watcher and obtain a fresh list.
/// Dropping the body cancels the pending delay. This keeps kube-runtime's native
/// watch protocol and does not collect the stream, parse frames or add another
/// client buffer.
pub(crate) struct PacedWatchBody<B = Body> {
    inner: B,
    delay_eof: bool,
    eof_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    done: bool,
    notify: Option<Arc<Notify>>,
    started_at: tokio::time::Instant,
    has_message: bool,
}

impl<B> PacedWatchBody<B> {
    pub(crate) fn new(
        inner: B,
        delay_eof: bool,
        notify: Option<Arc<Notify>>,
        started_at: tokio::time::Instant,
    ) -> Self {
        Self {
            inner,
            delay_eof,
            eof_sleep: None,
            done: false,
            notify,
            started_at,
            has_message: false,
        }
    }
}

impl<B> HttpBody for PacedWatchBody<B>
where
    B: HttpBody<Data = Bytes, Error = kube::Error> + Unpin,
{
    type Data = Bytes;
    type Error = kube::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.as_mut().get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if let Some(sleep) = this.eof_sleep.as_mut() {
            return match sleep.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    this.eof_sleep = None;
                    this.done = true;
                    Poll::Ready(None)
                }
                Poll::Pending => Poll::Pending,
            };
        }
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if !this.has_message
                    && let Some(data) = frame.data_ref()
                {
                    // Detect a message delimiter only; never parse or retain a
                    // message. Bookmarks are data frames and count here too.
                    this.has_message = data.contains(&b'\n');
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                // Preserve the error and do not add an EOF delay or recovery
                // signal after it.
                this.delay_eof = false;
                this.notify = None;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) if this.delay_eof => {
                if !this.has_message && this.started_at.elapsed() < STALE_WATCH_THRESHOLD {
                    if let Some(notify) = this.notify.take() {
                        notify.notify_one();
                    }
                } else {
                    this.notify = None;
                }
                let mut sleep = Box::pin(tokio::time::sleep(WATCH_RECONNECT_DELAY));
                match sleep.as_mut().poll(cx) {
                    Poll::Ready(()) => {
                        this.done = true;
                        Poll::Ready(None)
                    }
                    Poll::Pending => {
                        this.eof_sleep = Some(sleep);
                        Poll::Pending
                    }
                }
            }
            Poll::Ready(None) => {
                this.notify = None;
                this.done = true;
                Poll::Ready(None)
            }
            other => other,
        }
    }

    fn size_hint(&self) -> SizeHint {
        if self.done {
            SizeHint::with_exact(0)
        } else if self.delay_eof {
            SizeHint::default()
        } else {
            self.inner.size_hint()
        }
    }

    fn is_end_stream(&self) -> bool {
        if self.done {
            true
        } else if self.delay_eof {
            false
        } else {
            self.inner.is_end_stream()
        }
    }
}

fn is_watch_request(request: &hyper::Request<Body>) -> bool {
    request
        .uri()
        .query()
        .is_some_and(|query| query.split('&').any(|pair| pair == "watch=true"))
}

fn has_watch_resource_version(request: &hyper::Request<Body>) -> bool {
    request.uri().query().is_some_and(|query| {
        query.split('&').any(|pair| {
            pair.strip_prefix("resourceVersion=")
                .is_some_and(|version| !version.is_empty())
        })
    })
}

/// Restricts the recovery attachment lookup to the actual EndpointSlice
/// resource route. Other namespaced watches on the same shared client still
/// receive generic EOF pacing but cannot trigger EndpointSlice recovery.
fn endpoint_slice_namespace(uri: &hyper::Uri) -> Option<&str> {
    let rest = uri
        .path()
        .strip_prefix("/apis/discovery.k8s.io/v1/namespaces/")?;
    let (namespace, resource) = rest.split_once('/')?;
    if namespace.is_empty() || resource != "endpointslices" {
        return None;
    }
    Some(namespace)
}

async fn execute_with_watch_pacing(
    state: Arc<State>,
    request: hyper::Request<Body>,
) -> Result<hyper::Response<PacedWatchBody>, BoxError> {
    let watch_request = is_watch_request(&request);
    let versioned = has_watch_resource_version(&request);
    let notify = if watch_request && versioned {
        endpoint_slice_namespace(request.uri()).and_then(|namespace| state.watch_notify(namespace))
    } else {
        None
    };
    // Age is measured from the watch request start, before awaiting headers.
    let started_at = tokio::time::Instant::now();
    let response = state.execute(request).await?;
    let success = response.status().is_success();
    let delay_eof = watch_request && success;
    let notify = if watch_request && versioned && success {
        notify
    } else {
        None
    };
    let (parts, body) = response.into_parts();
    Ok(hyper::Response::from_parts(
        parts,
        PacedWatchBody::new(body, delay_eof, notify, started_at),
    ))
}

struct Current {
    generation: u64,
    client: Client,
}

struct State {
    config: Config,
    current: Mutex<Current>,
    refresh: tokio::sync::Mutex<()>,
    observer: Option<Arc<dyn Fn(u64) + Send + Sync>>,
    management: bool,
    refresh_enabled: bool,
    watch_registry: Mutex<HashMap<String, Arc<Notify>>>,
}

impl State {
    fn watch_notify(&self, namespace: &str) -> Option<Arc<Notify>> {
        self.watch_registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(namespace)
            .cloned()
    }
}

/// Shared facade over a native kube client. Api clones created from `client()`
/// all observe the same refreshed inner client.
pub(crate) struct SharedTokenClient {
    client: Client,
    state: Option<Arc<State>>,
}

impl SharedTokenClient {
    /// Builds from an explicit `Config`. Never calls `infer`, `try_default` or
    /// any environment/home/service-account discovery.
    pub(crate) fn from_config(config: Config) -> Result<Self, kube::Error> {
        Self::build(config, None, false, false)
    }

    /// Test-only observer for published refresh generations.
    pub(crate) fn from_config_with_observer(
        config: Config,
        observer: Arc<dyn Fn(u64) + Send + Sync>,
    ) -> Result<Self, kube::Error> {
        Self::build(config, Some(observer), false, false)
    }

    /// Explicit private observer-enabled facade for watch pacing. Fixed
    /// credentials are preserved; the static-auth native bypass is
    /// intentionally not used so a watched client actually passes through the
    /// watch-only EOF adapter.
    pub(crate) fn for_watch(config: Config) -> Result<Self, kube::Error> {
        Self::build(config, None, false, true)
    }

    /// Java management retry policy: native kube retry is disabled inside this
    /// constructor only, and the facade applies the bounded Fabric8 policy.
    /// Watch handshakes through this client also use the watch-only EOF pacing.
    pub(crate) fn for_management(mut config: Config) -> Result<Self, kube::Error> {
        config.default_retry = false;
        Self::build(config, None, true, true)
    }

    /// Test-only management constructor with a refresh-generation observer.
    pub(crate) fn for_management_with_observer(
        mut config: Config,
        observer: Arc<dyn Fn(u64) + Send + Sync>,
    ) -> Result<Self, kube::Error> {
        config.default_retry = false;
        Self::build(config, Some(observer), true, true)
    }

    pub(crate) fn client(&self) -> Client {
        self.client.clone()
    }

    pub(crate) fn generation(&self) -> u64 {
        self.state.as_ref().map_or(1, |state| state.snapshot().0)
    }

    /// Registers one observer-scoped fast-empty-watch signal for a namespace.
    /// Duplicate observers for the same namespace are rejected. The returned
    /// guard removes the registration on Drop.
    pub(crate) fn register_watch_observer(
        &self,
        namespace: &str,
    ) -> Result<WatchObserverRegistration, WatchRegistrationError> {
        let Some(state) = self.state.as_ref() else {
            return Err(WatchRegistrationError::Unsupported);
        };
        let mut registry = state
            .watch_registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if registry.contains_key(namespace) {
            return Err(WatchRegistrationError::Duplicate);
        }
        let notify = Arc::new(Notify::new());
        registry.insert(namespace.to_string(), Arc::clone(&notify));
        Ok(WatchObserverRegistration {
            state: Arc::clone(state),
            namespace: namespace.to_string(),
            notify,
        })
    }

    pub(crate) fn watch_registration_count(&self) -> usize {
        self.state.as_ref().map_or(0, |state| {
            state
                .watch_registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len()
        })
    }

    fn build(
        config: Config,
        observer: Option<Arc<dyn Fn(u64) + Send + Sync>>,
        management: bool,
        force_facade: bool,
    ) -> Result<Self, kube::Error> {
        let inner = Client::try_from(config.clone())?;
        let refresh_enabled = effective_token_file(&config);
        if !refresh_enabled && !management && !force_facade {
            return Ok(Self {
                client: inner,
                state: None,
            });
        }
        let default_namespace = config.default_namespace.clone();
        let state = Arc::new(State {
            config,
            current: Mutex::new(Current {
                generation: 1,
                client: inner,
            }),
            refresh: tokio::sync::Mutex::new(()),
            observer,
            management,
            refresh_enabled,
            watch_registry: Mutex::new(HashMap::new()),
        });

        let service_state = Arc::clone(&state);
        let service = service_fn(move |request: hyper::Request<Body>| {
            let state = Arc::clone(&service_state);
            async move { execute_with_watch_pacing(state, request).await }
        });
        let client = Client::new(service, default_namespace);
        Ok(Self {
            client,
            state: Some(state),
        })
    }
}

impl State {
    fn snapshot(&self) -> (u64, Client) {
        let current = self
            .current
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        (current.generation, current.client.clone())
    }

    async fn execute(
        &self,
        request: hyper::Request<Body>,
    ) -> Result<hyper::Response<Body>, BoxError> {
        if self.management {
            self.execute_management(request).await
        } else {
            self.execute_once(request).await.map_err(Into::into)
        }
    }

    /// One attempt, including the single token-file 401 refresh and replay.
    async fn execute_once(
        &self,
        request: hyper::Request<Body>,
    ) -> Result<hyper::Response<Body>, kube::Error> {
        let (parts, body) = request.into_parts();
        let replay_body = body.try_clone();
        let (generation, client) = self.snapshot();

        let response = client
            .send(hyper::Request::from_parts(parts.clone(), body))
            .await?;

        if response.status() != hyper::StatusCode::UNAUTHORIZED || !self.refresh_enabled {
            return Ok(response);
        }

        // A non-cloneable body is returned without replay rather than being
        // collected into memory.
        let Some(replay_body) = replay_body else {
            return Ok(response);
        };

        drop(response);
        let refreshed = self.refresh(generation).await?;
        refreshed
            .send(hyper::Request::from_parts(parts, replay_body))
            .await
    }

    /// Fabric8's bounded management retry policy. Each attempt keeps the
    /// existing one-401 refresh behavior. Retries use the same request parts and
    /// bytes; a non-cloneable body is attempted once and never collected.
    async fn execute_management(
        &self,
        request: hyper::Request<Body>,
    ) -> Result<hyper::Response<Body>, BoxError> {
        let (parts, body) = request.into_parts();
        let replay_body = body.try_clone();
        let can_replay = replay_body.is_some();
        let mut original_body = Some(body);
        let mut retries = 0u32;

        loop {
            let attempt_body = match original_body.take() {
                Some(body) => body,
                None => {
                    let Some(replay_body) = &replay_body else {
                        unreachable!("retry requested without a replayable body");
                    };
                    replay_body
                        .try_clone()
                        .expect("a cloneable body remains cloneable")
                }
            };

            match self
                .execute_once(hyper::Request::from_parts(parts.clone(), attempt_body))
                .await
            {
                Ok(response) => {
                    if can_replay
                        && retries < MAX_MANAGEMENT_RETRIES
                        && should_retry_status(response.status())
                    {
                        let retry_after = response
                            .headers()
                            .get(hyper::header::RETRY_AFTER)
                            .and_then(|value| value.to_str().ok());
                        let delay = retry_delay(backoff(retries), retry_after, Timestamp::now());
                        // Release the failed response before waiting and
                        // replaying, as Fabric8 does.
                        drop(response);
                        tokio::time::sleep(delay).await;
                        retries += 1;
                        continue;
                    }
                    return Ok(response);
                }
                Err(error) => {
                    if can_replay
                        && retries < MAX_MANAGEMENT_RETRIES
                        && is_retryable_transport(&error)
                    {
                        tokio::time::sleep(backoff(retries)).await;
                        retries += 1;
                        continue;
                    }
                    return Err(error.into());
                }
            }
        }
    }

    async fn refresh(&self, snapshot_generation: u64) -> Result<Client, kube::Error> {
        let _guard = self.refresh.lock().await;

        // Another caller may have published a refresh while we waited.
        let (generation, client) = self.snapshot();
        if generation != snapshot_generation {
            return Ok(client);
        }

        // Rebuild from the same explicit Config to reread the token file. This
        // is synchronous credential/file work, not HTTP I/O, and publishes
        // nothing on failure.
        let rebuilt = Client::try_from(self.config.clone())?;
        let new_generation = generation + 1;

        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        current.generation = new_generation;
        current.client = rebuilt.clone();
        drop(current);

        if let Some(observer) = &self.observer {
            observer(new_generation);
        }
        Ok(rebuilt)
    }
}

/// Mirrors kube's `Auth::try_from` precedence: auth-provider first, then
/// Basic when both username and password are set, then inline token, then
/// token_file. Only an effective token_file selects the refresh adapter.
fn effective_token_file(config: &Config) -> bool {
    let auth = &config.auth_info;
    auth.token_file.is_some()
        && auth.token.is_none()
        && !(auth.username.is_some() && auth.password.is_some())
        && auth.auth_provider.is_none()
}
