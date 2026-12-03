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
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tower::service_fn;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Fabric8's default watch reconnect base (`Config.DEFAULT_WATCH_RECONNECT_INTERVAL`).
/// Used as a floor for native watcher reconnects after clean EOF. Fabric8 also
/// has a fast empty-watch stale-resourceVersion heuristic; this adapter does
/// not implement that heuristic or claim identical recovery behavior.
const WATCH_RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// Response body adapter for successful watch handshakes only. It forwards
/// frames unchanged and delays a clean EOF by the Java reconnect base. Errors
/// and non-watch bodies are passed through without added delay; an error frame
/// also disables the EOF delay so it cannot add a second wait after the
/// observer's own error backoff. Dropping the body cancels the pending delay.
/// This keeps kube-runtime's native watch protocol and does not collect the
/// stream or add another client buffer.
pub(crate) struct PacedWatchBody<B = Body> {
    inner: B,
    delay_eof: bool,
    eof_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    done: bool,
}

impl<B> PacedWatchBody<B> {
    pub(crate) fn new(inner: B, delay_eof: bool) -> Self {
        Self {
            inner,
            delay_eof,
            eof_sleep: None,
            done: false,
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
            Poll::Ready(Some(Err(error))) => {
                // Preserve the error and do not add an EOF delay after it.
                this.delay_eof = false;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) if this.delay_eof => {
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

async fn execute_with_watch_pacing(
    state: Arc<State>,
    request: hyper::Request<Body>,
) -> Result<hyper::Response<PacedWatchBody>, BoxError> {
    let watch_request = is_watch_request(&request);
    let response = state.execute(request).await?;
    let delay_eof = watch_request && response.status().is_success();
    let (parts, body) = response.into_parts();
    Ok(hyper::Response::from_parts(
        parts,
        PacedWatchBody::new(body, delay_eof),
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
