//! Test-only shared token-file Kubernetes client foundation.
//!
//! This module is compiled only under `cfg(test)`. It wraps a native kube
//! `Client` in a shared facade that, for explicit token-file authentication,
//! rebuilds the inner client from the same `Config` on a 401 and replays the
//! request once. It does not implement bootstrap discovery, inline kubeconfig
//! token reload, exec/OIDC, watch integration or a public capability.
//!
//! Fixed/non-file authentication uses the native client directly. For token-file
//! authentication, `Client::new` wraps the facade service in kube's bounded
//! 1024-message `Buffer` worker, while each native inner `Client` has its own
//! bounded `Buffer`. The facade therefore adds one buffer/worker over the
//! native client. Old inner clients are retained only while outstanding
//! requests/streams own them; there is no per-request task or unbounded client
//! list.

use kube::client::Body;
use kube::{Client, Config};
use std::sync::{Arc, Mutex};
use tower::service_fn;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

struct Current {
    generation: u64,
    client: Client,
}

struct State {
    config: Config,
    current: Mutex<Current>,
    refresh: tokio::sync::Mutex<()>,
    observer: Option<Arc<dyn Fn(u64) + Send + Sync>>,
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
        Self::build(config, None)
    }

    /// Test-only observer for published refresh generations.
    pub(crate) fn from_config_with_observer(
        config: Config,
        observer: Arc<dyn Fn(u64) + Send + Sync>,
    ) -> Result<Self, kube::Error> {
        Self::build(config, Some(observer))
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
    ) -> Result<Self, kube::Error> {
        let inner = Client::try_from(config.clone())?;
        if !effective_token_file(&config) {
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
        });

        let service_state = Arc::clone(&state);
        let service = service_fn(move |request: hyper::Request<Body>| {
            let state = Arc::clone(&service_state);
            async move { state.execute(request).await }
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
        let (parts, body) = request.into_parts();
        let replay_body = body.try_clone();
        let (generation, client) = self.snapshot();

        let response = client
            .send(hyper::Request::from_parts(parts.clone(), body))
            .await?;

        if response.status() != hyper::StatusCode::UNAUTHORIZED {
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
            .map_err(Into::into)
    }

    async fn refresh(&self, snapshot_generation: u64) -> Result<Client, BoxError> {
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
