//! Owned HTTP/1.1 pool for production EXTERNAL dispatch.
//!
//! Each destination keeps a bounded number of physical connections. An entry
//! owns its Hyper `SendRequest` and pinned `Connection` driver together, so no
//! per-connection driver task exists. Pending acquisitions are FIFO and bounded;
//! idle expiry and inactive-destination disposal run from a caller-owned
//! maintenance future.

use base64::Engine as _;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Poll;
use std::time::Duration;

use axum::body::Bytes;
use http_body_util::Full;
use hyper::Request;
use hyper::body::Incoming;
use hyper::client::conn::http1::{Connection, SendRequest};
use hyper_rustls::{ConfigBuilderExt, MaybeHttpsStream};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::ServerName;

/// Java's TLS handshake deadline. It starts only after TCP succeeds; DNS and
/// the per-address TCP attempts retain their own outer bounds.
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The inline driver owns either a plain or a TLS-protected stream. Reusing
/// `MaybeHttpsStream` keeps the plain and TLS paths in one protocol driver.
type PoolIo = MaybeHttpsStream<TokioIo<TcpStream>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Scheme {
    Http,
    Https,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DestinationKey {
    scheme: Scheme,
    host: String,
    port: u16,
}

impl DestinationKey {
    #[cfg(test)]
    pub(crate) fn scheme(&self) -> Scheme {
        self.scheme
    }

    #[cfg(test)]
    pub(crate) fn host(&self) -> &str {
        &self.host
    }

    #[cfg(test)]
    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    pub(crate) fn host_header(&self) -> String {
        match (self.scheme, self.port) {
            (Scheme::Http, 80) | (Scheme::Https, 443) => self.host.clone(),
            _ => format!("{}:{}", self.host, self.port),
        }
    }
}

/// Function-reference identity. Acquisition pools remain scheme-specific, but
/// lifecycle references and retirement group by normalized host and effective
/// port only, matching Java's address-based `disposeWhen` behavior.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ReferenceAddress {
    host: String,
    port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Endpoint {
    key: DestinationKey,
    path_and_query: String,
    /// `Authorization` supplied by URL userinfo, matching the pinned Reqwest
    /// 0.13.5 behavior: percent-decoded UTF-8 credentials become Basic auth and
    /// never appear in the origin-form target or Host header.
    authorization: Option<String>,
}

impl Endpoint {
    pub(crate) fn parse(endpoint: &str) -> Result<Self, PoolError> {
        let (url, key) = parse_destination(endpoint)?;
        let path_and_query = match url.query() {
            Some(query) => format!("{}?{}", url.path(), query),
            None => url.path().to_string(),
        };
        Ok(Self {
            key,
            path_and_query,
            authorization: url_basic_authorization(&url),
        })
    }

    pub(crate) fn key(&self) -> &DestinationKey {
        &self.key
    }

    pub(crate) fn path_and_query(&self) -> &str {
        &self.path_and_query
    }

    pub(crate) fn host_header(&self) -> String {
        self.key.host_header()
    }

    pub(crate) fn authorization(&self) -> Option<&str> {
        self.authorization.as_deref()
    }
}

fn parse_destination(endpoint: &str) -> Result<(url::Url, DestinationKey), PoolError> {
    let url =
        url::Url::parse(endpoint).map_err(|error| PoolError::InvalidUrl(error.to_string()))?;
    let scheme = match url.scheme() {
        "http" => Scheme::Http,
        "https" => Scheme::Https,
        other => return Err(PoolError::UnsupportedScheme(other.to_string())),
    };
    let host = match url.host() {
        Some(url::Host::Domain(domain)) => domain.to_string(),
        Some(url::Host::Ipv4(address)) => address.to_string(),
        Some(url::Host::Ipv6(address)) => format!("[{}]", address),
        None => return Err(PoolError::InvalidUrl("endpoint has no host".to_string())),
    };
    let port = url
        .port_or_known_default()
        .ok_or_else(|| PoolError::InvalidUrl("endpoint has no port".to_string()))?;
    Ok((url, DestinationKey { scheme, host, port }))
}

/// D14: references and connections use the same normalized HTTP destination.
fn endpoint_reference(endpoint: Option<&str>) -> Option<ReferenceAddress> {
    let (_, DestinationKey { host, port, .. }) = parse_destination(endpoint?).ok()?;
    Some(ReferenceAddress { host, port })
}

/// The locked Reqwest URL-userinfo behavior. A username that is not valid UTF-8
/// after percent decoding suppresses auth entirely; an invalid UTF-8 password is
/// discarded. Empty username with no valid password leaves the URL unchanged.
fn url_basic_authorization(url: &url::Url) -> Option<String> {
    let username = percent_decode_utf8(url.username())?;
    let password = url.password().and_then(percent_decode_utf8);
    if username.is_empty() && password.is_none() {
        return None;
    }
    let credentials = match password {
        Some(password) => format!("{username}:{password}"),
        None => format!("{username}:"),
    };
    Some(format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(credentials.as_bytes())
    ))
}

fn percent_decode_utf8(value: &str) -> Option<String> {
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .ok()
        .map(|decoded| decoded.into_owned())
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PoolConfig {
    pub(crate) max_connections: usize,
    pub(crate) pending_max: usize,
    pub(crate) acquire_timeout: Duration,
    /// Full TCP deadline applied independently to each sequential address
    /// attempt. DNS resolution stays outside it.
    pub(crate) connect_timeout: Duration,
}

/// One management-scrape snapshot of the CURRENT destination map. Retired
/// pools removed from the map are excluded even while an old borrowed lease
/// still owns physical IO; these sums are not a global physical-cap claim.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PoolGaugeSnapshot {
    pub(crate) destinations: usize,
    pub(crate) connections: usize,
    pub(crate) active_connections: usize,
    pub(crate) idle_connections: usize,
    pub(crate) pending_acquisitions: usize,
}

/// Private policy knobs for this slice. They are not exposed as configuration.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PoolPolicy {
    pub(crate) max_idle_time: Duration,
    pub(crate) max_life_time: Duration,
}

#[cfg(test)]
impl Default for PoolPolicy {
    fn default() -> Self {
        Self {
            max_idle_time: Duration::from_secs(30),
            max_life_time: Duration::ZERO,
        }
    }
}

/// Private maintenance cadence. The two schedules are independent fixed-delay
/// loops; zero schedule intervals are rejected rather than spinning.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MaintenancePolicy {
    pub(crate) eviction_interval: Duration,
    pub(crate) inactive_scan_interval: Duration,
    pub(crate) inactivity: Duration,
}

impl Default for MaintenancePolicy {
    fn default() -> Self {
        Self {
            eviction_interval: Duration::from_secs(5),
            inactive_scan_interval: Duration::from_secs(5),
            inactivity: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PoolError {
    InvalidUrl(String),
    UnsupportedScheme(String),
    TlsConfig(String),
    Tls(String),
    TlsHandshakeTimeout,
    InvalidMaintenanceInterval,
    Closed,
    #[cfg(any(
        test,
        feature = "k8s-deployment-provider",
        feature = "container-deployment-provider",
        feature = "containerd-backend",
        feature = "ordinary-offload-preview"
    ))]
    AdmissionRefused,
    PendingLimit,
    Timeout,
    Connect(String),
    Transport(String),
    Response(String),
    DriverClosed,
    UploadUnfinished,
}

impl fmt::Display for PoolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUrl(message) => write!(formatter, "invalid endpoint URL: {message}"),
            Self::UnsupportedScheme(scheme) => {
                write!(formatter, "unsupported endpoint scheme: {scheme}")
            }
            Self::TlsConfig(message) => write!(formatter, "TLS configuration failed: {message}"),
            Self::Tls(message) => write!(formatter, "TLS connection failed: {message}"),
            Self::TlsHandshakeTimeout => formatter.write_str("TLS handshake timed out"),
            Self::InvalidMaintenanceInterval => {
                formatter.write_str("maintenance interval must be positive")
            }
            Self::Closed => formatter.write_str("connection pool is closed"),
            #[cfg(any(
                test,
                feature = "k8s-deployment-provider",
                feature = "container-deployment-provider",
                feature = "containerd-backend",
                feature = "ordinary-offload-preview"
            ))]
            Self::AdmissionRefused => formatter.write_str("request admission refused"),
            Self::PendingLimit => formatter.write_str("pending acquire queue is full"),
            Self::Timeout => formatter.write_str("pending acquire timed out"),
            Self::Connect(message) => write!(formatter, "TCP connection failed: {message}"),
            Self::Transport(message) => write!(formatter, "HTTP transport failed: {message}"),
            Self::Response(message) => formatter.write_str(message),
            Self::DriverClosed => formatter.write_str("HTTP connection driver closed"),
            Self::UploadUnfinished => formatter.write_str("request upload did not finish"),
        }
    }
}

pub(crate) struct HttpPool {
    config: PoolConfig,
    policy: PoolPolicy,
    destinations: Mutex<HashMap<DestinationKey, Arc<DestinationPool>>>,
    /// Bounded by the function registry: one normalized host/port reference per
    /// function name. References never create destination pools or connections.
    references: Mutex<HashMap<String, ReferenceAddress>>,
    tls: Arc<TlsProvider>,
    shutdown: watch::Sender<bool>,
    closed: AtomicBool,
}

impl HttpPool {
    #[cfg(test)]
    pub(crate) fn new(config: PoolConfig) -> Arc<Self> {
        Self::new_with_policy(config, PoolPolicy::default())
    }

    pub(crate) fn new_with_policy(config: PoolConfig, policy: PoolPolicy) -> Arc<Self> {
        let (shutdown, _) = watch::channel(false);
        Arc::new(Self {
            config,
            policy,
            destinations: Mutex::new(HashMap::new()),
            references: Mutex::new(HashMap::new()),
            tls: TlsProvider::new(),
            shutdown,
            closed: AtomicBool::new(false),
        })
    }

    /// Applies one function's normalized HTTP/HTTPS address reference. A
    /// same-address update is idempotent because the map is keyed by name.
    /// A changed, removed or invalid address retires the previous address only
    /// when no other function references it. The reference map lock is held
    /// through destination removal so a replacement cannot be deleted by a
    /// stale retirement; idle IO is closed after both locks are released.
    pub(crate) fn set_reference(&self, name: &str, endpoint: Option<&str>) {
        let next = endpoint_reference(endpoint);
        let retired = {
            let mut references = self
                .references
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let previous = match next {
                Some(next) if references.get(name) == Some(&next) => return,
                Some(next) => references.insert(name.to_owned(), next),
                None => references.remove(name),
            };
            let retire =
                previous.filter(|previous| !references.values().any(|address| address == previous));
            retire
                .map(|address| self.take_destinations_at(&address))
                .unwrap_or_default()
        };
        for destination in retired {
            destination.close();
        }
    }

    /// Removes one function's reference and retires its address only when no
    /// remaining function references it.
    pub(crate) fn remove_reference(&self, name: &str) {
        self.set_reference(name, None);
    }

    /// Removes every CURRENT scheme-specific destination entry at one
    /// host/port under the map lock. The returned pools are closed by the
    /// caller after the reference and map locks are released; old borrowed
    /// leases continue to own their entries until release.
    fn take_destinations_at(&self, address: &ReferenceAddress) -> Vec<Arc<DestinationPool>> {
        let mut destinations = self
            .destinations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        destinations
            .extract_if(|key, _| key.host == address.host && key.port == address.port)
            .map(|(_, destination)| destination)
            .collect()
    }

    /// One explicit small snapshot for the management gauges. `connections`
    /// is allocated physical ownership, including connecting, closing and
    /// scan-owned entries. `active` is acquired leases, not allocated minus
    /// idle. `idle` includes entries temporarily owned by the idle scan.
    /// Retired map entries are absent even if an old lease still holds IO.
    pub(crate) fn gauge_snapshot(&self) -> PoolGaugeSnapshot {
        let destinations = self
            .destinations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut snapshot = PoolGaugeSnapshot {
            destinations: destinations.len(),
            ..PoolGaugeSnapshot::default()
        };
        for destination in destinations.values() {
            let state = destination
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            snapshot.connections += state.physical();
            snapshot.active_connections += state.active;
            snapshot.idle_connections += state.idle.len() + state.scanning;
            snapshot.pending_acquisitions += state.pending.len();
        }
        snapshot
    }

    /// Build a caller-owned maintenance future. It captures only a `Weak`
    /// pool reference across timer sleeps and upgrades it only for one
    /// synchronous scan. No worker is spawned here.
    pub(crate) fn maintenance(
        self: &Arc<Self>,
        policy: MaintenancePolicy,
    ) -> Result<impl Future<Output = ()> + Send + 'static, PoolError> {
        if policy.eviction_interval.is_zero() || policy.inactive_scan_interval.is_zero() {
            return Err(PoolError::InvalidMaintenanceInterval);
        }
        let weak = Arc::downgrade(self);
        let mut shutdown = self.shutdown.subscribe();
        let eviction_interval = policy.eviction_interval;
        let inactive_scan_interval = policy.inactive_scan_interval;
        let inactivity = policy.inactivity;
        Ok(async move {
            if *shutdown.borrow() || weak.upgrade().is_none() {
                return;
            }
            let mut eviction_next = Instant::now() + eviction_interval;
            let mut inactive_next = Instant::now() + inactive_scan_interval;
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep_until(eviction_next) => {
                        let Some(pool) = weak.upgrade() else { return; };
                        pool.evict_idle();
                        drop(pool);
                        if *shutdown.borrow() {
                            return;
                        }
                        eviction_next = Instant::now() + eviction_interval;
                    }
                    _ = tokio::time::sleep_until(inactive_next) => {
                        let Some(pool) = weak.upgrade() else { return; };
                        pool.scan_inactive(Instant::now(), inactivity);
                        drop(pool);
                        if *shutdown.borrow() {
                            return;
                        }
                        inactive_next = Instant::now() + inactive_scan_interval;
                    }
                }
            }
        })
    }

    pub(crate) async fn acquire(&self, endpoint: &str) -> Result<Lease, PoolError> {
        let endpoint = Endpoint::parse(endpoint)?;
        if self.closed.load(Ordering::SeqCst) {
            return Err(PoolError::Closed);
        }
        let pool = self.destination(endpoint.key())?;
        pool.acquire(endpoint).await
    }

    #[cfg(test)]
    pub(crate) fn sweep_idle(&self, key: &DestinationKey) {
        let destination = {
            let map = self
                .destinations
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.get(key).cloned()
        };
        if let Some(destination) = destination {
            destination.sweep_idle();
        }
    }

    /// One eviction pass: expiry plus one owned-driver poll per idle entry.
    /// Scans are synchronous; a concurrent acquisition can still queue while
    /// entries are outside the mutex, so the later grant path must accept
    /// healthy idle at the physical cap.
    fn evict_idle(&self) {
        let destinations: Vec<Arc<DestinationPool>> = {
            let map = self
                .destinations
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.values().cloned().collect()
        };
        for destination in destinations {
            destination.evict_idle();
        }
    }

    /// One inactive-pool scan. Empty is physical == 0 and pending == 0.
    /// A selected host+port retires every scheme pool in the snapshot at that
    /// address, but only if the current map entry is still the same Arc.
    fn scan_inactive(&self, now: Instant, inactivity: Duration) {
        let snapshot: Vec<(DestinationKey, Arc<DestinationPool>)> = {
            let map = self
                .destinations
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.iter()
                .map(|(key, destination)| (key.clone(), Arc::clone(destination)))
                .collect()
        };

        let mut retire_addresses: HashSet<(String, u16)> = HashSet::new();
        for (key, destination) in &snapshot {
            let mut state = destination
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let empty = state.physical() == 0 && state.pending.is_empty();
            if empty {
                if let Some(since) = state.empty_since {
                    if now.saturating_duration_since(since) >= inactivity {
                        retire_addresses.insert((key.host.clone(), key.port));
                    }
                } else {
                    state.empty_since = Some(now);
                }
            } else {
                state.empty_since = None;
            }
        }
        if retire_addresses.is_empty() {
            return;
        }

        let removed = self.remove_retired_snapshot(&snapshot, &retire_addresses);
        // Destroy idle IO and fail pending callers after releasing the map
        // lock. Borrowed active entries remain owned by their leases.
        for destination in removed {
            destination.close();
        }
    }

    fn remove_retired_snapshot(
        &self,
        snapshot: &[(DestinationKey, Arc<DestinationPool>)],
        retire_addresses: &HashSet<(String, u16)>,
    ) -> Vec<Arc<DestinationPool>> {
        let mut removed = Vec::new();
        let mut map = self
            .destinations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (key, original) in snapshot {
            if !retire_addresses.contains(&(key.host.clone(), key.port)) {
                continue;
            }
            let Some(current) = map.get(key) else {
                continue;
            };
            if Arc::ptr_eq(current, original) {
                removed.push(map.remove(key).expect("snapshot identity checked"));
            }
        }
        removed
    }

    pub(crate) fn close(&self) {
        self.shutdown.send_replace(true);
        self.closed.store(true, Ordering::SeqCst);
        let destinations: Vec<Arc<DestinationPool>> = {
            let map = self
                .destinations
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.values().cloned().collect()
        };
        for destination in destinations {
            destination.close();
        }
    }

    #[cfg(test)]
    pub(crate) fn destination_count(&self) -> usize {
        self.destinations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    #[cfg(test)]
    pub(crate) fn physical(&self, key: &DestinationKey) -> usize {
        self.with_state(key, DestinationState::physical)
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn active(&self, key: &DestinationKey) -> usize {
        self.with_state(key, |state| state.active).unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn idle(&self, key: &DestinationKey) -> usize {
        self.with_state(key, |state| state.idle.len() + state.scanning)
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn pending(&self, key: &DestinationKey) -> usize {
        self.with_state(key, |state| state.pending.len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn connecting(&self, key: &DestinationKey) -> usize {
        self.with_state(key, |state| state.connecting).unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn closing(&self, key: &DestinationKey) -> usize {
        self.with_state(key, |state| state.closing).unwrap_or(0)
    }

    fn destination(&self, key: &DestinationKey) -> Result<Arc<DestinationPool>, PoolError> {
        let mut map = self
            .destinations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // close() publishes closure before taking this same map lock. This
        // check fences creation even if acquire's optimistic check ran earlier.
        if self.closed.load(Ordering::SeqCst) {
            return Err(PoolError::Closed);
        }
        Ok(map
            .entry(key.clone())
            .or_insert_with(|| {
                Arc::new(DestinationPool::new(
                    key.clone(),
                    self.config,
                    self.policy,
                    Arc::clone(&self.tls),
                ))
            })
            .clone())
    }

    #[cfg(test)]
    fn with_state<T>(
        &self,
        key: &DestinationKey,
        read: impl FnOnce(&DestinationState) -> T,
    ) -> Option<T> {
        let map = self
            .destinations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let destination = map.get(key)?;
        let state = destination
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Some(read(&state))
    }
}

struct Entry {
    sender: SendRequest<Full<Bytes>>,
    driver: Pin<Box<Connection<PoolIo, Full<Bytes>>>>,
    created_at: Instant,
    idle_since: Option<Instant>,
    #[cfg(test)]
    drop_hook: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Entry {
    fn new(sender: SendRequest<Full<Bytes>>, driver: Connection<PoolIo, Full<Bytes>>) -> Self {
        Self {
            sender,
            driver: Box::pin(driver),
            created_at: Instant::now(),
            idle_since: None,
            #[cfg(test)]
            drop_hook: None,
        }
    }

    async fn poll_closed(&mut self) -> bool {
        let mut driver = self.driver.as_mut();
        std::future::poll_fn(|cx| match driver.as_mut().poll(cx) {
            Poll::Ready(_) => Poll::Ready(true),
            Poll::Pending => Poll::Ready(false),
        })
        .await
    }

    /// One synchronous readiness poll for an idle owned driver. A no-op waker
    /// is sufficient because this is a one-shot observation, not a driver task.
    fn poll_driver_once(&mut self) -> bool {
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        self.driver.as_mut().poll(&mut context).is_ready()
    }

    fn is_expired(&self, now: Instant, policy: &PoolPolicy) -> bool {
        let lifetime_expired = !policy.max_life_time.is_zero()
            && now.saturating_duration_since(self.created_at) >= policy.max_life_time;
        let idle_expired = self.idle_since.is_some_and(|idle_since| {
            !policy.max_idle_time.is_zero()
                && now.saturating_duration_since(idle_since) >= policy.max_idle_time
        });
        lifetime_expired || idle_expired
    }
}

#[cfg(test)]
impl Drop for Entry {
    fn drop(&mut self) {
        if let Some(hook) = self.drop_hook.take() {
            hook();
        }
    }
}

/// Lazily built, shared platform-verifier configuration. Construction errors
/// are cached and returned as `TlsConfig` rather than panicking.
struct TlsProvider {
    config: OnceLock<Result<Arc<rustls::ClientConfig>, String>>,
}

impl TlsProvider {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            config: OnceLock::new(),
        })
    }

    fn config(&self) -> Result<Arc<rustls::ClientConfig>, PoolError> {
        let config = self.config.get_or_init(|| {
            // Explicit provider/version selection avoids `ClientConfig::builder`
            // panicking when the process-default provider is ambiguous.
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .and_then(|builder| builder.try_with_platform_verifier())
            .map(|builder| Arc::new(builder.with_no_client_auth()))
            .map_err(|error| error.to_string())
        });
        config.clone().map_err(PoolError::TlsConfig)
    }
}

struct DestinationPool {
    key: DestinationKey,
    config: PoolConfig,
    policy: PoolPolicy,
    tls: Arc<TlsProvider>,
    state: Mutex<DestinationState>,
    next_waiter_id: AtomicU64,
}

struct DestinationState {
    active: usize,
    idle: VecDeque<Entry>,
    connecting: usize,
    closing: usize,
    scanning: usize,
    pending: VecDeque<PendingWaiter>,
    empty_since: Option<Instant>,
    closed: bool,
}

impl DestinationState {
    fn physical(&self) -> usize {
        self.active + self.idle.len() + self.connecting + self.closing + self.scanning
    }
}

struct PendingWaiter {
    id: u64,
    tx: oneshot::Sender<Result<Grant, PoolError>>,
}

enum Grant {
    Entry(GrantedEntry),
    Permit(ConnectPermit),
}

struct GrantedEntry {
    pool: Arc<DestinationPool>,
    entry: Option<Entry>,
}

impl GrantedEntry {
    fn into_entry(mut self) -> Entry {
        self.entry.take().expect("granted entry must be present")
    }
}

impl Drop for GrantedEntry {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            self.pool.close_active_entry(entry);
        }
    }
}

struct ConnectPermit {
    pool: Arc<DestinationPool>,
    used: bool,
}

impl Drop for ConnectPermit {
    fn drop(&mut self) {
        if self.used {
            return;
        }
        {
            let mut state = self
                .pool
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.connecting = state.connecting.saturating_sub(1);
        }
        self.pool.grant_waiters();
    }
}

struct PendingGuard {
    pool: Arc<DestinationPool>,
    id: u64,
    armed: bool,
}

impl PendingGuard {
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = self
            .pool
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(position) = state.pending.iter().position(|waiter| waiter.id == self.id) {
            state.pending.remove(position);
        }
    }
}

enum AcquireAction {
    Checkout(Entry),
    DiscardExpired(Vec<Entry>),
    Connect,
    Wait(u64, oneshot::Receiver<Result<Grant, PoolError>>),
}

enum ReleaseAction {
    Idle,
    Grant(PendingWaiter, GrantedEntry),
    Close(Entry),
}

impl DestinationPool {
    fn new(
        key: DestinationKey,
        config: PoolConfig,
        policy: PoolPolicy,
        tls: Arc<TlsProvider>,
    ) -> Self {
        Self {
            key,
            config,
            policy,
            tls,
            state: Mutex::new(DestinationState {
                active: 0,
                idle: VecDeque::new(),
                connecting: 0,
                closing: 0,
                scanning: 0,
                pending: VecDeque::new(),
                empty_since: None,
                closed: false,
            }),
            next_waiter_id: AtomicU64::new(1),
        }
    }

    #[cfg(test)]
    fn sweep_idle(self: &Arc<Self>) {
        let expired = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.take_expired_idle_locked(&mut state, Instant::now())
        };
        self.drop_expired(expired);
    }

    /// Background eviction equivalent: timestamp expiry plus one driver poll
    /// per idle entry. Entries stay physically charged in `scanning` while
    /// outside the mutex. Healthy entries are reinserted in their prior FIFO
    /// order and pending waiters are granted before the scan returns.
    fn evict_idle(self: &Arc<Self>) {
        let (expired, scanning) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // Only one batch may temporarily own idle entries. Serializing
            // scans preserves release order when multiple callers run a pass.
            if state.scanning > 0 {
                return;
            }
            let expired = self.take_expired_idle_locked(&mut state, Instant::now());
            let scanning: Vec<Entry> = state.idle.drain(..).collect();
            state.scanning += scanning.len();
            (expired, scanning)
        };
        let expired_count = expired.len();
        drop(expired);
        if expired_count > 0 {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.closing = state.closing.saturating_sub(expired_count);
        }
        if scanning.is_empty() {
            self.grant_waiters();
            return;
        }

        let mut healthy = Vec::new();
        let mut to_drop = Vec::new();
        for mut entry in scanning {
            if entry.poll_driver_once() || entry.is_expired(Instant::now(), &self.policy) {
                to_drop.push(entry);
            } else {
                healthy.push(entry);
            }
        }

        let total = healthy.len() + to_drop.len();
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.scanning = state.scanning.saturating_sub(total);
            if state.closed {
                state.closing += total;
                to_drop.extend(healthy);
            } else {
                state.closing += to_drop.len();
                // These entries were idle before any release that occurred
                // during the scan. Restore them ahead of those newer entries.
                for entry in healthy.into_iter().rev() {
                    state.idle.push_front(entry);
                }
            }
        }

        if !to_drop.is_empty() {
            let count = to_drop.len();
            drop(to_drop);
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.closing = state.closing.saturating_sub(count);
        }
        self.grant_waiters();
    }

    async fn acquire(self: &Arc<Self>, endpoint: Endpoint) -> Result<Lease, PoolError> {
        loop {
            let action = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.closed {
                    return Err(PoolError::Closed);
                }
                state.pending.retain(|waiter| !waiter.tx.is_closed());
                let expired = self.take_expired_idle_locked(&mut state, Instant::now());
                let can_acquire_directly = state.scanning == 0 && state.pending.is_empty();
                if !expired.is_empty() {
                    AcquireAction::DiscardExpired(expired)
                } else if can_acquire_directly && let Some(mut entry) = state.idle.pop_front() {
                    entry.idle_since = None;
                    state.active += 1;
                    AcquireAction::Checkout(entry)
                } else if can_acquire_directly && state.physical() < self.config.max_connections {
                    state.connecting += 1;
                    AcquireAction::Connect
                } else {
                    if state.pending.len() >= self.config.pending_max {
                        return Err(PoolError::PendingLimit);
                    }
                    let id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
                    let (tx, rx) = oneshot::channel();
                    state.pending.push_back(PendingWaiter { id, tx });
                    AcquireAction::Wait(id, rx)
                }
            };

            match action {
                AcquireAction::Checkout(mut entry) => {
                    if entry.poll_closed().await {
                        self.close_active_entry(entry);
                        continue;
                    }
                    // A long readiness poll can cross the lifetime boundary.
                    if entry.is_expired(Instant::now(), &self.policy) {
                        self.close_active_entry(entry);
                        continue;
                    }
                    return Ok(Lease::new(Arc::clone(self), endpoint, entry));
                }
                AcquireAction::DiscardExpired(expired) => {
                    self.drop_expired(expired);
                    continue;
                }
                AcquireAction::Connect => {
                    let permit = ConnectPermit {
                        pool: Arc::clone(self),
                        used: false,
                    };
                    return self.finish_connect(endpoint, permit).await;
                }
                AcquireAction::Wait(id, rx) => {
                    let guard = PendingGuard {
                        pool: Arc::clone(self),
                        id,
                        armed: true,
                    };
                    match tokio::time::timeout(self.config.acquire_timeout, rx).await {
                        Ok(Ok(Ok(Grant::Entry(granted)))) => {
                            guard.disarm();
                            let entry = granted.into_entry();
                            return Ok(Lease::new(Arc::clone(self), endpoint, entry));
                        }
                        Ok(Ok(Ok(Grant::Permit(permit)))) => {
                            guard.disarm();
                            return self.finish_connect(endpoint, permit).await;
                        }
                        Ok(Ok(Err(error))) => {
                            guard.disarm();
                            return Err(error);
                        }
                        Ok(Err(_)) => {
                            guard.disarm();
                            return Err(PoolError::Closed);
                        }
                        Err(_) => {
                            drop(guard);
                            return Err(PoolError::Timeout);
                        }
                    }
                }
            }
        }
    }

    async fn finish_connect(
        self: &Arc<Self>,
        endpoint: Endpoint,
        permit: ConnectPermit,
    ) -> Result<Lease, PoolError> {
        let pool = Arc::clone(&permit.pool);
        match connect(&self.key, &self.tls, permit, self.config.connect_timeout).await {
            Ok((entry, mut permit)) => {
                let mut state = pool
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.connecting = state.connecting.saturating_sub(1);
                state.active += 1;
                let closed = state.closed;
                drop(state);
                permit.used = true;
                if closed {
                    // Keep the new socket counted until its IO is dropped.
                    pool.close_active_entry(entry);
                    return Err(PoolError::Closed);
                }
                Ok(Lease::new(pool, endpoint, entry))
            }
            Err(error) => Err(error),
        }
    }

    fn close_active_entry(self: &Arc<Self>, entry: Entry) {
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.active = state.active.saturating_sub(1);
            state.closing += 1;
        }
        drop(entry);
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.closing = state.closing.saturating_sub(1);
        }
        self.grant_waiters();
    }

    fn release_reusable(self: &Arc<Self>, entry: Entry) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let now = Instant::now();
            let lifetime_expired = entry.is_expired(now, &self.policy);
            state.active = state.active.saturating_sub(1);
            if state.closed || lifetime_expired {
                state.closing += 1;
                ReleaseAction::Close(entry)
            } else if state.scanning == 0
                && let Some(waiter) = state.pending.pop_front()
            {
                let mut entry = entry;
                entry.idle_since = None;
                state.active += 1;
                ReleaseAction::Grant(
                    waiter,
                    GrantedEntry {
                        pool: Arc::clone(self),
                        entry: Some(entry),
                    },
                )
            } else {
                let mut entry = entry;
                entry.idle_since = Some(now);
                state.idle.push_back(entry);
                ReleaseAction::Idle
            }
        };

        match action {
            ReleaseAction::Idle => {}
            ReleaseAction::Grant(waiter, granted) => {
                send_grant(waiter, Grant::Entry(granted));
            }
            ReleaseAction::Close(entry) => {
                drop(entry);
                {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    state.closing = state.closing.saturating_sub(1);
                }
                self.grant_waiters();
            }
        }
    }

    fn take_expired_idle_locked(&self, state: &mut DestinationState, now: Instant) -> Vec<Entry> {
        let mut expired = Vec::new();
        // One rotation preserves FIFO without reallocating the healthy queue
        // on every acquisition. Only expired entries move to the drop list.
        for _ in 0..state.idle.len() {
            let entry = state.idle.pop_front().expect("original idle count");
            if entry.is_expired(now, &self.policy) {
                expired.push(entry);
            } else {
                state.idle.push_back(entry);
            }
        }
        state.closing += expired.len();
        expired
    }

    fn drop_expired(self: &Arc<Self>, expired: Vec<Entry>) {
        if expired.is_empty() {
            return;
        }
        let count = expired.len();
        drop(expired);
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.closing = state.closing.saturating_sub(count);
        }
        self.grant_waiters();
    }

    fn grant_waiters(self: &Arc<Self>) {
        loop {
            let (grants, expired) = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                self.take_grants_locked(&mut state)
            };
            self.send_grants(grants);
            if expired.is_empty() {
                return;
            }
            let count = expired.len();
            drop(expired);
            {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.closing = state.closing.saturating_sub(count);
            }
        }
    }

    fn close(self: &Arc<Self>) {
        let (idle, pending) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.closed {
                return;
            }
            state.closed = true;
            let idle = std::mem::take(&mut state.idle);
            let pending: Vec<PendingWaiter> = state.pending.drain(..).collect();
            state.closing += idle.len();
            (idle, pending)
        };
        let idle_count = idle.len();
        drop(idle);
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.closing = state.closing.saturating_sub(idle_count);
        }
        for waiter in pending {
            let _ = waiter.tx.send(Err(PoolError::Closed));
        }
    }

    fn is_closed(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .closed
    }

    fn take_grants_locked(
        self: &Arc<Self>,
        state: &mut DestinationState,
    ) -> (Vec<(PendingWaiter, Grant)>, Vec<Entry>) {
        let expired = self.take_expired_idle_locked(state, Instant::now());
        let mut grants = Vec::new();
        while !state.closed && state.scanning == 0 && !state.pending.is_empty() {
            let waiter = state.pending.pop_front().expect("checked pending");
            // A healthy idle entry can be granted at the physical cap: the
            // entry is already counted, and active+idle stays within the cap.
            if let Some(mut entry) = state.idle.pop_front() {
                entry.idle_since = None;
                state.active += 1;
                grants.push((
                    waiter,
                    Grant::Entry(GrantedEntry {
                        pool: Arc::clone(self),
                        entry: Some(entry),
                    }),
                ));
            } else if state.physical() < self.config.max_connections {
                state.connecting += 1;
                grants.push((
                    waiter,
                    Grant::Permit(ConnectPermit {
                        pool: Arc::clone(self),
                        used: false,
                    }),
                ));
            } else {
                state.pending.push_front(waiter);
                break;
            }
        }
        (grants, expired)
    }

    fn send_grants(&self, grants: Vec<(PendingWaiter, Grant)>) {
        for (waiter, grant) in grants {
            send_grant(waiter, grant);
        }
    }
}

fn send_grant(waiter: PendingWaiter, grant: Grant) {
    if let Err(value) = waiter.tx.send(Ok(grant))
        && let Ok(grant) = value
    {
        drop(grant);
    }
}

pub(crate) struct Lease {
    pool: Arc<DestinationPool>,
    endpoint: Endpoint,
    entry: Option<Entry>,
    reusable: bool,
    upload_finished: bool,
}

/// The request body owner whose drop is the production upload-completion
/// witness. `Bytes::from_owner` keeps the canonical allocation and sets the
/// flag only when Hyper releases the actual body, including after an early
/// response closes the connection.
struct TrackedBytes {
    bytes: Bytes,
    finished: Arc<AtomicBool>,
}

impl AsRef<[u8]> for TrackedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for TrackedBytes {
    fn drop(&mut self) {
        self.finished.store(true, Ordering::SeqCst);
    }
}

impl Lease {
    fn new(pool: Arc<DestinationPool>, endpoint: Endpoint, entry: Entry) -> Self {
        Self {
            pool,
            endpoint,
            entry: Some(entry),
            reusable: false,
            upload_finished: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn key(&self) -> &DestinationKey {
        self.endpoint.key()
    }

    pub(crate) fn path_and_query(&self) -> &str {
        self.endpoint.path_and_query()
    }

    pub(crate) fn host_header(&self) -> String {
        self.endpoint.host_header()
    }

    pub(crate) fn authorization(&self) -> Option<&str> {
        self.endpoint.authorization()
    }

    /// Sends one request with the canonical body moved into a tracked
    /// `Full<Bytes>`. The upload witness is coupled to the body's actual owner
    /// rather than set optimistically by the caller.
    #[cfg(test)]
    pub(crate) async fn exchange<F, Fut, T>(
        &mut self,
        request: Request<Bytes>,
        handler: F,
    ) -> Result<T, PoolError>
    where
        F: FnOnce(hyper::Response<Incoming>) -> Fut,
        Fut: Future<Output = Result<T, PoolError>>,
    {
        self.exchange_if(request, || Ok(()), handler).await
    }

    /// Check admission after connection readiness, immediately before submitting
    /// the request to Hyper. A withdrawn reservation must send no HTTP bytes.
    pub(crate) async fn exchange_if<F, Fut, T>(
        &mut self,
        request: Request<Bytes>,
        before_send: impl FnOnce() -> Result<(), PoolError>,
        handler: F,
    ) -> Result<T, PoolError>
    where
        F: FnOnce(hyper::Response<Incoming>) -> Fut,
        Fut: Future<Output = Result<T, PoolError>>,
    {
        // Cancellation must not leave the success state of an earlier exchange.
        self.reusable = false;
        self.upload_finished = false;
        let upload_finished = Arc::new(AtomicBool::new(false));
        let (parts, body) = request.into_parts();
        let request = Request::from_parts(
            parts,
            Full::new(Bytes::from_owner(TrackedBytes {
                bytes: body,
                finished: Arc::clone(&upload_finished),
            })),
        );
        let mut driver_finished = false;
        let result = {
            let entry = self.entry.as_mut().ok_or(PoolError::Closed)?;
            let sender = &mut entry.sender;
            let driver = entry.driver.as_mut();
            let exchange = async {
                sender
                    .ready()
                    .await
                    .map_err(|error| PoolError::Transport(error.to_string()))?;
                before_send()?;
                let response = sender
                    .send_request(request)
                    .await
                    .map_err(|error| PoolError::Transport(error.to_string()))?;
                handler(response).await
            };
            tokio::pin!(exchange);
            tokio::select! {
                biased;
                result = &mut exchange => result,
                done = driver => {
                    driver_finished = true;
                    let _ = done;
                    // The peer may close after writing a complete response.
                    // Give the buffered exchange one more poll before treating
                    // driver completion as fatal.
                    tokio::select! {
                        biased;
                        result = &mut exchange => result,
                        _ = tokio::time::sleep(Duration::ZERO) => Err(PoolError::DriverClosed),
                    }
                }
            }
        };
        self.upload_finished = upload_finished.load(Ordering::SeqCst);
        if result.is_ok() && self.upload_finished && !driver_finished {
            let entry = self.entry.as_mut().expect("exchange retains its entry");
            // The handler may abandon Incoming. Advance Hyper after the handler
            // returns so it observes that cancellation or completed body, then
            // require readiness in both protocol directions. Never wait here:
            // an early response may come from a peer that refuses the upload.
            self.reusable = std::future::poll_fn(|cx| {
                if entry.driver.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(false);
                }
                Poll::Ready(entry.sender.is_ready())
            })
            .await;
        }
        result
    }

    #[cfg(test)]
    pub(crate) fn upload_finished(&self) -> bool {
        self.upload_finished
    }

    pub(crate) fn release(mut self) -> Result<(), PoolError> {
        let Some(entry) = self.entry.take() else {
            return Ok(());
        };
        let reusable = self.reusable && self.upload_finished;
        let closed = self.pool.is_closed();
        if reusable && !closed {
            self.pool.release_reusable(entry);
            Ok(())
        } else {
            self.pool.close_active_entry(entry);
            if closed {
                Err(PoolError::Closed)
            } else if !self.upload_finished {
                Err(PoolError::UploadUnfinished)
            } else {
                // A completed response can validly close its connection. The
                // answer remains successful even though the socket isn't reused.
                Ok(())
            }
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            self.pool.close_active_entry(entry);
        }
    }
}

async fn connect_addresses(
    addresses: impl IntoIterator<Item = std::net::SocketAddr>,
    timeout: Duration,
) -> Result<TcpStream, PoolError> {
    connect_addresses_with(addresses, timeout, TcpStream::connect).await
}

/// Shared sequential-address loop. The connector is injectable so tests can
/// deterministically observe that the configured deadline applies in full to
/// every address instead of being divided across the resolver's results.
async fn connect_addresses_with<F, Fut>(
    addresses: impl IntoIterator<Item = std::net::SocketAddr>,
    timeout: Duration,
    mut connector: F,
) -> Result<TcpStream, PoolError>
where
    F: FnMut(std::net::SocketAddr) -> Fut,
    Fut: Future<Output = std::io::Result<TcpStream>>,
{
    let mut last_error = "DNS returned no addresses".to_string();
    // One allocation owns at most one connecting socket. Java retries addresses
    // sequentially with the complete TCP timeout for each, not a divided budget.
    for address in addresses {
        match tokio::time::timeout(timeout, connector(address)).await {
            Ok(Ok(stream)) => {
                stream
                    .set_nodelay(true)
                    .map_err(|error| PoolError::Connect(error.to_string()))?;
                return Ok(stream);
            }
            Ok(Err(error)) => last_error = error.to_string(),
            Err(_) => last_error = format!("TCP connection to {address} timed out"),
        }
    }
    Err(PoolError::Connect(last_error))
}

async fn connect(
    key: &DestinationKey,
    tls: &TlsProvider,
    permit: ConnectPermit,
    connect_timeout: Duration,
) -> Result<(Entry, ConnectPermit), PoolError> {
    // The permit remains attached to this attempt until its IO is dropped.
    // It is returned only after a successful handshake for conversion to active.
    // This local is declared before IO, so cancellation drops IO first.
    let permit = permit;

    // URL stores IPv6 hosts with brackets; lookup_host expects the IP literal.
    let host = key
        .host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(&key.host);
    let addresses = tokio::net::lookup_host((host, key.port))
        .await
        .map_err(|error| PoolError::Connect(error.to_string()))?;
    let stream = connect_addresses(addresses, connect_timeout).await?;

    let io = match key.scheme {
        Scheme::Http => MaybeHttpsStream::Http(TokioIo::new(stream)),
        Scheme::Https => {
            let config = match tls.config() {
                Ok(config) => config,
                Err(error) => {
                    // Drop the TCP IO before releasing the connecting slot.
                    drop(stream);
                    return Err(error);
                }
            };
            let server_name = match ServerName::try_from(host.to_owned()) {
                Ok(server_name) => server_name,
                Err(error) => {
                    drop(stream);
                    return Err(PoolError::Tls(format!(
                        "invalid TLS server name {host}: {error}"
                    )));
                }
            };
            let connector = TlsConnector::from(config);
            // MaybeHttpsStream expects TlsStream<TokioIo<T>>; the outer TokioIo
            // is the driver-facing IO type, matching hyper-rustls's own connector.
            let handshake = connector.connect(server_name, TokioIo::new(TokioIo::new(stream)));
            let tls_stream = match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, handshake).await {
                Ok(Ok(tls_stream)) => tls_stream,
                Ok(Err(error)) => return Err(PoolError::Tls(error.to_string())),
                Err(_) => return Err(PoolError::TlsHandshakeTimeout),
            };
            MaybeHttpsStream::Https(TokioIo::new(tls_stream))
        }
    };

    let (sender, driver) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|error| PoolError::Connect(error.to_string()))?;
    Ok((Entry::new(sender, driver), permit))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_pool_fixture::{Fixture, Mode};
    use http_body_util::BodyExt;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::watch;

    struct Payload {
        bytes: Box<[u8]>,
        dropped: Arc<AtomicBool>,
        physical_at_drop: Option<(Arc<HttpPool>, DestinationKey, Arc<AtomicUsize>)>,
    }

    impl AsRef<[u8]> for Payload {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for Payload {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
            if let Some((pool, key, physical)) = &self.physical_at_drop {
                physical.store(pool.physical(key), Ordering::SeqCst);
            }
        }
    }

    fn tracked_bytes(
        bytes: Vec<u8>,
        dropped: Arc<AtomicBool>,
        physical_at_drop: Option<(Arc<HttpPool>, DestinationKey, Arc<AtomicUsize>)>,
    ) -> Bytes {
        Bytes::from_owner(Payload {
            bytes: bytes.into_boxed_slice(),
            dropped,
            physical_at_drop,
        })
    }

    fn tracked_body(
        size: usize,
        dropped: Arc<AtomicBool>,
        physical_at_drop: Option<(Arc<HttpPool>, DestinationKey, Arc<AtomicUsize>)>,
    ) -> Bytes {
        tracked_bytes(vec![b'x'; size], dropped, physical_at_drop)
    }

    fn pool(max_connections: usize, pending_max: usize, acquire_timeout_ms: u64) -> Arc<HttpPool> {
        HttpPool::new(PoolConfig {
            max_connections,
            pending_max,
            acquire_timeout: Duration::from_millis(acquire_timeout_ms),
            connect_timeout: Duration::from_secs(5),
        })
    }

    fn pool_with_policy(
        max_connections: usize,
        pending_max: usize,
        acquire_timeout_ms: u64,
        max_idle_ms: u64,
        max_life_ms: u64,
    ) -> Arc<HttpPool> {
        HttpPool::new_with_policy(
            PoolConfig {
                max_connections,
                pending_max,
                acquire_timeout: Duration::from_millis(acquire_timeout_ms),
                connect_timeout: Duration::from_secs(5),
            },
            PoolPolicy {
                max_idle_time: Duration::from_millis(max_idle_ms),
                max_life_time: Duration::from_millis(max_life_ms),
            },
        )
    }

    fn set_front_idle_drop_hook(
        pool: &HttpPool,
        key: &DestinationKey,
        hook: Arc<dyn Fn() + Send + Sync>,
    ) {
        let map = pool
            .destinations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let destination = map.get(key).expect("destination must exist");
        let mut state = destination
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .idle
            .get_mut(0)
            .expect("an idle entry must exist")
            .drop_hook = Some(hook);
    }

    fn build_request(lease: &Lease, body: Bytes) -> Request<Bytes> {
        Request::builder()
            .method("POST")
            .uri(lease.path_and_query())
            .header("host", lease.host_header())
            .body(body)
            .expect("valid request")
    }

    fn build_json_request(lease: &Lease, body: Bytes) -> Request<Bytes> {
        Request::builder()
            .method("POST")
            .uri(lease.path_and_query())
            .header("host", lease.host_header())
            .header("content-type", "application/json")
            .body(body)
            .expect("valid request")
    }

    async fn collect_response(
        response: hyper::Response<Incoming>,
    ) -> Result<(u16, Vec<u8>), PoolError> {
        let status = response.status().as_u16();
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|error| PoolError::Transport(error.to_string()))?
            .to_bytes()
            .to_vec();
        Ok((status, body))
    }

    async fn exchange_ok(
        lease: &mut Lease,
        body: Bytes,
        witness: Arc<AtomicBool>,
    ) -> (u16, Vec<u8>) {
        let request = build_request(lease, body);
        let result = lease
            .exchange(request, collect_response)
            .await
            .expect("exchange must succeed");
        assert!(
            witness.load(Ordering::SeqCst),
            "the request payload must be released after a completed exchange"
        );
        result
    }

    async fn wait_path(fixture: &Fixture, path: &str) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if fixture.paths().iter().any(|seen| seen == path) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("fixture must receive the request");
    }

    async fn wait_eofs(fixture: &Fixture, count: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if fixture.eofs() >= count {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("fixture must observe peer EOF");
    }

    async fn poll_pending<F>(future: &mut F)
    where
        F: Future + Unpin,
    {
        tokio::select! {
            _ = future => panic!("pending acquire unexpectedly completed"),
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
    }

    async fn wait_closes(fixture: &Fixture, count: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if fixture.closes() >= count {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("fixture must close the connection");
    }

    async fn wait_path_yield(fixture: &Fixture, path: &str) {
        for _ in 0..10_000 {
            if fixture.paths().iter().any(|seen| seen == path) {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("fixture must receive the request without advancing time");
    }

    async fn wait_eofs_yield(fixture: &Fixture, count: usize) {
        for _ in 0..10_000 {
            if fixture.eofs() >= count {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("fixture must observe peer EOF without advancing time");
    }

    async fn poll_pending_yield<F>(future: &mut F)
    where
        F: Future + Unpin,
    {
        for _ in 0..100 {
            tokio::select! {
                biased;
                _ = &mut *future => panic!("pending acquire unexpectedly completed"),
                _ = tokio::task::yield_now() => {}
            }
        }
    }

    async fn wait_closes_yield(fixture: &Fixture, count: usize) {
        for _ in 0..10_000 {
            if fixture.closes() >= count {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("fixture must close the connection without advancing time");
    }

    async fn yield_pool_tasks() {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }

    // A paused Tokio clock auto-advances to the next deadline while the runtime
    // is idle, even when a real loopback socket is about to become ready.
    // Keep auto-advance inhibited until the sender drops. Explicit advance()
    // still drives expiry, and the wall-clock bound lets a stuck test time out.
    fn manual_clock() -> std::sync::mpsc::Sender<()> {
        let (tx, rx) = std::sync::mpsc::channel();
        tokio::task::spawn_blocking(move || {
            let _ = rx.recv_timeout(Duration::from_secs(10));
        });
        tx
    }

    async fn advance_and_yield(duration: Duration) {
        tokio::time::advance(duration).await;
        yield_pool_tasks().await;
    }

    fn maintenance_policy(
        eviction_ms: u64,
        inactive_scan_ms: u64,
        inactivity_ms: u64,
    ) -> MaintenancePolicy {
        MaintenancePolicy {
            eviction_interval: Duration::from_millis(eviction_ms),
            inactive_scan_interval: Duration::from_millis(inactive_scan_ms),
            inactivity: Duration::from_millis(inactivity_ms),
        }
    }

    #[test]
    fn destination_key_normalizes_and_separates() {
        let endpoint = Endpoint::parse("http://EXAMPLE.com/a/b?x=1").unwrap();
        assert_eq!(endpoint.key().scheme(), Scheme::Http);
        assert_eq!(endpoint.key().host(), "example.com");
        assert_eq!(endpoint.key().port(), 80);
        assert_eq!(endpoint.path_and_query(), "/a/b?x=1");

        let idn = Endpoint::parse("http://bücher.example:8080/").unwrap();
        assert_eq!(idn.key().host(), "xn--bcher-kva.example");
        assert_eq!(idn.key().port(), 8080);

        let https = Endpoint::parse("https://example.com/").unwrap();
        assert_eq!(https.key().scheme(), Scheme::Https);
        assert_eq!(https.key().port(), 443);

        let ipv6 = Endpoint::parse("http://[::1]:8080/").unwrap();
        assert_eq!(ipv6.key().host(), "[::1]");
        assert_eq!(ipv6.key().host_header(), "[::1]:8080");

        let http_same_port = Endpoint::parse("http://host:8080/").unwrap();
        let https_same_port = Endpoint::parse("https://host:8080/").unwrap();
        assert_ne!(http_same_port.key(), https_same_port.key());

        let credentials = Endpoint::parse("http://us%65r:p%61ss@example.com/path?q=1").unwrap();
        assert_eq!(credentials.path_and_query(), "/path?q=1");
        assert_eq!(credentials.host_header(), "example.com");
        assert_eq!(credentials.authorization(), Some("Basic dXNlcjpwYXNz"));
        assert_eq!(
            Endpoint::parse("http://example.com/")
                .unwrap()
                .authorization(),
            None
        );

        assert!(matches!(
            Endpoint::parse("ftp://example.com/"),
            Err(PoolError::UnsupportedScheme(_))
        ));
    }

    #[tokio::test]
    async fn https_peer_eof_is_a_tls_error_without_leaking_a_slot() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        });
        let pool = pool(1, 1, 1_000);
        let endpoint = format!("https://{address}/");
        let key = Endpoint::parse(&endpoint).unwrap().key().clone();

        let error = pool
            .acquire(&endpoint)
            .await
            .err()
            .expect("TLS handshake must fail");
        assert!(matches!(error, PoolError::Tls(_)), "unexpected {error:?}");
        assert_eq!(pool.physical(&key), 0);
        assert_eq!(pool.connecting(&key), 0);
        assert_eq!(pool.pending(&key), 0);
        accept.await.unwrap();
        pool.close();
        assert_eq!(pool.physical(&key), 0);
    }

    #[tokio::test]
    async fn sequential_requests_reuse_one_socket() {
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool(1, 1, 1_000);
        let mut key = None;
        for path in ["/one", "/two"] {
            let mut lease = pool.acquire(&fixture.url(path)).await.unwrap();
            key = Some(lease.key().clone());
            let dropped = Arc::new(AtomicBool::new(false));
            let body = tracked_body(0, Arc::clone(&dropped), None);
            let (status, output) = exchange_ok(&mut lease, body, dropped.clone()).await;
            assert_eq!(status, 200);
            assert_eq!(output, b"ok");
            assert!(dropped.load(Ordering::SeqCst));
            lease.release().unwrap();
        }
        let key = key.unwrap();
        assert_eq!(fixture.accepts(), 1);
        assert_eq!(pool.physical(&key), 1);
        assert_eq!(pool.idle(&key), 1);
        assert_eq!(pool.pending(&key), 0);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn cap_one_held_response_queues_then_reuses_socket() {
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool(1, 1, 1_000);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let first_dropped = Arc::new(AtomicBool::new(false));
        let first_request =
            build_request(&first, tracked_body(0, Arc::clone(&first_dropped), None));
        let first_task = tokio::spawn(async move {
            let result = first.exchange(first_request, collect_response).await;
            assert!(
                first_dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (first, result)
        });
        wait_path(&fixture, "/first").await;

        let second_url = fixture.url("/second");
        let mut second = Box::pin(pool.acquire(&second_url));
        poll_pending(&mut second).await;
        assert_eq!(pool.active(&key), 1);
        assert_eq!(pool.pending(&key), 1);
        assert_eq!(fixture.accepts(), 1);

        release_tx.send(true).unwrap();
        let (first_lease, first_result) = first_task.await.unwrap();
        first_result.unwrap();
        first_lease.release().unwrap();

        let mut second_lease = second.await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        let (status, output) = exchange_ok(&mut second_lease, body, dropped.clone()).await;
        assert_eq!(status, 200);
        assert_eq!(output, b"ok");
        assert!(dropped.load(Ordering::SeqCst));
        second_lease.release().unwrap();

        assert_eq!(fixture.accepts(), 1);
        assert_eq!(pool.idle(&key), 1);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn pending_limit_rejects_third_without_connecting() {
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool(1, 1, 1_000);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let first_dropped = Arc::new(AtomicBool::new(false));
        let first_request =
            build_request(&first, tracked_body(0, Arc::clone(&first_dropped), None));
        let first_task = tokio::spawn(async move {
            let result = first.exchange(first_request, collect_response).await;
            assert!(
                first_dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (first, result)
        });
        wait_path(&fixture, "/first").await;

        let second_url = fixture.url("/second");
        let mut second = Box::pin(pool.acquire(&second_url));
        poll_pending(&mut second).await;
        assert_eq!(pool.pending(&key), 1);

        assert!(matches!(
            pool.acquire(&fixture.url("/third")).await,
            Err(PoolError::PendingLimit)
        ));
        assert_eq!(fixture.accepts(), 1);

        release_tx.send(true).unwrap();
        let (first_lease, first_result) = first_task.await.unwrap();
        first_result.unwrap();
        first_lease.release().unwrap();
        drop(second);
        assert_eq!(pool.pending(&key), 0);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn pending_timeout_removes_queue_entry() {
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool(1, 1, 50);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let first_dropped = Arc::new(AtomicBool::new(false));
        let first_request =
            build_request(&first, tracked_body(0, Arc::clone(&first_dropped), None));
        let first_task = tokio::spawn(async move {
            let result = first.exchange(first_request, collect_response).await;
            assert!(
                first_dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (first, result)
        });
        wait_path(&fixture, "/first").await;

        assert!(matches!(
            pool.acquire(&fixture.url("/second")).await,
            Err(PoolError::Timeout)
        ));
        assert_eq!(pool.pending(&key), 0);

        release_tx.send(true).unwrap();
        let (first_lease, first_result) = first_task.await.unwrap();
        first_result.unwrap();
        first_lease.release().unwrap();

        let mut third = pool.acquire(&fixture.url("/third")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut third, body, dropped).await;
        third.release().unwrap();
        assert_eq!(fixture.accepts(), 1);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn pending_cancellation_removes_queue_entry() {
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool(1, 1, 1_000);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let first_dropped = Arc::new(AtomicBool::new(false));
        let first_request =
            build_request(&first, tracked_body(0, Arc::clone(&first_dropped), None));
        let first_task = tokio::spawn(async move {
            let result = first.exchange(first_request, collect_response).await;
            assert!(
                first_dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (first, result)
        });
        wait_path(&fixture, "/first").await;

        let second_url = fixture.url("/second");
        let second = pool.acquire(&second_url);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), second)
                .await
                .is_err()
        );
        assert_eq!(pool.pending(&key), 0);

        release_tx.send(true).unwrap();
        let (first_lease, first_result) = first_task.await.unwrap();
        first_result.unwrap();
        first_lease.release().unwrap();

        let mut third = pool.acquire(&fixture.url("/third")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut third, body, dropped).await;
        third.release().unwrap();
        assert_eq!(fixture.accepts(), 1);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn fifo_prevents_newcomer_stealing() {
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool(1, 2, 1_000);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let first_dropped = Arc::new(AtomicBool::new(false));
        let first_request =
            build_request(&first, tracked_body(0, Arc::clone(&first_dropped), None));
        let first_task = tokio::spawn(async move {
            let result = first.exchange(first_request, collect_response).await;
            assert!(
                first_dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (first, result)
        });
        wait_path(&fixture, "/first").await;

        let second_url = fixture.url("/second");
        let third_url = fixture.url("/third");
        let mut second = Box::pin(pool.acquire(&second_url));
        let mut third = Box::pin(pool.acquire(&third_url));
        poll_pending(&mut second).await;
        poll_pending(&mut third).await;
        assert_eq!(pool.pending(&key), 2);

        release_tx.send(true).unwrap();
        let (first_lease, first_result) = first_task.await.unwrap();
        first_result.unwrap();
        first_lease.release().unwrap();

        let mut second_lease = second.await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut second_lease, body, dropped).await;
        assert_eq!(pool.pending(&key), 1);
        second_lease.release().unwrap();

        let mut third_lease = third.await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut third_lease, body, dropped).await;
        third_lease.release().unwrap();

        assert_eq!(fixture.accepts(), 1);
        assert_eq!(fixture.paths(), vec!["/first", "/second", "/third"]);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn grant_then_receiver_drop_reclaims_slot() {
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool(1, 1, 1_000);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let first_dropped = Arc::new(AtomicBool::new(false));
        let first_request =
            build_request(&first, tracked_body(0, Arc::clone(&first_dropped), None));
        let first_task = tokio::spawn(async move {
            let result = first.exchange(first_request, collect_response).await;
            assert!(
                first_dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (first, result)
        });
        wait_path(&fixture, "/first").await;

        let second_url = fixture.url("/second");
        let mut second = Box::pin(pool.acquire(&second_url));
        poll_pending(&mut second).await;
        assert_eq!(pool.pending(&key), 1);

        release_tx.send(true).unwrap();
        let (first_lease, first_result) = first_task.await.unwrap();
        first_result.unwrap();
        first_lease.release().unwrap();
        // The release granted the entry to the pending receiver; dropping the
        // receiver must close it and reclaim the physical slot.
        drop(second);
        tokio::time::sleep(Duration::from_millis(20)).await;

        assert_eq!(pool.active(&key), 0);
        assert_eq!(pool.idle(&key), 0);
        assert_eq!(pool.pending(&key), 0);
        assert_eq!(pool.connecting(&key), 0);
        assert_eq!(pool.closing(&key), 0);
        assert_eq!(pool.physical(&key), 0);

        let mut third = pool.acquire(&fixture.url("/third")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut third, body, dropped).await;
        third.release().unwrap();
        assert_eq!(fixture.accepts(), 2);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn active_cancellation_closes_peer_tcp() {
        let fixture = Fixture::start(Mode::HoldNoResponse).await;
        let pool = pool(1, 1, 1_000);

        let mut lease = pool.acquire(&fixture.url("/cancel")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let request = build_request(&lease, tracked_body(0, Arc::clone(&dropped), None));
        let mut exchange = Box::pin(lease.exchange(request, collect_response));
        tokio::select! {
            _ = &mut exchange => panic!("unexpected response"),
            _ = wait_path(&fixture, "/cancel") => {}
        }
        drop(exchange);
        assert!(
            dropped.load(Ordering::SeqCst),
            "cancelling the exchange must release the request payload"
        );
        drop(lease);
        wait_eofs(&fixture, 1).await;
        assert_eq!(fixture.accepts(), 1);
        assert_eq!(pool.physical(&key), 0);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn refused_before_send_releases_connection_without_an_http_request() {
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool(1, 1, 1_000);
        let mut lease = pool.acquire(&fixture.url("/withdrawn")).await.unwrap();
        let key = lease.key().clone();
        let request = build_request(&lease, Bytes::from_static(b"payload"));
        let result = lease
            .exchange_if(request, || Err(PoolError::Closed), collect_response)
            .await;
        assert!(matches!(result, Err(PoolError::Closed)));
        drop(lease);
        wait_eofs(&fixture, 1).await;
        assert!(fixture.paths().is_empty());
        assert_eq!(pool.physical(&key), 0);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn early_response_releases_payload_before_accounting() {
        let fixture = Fixture::start(Mode::EarlyResponseNoDrain).await;
        let pool = pool(1, 1, 1_000);

        let mut lease = pool.acquire(&fixture.url("/early")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let physical_at_drop = Arc::new(AtomicUsize::new(usize::MAX));
        let body = tracked_body(
            8 * 1024 * 1024,
            Arc::clone(&dropped),
            Some((
                Arc::clone(&pool),
                key.clone(),
                Arc::clone(&physical_at_drop),
            )),
        );
        let request = build_request(&lease, body);
        let (status, output) = lease.exchange(request, collect_response).await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(output, b"ok");
        assert!(
            !dropped.load(Ordering::SeqCst),
            "payload must still be retained after the early response"
        );
        assert!(!lease.upload_finished());

        assert!(matches!(lease.release(), Err(PoolError::UploadUnfinished)));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(
            physical_at_drop.load(Ordering::SeqCst),
            1,
            "payload must drop while the entry is still counted"
        );
        assert_eq!(pool.physical(&key), 0);
        assert_eq!(pool.idle(&key), 0);

        let mut next = pool.acquire(&fixture.url("/next")).await.unwrap();
        let next_dropped = Arc::new(AtomicBool::new(false));
        let next_body = tracked_body(0, Arc::clone(&next_dropped), None);
        exchange_ok(&mut next, next_body, next_dropped).await;
        next.release().unwrap();
        assert_eq!(fixture.accepts(), 2);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn idle_peer_close_forces_new_connection() {
        let fixture = Fixture::start(Mode::CloseAfterResponse).await;
        let pool = pool(1, 1, 1_000);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut first, body, dropped).await;
        first.release().unwrap();
        wait_closes(&fixture, 1).await;
        tokio::time::sleep(Duration::from_millis(10)).await;

        let mut second = pool.acquire(&fixture.url("/second")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut second, body, dropped).await;
        second.release().unwrap();
        assert_eq!(fixture.accepts(), 2);
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn destination_ports_are_isolated() {
        let first_fixture = Fixture::start(Mode::Normal).await;
        let second_fixture = Fixture::start(Mode::Normal).await;
        let pool = pool(1, 1, 1_000);

        let mut first = pool.acquire(&first_fixture.url("/first")).await.unwrap();
        let mut second = pool.acquire(&second_fixture.url("/second")).await.unwrap();
        assert_ne!(first.key(), second.key());
        assert_eq!(pool.destination_count(), 2);

        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut first, body, dropped).await;
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut second, body, dropped).await;

        assert_eq!(pool.physical(first.key()), 1);
        assert_eq!(pool.physical(second.key()), 1);
        assert_eq!(first_fixture.accepts(), 1);
        assert_eq!(second_fixture.accepts(), 1);

        first.release().unwrap();
        second.release().unwrap();
        first_fixture.shutdown().await;
        second_fixture.shutdown().await;
    }

    #[tokio::test]
    async fn close_pool_fails_new_and_pending_and_drops_idle_only() {
        let idle_fixture = Fixture::start(Mode::Normal).await;
        let (release_tx, release_rx) = watch::channel(false);
        let held_fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool(1, 1, 1_000);

        let mut idle_lease = pool.acquire(&idle_fixture.url("/idle")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        let body = tracked_body(0, Arc::clone(&dropped), None);
        exchange_ok(&mut idle_lease, body, dropped).await;
        idle_lease.release().unwrap();

        let mut active = pool.acquire(&held_fixture.url("/active")).await.unwrap();
        let held_key = active.key().clone();
        let active_dropped = Arc::new(AtomicBool::new(false));
        let active_request =
            build_request(&active, tracked_body(0, Arc::clone(&active_dropped), None));
        let active_task = tokio::spawn(async move {
            let result = active.exchange(active_request, collect_response).await;
            assert!(
                active_dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (active, result)
        });
        wait_path(&held_fixture, "/active").await;

        let pending_url = held_fixture.url("/pending");
        let mut pending = Box::pin(pool.acquire(&pending_url));
        poll_pending(&mut pending).await;
        assert_eq!(pool.pending(&held_key), 1);

        pool.close();
        pool.close();
        assert!(matches!(
            pool.acquire(&idle_fixture.url("/new")).await,
            Err(PoolError::Closed)
        ));
        assert!(matches!(pending.await, Err(PoolError::Closed)));
        wait_eofs(&idle_fixture, 1).await;
        assert_eq!(
            held_fixture.eofs(),
            0,
            "borrowed active connection stays open"
        );

        release_tx.send(true).unwrap();
        let (active_lease, active_result) = active_task.await.unwrap();
        active_result.unwrap();
        drop(active_lease);
        wait_eofs(&held_fixture, 1).await;

        assert_eq!(idle_fixture.accepts(), 1);
        assert_eq!(held_fixture.accepts(), 1);
        idle_fixture.shutdown().await;
        held_fixture.shutdown().await;
    }

    #[tokio::test]
    async fn no_background_ghost_connect_after_completed_requests() {
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool(1, 1, 1_000);
        let mut key = None;
        for path in ["/one", "/two", "/three"] {
            let mut lease = pool.acquire(&fixture.url(path)).await.unwrap();
            key = Some(lease.key().clone());
            let dropped = Arc::new(AtomicBool::new(false));
            let body = tracked_body(0, Arc::clone(&dropped), None);
            exchange_ok(&mut lease, body, dropped).await;
            lease.release().unwrap();
        }
        let key = key.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.accepts(), 1);
        assert_eq!(pool.connecting(&key), 0);
        assert_eq!(pool.pending(&key), 0);
        assert_eq!(pool.physical(&key), 1);
        fixture.shutdown().await;
    }
    #[test]
    fn closure_between_initial_check_and_destination_lookup_creates_no_pool() {
        let pool = pool(1, 1, 1_000);
        let endpoint = Endpoint::parse("http://127.0.0.1:8080/close-race").unwrap();
        // Model the interleaving in acquire: its initial optimistic check
        // passed, then close ran before the destination map was locked.
        assert!(!pool.closed.load(Ordering::SeqCst));
        pool.close();
        let _lookup = pool.destination(endpoint.key());
        assert_eq!(
            pool.destination_count(),
            0,
            "close must fence creation under the map lock"
        );
    }

    #[tokio::test]
    async fn sequential_address_fallback_reaches_first_available_listener() {
        // Reserve a local port without listening: refusal is deterministic,
        // and no other process can acquire this first address during the test.
        let refused = tokio::net::TcpSocket::new_v4().unwrap();
        refused.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let live_address = listener.local_addr().unwrap();
        let stream = connect_addresses(
            [refused.local_addr().unwrap(), live_address],
            Duration::from_secs(5),
        )
        .await
        .expect("fall back after first address refuses");
        assert_eq!(stream.peer_addr().unwrap(), live_address);
        assert!(stream.nodelay().unwrap());
        let (accepted, _) = listener.accept().await.unwrap();
        drop(stream);
        drop(accepted);
        assert!(matches!(
            connect_addresses([], Duration::from_secs(5)).await,
            Err(PoolError::Connect(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn configured_connect_timeout_applies_in_full_per_address() {
        use std::future::Future;
        use std::pin::Pin;
        type ConnectFuture = Pin<Box<dyn Future<Output = std::io::Result<TcpStream>> + Send>>;

        let stalled = "192.0.2.1:1".parse::<std::net::SocketAddr>().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let live = listener.local_addr().unwrap();
        // The second address is ready immediately, independent of OS scheduling.
        let mut connected = Some(TcpStream::connect(live).await.unwrap());
        let started = Instant::now();
        let stream = connect_addresses_with(
            [stalled, live],
            Duration::from_millis(250),
            move |address| -> ConnectFuture {
                if address == stalled {
                    Box::pin(std::future::pending())
                } else {
                    assert_eq!(address, live);
                    Box::pin(std::future::ready(Ok(connected.take().unwrap())))
                }
            },
        )
        .await
        .expect("the second address must connect after the first full deadline");
        assert_eq!(stream.peer_addr().unwrap(), live);
        assert_eq!(
            Instant::now() - started,
            Duration::from_millis(250),
            "the first address gets the complete configured deadline"
        );
        let (accepted, _) = listener.accept().await.unwrap();
        drop(stream);
        drop(accepted);
    }

    #[tokio::test(start_paused = true)]
    async fn configured_connect_timeout_is_not_divided_across_addresses() {
        use std::future::Future;
        use std::pin::Pin;
        type ConnectFuture = Pin<Box<dyn Future<Output = std::io::Result<TcpStream>> + Send>>;

        let addresses = [
            "192.0.2.1:1".parse::<std::net::SocketAddr>().unwrap(),
            "192.0.2.2:1".parse::<std::net::SocketAddr>().unwrap(),
        ];
        let started = Instant::now();
        let result = connect_addresses_with(
            addresses,
            Duration::from_millis(250),
            |_address| -> ConnectFuture { Box::pin(std::future::pending()) },
        )
        .await;
        assert!(matches!(
            result,
            Err(PoolError::Connect(message)) if message.contains("timed out")
        ));
        assert_eq!(
            Instant::now() - started,
            Duration::from_millis(500),
            "each sequential address receives its own full deadline"
        );
    }

    #[tokio::test]
    async fn idle_fifo_reuses_oldest_socket() {
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool(2, 1, 1_000);

        let mut first = pool.acquire(&fixture.url("/a")).await.unwrap();
        let mut second = pool.acquire(&fixture.url("/b")).await.unwrap();
        let key = first.key().clone();

        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut first,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut second,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;

        // Client connection completion does not imply the server has run accept().
        assert_eq!(fixture.accepts(), 2);
        first.release().unwrap();
        second.release().unwrap();
        assert_eq!(pool.idle(&key), 2);

        let mut third = pool.acquire(&fixture.url("/c")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut third,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        third.release().unwrap();

        assert_eq!(fixture.accepts(), 2);
        assert_eq!(
            fixture.connection_paths(),
            vec![vec!["/a", "/c"], vec!["/b"]],
            "idle reuse must take the least-recently-released socket"
        );
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn expired_idle_is_skipped_without_sweep() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 10, 0);
        let mut lease = pool.acquire(&fixture.url("/one")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        lease.release().unwrap();
        assert_eq!(pool.idle(&key), 1);

        tokio::time::advance(Duration::from_millis(10)).await;

        let mut next = pool.acquire(&fixture.url("/two")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut next,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        next.release().unwrap();

        assert_eq!(fixture.accepts(), 2);
        assert_eq!(pool.physical(&key), 1);
        assert_eq!(pool.idle(&key), 1);
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn idle_sweep_closes_peer_and_accounts_after_io_drop() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 10, 0);
        let mut lease = pool.acquire(&fixture.url("/sweep")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        lease.release().unwrap();

        let physical_at_drop = Arc::new(AtomicUsize::new(usize::MAX));
        let witness = {
            let pool = Arc::downgrade(&pool);
            let key = key.clone();
            let physical = Arc::clone(&physical_at_drop);
            Arc::new(move || {
                physical.store(pool.upgrade().unwrap().physical(&key), Ordering::SeqCst);
            })
        };
        set_front_idle_drop_hook(&pool, &key, witness);

        tokio::time::advance(Duration::from_millis(10)).await;
        pool.sweep_idle(&key);

        assert_eq!(
            physical_at_drop.load(Ordering::SeqCst),
            1,
            "physical must stay counted while the idle IO is being dropped"
        );
        assert_eq!(pool.physical(&key), 0);
        assert_eq!(pool.idle(&key), 0);
        wait_eofs_yield(&fixture, 1).await;
        assert_eq!(fixture.accepts(), 1);
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn lifetime_is_preserved_across_reuse() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 60_000, 100);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut first,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        first.release().unwrap();

        tokio::time::advance(Duration::from_millis(20)).await;
        let mut reused = pool.acquire(&fixture.url("/reused")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut reused,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        reused.release().unwrap();
        assert_eq!(fixture.accepts(), 1, "entry is still reusable at 20 ms");

        tokio::time::advance(Duration::from_millis(80)).await;
        let mut fresh = pool.acquire(&fixture.url("/fresh")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut fresh,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        fresh.release().unwrap();

        assert_eq!(
            fixture.accepts(),
            2,
            "creation time must survive reuse, so 100 ms total expires it"
        );
        assert_eq!(pool.physical(&key), 1);
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn long_active_exchange_survives_lifetime_and_closes_on_release() {
        let _clock = manual_clock();
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool_with_policy(1, 1, 1_000, 60_000, 10);

        let mut lease = pool.acquire(&fixture.url("/long")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let request = build_request(&lease, tracked_body(0, Arc::clone(&dropped), None));
        let task = tokio::spawn(async move {
            let result = lease.exchange(request, collect_response).await;
            assert!(
                dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (lease, result)
        });
        wait_path_yield(&fixture, "/long").await;
        tokio::time::advance(Duration::from_millis(10)).await;
        release_tx.send(true).unwrap();

        let (lease, result) = task.await.unwrap();
        let (status, output) = result.unwrap();
        assert_eq!(status, 200, "active work must not be aborted by lifetime");
        assert_eq!(output, b"ok");
        lease.release().unwrap();

        assert_eq!(pool.physical(&key), 0);
        assert_eq!(pool.idle(&key), 0);
        wait_eofs_yield(&fixture, 1).await;

        let mut next = pool.acquire(&fixture.url("/next")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut next,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        next.release().unwrap();
        assert_eq!(fixture.accepts(), 2);
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn zero_max_lifetime_disables_expiry() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 0, 0);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut first,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        first.release().unwrap();

        tokio::time::advance(Duration::from_secs(3_600)).await;
        let mut second = pool.acquire(&fixture.url("/second")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut second,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        second.release().unwrap();

        assert_eq!(fixture.accepts(), 1);
        assert_eq!(pool.physical(&key), 1);
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn long_active_exchange_past_idle_duration_remains_reusable() {
        let _clock = manual_clock();
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool_with_policy(1, 1, 1_000, 10, 0);

        let mut lease = pool.acquire(&fixture.url("/active")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let request = build_request(&lease, tracked_body(0, Arc::clone(&dropped), None));
        let task = tokio::spawn(async move {
            let result = lease.exchange(request, collect_response).await;
            assert!(
                dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (lease, result)
        });
        wait_path_yield(&fixture, "/active").await;
        tokio::time::advance(Duration::from_millis(10)).await;
        release_tx.send(true).unwrap();

        let (lease, result) = task.await.unwrap();
        result.unwrap();
        lease.release().unwrap();
        assert_eq!(pool.idle(&key), 1, "idle duration is zero while acquired");

        let mut next = pool.acquire(&fixture.url("/next")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut next,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        next.release().unwrap();
        assert_eq!(fixture.accepts(), 1);
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn pending_waiter_gets_fresh_socket_after_expired_release() {
        let _clock = manual_clock();
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool_with_policy(1, 1, 1_000, 60_000, 10);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let request = build_request(&first, tracked_body(0, Arc::clone(&dropped), None));
        let task = tokio::spawn(async move {
            let result = first.exchange(request, collect_response).await;
            assert!(
                dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (first, result)
        });
        wait_path_yield(&fixture, "/first").await;

        let second_url = fixture.url("/second");
        let mut second = Box::pin(pool.acquire(&second_url));
        poll_pending_yield(&mut second).await;
        assert_eq!(pool.pending(&key), 1);

        tokio::time::advance(Duration::from_millis(10)).await;
        release_tx.send(true).unwrap();
        let (first_lease, first_result) = task.await.unwrap();
        first_result.unwrap();
        first_lease.release().unwrap();

        let mut second_lease = second.await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut second_lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        second_lease.release().unwrap();

        assert_eq!(fixture.accepts(), 2);
        assert_eq!(pool.pending(&key), 0);
        assert_eq!(pool.physical(&key), 1);
        assert_eq!(pool.idle(&key), 1);
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_granted_permit_after_expired_release_reclaims_slot() {
        let _clock = manual_clock();
        let (release_tx, release_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::Hold(release_rx)).await;
        let pool = pool_with_policy(1, 1, 1_000, 60_000, 10);

        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let key = first.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let request = build_request(&first, tracked_body(0, Arc::clone(&dropped), None));
        let task = tokio::spawn(async move {
            let result = first.exchange(request, collect_response).await;
            assert!(
                dropped.load(Ordering::SeqCst),
                "the request payload must be released after a completed exchange"
            );
            (first, result)
        });
        wait_path_yield(&fixture, "/first").await;

        let second_url = fixture.url("/second");
        let mut second = Box::pin(pool.acquire(&second_url));
        poll_pending_yield(&mut second).await;
        assert_eq!(pool.pending(&key), 1);

        tokio::time::advance(Duration::from_millis(10)).await;
        release_tx.send(true).unwrap();
        let (first_lease, first_result) = task.await.unwrap();
        first_result.unwrap();
        first_lease.release().unwrap();

        // The expired active entry was closed and the pending receiver was
        // granted a fresh connect permit. Dropping the receiver must reclaim it.
        drop(second);
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }

        assert_eq!(pool.physical(&key), 0);
        assert_eq!(pool.connecting(&key), 0);
        assert_eq!(pool.pending(&key), 0);
        assert_eq!(pool.idle(&key), 0);
        assert_eq!(fixture.accepts(), 1, "the canceled permit never connected");

        let mut third = pool.acquire(&fixture.url("/third")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut third,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        third.release().unwrap();
        assert_eq!(fixture.accepts(), 2);
        fixture.shutdown().await;
    }

    // Independent review: a lifetime-expired middle entry must not reorder
    // healthy idle siblings. Virtual elapsed time; actual distinct TCP sockets.
    #[tokio::test(start_paused = true)]
    async fn expiry_of_middle_idle_entry_preserves_survivor_fifo() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(3, 1, 1_000, 60_000, 10);
        let mut old = pool.acquire(&fixture.url("/old")).await.unwrap();
        let key = old.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut old,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        tokio::time::advance(Duration::from_millis(5)).await;
        let mut a = pool.acquire(&fixture.url("/a")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(&mut a, tracked_body(0, Arc::clone(&dropped), None), dropped).await;
        let mut c = pool.acquire(&fixture.url("/c")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(&mut c, tracked_body(0, Arc::clone(&dropped), None), dropped).await;
        a.release().unwrap();
        old.release().unwrap();
        c.release().unwrap();
        tokio::time::advance(Duration::from_millis(5)).await;
        pool.sweep_idle(&key);
        assert_eq!(pool.physical(&key), 2);
        for path in ["/first-survivor", "/second-survivor"] {
            let mut lease = pool.acquire(&fixture.url(path)).await.unwrap();
            let dropped = Arc::new(AtomicBool::new(false));
            exchange_ok(
                &mut lease,
                tracked_body(0, Arc::clone(&dropped), None),
                dropped,
            )
            .await;
            lease.release().unwrap();
        }
        assert_eq!(fixture.accepts(), 3);
        assert_eq!(
            fixture.connection_paths(),
            vec![
                vec!["/old"],
                vec!["/a", "/first-survivor"],
                vec!["/c", "/second-survivor"]
            ]
        );
        pool.close();
        fixture.shutdown().await;
    }

    #[test]
    fn maintenance_construction_is_synchronous_and_rejects_zero_intervals() {
        let pool = pool(1, 1, 1_000);
        assert!(pool.maintenance(MaintenancePolicy::default()).is_ok());

        let error = pool
            .maintenance(maintenance_policy(0, 1_000, 1_000))
            .err()
            .expect("zero eviction interval must be rejected");
        assert!(matches!(error, PoolError::InvalidMaintenanceInterval));

        let error = pool
            .maintenance(maintenance_policy(1_000, 0, 1_000))
            .err()
            .expect("zero inactive interval must be rejected");
        assert!(matches!(error, PoolError::InvalidMaintenanceInterval));
    }

    #[tokio::test(start_paused = true)]
    async fn maintenance_first_scan_waits_interval_and_cadences_are_independent() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 10, 0);
        let mut lease = pool.acquire(&fixture.url("/idle")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        lease.release().unwrap();

        let policy = maintenance_policy(100, 200, 50);
        let handle = tokio::spawn(pool.maintenance(policy).expect("valid maintenance policy"));
        yield_pool_tasks().await;
        assert_eq!(pool.idle(&key), 1, "no immediate initial eviction tick");

        advance_and_yield(Duration::from_millis(99)).await;
        assert_eq!(pool.idle(&key), 1, "eviction must wait for its interval");
        advance_and_yield(Duration::from_millis(1)).await;
        assert_eq!(pool.idle(&key), 0, "eviction runs at 100 ms");
        wait_eofs_yield(&fixture, 1).await;

        advance_and_yield(Duration::from_millis(100)).await;
        assert_eq!(
            pool.destination_count(),
            1,
            "inactive scan at 200 ms has only started the empty clock"
        );
        advance_and_yield(Duration::from_millis(100)).await;
        assert_eq!(
            pool.destination_count(),
            1,
            "inactive cadence is independent of the 100 ms eviction cadence"
        );
        advance_and_yield(Duration::from_millis(100)).await;
        assert_eq!(
            pool.destination_count(),
            0,
            "inactive disposal occurs on its own 200 ms cadence"
        );

        pool.close();
        handle.await.unwrap();
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn inactive_empty_clock_starts_at_first_empty_scan() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 10, 0);
        let mut lease = pool.acquire(&fixture.url("/idle")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        lease.release().unwrap();

        let policy = maintenance_policy(50, 100, 50);
        let handle = tokio::spawn(pool.maintenance(policy).expect("valid maintenance policy"));
        yield_pool_tasks().await;

        advance_and_yield(Duration::from_millis(50)).await;
        assert_eq!(pool.physical(&key), 0, "eviction dropped the idle resource");
        advance_and_yield(Duration::from_millis(50)).await;
        advance_and_yield(Duration::from_millis(50)).await;
        assert_eq!(
            pool.destination_count(),
            1,
            "the empty clock starts at the first empty scan, not at resource drop"
        );
        advance_and_yield(Duration::from_millis(50)).await;
        assert_eq!(pool.destination_count(), 0, "disposal after one inactivity");

        pool.close();
        handle.await.unwrap();
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn nonempty_scan_resets_empty_since() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 10, 0);
        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut first,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        first.release().unwrap();

        let policy = maintenance_policy(50, 100, 100);
        let handle = tokio::spawn(pool.maintenance(policy).expect("valid maintenance policy"));
        yield_pool_tasks().await;

        // 50 ms: eviction removes idle. 100 ms: first empty inactive scan.
        advance_and_yield(Duration::from_millis(50)).await;
        advance_and_yield(Duration::from_millis(50)).await;

        let mut active = pool.acquire(&fixture.url("/active")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut active,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;

        // 200 ms: nonempty inactive scan resets the sentinel.
        advance_and_yield(Duration::from_millis(100)).await;
        active.release().unwrap();

        // 300 ms: the empty clock restarts after the reset.
        advance_and_yield(Duration::from_millis(100)).await;
        assert_eq!(
            pool.destination_count(),
            1,
            "nonempty scan must reset the empty clock"
        );
        advance_and_yield(Duration::from_millis(100)).await;
        assert_eq!(
            pool.destination_count(),
            0,
            "disposal after the new interval"
        );

        pool.close();
        handle.await.unwrap();
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn unseen_between_scan_activity_does_not_reset_empty_since() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 10, 0);
        let mut first = pool.acquire(&fixture.url("/first")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut first,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        first.release().unwrap();

        let policy = maintenance_policy(100, 200, 200);
        let handle = tokio::spawn(pool.maintenance(policy).expect("valid maintenance policy"));
        yield_pool_tasks().await;

        // 100 ms: eviction. 200 ms: first empty inactive scan.
        advance_and_yield(Duration::from_millis(100)).await;
        advance_and_yield(Duration::from_millis(100)).await;

        // 250 ms: activity starts and ends entirely between inactive scans.
        advance_and_yield(Duration::from_millis(50)).await;
        let mut burst = pool.acquire(&fixture.url("/burst")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut burst,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        burst.release().unwrap();

        // 300 ms: eviction removes the burst idle entry.
        advance_and_yield(Duration::from_millis(50)).await;
        // 400 ms: the next inactive scan still uses the original empty clock.
        advance_and_yield(Duration::from_millis(100)).await;
        assert_eq!(
            pool.destination_count(),
            0,
            "between-scan activity must not reset empty_since"
        );

        pool.close();
        handle.await.unwrap();
        fixture.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn inactive_address_grouping_retires_all_schemes_and_borrowed_lease_survives() {
        let _clock = manual_clock();
        let fixture = Fixture::start(Mode::Normal).await;
        let other_fixture = Fixture::start(Mode::Normal).await;
        let pool = pool(1, 1, 1_000);

        let mut lease = pool.acquire(&fixture.url("/active")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;

        let mut other_lease = pool.acquire(&other_fixture.url("/other")).await.unwrap();
        let other_key = other_lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut other_lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;

        let https_key = DestinationKey {
            scheme: Scheme::Https,
            host: key.host.clone(),
            port: key.port,
        };
        pool.destination(&https_key).unwrap();
        assert_eq!(pool.destination_count(), 3);

        let pending_url = fixture.url("/pending");
        let mut pending = Box::pin(pool.acquire(&pending_url));
        poll_pending_yield(&mut pending).await;
        assert_eq!(pool.pending(&key), 1);

        let start = Instant::now();
        pool.scan_inactive(start, Duration::from_millis(10));
        assert_eq!(pool.destination_count(), 3);

        pool.scan_inactive(start + Duration::from_millis(10), Duration::from_millis(10));
        assert_eq!(
            pool.destination_count(),
            1,
            "same host/port retires both schemes; the other port survives"
        );

        let error = pending.await.err().expect("old pending caller must fail");
        assert!(matches!(error, PoolError::Closed));

        // The borrowed lease still owns its old transport after retirement.
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;

        let old_destination = Arc::clone(&lease.pool);
        let mut replacement = pool.acquire(&fixture.url("/replacement")).await.unwrap();
        let witness = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut replacement,
            tracked_body(0, Arc::clone(&witness), None),
            witness,
        )
        .await;
        assert_eq!(
            fixture.accepts(),
            2,
            "replacement allocates while old IO lives"
        );
        assert_eq!(old_destination.state.lock().unwrap().physical(), 1);
        assert_eq!(pool.physical(&key), 1);
        assert!(matches!(lease.release(), Err(PoolError::Closed)));
        assert_eq!(old_destination.state.lock().unwrap().physical(), 0);
        assert_eq!(
            pool.physical(&key),
            1,
            "old lease release must not debit the live replacement connection"
        );
        assert_eq!(pool.destination_count(), 2);
        assert_eq!(pool.physical(&other_key), 1);
        assert_eq!(other_fixture.accepts(), 1);
        drop(replacement);
        drop(other_lease);
        pool.close();
        fixture.shutdown().await;
        other_fixture.shutdown().await;
    }

    #[test]
    fn root_reference_update_retires_both_schemes_and_preserves_other_address() {
        let pool = pool(1, 1, 1_000);
        let old_url = "http://127.0.0.1:8123/old";
        let old_key = Endpoint::parse(old_url).unwrap().key().clone();
        let tls_key = Endpoint::parse("https://127.0.0.1:8123/tls")
            .unwrap()
            .key()
            .clone();
        let other_url = "http://127.0.0.1:8124/other";
        let other_key = Endpoint::parse(other_url).unwrap().key().clone();
        pool.set_reference("a", Some(old_url));
        pool.set_reference("b", Some("https://127.0.0.1:8123/tls"));
        assert_eq!(pool.gauge_snapshot(), PoolGaugeSnapshot::default());
        let old_http = pool.destination(&old_key).unwrap();
        let old_tls = pool.destination(&tls_key).unwrap();
        let other = pool.destination(&other_key).unwrap();
        pool.set_reference("a", Some(other_url));
        assert_eq!(pool.gauge_snapshot().destinations, 3);
        assert!(!old_http.state.lock().unwrap().closed);
        pool.remove_reference("b");
        assert!(old_http.state.lock().unwrap().closed);
        assert!(old_tls.state.lock().unwrap().closed);
        assert!(!other.state.lock().unwrap().closed);
        assert_eq!(pool.gauge_snapshot().destinations, 1);
        let replacement = pool.destination(&old_key).unwrap();
        pool.remove_reference("b");
        assert!(!replacement.state.lock().unwrap().closed);
        pool.set_reference("a", Some("ftp://127.0.0.1:8124/ignored"));
        assert!(other.state.lock().unwrap().closed);
        assert!(!replacement.state.lock().unwrap().closed);
        assert_eq!(pool.gauge_snapshot().destinations, 1);
        pool.close();
    }

    #[test]
    fn snapshot_removal_preserves_replacement_arc_identity() {
        let pool = pool(1, 1, 1_000);
        let key = Endpoint::parse("http://127.0.0.1:9/identity")
            .unwrap()
            .key()
            .clone();
        let original = pool.destination(&key).unwrap();
        let snapshot = vec![(key.clone(), Arc::clone(&original))];

        {
            let mut map = pool
                .destinations
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.remove(&key);
        }
        let replacement = pool.destination(&key).unwrap();

        let mut retire = HashSet::new();
        retire.insert((key.host.clone(), key.port));
        let removed = pool.remove_retired_snapshot(&snapshot, &retire);
        assert!(
            removed.is_empty(),
            "snapshot Arc mismatch must not remove a replacement"
        );
        let map = pool
            .destinations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert!(Arc::ptr_eq(map.get(&key).unwrap(), &replacement));
    }

    #[tokio::test]
    async fn eviction_scan_observes_idle_peer_fin() {
        let (close_tx, close_rx) = watch::channel(false);
        let fixture = Fixture::start(Mode::CloseOnSignal(close_rx)).await;
        let pool = pool_with_policy(1, 1, 1_000, 60_000, 0);
        let mut lease = pool.acquire(&fixture.url("/fin")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        lease.release().unwrap();
        assert_eq!(pool.idle(&key), 1);

        // Close only after the entry is idle, so the parked driver receives
        // the FIN without an active request to mask it.
        close_tx.send(true).unwrap();
        wait_closes_yield(&fixture, 1).await;
        // Give the loopback FIN a moment to become readable by the parked
        // driver; the eviction scan itself still polls only once.
        tokio::time::sleep(Duration::from_millis(50)).await;
        pool.evict_idle();

        assert_eq!(pool.idle(&key), 0);
        assert_eq!(pool.physical(&key), 0);
        assert_eq!(fixture.accepts(), 1);
        pool.close();
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn eviction_scan_keeps_healthy_idle_reusable() {
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(1, 1, 1_000, 60_000, 0);
        let mut first = pool.acquire(&fixture.url("/one")).await.unwrap();
        let key = first.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut first,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        first.release().unwrap();
        assert_eq!(pool.idle(&key), 1);

        pool.evict_idle();
        assert_eq!(pool.idle(&key), 1, "healthy idle survives eviction");
        assert_eq!(pool.physical(&key), 1);

        let mut second = pool.acquire(&fixture.url("/two")).await.unwrap();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut second,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        second.release().unwrap();

        assert_eq!(fixture.accepts(), 1);
        assert_eq!(
            fixture.connection_paths(),
            vec![vec!["/one", "/two"]],
            "one-shot idle polling must not break reuse"
        );
        pool.close();
        fixture.shutdown().await;
    }

    // Models the scan interleaving: a healthy idle entry is still physically
    // counted while a waiter is queued at the cap.
    #[tokio::test]
    async fn healthy_idle_at_physical_cap_is_granted_to_pending() {
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool(1, 1, 1_000);
        let mut lease = pool.acquire(&fixture.url("/idle")).await.unwrap();
        let key = lease.key().clone();
        let dropped = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&dropped), None),
            dropped,
        )
        .await;
        lease.release().unwrap();
        assert_eq!(pool.idle(&key), 1);

        let destination = {
            let map = pool
                .destinations
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            Arc::clone(map.get(&key).expect("destination must exist"))
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        {
            let mut state = destination
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let id = destination.next_waiter_id.fetch_add(1, Ordering::Relaxed);
            state.pending.push_back(PendingWaiter { id, tx });
        }
        assert_eq!(pool.physical(&key), 1);
        assert_eq!(pool.pending(&key), 1);

        destination.grant_waiters();
        let grant = rx.await.unwrap().unwrap();
        let entry = match grant {
            Grant::Entry(granted) => granted.into_entry(),
            Grant::Permit(_) => panic!("healthy idle must be granted at the physical cap"),
        };
        assert_eq!(pool.active(&key), 1);
        assert_eq!(pool.idle(&key), 0);

        destination.close_active_entry(entry);
        assert_eq!(pool.physical(&key), 0);
        pool.close();
        fixture.shutdown().await;
    }

    #[tokio::test]
    async fn maintenance_close_and_pool_drop_terminate_without_self_retention() {
        let policy = maintenance_policy(3_600_000, 3_600_000, 3_600_000);

        let first_pool = pool(1, 1, 1_000);
        let handle = tokio::spawn(
            first_pool
                .maintenance(policy)
                .expect("valid maintenance policy"),
        );
        yield_pool_tasks().await;
        first_pool.close();
        first_pool.close();
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("close must stop maintenance")
            .unwrap();

        let second_pool = pool(1, 1, 1_000);
        second_pool.close();
        let handle = tokio::spawn(
            second_pool
                .maintenance(policy)
                .expect("valid maintenance policy"),
        );
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("maintenance constructed after close must stop")
            .unwrap();

        let third_pool = pool(1, 1, 1_000);
        let handle = tokio::spawn(
            third_pool
                .maintenance(policy)
                .expect("valid maintenance policy"),
        );
        yield_pool_tasks().await;
        drop(third_pool);
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("pool drop must wake maintenance")
            .unwrap();
    }

    // Independent real-socket interleaving: old idle A is being inspected while
    // an already-acquired newer connection C is returned. C must not pass A.
    #[tokio::test]
    async fn root_scan_preserves_fifo_against_concurrent_active_release() {
        let fixture = Fixture::start(Mode::Normal).await;
        let pool = pool_with_policy(3, 2, 2_000, 0, 60_000);
        let mut expired = pool.acquire(&fixture.url("/expired")).await.unwrap();
        let mut oldest = pool.acquire(&fixture.url("/oldest")).await.unwrap();
        let mut younger = pool.acquire(&fixture.url("/younger")).await.unwrap();
        let key = oldest.key().clone();
        for lease in [&mut expired, &mut oldest, &mut younger] {
            let witness = Arc::new(AtomicBool::new(false));
            exchange_ok(lease, tracked_body(0, Arc::clone(&witness), None), witness).await;
        }
        expired.release().unwrap();
        oldest.release().unwrap();
        let destination = pool.destination(&key).unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let resume_rx = Mutex::new(resume_rx);
        {
            let mut state = destination.state.lock().unwrap();
            let entry = state.idle.front_mut().unwrap();
            entry.created_at = Instant::now() - Duration::from_secs(120);
            entry.drop_hook = Some(Arc::new(move || {
                entered_tx.send(()).unwrap();
                // Bound the fixture even if the assertion task panics.
                let _ = resume_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5));
            }));
        }
        let scan_pool = Arc::clone(&pool);
        let scan = tokio::task::spawn_blocking(move || scan_pool.evict_idle());
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(5)))
            .await
            .unwrap()
            .expect("scan reached out-of-lock IO destruction");
        assert_eq!(pool.physical(&key), 3);
        assert_eq!(pool.idle(&key), 1, "the inspected connection remains idle");
        younger.release().unwrap();
        let next_url = fixture.url("/after-scan");
        let mut next = Box::pin(pool.acquire(&next_url));
        let early = std::future::poll_fn(|cx| {
            Poll::Ready(match next.as_mut().poll(cx) {
                Poll::Ready(result) => Some(result),
                Poll::Pending => None,
            })
        })
        .await;
        resume_tx.send(()).unwrap();
        scan.await.unwrap();
        let mut lease = match early {
            Some(result) => result.unwrap(),
            None => next.await.unwrap(),
        };
        let witness = Arc::new(AtomicBool::new(false));
        exchange_ok(
            &mut lease,
            tracked_body(0, Arc::clone(&witness), None),
            witness,
        )
        .await;
        lease.release().unwrap();
        let paths = fixture.connection_paths();
        pool.close();
        fixture.shutdown().await;
        assert!(
            paths
                .iter()
                .any(|paths| paths == &vec!["/oldest".to_string(), "/after-scan".to_string()]),
            "the older inspected idle socket must precede the concurrent release: {paths:?}"
        );
    }

    #[derive(serde::Serialize)]
    struct ProbeResult {
        case: String,
        outcome: &'static str,
        requests: usize,
        elapsed_ms: u64,
        physical_after_close: usize,
    }

    fn probe_result(
        case: &str,
        outcome: &'static str,
        requests: usize,
        started: std::time::Instant,
        pool: &HttpPool,
        key: &DestinationKey,
    ) -> ProbeResult {
        pool.close();
        let physical_after_close = pool.physical(key);
        assert_eq!(physical_after_close, 0);
        ProbeResult {
            case: case.to_string(),
            outcome,
            requests,
            elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            physical_after_close,
        }
    }

    async fn probe_trusted(endpoint: &str, started: std::time::Instant) -> ProbeResult {
        let pool = pool(1, 1, 1_000);
        let key = Endpoint::parse(endpoint).unwrap().key().clone();
        for _ in 0..2 {
            let mut lease = pool.acquire(endpoint).await.expect("trusted acquire");
            let dropped = Arc::new(AtomicBool::new(false));
            let body = tracked_bytes(
                br#"{"input":{"check":"trusted"}}"#.to_vec(),
                Arc::clone(&dropped),
                None,
            );
            let request = build_json_request(&lease, body);
            let (status, output) = lease
                .exchange(request, collect_response)
                .await
                .expect("trusted exchange");
            assert_eq!(status, 200);
            assert_eq!(output, br#"{"transport":"TLS"}"#);
            assert!(dropped.load(Ordering::SeqCst));
            lease.release().unwrap();
        }
        probe_result("trusted", "success", 2, started, &pool, &key)
    }

    async fn probe_tls_error(
        case: &str,
        endpoint: &str,
        started: std::time::Instant,
    ) -> ProbeResult {
        let pool = pool(1, 1, 1_000);
        let key = Endpoint::parse(endpoint).unwrap().key().clone();
        let error = pool
            .acquire(endpoint)
            .await
            .err()
            .expect("TLS verification must fail");
        assert!(matches!(error, PoolError::Tls(_)), "unexpected {error:?}");
        assert_eq!(pool.physical(&key), 0);
        assert_eq!(pool.connecting(&key), 0);
        assert_eq!(pool.pending(&key), 0);
        probe_result(case, "tls_error", 0, started, &pool, &key)
    }

    async fn probe_handshake_timeout(endpoint: &str, started: std::time::Instant) -> ProbeResult {
        let pool = pool(1, 1, 1_000);
        let key = Endpoint::parse(endpoint).unwrap().key().clone();
        let error = pool
            .acquire(endpoint)
            .await
            .err()
            .expect("stalled TLS must time out");
        assert!(
            matches!(error, PoolError::TlsHandshakeTimeout),
            "unexpected {error:?}"
        );
        assert_eq!(pool.physical(&key), 0);
        assert_eq!(pool.connecting(&key), 0);
        assert_eq!(pool.pending(&key), 0);
        probe_result(
            "handshake-timeout",
            "handshake_timeout",
            0,
            started,
            &pool,
            &key,
        )
    }

    async fn probe_outer_timeout(endpoint: &str, started: std::time::Instant) -> ProbeResult {
        let pool = pool(1, 1, 1_000);
        let key = Endpoint::parse(endpoint).unwrap().key().clone();
        let result = tokio::time::timeout(Duration::from_millis(200), pool.acquire(endpoint)).await;
        assert!(
            result.is_err(),
            "outer deadline must fire before TLS timeout"
        );
        assert_eq!(pool.physical(&key), 0);
        assert_eq!(pool.connecting(&key), 0);
        assert_eq!(pool.pending(&key), 0);
        probe_result("outer-timeout", "outer_timeout", 0, started, &pool, &key)
    }

    #[tokio::test]
    #[ignore = "requires the local TLS harness and child-only trust configuration"]
    async fn tls_probe_from_environment() {
        let endpoint = std::env::var("NANOFAAS_POOL_TLS_ENDPOINT")
            .expect("NANOFAAS_POOL_TLS_ENDPOINT must be set by the TLS harness");
        let case = std::env::var("NANOFAAS_POOL_TLS_CASE")
            .expect("NANOFAAS_POOL_TLS_CASE must be set by the TLS harness");
        let started = std::time::Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            match case.as_str() {
                "trusted" => probe_trusted(&endpoint, started).await,
                "untrusted" | "wrong-host" => probe_tls_error(&case, &endpoint, started).await,
                "handshake-timeout" => probe_handshake_timeout(&endpoint, started).await,
                "outer-timeout" => probe_outer_timeout(&endpoint, started).await,
                other => panic!("unknown NANOFAAS_POOL_TLS_CASE {other}"),
            }
        })
        .await
        .expect("probe outer deadline must cover the whole acquisition");
        println!(
            "POOL_TLS_PROBE_RESULT={}",
            serde_json::to_string(&result).expect("serialize probe result")
        );
    }
}
