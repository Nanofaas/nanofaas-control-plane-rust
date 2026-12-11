//! Lifecycle of the private membership preview and its durable peer hints.

use std::{
    collections::BTreeMap,
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::rejection::JsonRejection,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::{Map, Value};
use tokio::{
    sync::watch,
    task::{JoinHandle, spawn_blocking},
    time::{Instant, MissedTickBehavior, interval_at},
};

use crate::{
    AppState,
    atomic_file::ReplaceError,
    generation::format_uuid_v4,
    p2p_admin_settings::{AdminSettingsHandle, AdminSettingsRuntime, PatchFailure},
    p2p_api::{ApplicationRoute, Endpoint, PeerSelection},
    p2p_bootstrap_policy::{StartupInput, resolve},
    p2p_endpoint::{self, ApplicationEndpoint},
    p2p_file_format::{FileState, KnownPeer, P2pFile},
    p2p_membership_service::{
        ApplicationEndpointPublication, ApplicationResponder, MembershipService, ParticipationState,
    },
    p2p_membership_sync::Member,
    p2p_neighbors::{NeighborSettings, PeerTable},
    p2p_node::P2pNode,
    p2p_node_cache::{LocalInformationReader, LocalNodeInformation},
    p2p_peer_mode::PeerMode,
    p2p_remote_information::{
        LatencySchedule, OverrideSnapshot, OverrideSource, OverrideUpdate, PING_TOPIC,
        RemoteNodeInformation, RemotePublication, TOPIC,
    },
    p2p_settings::Sharing,
    p2p_state_file::P2pStateFile,
    p2p_vivaldi::Vivaldi,
};

const PREVIEW_CAPACITY: usize = 16;
const PERSIST_INTERVAL: Duration = Duration::from_secs(5);
const HINT_LIFETIME: Duration = Duration::from_secs(10 * 60);

pub(crate) struct MembershipRuntime {
    service: MembershipService,
    /// Present only when the admin API is disabled: the settings owner then
    /// closes the local-information worker itself.
    information: Option<LocalNodeInformation>,
    local_information: LocalInformationReader,
    remote_information: RemoteNodeInformation,
    #[cfg(any(test, offload_one_shot))]
    selected: PeerSelection,
    #[cfg(offload_one_shot)]
    application_session: Option<watch::Receiver<Option<Arc<Endpoint>>>>,
    admin: Option<AdminSettingsRuntime>,
    writer: Option<JoinHandle<io::Result<()>>>,
}

impl MembershipRuntime {
    pub(crate) async fn start(state: &AppState) -> io::Result<Option<Self>> {
        Self::start_with_routes(state, |_| Vec::new()).await
    }

    pub(crate) async fn start_with_routes(
        state: &AppState,
        extra_routes: impl FnOnce(PeerSelection) -> Vec<ApplicationRoute>,
    ) -> io::Result<Option<Self>> {
        let settings = &state.config().p2p_membership;
        if !settings.enabled {
            return Ok(None);
        }
        let host = settings.external_host.as_deref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "nanofaas.p2p.external-host is required",
            )
        })?;
        let bind_ip = if host.parse::<Ipv6Addr>().is_ok() {
            IpAddr::V6(Ipv6Addr::UNSPECIFIED)
        } else {
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        };

        let store = settings
            .state_file
            .clone()
            .map(|path| Arc::new(P2pStateFile::new(path)));
        let file = if let Some(store) = store.as_ref().map(Arc::clone) {
            match spawn_blocking(move || store.load())
                .await
                .map_err(io::Error::other)?
            {
                Ok(file) => file,
                Err(error) => {
                    eprintln!(
                        "warning: could not read P2P state, using configured defaults: {error}"
                    );
                    P2pFile::default()
                }
            }
        } else {
            P2pFile::default()
        };
        let resolved = resolve(
            StartupInput {
                node_id: settings.node_id.as_deref(),
                seeds: &settings.seeds,
                limits: NeighborSettings {
                    max_neighbors: settings.max_neighbors,
                    max_latency_ms: settings.max_latency_ms,
                },
                sharing: Sharing {
                    functions: settings.share_functions,
                    images: settings.share_images,
                    resources: settings.share_resources,
                },
            },
            &file,
            || format_uuid_v4(rand::random()),
        )
        .map_err(|error| io::Error::other(format!("invalid P2P startup settings: {error:?}")))?;
        if let Some(error) = resolved.file_limits_error {
            eprintln!("warning: invalid P2P file limits, using configured defaults: {error:?}");
        }
        if let Some(error) = resolved.overrides_error {
            eprintln!("warning: invalid saved P2P overrides, using configured settings: {error:?}");
        }
        let id = resolved.node_id;
        let local = Member {
            alias: Some(id.clone()),
            id: id.clone(),
            address: String::new(),
            namespace: "default".into(),
        };
        let (limits, sharing) = resolved.settings.effective();
        // Saved API overrides may exceed the physical capacity and must not
        // enlarge it on restart; only membership and operator entries count.
        let capacity = PREVIEW_CAPACITY.max(file.config.peers.len());
        let mut neighbors =
            PeerTable::new(limits, capacity).expect("validated limits satisfy the neighbor policy");
        for peer in &file.config.peers {
            neighbors.set_operator_mode(&peer.id, peer.mode.unwrap_or(PeerMode::Auto));
        }
        for (id, mode) in &file.state.peer_modes {
            neighbors.set_api_mode(id, Some(*mode));
        }
        let application_endpoint = settings
            .invocation_uri
            .as_deref()
            .map(|uri| {
                ApplicationEndpoint::new(&id, uri)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
            })
            .transpose()?;
        let (application_publication, application_session) = match application_endpoint {
            Some(endpoint) => {
                let (publication, session) = ApplicationEndpointPublication::new(endpoint);
                (Some(publication), Some(session))
            }
            None => (None, None),
        };
        let information = LocalNodeInformation::start(state.clone(), id.clone(), sharing);
        let reader = information.reader();
        let local_information = reader.clone();
        let mut vivaldi = Vivaldi::default();
        vivaldi.restore(file.state.coord.as_deref(), file.state.coord_error);
        let node = P2pNode::new(neighbors, vivaldi);
        let publication = RemotePublication::new(node.ping_payload());
        let ping_response = publication.ping_response();
        let selected = publication.selection();
        let selects_information = Arc::clone(&selected);
        let mut routes = vec![
            ApplicationRoute::new(TOPIC, Some(0), move |member| {
                selects_information(member)
                    .then(|| reader.encode().ok())
                    .flatten()
            }),
            ApplicationRoute::new(PING_TOPIC, None, move |_| Some(ping_response())),
        ];
        if let Some(session) = &application_session {
            let session = session.clone();
            let selects_endpoint = Arc::clone(&selected);
            routes.push(ApplicationRoute::new(
                p2p_endpoint::TOPIC,
                Some(0),
                move |member| {
                    if !selects_endpoint(member) {
                        return None;
                    }
                    let endpoint = session.borrow().clone();
                    endpoint.map(|endpoint| endpoint.encode())
                },
            ));
        }
        routes.extend(extra_routes(Arc::clone(&selected)));
        #[cfg(feature = "p2p-discovery")]
        let subscriptions = crate::p2p_messaging::Subscriptions::new(
            routes.iter().map(ApplicationRoute::topic).collect(),
            Arc::clone(&selected),
        );
        let responder = ApplicationResponder::new(routes);
        #[cfg(feature = "p2p-discovery")]
        let responder = responder.with_subscriptions(Arc::clone(&subscriptions));
        let service = MembershipService::start_with_host_and_publication(
            SocketAddr::new(bind_ip, settings.port),
            local,
            resolved.seeds,
            PREVIEW_CAPACITY,
            Some(host),
            Some(responder),
            application_publication,
        )
        .await;
        let service = match service {
            Ok(service) => service,
            Err(error) => {
                let _ = information.close().await;
                return Err(error);
            }
        };
        let remote_information = RemoteNodeInformation::start(
            service.application_client(),
            service.subscribe(),
            service.participation(),
            node,
            publication,
            LatencySchedule {
                interval: settings.ping_interval,
                timeout: settings.ping_timeout,
            },
        );
        let writer = if let Some(store) = store {
            let mut state = file.state;
            let changed_id = state.node_id.as_deref() != Some(&id);
            state.node_id = Some(id);
            let mut dirty = false;
            if changed_id {
                if let Err(error) = save_snapshot(Arc::clone(&store), state.clone()).await {
                    eprintln!("warning: could not save the P2P node identity: {error}");
                    dirty = true;
                }
            }
            let (source, updates) = remote_information.override_updates();
            Some(tokio::spawn(persist_members(
                move |snapshot| save_snapshot(Arc::clone(&store), snapshot),
                state,
                service.subscribe(),
                settings.admin_enabled.then_some(source),
                updates,
                dirty,
            )))
        } else {
            None
        };
        let (information, admin) = if settings.admin_enabled {
            (
                None,
                Some(AdminSettingsRuntime::start(
                    resolved.settings,
                    information,
                    remote_information.settings_source(),
                    service.participation_handle(),
                    writer.is_some(),
                )),
            )
        } else {
            (Some(information), None)
        };
        #[cfg(feature = "p2p-discovery")]
        state.publish_peer_messaging(crate::p2p_messaging::PeerMessaging::new(
            service
                .application_client()
                .with_selection(Arc::clone(&selected)),
            &subscriptions,
        ));
        Ok(Some(Self {
            service,
            information,
            local_information,
            remote_information,
            #[cfg(any(test, offload_one_shot))]
            selected,
            #[cfg(offload_one_shot)]
            application_session,
            admin,
            writer,
        }))
    }

    pub(crate) fn admin_routes(&self) -> Option<axum::Router> {
        let admin = self.admin.as_ref()?.handle();
        let get_admin = admin.clone();
        let patch_admin = admin.clone();
        let get_state = admin.clone();
        let put_state = admin.clone();
        Some(
            self.local_information
                .route()
                .merge(self.remote_information.route())
                .route(
                    "/v1/admin/p2p/config",
                    axum::routing::get(move || {
                        let admin = get_admin.clone();
                        async move {
                            match admin.view().await {
                                Some(view) => axum::Json(view).into_response(),
                                None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                            }
                        }
                    })
                    .patch(
                        move |body: Result<axum::Json<Map<String, Value>>, JsonRejection>| {
                            let admin = patch_admin.clone();
                            async move { patch_config(admin, body).await }
                        },
                    ),
                )
                .route(
                    "/v1/admin/p2p/overrides",
                    axum::routing::delete(move || {
                        let admin = admin.clone();
                        async move { clear_overrides(admin).await }
                    }),
                )
                .route(
                    "/v1/admin/p2p/state",
                    axum::routing::get(move || {
                        let admin = get_state.clone();
                        async move {
                            match admin.state().await {
                                Some(state) => state_response(state),
                                None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                            }
                        }
                    })
                    .put(
                        move |body: Result<axum::Json<Value>, JsonRejection>| {
                            let admin = put_state.clone();
                            async move { set_participation(admin, body).await }
                        },
                    ),
                ),
        )
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn endpoints(&self) -> Vec<Arc<Endpoint>> {
        self.remote_information.endpoints()
    }

    #[cfg(any(test, offload_one_shot))]
    pub(crate) fn application_client(&self) -> crate::p2p_application_requests::ApplicationClient {
        self.service
            .application_client()
            .with_selection(Arc::clone(&self.selected))
    }

    pub(crate) async fn close(self) -> io::Result<()> {
        // Stop the settings owner first so an in-flight patch finishes while
        // its projection owners are still alive and the final overrides reach
        // the existing writer before the writer stops.
        let admin = match self.admin {
            Some(admin) => admin.close().await,
            None => Ok(()),
        };
        let information = match self.information {
            Some(information) => information.close().await,
            None => Ok(()),
        };
        let (closed, remote) = tokio::join!(self.service.close(), self.remote_information.close());
        let persisted = match self.writer {
            Some(writer) => writer
                .await
                .map_err(io::Error::other)
                .and_then(|result| result),
            None => Ok(()),
        };
        admin
            .and(information)
            .and(closed)
            .and(remote)
            .and(persisted)
    }
}

#[cfg(offload_one_shot)]
impl crate::p2p_api::ApplicationPeers for MembershipRuntime {
    type Requests = crate::p2p_application_requests::ApplicationClient;

    /// Read the membership owner's current application session without I/O.
    /// The same publication serves the endpoint wire responder.
    fn active_endpoint_reader(
        &self,
    ) -> impl Fn() -> Option<Arc<Endpoint>> + Clone + Send + Sync + 'static {
        let session = self.application_session.clone();
        move || {
            let session = session.as_ref()?;
            session.has_changed().ok()?;
            session.borrow().clone()
        }
    }

    fn endpoint_reader(&self) -> impl Fn() -> Vec<Arc<Endpoint>> + Clone + Send + Sync + 'static {
        self.remote_information.endpoint_reader()
    }

    fn application_client(&self) -> Self::Requests {
        MembershipRuntime::application_client(self)
    }
}

async fn patch_config(
    admin: AdminSettingsHandle,
    body: Result<axum::Json<Map<String, Value>>, JsonRejection>,
) -> Response {
    let axum::Json(values) = match body {
        Ok(values) => values,
        Err(error) => return invalid_config_body(error),
    };
    match admin.patch(values).await {
        Some(Ok(view)) => axum::Json(view).into_response(),
        Some(Err(PatchFailure::Invalid(error))) => (
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({"error": error.message()})),
        )
            .into_response(),
        Some(Err(PatchFailure::Unavailable)) | None => {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

async fn clear_overrides(admin: AdminSettingsHandle) -> Response {
    match admin.clear().await {
        Some(Ok(view)) => axum::Json(view).into_response(),
        Some(Err(PatchFailure::Invalid(error))) => (
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({"error": error.message()})),
        )
            .into_response(),
        Some(Err(PatchFailure::Unavailable)) | None => {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

fn state_response(state: ParticipationState) -> Response {
    axum::Json(serde_json::json!({"state": state})).into_response()
}

fn invalid_state_body() -> Response {
    (
        StatusCode::BAD_REQUEST,
        axum::Json(serde_json::json!({"error": "state must be ACTIVE, ISOLATED or LEFT"})),
    )
        .into_response()
}

/// The pinned Java contract accepts exactly one string field named `state`
/// with an uppercase lifecycle value.
fn parse_participation(
    body: Result<axum::Json<Value>, JsonRejection>,
) -> Result<ParticipationState, Response> {
    let body = body.map_err(|error| {
        if matches!(
            error.status(),
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
        ) {
            invalid_state_body()
        } else {
            error.into_response()
        }
    })?;
    let axum::Json(Value::Object(mut fields)) = body else {
        return Err(invalid_state_body());
    };
    if fields.len() != 1 {
        return Err(invalid_state_body());
    }
    let state = fields.remove("state").ok_or_else(invalid_state_body)?;
    serde_json::from_value(state).map_err(|_| invalid_state_body())
}

async fn set_participation(
    admin: AdminSettingsHandle,
    body: Result<axum::Json<Value>, JsonRejection>,
) -> Response {
    let state = match parse_participation(body) {
        Ok(state) => state,
        Err(response) => return response,
    };
    match admin.set_state(state).await {
        Some(state) => state_response(state),
        None => StatusCode::CONFLICT.into_response(),
    }
}

fn invalid_config_body(error: JsonRejection) -> Response {
    if error.status() == StatusCode::UNPROCESSABLE_ENTITY {
        (
            StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({"error": "invalid p2p config body"})),
        )
            .into_response()
    } else {
        error.into_response()
    }
}

async fn persist_members<F: Future<Output = io::Result<()>>>(
    mut save: impl FnMut(FileState) -> F,
    mut state: FileState,
    mut membership: watch::Receiver<Arc<[Arc<Member>]>>,
    override_source: Option<OverrideSource>,
    mut override_updates: watch::Receiver<OverrideUpdate>,
    mut dirty: bool,
) -> io::Result<()> {
    let now = Instant::now();
    let hints_deadline = now + HINT_LIFETIME;
    let mut hints: BTreeMap<_, _> = state
        .peers
        .iter()
        .map(|peer| (peer.id.clone(), peer.clone()))
        .collect();
    let mut ticks = interval_at(now + PERSIST_INTERVAL, PERSIST_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut failing = dirty;
    let mut membership_closed = false;
    let mut overrides_closed = false;

    loop {
        let snapshot = tokio::select! {
            result = membership.changed(), if !membership_closed => {
                if result.is_ok() {
                    dirty = true;
                    continue;
                }
                membership_closed = true;
                None
            }
            result = override_updates.changed(), if !overrides_closed => {
                if result.is_ok() {
                    let update = override_updates.borrow_and_update().clone();
                    match update {
                        OverrideUpdate::Unchanged => None,
                        OverrideUpdate::ConfigChanged => read_overrides(&override_source).await,
                        OverrideUpdate::Finished(snapshot) => snapshot,
                    }
                } else {
                    overrides_closed = true;
                    None
                }
            }
            _ = ticks.tick() => read_overrides(&override_source).await,
        };
        if let Some(OverrideSnapshot { config, modes }) = snapshot {
            if let Some(config) = config {
                state.overrides = config;
            }
            if let Some(modes) = modes {
                state.peer_modes = modes;
            }
            dirty = true;
        }

        if !hints.is_empty() && Instant::now() >= hints_deadline {
            hints.clear();
            dirty = true;
        }
        let stopping = membership_closed && overrides_closed;
        if dirty {
            let members = membership.borrow_and_update().clone();
            merge_peer_snapshot(&mut state, &mut hints, &members);
            match save(state.clone()).await {
                Ok(()) => {
                    dirty = false;
                    failing = false;
                }
                Err(error) => {
                    if !failing || stopping {
                        eprintln!("warning: could not persist P2P membership: {error}");
                    }
                    failing = true;
                }
            }
        }
        if stopping {
            return Ok(());
        }
    }
}

async fn read_overrides(source: &Option<OverrideSource>) -> Option<OverrideSnapshot> {
    match source {
        Some(source) => source.snapshot().await,
        None => None,
    }
}

fn merge_peer_snapshot(
    state: &mut FileState,
    hints: &mut BTreeMap<String, KnownPeer>,
    members: &[Arc<Member>],
) {
    let mut previous: BTreeMap<_, _> = state
        .peers
        .drain(..)
        .map(|peer| (peer.id.clone(), peer))
        .collect();
    let mut peers = hints.clone();
    for member in members {
        hints.remove(&member.id);
        let mut peer = previous.remove(&member.id).unwrap_or_else(|| KnownPeer {
            id: member.id.clone(),
            address: member.address.clone(),
            rtt_ms: None,
            coord: None,
        });
        peer.address.clone_from(&member.address);
        peers.insert(member.id.clone(), peer);
    }
    state.peers = peers.into_values().collect();
}

async fn save_snapshot(store: Arc<P2pStateFile>, state: FileState) -> io::Result<()> {
    spawn_blocking(move || {
        store.save(state).map_err(|error| match error {
            ReplaceError::NotCommitted(error) | ReplaceError::CommitUncertain(error) => error,
        })
    })
    .await
    .map_err(io::Error::other)?
}

#[cfg(all(test, unix))]
#[path = "../../../tests/support/p2p_three_nodes.rs"]
mod three_nodes_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::PathBuf};

    #[cfg(feature = "p2p-discovery")]
    #[tokio::test]
    async fn public_peer_messaging_delivers_and_releases_a_subscription() {
        use crate::config::{Config, P2pMembershipConfig};
        use tokio::time::{sleep, timeout};

        async fn node(id: &str, seeds: Vec<String>) -> AppState {
            AppState::new(Config {
                experimental_in_memory: true,
                p2p_membership: P2pMembershipConfig {
                    enabled: true,
                    external_host: Some("127.0.0.1".into()),
                    node_id: Some(id.into()),
                    invocation_uri: Some("http://127.0.0.1:8080/invoke".into()),
                    seeds,
                    ping_interval: Duration::from_millis(100),
                    ..P2pMembershipConfig::default()
                },
                ..Config::default()
            })
            .await
            .unwrap()
        }

        let a = node("send-a", vec![]).await;
        assert!(a.peer_messaging().is_none());
        let a_runtime = MembershipRuntime::start(&a).await.unwrap().unwrap();
        let b = node(
            "send-b",
            vec![format!("127.0.0.1:{}", a_runtime.service.address().port())],
        )
        .await;
        let b_runtime = MembershipRuntime::start(&b).await.unwrap().unwrap();
        let sender = a.peer_messaging().unwrap();
        let receiver = b.peer_messaging().unwrap();

        let (delivered, mut messages) = tokio::sync::mpsc::channel(2);
        let subscription = receiver
            .subscribe("application-events", move |peer, payload| {
                let delivered = delivered.clone();
                async move {
                    delivered.try_send((peer, payload)).unwrap();
                    Ok(b"reply".to_vec())
                }
            })
            .unwrap();
        assert!(
            receiver
                .subscribe("p2p.reserved", |_, _| async { Ok(vec![]) })
                .is_err()
        );
        assert!(
            receiver
                .subscribe("application-events", |_, _| async { Ok(vec![]) })
                .is_err()
        );
        timeout(Duration::from_secs(12), async {
            while a_runtime.endpoints().is_empty() || b_runtime.endpoints().is_empty() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both nodes have an active operational neighbor");

        sender
            .send("send-b", "application-events", b"event".to_vec())
            .await
            .unwrap();
        assert_eq!(
            timeout(Duration::from_secs(2), messages.recv())
                .await
                .unwrap(),
            Some(("send-a".into(), b"event".to_vec()))
        );
        assert_eq!(
            sender
                .broadcast("application-events", b"all".to_vec())
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            timeout(Duration::from_secs(2), messages.recv())
                .await
                .unwrap(),
            Some(("send-a".into(), b"all".to_vec()))
        );
        subscription.close();
        let replacement = receiver
            .subscribe("application-events", |_, bytes| async move { Ok(bytes) })
            .unwrap();
        assert_eq!(
            sender
                .request(
                    "send-b",
                    "application-events",
                    b"new".to_vec(),
                    Duration::from_secs(2)
                )
                .await
                .unwrap(),
            b"new"
        );
        assert!(messages.try_recv().is_err());
        drop(replacement);
        b_runtime.close().await.unwrap();
        a_runtime.close().await.unwrap();
        assert!(a.peer_messaging().is_none());
        assert_eq!(
            sender
                .send("send-b", "application-events", vec![])
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test]
    async fn operational_requests_recheck_selection_in_both_directions() {
        use crate::config::{Config, P2pMembershipConfig};
        use axum::{body::Body, http::Request};
        use std::{
            io::ErrorKind,
            sync::atomic::{AtomicUsize, Ordering},
        };
        use tokio::time::{sleep, timeout};
        use tower::ServiceExt;

        async fn start(id: &str, seeds: Vec<String>, calls: Arc<AtomicUsize>) -> MembershipRuntime {
            let state = AppState::new(Config {
                experimental_in_memory: true,
                p2p_membership: P2pMembershipConfig {
                    enabled: true,
                    admin_enabled: true,
                    external_host: Some("127.0.0.1".into()),
                    node_id: Some(id.into()),
                    invocation_uri: Some("http://127.0.0.1:8080/invoke".into()),
                    seeds,
                    ping_interval: Duration::from_millis(100),
                    ..P2pMembershipConfig::default()
                },
                ..Config::default()
            })
            .await
            .unwrap();
            MembershipRuntime::start_with_routes(&state, move |selected| {
                vec![ApplicationRoute::new(
                    "operational-fixture",
                    Some(0),
                    move |member| {
                        selected(member).then(|| {
                            calls.fetch_add(1, Ordering::Relaxed);
                            b"accepted".to_vec()
                        })
                    },
                )]
            })
            .await
            .unwrap()
            .unwrap()
        }

        let a_calls = Arc::new(AtomicUsize::new(0));
        let b_calls = Arc::new(AtomicUsize::new(0));
        let a = start("edge-a", vec![], Arc::clone(&a_calls)).await;
        let b = start(
            "edge-b",
            vec![format!("127.0.0.1:{}", a.service.address().port())],
            Arc::clone(&b_calls),
        )
        .await;
        let endpoints = |node: &MembershipRuntime| node.endpoints();
        let wait_for_endpoints = || async {
            timeout(Duration::from_secs(12), async {
                while endpoints(&a).is_empty() || endpoints(&b).is_empty() {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("both operational endpoint announcements are current");
        };
        wait_for_endpoints().await;
        assert_eq!(endpoints(&a)[0].node_id, "edge-b");
        assert_eq!(endpoints(&b)[0].node_id, "edge-a");
        let a_client = a.application_client();
        let b_client = b.application_client();
        let budget = Duration::from_secs(1);
        let to_b = || a_client.request("edge-b", "operational-fixture", Vec::new(), budget);
        let to_a = || b_client.request("edge-a", "operational-fixture", Vec::new(), budget);
        assert_eq!(to_b().await.unwrap(), b"accepted");
        assert_eq!(to_a().await.unwrap(), b"accepted");

        let deferred = to_b();
        let routes = a.admin_routes().unwrap();
        let mode = |value| {
            routes.clone().oneshot(
                Request::put("/v1/admin/p2p/peers/edge-b")
                    .header("content-type", "application/json")
                    .body(Body::from(value))
                    .unwrap(),
            )
        };
        assert_eq!(
            mode(r#"{"mode":"EXCLUDED"}"#).await.unwrap().status(),
            StatusCode::OK
        );
        assert!(endpoints(&a).is_empty());
        assert_eq!(endpoints(&b)[0].node_id, "edge-a");
        assert_eq!(deferred.await.unwrap_err().kind(), ErrorKind::NotFound);
        assert_eq!(to_a().await.unwrap_err().kind(), ErrorKind::TimedOut);
        assert_eq!(a_calls.load(Ordering::Relaxed), 1);
        assert_eq!(b_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            a.service
                .application_client()
                .request("edge-b", PING_TOPIC, Vec::new(), budget)
                .await
                .unwrap()
                .len(),
            32
        );
        assert_eq!(
            a_client
                .request("unknown", "operational-fixture", Vec::new(), budget)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::NotFound
        );

        assert_eq!(
            mode(r#"{"mode":"AUTO"}"#).await.unwrap().status(),
            StatusCode::OK
        );
        wait_for_endpoints().await;
        assert_eq!(to_b().await.unwrap(), b"accepted");
        assert_eq!(to_a().await.unwrap(), b"accepted");
        assert_eq!(a_calls.load(Ordering::Relaxed), 2);
        assert_eq!(b_calls.load(Ordering::Relaxed), 2);
        b.close().await.unwrap();
        a.close().await.unwrap();
    }

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "nanofaas-p2p-membership-{}-{:016x}",
                std::process::id(),
                rand::random::<u64>(),
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn live_ping_timeout_updates_the_admin_roster_and_the_next_pong_recovers() {
        use crate::config::{Config, P2pMembershipConfig};
        use axum::{
            body::{Body, to_bytes},
            http::{Request, StatusCode},
        };
        use std::{
            sync::atomic::{AtomicBool, Ordering},
            time::Duration,
        };
        use tokio::{
            sync::Notify,
            time::{sleep, timeout},
        };
        use tower::ServiceExt;

        const WAIT: Duration = Duration::from_secs(8);
        let received = Arc::new(Notify::new());
        let answer = Arc::new(AtomicBool::new(false));
        let peer = MembershipService::start_with_host(
            "127.0.0.1:0".parse().unwrap(),
            Member {
                id: "latency-fixture".into(),
                alias: None,
                address: String::new(),
                namespace: "default".into(),
            },
            vec![],
            PREVIEW_CAPACITY,
            None,
            Some(ApplicationResponder::new(vec![ApplicationRoute::new(
                PING_TOPIC,
                None,
                {
                    let received = Arc::clone(&received);
                    let answer = Arc::clone(&answer);
                    move |_| {
                        received.notify_one();
                        answer
                            .load(Ordering::Relaxed)
                            .then(|| crate::p2p_latency::encode([1.0, 0.0, 0.0], 0.5).to_vec())
                    }
                },
            )])),
        )
        .await
        .unwrap();
        let state = AppState::new(Config {
            experimental_in_memory: true,
            p2p_membership: P2pMembershipConfig {
                enabled: true,
                admin_enabled: true,
                external_host: Some("127.0.0.1".into()),
                node_id: Some("latency-watcher".into()),
                seeds: vec![peer.address().to_string()],
                max_latency_ms: Some(900.0),
                ping_interval: Duration::from_millis(100),
                ping_timeout: Duration::from_secs(1),
                ..P2pMembershipConfig::default()
            },
            ..Config::default()
        })
        .await
        .unwrap();
        let runtime = MembershipRuntime::start(&state).await.unwrap().unwrap();
        let routes = runtime.admin_routes().unwrap();
        let roster = || async {
            let response = routes
                .clone()
                .oneshot(
                    Request::get("/v1/admin/p2p/peers")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 8192).await.unwrap();
            serde_json::from_slice::<Vec<Value>>(&body).unwrap()
        };
        timeout(WAIT, received.notified())
            .await
            .expect("ping crossed the membership sockets");
        let before = roster().await;
        assert_eq!(before.len(), 1);
        assert_eq!(before[0]["id"], "latency-fixture");
        assert!(before[0]["rttMs"].is_null());
        assert_eq!(before[0]["reason"], "no-measurement");

        let expired = timeout(WAIT, async {
            loop {
                let peers = roster().await;
                if peers.first().is_some_and(|peer| !peer["rttMs"].is_null()) {
                    break peers;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the transport timeout reached the roster");
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0]["id"], before[0]["id"]);
        assert_eq!(expired[0]["address"], before[0]["address"]);
        assert_eq!(expired[0]["rttMs"], 1000.0);
        assert_eq!(expired[0]["reason"], "latency");
        assert_eq!(expired[0]["active"], false);
        assert_eq!(expired[0]["coord"], before[0]["coord"]);
        assert!(
            runtime
                .service
                .subscribe()
                .borrow()
                .iter()
                .any(|member| member.id == "latency-fixture")
        );

        answer.store(true, Ordering::Relaxed);
        timeout(WAIT, async {
            loop {
                let peers = roster().await;
                if peers.first().is_some_and(|peer| peer["active"] == true) {
                    assert!(peers[0]["rttMs"].as_f64().unwrap() < 900.0);
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a later pong reactivated the peer");
        runtime.close().await.unwrap();
        peer.close().await.unwrap();
    }

    #[tokio::test]
    async fn runtime_roster_accepts_announced_endpoints_and_removes_departed_peers() {
        use crate::config::{Config, P2pMembershipConfig};
        use axum::{
            body::{Body, to_bytes},
            http::{Request, StatusCode},
        };
        use std::sync::atomic::{AtomicBool, Ordering};
        use tower::ServiceExt;

        let respond = Arc::new(AtomicBool::new(false));
        let polled = Arc::new(tokio::sync::Notify::new());
        let peer = MembershipService::start_with_host(
            "127.0.0.1:0".parse().unwrap(),
            Member {
                id: "fixture".into(),
                alias: None,
                address: String::new(),
                namespace: "default".into(),
            },
            vec![],
            PREVIEW_CAPACITY,
            None,
            Some(ApplicationResponder::new(vec![ApplicationRoute::new(
                p2p_endpoint::TOPIC,
                Some(0),
                {
                    let respond = Arc::clone(&respond);
                    let polled = Arc::clone(&polled);
                    move |_| {
                        let id = if respond.load(Ordering::Relaxed) {
                            "fixture"
                        } else {
                            "another-peer"
                        };
                        polled.notify_one();
                        Endpoint::new(id, "fixture-run", "http://127.0.0.1:8843/invoke")
                            .map(|endpoint| endpoint.encode())
                    }
                },
            )])),
        )
        .await
        .unwrap();
        let state = AppState::new(Config {
            experimental_in_memory: true,
            p2p_membership: P2pMembershipConfig {
                enabled: true,
                admin_enabled: true,
                external_host: Some("127.0.0.1".into()),
                node_id: Some("edge".into()),
                invocation_uri: Some("http://127.0.0.1:8080".into()),
                // Roster discovery keeps its own cadence even with rare latency probes.
                ping_interval: Duration::from_secs(60),
                seeds: vec![peer.address().to_string()],
                ..P2pMembershipConfig::default()
            },
            ..Config::default()
        })
        .await
        .unwrap();
        #[cfg(not(offload_one_shot))]
        let runtime = MembershipRuntime::start(&state).await.unwrap().unwrap();
        #[cfg(offload_one_shot)]
        let runtime = MembershipRuntime::start_with_routes(&state, |selected| {
            vec![ApplicationRoute::new(
                "fixture.selected",
                Some(0),
                move |member| selected(member).then(|| Vec::from(b"selected")),
            )]
        })
        .await
        .unwrap()
        .unwrap();
        tokio::time::timeout(Duration::from_secs(8), polled.notified())
            .await
            .unwrap();
        assert!(runtime.endpoints().is_empty());

        respond.store(true, Ordering::Relaxed);
        let roster = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let roster = runtime.endpoints();
                if !roster.is_empty() {
                    break roster;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(roster.len(), 1);
        assert_eq!(roster[0].node_id, "fixture");
        assert_eq!(roster[0].incarnation, "fixture-run");
        assert_eq!(
            roster[0].invocation_url().as_str(),
            "http://127.0.0.1:8843/invoke"
        );

        #[cfg(offload_one_shot)]
        let reader = {
            use crate::p2p_api::ApplicationPeers;

            let client = peer.application_client();
            let timeout = Duration::from_secs(2);
            let advertised = client
                .request("edge", p2p_endpoint::TOPIC, vec![], timeout)
                .await
                .unwrap();
            let local = runtime.active_endpoint_reader();
            assert_eq!(advertised, local().unwrap().encode());
            assert_eq!(
                client
                    .request("edge", "fixture.selected", vec![], timeout)
                    .await
                    .unwrap(),
                b"selected",
            );
            let reader = runtime.endpoint_reader();
            assert_eq!(reader(), roster);
            reader
        };

        let routes = runtime.admin_routes().unwrap();
        let roster_request = || {
            routes.clone().oneshot(
                Request::get("/v1/admin/p2p/peers")
                    .body(Body::empty())
                    .unwrap(),
            )
        };
        let roster_json = |response: axum::response::Response| async move {
            assert_eq!(response.status(), StatusCode::OK);
            serde_json::from_slice::<serde_json::Value>(
                &to_bytes(response.into_body(), 8192).await.unwrap(),
            )
            .unwrap()
        };
        let report = roster_json(roster_request().await.unwrap()).await;
        assert_eq!(report.as_array().unwrap().len(), 1);
        assert_eq!(report[0]["id"], "fixture");
        assert_eq!(report[0]["address"], peer.address().to_string());
        assert_eq!(report[0]["mode"], "AUTO");
        assert_eq!(report[0]["active"], true);
        assert_eq!(report[0]["reason"], "selected");
        assert_eq!(report[0]["coord"], serde_json::json!([0.0, 0.0, 0.0]));
        assert!(report[0].get("rttMs").is_some());

        peer.close().await.unwrap();
        let _ = tokio::time::timeout(
            Duration::from_secs(8),
            runtime
                .service
                .subscribe()
                .wait_for(|members| members.iter().all(|member| member.id != "fixture")),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(runtime.endpoints().is_empty());
        let report = roster_json(roster_request().await.unwrap()).await;
        assert_eq!(report, serde_json::json!([]));
        runtime.close().await.unwrap();
        #[cfg(offload_one_shot)]
        assert!(reader().is_empty());
    }

    #[test]
    fn p2p_config_patch_completes_while_persistence_is_blocked() {
        use crate::config::{Config, P2pMembershipConfig};
        use axum::{
            body::{Body, to_bytes},
            http::Request,
        };
        use tokio::{sync::oneshot, time::timeout};
        use tower::ServiceExt;

        const WAIT: Duration = Duration::from_secs(5);
        let tasks = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        tasks.block_on(async {
            let dir = Scratch::new();
            let path = dir.0.join("p2p.yaml");
            let store = P2pStateFile::new(path.clone());
            store
                .save(FileState {
                    node_id: Some("persist-fixture".into()),
                    ..FileState::default()
                })
                .unwrap();
            let before = fs::read(&path).unwrap();

            let state = AppState::new(Config {
                experimental_in_memory: true,
                p2p_membership: P2pMembershipConfig {
                    enabled: true,
                    admin_enabled: true,
                    external_host: Some("127.0.0.1".into()),
                    node_id: Some("persist-fixture".into()),
                    state_file: Some(path.clone()),
                    ..P2pMembershipConfig::default()
                },
                ..Config::default()
            })
            .await
            .unwrap();
            let membership = MembershipRuntime::start_with_routes(&state, |_| Vec::new())
                .await
                .unwrap()
                .unwrap();
            let admin = membership.admin_routes().unwrap();

            // The writer uses spawn_blocking. Occupy its only available slot
            // after startup while keeping the async owner and router runnable.
            let (entered_tx, entered) = oneshot::channel();
            let (release, blocked) = oneshot::channel::<()>();
            let blocking_owner = spawn_blocking(move || {
                let _ = entered_tx.send(());
                let _ = blocked.blocking_recv();
            });
            timeout(WAIT, entered).await.unwrap().unwrap();

            let response = timeout(
                WAIT,
                admin.oneshot(
                    Request::patch("/v1/admin/p2p/config")
                        .header("content-type", "application/json")
                        .body(Body::from(r#"{"maxNeighbors":3}"#))
                        .unwrap(),
                ),
            )
            .await
            .expect("PATCH must complete while the blocking pool is occupied")
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 8192).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["effective"]["maxNeighbors"], 3);
            assert_eq!(body["overrides"]["maxNeighbors"], 3);
            assert_eq!(fs::read(&path).unwrap(), before);

            release.send(()).unwrap();
            timeout(WAIT, blocking_owner).await.unwrap().unwrap();
            timeout(WAIT, async {
                loop {
                    if store.load().unwrap().state.overrides.get("maxNeighbors")
                        == Some(&Value::from(3))
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the running writer must persist the accepted override");
            timeout(WAIT, membership.close()).await.unwrap().unwrap();
            state.begin_shutdown();
            state.join_shutdown().await.unwrap();
        });
    }

    #[tokio::test(start_paused = true)]
    async fn persistence_drops_only_unconfirmed_hints_at_the_grace_deadline() {
        use tokio::time::advance;

        // Real writes execute on the blocking pool. Yield while waiting for
        // their results so the paused test clock advances only explicitly.
        async fn wait_for_peers(store: &P2pStateFile, expected: &[&str]) {
            let watchdog = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                let state = store.load().expect("read persisted membership").state;
                if state
                    .peers
                    .iter()
                    .map(|peer| peer.id.as_str())
                    .eq(expected.iter().copied())
                {
                    return;
                }
                assert!(
                    std::time::Instant::now() < watchdog,
                    "expected persisted peers {expected:?}, found {:?}",
                    state.peers
                );
                tokio::task::yield_now().await;
            }
        }

        let dir = Scratch::new();
        let store = Arc::new(P2pStateFile::new(dir.0.join("p2p.yaml")));
        let original = FileState {
            node_id: Some("local".into()),
            peers: vec![KnownPeer {
                id: "ghost".into(),
                address: "127.0.0.1:7946".into(),
                rtt_ms: Some(5.0),
                coord: None,
            }],
            ..FileState::default()
        };
        store.save(original).unwrap();
        let state = store.load().unwrap().state;
        assert_eq!(state.peers[0].id, "ghost");
        let (members, membership) = watch::channel::<Arc<[Arc<Member>]>>(Arc::from([]));
        let (updates, override_updates) = watch::channel(OverrideUpdate::Unchanged);
        let writer_store = Arc::clone(&store);
        let mut writer = Box::pin(persist_members(
            move |snapshot| save_snapshot(Arc::clone(&writer_store), snapshot),
            state,
            membership,
            None,
            override_updates,
            false,
        ));
        let started = Instant::now();
        tokio::select! {
            biased;
            result = &mut writer => panic!("writer stopped before receiving any changes: {result:?}"),
            () = std::future::ready(()) => {}
        }
        let writer = tokio::spawn(writer);

        advance(HINT_LIFETIME - PERSIST_INTERVAL).await;
        members.send_replace(Arc::from([Arc::new(Member {
            id: "confirmed".into(),
            address: "127.0.0.1:7947".into(),
            namespace: "default".into(),
            alias: None,
        })]));
        updates.send_replace(OverrideUpdate::Finished(Some(OverrideSnapshot {
            config: Some(Map::new()),
            modes: None,
        })));
        // A newly persisted real member proves this is a fresh pre-expiry
        // snapshot, not merely the untouched file we originally seeded.
        wait_for_peers(&store, &["confirmed", "ghost"]).await;
        assert!(Instant::now() < started + HINT_LIFETIME);

        advance(PERSIST_INTERVAL).await;
        wait_for_peers(&store, &["confirmed"]).await;
        assert!(
            !writer.is_finished(),
            "the periodic flush occurred before shutdown"
        );
        drop(members);
        drop(updates);
        tokio::time::timeout(Duration::from_secs(2), writer)
            .await
            .expect("writer joins after both owners close")
            .unwrap()
            .unwrap();
        wait_for_peers(&store, &["confirmed"]).await;
    }

    #[test]
    fn persistence_warns_once_per_failure_streak_and_rearms_after_success() {
        const CHILD: &str = "NANOFAAS_P2P_TEST_CAPTURE_PERSIST_WARNINGS";
        const WARNING: &str = "warning: could not persist P2P membership:";
        if std::env::var_os(CHILD).is_some() {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(exercise_persistence_failure_streaks());
            return;
        }

        let (_, module) = module_path!().split_once("::").unwrap();
        let test =
            format!("{module}::persistence_warns_once_per_failure_streak_and_rearms_after_success");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains("1 passed; 0 failed"), "{stdout}");
        let warnings: Vec<_> = stderr
            .lines()
            .filter(|line| line.starts_with(WARNING))
            .collect();
        assert_eq!(warnings.len(), 2, "{stderr}");
        assert!(!warnings[0].contains("not a regular file"), "{stderr}");
        assert!(warnings[1].contains("not a regular file"), "{stderr}");
    }

    async fn exercise_persistence_failure_streaks() {
        use tokio::{sync::mpsc, time::advance};

        async fn next_attempt(attempts: &mut mpsc::UnboundedReceiver<bool>) -> bool {
            let watchdog = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                match attempts.try_recv() {
                    Ok(saved) => return saved,
                    Err(mpsc::error::TryRecvError::Disconnected) => panic!("writer exited"),
                    Err(mpsc::error::TryRecvError::Empty) => {}
                }
                assert!(
                    std::time::Instant::now() < watchdog,
                    "writer did not attempt a save"
                );
                // Let the blocking file operation finish without advancing the clock.
                tokio::task::yield_now().await;
            }
        }

        let dir = Scratch::new();
        let parent = dir.0.join("storage");
        let path = parent.join("p2p.yaml");
        fs::write(&parent, b"not a directory").unwrap();
        let store = Arc::new(P2pStateFile::new(path.clone()));
        let writer_store = Arc::clone(&store);
        let state = FileState {
            node_id: Some("warning-fixture".into()),
            ..FileState::default()
        };
        let (members, membership) = watch::channel::<Arc<[Arc<Member>]>>(Arc::from([]));
        let (updates, override_updates) = watch::channel(OverrideUpdate::Unchanged);
        let (attempted, mut attempts) = mpsc::unbounded_channel();
        let writer = tokio::spawn(persist_members(
            move |snapshot| {
                let store = Arc::clone(&writer_store);
                let attempted = attempted.clone();
                async move {
                    let result = save_snapshot(store, snapshot).await;
                    attempted.send(result.is_ok()).unwrap();
                    result
                }
            },
            state,
            membership,
            None,
            override_updates,
            false,
        ));
        let request_save = || {
            updates.send_replace(OverrideUpdate::Finished(Some(OverrideSnapshot {
                config: Some(Map::new()),
                modes: None,
            })));
        };
        request_save();
        assert!(!next_attempt(&mut attempts).await);
        for _ in 0..2 {
            advance(PERSIST_INTERVAL).await;
            assert!(!next_attempt(&mut attempts).await);
        }

        fs::remove_file(&parent).unwrap();
        fs::create_dir(&parent).unwrap();
        advance(PERSIST_INTERVAL).await;
        assert!(next_attempt(&mut attempts).await);
        assert_eq!(
            store.load().unwrap().state.node_id.as_deref(),
            Some("warning-fixture")
        );

        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        request_save();
        assert!(!next_attempt(&mut attempts).await);
        advance(PERSIST_INTERVAL).await;
        assert!(!next_attempt(&mut attempts).await);

        fs::remove_dir(&path).unwrap();
        advance(PERSIST_INTERVAL).await;
        assert!(next_attempt(&mut attempts).await);
        drop(members);
        drop(updates);
        tokio::time::timeout(Duration::from_secs(2), writer)
            .await
            .expect("writer joins after a healthy save and both owners close")
            .unwrap()
            .unwrap();
        assert!(matches!(
            attempts.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        assert_eq!(
            store.load().unwrap().state.node_id.as_deref(),
            Some("warning-fixture")
        );
    }

    #[test]
    fn membership_snapshot_preserves_metrics_and_removes_departed_confirmed_peers() {
        let saved = KnownPeer {
            id: "seen".into(),
            address: "127.0.0.1:7946".into(),
            rtt_ms: Some(12.0),
            coord: Some(vec![1.0, 0.0, 0.0]),
        };
        let unseen = KnownPeer {
            id: "unseen".into(),
            address: "127.0.0.1:7947".into(),
            rtt_ms: None,
            coord: None,
        };
        let mut state = FileState {
            peers: vec![saved.clone(), unseen.clone()],
            ..Default::default()
        };
        let mut hints = BTreeMap::from([(saved.id.clone(), saved), (unseen.id.clone(), unseen)]);
        let member = Arc::new(Member {
            id: "seen".into(),
            alias: None,
            address: "127.0.0.1:7950".into(),
            namespace: "default".into(),
        });
        merge_peer_snapshot(&mut state, &mut hints, &[member]);
        assert_eq!(state.peers[0].address, "127.0.0.1:7950");
        assert_eq!(state.peers[0].rtt_ms, Some(12.0));
        assert_eq!(state.peers[0].coord.as_deref(), Some(&[1.0, 0.0, 0.0][..]));
        assert_eq!(hints.len(), 1);
        merge_peer_snapshot(&mut state, &mut hints, &[]);
        assert_eq!(state.peers.len(), 1);
        assert_eq!(state.peers[0].id, "unseen");
    }
}
