//! Lifecycle of the private membership preview and its durable peer hints.

use std::{
    collections::BTreeMap,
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
    p2p_bootstrap_policy::{StartupInput, resolve},
    p2p_endpoint::{self, ApplicationEndpoint, Endpoint},
    p2p_file_format::{FileState, KnownPeer, P2pFile},
    p2p_membership_service::{
        ApplicationEndpointPublication, ApplicationResponder, ApplicationRoute, MembershipService,
        ParticipationState,
    },
    p2p_membership_sync::Member,
    p2p_neighbors::{NeighborSettings, PeerTable},
    p2p_node::P2pNode,
    p2p_node_cache::{LocalInformationReader, LocalNodeInformation},
    p2p_peer_mode::PeerMode,
    p2p_remote_information::{
        LatencySchedule, OverrideSnapshot, OverrideSource, OverrideUpdate, PING_TOPIC,
        PeerSelection, RemoteNodeInformation, RemotePublication, TOPIC,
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
    #[cfg(feature = "offload-runtime-preview")]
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
                ApplicationEndpoint::new(&id, uri).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid P2P invocation endpoint",
                    )
                })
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
        routes.extend(extra_routes(selected));
        let service = MembershipService::start_with_host_and_publication(
            SocketAddr::new(bind_ip, settings.port),
            local,
            resolved.seeds,
            PREVIEW_CAPACITY,
            Some(host),
            Some(ApplicationResponder::new(routes)),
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
                if let Err(error) = save_snapshot(&store, state.clone()).await {
                    eprintln!("warning: could not save the P2P node identity: {error}");
                    dirty = true;
                }
            }
            let (source, updates) = remote_information.override_updates();
            Some(tokio::spawn(persist_members(
                store,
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
        Ok(Some(Self {
            service,
            information,
            local_information,
            remote_information,
            #[cfg(feature = "offload-runtime-preview")]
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

    #[cfg(feature = "offload-runtime-preview")]
    pub(crate) fn local_endpoint(&self) -> Option<Arc<Endpoint>> {
        self.active_endpoint_reader()()
    }

    /// Read the membership owner's current application session without I/O.
    /// The same publication serves the endpoint wire responder.
    #[cfg(feature = "offload-runtime-preview")]
    pub(crate) fn active_endpoint_reader(
        &self,
    ) -> impl Fn() -> Option<Arc<Endpoint>> + Clone + Send + Sync + use<> {
        let session = self.application_session.clone();
        move || {
            let session = session.as_ref()?;
            session.has_changed().ok()?;
            session.borrow().clone()
        }
    }

    #[cfg(feature = "offload-runtime-preview")]
    pub(crate) fn endpoint_reader(&self) -> impl Fn() -> Vec<Arc<Endpoint>> + Clone + use<> {
        self.remote_information.endpoint_reader()
    }

    #[cfg(feature = "offload-runtime-preview")]
    pub(crate) fn application_client(&self) -> crate::p2p_application_requests::ApplicationClient {
        self.service.application_client()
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

async fn persist_members(
    store: Arc<P2pStateFile>,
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
            match save_snapshot(&store, state.clone()).await {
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

async fn save_snapshot(store: &Arc<P2pStateFile>, state: FileState) -> io::Result<()> {
    let store = Arc::clone(store);
    spawn_blocking(move || {
        store.save(state).map_err(|error| match error {
            ReplaceError::NotCommitted(error) | ReplaceError::CommitUncertain(error) => error,
        })
    })
    .await
    .map_err(io::Error::other)?
}

#[cfg(test)]
mod tests {
    use super::*;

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
        #[cfg(not(feature = "offload-runtime-preview"))]
        let runtime = MembershipRuntime::start(&state).await.unwrap().unwrap();
        #[cfg(feature = "offload-runtime-preview")]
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

        #[cfg(feature = "offload-runtime-preview")]
        let reader = {
            let client = peer.application_client();
            let timeout = Duration::from_secs(2);
            let advertised = client
                .request("edge", p2p_endpoint::TOPIC, vec![], timeout)
                .await
                .unwrap();
            assert_eq!(advertised, runtime.local_endpoint().unwrap().encode());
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
        #[cfg(feature = "offload-runtime-preview")]
        assert!(reader().is_empty());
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
