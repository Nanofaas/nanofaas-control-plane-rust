//! Lifecycle of the private membership preview and its durable peer hints.

use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
};

use axum::{
    extract::rejection::JsonRejection,
    http::StatusCode,
    response::{IntoResponse, Response},
};
#[cfg(offload_one_shot)]
use nanofaas_core_api::metrics::Family;
use serde_json::{Map, Value};
use tokio::sync::watch;
use tokio::task::{JoinHandle, spawn_blocking};

use crate::prometheus::{Collecting, Exposition, MetricSource};
use crate::{
    AppState,
    generation::format_uuid_v4,
    p2p_admin_settings::{AdminSettingsHandle, AdminSettingsRuntime, PatchFailure},
    p2p_api::{ApplicationRoute, Endpoint, PeerSelection},
    p2p_bootstrap_policy::{StartupInput, resolve},
    p2p_endpoint::{self, ApplicationEndpoint},
    p2p_file_format::P2pFile,
    p2p_membership_service::{
        ApplicationEndpointPublication, ApplicationResponder, MembershipService, ParticipationState,
    },
    p2p_membership_sync::Member,
    p2p_neighbors::{NeighborSettings, PeerTable},
    p2p_node::P2pNode,
    p2p_node_cache::{LocalInformationReader, LocalNodeInformation},
    p2p_node_collector::HostInformationSource,
    p2p_peer_mode::PeerMode,
    p2p_persistence::persist_members,
    p2p_remote_information::{
        LatencySchedule, PING_TOPIC, PeerMetricsReader, RemoteNodeInformation, RemotePublication,
        TOPIC,
    },
    p2p_settings::Sharing,
    p2p_state_file::{P2pStateFile, save_snapshot},
    p2p_vivaldi::Vivaldi,
};

const PREVIEW_CAPACITY: usize = 16;

pub(crate) struct MembershipRuntime {
    service: MembershipService,
    /// Present only when the admin API is disabled: the settings owner then
    /// closes the local-information worker itself.
    information: Option<LocalNodeInformation<HostInformationSource>>,
    local_information: LocalInformationReader,
    remote_information: RemoteNodeInformation,
    #[cfg(any(test, offload_one_shot))]
    selected: PeerSelection,
    #[cfg(offload_one_shot)]
    application_session: Option<watch::Receiver<Option<Arc<Endpoint>>>>,
    admin: Option<AdminSettingsRuntime>,
    writer: Option<JoinHandle<io::Result<()>>>,
}

/// Match Java's disabled admin gate without starting membership or parsing request bodies.
#[cfg(feature = "p2p-discovery")]
pub(crate) fn disabled_admin_routes() -> axum::Router {
    axum::Router::new().nest_service(
        "/v1/admin/p2p",
        axum::routing::any(|| async { StatusCode::NOT_FOUND }),
    )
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

        let store = match (&settings.state_file, &settings.state_record) {
            (Some(_), Some(_)) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "choose either nanofaas.p2p.state-file or nanofaas.p2p.state-record",
                ));
            }
            (Some(path), None) => Some(P2pStateFile::new(path.clone())),
            (None, Some(key)) => Some(P2pStateFile::Record {
                records: state.module_records().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "nanofaas.p2p.state-record requires a persistent catalog",
                    )
                })?,
                key: key.clone(),
            }),
            (None, None) => None,
        }
        .map(Arc::new);
        let file = if let Some(store) = store.as_ref().map(Arc::clone) {
            match spawn_blocking(move || store.load())
                .await
                .map_err(io::Error::other)?
            {
                Ok(file) => file,
                // Never replace an unreadable record with a newly generated identity.
                Err(error) if settings.state_record.is_some() => return Err(error),
                Err(error) => {
                    nanofaas_core_api::log_events::stderr(
                        nanofaas_core_api::log_events::Level::Warn,
                        format_args!(
                            "warning: could not read P2P state, using configured defaults: {error}"
                        ),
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
            nanofaas_core_api::log_events::stderr(
                nanofaas_core_api::log_events::Level::Warn,
                format_args!(
                    "warning: invalid P2P file limits, using configured defaults: {error:?}"
                ),
            );
        }
        if let Some(error) = resolved.overrides_error {
            nanofaas_core_api::log_events::stderr(
                nanofaas_core_api::log_events::Level::Warn,
                format_args!(
                    "warning: invalid saved P2P overrides, using configured settings: {error:?}"
                ),
            );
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
        let information =
            LocalNodeInformation::start(HostInformationSource(state.clone()), id.clone(), sharing);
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
                    nanofaas_core_api::log_events::stderr(
                        nanofaas_core_api::log_events::Level::Warn,
                        format_args!("warning: could not save the P2P node identity: {error}"),
                    );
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

    pub(crate) fn metrics_reader(&self) -> PeerMetricsReader {
        self.remote_information.metrics_reader()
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
    ParticipationState::from_payload(body.0).ok_or_else(invalid_state_body)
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

#[cfg(all(test, unix))]
#[path = "../../../../../modules/p2p-discovery/tests/support/p2p_three_nodes.rs"]
mod three_nodes_tests;

#[cfg(test)]
#[path = "../../../../../modules/p2p-discovery/tests/support/p2p_membership_runtime.rs"]
mod tests;

pub(crate) struct PeerMetrics(pub(crate) PeerMetricsReader);

impl MetricSource for PeerMetrics {
    fn families(&self) -> &'static [Family] {
        const {
            &[
                Family::gauge("p2p_peers", "Known P2P peers."),
                Family::gauge("p2p_peers_active", "Active P2P peers."),
                Family::gauge("p2p_peer_rtt_ms", "Peer round-trip time in milliseconds."),
            ]
        }
    }

    fn collect<'a>(&'a self, out: &'a mut Exposition) -> Collecting<'a> {
        Box::pin(async move {
            let snapshot =
                tokio::time::timeout(std::time::Duration::from_secs(1), self.0.snapshot());
            let Ok(peers) = snapshot.await else {
                return;
            };
            let active = peers.iter().filter(|peer| peer.active).count();
            out.sample("p2p_peers", &[], peers.len());
            out.sample("p2p_peers_active", &[], active);
            for peer in &peers {
                let rtt = peer.rtt_ms.unwrap_or(f64::NAN);
                out.sample("p2p_peer_rtt_ms", &[("peer", &peer.id)], rtt);
            }
        })
    }
}
