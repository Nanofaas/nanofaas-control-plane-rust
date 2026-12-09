//! Compose the private manual one-shot preview with the existing server owners.

use std::{io, sync::Arc, time::Duration};

use axum::Router;
use tokio::sync::mpsc;

use crate::{
    AppState,
    offload_epoch_lifecycle::{
        ClockHealth, EpochTopic, LogicalEpochService, LogicalEpochs, PeerContact, ScheduleTransport,
    },
    offload_invocation::OffloadIngress,
    offload_p2p_ingress::{AuctionIngress, INITIATION_TOPIC, ScheduleIngress},
    p2p_application_requests::PeerSelection,
    p2p_membership_runtime::MembershipRuntime,
    p2p_membership_service::ApplicationRoute,
};

pub(crate) struct OffloadRuntime {
    ingress: AuctionIngress,
    scheduled_ingress: ScheduleIngress,
    owner: LogicalEpochService,
    admin: Router,
}

impl OffloadRuntime {
    pub(crate) async fn start_with_membership(
        state: &AppState,
    ) -> io::Result<(Option<MembershipRuntime>, Option<Self>)> {
        let settings = &state.config().offload_one_shot;
        if !settings.enabled {
            return Ok((MembershipRuntime::start(state).await?, None));
        }
        let ingress = AuctionIngress::new();
        let scheduled_ingress = ScheduleIngress::new();
        let membership = MembershipRuntime::start_with_routes(state, |selected| {
            Self::routes(
                &ingress,
                &scheduled_ingress,
                selected,
                settings.peer_timeout,
            )
        })
        .await?
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "one-shot requires membership")
        })?;
        match Self::start(state, &membership, ingress, scheduled_ingress) {
            Ok(runtime) => Ok((Some(membership), Some(runtime))),
            Err(error) => {
                let _ = membership.close().await;
                Err(error)
            }
        }
    }

    fn routes(
        ingress: &AuctionIngress,
        scheduled_ingress: &ScheduleIngress,
        selected: PeerSelection,
        wait: Duration,
    ) -> Vec<ApplicationRoute> {
        let mut routes = [
            EpochTopic::LegacyAuction,
            EpochTopic::LegacyReadiness,
            EpochTopic::Auction,
            EpochTopic::Readiness,
        ]
        .into_iter()
        .map(|topic| {
            let selected = Arc::clone(&selected);
            ingress.route_for(topic, move |member| selected(member), wait)
        })
        .collect::<Vec<_>>();
        routes.push(scheduled_ingress.route(move |member| selected(member), wait));
        routes
    }

    fn start(
        state: &AppState,
        membership: &MembershipRuntime,
        ingress: AuctionIngress,
        scheduled_ingress: ScheduleIngress,
    ) -> io::Result<Self> {
        let settings = &state.config().offload_one_shot;
        membership
            .local_endpoint()
            .filter(|endpoint| endpoint.node_id == state.config().forecasting.node_id)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "the advertised endpoint and forecasting must use the same node id",
                )
            })?;
        let clock = settings
            .clock_threshold
            .and_then(|threshold| jiff::SignedDuration::try_from(threshold).ok())
            .zip(jiff::SignedDuration::try_from(settings.clock_max_age).ok())
            .and_then(|(threshold, max_age)| ClockHealth::new(threshold, max_age))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid one-shot clock bounds")
            })?;

        let (sender, inbox) = mpsc::channel(1);
        let client = membership.application_client();
        let endpoints = membership.endpoint_reader();
        let current_peers = endpoints.clone();
        let roster = move || {
            Arc::new(
                endpoints()
                    .into_iter()
                    .map(|endpoint| (endpoint.node_id.clone(), contact(&endpoint)))
                    .collect(),
            )
        };
        let peer_timeout = settings.peer_timeout;
        let schedule_client = client.clone();
        let active_endpoint = membership.active_endpoint_reader();
        let contact_endpoint = active_endpoint.clone();
        let active_contact = move || contact_endpoint().map(|endpoint| contact(endpoint.as_ref()));
        let schedule = ScheduleTransport::new(
            active_contact.clone(),
            roster.clone(),
            move |peer, bytes| {
                let client = schedule_client.clone();
                async move {
                    client
                        .request(&peer, INITIATION_TOPIC, bytes.to_vec(), peer_timeout)
                        .await
                        .ok()
                }
            },
        );
        let owner = LogicalEpochService::start(
            LogicalEpochs::unclaimed(
                settings.drain_grace,
                settings.preparation_budget,
                peer_timeout,
            ),
            state.clone(),
            inbox,
            move |topic, peer, bytes| {
                let client = client.clone();
                async move {
                    client
                        .request(&peer, topic.wire(), bytes.to_vec(), peer_timeout)
                        .await
                        .ok()
                }
            },
            // Selection is checked on ingress. The session owner compares the
            // live, detached roster with the snapshot captured at preparation.
            || true,
            clock,
            Some(schedule),
        );
        let admin = owner.administrative_routes_with_active_endpoint(roster, active_contact);
        state.attach_offload_ingress(
            OffloadIngress::new(
                Arc::clone(state.offload_inputs()),
                owner.route_view(),
                active_endpoint,
            )
            .with_peer_endpoints(current_peers),
        );
        ingress.publish(Some(sender));
        scheduled_ingress.publish(owner.initiation_inbox());
        Ok(Self {
            ingress,
            scheduled_ingress,
            owner,
            admin,
        })
    }

    pub(crate) fn admin_routes(&self) -> Router {
        self.admin.clone()
    }

    pub(crate) async fn close(mut self) -> io::Result<()> {
        self.ingress.publish(None);
        self.scheduled_ingress.publish(None);
        self.owner
            .shutdown_final()
            .await
            .map_err(|error| io::Error::other(format!("one-shot shutdown failed: {error:?}")))
    }
}

fn contact(endpoint: &crate::p2p_endpoint::Endpoint) -> PeerContact {
    PeerContact {
        incarnation: endpoint.incarnation.clone(),
        invocation_uri: Some(endpoint.invocation_url()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{Config, ForecastingConfig, OneShotRuntimeConfig, P2pMembershipConfig},
        p2p_state_file::P2pStateFile,
    };
    use std::{fs, path::PathBuf};
    use tokio::{net::TcpListener, time::timeout};

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn offload_failure_after_membership_start_releases_the_p2p_listener() {
        let reservation = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let address = reservation.local_addr().unwrap();
        let scratch = std::env::temp_dir().join(format!(
            "nanofaas-offload-startup-{}-{:016x}",
            std::process::id(),
            rand::random::<u64>(),
        ));
        fs::create_dir(&scratch).unwrap();
        let scratch = Scratch(scratch);
        let path = scratch.0.join("p2p.yaml");
        let state = AppState::new(Config {
            experimental_in_memory: true,
            p2p_membership: P2pMembershipConfig {
                enabled: true,
                external_host: Some("127.0.0.1".into()),
                node_id: Some("membership-edge".into()),
                invocation_uri: Some("http://127.0.0.1:8080/".into()),
                port: address.port(),
                state_file: Some(path.clone()),
                ..P2pMembershipConfig::default()
            },
            forecasting: ForecastingConfig {
                enabled: true,
                node_id: "forecasting-edge".into(),
                window: Duration::from_secs(1),
                max_age: Duration::from_secs(60),
                ..ForecastingConfig::default()
            },
            offload_one_shot: OneShotRuntimeConfig {
                enabled: true,
                peer_timeout: Duration::from_millis(100),
                preparation_budget: Duration::from_secs(1),
                clock_threshold: Some(Duration::from_millis(100)),
                clock_max_age: Duration::from_secs(60),
                ..OneShotRuntimeConfig::default()
            },
            ..Config::default()
        })
        .await
        .unwrap();
        drop(reservation);

        let startup = timeout(
            Duration::from_secs(5),
            OffloadRuntime::start_with_membership(&state),
        )
        .await
        .expect("failed startup must finish its cleanup");
        let Err(error) = startup else {
            panic!("mismatched advertised and forecasting IDs must fail startup");
        };
        // This validation runs after the real membership listener binds.
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "the advertised endpoint and forecasting must use the same node id"
        );
        // The membership runtime saves this identity after binding. Its
        // presence distinguishes partial startup from pre-bind validation.
        let saved = P2pStateFile::new(path).load().unwrap();
        assert_eq!(saved.state.node_id.as_deref(), Some("membership-edge"));
        let listener = TcpListener::bind(address)
            .await
            .expect("P2P port must be reusable in the same live runtime");
        drop(listener);
        state.begin_shutdown();
        state.join_shutdown().await.unwrap();
    }
}
