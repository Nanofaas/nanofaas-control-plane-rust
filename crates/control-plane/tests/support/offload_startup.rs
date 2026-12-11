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

    let startup = timeout(Duration::from_secs(5), start_offload_and_membership(&state))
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
