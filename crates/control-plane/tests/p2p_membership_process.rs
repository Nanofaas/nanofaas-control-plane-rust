//! Exercise startup neighbor policy through two real control-plane processes.
#![cfg(all(unix, feature = "p2p-membership-preview"))]

mod common;

use common::process::{ServerProcess, free_addr, free_addr_pair, volatile_args, wait_until_ready};
use common::request;
use std::{net::SocketAddr, time::Duration};

fn membership_args(
    api: SocketAddr,
    management: SocketAddr,
    membership: SocketAddr,
    id: &str,
) -> Vec<String> {
    let mut args = volatile_args(api, management);
    args.extend([
        "--nanofaas.p2p.enabled=true".into(),
        "--nanofaas.p2p.external-host=127.0.0.1".into(),
        format!("--nanofaas.p2p.port={}", membership.port()),
        format!("--nanofaas.p2p.node-id={id}"),
    ]);
    args
}

#[tokio::test]
async fn zero_configured_neighbors_keeps_the_seed_inactive_in_the_live_roster() {
    let (seed_api, seed_management) = free_addr_pair();
    let seed_addr = free_addr();
    let mut seed = ServerProcess::spawn(
        &membership_args(seed_api, seed_management, seed_addr, "seed"),
        &[],
    );
    wait_until_ready(seed_management).await;

    let (api, management) = free_addr_pair();
    let mut args = membership_args(api, management, free_addr(), "edge");
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        format!("--nanofaas.p2p.seeds={seed_addr}"),
    ]);
    let mut edge = ServerProcess::spawn(&args, &[("NANOFAAS_P2P_MAXNEIGHBORS", "0")]);
    wait_until_ready(management).await;

    let peer = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let peers = request(api, "GET", "/v1/admin/p2p/peers", &[], &[]).await;
            assert_eq!(peers.status, 200, "{}", peers.text());
            if let Some(seed) = peers
                .json()
                .as_array()
                .unwrap()
                .iter()
                .find(|peer| peer["id"] == "seed")
            {
                break seed.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("seed appears in the live membership roster");

    assert_eq!(peer["active"], false);
    assert_eq!(peer["reason"], "over-max-neighbors");

    edge.sigterm();
    seed.sigterm();
    assert!(edge.wait(Duration::from_secs(5)).await.status.success());
    assert!(seed.wait(Duration::from_secs(5)).await.status.success());
}
