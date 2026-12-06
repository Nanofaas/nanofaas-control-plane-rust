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

async fn wait_for_peer(api: SocketAddr, id: &str) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let peers = request(api, "GET", "/v1/admin/p2p/peers", &[], &[]).await;
            assert_eq!(peers.status, 200, "{}", peers.text());
            if let Some(seed) = peers
                .json()
                .as_array()
                .unwrap()
                .iter()
                .find(|peer| peer["id"] == id)
            {
                break seed.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("peer appears in the live membership roster")
}

struct TestDirectory(std::path::PathBuf);

impl TestDirectory {
    fn new(port: u16) -> Self {
        let path =
            std::env::temp_dir().join(format!("nanofaas-p2p-state-{}-{port}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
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

    let peer = wait_for_peer(api, "seed").await;

    assert_eq!(peer["active"], false);
    assert_eq!(peer["reason"], "over-max-neighbors");

    edge.sigterm();
    seed.sigterm();
    assert!(edge.wait(Duration::from_secs(5)).await.status.success());
    assert!(seed.wait(Duration::from_secs(5)).await.status.success());
}

#[tokio::test]
async fn admin_config_reports_effective_policy_and_explicit_null_overrides() {
    let route = "/v1/admin/p2p/config";
    let (api, management) = free_addr_pair();
    let mut args = membership_args(api, management, free_addr(), "edge");
    let mut disabled = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    assert_eq!(request(api, "GET", route, &[], &[]).await.status, 404);
    disabled.sigterm();
    assert!(disabled.wait(Duration::from_secs(5)).await.status.success());

    let dir = TestDirectory::new(api.port());
    let path = dir.0.join("p2p.yaml");
    std::fs::write(
        &path,
        "config: {maxNeighbors: 2, shareFunctions: true}\nstate: {overrides: {maxLatencyMs: null, shareImages: true}}\n",
    )
    .unwrap();
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        "--nanofaas.p2p.max-neighbors=3".into(),
        "--nanofaas.p2p.max-latency-ms=80".into(),
        format!("--nanofaas.p2p.state-file={}", path.display()),
    ]);
    let mut enabled = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let config = request(api, "GET", route, &[], &[]).await;
    assert_eq!(config.status, 200, "{}", config.text());
    assert_eq!(
        config.json(),
        serde_json::json!({
            "effective": {
                "maxNeighbors": 2,
                "maxLatencyMs": null,
                "shareFunctions": true,
                "shareImages": true,
                "shareResources": false
            },
            "overrides": {"maxLatencyMs": null, "shareImages": true}
        })
    );
    enabled.sigterm();
    assert!(enabled.wait(Duration::from_secs(5)).await.status.success());
}

#[tokio::test]
async fn peer_modes_exceed_the_old_cap_and_last_update_survives_shutdown() {
    let (seed_api, seed_management) = free_addr_pair();
    let seed_addr = free_addr();
    let mut seed = ServerProcess::spawn(
        &membership_args(seed_api, seed_management, seed_addr, "seed"),
        &[],
    );
    wait_until_ready(seed_management).await;

    let (api, management) = free_addr_pair();
    let dir = TestDirectory::new(api.port());
    let path = dir.0.join("p2p.yaml");
    std::fs::write(&path, "config: {maxNeighbors: 2}\n").unwrap();
    let mut args = membership_args(api, management, free_addr(), "edge");
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        format!("--nanofaas.p2p.seeds={seed_addr}"),
        format!("--nanofaas.p2p.state-file={}", path.display()),
    ]);
    let mut edge = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    assert_eq!(wait_for_peer(api, "seed").await["mode"], "AUTO");

    let content_type = [("Content-Type".into(), "application/json".into())];
    let set_mode = |id: String, mode: &'static str| {
        let headers = content_type.clone();
        async move {
            request(
                api,
                "PUT",
                &format!("/v1/admin/p2p/peers/{id}"),
                &headers,
                &serde_json::to_vec(&serde_json::json!({"mode":mode})).unwrap(),
            )
            .await
        }
    };
    for index in 0..18 {
        let id = format!("unknown-{index}");
        let update = set_mode(id.clone(), "EXCLUDED").await;
        assert_eq!(update.status, 200, "{id}: {}", update.text());
        assert_eq!(
            update.json(),
            serde_json::json!({"id":id,"mode":"EXCLUDED"})
        );
    }
    assert_eq!(set_mode("unknown-0".into(), "AUTO").await.status, 200);
    assert_eq!(set_mode("seed".into(), "auto").await.status, 400);

    let update = set_mode("seed".into(), "EXCLUDED").await;
    assert_eq!(update.status, 200, "{}", update.text());
    let seed_view = wait_for_peer(api, "seed").await;
    assert_eq!(seed_view["mode"], "EXCLUDED");
    assert_eq!(seed_view["active"], false);

    edge.sigterm();
    assert!(edge.wait(Duration::from_secs(5)).await.status.success());
    let saved: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(saved["config"]["maxNeighbors"], 2);
    let modes = saved["state"]["peerModes"].as_object().unwrap();
    assert_eq!(modes.len(), 18);
    assert!(!modes.contains_key("unknown-0"));
    assert_eq!(modes["unknown-17"], "EXCLUDED");
    assert_eq!(modes["seed"], "EXCLUDED");

    let mut restarted = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    assert_eq!(wait_for_peer(api, "seed").await["mode"], "EXCLUDED");
    restarted.sigterm();
    seed.sigterm();
    assert!(
        restarted
            .wait(Duration::from_secs(5))
            .await
            .status
            .success()
    );
    assert!(seed.wait(Duration::from_secs(5)).await.status.success());
}
