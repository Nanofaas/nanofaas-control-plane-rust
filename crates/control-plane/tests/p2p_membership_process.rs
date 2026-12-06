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

async fn wait_for_active_peer(api: SocketAddr, id: &str) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(16), async {
        loop {
            let peers = request(api, "GET", "/v1/admin/p2p/peers", &[], &[]).await;
            assert_eq!(peers.status, 200, "{}", peers.text());
            if let Some(peer) = peers
                .json()
                .as_array()
                .unwrap()
                .iter()
                .find(|peer| peer["id"] == id && peer["active"] == true)
            {
                break peer.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("peer becomes selectable in the live membership roster")
}

async fn wait_for_absent_peer(api: SocketAddr, id: &str) {
    tokio::time::timeout(Duration::from_secs(16), async {
        loop {
            let peers = request(api, "GET", "/v1/admin/p2p/peers", &[], &[]).await;
            assert_eq!(peers.status, 200, "{}", peers.text());
            if peers
                .json()
                .as_array()
                .unwrap()
                .iter()
                .all(|peer| peer["id"] != id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("departed peer disappears from the live membership roster");
}

async fn wait_for_local_information(api: SocketAddr) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let information = request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await;
            assert_eq!(information.status, 200, "{}", information.text());
            let functions = &information.json()["functions"];
            if functions["status"] != "DISABLED" && functions["reasonCode"] != "INACTIVE" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("local information refreshes after reactivation");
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
async fn admin_config_patch_updates_projections_and_survives_restart() {
    let route = "/v1/admin/p2p/config";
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
    std::fs::write(&path, "config: {maxNeighbors: 0, shareFunctions: false}\n").unwrap();
    let mut args = membership_args(api, management, free_addr(), "edge");
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        format!("--nanofaas.p2p.seeds={seed_addr}"),
        format!("--nanofaas.p2p.state-file={}", path.display()),
    ]);
    let mut edge = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;

    let peer = wait_for_peer(api, "seed").await;
    assert_eq!(peer["active"], false);
    assert_eq!(peer["reason"], "over-max-neighbors");

    let content_type = [("Content-Type".into(), "application/json".into())];
    let patch = |body: serde_json::Value| {
        let headers = content_type.clone();
        async move {
            request(
                api,
                "PATCH",
                route,
                &headers,
                &serde_json::to_vec(&body).unwrap(),
            )
            .await
        }
    };
    let config = || async { request(api, "GET", route, &[], &[]).await };
    let get_information =
        || async { request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await };

    // An invalid patch rejects the whole body without touching any projection.
    let invalid = patch(serde_json::json!({"maxNeighbors": -1, "shareFunctions": true})).await;
    assert_eq!(invalid.status, 400, "{}", invalid.text());
    assert_eq!(
        invalid.json(),
        serde_json::json!({"error": "maxNeighbors must be an integer >= 0 or null"})
    );
    let unchanged = config().await;
    assert_eq!(unchanged.status, 200, "{}", unchanged.text());
    assert_eq!(
        unchanged.json(),
        serde_json::json!({
            "effective": {
                "maxNeighbors": 0,
                "maxLatencyMs": null,
                "shareFunctions": false,
                "shareImages": false,
                "shareResources": false
            },
            "overrides": {}
        })
    );
    let peer = wait_for_peer(api, "seed").await;
    assert_eq!(peer["active"], false);
    assert_eq!(peer["reason"], "over-max-neighbors");
    let information = get_information().await;
    assert_eq!(information.status, 200, "{}", information.text());
    assert_eq!(information.json()["functions"]["status"], "DISABLED");

    // A valid patch updates selection and the served local cache before the
    // response is returned.
    let applied = patch(serde_json::json!({
        "maxNeighbors": 1,
        "maxLatencyMs": null,
        "shareFunctions": true
    }))
    .await;
    assert_eq!(applied.status, 200, "{}", applied.text());
    assert_eq!(
        applied.json()["effective"],
        serde_json::json!({
            "maxNeighbors": 1,
            "maxLatencyMs": null,
            "shareFunctions": true,
            "shareImages": false,
            "shareResources": false
        })
    );
    assert_eq!(
        applied.json()["overrides"],
        serde_json::json!({
            "maxNeighbors": 1,
            "maxLatencyMs": null,
            "shareFunctions": true
        })
    );
    let peer = wait_for_peer(api, "seed").await;
    assert_eq!(peer["active"], true);
    assert_eq!(peer["reason"], "selected");
    let information = get_information().await;
    assert_eq!(information.status, 200, "{}", information.text());
    assert_ne!(information.json()["functions"]["status"], "DISABLED");

    // An explicit null removes the limit, and a peer override in the same file
    // must survive the next orderly shutdown.
    let mode_body = serde_json::to_vec(&serde_json::json!({"mode": "EXCLUDED"})).unwrap();
    let (reset, disabled, mode) = tokio::join!(
        patch(serde_json::json!({"maxNeighbors": null})),
        patch(serde_json::json!({"shareFunctions": false})),
        request(
            api,
            "PUT",
            "/v1/admin/p2p/peers/seed",
            &content_type,
            &mode_body,
        ),
    );
    assert_eq!(reset.status, 200, "{}", reset.text());
    assert_eq!(
        reset.json()["effective"]["maxNeighbors"],
        serde_json::Value::Null
    );
    assert_eq!(
        reset.json()["overrides"]["maxNeighbors"],
        serde_json::Value::Null
    );
    assert_eq!(disabled.status, 200, "{}", disabled.text());
    assert_eq!(mode.status, 200, "{}", mode.text());
    let information = get_information().await;
    assert_eq!(information.status, 200, "{}", information.text());
    assert_eq!(information.json()["functions"]["status"], "DISABLED");
    assert_eq!(
        information.json()["functions"]["data"],
        serde_json::Value::Null
    );

    edge.sigterm();
    assert!(edge.wait(Duration::from_secs(5)).await.status.success());
    let saved: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(saved["config"]["maxNeighbors"], 0);
    assert_eq!(saved["config"]["shareFunctions"], false);
    assert_eq!(
        saved["state"]["overrides"]["maxNeighbors"],
        serde_json::Value::Null
    );
    assert_eq!(saved["state"]["overrides"]["shareFunctions"], false);
    assert_eq!(saved["state"]["peerModes"]["seed"], "EXCLUDED");

    let mut restarted = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let restored = config().await;
    assert_eq!(restored.status, 200, "{}", restored.text());
    assert_eq!(
        restored.json()["effective"]["maxNeighbors"],
        serde_json::Value::Null
    );
    assert_eq!(restored.json()["effective"]["shareFunctions"], false);
    assert_eq!(
        restored.json()["overrides"]["maxNeighbors"],
        serde_json::Value::Null
    );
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

#[tokio::test]
async fn admin_overrides_delete_restores_operator_config_and_survives_restart() {
    let route = "/v1/admin/p2p/overrides";
    let config_route = "/v1/admin/p2p/config";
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
    std::fs::write(
        &path,
        "config: {maxNeighbors: 1, shareFunctions: true, peers: [{id: seed, mode: EXCLUDED}]}\n",
    )
    .unwrap();
    let mut args = membership_args(api, management, free_addr(), "edge");
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        format!("--nanofaas.p2p.seeds={seed_addr}"),
        format!("--nanofaas.p2p.state-file={}", path.display()),
    ]);
    let mut edge = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    assert_eq!(wait_for_peer(api, "seed").await["mode"], "EXCLUDED");

    let content_type = [("Content-Type".into(), "application/json".into())];
    let patch = |body: serde_json::Value| {
        let headers = content_type.clone();
        async move {
            request(
                api,
                "PATCH",
                config_route,
                &headers,
                &serde_json::to_vec(&body).unwrap(),
            )
            .await
        }
    };
    let config = || async { request(api, "GET", config_route, &[], &[]).await };
    let get_information =
        || async { request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await };
    let set_mode = |id: &'static str, mode: &'static str| {
        let headers = content_type.clone();
        async move {
            request(
                api,
                "PUT",
                &format!("/v1/admin/p2p/peers/{id}"),
                &headers,
                &serde_json::to_vec(&serde_json::json!({"mode": mode})).unwrap(),
            )
            .await
        }
    };

    // Both runtime override sets are nonempty before the reset.
    let applied = patch(serde_json::json!({"maxNeighbors": 0, "shareFunctions": false})).await;
    assert_eq!(applied.status, 200, "{}", applied.text());
    let update = set_mode("seed", "FORCE_ACTIVE").await;
    assert_eq!(update.status, 200, "{}", update.text());
    let old_mode = set_mode("old-only", "EXCLUDED").await;
    assert_eq!(old_mode.status, 200, "{}", old_mode.text());
    let overridden = config().await;
    assert_eq!(overridden.status, 200, "{}", overridden.text());
    assert_eq!(overridden.json()["effective"]["maxNeighbors"], 0);
    assert_eq!(overridden.json()["effective"]["shareFunctions"], false);
    assert_eq!(overridden.json()["overrides"]["maxNeighbors"], 0);
    assert_eq!(overridden.json()["overrides"]["shareFunctions"], false);
    let peer = wait_for_peer(api, "seed").await;
    assert_eq!(peer["mode"], "FORCE_ACTIVE");
    assert_eq!(peer["active"], true);
    assert_eq!(peer["reason"], "forced");
    assert_eq!(
        get_information().await.json()["functions"]["status"],
        "DISABLED"
    );

    // The reset is ordered with PATCH and PUT through the same owners and
    // returns the same view as GET /config.
    let cleared = request(api, "DELETE", route, &[], &[]).await;
    assert_eq!(cleared.status, 200, "{}", cleared.text());
    let expected = serde_json::json!({
        "effective": {
            "maxNeighbors": 1,
            "maxLatencyMs": null,
            "shareFunctions": true,
            "shareImages": false,
            "shareResources": false
        },
        "overrides": {}
    });
    assert_eq!(cleared.json(), expected);
    let after = config().await;
    assert_eq!(after.status, 200, "{}", after.text());
    assert_eq!(after.json(), expected);
    let peer = wait_for_peer(api, "seed").await;
    assert_eq!(peer["mode"], "EXCLUDED");
    assert_eq!(peer["active"], false);
    assert_eq!(peer["reason"], "excluded");
    let information = get_information().await;
    assert_eq!(information.status, 200, "{}", information.text());
    assert_ne!(information.json()["functions"]["status"], "DISABLED");

    // Operator configuration and operator peer modes survive, while both
    // runtime override sets are durably removed.
    let later = set_mode("seed", "FORCE_ACTIVE").await;
    assert_eq!(later.status, 200, "{}", later.text());
    assert_eq!(wait_for_peer(api, "seed").await["mode"], "FORCE_ACTIVE");

    edge.sigterm();
    assert!(edge.wait(Duration::from_secs(5)).await.status.success());
    let saved: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(saved["config"]["maxNeighbors"], 1);
    assert_eq!(saved["config"]["shareFunctions"], true);
    assert_eq!(saved["config"]["peers"][0]["id"], "seed");
    assert_eq!(saved["config"]["peers"][0]["mode"], "EXCLUDED");
    assert_eq!(saved["state"]["overrides"], serde_json::json!({}));
    assert_eq!(
        saved["state"]["peerModes"],
        serde_json::json!({"seed": "FORCE_ACTIVE"})
    );

    let mut restarted = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let restored = config().await;
    assert_eq!(restored.status, 200, "{}", restored.text());
    assert_eq!(restored.json(), expected);
    assert_eq!(wait_for_peer(api, "seed").await["mode"], "FORCE_ACTIVE");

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

#[tokio::test]
async fn participation_state_route_orders_projections_departure_and_rejoin() {
    let route = "/v1/admin/p2p/state";
    let content_type = [("Content-Type".into(), "application/json".into())];

    // The state route shares the existing administration gate.
    let (api, management) = free_addr_pair();
    let mut args = membership_args(api, management, free_addr(), "edge");
    args.push("--nanofaas.p2p.share-functions=true".into());
    let mut disabled = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    assert_eq!(request(api, "GET", route, &[], &[]).await.status, 404);
    assert_eq!(
        request(api, "PUT", route, &content_type, br#"{"state":"ISOLATED"}"#,)
            .await
            .status,
        404
    );
    disabled.sigterm();
    assert!(disabled.wait(Duration::from_secs(5)).await.status.success());

    let (seed_api, seed_management) = free_addr_pair();
    let seed_addr = free_addr();
    let mut seed_args = membership_args(seed_api, seed_management, seed_addr, "seed");
    seed_args.push("--nanofaas.p2p.admin.enabled=true".into());
    let mut seed = ServerProcess::spawn(&seed_args, &[]);
    wait_until_ready(seed_management).await;

    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        format!("--nanofaas.p2p.seeds={seed_addr}"),
    ]);
    let mut edge = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    wait_for_active_peer(api, "seed").await;
    wait_for_active_peer(seed_api, "edge").await;

    let get_state = || async { request(api, "GET", route, &[], &[]).await };
    let put_state = |body: &'static [u8]| {
        let headers = content_type.clone();
        async move { request(api, "PUT", route, &headers, body).await }
    };

    let initial = get_state().await;
    assert_eq!(initial.status, 200, "{}", initial.text());
    assert_eq!(initial.json(), serde_json::json!({"state": "ACTIVE"}));

    for body in [
        &b""[..],
        &b"{"[..],
        &b"[]"[..],
        &b"\"ISOLATED\""[..],
        &b"{\"state\":\"isolated\"}"[..],
        &b"{\"state\":\"ACTIVE\",\"extra\":true}"[..],
        &b"{\"state\":1}"[..],
        &b"{}"[..],
    ] {
        let response = put_state(body).await;
        assert_eq!(response.status, 400, "body={body:?}: {}", response.text());
    }
    assert_eq!(
        get_state().await.json(),
        serde_json::json!({"state": "ACTIVE"})
    );

    let isolated = put_state(br#"{"state":"ISOLATED"}"#).await;
    assert_eq!(isolated.status, 200, "{}", isolated.text());
    assert_eq!(isolated.json(), serde_json::json!({"state": "ISOLATED"}));
    assert_eq!(
        get_state().await.json(),
        serde_json::json!({"state": "ISOLATED"})
    );
    // Known rows stay visible but no selection or application path uses them.
    let peer = wait_for_peer(api, "seed").await;
    assert_eq!(peer["active"], false);
    assert_eq!(peer["reason"], "unavailable");
    let remote = request(api, "GET", "/v1/admin/p2p/peers/seed/information", &[], &[]).await;
    assert_eq!(remote.status, 200, "{}", remote.text());
    assert_eq!(remote.json()["state"], "INACTIVE");
    let local = request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await;
    assert_eq!(local.status, 200, "{}", local.text());
    assert_eq!(local.json()["functions"]["status"], "UNAVAILABLE");
    assert_eq!(local.json()["functions"]["reasonCode"], "INACTIVE");
    assert_eq!(local.json()["functions"]["data"], serde_json::Value::Null);
    assert_eq!(local.json()["images"]["status"], "DISABLED");
    assert_eq!(local.json()["resources"]["status"], "DISABLED");

    let active = put_state(br#"{"state":"ACTIVE"}"#).await;
    assert_eq!(active.status, 200, "{}", active.text());
    assert_eq!(active.json(), serde_json::json!({"state": "ACTIVE"}));
    wait_for_active_peer(api, "seed").await;
    wait_for_local_information(api).await;

    let left = put_state(br#"{"state":"LEFT"}"#).await;
    assert_eq!(left.status, 200, "{}", left.text());
    assert_eq!(left.json(), serde_json::json!({"state": "LEFT"}));
    assert_eq!(
        get_state().await.json(),
        serde_json::json!({"state": "LEFT"})
    );
    let peers = request(api, "GET", "/v1/admin/p2p/peers", &[], &[]).await;
    assert_eq!(peers.status, 200, "{}", peers.text());
    assert_eq!(peers.json(), serde_json::json!([]));
    wait_for_absent_peer(seed_api, "edge").await;
    let local = request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await;
    assert_eq!(local.json()["functions"]["reasonCode"], "INACTIVE");

    let rejoined = put_state(br#"{"state":"ACTIVE"}"#).await;
    assert_eq!(rejoined.status, 200, "{}", rejoined.text());
    assert_eq!(
        get_state().await.json(),
        serde_json::json!({"state": "ACTIVE"})
    );
    wait_for_active_peer(api, "seed").await;
    wait_for_active_peer(seed_api, "edge").await;
    wait_for_local_information(api).await;

    edge.sigterm();
    seed.sigterm();
    assert!(edge.wait(Duration::from_secs(5)).await.status.success());
    assert!(seed.wait(Duration::from_secs(5)).await.status.success());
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
