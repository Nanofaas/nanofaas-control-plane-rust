use common::process::{
    ServerProcess, free_addr, free_addr_pair, volatile_args_with_container_version_probe,
    wait_until_ready,
};
use common::request;
use std::{net::SocketAddr, time::Duration};

fn membership_args(
    api: SocketAddr,
    management: SocketAddr,
    membership: SocketAddr,
    id: &str,
) -> Vec<String> {
    let mut args = volatile_args_with_container_version_probe(api, management);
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
async fn peer_metrics_are_scraped_in_every_profile_and_follow_membership() {
    for profile in ["basic", "advanced", "soak"] {
        let (api, management) = free_addr_pair();
        let membership = free_addr();
        let mut args = membership_args(api, management, membership, "metrics-observer");
        args.extend([
            "--nanofaas.p2p.admin.enabled=true".into(),
            "--nanofaas.p2p.ping-interval=1m".into(),
            format!("--metrics-profile={profile}"),
        ]);
        let mut observer = ServerProcess::spawn(&args, &[]);
        wait_until_ready(management).await;
        let scrape = || request(management, "GET", "/actuator/prometheus", &[], &[]);
        let empty = scrape().await;
        assert_eq!(empty.status, 200);
        let assert_empty = |text: &str| {
            assert!(text.contains("# TYPE p2p_peers gauge\n"), "{profile}");
            assert!(text.contains("p2p_peers 0\n"));
            assert!(text.contains("p2p_peers_active 0\n"));
            assert!(!text.contains("p2p_peer_rtt_ms"));
        };
        assert_empty(empty.text());

        for id in ["metrics-first", "metrics-replacement"] {
            let (peer_api, peer_management) = free_addr_pair();
            let mut args = membership_args(peer_api, peer_management, free_addr(), id);
            args.push(format!("--nanofaas.p2p.seeds={membership}"));
            let mut peer = ServerProcess::spawn(&args, &[]);
            wait_until_ready(peer_management).await;
            wait_for_active_peer(api, id).await;
            let joined = scrape().await;
            let text = joined.text();
            assert!(text.contains("p2p_peers 1\n"));
            assert!(text.contains("p2p_peers_active 1\n"));
            assert!(text.contains("# TYPE p2p_peer_rtt_ms gauge\n"));
            assert!(text.contains(&format!("p2p_peer_rtt_ms{{peer=\"{id}\"}} NaN\n")));
            assert_eq!(
                text.lines()
                    .filter(|line| line.starts_with("p2p_peer_rtt_ms{"))
                    .count(),
                1
            );

            peer.sigterm();
            assert!(peer.wait(Duration::from_secs(5)).await.status.success());
            wait_for_absent_peer(api, id).await;
            assert_empty(scrape().await.text());
        }
        observer.sigterm();
        assert!(observer.wait(Duration::from_secs(5)).await.status.success());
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
async fn measured_peer_stays_inactive_until_the_latency_threshold_is_removed() {
    const THRESHOLD_MS: f64 = 0.0001;
    const PEER: &str = "latency-peer";
    let (api, management) = free_addr_pair();
    let membership = free_addr();
    let mut args = membership_args(api, management, membership, "latency-observer");
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        "--nanofaas.p2p.ping-interval=100ms".into(),
        format!("--nanofaas.p2p.max-latency-ms={THRESHOLD_MS}"),
    ]);
    let mut observer = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;

    let (peer_api, peer_management) = free_addr_pair();
    let peer_address = free_addr();
    let mut args = membership_args(peer_api, peer_management, peer_address, PEER);
    args.push(format!("--nanofaas.p2p.seeds={membership}"));
    let mut peer = ServerProcess::spawn(&args, &[]);
    wait_until_ready(peer_management).await;

    let measured = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let peers = request(api, "GET", "/v1/admin/p2p/peers", &[], &[]).await;
            assert_eq!(peers.status, 200, "{}", peers.text());
            let peers = peers.json();
            let peers = peers.as_array().unwrap();
            assert!(peers.iter().all(|row| row["active"] == false), "{peers:?}");
            if let Some(row) = peers
                .iter()
                .find(|row| row["id"] == PEER && row["rttMs"].is_number())
            {
                break row.clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the inactive peer must still produce an RTT measurement");
    assert_eq!(measured["address"], peer_address.to_string());
    assert_eq!(measured["mode"], "AUTO");
    assert!(
        measured["rttMs"].as_f64().unwrap() > THRESHOLD_MS,
        "{measured}"
    );
    assert_eq!(measured["reason"], "latency");

    let response = request(
        api,
        "PATCH",
        "/v1/admin/p2p/config",
        &[("Content-Type".into(), "application/json".into())],
        br#"{"maxLatencyMs":null}"#,
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.text());
    assert!(response.json()["effective"]["maxLatencyMs"].is_null());
    let active = wait_for_active_peer(api, PEER).await;
    assert_eq!(active["address"], measured["address"]);
    assert_eq!(active["reason"], "selected");

    peer.sigterm();
    observer.sigterm();
    assert!(peer.wait(Duration::from_secs(5)).await.status.success());
    assert!(observer.wait(Duration::from_secs(5)).await.status.success());
}

#[tokio::test]
async fn departing_measured_peer_removes_its_prometheus_series() {
    const PEER: &str = "departure-fixture";
    const ROSTER: &str = "/v1/admin/p2p/peers";
    const METRICS: &str = "/actuator/prometheus";

    let (api, management) = free_addr_pair();
    let membership = free_addr();
    let mut args = membership_args(api, management, membership, "observer");
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        "--nanofaas.p2p.ping-interval=100ms".into(),
        "--nanofaas.p2p.ping-timeout=2s".into(),
        "--nanofaas.p2p.max-latency-ms=500".into(),
    ]);
    let mut observer = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;

    let (peer_api, peer_management) = free_addr_pair();
    let mut args = membership_args(peer_api, peer_management, free_addr(), PEER);
    args.push(format!("--nanofaas.p2p.seeds={membership}"));
    let mut peer = ServerProcess::spawn(&args, &[]);
    wait_until_ready(peer_management).await;

    let peer_row = wait_for_active_peer(api, PEER).await;
    assert!((0.0..500.0).contains(&peer_row["rttMs"].as_f64().expect("measured RTT")));
    let information = format!("{ROSTER}/{PEER}/information");
    assert_eq!(
        request(api, "GET", &information, &[], &[]).await.status,
        200
    );
    let scraped = request(management, "GET", METRICS, &[], &[]).await;
    assert_eq!(scraped.status, 200);
    let label = format!("p2p_peer_rtt_ms{{peer=\"{PEER}\"}} ");
    let rtt = scraped
        .text()
        .lines()
        .find_map(|line| line.strip_prefix(&label))
        .expect("an admitted peer has an RTT series")
        .parse::<f64>()
        .unwrap();
    assert!((0.0..500.0).contains(&rtt));

    peer.sigterm();
    assert!(peer.wait(Duration::from_secs(5)).await.status.success());
    wait_for_absent_peer(api, PEER).await;
    assert_eq!(
        request(api, "GET", &information, &[], &[]).await.status,
        404
    );
    let scraped = request(management, "GET", METRICS, &[], &[]).await;
    assert_eq!(scraped.status, 200);
    assert!(!scraped.text().contains(&label));

    observer.sigterm();
    assert!(observer.wait(Duration::from_secs(5)).await.status.success());
}

#[tokio::test]
async fn state_record_restores_identity_and_never_replaces_unreadable_data() {
    let (api, management) = free_addr_pair();
    let dir = TestDirectory::new(api.port());
    let mut args = membership_args(api, management, free_addr(), "");
    args.pop();
    args.retain(|a| a != "--experimental-in-memory");
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        "--catalog-path".into(),
        dir.0.join("catalog").display().to_string(),
    ]);
    let record = dir.0.join("catalog.records/p2p-discovery/edge-1.record");
    let mut first = ServerProcess::spawn(&args, &[("NANOFAAS_P2P_STATERECORD", "edge-1")]);
    wait_until_ready(management).await;
    let info = request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await;
    first.sigterm();
    assert!(first.wait(Duration::from_secs(5)).await.status.success());
    let state: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&record).unwrap()).unwrap();
    assert!(state["nodeId"].as_str().is_some_and(|id| !id.is_empty()));
    assert_eq!(state["nodeId"], info.json()["nodeId"]);
    assert!(state.get("config").is_none());

    args.push("--nanofaas.p2p.state-record=edge-1".into());
    let mut second = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let info = request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await;
    assert_eq!(state["nodeId"], info.json()["nodeId"]);
    second.sigterm();
    assert!(second.wait(Duration::from_secs(5)).await.status.success());

    let corrupt = b"nodeId: [";
    std::fs::write(&record, corrupt).unwrap();
    let failed = ServerProcess::spawn(&args, &[])
        .wait(Duration::from_secs(5))
        .await;
    assert!(!failed.status.success());
    assert_eq!(std::fs::read(&record).unwrap(), corrupt);
}

#[tokio::test]
async fn state_record_requires_a_persistent_catalog_and_excludes_state_file() {
    let (api, management) = free_addr_pair();
    let dir = TestDirectory::new(api.port());
    let mut args = membership_args(api, management, free_addr(), "edge");
    args.push("--nanofaas.p2p.state-record=edge".into());
    let failed = ServerProcess::spawn(&args, &[])
        .wait(Duration::from_secs(5))
        .await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("state-record"));
    args.retain(|a| a != "--experimental-in-memory");
    args.extend([
        "--catalog-path".into(),
        dir.0.join("catalog").display().to_string(),
        format!(
            "--nanofaas.p2p.state-file={}",
            dir.0.join("p2p.yaml").display()
        ),
    ]);
    let failed = ServerProcess::spawn(&args, &[])
        .wait(Duration::from_secs(5))
        .await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("state-file"));
    assert!(!dir.0.join("p2p.yaml").exists());
}

#[tokio::test]
async fn generated_identity_survives_corrupt_state_and_an_idle_restart() {
    let (api, management) = free_addr_pair();
    let dir = TestDirectory::new(api.port());
    let path = dir.0.join("p2p.yaml");
    let corrupt = "config: [unclosed\n";
    std::fs::write(&path, corrupt).unwrap();
    let mut args = membership_args(api, management, free_addr(), "");
    args.pop();
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        "--nanofaas.p2p.max-neighbors=3".into(),
        format!("--nanofaas.p2p.state-file={}", path.display()),
    ]);

    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let config = request(api, "GET", "/v1/admin/p2p/config", &[], &[]).await;
    assert_eq!(config.status, 200);
    assert_eq!(config.json()["effective"]["maxNeighbors"], 3);
    assert_eq!(
        std::fs::read_to_string(dir.0.join("p2p.yaml.corrupt")).unwrap(),
        corrupt
    );
    let saved_node_id = || {
        let state: serde_json::Value =
            serde_saphyr::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        state["state"]["nodeId"].as_str().unwrap().to_owned()
    };
    let id = saved_node_id();
    assert!(!id.is_empty());
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());

    let mut restarted = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let information = request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await;
    assert_eq!(information.status, 200);
    assert_eq!(information.json()["nodeId"], id);
    let before = std::fs::metadata(&path).unwrap().modified().unwrap();
    // The writer's ordinary persistence interval is five seconds.
    tokio::time::sleep(Duration::from_millis(5500)).await;
    assert_eq!(
        std::fs::metadata(&path).unwrap().modified().unwrap(),
        before
    );
    assert_eq!(saved_node_id(), id);
    restarted.sigterm();
    assert!(
        restarted
            .wait(Duration::from_secs(5))
            .await
            .status
            .success()
    );
}

#[cfg(feature = "p2p-discovery")]
async fn assert_admin_hidden(api: SocketAddr) {
    for (method, path) in [
        ("GET", "/v1/admin/p2p"),
        ("GET", "/v1/admin/p2p/"),
        ("GET", "/v1/admin/p2p/config"),
        ("PATCH", "/v1/admin/p2p/config"),
        ("PUT", "/v1/admin/p2p/peers/unknown/information"),
    ] {
        let response = request(
            api,
            method,
            path,
            &[("Content-Type".into(), "application/json".into())],
            b"invalid json",
        )
        .await;
        assert_eq!(response.status, 404);
        assert!(response.text().is_empty(), "{}", response.text());
    }
    let missing = request(api, "GET", "/v1/admin/p2p-other", &[], &[]).await;
    assert_eq!(missing.status, 404);
    assert_eq!(missing.json()["error"], "NOT_FOUND");
}

#[tokio::test]
async fn admin_switch_does_not_expose_a_disabled_membership() {
    let (api, management) = free_addr_pair();
    let mut args = volatile_args_with_container_version_probe(api, management);
    args.push("--nanofaas.p2p.admin.enabled=true".into());
    let mut server = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    #[cfg(feature = "p2p-discovery")]
    assert_admin_hidden(api).await;
    for path in [
        "/v1/admin/p2p/peers",
        "/v1/admin/p2p/information",
        "/v1/admin/p2p/peers/unknown/information",
    ] {
        assert_eq!(request(api, "GET", path, &[], &[]).await.status, 404);
    }
    assert_eq!(
        request(
            api,
            "PUT",
            "/v1/admin/p2p/state",
            &[("Content-Type".into(), "application/json".into())],
            br#"{"state":"ACTIVE"}"#,
        )
        .await
        .status,
        404
    );
    server.sigterm();
    assert!(server.wait(Duration::from_secs(5)).await.status.success());
}

#[tokio::test]
async fn admin_config_reports_effective_policy_and_explicit_null_overrides() {
    let route = "/v1/admin/p2p/config";
    let (api, management) = free_addr_pair();
    let mut args = membership_args(api, management, free_addr(), "edge");
    let mut disabled = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    #[cfg(feature = "p2p-discovery")]
    assert_admin_hidden(api).await;
    assert_eq!(request(api, "GET", route, &[], &[]).await.status, 404);
    for path in [
        "/v1/admin/p2p/information",
        "/v1/admin/p2p/peers/unknown/information",
    ] {
        assert_eq!(request(api, "GET", path, &[], &[]).await.status, 404);
    }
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
    let unsupported = request(api, "POST", route, &[], &[]).await;
    assert_eq!(unsupported.status, 405);
    assert!(unsupported.header("allow").unwrap().contains("GET"));
    assert_eq!(
        unsupported.json(),
        serde_json::json!({
            "error": "METHOD_NOT_ALLOWED",
            "message": "Request method 'POST' is not supported."
        })
    );
    assert_eq!(
        request(
            api,
            "GET",
            "/v1/admin/p2p/peers/unknown/information",
            &[],
            &[]
        )
        .await
        .status,
        404
    );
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
async fn a_peer_receives_catalog_information_with_all_local_sharing_disabled() {
    const SOURCE: &str = "catalog-source";
    let (source_api, source_management) = free_addr_pair();
    let source_address = free_addr();
    let mut args = membership_args(source_api, source_management, source_address, SOURCE);
    args.push("--nanofaas.p2p.share-functions=true".into());
    let mut source = ServerProcess::spawn(&args, &[]);
    wait_until_ready(source_management).await;
    let registered = request(
        source_api,
        "POST",
        "/v1/functions",
        &[("Content-Type".into(), "application/json".into())],
        br#"{"name":"shared-catalog-entry","image":"unused","executionMode":"ECHO"}"#,
    )
    .await;
    assert_eq!(registered.status, 201, "{}", registered.text());

    let (api, management) = free_addr_pair();
    let mut args = membership_args(api, management, free_addr(), "receive-only");
    args.extend([
        "--nanofaas.p2p.admin.enabled=true".into(),
        format!("--nanofaas.p2p.seeds={source_address}"),
    ]);
    let mut receiver = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    wait_for_active_peer(api, SOURCE).await;
    let remote_route = format!("/v1/admin/p2p/peers/{SOURCE}/information");
    let received = tokio::time::timeout(Duration::from_secs(16), async {
        loop {
            let view = request(api, "GET", &remote_route, &[], &[]).await;
            assert_eq!(view.status, 200, "{}", view.text());
            let body = view.json();
            if body["state"] == "CURRENT"
                && body["information"]["functions"]["data"][0]["name"] == "shared-catalog-entry"
            {
                break body;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the receiver must publish the remote function");
    assert_eq!(received["information"]["nodeId"], SOURCE);
    let response = request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await;
    assert_eq!(response.status, 200, "{}", response.text());
    let local = response.json();
    for category in ["functions", "images", "resources"] {
        assert_eq!(local[category]["status"], "DISABLED", "{category}");
        assert_eq!(local[category].get("data"), Some(&serde_json::Value::Null));
    }

    receiver.sigterm();
    source.sigterm();
    assert!(receiver.wait(Duration::from_secs(5)).await.status.success());
    assert!(source.wait(Duration::from_secs(5)).await.status.success());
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
    assert_eq!(set_mode("invalid-mode".into(), "BANANA").await.status, 400);
    let missing_mode = request(api, "PUT", "/v1/admin/p2p/peers/seed", &content_type, b"{}").await;
    assert_eq!(missing_mode.status, 400);
    assert_eq!(wait_for_peer(api, "seed").await["mode"], "AUTO");

    let update = set_mode("seed".into(), "EXCLUDED").await;
    assert_eq!(update.status, 200, "{}", update.text());
    let seed_view = wait_for_peer(api, "seed").await;
    assert_eq!(seed_view["mode"], "EXCLUDED");
    assert_eq!(seed_view["active"], false);
    assert_eq!(set_mode("seed".into(), "AUTO").await.status, 200);
    let restored = wait_for_active_peer(api, "seed").await;
    assert_eq!(restored["mode"], "AUTO");
    assert_eq!(set_mode("seed".into(), "EXCLUDED").await.status, 200);

    edge.sigterm();
    assert!(edge.wait(Duration::from_secs(5)).await.status.success());
    let saved: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(saved["config"]["maxNeighbors"], 2);
    let modes = saved["state"]["peerModes"].as_object().unwrap();
    assert_eq!(modes.len(), 18);
    assert!(!modes.contains_key("unknown-0"));
    assert!(!modes.contains_key("invalid-mode"));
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

#[cfg(all(feature = "k8s-deployment-provider", feature = "async-queue"))]
#[tokio::test]
async fn three_nodes_exchange_provider_images_and_apply_live_masks() {
    use common::{FakeUpstream, FakeUpstreamConfig};
    use kubernetes_http_fixture::{Fixture, Reply};
    use serde_json::{Value, json};
    use std::path::Path;
    use tokio::{
        sync::watch,
        time::{sleep, timeout},
    };

    const SOURCE_B: &str = "source-b";
    const SOURCE_C: &str = "source-c";
    const FUNCTION_B: &str = "function-b";
    const FUNCTION_C: &str = "function-c";
    const IMAGE_B: &str = "registry.invalid/actual:b";
    const IMAGE_C: &str = "registry.invalid/actual:c";

    async fn publisher(
        source: &str,
        reference: &str,
        seed: SocketAddr,
        directory: &Path,
    ) -> (ServerProcess, SocketAddr, Fixture) {
        let kube = Fixture::start().await;
        kube.set_contains(
            "GET",
            "/api/v1/nodes",
            Reply::Json(
                200,
                json!({
                    "apiVersion":"v1", "kind":"NodeList", "metadata":{},
                    "items":[{"metadata":{"name":source},
                        "status":{"images":[{"names":[reference]}]}}]
                }),
            ),
        );
        let kubeconfig = directory.join(format!("{source}.json"));
        std::fs::write(&kubeconfig, json!({
            "apiVersion":"v1", "kind":"Config", "current-context":"local",
            "clusters":[{"name":"local","cluster":{"server":format!("http://{}", kube.addr)}}],
            "contexts":[{"name":"local","context":{"cluster":"local","user":"local","namespace":"probe"}}],
            "users":[{"name":"local","user":{"token":"loopback-fixture"}}]
        }).to_string()).unwrap();
        let (api, management) = free_addr_pair();
        let mut args = membership_args(api, management, free_addr(), source);
        args.extend([
            format!("--nanofaas.p2p.seeds={seed}"),
            "--nanofaas.p2p.admin.enabled=true".into(),
            "--nanofaas.p2p.share-functions=true".into(),
            "--nanofaas.p2p.share-images=true".into(),
            "--nanofaas.p2p.share-resources=true".into(),
            "--nanofaas.admission.profile=FUNCTION_QUEUE".into(),
        ]);
        let process = ServerProcess::spawn(
            &args,
            &[
                ("KUBECONFIG", kubeconfig.to_str().unwrap()),
                ("NANOFAAS_K8S_NAMESPACE", "probe"),
            ],
        );
        wait_until_ready(management).await;
        (process, api, kube)
    }

    async fn peer_info(api: SocketAddr, node: &str, ready: impl Fn(&Value) -> bool) -> Value {
        let path = format!("/v1/admin/p2p/peers/{node}/information");
        timeout(Duration::from_secs(22), async {
            loop {
                let response = request(api, "GET", &path, &[], &[]).await;
                if response.status == 200 {
                    let body = response.json();
                    if ready(&body) {
                        break body;
                    }
                } else {
                    assert_eq!(response.status, 404, "{}", response.text());
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing expected observation for {node}"))
    }

    let (api, management) = free_addr_pair();
    let seed = free_addr();
    let directory = TestDirectory::new(seed.port());
    let mut args = membership_args(api, management, seed, "receive-only");
    args.push("--nanofaas.p2p.admin.enabled=true".into());
    let receiver = ServerProcess::spawn(&args, &[]);
    wait_until_ready(management).await;
    let (source_b, api_b, kube_b) = publisher(SOURCE_B, IMAGE_B, seed, &directory.0).await;
    let (source_c, api_c, kube_c) = publisher(SOURCE_C, IMAGE_C, seed, &directory.0).await;

    let (release, held) = watch::channel(false);
    let upstream = FakeUpstream::start(FakeUpstreamConfig {
        release: Some(held),
        body: br#""ok""#.to_vec(),
        headers: vec![("Content-Type".into(), "application/json".into())],
        ..FakeUpstreamConfig::default()
    })
    .await;
    let content_type = [("Content-Type".into(), "application/json".into())];
    for (source_api, spec) in [
        (
            api_b,
            json!({
                "name":FUNCTION_B, "image":"catalog:b", "executionMode":"EXTERNAL",
                "endpointUrl":upstream.url(), "concurrency":1, "queueSize":4, "maxRetries":0,
                "timeoutMs":60_000, "env":{"SECRET":"excluded-from-peer-view"},
            }),
        ),
        (
            api_c,
            json!({"name":FUNCTION_C, "image":"catalog:c", "executionMode":"ECHO"}),
        ),
    ] {
        let response = request(
            source_api,
            "POST",
            "/v1/functions",
            &content_type,
            &serde_json::to_vec(&spec).unwrap(),
        )
        .await;
        assert_eq!(response.status, 201, "{}", response.text());
    }

    let enqueue_path = format!("/v1/functions/{FUNCTION_B}:enqueue");
    let enqueue = || {
        request(
            api_b,
            "POST",
            &enqueue_path,
            &content_type,
            br#"{"input":1}"#,
        )
    };
    assert_eq!(enqueue().await.status, 202);
    assert!(upstream.wait_for_requests(1, Duration::from_secs(5)).await);
    assert_eq!(enqueue().await.status, 202);

    for (source, function, image, in_flight, queued) in [
        (SOURCE_B, FUNCTION_B, IMAGE_B, 1, 1),
        (SOURCE_C, FUNCTION_C, IMAGE_C, 0, 0),
    ] {
        let view = peer_info(api, source, |view| {
            let info = &view["information"];
            view["state"] == "CURRENT"
                && info["functions"]["data"][0]["name"] == function
                && info["images"]["data"]["entries"][0]["references"][0] == image
                && info["resources"]["data"]["functions"][0]["queueDepth"] == queued
                && info["resources"]["data"]["functions"][0]["inFlight"] == in_flight
        })
        .await;
        let info = &view["information"];
        assert_eq!(info["nodeId"], source);
        assert_eq!(info["images"]["data"]["backend"], "k8s");
        assert_eq!(info["images"]["data"]["entries"][0]["nodeId"], source);
        assert_eq!(
            info["images"]["data"]["entries"][0]["references"],
            json!([image])
        );
        assert_eq!(info["functions"]["data"].as_array().unwrap().len(), 1);
        assert_eq!(
            info["resources"]["data"]["functions"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert!(!info.to_string().contains("excluded-from-peer-view"));
    }
    assert_eq!(upstream.request_count(), 1);
    let local = request(api, "GET", "/v1/admin/p2p/information", &[], &[]).await;
    assert_eq!(local.status, 200);
    for category in ["functions", "images", "resources"] {
        assert_eq!(local.json()[category]["status"], "DISABLED");
    }

    release.send(true).unwrap();
    let deleted = request(
        api_b,
        "DELETE",
        &format!("/v1/functions/{FUNCTION_B}"),
        &[],
        &[],
    )
    .await;
    assert_eq!(deleted.status, 204, "{}", deleted.text());
    peer_info(api, SOURCE_B, |view| {
        let info = &view["information"];
        view["state"] == "CURRENT"
            && info["functions"]["data"]
                .as_array()
                .is_some_and(Vec::is_empty)
            && info["resources"]["data"]["functions"]
                .as_array()
                .is_some_and(Vec::is_empty)
    })
    .await;

    let patch = request(
        api_b,
        "PATCH",
        "/v1/admin/p2p/config",
        &content_type,
        br#"{"shareImages":false}"#,
    )
    .await;
    assert_eq!(patch.status, 200, "{}", patch.text());
    assert_eq!(patch.json()["effective"]["shareImages"], false);
    let local = request(api_b, "GET", "/v1/admin/p2p/information", &[], &[]).await;
    assert_eq!(local.status, 200);
    assert_eq!(local.json()["images"]["status"], "DISABLED");
    assert_eq!(local.json()["images"].get("data"), Some(&Value::Null));
    let masked = peer_info(api, SOURCE_B, |view| {
        view["information"]["images"]["status"] == "DISABLED"
    })
    .await;
    assert_eq!(
        masked["information"]["images"].get("data"),
        Some(&Value::Null)
    );
    let source_c_current = |view: &Value| {
        view["state"] == "CURRENT"
            && view["information"]["images"]["data"]["entries"][0]["references"] == json!([IMAGE_C])
    };
    peer_info(api, SOURCE_C, source_c_current).await;

    let excluded = request(
        api,
        "PUT",
        &format!("/v1/admin/p2p/peers/{SOURCE_B}"),
        &content_type,
        br#"{"mode":"EXCLUDED"}"#,
    )
    .await;
    assert_eq!(excluded.status, 200, "{}", excluded.text());
    let source_b_view = format!("/v1/admin/p2p/peers/{SOURCE_B}/information");
    let inactive = request(api, "GET", &source_b_view, &[], &[]).await;
    assert_eq!(inactive.status, 200);
    assert_eq!(inactive.json()["state"], "INACTIVE");

    let participation = "/v1/admin/p2p/state";
    let isolated = request(
        api,
        "PUT",
        participation,
        &content_type,
        br#"{"state":"ISOLATED"}"#,
    )
    .await;
    assert_eq!(isolated.status, 200, "{}", isolated.text());
    let source_c_view = format!("/v1/admin/p2p/peers/{SOURCE_C}/information");
    let unavailable = request(api, "GET", &source_c_view, &[], &[]).await;
    assert_eq!(unavailable.status, 200);
    assert_eq!(unavailable.json()["state"], "INACTIVE");
    assert_eq!(unavailable.json().get("information"), Some(&Value::Null));

    let changed = request(
        api_c,
        "POST",
        "/v1/functions",
        &content_type,
        br#"{"name":"registered-during-isolation","image":"catalog:latest","executionMode":"ECHO"}"#,
    )
    .await;
    assert_eq!(changed.status, 201, "{}", changed.text());
    let resumed = request(
        api,
        "PUT",
        participation,
        &content_type,
        br#"{"state":"ACTIVE"}"#,
    )
    .await;
    assert_eq!(resumed.status, 200, "{}", resumed.text());
    peer_info(api, SOURCE_C, |view| {
        source_c_current(view)
            && view["information"]["functions"]["data"]
                .as_array()
                .is_some_and(|functions| {
                    functions
                        .iter()
                        .any(|entry| entry["name"] == "registered-during-isolation")
                })
    })
    .await;

    for mut process in [receiver, source_b, source_c] {
        process.sigterm();
        let result = process.wait(Duration::from_secs(8)).await;
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    upstream.shutdown().await;
    kube_b.shutdown().await;
    kube_c.shutdown().await;
}
