//! Native multi-replica registration through the real HTTP API and the
//! unchanged SDK runtime. Zero desired replicas must not touch the daemon or
//! image cache; a desired count of two must persist both exact attempt
//! identities and route repeat invocations across both verified endpoints.

use std::{collections::BTreeSet, path::Path, sync::Arc};

use axum::{body::Body, http::Request};
use nanofaas_containerd::{ContainerRecord, Task, TaskStatus, connect_version};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::{
    AppState, Config,
    catalog::{Catalog, CatalogEntry, CatalogLimits},
    containerd_lifecycle::{ContainerdConfig, recover_desired_membership},
    containerd_recovery::{AttemptIntent, AttemptPhase, read},
    containerd_replica::owner,
    deployment_result::{CONTAINERD_ATTEMPT_RECORD_KEY, CONTAINERD_BACKEND_ID},
    registry::DispatchLookup,
};

const LIMITS: CatalogLimits = CatalogLimits {
    max_functions: 8,
    max_bytes: 64 * 1024,
};

#[path = "containerd_limits.rs"]
mod limits;
#[path = "containerd_usage.rs"]
mod usage;

async fn register(router: &axum::Router, body: Value) -> (u16, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::post("/v1/functions")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn invoke(router: &axum::Router, name: &str, seed: i32) -> Value {
    let response = router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"input": {"iterations": 0, "working_set_bytes": 0, "seed": seed}})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, 200, "{value}");
    value
}

async fn shutdown(state: AppState) {
    state.begin_shutdown();
    state.join_catalog_mutations().await.unwrap();
    state.join_shutdown().await.unwrap();
}

fn socket_fixture_config(directory: &Path) -> Arc<ContainerdConfig> {
    use crate::{config::ContainerdDeploymentOverrides, state::configure_containerd};
    use std::time::Duration;

    let settings = ContainerdDeploymentOverrides {
        socket_path: Some(directory.join("engine.sock")),
        cni_plugin_directory: Some(directory.to_path_buf()),
        cni_config_directory: Some(directory.to_path_buf()),
        cni_cache_directory: Some(directory.join("receipts")),
        state_directory: Some(directory.join("state")),
        availability_timeout: Some(Duration::from_secs(2)),
        ..Default::default()
    }
    .resolve(None, None)
    .unwrap();
    Arc::new(configure_containerd(settings).unwrap())
}

fn published_attempt(
    config: &ContainerdConfig,
    token: u128,
) -> crate::containerd_recovery::AttemptRecord {
    use crate::containerd_recovery::AttemptIdentity;
    let id = format!("replica-{token}");
    let identity = AttemptIdentity {
        container_id: id.clone(),
        snapshot_key: id.clone(),
        lease_id: id,
        parent_chain_id: "parent-snapshot".into(),
        token: u128::to_be_bytes(token),
    };
    let mut attempt =
        crate::containerd_recovery::AttemptRecord::pending(config.location.clone(), identity);
    attempt.phase = AttemptPhase::Published;
    attempt
}

#[tokio::test]
async fn replacement_keeps_other_replicas_routable() {
    use crate::containerd_lifecycle::ContainerdDriver;
    use crate::containerd_recovery::{AttemptsRecord, store};
    use crate::deployment_result::JournaledScale;
    use nanofaas_core_api::CONTAINERD_TEMPLATE_UPDATE as UPDATE;
    let directory = std::env::temp_dir().join(format!("cd-roll-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let config = socket_fixture_config(&directory);
    let provider = ContainerdDriver {
        config: &config,
        admission: None,
    };
    let spec = serde_json::from_value(
        json!({"name":"echo", "image":"example/echo:2","executionMode":"DEPLOYMENT"}),
    )
    .unwrap();
    let mut objects = std::collections::BTreeMap::new();
    let attempts = [
        (1, published_attempt(&config, 42)),
        (2, published_attempt(&config, 43)),
    ]
    .into();
    store(
        &mut objects,
        &AttemptsRecord::new(AttemptIntent::Desired, attempts),
        LIMITS.max_bytes,
    )
    .unwrap();
    objects.insert(UPDATE.into(), "drain".into());
    let first = "http://127.0.0.1:8123/invoke";
    let mut saved = Vec::new();
    let result = provider
        .scale_journaled(
            JournaledScale {
                name: "echo",
                spec: &spec,
                desired: 2,
                concurrency: 1,
                durable_objects: objects.clone(),
                current_endpoint: Some(first.into()),
                saved_desired: Some(2),
                ownership_objects: &[objects],
                max_bytes: LIMITS.max_bytes,
            },
            |_, endpoint| {
                saved.push(endpoint);
                std::future::ready(Ok::<_, ()>(()))
            },
        )
        .await;
    assert!(
        result.is_err(),
        "fixture has no daemon to remove the second replica"
    );
    assert!(!saved.is_empty());
    assert!(
        saved
            .iter()
            .all(|endpoint| endpoint.as_deref() == Some(first))
    );
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn interrupted_template_refill_never_restarts_the_drain() {
    use crate::containerd_lifecycle::{ContainerdDriver, empty_desired_objects};
    use crate::deployment_result::JournaledScale;
    use nanofaas_core_api::CONTAINERD_TEMPLATE_UPDATE as UPDATE;

    let directory = std::env::temp_dir().join(format!("cd-template-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let config = socket_fixture_config(&directory);
    let provider = ContainerdDriver {
        config: &config,
        admission: None,
    };
    let spec = serde_json::from_value(json!({"name":"echo", "image":"example/echo:2",
        "executionMode":"DEPLOYMENT"}))
    .unwrap();
    let mut objects = empty_desired_objects(LIMITS.max_bytes).unwrap();
    objects.insert(UPDATE.into(), "drain".into());
    // Simulate process loss after retiring the last old identity. With no
    // daemon, growth must fail and leave a durable, retryable start phase.
    for retry in [false, true] {
        let ownership = [objects.clone()];
        let mut phases = Vec::new();
        let result = provider
            .scale_journaled(
                JournaledScale {
                    name: "echo",
                    spec: &spec,
                    desired: 1,
                    concurrency: 1,
                    durable_objects: objects.clone(),
                    current_endpoint: None,
                    saved_desired: Some(1),
                    ownership_objects: &ownership,
                    max_bytes: LIMITS.max_bytes,
                },
                |next, endpoint| {
                    assert!(endpoint.is_none());
                    phases.push(next[UPDATE].clone());
                    objects = next;
                    std::future::ready(Ok::<_, ()>(()))
                },
            )
            .await;
        assert!(result.is_err());
        assert_eq!(objects[UPDATE], "start");
        assert!(phases.iter().all(|phase| phase == "start"));
        assert_eq!(phases.len(), if retry { 1 } else { 2 });
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn local_http_registration_does_not_connect_to_configured_containerd() {
    use std::{io::ErrorKind, os::unix::net::UnixListener, time::Duration};

    let directory = std::env::temp_dir().join(format!("cd-local-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let socket = directory.join("engine.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    listener.set_nonblocking(true).unwrap();
    let catalog_path = directory.join("functions.json");
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: catalog_path.clone(),
            ..Config::default()
        },
        socket_fixture_config(&directory),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let (status, local) = register(
        &router,
        json!({"name": "local", "image": "local-must-not-pull:latest", "executionMode": "ECHO"}),
    )
    .await;
    assert_eq!(status, 201, "{local}");
    assert_eq!(local["effectiveExecutionMode"], "ECHO");
    assert!(local.get("deploymentBackend").is_none());
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);

    let listener = tokio::net::UnixListener::from_std(listener).unwrap();
    let reject_daemon_call = async {
        let (connection, _) = listener.accept().await.unwrap();
        drop(connection);
    };
    let ((status, error), ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(
            register(
                &router,
                json!({
                    "name": "managed", "image": "managed-probe:latest",
                    "executionMode": "DEPLOYMENT", "scalingConfig": {"minReplicas": 1}
                }),
            ),
            reject_daemon_call,
        )
    })
    .await
    .expect("managed registration must contact the containerd listener");
    assert_eq!(status, 503, "{error}");
    assert_eq!(error["error"], "SERVICE_UNAVAILABLE");
    assert_eq!(
        error["message"],
        "No managed deployment provider available for function 'managed'"
    );
    let catalog = Catalog::new(catalog_path).load(LIMITS).unwrap();
    let [entry] = catalog.as_slice() else {
        panic!("only the successful ECHO registration must be saved");
    };
    assert_eq!(entry.spec.name.as_deref(), Some("local"));
    shutdown(state).await;
    drop(listener);
    std::fs::remove_dir_all(directory).unwrap();
}

const VERSION_RPC: &str = "/containerd.services.version.v1.Version/Version";

fn serve_socket_fixture<F>(
    listener: tokio::net::UnixListener,
    reply: impl Fn(String, axum::body::Bytes) -> F + Send + Sync + 'static,
) -> tokio::task::JoinHandle<()>
where
    F: std::future::Future<Output = (&'static str, Body)> + Send + 'static,
{
    use hyper::{server::conn::http2, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use std::convert::Infallible;

    let reply = Arc::new(reply);
    tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        while let Ok((stream, _)) = listener.accept().await {
            let reply = Arc::clone(&reply);
            connections.spawn(async move {
                let service = service_fn(|request: Request<hyper::body::Incoming>| {
                    let reply = Arc::clone(&reply);
                    async move {
                        let path = request.uri().path().to_owned();
                        let body = axum::body::to_bytes(Body::new(request.into_body()), 4096)
                            .await
                            .unwrap();
                        let (status, reply) = reply(path, body).await;
                        Ok::<_, Infallible>(
                            axum::http::Response::builder()
                                .header("content-type", "application/grpc")
                                .header("grpc-status", status)
                                .body(reply)
                                .unwrap(),
                        )
                    }
                });
                let _ = http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    })
}

#[tokio::test]
async fn containerd_availability_uses_version_response_on_the_same_open_socket() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let directory = std::env::temp_dir().join(format!("cd-version-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let config = socket_fixture_config(&directory);
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    let daemon = serve_socket_fixture(listener, move |path, _| {
        assert_eq!(path, VERSION_RPC);
        let response = match observed.fetch_add(1, Ordering::Relaxed) {
            0 => ("14", Body::empty()),
            1 => ("0", Body::from(vec![0; 5])),
            _ => panic!("unexpected Version RPC"),
        };
        std::future::ready(response)
    });

    let unavailable = config.probe_availability().await;
    let available = config.probe_availability().await;
    daemon.abort();
    let _ = daemon.await;
    std::fs::remove_dir_all(directory).unwrap();

    assert!(
        matches!(
            unavailable,
            Err(crate::containerd_lifecycle::LifecycleError::Connect(_))
        ),
        "{unavailable:?}"
    );
    available.unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn containerd_rejects_named_pull_secrets_before_daemon_io() {
    use std::{fs, sync::Mutex};

    const TRANSFER: &str = "/containerd.services.transfer.v1.Transfer/Transfer";
    let directory = std::env::temp_dir().join(format!("cd-secrets-{}", std::process::id()));
    fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let daemon = serve_socket_fixture(listener, move |path, _| {
        let response = match path.as_str() {
            VERSION_RPC => ("0", Body::from(vec![0; 5])),
            TRANSFER => ("14", Body::empty()),
            _ => ("12", Body::empty()),
        };
        recorded.lock().unwrap().push(path);
        std::future::ready(response)
    });
    let catalog_path = directory.join("functions.json");
    let config = || Config {
        experimental_in_memory: false,
        catalog_path: catalog_path.clone(),
        ..Config::default()
    };
    let state = AppState::new_with_containerd_provider(config(), socket_fixture_config(&directory))
        .await
        .unwrap();
    let router = crate::api::router(state.clone());
    let request = |name, replicas| {
        json!({
            "name": name,
            "image": "example/echo:1",
            "executionMode": "DEPLOYMENT",
            "scalingConfig": {"minReplicas": replicas}
        })
    };
    let mut control = request("control", 0);
    control["imagePullSecrets"] = json!([]);
    let (status, response) = register(&router, control).await;
    assert_eq!(status, 201, "{response}");
    assert_eq!(response["deploymentBackend"], CONTAINERD_BACKEND_ID);
    let before = fs::read(&catalog_path).unwrap();
    calls.lock().unwrap().clear();
    let mut outcomes = Vec::new();
    for (name, replicas) in [("secret-zero", 0), ("secret-one", 1)] {
        let mut spec = request(name, replicas);
        spec["imagePullSecrets"] = json!(["fixture-secret"]);
        let (status, response) = register(&router, spec).await;
        outcomes.push((
            status,
            response,
            std::mem::take(&mut *calls.lock().unwrap()),
        ));
    }
    let unchanged = fs::read(&catalog_path).unwrap() == before;
    let catalog = Catalog::new(catalog_path.clone());
    let mut entries = catalog.load(LIMITS).unwrap();
    let names: Vec<_> = entries
        .iter()
        .filter_map(|entry| entry.spec.name.clone())
        .collect();
    shutdown(state).await;

    // A previous release could save this configuration with zero replicas.
    let legacy = entries
        .iter_mut()
        .find(|entry| entry.spec.name.as_deref() == Some("control"))
        .unwrap();
    legacy.spec.image_pull_secrets = Some(vec![Some("fixture-secret".into())]);
    catalog.save(&entries, LIMITS).unwrap();
    let recovered =
        AppState::new_with_containerd_provider(config(), socket_fixture_config(&directory))
            .await
            .unwrap();
    assert!(
        recovered
            .list_functions()
            .iter()
            .any(|entry| entry.name == "control")
    );
    let recovered_entries = catalog.load(LIMITS).unwrap();
    assert_eq!(
        recovered_entries
            .iter()
            .find(|entry| entry.spec.name.as_deref() == Some("control"))
            .unwrap()
            .spec
            .image_pull_secrets
            .as_deref(),
        Some(&[Some("fixture-secret".to_owned())][..])
    );
    shutdown(recovered).await;
    daemon.abort();
    let _ = daemon.await;
    fs::remove_dir_all(directory).unwrap();

    assert!(
        outcomes
            .iter()
            .all(|(status, response, calls)| *status == 400
                && response["error"] == "BAD_REQUEST"
                && response["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("imagePullSecrets"))
                && calls.is_empty()),
        "named pull secrets must be refused before containerd I/O: {outcomes:?}; catalog: {names:?}"
    );
    assert_eq!(names, ["control"]);
    assert!(
        unchanged,
        "refused registrations must leave the catalog unchanged"
    );
}

#[tokio::test]
async fn a_slow_download_does_not_hold_up_other_functions() {
    use std::time::Duration;
    use tokio::sync::Notify;

    const TRANSFER: &str = "/containerd.services.transfer.v1.Transfer/Transfer";

    let directory = std::env::temp_dir().join(format!("cd-slow-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let (started, finish) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let gates = (Arc::clone(&started), Arc::clone(&finish));
    let daemon = serve_socket_fixture(listener, move |path, _| {
        let (started, finish) = gates.clone();
        async move {
            match path.as_str() {
                VERSION_RPC => ("0", Body::from(vec![0; 5])),
                TRANSFER => {
                    started.notify_one();
                    finish.notified().await;
                    ("14", Body::empty())
                }
                _ => ("12", Body::empty()),
            }
        }
    });
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: directory.join("functions.json"),
            ..Config::default()
        },
        socket_fixture_config(&directory),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let slow = tokio::spawn({
        let router = router.clone();
        async move {
            let function = json!({"name": "slow", "image": "example/slow:1",
                "executionMode": "DEPLOYMENT", "scalingConfig": {"minReplicas": 1}});
            register(&router, function).await
        }
    });
    let bound = Duration::from_secs(1);
    tokio::time::timeout(bound, started.notified())
        .await
        .expect("the download starts");
    let quick = json!({"name": "quick", "image": "unused", "executionMode": "ECHO"});
    let (status, _) = tokio::time::timeout(bound, register(&router, quick))
        .await
        .expect("another function does not wait");
    assert_eq!(status, 201);
    finish.notify_one();
    assert_eq!(slow.await.unwrap().0, 503);
    shutdown(state).await;
    daemon.abort();
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn containerd_transfer_failure_leaves_no_registration_or_attempt() {
    use std::{sync::Mutex, time::Duration};

    const TRANSFER: &str = "/containerd.services.transfer.v1.Transfer/Transfer";
    const IMAGE: &str = "example/echo:1";

    let directory = std::env::temp_dir().join(format!("cd-pull-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&requests);
    let daemon = serve_socket_fixture(listener, move |path, body| {
        recorded.lock().unwrap().push((path.clone(), body));
        std::future::ready(match path.as_str() {
            VERSION_RPC => ("0", Body::from(vec![0; 5])),
            TRANSFER => ("14", Body::empty()),
            _ => ("12", Body::empty()),
        })
    });
    let catalog_path = directory.join("functions.json");
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: catalog_path.clone(),
            ..Config::default()
        },
        socket_fixture_config(&directory),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let (status, failed) = tokio::time::timeout(
        Duration::from_secs(5),
        register(
            &router,
            json!({
                "name": "echo", "image": IMAGE, "executionMode": "DEPLOYMENT",
                "scalingConfig": {"minReplicas": 1}
            }),
        ),
    )
    .await
    .expect("registration must reach the fake daemon and finish");
    assert_eq!(status, 503, "{failed}");
    assert_eq!(failed["error"], "IMAGE_REGISTRY_UNAVAILABLE");
    assert!(
        failed["message"]
            .as_str()
            .unwrap()
            .starts_with("Unable to validate image in registry: example/echo:1 (")
    );
    {
        let requests = requests.lock().unwrap();
        let paths: Vec<_> = requests.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(paths, [VERSION_RPC, VERSION_RPC, TRANSFER]);
        assert!(
            requests[2]
                .1
                .windows(IMAGE.len())
                .any(|value| value == IMAGE.as_bytes())
        );
    }
    assert!(state.list_functions().is_empty());
    assert!(!catalog_path.exists());
    assert_eq!(
        std::fs::read_dir(directory.join("state")).unwrap().count(),
        0
    );
    assert_eq!(
        std::fs::read_dir(directory.join("receipts"))
            .unwrap()
            .count(),
        0
    );
    let (status, _) = register(
        &router,
        json!({"name": "echo", "image": IMAGE, "executionMode": "ECHO"}),
    )
    .await;
    assert_eq!(
        status, 201,
        "the failed registration left the name reserved"
    );
    assert_eq!(requests.lock().unwrap().len(), 3);

    shutdown(state).await;
    daemon.abort();
    let _ = daemon.await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn containerd_delete_retains_exact_cleanup_intent_after_observation_rpc_failure() {
    use crate::containerd_recovery::{AttemptIdentity, AttemptRecord};
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    const CONTAINER_GET: &str = "/containerd.services.containers.v1.Containers/Get";
    const TASK_GET: &str = "/containerd.services.tasks.v1.Tasks/Get";
    const SNAPSHOT_STAT: &str = "/containerd.services.snapshots.v1.Snapshots/Stat";
    const LEASE_LIST: &str = "/containerd.services.leases.v1.Leases/List";
    let directory = std::env::temp_dir().join(format!("cd-cleanup-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let config = socket_fixture_config(&directory);
    let unavailable = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let fault = Arc::clone(&unavailable);
    let cleanup_gate = Arc::new(Mutex::new(
        None::<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    ));
    let gate = Arc::clone(&cleanup_gate);
    let daemon = serve_socket_fixture(listener, move |path, body| {
        recorded.lock().unwrap().push((path.clone(), body));
        let blocked = if path == CONTAINER_GET {
            gate.lock().unwrap().take()
        } else {
            None
        };
        let status = match path.as_str() {
            VERSION_RPC | LEASE_LIST => "0",
            CONTAINER_GET if fault.load(Ordering::SeqCst) => "14",
            CONTAINER_GET | TASK_GET | SNAPSHOT_STAT => "5",
            _ => "12",
        };
        async move {
            if let Some((entered, release)) = blocked {
                entered.send(()).unwrap();
                release.await.unwrap();
            }
            let body = if status == "0" {
                Body::from(vec![0; 5])
            } else {
                Body::empty()
            };
            (status, body)
        }
    });

    let token = [0x2a; 16];
    let id = format!("nanofaas-{:032x}", u128::from_be_bytes(token));
    let identity = AttemptIdentity {
        container_id: id.clone(),
        snapshot_key: id.clone(),
        lease_id: id.clone(),
        parent_chain_id: "parent-snapshot".into(),
        token,
    };
    let mut attempt = AttemptRecord::pending(config.location.clone(), identity.clone());
    attempt.phase = AttemptPhase::Published;
    let deployment = deployment_attempt_entry("echo", attempt, AttemptIntent::Desired);
    let unrelated = CatalogEntry::new(
        serde_json::from_value(
            json!({"name": "other", "image": "example/other:1", "executionMode": "ECHO"}),
        )
        .unwrap(),
        None,
    );
    let catalog_path = directory.join("functions.json");
    let catalog = Catalog::new(catalog_path.clone());
    catalog.save(&[deployment, unrelated], LIMITS).unwrap();
    let start = || {
        AppState::new_with_containerd_provider(
            Config {
                experimental_in_memory: false,
                catalog_path: catalog_path.clone(),
                ..Config::default()
            },
            Arc::clone(&config),
        )
    };
    let state = start().await.unwrap();
    let router = crate::api::router(state.clone());
    let delete = |router: &axum::Router| {
        router.clone().oneshot(
            Request::delete("/v1/functions/echo")
                .body(Body::empty())
                .unwrap(),
        )
    };
    let before = calls.lock().unwrap().len();
    let (entered, observed) = tokio::sync::oneshot::channel();
    let (resume, release) = tokio::sync::oneshot::channel();
    *cleanup_gate.lock().unwrap() = Some((entered, release));
    let deletion = tokio::spawn(delete(&router));
    tokio::time::timeout(Duration::from_secs(2), observed)
        .await
        .expect("DELETE reached the daemon")
        .unwrap();

    let saved_cleanup = std::fs::read(&catalog_path).unwrap();
    let available = state.catalog_available_admissions();
    let scaling = router.clone().oneshot(
        Request::put("/v1/functions/echo/replicas")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"replicas":3}"#))
            .unwrap(),
    );
    tokio::pin!(scaling);
    assert!(futures_util::poll!(&mut scaling).is_pending());
    assert_eq!(
        state.catalog_available_admissions() + 1,
        available,
        "PUT is admitted while DELETE still owns the catalog mutation"
    );
    assert_eq!(calls.lock().unwrap().len(), before + 2);
    assert_eq!(std::fs::read(&catalog_path).unwrap(), saved_cleanup);

    resume.send(()).unwrap();
    let (failed, scaled) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(deletion, scaling)
    })
    .await
    .expect("DELETE and waiting PUT must finish");
    let failed = failed.unwrap().unwrap();
    assert_eq!(failed.status(), 409);
    let scaled = scaled.unwrap();
    assert_eq!(scaled.status(), 409);
    let body = axum::body::to_bytes(scaled.into_body(), 4096)
        .await
        .unwrap();
    let scaled: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(scaled["error"], "FUNCTION_REMOVAL_PENDING");
    assert_eq!(std::fs::read(&catalog_path).unwrap(), saved_cleanup);
    let body = axum::body::to_bytes(failed.into_body(), 4096)
        .await
        .unwrap();
    let failed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(failed["error"], "FUNCTION_REMOVAL_PENDING");
    assert!(failed["message"].as_str().unwrap().contains(&id));
    {
        let calls = calls.lock().unwrap();
        let [version, get] = &calls[before..] else {
            panic!("the failed observation must stop all cleanup RPCs");
        };
        assert_eq!(version.0, VERSION_RPC);
        assert_eq!(get.0, CONTAINER_GET);
        assert!(get.1.windows(id.len()).any(|part| part == id.as_bytes()));
    }
    let pending = || {
        let entry = catalog
            .load(LIMITS)
            .unwrap()
            .into_iter()
            .find(|entry| entry.spec.name.as_deref() == Some("echo"))
            .unwrap();
        let record = read(
            &entry.deployment_metadata.deployment_objects,
            LIMITS.max_bytes,
        )
        .unwrap()
        .unwrap();
        assert_eq!(record.intent, AttemptIntent::Cleanup);
        assert_eq!(record.attempts.len(), 1);
        assert_eq!(record.attempts[&1].phase, AttemptPhase::Pending);
        assert_eq!(record.attempts[&1].identity, identity);
    };
    pending();
    drop(router);
    shutdown(state).await;

    let state = start().await.unwrap();
    let router = crate::api::router(state.clone());
    pending();
    assert!(matches!(
        state.dispatch_lookup("echo"),
        DispatchLookup::RemovalPending { .. }
    ));
    let before = calls.lock().unwrap().len();
    unavailable.store(false, Ordering::SeqCst);
    let retry = tokio::time::timeout(Duration::from_secs(5), delete(&router))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retry.status(), 204);
    {
        let calls = calls.lock().unwrap();
        let calls = &calls[before..];
        let paths: Vec<_> = calls.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(
            paths,
            [
                VERSION_RPC,
                CONTAINER_GET,
                TASK_GET,
                CONTAINER_GET,
                SNAPSHOT_STAT,
                LEASE_LIST
            ]
        );
        assert!(
            calls[1]
                .1
                .windows(id.len())
                .any(|part| part == id.as_bytes())
        );
    }
    let saved = catalog.load(LIMITS).unwrap();
    let [retained] = saved.as_slice() else {
        panic!("only the unrelated function must remain");
    };
    assert_eq!(retained.spec.name.as_deref(), Some("other"));

    shutdown(state).await;
    daemon.abort();
    let _ = daemon.await;
    std::fs::remove_dir_all(directory).unwrap();
}

fn deployment_attempt_entry(
    name: &str,
    attempt: crate::containerd_recovery::AttemptRecord,
    intent: AttemptIntent,
) -> CatalogEntry {
    use crate::{
        catalog::DeploymentMetadata,
        containerd_recovery::{AttemptsRecord, store},
    };
    use nanofaas_protocol::ExecutionMode;
    use std::collections::BTreeMap;

    let mut objects = BTreeMap::new();
    store(
        &mut objects,
        &AttemptsRecord::new(intent, BTreeMap::from([(1, attempt)])),
        LIMITS.max_bytes,
    )
    .unwrap();
    CatalogEntry::new(
        serde_json::from_value(json!({
            "name": name, "image": "example/echo:1", "executionMode": "DEPLOYMENT",
            "scalingConfig": {"minReplicas": 1}
        }))
        .unwrap(),
        Some(
            DeploymentMetadata::new(
                Some(ExecutionMode::Deployment),
                Some(ExecutionMode::Deployment),
                Some(CONTAINERD_BACKEND_ID.into()),
                None,
                None,
                Some(objects),
                Some(1),
            )
            .unwrap(),
        ),
    )
}

fn fixture_bytes_field(message: &mut Vec<u8>, tag: u8, value: &[u8]) {
    message.push(tag << 3 | 2);
    let mut length = value.len();
    while length > 127 {
        message.push(length as u8 | 128);
        length >>= 7;
    }
    message.push(length as u8);
    message.extend(value);
}

fn varint_field(output: &mut Vec<u8>, tag: u64, value: u64) {
    for mut rest in [tag << 3, value] {
        while rest > 0x7f {
            output.push(rest as u8 | 0x80);
            rest >>= 7;
        }
        output.push(rest as u8);
    }
}

fn fixture_response(message: &[u8]) -> Body {
    let mut payload = Vec::new();
    fixture_bytes_field(&mut payload, 1, message);
    let mut frame = vec![0];
    frame.extend((payload.len() as u32).to_be_bytes());
    frame.extend(payload);
    Body::from(frame)
}

fn snapshot_stat_fixture(
    identity: &crate::containerd_recovery::AttemptIdentity,
    owner: &str,
) -> Body {
    let mut label = Vec::new();
    fixture_bytes_field(&mut label, 1, b"io.nanofaas.snapshot-owner");
    fixture_bytes_field(&mut label, 2, owner.as_bytes());
    let mut info = Vec::new();
    fixture_bytes_field(&mut info, 1, identity.snapshot_key.as_bytes());
    fixture_bytes_field(&mut info, 2, identity.parent_chain_id.as_bytes());
    info.extend([3 << 3, 2]); // Kind::Active
    fixture_bytes_field(&mut info, 6, &label);
    fixture_response(&info) // StatSnapshotResponse.info
}

fn foreign_container_fixture(identity: &crate::containerd_recovery::AttemptIdentity) -> Body {
    container_fixture(identity, "00000000000000000000000000000000")
}

fn container_fixture(identity: &crate::containerd_recovery::AttemptIdentity, owner: &str) -> Body {
    fixture_response(&container_message(identity, owner)) // GetContainerResponse.container
}

fn container_message(
    identity: &crate::containerd_recovery::AttemptIdentity,
    owner: &str,
) -> Vec<u8> {
    let mut label = Vec::new();
    fixture_bytes_field(&mut label, 1, b"io.nanofaas.container-owner");
    fixture_bytes_field(&mut label, 2, owner.as_bytes());
    let mut container = Vec::new();
    fixture_bytes_field(&mut container, 1, identity.container_id.as_bytes());
    fixture_bytes_field(&mut container, 2, &label);
    fixture_bytes_field(&mut container, 6, b"overlayfs");
    fixture_bytes_field(&mut container, 7, identity.snapshot_key.as_bytes());
    container
}

#[tokio::test]
async fn containerd_startup_observation_fault_preserves_catalog_and_extra_attempt() {
    use std::{fs, sync::Mutex};

    use crate::{
        containerd_cni_attachment::CniAttachmentStore,
        containerd_recovery::{AttemptsRecord, store},
    };

    const CONTAINER_GET: &str = "/containerd.services.containers.v1.Containers/Get";
    const TASK_GET: &str = "/containerd.services.tasks.v1.Tasks/Get";
    let cases: [(&str, Option<&str>, &[&str], &str); 5] = [
        (
            "version",
            Some(VERSION_RPC),
            &[VERSION_RPC],
            "cannot connect to containerd",
        ),
        (
            "metadata",
            Some(CONTAINER_GET),
            &[VERSION_RPC, CONTAINER_GET],
            "container RPC failed",
        ),
        (
            "task",
            Some(TASK_GET),
            &[VERSION_RPC, CONTAINER_GET, TASK_GET],
            "task RPC failed",
        ),
        (
            "attachment",
            None,
            &[VERSION_RPC, CONTAINER_GET, TASK_GET],
            "CNI attachment record is missing",
        ),
        (
            "foreign",
            None,
            &[VERSION_RPC, CONTAINER_GET],
            "container ownership could not be verified",
        ),
    ];
    for (case, unavailable, expected, message) in cases {
        let directory = std::env::temp_dir().join(format!("cd-obs-{case}-{}", std::process::id()));
        fs::create_dir(&directory).unwrap();
        let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
        let config = socket_fixture_config(&directory);
        let attempt = |token| published_attempt(&config, token);
        let first = attempt(42);
        let extra = attempt(43);
        let receipt =
            CniAttachmentStore::new(&config.location.receipt_directory, config.max_receipt_bytes);
        let extra_key = format!("{:032x}", u128::from_be_bytes(extra.identity.token));
        let conflist =
            json!({"name":"fixture", "cniVersion":"1.0.0", "plugins":[{"type":"bridge"}]});
        receipt
            .create(
                &extra_key,
                &config.location.namespace,
                &extra.identity.container_id,
                conflist.clone(),
            )
            .unwrap();
        let extra_id = extra.identity.container_id.clone();

        let mut entry = deployment_attempt_entry("echo", first.clone(), AttemptIntent::Desired);
        let record = AttemptsRecord::new(
            AttemptIntent::Desired,
            [(1, first.clone()), (2, extra)].into(),
        );
        store(
            &mut entry.deployment_metadata.deployment_objects,
            &record,
            LIMITS.max_bytes,
        )
        .unwrap();
        let catalog_path = directory.join("functions.json");
        Catalog::new(&catalog_path).save(&[entry], LIMITS).unwrap();
        let before = fs::read(&catalog_path).unwrap();

        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        let id = first.identity;
        let owner = format!("{:032x}", u128::from_be_bytes(id.token));
        let daemon = serve_socket_fixture(listener, move |path, body| {
            recorded.lock().unwrap().push(path.clone());
            if matches!(path.as_str(), CONTAINER_GET | TASK_GET) {
                assert!(
                    body.windows(id.container_id.len())
                        .any(|part| part == id.container_id.as_bytes()),
                    "{case}: reconcile may only inspect the desired attempt before aborting"
                );
            }
            let reply = match path.as_str() {
                path if Some(path) == unavailable => ("14", Body::empty()),
                VERSION_RPC => ("0", Body::from(vec![0; 5])),
                CONTAINER_GET if case == "foreign" => ("0", foreign_container_fixture(&id)),
                CONTAINER_GET => ("0", container_fixture(&id, &owner)),
                TASK_GET => {
                    let mut process = Vec::new();
                    fixture_bytes_field(&mut process, 2, id.container_id.as_bytes());
                    process.extend([3 << 3, 10, 4 << 3, 2]); // PID 10, Running
                    ("0", fixture_response(&process))
                }
                _ => ("12", Body::empty()),
            };
            std::future::ready(reply)
        });
        let state = AppState::new_with_containerd_provider(
            Config {
                experimental_in_memory: false,
                catalog_path: catalog_path.clone(),
                ..Config::default()
            },
            Arc::clone(&config),
        )
        .await
        .unwrap();
        let DispatchLookup::Unavailable { reason, .. } = state.dispatch_lookup("echo") else {
            panic!("{case}: a failed observation must fence dispatch");
        };
        assert!(reason.contains(message), "{case}: {reason}");
        {
            let calls = calls.lock().unwrap();
            assert!(
                calls.iter().all(|call| expected.contains(&call.as_str())),
                "{case}: {calls:?}"
            );
            assert!(
                expected
                    .iter()
                    .all(|expected| calls.iter().any(|call| call == expected)),
                "{case}: {calls:?}"
            );
        }
        assert_eq!(fs::read(&catalog_path).unwrap(), before, "{case}");
        assert_eq!(
            receipt
                .read_owned(&extra_key, &config.location.namespace, &extra_id)
                .unwrap()
                .conflist,
            conflist
        );
        shutdown(state).await;
        daemon.abort();
        let _ = daemon.await;
        fs::remove_dir_all(directory).unwrap();
    }
}

#[tokio::test]
async fn containerd_cleanup_fences_foreign_owner_then_removes_the_exact_attempt_once() {
    use std::{
        fs,
        os::unix::fs::PermissionsExt,
        sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };

    use crate::{
        containerd_cni_attachment::{CniAttachmentError, CniAttachmentStore},
        containerd_recovery::{AttemptIdentity, AttemptRecord},
    };

    const CONTAINER_GET: &str = "/containerd.services.containers.v1.Containers/Get";
    const CONTAINER_DELETE: &str = "/containerd.services.containers.v1.Containers/Delete";
    const TASK_GET: &str = "/containerd.services.tasks.v1.Tasks/Get";
    const SNAPSHOT_STAT: &str = "/containerd.services.snapshots.v1.Snapshots/Stat";
    const LEASE_LIST: &str = "/containerd.services.leases.v1.Leases/List";
    let directory = std::env::temp_dir().join(format!("cd-dedup-{}", std::process::id()));
    fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let config = socket_fixture_config(&directory);
    let identity = |id: &str, token| AttemptIdentity {
        container_id: id.into(),
        snapshot_key: id.into(),
        lease_id: id.into(),
        parent_chain_id: "parent-snapshot".into(),
        token: u128::to_be_bytes(token),
    };
    let owned = identity("target-r1", 42);
    let unrelated = identity("unrelated-r1", 43);
    let token = format!("{:032x}", u128::from_be_bytes(owned.token));
    let unrelated_token = format!("{:032x}", u128::from_be_bytes(unrelated.token));
    let namespace = &config.location.namespace;
    let receipts =
        CniAttachmentStore::new(&config.location.receipt_directory, config.max_receipt_bytes);
    let conflist =
        json!({"name":"fixture", "cniVersion":"1.0.0", "plugins":[{"type":"fixture-del"}]});
    for (key, attempt) in [(&token, &owned), (&unrelated_token, &unrelated)] {
        receipts
            .create(key, namespace, &attempt.container_id, conflist.clone())
            .unwrap();
    }
    let add_result = json!({"cniVersion":"1.0.0", "ips":[{"address":"10.90.10.2/24"}]});
    receipts
        .update_result(&token, namespace, &owned.container_id, add_result.clone())
        .unwrap();
    let receipt_path = Path::new(&config.location.receipt_directory).join(format!("{token}.json"));
    let unrelated_receipt_path =
        Path::new(&config.location.receipt_directory).join(format!("{unrelated_token}.json"));
    let receipt_before = fs::read(&receipt_path).unwrap();
    let unrelated_receipt_before = fs::read(&unrelated_receipt_path).unwrap();
    let plugin = directory.join("fixture-del");
    fs::write(
        &plugin,
        r#"#!/bin/sh
set -eu
fixture=${0%/*}
test "$CNI_COMMAND" = DEL
printf '%s\n' "$CNI_CONTAINERID" >> "$fixture/del-ids"
cat > "$fixture/del-input"
"#,
    )
    .unwrap();
    fs::set_permissions(&plugin, fs::Permissions::from_mode(0o700)).unwrap();

    let matches_owner = Arc::new(AtomicBool::new(false));
    let daemon_owner_matches = Arc::clone(&matches_owner);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let target = owned.clone();
    let other = unrelated.clone();
    let target_owner = token.clone();
    let other_owner = unrelated_token;
    let present = Arc::new(AtomicBool::new(true));
    let daemon_target_present = Arc::clone(&present);
    let daemon = serve_socket_fixture(listener, move |path, body| {
        let is_other = body
            .windows(other.container_id.len())
            .any(|part| part == other.container_id.as_bytes());
        recorded.lock().unwrap().push((path.clone(), is_other));
        let reply = match path.as_str() {
            VERSION_RPC | LEASE_LIST => ("0", Body::from(vec![0; 5])),
            CONTAINER_GET if is_other => ("0", container_fixture(&other, &other_owner)),
            CONTAINER_GET if !daemon_target_present.load(Ordering::Relaxed) => ("5", Body::empty()),
            CONTAINER_GET if daemon_owner_matches.load(Ordering::Relaxed) => {
                ("0", container_fixture(&target, &target_owner))
            }
            CONTAINER_GET => ("0", foreign_container_fixture(&target)),
            CONTAINER_DELETE if !is_other => {
                assert!(
                    body.windows(target.container_id.len())
                        .any(|part| part == target.container_id.as_bytes())
                );
                assert!(daemon_target_present.swap(false, Ordering::Relaxed));
                ("0", Body::from(vec![0; 5]))
            }
            TASK_GET | SNAPSHOT_STAT => ("5", Body::empty()),
            _ => ("12", Body::empty()),
        };
        std::future::ready(reply)
    });
    let catalog_path = directory.join("functions.json");
    let catalog = Catalog::new(&catalog_path);
    let pending = AttemptRecord::pending(config.location.clone(), owned.clone());
    let entry = deployment_attempt_entry("echo", pending, AttemptIntent::Cleanup);
    catalog.save(&[entry.clone()], LIMITS).unwrap();
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: catalog_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    assert!(
        matches!(state.dispatch_lookup("echo"), DispatchLookup::RemovalPending { remaining_resources, .. }
        if remaining_resources == [owned.container_id.clone()])
    );
    assert!(present.load(Ordering::Relaxed));
    assert_eq!(catalog.load(LIMITS).unwrap(), [entry]);
    assert_eq!(fs::read(&receipt_path).unwrap(), receipt_before);
    assert!(!directory.join("del-ids").exists());
    assert_eq!(
        *calls.lock().unwrap(),
        [
            (VERSION_RPC.to_owned(), false),
            (CONTAINER_GET.to_owned(), false)
        ]
    );

    matches_owner.store(true, Ordering::Relaxed);
    let router = crate::api::router(state.clone());
    let response = router
        .oneshot(
            Request::delete("/v1/functions/echo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
    assert!(catalog.load(LIMITS).unwrap().is_empty());
    assert!(!present.load(Ordering::Relaxed));
    assert_eq!(
        fs::read_to_string(directory.join("del-ids")).unwrap(),
        format!("{token}\n")
    );
    let input: Value =
        serde_json::from_slice(&fs::read(directory.join("del-input")).unwrap()).unwrap();
    assert_eq!(input["prevResult"], add_result);
    assert!(matches!(
        receipts.read_owned(&token, namespace, &owned.container_id),
        Err(CniAttachmentError::Missing)
    ));
    assert_eq!(
        fs::read(unrelated_receipt_path).unwrap(),
        unrelated_receipt_before
    );
    {
        let calls = calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|(path, _)| path == CONTAINER_DELETE)
                .count(),
            1
        );
        assert!(calls.iter().all(|(path, is_other)| {
            !is_other
                && matches!(
                    path.as_str(),
                    VERSION_RPC
                        | CONTAINER_GET
                        | CONTAINER_DELETE
                        | TASK_GET
                        | SNAPSHOT_STAT
                        | LEASE_LIST
                )
        }));
    }
    let namespace = namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let other = ContainerRecord::new(
        &namespace,
        &unrelated.container_id,
        &unrelated.snapshot_key,
        owner(unrelated.token),
    )
    .unwrap();
    assert!(
        other
            .observe_owned(&client, config.timeout)
            .await
            .unwrap()
            .is_some()
    );

    shutdown(state).await;
    daemon.abort();
    let _ = daemon.await;
    fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn containerd_cleanup_retries_saved_cni_del_without_daemon_metadata() {
    use std::{fs, os::unix::fs::PermissionsExt, sync::Mutex};

    use crate::{
        containerd_cni_attachment::{CniAttachmentError, CniAttachmentStore},
        containerd_cni_lifecycle::NetworkError,
        containerd_lifecycle::{LifecycleError, cleanup},
        containerd_recovery::{AttemptIdentity, AttemptRecord},
        containerd_replica::AttemptError,
    };

    const CONTAINER_GET: &str = "/containerd.services.containers.v1.Containers/Get";
    const TASK_GET: &str = "/containerd.services.tasks.v1.Tasks/Get";
    const SNAPSHOT_STAT: &str = "/containerd.services.snapshots.v1.Snapshots/Stat";
    const LEASE_LIST: &str = "/containerd.services.leases.v1.Leases/List";
    const ID: &str = "owned-replica";
    const KEY: &str = "4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a";

    let directory = std::env::temp_dir().join(format!("cd-del-{}", std::process::id()));
    fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let config = socket_fixture_config(&directory);
    let pending = AttemptRecord::pending(
        config.location.clone(),
        AttemptIdentity {
            container_id: ID.into(),
            snapshot_key: "owned-snapshot".into(),
            lease_id: "owned-lease".into(),
            parent_chain_id: "parent-snapshot".into(),
            token: [0x4a; 16],
        },
    );
    let namespace = &config.location.namespace;
    let store =
        CniAttachmentStore::new(&config.location.receipt_directory, config.max_receipt_bytes);
    store.create(KEY, namespace, ID, json!({
        "name": "recorded-network", "cniVersion": "1.0.0", "plugins": [{"type": "fixture-del"}]
    })).unwrap();
    let result = json!({"cniVersion": "1.0.0", "ips": [{"address": "10.90.10.2/24"}]});
    store
        .update_result(KEY, namespace, ID, result.clone())
        .unwrap();

    let plugin = directory.join("fixture-del");
    fs::write(
        &plugin,
        r#"#!/bin/sh
set -eu
fixture=${0%/*}
test "$CNI_COMMAND" = DEL
printf '%s\n' "$CNI_CONTAINERID" >> "$fixture/del-ids"
cat > "$fixture/del-input"
test -f "$fixture/allow-del"
"#,
    )
    .unwrap();
    fs::set_permissions(&plugin, fs::Permissions::from_mode(0o700)).unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let daemon = serve_socket_fixture(listener, move |path, _| {
        let response = match path.as_str() {
            VERSION_RPC | LEASE_LIST => ("0", Body::from(vec![0; 5])),
            CONTAINER_GET | TASK_GET | SNAPSHOT_STAT => ("5", Body::empty()),
            _ => ("12", Body::empty()),
        };
        recorded.lock().unwrap().push(path);
        std::future::ready(response)
    });

    assert!(matches!(
        cleanup(&config, &pending).await,
        Err(LifecycleError::Attempt(AttemptError::ReleaseNetwork(
            NetworkError::Del(_)
        )))
    ));
    assert_eq!(
        store.read_owned(KEY, namespace, ID).unwrap().add_result,
        Some(result.clone())
    );
    assert_eq!(
        *calls.lock().unwrap(),
        [VERSION_RPC, CONTAINER_GET, TASK_GET]
    );
    assert_eq!(
        fs::read_to_string(directory.join("del-ids")).unwrap(),
        format!("{KEY}\n")
    );

    fs::write(directory.join("allow-del"), []).unwrap();
    cleanup(&config, &pending).await.unwrap();
    assert!(matches!(
        store.read_owned(KEY, namespace, ID),
        Err(CniAttachmentError::Missing)
    ));
    assert_eq!(
        fs::read_to_string(directory.join("del-ids")).unwrap(),
        format!("{KEY}\n{KEY}\n")
    );
    let input: Value =
        serde_json::from_slice(&fs::read(directory.join("del-input")).unwrap()).unwrap();
    assert_eq!(input["name"], "recorded-network");
    assert_eq!(input["prevResult"], result);
    assert_eq!(
        calls.lock().unwrap()[3..],
        [
            VERSION_RPC,
            CONTAINER_GET,
            TASK_GET,
            CONTAINER_GET,
            SNAPSHOT_STAT,
            LEASE_LIST
        ]
    );

    daemon.abort();
    let _ = daemon.await;
    fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn containerd_delete_removes_only_the_owned_snapshot_when_runtime_is_absent() {
    use crate::containerd_recovery::{AttemptIdentity, AttemptRecord};
    use nanofaas_containerd::MetadataError;
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    const CONTAINER_GET: &str = "/containerd.services.containers.v1.Containers/Get";
    const CONTAINER_DELETE: &str = "/containerd.services.containers.v1.Containers/Delete";
    const TASK_GET: &str = "/containerd.services.tasks.v1.Tasks/Get";
    const SNAPSHOT_STAT: &str = "/containerd.services.snapshots.v1.Snapshots/Stat";
    const SNAPSHOT_REMOVE: &str = "/containerd.services.snapshots.v1.Snapshots/Remove";
    const LEASE_LIST: &str = "/containerd.services.leases.v1.Leases/List";

    let directory = std::env::temp_dir().join(format!("cd-snapshot-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let config = socket_fixture_config(&directory);
    let token = [0x2a; 16];
    let key = format!("nanofaas-{:032x}", u128::from_be_bytes(token));
    let identity = AttemptIdentity {
        container_id: key.clone(),
        snapshot_key: key.clone(),
        lease_id: key.clone(),
        parent_chain_id: "parent-snapshot".into(),
        token,
    };
    let foreign_identity = AttemptIdentity {
        container_id: "foreign-r1".into(),
        snapshot_key: "foreign-snapshot".into(),
        lease_id: "foreign-lease".into(),
        parent_chain_id: "foreign-parent".into(),
        token: [0x3b; 16],
    };
    let foreign_present = Arc::new(AtomicBool::new(true));
    let live_foreign = Arc::clone(&foreign_present);
    let daemon_foreign = foreign_identity.clone();
    let correct_owner = format!("{:032x}", u128::from_be_bytes(token));
    let snapshot = Arc::new(Mutex::new(Some("00".repeat(16))));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let residual = Arc::clone(&snapshot);
    let daemon_identity = identity.clone();
    let daemon = serve_socket_fixture(listener, move |path, body| {
        let foreign = body
            .windows(daemon_foreign.container_id.len())
            .any(|part| part == daemon_foreign.container_id.as_bytes());
        let reply = match path.as_str() {
            CONTAINER_GET if foreign && live_foreign.load(Ordering::SeqCst) => {
                ("0", foreign_container_fixture(&daemon_foreign))
            }
            CONTAINER_DELETE if foreign => {
                live_foreign.store(false, Ordering::SeqCst);
                ("0", Body::from(vec![0; 5]))
            }
            VERSION_RPC | LEASE_LIST => ("0", Body::from(vec![0; 5])),
            CONTAINER_GET | TASK_GET => ("5", Body::empty()),
            SNAPSHOT_STAT => match residual.lock().unwrap().as_deref() {
                Some(owner) => ("0", snapshot_stat_fixture(&daemon_identity, owner)),
                None => ("5", Body::empty()),
            },
            SNAPSHOT_REMOVE => {
                if residual.lock().unwrap().take().is_some() {
                    ("0", Body::from(vec![0; 5]))
                } else {
                    ("5", Body::empty())
                }
            }
            _ => ("12", Body::empty()),
        };
        recorded.lock().unwrap().push((path, body));
        std::future::ready(reply)
    });

    let catalog_path = directory.join("functions.json");
    let catalog = Catalog::new(catalog_path.clone());
    let pending = AttemptRecord::pending(config.location.clone(), identity.clone());
    let foreign_entry = deployment_attempt_entry(
        "other",
        AttemptRecord::pending(config.location.clone(), foreign_identity.clone()),
        AttemptIntent::Cleanup,
    );
    catalog
        .save(
            &[
                deployment_attempt_entry("echo", pending.clone(), AttemptIntent::Cleanup),
                foreign_entry.clone(),
            ],
            LIMITS,
        )
        .unwrap();
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: catalog_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let foreign_record = ContainerRecord::new(
        &namespace,
        &foreign_identity.container_id,
        &foreign_identity.snapshot_key,
        owner(foreign_identity.token),
    )
    .unwrap();
    assert!(matches!(
        foreign_record.observe_owned(&client, config.timeout).await,
        Err(MetadataError::OwnershipMismatch)
    ));
    let router = crate::api::router(state.clone());
    let delete = || {
        router.clone().oneshot(
            Request::delete("/v1/functions/echo")
                .body(Body::empty())
                .unwrap(),
        )
    };
    let failed = tokio::time::timeout(Duration::from_secs(5), delete())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed.status(), 409);
    let body = axum::body::to_bytes(failed.into_body(), 4096)
        .await
        .unwrap();
    let failed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(failed["error"], "FUNCTION_REMOVAL_PENDING");
    assert_eq!(
        snapshot.lock().unwrap().as_deref(),
        Some("00000000000000000000000000000000")
    );
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|(path, _)| path == SNAPSHOT_REMOVE)
    );
    let saved = catalog.load(LIMITS).unwrap();
    assert_eq!(saved.len(), 2);
    let target = saved
        .iter()
        .find(|entry| entry.spec.name.as_deref() == Some("echo"))
        .unwrap();
    let record = read(
        &target.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Cleanup);
    assert_eq!(record.attempts[&1], pending);

    let before = calls.lock().unwrap().len();
    *snapshot.lock().unwrap() = Some(correct_owner);
    let retried = tokio::time::timeout(Duration::from_secs(5), delete())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retried.status(), 204);
    assert!(snapshot.lock().unwrap().is_none());
    assert_eq!(catalog.load(LIMITS).unwrap(), [foreign_entry]);
    {
        let calls = calls.lock().unwrap();
        let calls = &calls[before..];
        let paths: Vec<_> = calls.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(
            paths,
            [
                VERSION_RPC,
                CONTAINER_GET,
                TASK_GET,
                CONTAINER_GET,
                SNAPSHOT_STAT,
                SNAPSHOT_REMOVE,
                LEASE_LIST
            ]
        );
        assert!(
            calls[5]
                .1
                .windows(key.len())
                .any(|part| part == key.as_bytes())
        );
    }

    assert!(foreign_present.load(Ordering::SeqCst));
    assert!(matches!(
        foreign_record.observe_owned(&client, config.timeout).await,
        Err(MetadataError::OwnershipMismatch)
    ));

    let before = calls.lock().unwrap().len();
    let before_delete = std::fs::read(&catalog_path).unwrap();
    let delete_foreign = router.clone().oneshot(
        Request::delete("/v1/functions/other")
            .body(Body::empty())
            .unwrap(),
    );
    let response = tokio::time::timeout(Duration::from_secs(5), delete_foreign)
        .await
        .expect("DELETE of the conflicted record must finish")
        .unwrap();
    assert_eq!(response.status(), 409);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let error: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(error["error"], "FUNCTION_REMOVAL_PENDING");
    assert!(
        error["message"]
            .as_str()
            .unwrap()
            .contains(&foreign_identity.container_id)
    );
    {
        let calls = calls.lock().unwrap();
        let [version, get] = &calls[before..] else {
            panic!("ownership mismatch must stop cleanup before any task or resource operation");
        };
        assert_eq!(version.0, VERSION_RPC);
        assert_eq!(get.0, CONTAINER_GET);
        assert!(
            get.1
                .windows(foreign_identity.container_id.len())
                .any(|value| value == foreign_identity.container_id.as_bytes())
        );
    }
    assert!(matches!(
        state.dispatch_lookup("other"),
        DispatchLookup::RemovalPending { .. }
    ));
    assert!(foreign_present.load(Ordering::SeqCst));
    assert_eq!(std::fs::read(&catalog_path).unwrap(), before_delete);

    shutdown(state).await;
    daemon.abort();
    let _ = daemon.await;
    std::fs::remove_dir_all(directory).unwrap();
}

pub(crate) async fn verify_multi_registration(
    fixture: &Path,
    config: Arc<ContainerdConfig>,
    image: &str,
) {
    let namespace = config.location.namespace.parse().unwrap();
    let (client, _) = connect_version(
        Path::new(&config.location.socket_path),
        &namespace,
        config.timeout,
    )
    .await
    .unwrap();
    let state_directory = &config.location.state_directory;
    let receipt_directory = &config.location.receipt_directory;

    // Desired zero: one durable Desired entry with no attempts, no daemon or
    // image call and no dispatch pool.
    let zero_path = fixture.join("multi-registration-zero.json");
    let zero_name = "multi-registration-zero";
    let zero_state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: zero_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let zero_router = crate::api::router(zero_state.clone());
    let state_files = std::fs::read_dir(state_directory).unwrap().count();
    let receipts = std::fs::read_dir(receipt_directory).unwrap().count();
    let (status, registered) = register(
        &zero_router,
        json!({
            "name": zero_name,
            "image": "registry.invalid/nanofaas/probe:zero-must-not-pull",
            "executionMode": "DEPLOYMENT",
            "timeoutMs": 30_000,
            "concurrency": 1,
            "scalingConfig": {"minReplicas": 0, "maxReplicas": 3}
        }),
    )
    .await;
    assert_eq!(status, 201, "{registered}");
    assert_eq!(registered["name"], zero_name);
    assert_eq!(registered["effectiveExecutionMode"], "DEPLOYMENT");
    assert_eq!(registered["deploymentBackend"], CONTAINERD_BACKEND_ID);
    assert!(
        registered["endpointUrl"].is_null(),
        "zero desired replicas must not publish an endpoint"
    );
    assert!(
        registered["deploymentObjects"]
            .get(CONTAINERD_ATTEMPT_RECORD_KEY)
            .is_none(),
        "the private attempt record must not leak into the response"
    );
    assert_eq!(
        std::fs::read_dir(state_directory).unwrap().count(),
        state_files,
        "zero registration must not create a runtime state path"
    );
    assert_eq!(
        std::fs::read_dir(receipt_directory).unwrap().count(),
        receipts,
        "zero registration must not create a CNI receipt"
    );

    let zero_catalog = Catalog::new(zero_path.clone());
    let zero_entries = zero_catalog.load(LIMITS).unwrap();
    let [zero_entry] = zero_entries.as_slice() else {
        panic!("zero registration must persist exactly one function");
    };
    assert_eq!(zero_entry.deployment_metadata.desired_replicas, Some(0));
    assert!(zero_entry.spec.endpoint_url.is_none());
    assert!(
        zero_entry
            .deployment_metadata
            .effective_endpoint_url
            .is_none()
    );
    let zero_record = read(
        &zero_entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(zero_record.intent, AttemptIntent::Desired);
    assert!(zero_record.attempts.is_empty());

    let zero_invoke = zero_router
        .clone()
        .oneshot(
            Request::post(format!("/v1/functions/{zero_name}:invoke"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input":0}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = zero_invoke.status().as_u16();
    let body = axum::body::to_bytes(zero_invoke.into_body(), 64 * 1024)
        .await
        .unwrap();
    let invocation: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, 503, "{invocation}");
    assert_eq!(invocation["error"]["code"], "RUNTIME_HANDLER_SATURATED");
    assert_eq!(invocation["statusCode"], 503);

    shutdown(zero_state).await;
    std::fs::remove_file(zero_path).unwrap();

    // Desired two: the actual POST must persist both exact indexed attempts
    // before launch, publish one Desired entry after readiness, and route
    // repeat invocations across both verified SDK replicas.
    let two_path = fixture.join("multi-registration-two.json");
    let name = "multi-registration-two";
    let receipts_before = std::fs::read_dir(receipt_directory).unwrap().count();
    let state = AppState::new_with_containerd_provider(
        Config {
            experimental_in_memory: false,
            catalog_path: two_path.clone(),
            ..Config::default()
        },
        Arc::clone(&config),
    )
    .await
    .unwrap();
    let router = crate::api::router(state.clone());
    let (status, registered) = register(
        &router,
        json!({
            "name": name,
            "image": image,
            "executionMode": "DEPLOYMENT",
            "timeoutMs": 30_000,
            "concurrency": 1,
            "scalingConfig": {"minReplicas": 2, "maxReplicas": 4}
        }),
    )
    .await;
    assert_eq!(status, 201, "{registered}");
    assert_eq!(registered["name"], name);
    assert_eq!(registered["effectiveExecutionMode"], "DEPLOYMENT");
    assert_eq!(registered["deploymentBackend"], CONTAINERD_BACKEND_ID);
    let published_endpoint = registered["endpointUrl"]
        .as_str()
        .expect("two ready replicas must publish an endpoint");
    assert!(
        published_endpoint.starts_with("http://") && published_endpoint.ends_with(":8080/invoke")
    );
    assert!(
        registered["deploymentObjects"]
            .get(CONTAINERD_ATTEMPT_RECORD_KEY)
            .is_none(),
        "the private attempt record must not leak into the response"
    );
    assert!(matches!(
        state.dispatch_lookup(name),
        DispatchLookup::Available(..)
    ));

    let catalog = Catalog::new(two_path.clone());
    let entries = catalog.load(LIMITS).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("multi registration must persist exactly one function");
    };
    assert_eq!(entry.deployment_metadata.desired_replicas, Some(2));
    assert_eq!(entry.spec.endpoint_url.as_deref(), Some(published_endpoint));
    assert_eq!(
        entry.deployment_metadata.effective_endpoint_url.as_deref(),
        Some(published_endpoint)
    );
    let record = read(
        &entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(record.intent, AttemptIntent::Desired);
    assert_eq!(record.attempts.len(), 2);
    let first = record.attempts.get(&1).expect("replica index 1");
    let second = record.attempts.get(&2).expect("replica index 2");
    assert_eq!(first.phase, AttemptPhase::Published);
    assert_eq!(second.phase, AttemptPhase::Published);
    assert_ne!(
        first.identity.token, second.identity.token,
        "each replica attempt needs its own exact token"
    );
    assert_ne!(first.identity.container_id, second.identity.container_id);

    // The persisted token must be the token that owns the live task metadata.
    for attempt in [first, second] {
        let metadata = ContainerRecord::new(
            &namespace,
            &attempt.identity.container_id,
            &attempt.identity.snapshot_key,
            owner(attempt.identity.token),
        )
        .unwrap();
        assert!(
            metadata
                .observe_owned(&client, config.timeout)
                .await
                .unwrap()
                .is_some(),
            "the catalog token must own the exact container metadata"
        );
        let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
        assert_eq!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskStatus::Running
        );
    }

    let members = recover_desired_membership(
        &config,
        &entry.deployment_metadata.deployment_objects,
        2,
        LIMITS.max_bytes,
    )
    .await
    .unwrap();
    assert_eq!(members.len(), 2);
    let endpoints: Vec<String> = members
        .iter()
        .map(|member| member.endpoint.clone())
        .collect();
    assert_eq!(endpoints[0], published_endpoint);
    assert_ne!(endpoints[0], endpoints[1]);

    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout)
        .build()
        .unwrap();
    let mut served = BTreeSet::new();
    for seed in [61, 62, 63, 64] {
        let invoked = invoke(&router, name, seed).await;
        assert_eq!(invoked["status"], "success");
        assert_eq!(invoked["output"], seed);
        let execution_id = invoked["executionId"].as_str().unwrap();
        let mut found = None;
        for (index, endpoint) in endpoints.iter().enumerate() {
            let base = endpoint.strip_suffix("/invoke").unwrap();
            let receipt = http
                .get(format!("{base}/runtime/executions/{execution_id}"))
                .send()
                .await
                .unwrap();
            if receipt.status().is_success() {
                let receipt: Value =
                    serde_json::from_slice(&receipt.bytes().await.unwrap()).unwrap();
                assert_eq!(receipt["executionId"], execution_id);
                assert_eq!(receipt["dispatchAttempt"], "1");
                assert_eq!(receipt["state"], "RELEASED");
                assert!(
                    found.replace(index).is_none(),
                    "one execution reached both replicas"
                );
            } else {
                assert_eq!(receipt.status().as_u16(), 404);
            }
        }
        served.insert(found.expect("one verified replica owns the execution receipt"));
    }
    assert_eq!(
        served,
        BTreeSet::from([0, 1]),
        "repeat invocations must use both verified endpoints"
    );

    shutdown(state).await;
    let first_task = Task::new(&namespace, &first.identity.container_id).unwrap();
    let second_task = Task::new(&namespace, &second.identity.container_id).unwrap();
    let retained = first_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    let departing = second_task
        .observe(&client, config.timeout)
        .await
        .unwrap()
        .unwrap();
    let cgroup = |pid| std::fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap();
    assert_ne!(
        cgroup(retained.pid),
        cgroup(departing.pid),
        "replicas must have separate cgroups before their lifecycle can diverge"
    );
    let restart = async || {
        AppState::new_with_containerd_provider(
            Config {
                experimental_in_memory: false,
                catalog_path: two_path.clone(),
                ..Config::default()
            },
            Arc::clone(&config),
        )
        .await
        .unwrap()
    };

    // Interrupt a shrink after saving the desired count but before removing
    // the departing task. The next process must use that saved exact identity.
    let mut shrinking = entry.clone();
    shrinking.deployment_metadata.desired_replicas = Some(1);
    catalog.save(&[shrinking], LIMITS).unwrap();

    let token = u128::from_be_bytes(second.identity.token);
    let receipt = Path::new(receipt_directory).join(format!("{token:032x}.json"));
    let withheld = fixture.join("withheld-shrink-receipt.json");
    std::fs::rename(&receipt, &withheld).unwrap();
    let failed = restart().await;
    std::fs::rename(&withheld, &receipt).unwrap();
    assert!(matches!(
        failed.dispatch_lookup(name),
        DispatchLookup::Unavailable { .. }
    ));
    let [still_shrinking]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    assert_eq!(
        still_shrinking.deployment_metadata.desired_replicas,
        Some(1)
    );
    assert_eq!(
        read(
            &still_shrinking.deployment_metadata.deployment_objects,
            LIMITS.max_bytes
        )
        .unwrap()
        .unwrap(),
        record,
        "an interrupted cleanup must keep its exact durable identity for retry"
    );
    assert_eq!(
        first_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .as_ref(),
        Some(&retained)
    );
    shutdown(failed).await;

    let shrunk = restart().await;
    let [mut smaller]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let smaller_record = read(
        &smaller.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        smaller_record.attempts.keys().copied().collect::<Vec<_>>(),
        [1],
        "startup must finish the saved shrink"
    );
    assert_eq!(smaller_record.attempts[&1].identity, first.identity);
    assert_eq!(
        first_task.observe(&client, config.timeout).await.unwrap(),
        Some(retained)
    );
    assert!(
        second_task
            .observe(&client, config.timeout)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        invoke(&crate::api::router(shrunk.clone()), name, 65).await["output"],
        65
    );
    shutdown(shrunk).await;

    smaller.deployment_metadata.desired_replicas = Some(0);
    catalog.save(&[smaller], LIMITS).unwrap();
    let empty = restart().await;
    let [empty_entry]: [CatalogEntry; 1] = catalog.load(LIMITS).unwrap().try_into().unwrap();
    let empty_record = read(
        &empty_entry.deployment_metadata.deployment_objects,
        LIMITS.max_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(empty_record.intent, AttemptIntent::Desired);
    assert!(empty_record.attempts.is_empty());
    assert!(empty.get_function(name).unwrap().endpoint_url.is_none());
    shutdown(empty).await;
    for attempt in [first, second] {
        let task = Task::new(&namespace, &attempt.identity.container_id).unwrap();
        assert!(
            task.observe(&client, config.timeout)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        std::fs::read_dir(receipt_directory).unwrap().count(),
        receipts_before
    );
    std::fs::remove_file(two_path).unwrap();
}
