//! A CPU limit is changed on the tasks that run. The stored spec follows only
//! what the runtime accepted, so it also tells which replicas have the limit.

use super::*;
use crate::containerd_lifecycle::ContainerdDriver;
use crate::containerd_recovery::{AttemptRecord, AttemptsRecord, store};
use std::{collections::BTreeMap, sync::Mutex};

const CONTAINER_GET: &str = "/containerd.services.containers.v1.Containers/Get";
const CONTAINER_UPDATE: &str = "/containerd.services.containers.v1.Containers/Update";
const TASK_GET: &str = "/containerd.services.tasks.v1.Tasks/Get";
const TASK_UPDATE: &str = "/containerd.services.tasks.v1.Tasks/Update";
const STOPPED: u8 = 3;
const RUNNING: u8 = 2;

fn with_limit(limit: &str) -> nanofaas_protocol::FunctionSpec {
    serde_json::from_value(json!({
        "name": "echo", "image": "example/echo:1", "executionMode": "DEPLOYMENT",
        "resources": {
            "requests": {"cpu": 0.25},
            "limits": {"cpu": limit.parse::<serde_json::Number>().unwrap(), "memoryMiB": 64}
        }
    }))
    .unwrap()
}

/// The JSON document a protobuf message carries.
fn document(body: &[u8]) -> Value {
    let start = body.iter().position(|byte| *byte == b'{').unwrap();
    let end = body.iter().rposition(|byte| *byte == b'}').unwrap();
    serde_json::from_slice(&body[start..=end]).unwrap()
}

/// One replica as the daemon has it: its stored spec and its task's state.
struct Replica {
    attempt: AttemptRecord,
    spec: Value,
    task: Option<u8>,
    refuses: bool,
}

struct Daemon {
    replicas: Mutex<Vec<Replica>>,
    /// Every change, as "replica RPC" with the document it carried.
    changes: Mutex<Vec<(u128, String, Value)>>,
}

impl Daemon {
    fn reply(&self, path: &str, body: &[u8]) -> (&'static str, Body) {
        if path == VERSION_RPC {
            return ("0", Body::from(vec![0; 5]));
        }
        let mut replicas = self.replicas.lock().unwrap();
        let Some(replica) = replicas.iter_mut().find(|replica| {
            let id = replica.attempt.identity.container_id.as_bytes();
            body.windows(id.len()).any(|part| part == id)
        }) else {
            return ("5", Body::empty());
        };
        let identity = &replica.attempt.identity;
        let token = u128::from_be_bytes(identity.token);
        let changed = |rpc: &str| {
            let change = (token, rpc.to_owned(), document(body));
            self.changes.lock().unwrap().push(change);
        };
        match path {
            CONTAINER_GET => {
                let owner = format!("{token:032x}");
                let mut spec = Vec::new();
                fixture_bytes_field(&mut spec, 1, b"spec");
                fixture_bytes_field(&mut spec, 2, replica.spec.to_string().as_bytes());
                let mut container = container_message(identity, &owner);
                fixture_bytes_field(&mut container, 5, &spec);
                ("0", fixture_response(&container))
            }
            TASK_GET => match replica.task {
                None => ("5", Body::empty()),
                Some(status) => {
                    let mut process = Vec::new();
                    fixture_bytes_field(&mut process, 2, identity.container_id.as_bytes());
                    process.extend([3 << 3, 10, 4 << 3, status]);
                    ("0", fixture_response(&process))
                }
            },
            TASK_UPDATE if replica.refuses => ("13", Body::empty()),
            TASK_UPDATE => {
                changed("task");
                ("0", Body::from(vec![0; 5]))
            }
            CONTAINER_UPDATE => {
                changed("spec");
                replica.spec = document(body);
                ("0", Body::from(vec![0; 5]))
            }
            _ => ("12", Body::empty()),
        }
    }
}

#[tokio::test]
async fn every_replica_is_changed_in_place_and_a_refusal_is_not_stored() {
    let directory = std::env::temp_dir().join(format!("cd-cpu-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let config = socket_fixture_config(&directory);
    let stored = |quota: i64| {
        json!({"linux": {"resources": {
            "cpu": {"shares": 256, "quota": quota, "period": 100_000, "cpus": "0-1"},
            "memory": {"limit": 64 << 20}
        }}})
    };
    let replica = |token, task, refuses| Replica {
        attempt: published_attempt(&config, token),
        spec: stored(100_000),
        task,
        refuses,
    };
    let replicas = vec![
        replica(41, Some(RUNNING), false),
        replica(42, Some(RUNNING), true),
        replica(43, Some(STOPPED), false),
        replica(44, None, false),
    ];
    let mut attempts: BTreeMap<u32, AttemptRecord> = (1..)
        .zip(replicas.iter().map(|replica| replica.attempt.clone()))
        .collect();
    // Published, but its container is gone.
    attempts.insert(5, published_attempt(&config, 45));
    // Reserved for a launch that has not happened: it starts with the limit.
    let mut reserved = published_attempt(&config, 46);
    reserved.phase = AttemptPhase::Replacing;
    attempts.insert(6, reserved);
    let mut objects = BTreeMap::new();
    let record = AttemptsRecord::new(AttemptIntent::Desired, attempts);
    store(&mut objects, &record, LIMITS.max_bytes).unwrap();

    let daemon = Arc::new(Daemon {
        replicas: Mutex::new(replicas),
        changes: Mutex::default(),
    });
    let served = Arc::clone(&daemon);
    let server = serve_socket_fixture(listener, move |path, body| {
        std::future::ready(served.reply(&path, &body))
    });
    let provider = ContainerdDriver {
        config: &config,
        admission: None,
    };
    let applied = async |limit: &str| {
        let status = provider
            .cpu_status(&with_limit(limit), &objects, LIMITS.max_bytes)
            .await
            .unwrap();
        (status.replicas, status.applied_replicas)
    };
    assert_eq!(applied("1").await, (5, 4));

    let spec = with_limit("1.5");
    let refused = provider
        .set_cpu(&spec, &objects, LIMITS.max_bytes)
        .await
        .unwrap_err();

    assert!(
        refused
            .starts_with("The CPU limit of 2 of 5 replicas of function 'echo' was not changed: ")
            && refused.contains("task operation failed"),
        "{refused}"
    );
    let update = json!({"cpu": {"shares": 256, "quota": 150_000, "period": 100_000}});
    let change = |token, rpc: &str, document: &Value| (token, rpc.to_owned(), document.clone());
    assert_eq!(
        *daemon.changes.lock().unwrap(),
        [
            // The task first: a value the runtime refuses must not wait in the
            // spec for the next start.
            change(41, "task", &update),
            change(41, "spec", &stored(150_000)),
            change(43, "spec", &stored(150_000)),
            change(44, "spec", &stored(150_000)),
        ]
    );
    assert_eq!(applied("1.5").await, (5, 3));
    assert_eq!(applied("1").await, (5, 1));

    // Repeating the request is how a failed change is retried.
    daemon.replicas.lock().unwrap()[1].refuses = false;
    let refused = provider
        .set_cpu(&spec, &objects, LIMITS.max_bytes)
        .await
        .unwrap_err();
    assert!(
        refused.contains("1 of 5") && refused.contains("missing"),
        "{refused}"
    );
    assert_eq!(applied("1.5").await, (5, 4));

    server.abort();
    let _ = server.await;
    let unreachable = "cannot connect to containerd";
    let status = provider.cpu_status(&spec, &objects, LIMITS.max_bytes);
    assert!(status.await.unwrap_err().contains(unreachable));
    std::fs::remove_dir_all(directory).unwrap();
}

async fn cpu(router: &axum::Router, body: Option<Value>) -> (u16, Value) {
    let request = Request::builder()
        .method(if body.is_some() { "PUT" } else { "GET" })
        .uri("/v1/functions/echo/cpu")
        .header("content-type", "application/json")
        .body(Body::from(body.unwrap_or_default().to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn the_limit_of_a_function_without_replicas_is_saved_for_the_next_ones() {
    let directory = std::env::temp_dir().join(format!("cd-cpu-0-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    // Registration asks for the daemon's version; no replica is ever touched.
    let server = serve_socket_fixture(listener, |path, _| {
        std::future::ready(match path.as_str() {
            VERSION_RPC => ("0", Body::from(vec![0; 5])),
            _ => ("12", Body::empty()),
        })
    });
    let catalog_path = directory.join("functions.json");
    let start = async || {
        AppState::new_with_containerd_provider(
            Config {
                experimental_in_memory: false,
                catalog_path: catalog_path.clone(),
                ..Config::default()
            },
            socket_fixture_config(&directory),
        )
        .await
        .unwrap()
    };
    let state = start().await;
    let router = crate::api::router(state.clone());
    let function = json!({
        "name": "echo", "image": "example/echo:1", "executionMode": "DEPLOYMENT",
        "resources": {"limits": {"cpu": 1}}, "scalingConfig": {"minReplicas": 0}
    });
    let (status, body) = register(&router, function).await;
    assert_eq!(status, 201, "{body}");

    let (status, body) = cpu(&router, Some(json!({"limit": 0.009}))).await;
    assert_eq!(status, 400);
    assert_eq!(body["message"], "CPU limit must be at least 0.01");
    // There is no ceiling: the kernel takes a quota above the host's CPUs.
    assert_eq!(
        cpu(&router, Some(json!({"limit": 999}))).await,
        (200, json!({"function": "echo", "limit": 999}))
    );
    shutdown(state).await;

    let saved = Catalog::new(catalog_path.clone()).load(LIMITS).unwrap();
    assert_eq!(saved[0].deployment_metadata.desired_cpu, Some(999.into()));
    let state = start().await;
    let router = crate::api::router(state.clone());
    assert_eq!(
        cpu(&router, None).await,
        (
            200,
            json!({"function": "echo", "limit": 999, "replicas": 0, "appliedReplicas": 0})
        )
    );
    shutdown(state).await;
    server.abort();
    let _ = server.await;
    std::fs::remove_dir_all(directory).unwrap();
}
