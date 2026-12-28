//! What the running replicas of a function have used, by the moment containerd measured it.

use super::*;
use crate::containerd_lifecycle::ContainerdDriver;
use crate::containerd_recovery::{AttemptsRecord, store};
use nanofaas_execution_runtime::usage::{FunctionUsage, ReplicaUsage};
use std::{
    collections::BTreeMap,
    sync::Mutex,
    time::{Duration, SystemTime},
};
use tokio::time::Instant;

const TASK_METRICS: &str = "/containerd.services.tasks.v1.Tasks/Metrics";
const MEASURED_AT: u64 = 1_798_441_912;

/// `Metric{timestamp = 1, id = 2, data = 3}` with the containerd/cgroups
/// `Metrics{cpu = 2: {usage_usec = 1}, memory = 4: {inactive_file = 13, usage = 32}}`.
fn metric(container: &str) -> Vec<u8> {
    let [
        mut at,
        mut cpu,
        mut memory,
        mut cgroup,
        mut data,
        mut metric,
    ] = [const { Vec::new() }; 6];
    varint_field(&mut at, 1, MEASURED_AT);
    varint_field(&mut cpu, 1, 2_500_000);
    varint_field(&mut memory, 13, 300);
    varint_field(&mut memory, 32, 1_000);
    fixture_bytes_field(&mut cgroup, 2, &cpu);
    fixture_bytes_field(&mut cgroup, 4, &memory);
    fixture_bytes_field(&mut data, 1, b"io.containerd.cgroups.v2.Metrics");
    fixture_bytes_field(&mut data, 2, &cgroup);
    fixture_bytes_field(&mut metric, 1, &at);
    fixture_bytes_field(&mut metric, 2, container.as_bytes());
    fixture_bytes_field(&mut metric, 3, &data);
    metric
}

fn used(replica: &str) -> ReplicaUsage {
    ReplicaUsage {
        replica_id: replica.to_owned(),
        at: SystemTime::UNIX_EPOCH + Duration::from_secs(MEASURED_AT),
        cpu_seconds: 2.5,
        memory_bytes: 700,
    }
}

/// What containerd does when a container is asked for.
#[derive(Clone, Copy, PartialEq)]
enum Answer {
    Measured,
    Unknown,
    Never,
}

#[tokio::test]
async fn the_replicas_that_run_are_read_and_the_silent_ones_are_named() {
    let directory = std::env::temp_dir().join(format!("cd-usage-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let listener = tokio::net::UnixListener::bind(directory.join("engine.sock")).unwrap();
    let config = socket_fixture_config(&directory);
    let answers = Arc::new(Mutex::new(BTreeMap::from([
        ("replica-41", Answer::Measured),
        ("replica-42", Answer::Measured),
        ("replica-43", Answer::Measured),
        ("replica-44", Answer::Measured),
        ("replica-45", Answer::Unknown),
    ])));
    let served = Arc::clone(&answers);
    let server = serve_socket_fixture(listener, move |path, body| {
        let asked = served.lock().unwrap().iter().find_map(|(id, answer)| {
            let found = body.windows(id.len()).any(|part| part == id.as_bytes());
            found.then_some((*id, *answer))
        });
        async move {
            match (path.as_str(), asked) {
                (VERSION_RPC, _) | (TASK_METRICS, Some((_, Answer::Unknown))) => {
                    ("0", Body::from(vec![0; 5]))
                }
                (TASK_METRICS, Some((id, Answer::Measured))) => {
                    ("0", fixture_response(&metric(id)))
                }
                (TASK_METRICS, Some((_, Answer::Never))) => std::future::pending().await,
                _ => ("12", Body::empty()),
            }
        }
    });
    let provider = ContainerdDriver {
        config: &config,
        admission: None,
    };
    let recorded = |attempts| {
        let mut objects = BTreeMap::new();
        let record = AttemptsRecord::new(AttemptIntent::Desired, attempts);
        store(&mut objects, &record, LIMITS.max_bytes).unwrap();
        objects
    };
    let read = async |objects: &BTreeMap<String, String>, wait| {
        let deadline = Instant::now() + wait;
        let mut usage = provider.usage(objects, LIMITS.max_bytes, deadline).await;
        usage
            .replicas
            .sort_by(|left, right| left.replica_id.cmp(&right.replica_id));
        usage
    };
    let mut starting = published_attempt(&config, 43);
    starting.phase = AttemptPhase::Pending;
    // One goes on serving when it cannot be closed; the other is no longer there.
    let [closing, closed] = [44, 45].map(|id| {
        let mut leaving = published_attempt(&config, id);
        leaving.phase = AttemptPhase::Replacing;
        leaving
    });
    let objects = recorded(BTreeMap::from([
        (1, published_attempt(&config, 41)),
        (2, published_attempt(&config, 42)),
        (3, starting),
        (4, closing),
        (5, closed),
    ]));
    let enough = Duration::from_secs(5);

    let expected = FunctionUsage {
        replicas: ["replica-41", "replica-42", "replica-44"].map(used).into(),
        missing: None,
    };
    assert_eq!(read(&objects, enough).await, expected);

    answers.lock().unwrap().insert("replica-42", Answer::Never);
    let start = Instant::now();
    let usage = read(&objects, Duration::from_millis(300)).await;
    assert!(start.elapsed() < Duration::from_millis(1_500));
    assert_eq!(usage.replicas, ["replica-41", "replica-44"].map(used));
    assert_eq!(
        usage.missing.unwrap(),
        "containerd does not report the usage of container 'replica-42': no answer in time"
    );

    answers
        .lock()
        .unwrap()
        .insert("replica-42", Answer::Unknown);
    let usage = read(&objects, enough).await;
    assert_eq!(usage.replicas, ["replica-41", "replica-44"].map(used));
    let missing = usage.missing.unwrap();
    assert!(missing.contains("no usage for the task"), "{missing}");

    let nothing = read(&recorded(BTreeMap::new()), enough).await;
    assert_eq!(nothing, FunctionUsage::default());
    let unknown = read(&BTreeMap::new(), enough).await;
    assert!(unknown.replicas.is_empty() && unknown.missing.is_some());

    server.abort();
    let _ = server.await;
    let missing = read(&objects, enough).await.missing.unwrap();
    assert!(
        missing.contains("cannot connect to containerd"),
        "{missing}"
    );
    std::fs::remove_dir_all(directory).unwrap();
}
