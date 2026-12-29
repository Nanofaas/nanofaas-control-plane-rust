//! The CPU and memory of running containers, over a socket, from both ways of
//! driving Docker.

use super::*;
use crate::cli_container_tests::{FakeCli, FakeResponse};
use crate::container_module::cgroup_usage;
use crate::container_module::cli_container::CliContainerRuntime;
use crate::container_module::docker_runtime::DockerRuntime;
use crate::prometheus::expose;
use axum::{body::Body, http::Request};
use nanofaas_core_api::metrics::Level;
use nanofaas_execution_runtime::usage::{FunctionUsage, ReplicaUsage};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};
use tokio::time::Instant;
use tower::ServiceExt;

fn used(replica_id: &str, cpu_seconds: f64, memory_bytes: u64) -> ReplicaUsage {
    ReplicaUsage {
        replica_id: replica_id.to_owned(),
        at: SystemTime::UNIX_EPOCH,
        cpu_seconds,
        memory_bytes,
    }
}

fn answer(cpu_seconds: u64) -> ResponseSpec {
    let body = json!({"cpu_stats": {"cpu_usage": {"total_usage": cpu_seconds * 1_000_000_000}},
                      "memory_stats": {"usage": 1000, "stats": {"inactive_file": 300}}});
    ResponseSpec::json(200, body.to_string())
}

async fn read(statistics: ResponseSpec) -> Result<ReplicaUsage, String> {
    let fake = FakeDocker::start(vec![version_response(), statistics]).await;
    let engine = DockerEngineClient::connect(fake.socket()).await.unwrap();
    let started = SystemTime::now();
    let mut usage = DockerRuntime::from(engine).usage("id-1").await;
    if let Ok(usage) = &mut usage {
        // Docker measures when it is asked.
        assert!((started..=SystemTime::now()).contains(&usage.at));
        usage.at = SystemTime::UNIX_EPOCH;
    }
    let path = "/v1.44/containers/id-1/stats?stream=false&one-shot=true";
    assert_eq!(fake.requests()[1].path, path);
    usage
}

#[tokio::test]
async fn a_real_answer_gives_cpu_and_memory_without_the_file_cache() {
    let real = ResponseSpec::json(200, include_str!("docker-stats.json"));
    let expected = used("id-1", 0.039058, 34_598_912 - 503_808);
    assert_eq!(read(real).await, Ok(expected));
}

#[tokio::test]
async fn the_second_version_of_cgroups_is_not_the_only_one() {
    let first = json!({"cpu_stats": {"cpu_usage": {"total_usage": 5_000_000_000i64}},
        "memory_stats": {"usage": 1000,
                         "stats": {"cache": 700, "total_inactive_file": 300, "inactive_file": 0}}});
    let first = ResponseSpec::json(200, first.to_string());
    assert_eq!(read(first).await, Ok(used("id-1", 5.0, 700)));
}

#[tokio::test]
async fn what_docker_does_not_say_is_an_error_and_never_zero() {
    for (status, incomplete) in [
        (404, r#"{"message": "No such container: id-1"}"#),
        // A container that stopped while it was read.
        (
            200,
            r#"{"cpu_stats":{"cpu_usage":{"total_usage":0}},"memory_stats":{}}"#,
        ),
        (
            200,
            r#"{"cpu_stats":{"cpu_usage":{"total_usage":7}},"memory_stats":{"usage":5}}"#,
        ),
        (
            200,
            r#"{"memory_stats":{"usage":5,"stats":{"inactive_file":1}}}"#,
        ),
        (200, "not json"),
    ] {
        let read = read(ResponseSpec::json(status, incomplete)).await;
        assert!(read.is_err(), "{incomplete}: {read:?}");
    }
}

/// A function with two replicas, `id-1` and `id-2`, read once.
async fn two_replicas(statistics: [ResponseSpec; 2], wait: Duration) -> FunctionUsage {
    let mut answers = vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        create_response("id-2"),
        ResponseSpec::empty(204),
    ];
    answers.extend(statistics);
    let fake = FakeDocker::start(answers).await;
    let runtime = Fixture::start().await;
    for _ in 0..2 {
        runtime.push("GET", "/health", Reply::Status(200));
    }
    let manager = manager(&fake, &runtime).await;
    manager.provision(&spec("echo", false), 2).await.unwrap();
    let mut usage = manager.usage("echo", Instant::now() + wait).await;
    usage
        .replicas
        .sort_by(|left, right| left.replica_id.cmp(&right.replica_id));
    for replica in &mut usage.replicas {
        replica.at = SystemTime::UNIX_EPOCH;
    }
    runtime.shutdown().await;
    usage
}

#[tokio::test]
async fn every_replica_is_read() {
    let usage = two_replicas([answer(4), answer(4)], Duration::from_secs(5)).await;
    let replicas = vec![used("id-1", 4.0, 700), used("id-2", 4.0, 700)];
    let missing = None;
    assert_eq!(usage, FunctionUsage { replicas, missing });
}

#[tokio::test]
async fn a_replica_that_cannot_be_read_is_reported_by_name() {
    let gone = ResponseSpec::json(404, r#"{"message": "gone"}"#);
    let usage = two_replicas([gone, answer(4)], Duration::from_secs(5)).await;
    assert_eq!(usage.replicas.len(), 1);
    let missing = usage.missing.unwrap();
    assert!(
        missing.contains(&container_prefix("echo", None)),
        "{missing}"
    );
    assert!(!missing.contains("Docker"), "Podman says it too: {missing}");
}

#[tokio::test]
async fn a_replica_that_does_not_answer_leaves_the_others_known() {
    let hanging = ResponseSpec::stalled(200, "{}", Duration::from_secs(30));
    let start = Instant::now();
    let usage = two_replicas([answer(4), hanging], Duration::from_millis(500)).await;
    assert!(start.elapsed() < Duration::from_secs(5));
    assert_eq!(usage.replicas.len(), 1);
    let missing = usage.missing.unwrap();
    assert!(missing.contains("no answer in time"), "{missing}");
}

#[tokio::test]
async fn a_function_without_containers_uses_nothing_and_an_unknown_one_is_unavailable() {
    let fake = FakeDocker::start(vec![version_response(), pull_response()]).await;
    let runtime = Fixture::start().await;
    let manager = manager(&fake, &runtime).await;
    manager.provision(&spec("echo", false), 0).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let usage = manager.usage("echo", deadline).await;
    assert_eq!(usage, FunctionUsage::default());
    let unknown = manager.usage("other", deadline).await;
    assert!(unknown.missing.unwrap().contains("other"));
    runtime.shutdown().await;
}

/// The control plane with one function, `echo`, whose replica has used 4 seconds.
async fn control_plane(
    profile: Level,
    keep: &[&str],
    prometheus_enabled: bool,
    fake: &FakeDocker,
    runtime: &Fixture,
) -> crate::AppState {
    runtime.push("GET", "/health", Reply::Status(200));
    let config = crate::Config {
        experimental_in_memory: true,
        metrics_profile: profile,
        metrics_keep: keep.iter().map(|it| (*it).to_owned()).collect(),
        metrics_export: crate::config::MetricsExport {
            prometheus_enabled,
            ..Default::default()
        },
        ..Default::default()
    };
    let provider = Arc::new(manager_with(fake, runtime, false).await);
    let state = crate::AppState::new_with_container_provider(config, provider);
    let state = state.await.unwrap();
    let function = json!({"name": "echo", "image": "img:latest", "executionMode": "DEPLOYMENT",
                          "timeoutMs": 1000, "resources": {"limits": {"cpu": 0.5}}});
    let request = Request::post("/v1/functions").header("content-type", "application/json");
    let request = request.body(Body::from(function.to_string())).unwrap();
    let answer = crate::api::router(state.clone())
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(answer.status(), 201);
    state
}

fn one_replica() -> Vec<ResponseSpec> {
    vec![
        version_response(),
        pull_response(),
        create_response("id-1"),
        ResponseSpec::empty(204),
        answer(4),
    ]
}

#[tokio::test]
async fn prometheus_gets_the_usage_of_a_deployed_function() {
    let fake = FakeDocker::start(one_replica()).await;
    let runtime = Fixture::start().await;
    let state = control_plane(Level::Advanced, &[], true, &fake, &runtime).await;
    let usage = state
        .function_usage()
        .expect("the advanced profile shows it");
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let tick = now.unwrap().as_secs() / 5;
    let reading = usage.read(tick, &state.metric_configurations()).await;
    assert!(reading.log.is_empty(), "{:?}", reading.log);
    let text = expose(state.metric_sources(), state.config().metric_selection()).await;
    for line in [
        "function_cpu_seconds_total{function=\"echo\"} 0",
        "function_memory_working_set_bytes{function=\"echo\"} 700",
        "function_memory_working_set_max_bytes{function=\"echo\"} 700",
        "function_replicas_measured{function=\"echo\"} 1",
        "function_cpu_limit_cores{function=\"echo\"} 0.5",
    ] {
        assert!(text.lines().any(|it| it == line), "{line}\n{text}");
    }
    assert!(!text.contains("function_memory_limit_bytes{"));
    state.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

/// Each reading costs a call to Docker for every function.
#[tokio::test]
async fn the_usage_is_read_only_for_someone_who_sees_it() {
    let measured = &["function_replicas_measured"][..];
    for (profile, keep, prometheus, read) in [
        (Level::Basic, &[][..], true, false),
        (Level::Basic, &["function_success_total"], true, false),
        (Level::Basic, measured, true, true),
        (Level::Advanced, &[], true, true),
        (Level::Advanced, &[], false, false),
        (Level::Advanced, measured, false, true),
    ] {
        let fake = FakeDocker::start(one_replica()).await;
        let runtime = Fixture::start().await;
        let state = control_plane(profile, keep, prometheus, &fake, &runtime).await;
        let case = format!("{profile:?} {keep:?} {prometheus}");
        assert_eq!(state.function_usage().is_some(), read, "{case}");
        if profile == Level::Basic {
            let text = expose(state.metric_sources(), state.config().metric_selection()).await;
            assert!(!text.contains("function_replicas_measured"), "{case}");
        }
        state.join_shutdown().await.unwrap();
        runtime.shutdown().await;
    }
}

fn address(docker: &FakeDocker) -> String {
    format!("unix://{}", docker.socket().display())
}

#[tokio::test]
async fn the_command_line_says_which_docker_to_ask() {
    let docker = FakeDocker::start(vec![version_response(), answer(5), answer(5)]).await;
    let warning = "Warning: DOCKER_HOST environment variable overrides the active context.";
    let fake = FakeCli::new(vec![FakeResponse::ok(format!(
        "{warning}\n{}\n",
        address(&docker)
    ))]);
    let runtime = fake.runtime();
    for _ in 0..2 {
        let usage = runtime.usage("abc").await.unwrap();
        assert_eq!((usage.cpu_seconds, usage.memory_bytes), (5.0, 700));
    }
    let format = "{{.Endpoints.docker.Host}}";
    assert_eq!(fake.argv(), [["context", "inspect", "--format", format]]);
}

/// With Docker down every replica fails, and one question for each would take most of the
/// reading.
#[tokio::test]
async fn the_replicas_of_one_reading_share_the_question() {
    for address in ["unix:///nowhere", "ssh://me@far"] {
        let fake = FakeCli::new(vec![FakeResponse::ok(address)]);
        let runtime = fake.runtime();
        let first = runtime.usage("abc").await.unwrap_err();
        assert_eq!(runtime.usage("def").await.unwrap_err(), first);
        assert_eq!(fake.argv().len(), 1, "{address}");
    }
}

/// The same command would now act on another Docker.
#[tokio::test]
async fn after_a_failure_the_address_is_asked_again() {
    let gone = ResponseSpec::json(404, r#"{"message":"No such container: abc"}"#);
    let before = FakeDocker::start(vec![version_response(), gone]).await;
    let after = FakeDocker::start(vec![version_response(), answer(5)]).await;
    let fake = FakeCli::new(vec![
        FakeResponse::ok(address(&before)),
        FakeResponse::ok("unix:///nowhere"),
        FakeResponse::ok(address(&after)),
    ]);
    let mut runtime = fake.runtime();
    runtime.ask_again_after = Duration::ZERO;
    assert!(runtime.usage("abc").await.is_err());
    assert!(runtime.usage("abc").await.is_err());
    assert_eq!(runtime.usage("abc").await.unwrap().cpu_seconds, 5.0);
}

/// Its socket still accepts, so only the time says it.
#[tokio::test]
async fn after_no_answer_the_address_is_asked_again() {
    let hanging = ResponseSpec::stalled(200, "{}", Duration::from_secs(60));
    let before = FakeDocker::start(vec![version_response(), hanging]).await;
    let after = FakeDocker::start(vec![version_response(), answer(5)]).await;
    let fake = FakeCli::new(vec![
        FakeResponse::ok(address(&before)),
        FakeResponse::ok(address(&after)),
    ]);
    let mut runtime = fake.runtime();
    runtime.timeout = Duration::from_secs(1);
    runtime.ask_again_after = Duration::ZERO;
    let hung = tokio::time::timeout(Duration::from_secs(4), runtime.usage("abc")).await;
    assert_eq!(hung, Ok(Err("no answer in 1000 ms".to_owned())));
    assert_eq!(runtime.usage("abc").await.unwrap().cpu_seconds, 5.0);
}

#[tokio::test]
async fn an_address_it_cannot_read_is_reported() {
    for address in ["tcp://127.0.0.1:2375", "ssh://me@far", "unix://"] {
        let fake = FakeCli::new(vec![FakeResponse::ok(address)]);
        let reason = fake.runtime().usage("abc").await.unwrap_err();
        assert!(reason.contains("Unix socket"), "{reason}");
        assert!(
            reason.ends_with(&format!("answered: {address}")),
            "{reason}"
        );
    }
}

#[tokio::test]
async fn a_command_that_answers_nothing_useful_is_reported() {
    let fake = FakeCli::new(vec![
        FakeResponse::status(125, "", "unknown command"),
        FakeResponse::status(125, "", "no such object"),
    ]);
    let reason = fake.runtime().usage("abc").await.unwrap_err();
    for part in ["fake-docker context inspect", "container inspect"] {
        assert!(reason.contains(part), "{reason}");
    }
}

/// Podman 4.9 on version 2 of cgroups: `context inspect` prints nothing, and exits with 0.
struct Podman {
    cgroups: PathBuf,
}

impl Podman {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let number = COUNTER.fetch_add(1, Ordering::Relaxed);
        let name = format!("nanofaas-podman-{}-{number}", std::process::id());
        Self {
            cgroups: std::env::temp_dir().join(name),
        }
    }

    fn runtime(&self, fake: &FakeCli) -> CliContainerRuntime {
        let mut runtime = fake.runtime();
        runtime.cgroups = self.cgroups.clone();
        runtime
    }

    /// What `container inspect` answers for it.
    fn running(&self, id: &str, micros: u64, memory: u64, inactive_file: u64) -> FakeResponse {
        let cgroup = self.cgroup(id);
        std::fs::create_dir_all(&cgroup).unwrap();
        let cpu = format!("usage_usec {micros}\nuser_usec 201483\nnr_periods 0\n");
        let stat = format!(
            "anon 53436416\nworkingset_refault_file 0\ninactive_anon 53415936\n\
             inactive_file {inactive_file}\nactive_file 192512\n"
        );
        let files = [
            ("cpu.stat", cpu),
            ("memory.stat", stat),
            ("memory.current", format!("{memory}\n")),
        ];
        for (name, content) in files {
            std::fs::write(cgroup.join(name), content).unwrap();
        }
        let path = cgroup.strip_prefix(&self.cgroups).unwrap();
        FakeResponse::ok(format!("/{}\n", path.display()))
    }

    fn cgroup(&self, id: &str) -> PathBuf {
        let parent = self.cgroups.join("user.slice/user@1000.service");
        parent.join(format!("libpod-{id}.scope"))
    }
}

impl Drop for Podman {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.cgroups);
    }
}

#[test]
fn the_kernel_says_cpu_and_memory_without_the_file_cache() {
    let podman = Podman::new();
    podman.running("8c1f", 270_801, 120_909_824, 64_839_680);
    let before = SystemTime::now();
    let mut usage = cgroup_usage::read(&podman.cgroup("8c1f"), "8c1f").unwrap();
    assert!((before..=SystemTime::now()).contains(&usage.at));
    usage.at = SystemTime::UNIX_EPOCH;
    assert_eq!(usage, used("8c1f", 0.270801, 120_909_824 - 64_839_680));
}

#[test]
fn what_the_kernel_does_not_say_is_an_error_and_never_zero() {
    let podman = Podman::new();
    for (file, content) in [
        ("cpu.stat", Some("user_usec 5\n")),
        ("memory.stat", Some("anon 5\n")),
        ("memory.current", Some("max\n")),
        ("cpu.stat", None),
        ("memory.stat", None),
        ("memory.current", None),
    ] {
        podman.running("1", 1, 1, 1);
        let path = podman.cgroup("1").join(file);
        match content {
            Some(content) => std::fs::write(path, content).unwrap(),
            None => std::fs::remove_file(path).unwrap(),
        }
        let reason = cgroup_usage::read(&podman.cgroup("1"), "1").unwrap_err();
        assert!(reason.contains(file), "{reason}");
    }
}

#[tokio::test]
async fn podman_is_asked_once_for_each_container() {
    let podman = Podman::new();
    let fake = FakeCli::new(vec![
        FakeResponse::ok(""),
        podman.running("a", 1_000_000, 100, 0),
        podman.running("b", 2_000_000, 100, 0),
    ]);
    let runtime = podman.runtime(&fake);
    for _ in 0..3 {
        assert_eq!(runtime.usage("a").await.unwrap().cpu_seconds, 1.0);
        assert_eq!(runtime.usage("b").await.unwrap().cpu_seconds, 2.0);
    }
    let inspect = |id| {
        let format = "{{.State.CgroupPath}}";
        ["container", "inspect", "--format", format, id].map(str::to_owned)
    };
    let argv = fake.argv();
    assert_eq!(argv.len(), 3, "{argv:?}");
    assert_eq!(argv[1..], [inspect("a"), inspect("b")]);
}

#[tokio::test]
async fn a_removed_container_is_forgotten() {
    let podman = Podman::new();
    let fake = FakeCli::new(vec![
        FakeResponse::ok(""),
        podman.running("a", 1_000_000, 100, 0),
        FakeResponse::ok(""),
        FakeResponse::status(125, "", "no such container"),
    ]);
    let runtime = podman.runtime(&fake);
    runtime.usage("a").await.unwrap();
    runtime.remove_container("a").await.unwrap();
    assert!(runtime.usage("a").await.is_err());
}

#[tokio::test]
async fn a_container_without_a_cgroup_of_its_own_is_an_error() {
    let podman = Podman::new();
    // Rootless Podman without systemd names the cgroup of the session, which holds everything.
    podman.running("session", 1, 1, 1);
    let shared = "/user.slice/user@1000.service/libpod-session.scope";
    for path in ["", shared] {
        let fake = FakeCli::new(vec![FakeResponse::ok(""), FakeResponse::ok(path)]);
        let reason = podman.runtime(&fake).usage("a1b2").await.unwrap_err();
        assert!(reason.contains("no cgroup of its own"), "{reason}");
    }
}

#[tokio::test]
async fn podman_on_another_machine_says_so() {
    let podman = Podman::new();
    let answers = vec![
        FakeResponse::ok(""),
        FakeResponse::ok("/user.slice/libpod-1.scope"),
    ];
    let fake = FakeCli::new(answers);
    let reason = podman.runtime(&fake).usage("1").await.unwrap_err();
    let cause = "another machine or uses version 1 of cgroups";
    assert!(reason.contains(cause), "{reason}");
}
