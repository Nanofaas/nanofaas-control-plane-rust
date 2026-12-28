//! What the kubelets measure, read for every function with one question to each node.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use nanofaas_execution_runtime::usage::{FunctionUsage, ReplicaUsage};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::kubernetes_bootstrap::BootstrapSources;
use crate::kubernetes_client::SharedTokenClient;
use crate::kubernetes_http_fixture::{Fixture, Reply};
use crate::kubernetes_management_retries_tests::{
    TLS_TEST_CERT_PEM, start_tls_server_with_headers,
};
use crate::kubernetes_usage::{KubeletUsageReader, MAX_ANSWER_BYTES, metrics_url};

const PODS: &str = "/api/v1/namespaces/functions/pods";
const METRICS: &str = "/metrics/resource";
const AT_MILLIS: u64 = 1_798_448_412_298;

/// A certificate authority that signed nothing here.
const OTHER_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBkjCCATegAwIBAgIUcCuaEB0L00RMaF9j232UM/qwqCEwCgYIKoZIzj0EAwIw
HjEcMBoGA1UEAwwTbmFub2ZhYXMtb3RoZXItdGVzdDAeFw0yNjEyMjgwOTIyMTRa
Fw0zNjEyMjUwOTIyMTRaMB4xHDAaBgNVBAMME25hbm9mYWFzLW90aGVyLXRlc3Qw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAARfRybnIICpZPJbpsbPoa1RejpFnSLt
fujtBZiJJ7dEotGQhx+m6pPDmihraX+aAIXwHNCISy/VtL/iLByQKWUKo1MwUTAd
BgNVHQ4EFgQUmHebYkM26VbXEUdQXDPEtLfHYWEwHwYDVR0jBBgwFoAUmHebYkM2
6VbXEUdQXDPEtLfHYWEwDwYDVR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNJADBG
AiEArGl1vNDyWcnYJkzM+0MxC+r4zx4Or9IXmn3atnF4VysCIQDS/WtKhs/2BxiS
eGUTUfMgo5bg04zYB+fdXyJMvEm+kA==
-----END CERTIFICATE-----";

/// An API server, two kubelets and the credentials of the control plane.
struct Cluster {
    directory: PathBuf,
    api: Fixture,
    nodes: [Fixture; 2],
    pods: Vec<Value>,
}

impl Cluster {
    async fn start() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("nanofaas-kubelets-{}-{id}", std::process::id());
        let directory = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&directory).unwrap();
        let cluster = Self {
            directory,
            api: Fixture::start().await,
            nodes: [Fixture::start().await, Fixture::start().await],
            pods: Vec::new(),
        };
        cluster.log_in("secret", TLS_TEST_CERT_PEM);
        cluster
    }

    /// Writes the credentials; a client that runs reads them again when they are refused.
    fn log_in(&self, token: &str, ca: &str) {
        let certificate = self.directory.join("ca.crt");
        std::fs::write(&certificate, ca).unwrap();
        let config = json!({
            "apiVersion": "v1", "kind": "Config", "current-context": "ctx",
            "clusters": [{"name": "c", "cluster": {
                "server": format!("http://{}", self.api.addr), "certificate-authority": certificate,
                "tls-server-name": "api.of.the.cluster"}}],
            "users": [{"name": "u", "user": {"token": token}}],
            "contexts": [{"name": "ctx", "context": {"cluster": "c", "user": "u"}}],
        });
        std::fs::write(self.directory.join("config"), config.to_string()).unwrap();
    }

    fn run(&mut self, name: &str, function: &str, node: &str) {
        self.pods.push(json!({
            "metadata": {"name": name, "labels": {"app": "nanofaas", "function": function}},
            "status": {"phase": "Running", "hostIP": node, "containerStatuses": [
                {"name": "proxy", "state": {"running": {}}},
                {"name": "function", "state": {"running": {"startedAt": "2026-12-28T09:00:00Z"}}}]},
        }));
        self.list();
    }

    fn list(&self) {
        let list = json!({"apiVersion": "v1", "kind": "PodList", "metadata": {"resourceVersion": "7"},
                          "items": self.pods});
        self.api.set_contains("GET", PODS, Reply::Json(200, list));
    }

    fn measure(&self, node: usize, metrics: String) {
        self.nodes[node].set_reply(METRICS, Reply::Text(200, metrics));
    }

    /// Node `10.0.0.1` is the first kubelet and `10.0.0.2` the second.
    async fn reader(&self) -> KubeletUsageReader {
        let urls = HashMap::from([
            (
                "10.0.0.1",
                format!("http://{}{METRICS}", self.nodes[0].addr),
            ),
            (
                "10.0.0.2",
                format!("http://{}{METRICS}", self.nodes[1].addr),
            ),
        ]);
        self.reader_at(move |node| urls[node].clone()).await
    }

    async fn reader_at(
        &self,
        url: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> KubeletUsageReader {
        let client = SharedTokenClient::from_bootstrap(BootstrapSources {
            kubeconfig_paths: vec![self.directory.join("config")],
            service_account_token_path: self.directory.join("none"),
            service_account_ca_path: self.directory.join("none"),
            service_account_namespace_path: None,
            context: None,
            host: None,
            port: None,
        });
        KubeletUsageReader::with_url(&client.await.unwrap(), "functions", url)
    }

    /// How many times the API server and the kubelets were asked.
    fn asked(&self) -> [usize; 3] {
        [&self.api, &self.nodes[0], &self.nodes[1]].map(|it| it.requests().len())
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

async fn read(reader: &KubeletUsageReader, function: &str) -> FunctionUsage {
    let deadline = Instant::now() + Duration::from_secs(5);
    reader.usage(function, deadline).await
}

fn metrics(pod: &str, cpu: f64, memory: u64) -> String {
    let labels = format!(r#"{{container="function",namespace="functions",pod="{pod}"}}"#);
    format!(
        "container_cpu_usage_seconds_total{labels} {cpu} {AT_MILLIS}\n\
         container_memory_working_set_bytes{labels} {memory:e} {AT_MILLIS}\n"
    )
}

fn used(pod: &str, cpu_seconds: f64, memory_bytes: u64) -> ReplicaUsage {
    ReplicaUsage {
        replica_id: pod.to_owned(),
        at: SystemTime::UNIX_EPOCH + Duration::from_millis(AT_MILLIS),
        cpu_seconds,
        memory_bytes,
    }
}

fn available(replicas: impl Into<Vec<ReplicaUsage>>) -> FunctionUsage {
    FunctionUsage {
        replicas: replicas.into(),
        missing: None,
    }
}

#[tokio::test]
async fn one_question_to_each_node_answers_for_every_function() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    cluster.run("a-2", "a", "10.0.0.2");
    cluster.run("b-1", "b", "10.0.0.1");
    cluster.run("c-1", "c", "10.0.0.2");
    cluster.measure(
        0,
        metrics("a-1", 1.5, 57_000_000) + &metrics("b-1", 7.0, 1000),
    );
    cluster.measure(1, metrics("a-2", 0.25, 2000) + &metrics("c-1", 3.0, 3000));
    let mut reader = cluster.reader().await;

    let (a, b, c) = tokio::join!(read(&reader, "a"), read(&reader, "b"), read(&reader, "c"));
    let two = [used("a-1", 1.5, 57_000_000), used("a-2", 0.25, 2000)];
    assert_eq!(a, available(two));
    assert_eq!(b, available([used("b-1", 7.0, 1000)]));
    assert_eq!(c, available([used("c-1", 3.0, 3000)]));
    assert_eq!(cluster.asked(), [1, 1, 1]);
    let listed = cluster.api.requests()[0].target.clone();
    assert!(
        listed.contains("labelSelector=app%3Dnanofaas") && listed.contains("resourceVersion=0")
    );
    for server in [&cluster.api, &cluster.nodes[0], &cluster.nodes[1]] {
        assert_eq!(server.requests()[0].authorization_values, ["Bearer secret"]);
    }

    reader.shared_for = Duration::ZERO;
    read(&reader, "a").await;
    assert_eq!(cluster.asked(), [2, 2, 2]);
}

#[tokio::test]
async fn only_the_container_of_the_function_counts() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    let ours = metrics("a-1", 1.5, 5000);
    cluster.measure(0, format!(r#"# HELP container_cpu_usage_seconds_total [STABLE] Cumulative cpu time
# TYPE container_cpu_usage_seconds_total counter
{ours}container_cpu_usage_seconds_total{{container="proxy",namespace="functions",pod="a-1"}} 100 {AT_MILLIS}
container_cpu_usage_seconds_total{{container="function",namespace="other",pod="a-1"}} 200 {AT_MILLIS}
container_memory_working_set_bytes{{container="proxy",namespace="functions",pod="a-1"}} 100 {AT_MILLIS}
container_memory_working_set_bytes{{container="function",namespace="other",pod="a-1"}} 200 {AT_MILLIS}
container_start_time_seconds{{container="function",namespace="functions",pod="a-1"}} 300 {AT_MILLIS}
pod_cpu_usage_seconds_total{{namespace="functions",pod="a-1"}} 300 {AT_MILLIS}
"#));
    let usage = read(&cluster.reader().await, "a").await;
    assert_eq!(usage, available([used("a-1", 1.5, 5000)]));
}

#[tokio::test]
async fn pods_that_do_not_run_or_are_going_away_do_not_count() {
    let mut cluster = Cluster::start().await;
    for name in ["a-1", "a-2", "a-3", "a-4"] {
        cluster.run(name, "a", "10.0.0.1");
    }
    cluster.pods[0]["status"] = json!({"phase": "Pending"});
    cluster.pods[1]["metadata"]["deletionTimestamp"] = json!("2026-12-28T09:00:00Z");
    cluster.pods[2]["status"]["phase"] = json!("Succeeded");
    // Its phase stays "Running" between a crash and the next.
    cluster.pods[3]["status"]["containerStatuses"][1]["state"] =
        json!({"waiting": {"reason": "CrashLoopBackOff"}});
    cluster.list();
    let reader = cluster.reader().await;
    assert_eq!(read(&reader, "a").await, FunctionUsage::default());
    assert_eq!(read(&reader, "never seen").await, FunctionUsage::default());
    assert_eq!(cluster.asked(), [1, 0, 0]);
}

#[tokio::test]
async fn a_pod_not_measured_yet_is_missing_and_not_zero() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    cluster.run("a-2", "a", "10.0.0.1");
    cluster.measure(0, metrics("a-1", 1.5, 5000));
    let usage = read(&cluster.reader().await, "a").await;
    assert_eq!(usage.replicas, [used("a-1", 1.5, 5000)]);
    let missing = "the kubelet of node 10.0.0.1 has not measured pod a-2 yet";
    assert_eq!(usage.missing.as_deref(), Some(missing));
}

/// The API server went away in the middle of its answer, and nobody closed the connection.
#[tokio::test]
async fn a_list_of_pods_that_never_ends_is_asked_again() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    cluster.measure(0, metrics("a-1", 1.5, 5000));
    let mut reader = cluster.reader().await;
    reader.shared_for = Duration::ZERO;
    reader.answer_within = Duration::from_millis(200);
    let endless = Reply::DelayedJson {
        code: 200,
        value: json!({}),
        delay: Duration::from_secs(60),
    };
    cluster.api.set_contains("GET", PODS, endless);
    let missing = read(&reader, "a").await.missing.unwrap();
    assert_eq!(
        missing,
        "Kubernetes did not list the pods: no answer in time"
    );
    cluster.list();
    let usage = read(&reader, "a").await;
    assert_eq!(usage, available([used("a-1", 1.5, 5000)]));
}

#[tokio::test]
async fn an_answer_too_long_for_a_kubelet_is_not_read_to_the_end() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    cluster.measure(0, metrics("a-1", 1.5, 5000) + &"#".repeat(MAX_ANSWER_BYTES));
    let usage = read(&cluster.reader().await, "a").await;
    let missing = usage.missing.unwrap();
    assert!(
        missing.contains("did not finish its answer: length limit exceeded"),
        "{missing}"
    );
}

#[tokio::test]
async fn a_node_that_does_not_answer_only_loses_its_own_pods_and_long_before_the_deadline() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    cluster.run("a-2", "a", "10.0.0.2");
    cluster.run("b-1", "b", "10.0.0.1");
    cluster.measure(0, metrics("a-1", 1.5, 5000) + &metrics("b-1", 7.0, 1000));
    cluster.nodes[1].set_reply(METRICS, Reply::Hold);
    let mut reader = cluster.reader().await;
    reader.answer_within = Duration::from_millis(300);

    let start = Instant::now();
    let (a, b) = tokio::join!(read(&reader, "a"), read(&reader, "b"));
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(b, available([used("b-1", 7.0, 1000)]));
    assert_eq!(a.replicas, [used("a-1", 1.5, 5000)]);
    let missing = "the kubelet of node 10.0.0.2 did not answer in time";
    assert_eq!(a.missing.as_deref(), Some(missing));
}

#[tokio::test]
async fn a_refusal_names_the_permission_to_give() {
    for status in [401, 403] {
        let mut cluster = Cluster::start().await;
        cluster.run("a-1", "a", "10.0.0.1");
        cluster.nodes[0].set_reply(METRICS, Reply::Text(status, "Forbidden".into()));
        let usage = read(&cluster.reader().await, "a").await;
        assert!(usage.replicas.is_empty());
        let missing = usage.missing.unwrap();
        for word in ["10.0.0.1", "'get' on 'nodes/metrics'", "rbac.nodeMetrics"] {
            assert!(missing.contains(word), "{missing}");
        }
    }
}

#[tokio::test]
async fn another_failure_says_what_the_kubelet_answered_and_is_not_asked_twice() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    cluster.nodes[0].set_reply(METRICS, Reply::Text(503, "busy".into()));
    let usage = read(&cluster.reader().await, "a").await;
    let missing = "the kubelet of node 10.0.0.1 answered with status 503";
    assert_eq!(usage.missing.as_deref(), Some(missing));
    assert_eq!(cluster.asked(), [1, 1, 0]);
}

#[tokio::test]
async fn a_token_that_changes_between_two_readings_is_read_again() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    let accepted = Arc::new(Mutex::new("Bearer secret".to_owned()));
    let guarded = Reply::Authorization {
        accepted: Arc::clone(&accepted),
        authorized: Box::new(Reply::Text(200, metrics("a-1", 1.5, 5000))),
        unauthorized: Box::new(Reply::Status(401)),
    };
    cluster.nodes[0].set_reply(METRICS, guarded);
    let mut reader = cluster.reader().await;
    reader.shared_for = Duration::ZERO;
    let expected = available([used("a-1", 1.5, 5000)]);
    assert_eq!(read(&reader, "a").await, expected);

    *accepted.lock().unwrap() = "Bearer renewed".to_owned();
    cluster.log_in("renewed", TLS_TEST_CERT_PEM);
    assert_eq!(read(&reader, "a").await, expected);
}

/// The kubelet has the certificate of the cluster in the first case only.
#[tokio::test]
async fn a_kubelet_the_cluster_did_not_certify_never_sees_the_token() {
    for (ca, trusted) in [(TLS_TEST_CERT_PEM, true), (OTHER_CERT_PEM, false)] {
        let mut cluster = Cluster::start().await;
        cluster.run("a-1", "a", "10.0.0.1");
        cluster.log_in("secret", ca);
        let connections = Arc::new(AtomicUsize::new(0));
        let headers = Arc::new(Mutex::new(Vec::new()));
        let (address, server) =
            start_tls_server_with_headers(Arc::clone(&connections), Some(Arc::clone(&headers)))
                .await;
        let url = move |_: &str| format!("https://{address}{METRICS}");
        let missing = read(&cluster.reader_at(url).await, "a").await.missing;
        let headers = headers.lock().unwrap().concat();
        let sent = String::from_utf8(headers)
            .unwrap()
            .contains("Bearer secret");
        assert_eq!((connections.load(Ordering::SeqCst), sent), (1, trusted));
        let missing = missing.unwrap();
        let expected = if trusted {
            "has not measured pod a-1 yet"
        } else {
            "has a certificate this cluster did not sign"
        };
        assert!(missing.contains(expected), "{missing}");
        server.abort();
    }
}

#[tokio::test]
async fn what_cannot_be_reached_or_listed_says_why() {
    let mut cluster = Cluster::start().await;
    cluster.run("a-1", "a", "10.0.0.1");
    let nobody = |_: &str| format!("http://127.0.0.1:1{METRICS}");
    let usage = read(&cluster.reader_at(nobody).await, "a").await;
    let missing = usage.missing.unwrap();
    assert!(missing.contains("cannot be reached: "), "{missing}");

    let refusal = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 403,
                         "message": "pods is forbidden", "reason": "Forbidden"});
    let refused = Reply::Json(403, refusal);
    cluster.api.set_contains("GET", PODS, refused);
    let usage = read(&cluster.reader().await, "a").await;
    let missing = "Kubernetes did not list the pods: pods is forbidden";
    assert_eq!(usage.missing.as_deref(), Some(missing));

    cluster.api.set_contains("GET", PODS, Reply::Hold);
    let deadline = Instant::now() + Duration::from_millis(200);
    let usage = cluster.reader().await.usage("a", deadline).await;
    let missing = "Kubernetes did not list the pods in time";
    assert_eq!(usage.missing.as_deref(), Some(missing));
}

#[test]
fn an_address_of_version_six_goes_in_brackets() {
    let url = metrics_url("10.0.0.1");
    assert_eq!(url, "https://10.0.0.1:10250/metrics/resource");
    assert_eq!(
        metrics_url("fd00::1"),
        "https://[fd00::1]:10250/metrics/resource"
    );
}
