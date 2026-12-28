//! What the kubelets measure of the pods of functions. One question to each node answers for
//! every function: they share it when they are read at the same time.

use crate::kubernetes_client::SharedTokenClient;
use crate::kubernetes_resources::FUNCTION_CONTAINER_NAME;
use futures_util::future::{BoxFuture, FutureExt, Shared};
use http_body_util::{BodyExt, Limited};
use k8s_openapi::api::core::v1::Pod;
use kube::client::Body;
use kube::{Api, Client, api::ListParams};
use nanofaas_execution_runtime::usage::{FunctionUsage, ReplicaUsage};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::time::{Instant, timeout, timeout_at};

const PORT: u16 = 10250;
/// A long line for each container: a node with 250 pods stays far below it.
pub(crate) const MAX_ANSWER_BYTES: usize = 16 * 1024 * 1024;

/// What somebody else may be waiting for too. It goes on when nobody waits.
type Answer<T> = Shared<BoxFuture<'static, Result<Arc<T>, String>>>;
type UsageByPod = HashMap<String, ReplicaUsage>;
type NodeUrl = dyn Fn(&str) -> String + Send + Sync;

struct Snapshot {
    /// The name and the node of each pod.
    pods_by_function: HashMap<String, Vec<(String, String)>>,
    usage_by_node: HashMap<String, Answer<UsageByPod>>,
}

pub(crate) struct KubeletUsageReader {
    /// Shorter than the time between two readings.
    pub(crate) shared_for: Duration,
    /// Shorter than a reading lasts: the functions with a pod on a node that is silent must not
    /// keep the others waiting until it is too late.
    pub(crate) answer_within: Duration,
    pods: Api<Pod>,
    nodes: Client,
    namespace: Arc<str>,
    url: Arc<NodeUrl>,
    latest: Mutex<Option<(Instant, Answer<Snapshot>)>>,
}

pub(crate) fn metrics_url(node: &str) -> String {
    if node.contains(':') {
        format!("https://[{node}]:{PORT}/metrics/resource")
    } else {
        format!("https://{node}:{PORT}/metrics/resource")
    }
}

impl KubeletUsageReader {
    pub(crate) fn new(client: &SharedTokenClient, namespace: &str) -> Self {
        Self::with_url(client, namespace, metrics_url)
    }

    pub(crate) fn with_url(
        client: &SharedTokenClient,
        namespace: &str,
        url: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> Self {
        Self {
            shared_for: Duration::from_secs(5),
            answer_within: Duration::from_secs(3),
            pods: Api::namespaced(client.client(), namespace),
            nodes: client.nodes(),
            namespace: namespace.into(),
            url: Arc::new(url),
            latest: Mutex::new(None),
        }
    }

    /// Waits only for the nodes that run a pod of this function.
    pub(crate) async fn usage(&self, function: &str, deadline: Instant) -> FunctionUsage {
        let snapshot = match timeout_at(deadline, self.snapshot()).await {
            Ok(Ok(snapshot)) => snapshot,
            Ok(Err(reason)) => {
                let reason = format!("Kubernetes did not list the pods: {reason}");
                return FunctionUsage::unavailable(reason);
            }
            Err(_) => {
                return FunctionUsage::unavailable("Kubernetes did not list the pods in time");
            }
        };
        let mut usage = FunctionUsage::default();
        let pods = snapshot.pods_by_function.get(function);
        for (pod, node) in pods.into_iter().flatten() {
            let answer = snapshot.usage_by_node[node].clone();
            let reason = match timeout_at(deadline, answer).await {
                Ok(Ok(measured)) => match measured.get(pod) {
                    Some(replica) => {
                        usage.replicas.push(replica.clone());
                        continue;
                    }
                    None => format!("has not measured pod {pod} yet"),
                },
                Ok(Err(reason)) => reason,
                Err(_) => "did not answer in time".to_owned(),
            };
            usage.missing = Some(format!("the kubelet of node {node} {reason}"));
        }
        usage
    }

    fn snapshot(&self) -> Answer<Snapshot> {
        let mut latest = self
            .latest
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some((taken_at, snapshot)) = &*latest
            && (taken_at.elapsed() < self.shared_for || snapshot.peek().is_none())
        {
            return snapshot.clone();
        }
        let snapshot = share(take(
            self.pods.clone(),
            self.nodes.clone(),
            Arc::clone(&self.namespace),
            Arc::clone(&self.url),
            self.answer_within,
        ));
        *latest = Some((Instant::now(), snapshot.clone()));
        snapshot
    }
}

fn share<T: Send + Sync + 'static>(
    question: impl Future<Output = Result<T, String>> + Send + 'static,
) -> Answer<T> {
    tokio::spawn(question)
        .map(|answer| match answer {
            Ok(answer) => answer.map(Arc::new),
            Err(stopped) => Err(stopped.to_string()),
        })
        .boxed()
        .shared()
}

async fn take(
    pods: Api<Pod>,
    nodes: Client,
    namespace: Arc<str>,
    url: Arc<NodeUrl>,
    answer_within: Duration,
) -> Result<Snapshot, String> {
    let mut snapshot = Snapshot {
        pods_by_function: HashMap::new(),
        usage_by_node: HashMap::new(),
    };
    // Any version is what the API server has in memory: the list costs it nothing.
    let functions = ListParams::default().labels("app=nanofaas").match_any();
    let listed = timeout(answer_within, pods.list(&functions)).await;
    let listed = listed.map_err(|_| "no answer in time")?;
    for pod in listed.map_err(|it| why(&it))? {
        let status = pod.status.unwrap_or_default();
        // The phase of a pod that keeps crashing stays "Running", but no container is measured.
        let containers = status.container_statuses.iter().flatten();
        let mut functions = containers.filter(|it| it.name == FUNCTION_CONTAINER_NAME);
        let running = functions.any(|it| it.state.as_ref().is_some_and(|it| it.running.is_some()));
        if !running
            || status.phase.as_deref() != Some("Running")
            || pod.metadata.deletion_timestamp.is_some()
        {
            continue;
        }
        let function = pod.metadata.labels.and_then(|mut it| it.remove("function"));
        let (Some(name), Some(function), Some(node)) =
            (pod.metadata.name, function, status.host_ip)
        else {
            continue;
        };
        if !snapshot.usage_by_node.contains_key(&node) {
            let answer = ask(nodes.clone(), url(&node), Arc::clone(&namespace));
            let answer = share(async move {
                let answer = timeout(answer_within, answer).await;
                answer.map_err(|_| "did not answer in time")?
            });
            snapshot.usage_by_node.insert(node.clone(), answer);
        }
        let pods = snapshot.pods_by_function.entry(function).or_default();
        pods.push((name, node));
    }
    Ok(snapshot)
}

async fn ask(nodes: Client, url: String, namespace: Arc<str>) -> Result<UsageByPod, String> {
    let request = hyper::Request::get(url).body(Body::empty());
    let request = request.map_err(|error| format!("cannot be reached: {error}"))?;
    let answer = nodes.send(request).await.map_err(|error| {
        let why = why(&error);
        if why.contains("invalid peer certificate") {
            format!("has a certificate this cluster did not sign: {why}")
        } else {
            format!("cannot be reached: {why}")
        }
    })?;
    let status = answer.status();
    if matches!(status.as_u16(), 401 | 403) {
        return Err(
            "refuses to say what its pods use: the service account of the control plane \
             needs 'get' on 'nodes/metrics', which the chart gives with rbac.nodeMetrics"
                .to_owned(),
        );
    }
    if !status.is_success() {
        return Err(format!("answered with status {}", status.as_u16()));
    }
    let metrics = Limited::new(answer.into_body(), MAX_ANSWER_BYTES).collect();
    let metrics = metrics.await;
    let metrics = metrics.map_err(|error| format!("did not finish its answer: {error}"))?;
    Ok(read(
        &String::from_utf8_lossy(&metrics.to_bytes()),
        &namespace,
    ))
}

/// What went wrong first: the errors around it only say that a request failed.
fn why(error: &kube::Error) -> String {
    if let kube::Error::Api(status) = error {
        return status.message.clone();
    }
    let mut cause: &dyn std::error::Error = error;
    while let Some(source) = cause.source() {
        cause = source;
    }
    cause.to_string()
}

fn read(metrics: &str, namespace: &str) -> UsageByPod {
    let mut cpu = HashMap::new();
    let mut memory = HashMap::new();
    for (metric, found, pod, value, at) in metrics.lines().filter_map(measurement) {
        if found != namespace {
            continue;
        }
        match metric {
            "cpu_usage_seconds_total" => drop(cpu.insert(pod, (value, at))),
            "memory_working_set_bytes" => drop(memory.insert(pod, value)),
            _ => {}
        }
    }
    let replica = |(pod, (cpu_seconds, at)): (&str, (f64, u64))| {
        let replica = ReplicaUsage {
            replica_id: pod.to_owned(),
            at: SystemTime::UNIX_EPOCH + Duration::from_millis(at),
            cpu_seconds,
            memory_bytes: *memory.get(pod)? as u64,
        };
        Some((pod.to_owned(), replica))
    };
    cpu.into_iter().filter_map(replica).collect()
}

/// The metric, namespace, pod, value and moment of a line about the container of a function.
/// These are stable metrics of Kubernetes: their labels do not change, and are sorted.
fn measurement(line: &str) -> Option<(&str, &str, &str, f64, u64)> {
    let line = line.strip_prefix("container_")?;
    let (metric, line) = line.split_once("{container=\"function\",namespace=\"")?;
    let (namespace, line) = line.split_once("\",pod=\"")?;
    let (pod, line) = line.split_once("\"} ")?;
    let (value, at) = line.split_once(' ')?;
    Some((
        metric,
        namespace,
        pod,
        value.parse().ok()?,
        at.parse().ok()?,
    ))
}
