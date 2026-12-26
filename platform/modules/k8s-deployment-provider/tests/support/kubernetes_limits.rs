//! The limits are changed on the pods that run: the Deployment stays as it is
//! and pods created later are resized when their endpoint appears.

use super::*;
use crate::config::Config;
use crate::state::AppState;

const PODS: &str = "/api/v1/namespaces/probe/pods";
const LIST: &str = "/api/v1/namespaces/probe/pods?&labelSelector=function%3Decho";
const WAIT: Duration = Duration::from_secs(3);

fn cpu_spec(request: Option<&str>, limit: &str) -> FunctionSpec {
    limits_spec(request, limit, 256)
}

fn limits_spec(request: Option<&str>, limit: &str, memory: i32) -> FunctionSpec {
    let mut spec = spec(Some(4), Some(30_000));
    spec.resources = Some(
        serde_json::from_value(json!({
            "requests": request.map(|cpu| json!({"cpu": cpu.parse::<serde_json::Number>().unwrap()})),
            "limits": {"cpu": limit.parse::<serde_json::Number>().unwrap(), "memoryMiB": memory}
        }))
        .unwrap(),
    );
    spec
}

/// `applied` is the limit the node reports, `None` before the first report.
fn pod(name: &str, request: &str, limit: &str, applied: Option<&str>) -> Value {
    let mut status = json!({
        "name": "function", "image": "", "imageID": "", "ready": true, "restartCount": 0
    });
    if let Some(applied) = applied {
        status["resources"] = json!({"limits": {"cpu": applied, "memory": "256Mi"}});
    }
    json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "labels": {"function": FUNCTION}},
        "spec": {"containers": [
            {"name": "sidecar"},
            {"name": "function", "resources": {
                "requests": {"cpu": request}, "limits": {"cpu": limit, "memory": "256Mi"}
            }}
        ]},
        "status": {"phase": "Running", "containerStatuses": [status]}
    })
}

/// Like `pod`, with a CPU of 1 and these memory quantities.
fn memory_pod(name: &str, request: &str, limit: &str, applied: &str) -> Value {
    let mut pod = pod(name, "250m", "1", Some("1"));
    let resources = &mut pod["spec"]["containers"][1]["resources"];
    resources["requests"]["memory"] = json!(request);
    resources["limits"]["memory"] = json!(limit);
    pod["status"]["containerStatuses"][0]["resources"]["limits"]["memory"] = json!(applied);
    pod
}

fn pod_list(pods: &[Value]) -> Reply {
    Reply::Json(
        200,
        json!({"apiVersion": "v1", "kind": "PodList", "metadata": {}, "items": pods}),
    )
}

/// The cluster's pods; each accepts a resize unless a test says otherwise.
fn set_pods(fixture: &Fixture, pods: &[Value]) {
    fixture.set_method_reply("GET", LIST, pod_list(pods));
    for pod in pods {
        let name = pod["metadata"]["name"].as_str().unwrap();
        fixture.set_method_reply("PATCH", &resize_path(name), Reply::Json(200, pod.clone()));
        fixture.set_method_reply(
            "GET",
            &format!("{PODS}/{name}"),
            Reply::Json(200, pod.clone()),
        );
    }
}

fn resize_path(pod: &str) -> String {
    format!("{PODS}/{pod}/resize")
}

fn refusal(code: u16, message: &str) -> Reply {
    Reply::Json(
        code,
        json!({
            "apiVersion": "v1", "kind": "Status", "metadata": {},
            "status": "Failure", "message": message, "reason": "Refused", "code": code
        }),
    )
}

/// The `(pod, resources)` of every resize the cluster received.
fn resizes(fixture: &Fixture) -> Vec<(String, Value)> {
    fixture
        .requests()
        .iter()
        .filter(|request| request.method == "PATCH" && request.path().ends_with("/resize"))
        .map(|request| {
            let pod = request.path().split('/').rev().nth(1).unwrap().to_owned();
            let body = request.json();
            let resources = body["spec"]["containers"][0]["resources"].clone();
            assert_eq!(
                body,
                json!({"spec": {"containers": [{"name": "function", "resources": resources}]}}),
                "nothing else about the pod changes"
            );
            (pod, resources)
        })
        .collect()
}

async fn provisioned(fixture: &Fixture, spec: &FunctionSpec) -> KubernetesProvider {
    set_initial_view(fixture, vec![], vec![], None);
    provision_replies(fixture, spec);
    let provider = provider(fixture);
    provider.provision(spec).await.unwrap();
    provider
}

#[tokio::test]
async fn every_active_pod_is_resized_and_the_deployment_is_left_alone() {
    let fixture = Fixture::start().await;
    let provider = provisioned(&fixture, &cpu_spec(Some("0.25"), "1")).await;
    let mut leaving = pod("leaving", "250m", "1", Some("1"));
    leaving["metadata"]["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
    let mut finished = pod("finished", "250m", "1", Some("1"));
    finished["status"]["phase"] = json!("Succeeded");
    set_pods(
        &fixture,
        &[
            pod("p1", "250m", "1", Some("1")),
            pod("p2", "250m", "1", Some("1")),
            pod("same", "250m", "1500m", Some("1.5")),
            leaving,
            finished,
        ],
    );
    let writes = resource_write_count(&fixture);

    provider
        .set_resources(&cpu_spec(Some("0.25"), "1.5"))
        .await
        .unwrap();

    let limit = json!({"limits": {"cpu": "1500m"}});
    assert_eq!(
        resizes(&fixture),
        [("p1".to_owned(), limit.clone()), ("p2".to_owned(), limit)]
    );
    assert_eq!(resource_write_count(&fixture) - writes, 2);
    let requests = fixture.requests();
    assert!(requests.iter().any(|request| {
        request.path() == resize_path("p1")
            && request.content_type.as_deref() == Some("application/strategic-merge-patch+json")
    }));

    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_request_equal_to_the_limit_in_the_pod_moves_with_it() {
    let fixture = Fixture::start().await;
    // Only the limit is declared: Kubernetes gives the pod a request equal to it.
    let provider = provisioned(&fixture, &cpu_spec(None, "1")).await;
    set_pods(&fixture, &[pod("p1", "1000m", "1", Some("1"))]);

    provider.set_resources(&cpu_spec(None, "2")).await.unwrap();

    assert_eq!(
        resizes(&fixture),
        [(
            "p1".to_owned(),
            json!({"limits": {"cpu": "2"}, "requests": {"cpu": "2"}})
        )]
    );
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn cpu_and_memory_travel_in_one_resize() {
    let fixture = Fixture::start().await;
    let provider = provisioned(&fixture, &cpu_spec(Some("0.25"), "1")).await;
    set_pods(
        &fixture,
        &[
            memory_pod("p1", "128Mi", "256Mi", "256Mi"),
            // Each request follows its own limit: here only the memory's is
            // equal to it.
            memory_pod("guaranteed", "256Mi", "256Mi", "256Mi"),
            // The same quantity as the API server writes it.
            memory_pod("same-memory", "128Mi", "1Gi", "1Gi"),
        ],
    );

    provider
        .set_resources(&limits_spec(Some("0.25"), "2", 1024))
        .await
        .unwrap();

    assert_eq!(
        resizes(&fixture),
        [
            (
                "p1".to_owned(),
                json!({"limits": {"cpu": "2", "memory": "1024Mi"}})
            ),
            (
                "guaranteed".to_owned(),
                json!({
                    "limits": {"cpu": "2", "memory": "1024Mi"},
                    "requests": {"memory": "1024Mi"}
                })
            ),
            ("same-memory".to_owned(), json!({"limits": {"cpu": "2"}})),
        ]
    );
    provider.shutdown().await;
    fixture.shutdown().await;
}

fn version(minor: &str) -> Reply {
    Reply::Json(
        200,
        json!({
            "major": "1", "minor": minor, "gitVersion": "", "gitCommit": "", "gitTreeState": "",
            "buildDate": "", "goVersion": "", "compiler": "", "platform": ""
        }),
    )
}

#[tokio::test]
async fn a_cluster_that_cannot_lower_the_memory_says_so_before_anything_changes() {
    let fixture = Fixture::start().await;
    let declared = cpu_spec(Some("0.25"), "1");
    let provider = provisioned(&fixture, &declared).await;
    let deployment = deployment_json(&declared, 1, 1, 1, 1);
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment));
    let check = async |memory| {
        provider
            .check_lowered_memory(&limits_spec(Some("0.25"), "1", memory))
            .await
    };
    let refused = |cluster: &str| {
        Err(format!(
            "Kubernetes 1.34 or newer is needed to lower the memory of a running pod; this cluster is {cluster}"
        ))
    };

    // Raised, or as it is: the version does not matter.
    set_pods(&fixture, &[memory_pod("p1", "128Mi", "256Mi", "256Mi")]);
    assert_eq!(check(256).await, Ok(Ok(())));
    assert!(
        !fixture
            .requests()
            .iter()
            .any(|get| get.path() == "/version")
    );

    for (minor, answer) in [
        ("33", refused("1.33")),
        // As managed clusters write it.
        ("33+", refused("1.33")),
        ("34+", Ok(())),
        ("40", Ok(())),
    ] {
        fixture.set_method_reply("GET", "/version", version(minor));
        assert_eq!(check(192).await, Ok(answer), "{minor}");
    }

    fixture.set_method_reply("GET", "/version", version("33"));
    // A pod that was raised, and one the template would create after it.
    set_pods(&fixture, &[memory_pod("p1", "128Mi", "1Gi", "1Gi")]);
    assert_eq!(check(1023).await, Ok(refused("1.33")));
    assert_eq!(check(1024).await, Ok(Ok(())));
    set_pods(&fixture, &[]);
    assert_eq!(check(255).await, Ok(refused("1.33")));

    fixture.set_method_reply("GET", "/version", refusal(403, "no version today"));
    assert_eq!(
        check(255).await,
        Err("Could not read the memory limits of function 'echo': no version today".to_owned())
    );
    fixture.set_method_reply("GET", LIST, refusal(403, "pods is forbidden"));
    assert_eq!(
        check(255).await,
        Err("Could not list the pods of function 'echo': pods is forbidden".to_owned())
    );
    assert!(resizes(&fixture).is_empty());
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_refusal_is_explained_and_does_not_keep_the_other_pods_from_their_limit() {
    const FULL: &str = "pods \"p1\" is forbidden: node didn't have enough allocatable resources: cpu, requested: 100000, allocatable: 4000";
    const ROLE: &str = "pods \"p1\" is forbidden: User \"system:serviceaccount:nf:control-plane\" cannot patch resource \"pods/resize\" in API group \"\" in the namespace \"nf\"";
    let exists = Reply::Json(200, pod("p1", "250m", "1", Some("1")));
    for (resize, check, expected) in [
        // Gone meanwhile: nothing is left to resize.
        (refusal(404, "not found"), refusal(404, "not found"), None),
        (
            refusal(404, "the server could not find the requested resource"),
            exists.clone(),
            Some("the cluster has no pod resize; it needs Kubernetes 1.33 or newer (the server could not find the requested resource)".to_owned()),
        ),
        // Whether the pod is gone or the cluster has no resize is unknown:
        // neither may be claimed.
        (
            refusal(404, "not found"),
            refusal(403, "pods \"p1\" cannot be read"),
            Some("pods \"p1\" cannot be read".to_owned()),
        ),
        (
            refusal(403, ROLE),
            exists.clone(),
            Some(format!("the control plane's Role needs the patch verb on pods/resize ({ROLE})")),
        ),
        // Kubernetes 1.37 answers this with the same 403 as a missing permission.
        (refusal(403, FULL), exists, Some(FULL.to_owned())),
    ] {
        let fixture = Fixture::start().await;
        let provider = provisioned(&fixture, &cpu_spec(Some("0.25"), "1")).await;
        set_pods(
            &fixture,
            &[
                pod("p1", "250m", "1", Some("1")),
                pod("p2", "250m", "1", Some("1")),
            ],
        );
        fixture.set_method_reply("PATCH", &resize_path("p1"), resize);
        fixture.set_method_reply("GET", &format!("{PODS}/p1"), check);

        let result = provider.set_resources(&cpu_spec(Some("0.25"), "2")).await;

        assert_eq!(
            result.err(),
            expected.map(|reason| format!(
                "The limits of 1 of 2 pods of function 'echo' were not changed: {reason}"
            ))
        );
        assert_eq!(resizes(&fixture).last().unwrap().0, "p2");
        provider.shutdown().await;
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn pods_that_cannot_be_listed_are_an_error() {
    let fixture = Fixture::start().await;
    let provider = provisioned(&fixture, &cpu_spec(Some("0.25"), "1")).await;
    fixture.set_method_reply("GET", LIST, refusal(403, "pods is forbidden"));
    let spec = cpu_spec(Some("0.25"), "2");
    let expected = "Could not list the pods of function 'echo': pods is forbidden";
    assert_eq!(provider.set_resources(&spec).await.unwrap_err(), expected);
    assert_eq!(provider.resource_status(&spec).await.unwrap_err(), expected);
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn only_what_the_node_reports_counts_as_applied() {
    let fixture = Fixture::start().await;
    let spec = cpu_spec(Some("0.25"), "2");
    let provider = provisioned(&fixture, &spec).await;
    set_pods(
        &fixture,
        &[
            pod("done", "250m", "2", Some("2000m")),
            pod("deferred", "250m", "2", Some("1")),
            pod("starting", "250m", "2", None),
        ],
    );
    let status = provider.resource_status(&spec).await.unwrap();
    assert_eq!((status.replicas, status.applied_replicas), (3, 1));

    // The kubelet leaves the whole resize out while the container holds more
    // than the new limit.
    set_pods(
        &fixture,
        &[
            memory_pod("done", "128Mi", "192Mi", "201326592"),
            memory_pod("in-use", "128Mi", "192Mi", "256Mi"),
        ],
    );
    let lowered = limits_spec(Some("0.25"), "1", 192);
    let status = provider.resource_status(&lowered).await.unwrap();
    assert_eq!((status.replicas, status.applied_replicas), (2, 1));

    let mut unknown = spec.clone();
    unknown.name = Some("unknown".into());
    let expected = "Function 'unknown' is not deployed on backend 'k8s'";
    assert_eq!(
        provider.resource_status(&unknown).await.unwrap_err(),
        expected
    );
    assert_eq!(
        provider.set_resources(&unknown).await.unwrap_err(),
        expected
    );
    provider.shutdown().await;
    fixture.shutdown().await;
}

/// A provider whose first endpoint appears when the gate opens.
async fn with_late_endpoint(
    fixture: &Fixture,
    spec: &FunctionSpec,
) -> (KubernetesProvider, Arc<Gate>) {
    let gate = Arc::new(Gate::new(2));
    fixture.push_contains(
        "GET",
        "endpointslices?&labelSelector",
        Reply::Json(200, list_json(vec![])),
    );
    fixture.set_contains(
        "GET",
        "watch=true",
        Reply::WatchGatedEvent {
            event: watch_event(
                "ADDED",
                slice_json(
                    "echo-slice",
                    RESOURCE_NAME,
                    vec![endpoint(&["10.0.0.9"], Some(true))],
                    "2",
                ),
            ),
            gate: Arc::clone(&gate),
            hold: Some(Arc::default()),
        },
    );
    provision_replies(fixture, spec);
    let provider = provider(fixture);
    provider.provision(spec).await.unwrap();
    wait_for_watch(fixture, 1).await;
    (provider, gate)
}

/// The pass over new pods runs apart from the watch: the older limit it read
/// must never land after a newer one.
#[tokio::test]
async fn a_pod_born_later_is_resized_and_a_change_meanwhile_has_the_last_word() {
    let fixture = Fixture::start().await;
    let (provider, gate) = with_late_endpoint(&fixture, &cpu_spec(Some("0.25"), "1")).await;
    set_pods(&fixture, &[]);
    provider
        .set_resources(&cpu_spec(Some("0.25"), "2"))
        .await
        .unwrap();
    let late = pod("late", "250m", "1", Some("1"));
    set_pods(&fixture, std::slice::from_ref(&late));
    let listing = Arc::new(Gate::new(2));
    fixture.push(
        "GET",
        LIST,
        Reply::Gate {
            gate: Arc::clone(&listing),
            response: Box::new(pod_list(&[late])),
        },
    );
    assert!(resizes(&fixture).is_empty());

    gate.arrive_and_wait().await;
    listing.wait_for_arrivals(1).await;
    let newer = cpu_spec(Some("0.25"), "3");
    let change = provider.set_resources(&newer);
    tokio::pin!(change);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut change)
            .await
            .is_err(),
        "the change waits for the pass"
    );
    listing.arrive_and_wait().await;
    tokio::time::timeout(WAIT, change).await.unwrap().unwrap();

    let limits: Vec<Value> = resizes(&fixture)
        .into_iter()
        .map(|(_, resources)| resources["limits"]["cpu"].clone())
        .collect();
    assert_eq!(limits, ["2", "3"]);
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_failed_pass_over_new_pods_does_not_stop_the_next_one() {
    let fixture = Fixture::start().await;
    let provider = provisioned(&fixture, &cpu_spec(Some("0.25"), "1")).await;
    set_pods(&fixture, &[pod("p1", "250m", "1", Some("1"))]);
    fixture.push("PATCH", &resize_path("p1"), refusal(500, "try later"));
    for passes in 1..=2 {
        provider.restore_resources(&cpu_spec(Some("0.25"), "2"));
        wait_until(WAIT, || resizes(&fixture).len() == passes).await;
    }
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_function_whose_limits_never_changed_is_left_to_its_template() {
    let fixture = Fixture::start().await;
    let (provider, gate) = with_late_endpoint(&fixture, &cpu_spec(Some("0.25"), "1")).await;
    set_pods(&fixture, &[pod("p1", "250m", "3", Some("3"))]);

    gate.arrive_and_wait().await;
    wait_for_endpoint(&provider, "http://10.0.0.9:8080/invoke").await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert!(
        !fixture
            .requests()
            .iter()
            .any(|request| request.path() == LIST)
    );
    provider.shutdown().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn shutdown_ends_a_pass_over_new_pods() {
    let fixture = Fixture::start().await;
    let (provider, gate) = with_late_endpoint(&fixture, &cpu_spec(Some("0.25"), "1")).await;
    set_pods(&fixture, &[]);
    provider
        .set_resources(&cpu_spec(Some("0.25"), "2"))
        .await
        .unwrap();
    let ended = Arc::new(AtomicUsize::new(0));
    fixture.set_method_reply("GET", LIST, Reply::HoldWithCounter(Arc::clone(&ended)));
    let lists = || {
        let requests = fixture.requests();
        requests
            .iter()
            .filter(|request| request.path() == LIST)
            .count()
    };
    gate.arrive_and_wait().await;
    wait_until(WAIT, || lists() == 2).await;

    tokio::time::timeout(WAIT, provider.shutdown())
        .await
        .unwrap();

    wait_until(WAIT, || ended.load(Ordering::SeqCst) == 1).await;
    fixture.shutdown().await;
}

async fn call(state: &AppState, method: &str, path: &str, body: Value) -> (u16, Value) {
    use tower::ServiceExt;
    let request = axum::http::Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let response = crate::api::router(state.clone())
        .oneshot(request)
        .await
        .unwrap();
    let code = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    (code, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn the_limits_are_saved_before_the_pods_are_resized_and_applied_again_at_restart() {
    const RESOURCES: &str = "/v1/functions/echo/resources";
    let fixture = Fixture::start().await;
    set_initial_view(&fixture, vec![], vec![], None);
    let declared = cpu_spec(Some("0.25"), "1");
    provision_replies(&fixture, &declared);
    let path = std::env::temp_dir().join(format!(
        "nanofaas-k8s-cpu-{}-{}.json",
        std::process::id(),
        fixture.addr.port()
    ));
    let start = async || {
        AppState::new_with_managed_provider(
            Config {
                experimental_in_memory: false,
                catalog_path: path.clone(),
                ..Config::default()
            },
            Arc::new(provider(&fixture)),
        )
        .await
        .unwrap()
    };
    let stop = async |state: AppState| {
        state.begin_shutdown();
        state.join_catalog_mutations().await.unwrap();
        state.join_shutdown().await.unwrap();
    };
    let state = start().await;
    let registration = serde_json::to_value(&declared).unwrap();
    assert_eq!(
        call(&state, "POST", "/v1/functions", registration).await.0,
        201
    );
    set_pods(&fixture, &[pod("p1", "250m", "1", Some("1"))]);
    let deployment = deployment_json(&declared, 1, 1, 1, 1);
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment));
    fixture.set_method_reply("GET", "/version", version("33"));
    let before = std::fs::read(&path).unwrap();
    let put = async |limits: Value| {
        let body = json!({"limits": limits});
        call(&state, "PUT", RESOURCES, body).await
    };
    let (code, body) = put(json!({"cpu": 2, "memoryMiB": 192})).await;
    assert_eq!((code, &body["error"]), (400, &json!("BAD_REQUEST")));
    fixture.push("GET", LIST, refusal(403, "pods is forbidden"));
    let (code, body) = put(json!({"cpu": 2})).await;
    assert_eq!((code, &body["error"]), (503, &json!("SERVICE_UNAVAILABLE")));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(resizes(&fixture).is_empty());

    fixture.push("PATCH", &resize_path("p1"), refusal(500, "try later"));
    let (code, body) = put(json!({"cpu": 2, "memoryMiB": 512})).await;
    assert_eq!((code, &body["error"]), (503, &json!("SERVICE_UNAVAILABLE")));
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let function = &saved["functions"][0];
    assert_eq!(function["deploymentMetadata"]["desiredCpu"], 2);
    assert_eq!(function["deploymentMetadata"]["desiredMemoryMiB"], 512);
    assert_eq!(
        function["spec"]["resources"]["limits"],
        json!({"cpu": 1, "memoryMiB": 256})
    );
    assert_eq!(
        call(&state, "GET", RESOURCES, Value::Null).await,
        (
            200,
            json!({
                "function": "echo", "limits": {"cpu": 2, "memoryMiB": 512},
                "replicas": 1, "appliedReplicas": 0
            })
        )
    );
    assert_eq!(
        put(json!({"cpu": 0.001})).await.0,
        400,
        "not above the declared request"
    );
    stop(state).await;

    let resized = resizes(&fixture).len();
    let deployment = deployment_json(&declared, 1, 1, 1, 1);
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment));
    fixture.set_method_reply(
        "GET",
        SERVICE_PATH,
        Reply::Json(200, service_json(&declared)),
    );
    fixture.push("GET", HPA_PATH, Reply::Status(404));
    set_initial_view(&fixture, vec![], vec![], None);
    let writes = resource_write_count(&fixture);
    let state = start().await;
    wait_until(WAIT, || resizes(&fixture).len() > resized).await;
    assert_eq!(
        resizes(&fixture).last().unwrap(),
        &(
            "p1".to_owned(),
            json!({"limits": {"cpu": "2", "memory": "512Mi"}})
        )
    );
    assert_eq!(
        resource_write_count(&fixture) - writes,
        1,
        "the Deployment is left alone"
    );
    stop(state).await;
    std::fs::remove_file(path).unwrap();
    fixture.shutdown().await;
}
