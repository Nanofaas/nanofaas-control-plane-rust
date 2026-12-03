//! Isolated kube 5.2.0 client probe. Proof-only; not production code.
//! Explicit Config::new only: no infer, no kubeconfig discovery, no default client.

use std::env;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use futures::StreamExt;
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::autoscaling::v1::{Scale, ScaleSpec};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use kube::api::{Patch, PatchParams, PostParams};
use kube::runtime::watcher;
use kube::{Api, Client, Config};

fn env_var(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("missing {name}"))
}

fn namespace() -> String {
    env::var("PROBE_NAMESPACE").unwrap_or_else(|_| "probe".to_string())
}

fn base_config() -> Config {
    let url = env_var("PROBE_URL");
    let mut config = Config::new(url.parse().expect("valid probe URL"));
    config.default_namespace = namespace();
    config.root_cert = Some(vec![
        fs::read(env_var("PROBE_CA_DER")).expect("read CA DER"),
    ]);
    config.auth_info.token_file = Some(env_var("PROBE_TOKEN"));
    config.tls_server_name = Some(env_var("PROBE_TLS_NAME"));
    config.accept_invalid_certs = false;
    config.connect_timeout = Some(Duration::from_secs(5));
    config.write_timeout = Some(Duration::from_secs(5));
    config.read_timeout = None;
    config.default_retry = false;
    config
}

fn client() -> Result<Client, kube::Error> {
    Client::try_from(base_config())
}

fn deployment_api(client: Client) -> Api<Deployment> {
    Api::namespaced(client, &namespace())
}

fn is_401(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(status) if status.code == 401)
}

/// One candidate helper used by the cached-token positive, rejected-token, non-401
/// and transport cases. It accepts the existing Api and the same explicit Config;
/// on a 401 it rebuilds one client (re-reading the token file) and retries once.
async fn get_with_one_401_retry(
    api: &Api<Deployment>,
    config: Config,
) -> (Result<Deployment, kube::Error>, u32) {
    match api.get("fn-probe").await {
        Ok(deployment) => (Ok(deployment), 1),
        Err(error) if is_401(&error) => {
            let rebuilt = match Client::try_from(config) {
                Ok(client) => client,
                Err(error) => return (Err(error), 2),
            };
            let api = Api::namespaced(rebuilt, &namespace());
            (api.get("fn-probe").await, 2)
        }
        Err(error) => (Err(error), 1),
    }
}

async fn case1_trusted() -> (Result<String, String>, u32) {
    let api = match client() {
        Ok(client) => deployment_api(client),
        Err(error) => return (Err(error.to_string()), 1),
    };
    match api.get("fn-probe").await {
        Ok(deployment) => (
            Ok(format!(
                "deployment={}",
                deployment.metadata.name.unwrap_or_default()
            )),
            1,
        ),
        Err(error) => (Err(error.to_string()), 1),
    }
}

async fn case2_bare() -> (Result<String, String>, u32) {
    let client = match client() {
        Ok(client) => client,
        Err(error) => return (Err(error.to_string()), 1),
    };
    let api = deployment_api(client);
    if let Err(error) = api.get("fn-probe").await {
        return (Err(error.to_string()), 1);
    }
    // The fixture rotates the accepted token before returning the warmup response.
    match api.get("fn-probe").await {
        Ok(deployment) => (
            Ok(format!(
                "deployment={}",
                deployment.metadata.name.unwrap_or_default()
            )),
            2,
        ),
        Err(error) => (Err(error.to_string()), 2),
    }
}

async fn case2_adapter() -> (Result<String, String>, u32) {
    let client = match client() {
        Ok(client) => client,
        Err(error) => return (Err(error.to_string()), 1),
    };
    let api = deployment_api(client);
    if let Err(error) = api.get("fn-probe").await {
        return (Err(error.to_string()), 1);
    }
    // Warmup used the cached token1; the fixture has now rotated expected token/file.
    let (result, helper_attempts) = get_with_one_401_retry(&api, base_config()).await;
    let attempts = 1 + helper_attempts;
    match result {
        Ok(deployment) => (
            Ok(format!(
                "deployment={} adapter_attempts={helper_attempts}",
                deployment.metadata.name.unwrap_or_default()
            )),
            attempts,
        ),
        Err(error) => (
            Err(format!("{error} adapter_attempts={helper_attempts}")),
            attempts,
        ),
    }
}

async fn case2_non401() -> (Result<String, String>, u32) {
    let api = match client() {
        Ok(client) => deployment_api(client),
        Err(error) => return (Err(error.to_string()), 1),
    };
    let (result, attempts) = get_with_one_401_retry(&api, base_config()).await;
    match result {
        Ok(deployment) => (
            Ok(format!(
                "deployment={}",
                deployment.metadata.name.unwrap_or_default()
            )),
            attempts,
        ),
        Err(error) => (Err(error.to_string()), attempts),
    }
}

async fn case3_merge() -> (Result<String, String>, u32) {
    let api = match client() {
        Ok(client) => deployment_api(client),
        Err(error) => return (Err(error.to_string()), 0),
    };
    let patch = serde_json::json!({"metadata": {"labels": {"probe": "merge"}}});
    match api
        .patch("fn-probe", &PatchParams::default(), &Patch::Merge(patch))
        .await
    {
        Ok(deployment) => (
            Ok(format!(
                "deployment={}",
                deployment.metadata.name.unwrap_or_default()
            )),
            1,
        ),
        Err(error) => (Err(error.to_string()), 1),
    }
}

async fn case3_scale() -> (Result<String, String>, u32) {
    let api = match client() {
        Ok(client) => deployment_api(client),
        Err(error) => return (Err(error.to_string()), 0),
    };
    let mut scale: Scale = match api.get_scale("fn-probe").await {
        Ok(scale) => scale,
        Err(error) => return (Err(error.to_string()), 1),
    };
    scale.metadata.resource_version = None;
    if scale.spec.is_none() {
        scale.spec = Some(ScaleSpec::default());
    }
    if let Some(spec) = scale.spec.as_mut() {
        spec.replicas = Some(3);
    }
    if let Err(error) = api
        .replace_scale("fn-probe", &PostParams::default(), &scale)
        .await
    {
        return (Err(error.to_string()), 2);
    }
    match api.get("fn-probe").await {
        Ok(deployment) => (
            Ok(format!(
                "deployment={} replicas={}",
                deployment.metadata.name.unwrap_or_default(),
                deployment
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.replicas)
                    .unwrap_or_default()
            )),
            3,
        ),
        Err(error) => (Err(error.to_string()), 3),
    }
}

async fn case4_watch() -> (Result<String, String>, u32) {
    let api: Api<EndpointSlice> = match client() {
        Ok(client) => Api::namespaced(client, &namespace()),
        Err(error) => return (Err(error.to_string()), 0),
    };
    let config = watcher::Config::default()
        .labels("kubernetes.io/service-name")
        .page_size(2);
    let mut stream = Box::pin(watcher(api, config));
    let mut events = Vec::new();
    let mut init_done = 0u32;
    let mut saw_apply_after_second_init = false;
    for _ in 0..40 {
        let next = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;
        match next {
            Ok(Some(Ok(event))) => {
                if matches!(&event, watcher::Event::InitDone) {
                    init_done += 1;
                }
                events.push(event.to_string());
                if init_done >= 2 && matches!(&event, watcher::Event::Apply(_)) {
                    saw_apply_after_second_init = true;
                    break;
                }
            }
            Ok(Some(Err(error))) => events.push(format!("Err({error})")),
            Ok(None) => {
                events.push("End".to_string());
                break;
            }
            Err(_) => {
                events.push("Timeout".to_string());
                break;
            }
        }
    }
    let leak = env::var("PROBE_LEAK_WATCH").ok().as_deref() == Some("1");
    if leak {
        std::mem::forget(stream);
    } else {
        drop(stream);
    }
    let marker = env_var("PROBE_DROP_MARKER");
    let temporary_marker = format!("{marker}.tmp");
    fs::write(&temporary_marker, if leak { "leaked" } else { "dropped" })
        .expect("write drop marker");
    fs::rename(&temporary_marker, &marker).expect("publish drop marker");
    let ack = env_var("PROBE_ACK");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !Path::new(&ack).exists() {
        if Instant::now() >= deadline {
            return (Err("ack timeout".to_string()), 2);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let detail = events.join(",");
    if saw_apply_after_second_init {
        (Ok(detail), 2)
    } else {
        (
            Err(format!("missing second-init apply; events={detail}")),
            2,
        )
    }
}

fn emit(case: &str, result: Result<String, String>, attempts: u32) {
    let (status, detail) = match result {
        Ok(detail) => ("ok", detail),
        Err(detail) => ("err", detail),
    };
    println!(
        "{}",
        serde_json::json!({
            "case": case,
            "result": status,
            "detail": detail,
            "attempts": attempts,
        })
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let case = env::args().nth(1).expect("case argument");
    let (result, attempts) = match case.as_str() {
        "case1-trusted" => case1_trusted().await,
        "case1-untrusted" => case1_trusted().await,
        "case2-bare" => case2_bare().await,
        "case2-adapter" => case2_adapter().await,
        "case2-non401" => case2_non401().await,
        "case2-transport" => case2_non401().await,
        "case3-merge" => case3_merge().await,
        "case3-scale" | "case3-scale-no-spec" => case3_scale().await,
        "case4-watch" => case4_watch().await,
        other => (Err(format!("unknown case {other}")), 0),
    };
    emit(&case, result, attempts);
}
