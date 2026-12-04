//! Independently authored exec/source integration regressions; real local processes and HTTP/TLS.
use super::*;
use serde_json::{Value, json};

const SCRIPT: &str = "printf x >> \"$1\"\ncat \"$2\"\n";

struct ExecSource {
    dir: TempDir,
    config: PathBuf,
    response: PathBuf,
    script: PathBuf,
    count: PathBuf,
}

impl ExecSource {
    fn new(server: &str, user_fields: &str, status: Value) -> Self {
        let dir = TempDir::new();
        let script = dir.write("exec.sh", SCRIPT);
        let response = dir.path().join("response.json");
        let count = dir.path().join("count");
        let quoted = |p: &Path| serde_json::to_string(&p.to_string_lossy()).unwrap();
        let user = format!(
            "{user_fields}    exec:\n      apiVersion: client.authentication.k8s.io/v1beta1\n      command: /bin/sh\n      args: [{}, {}, {}]\n",
            quoted(&script),
            quoted(&count),
            quoted(&response),
        );
        let config = dir.write("config", &kubeconfig_with_user(server, &user));
        let result = Self {
            dir,
            config,
            response,
            script,
            count,
        };
        result.set_status(status);
        result
    }

    fn set_status(&self, status: Value) {
        std::fs::write(&self.response, json!({
            "apiVersion": "client.authentication.k8s.io/v1beta1", "kind": "ExecCredential", "status": status,
        }).to_string()).unwrap();
    }

    fn count(&self) -> usize {
        std::fs::read(&self.count).unwrap_or_default().len()
    }

    fn sources(&self) -> BootstrapSources {
        sources(
            self.config.clone(),
            self.dir.path().join("missing-token"),
            self.dir.path().join("missing-ca"),
        )
    }

    async fn client(&self) -> SharedTokenClient {
        SharedTokenClient::from_bootstrap(self.sources())
            .await
            .expect("exec source constructor")
    }
}

fn api(client: &SharedTokenClient) -> Api<Deployment> {
    Api::namespaced(client.client(), NAMESPACE)
}

#[tokio::test]
async fn initial_expired_exec_runs_once_and_overrides_inline() {
    let fixture = Fixture::start().await;
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let source = ExecSource::new(
        &format!("http://{}", fixture.addr),
        "    token: inline\n",
        json!({"token":"exec-initial", "expirationTimestamp":"2000-01-01T00:00:00Z"}),
    );
    let client = source.client().await;
    assert_eq!(source.count(), 1);
    api(&client).get(RESOURCE_NAME).await.unwrap();
    assert_eq!(
        source.count(),
        1,
        "native auth must not execute a second time"
    );
    assert_eq!(
        fixture.requests()[0].authorization.as_deref(),
        Some("Bearer exec-initial")
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn initial_empty_exec_does_not_activate_ignored_provider_and_basic_still_wins() {
    for (basic, expected) in [
        ("", None),
        (
            "    username: user\n    password: pass\n",
            Some("Basic dXNlcjpwYXNz"),
        ),
    ] {
        let fixture = Fixture::start().await;
        fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
        let fields = format!(
            "    token: inline\n{basic}    auth-provider:\n      name: oidc\n      config:\n        id-token: ignored-provider\n"
        );
        let source = ExecSource::new(
            &format!("http://{}", fixture.addr),
            &fields,
            json!({"token":""}),
        );
        let client = source.client().await;
        api(&client).get(RESOURCE_NAME).await.unwrap();
        assert_eq!(source.count(), 1);
        assert_eq!(fixture.requests()[0].authorization.as_deref(), expected);
        assert_eq!(client.generation(), 1);
        fixture.shutdown().await;
    }
}

#[tokio::test]
async fn malformed_exec_preserves_initial_inline_fallback() {
    let fixture = Fixture::start().await;
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let source = ExecSource::new(
        &format!("http://{}", fixture.addr),
        "    token: inline\n",
        json!({}),
    );
    std::fs::write(&source.response, "{invalid credential").unwrap();
    let client = source.client().await;
    api(&client).get(RESOURCE_NAME).await.unwrap();
    assert_eq!(source.count(), 1);
    assert_eq!(
        fixture.requests()[0].authorization.as_deref(),
        Some("Bearer inline")
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn empty_exec_refresh_retains_active_header_generation_and_timestamp() {
    let fixture = Fixture::start().await;
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Status(401));
    let source = ExecSource::new(
        &format!("http://{}", fixture.addr),
        "    token: inline\n",
        json!({"token":"first"}),
    );
    let client = source.client().await;
    let before = client.state.as_ref().unwrap().snapshot();
    source.set_status(json!({"token":""}));
    let error = api(&client).get(RESOURCE_NAME).await.unwrap_err();
    expect_api_error(&error, 401);
    let after = client.state.as_ref().unwrap().snapshot();
    assert_eq!(after.generation, before.generation);
    assert_eq!(after.last_refresh, before.last_refresh);
    assert_eq!(source.count(), 2);
    assert_eq!(fixture.requests().len(), 1, "empty refresh must not replay");
    assert_eq!(
        fixture.requests()[0].authorization.as_deref(),
        Some("Bearer first")
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn concurrent_401_exec_refresh_publishes_once() {
    let fixture = Fixture::start().await;
    let gate = Arc::new(Gate::new(2));
    fixture.set_method_reply(
        "GET",
        DEPLOYMENT_PATH,
        Reply::Authorization {
            accepted: Arc::new(Mutex::new("Bearer second".into())),
            authorized: Box::new(Reply::Json(200, deployment_json())),
            unauthorized: Box::new(Reply::Gate {
                gate,
                response: Box::new(Reply::Status(401)),
            }),
        },
    );
    let source = ExecSource::new(
        &format!("http://{}", fixture.addr),
        "",
        json!({"token":"first"}),
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    let client =
        SharedTokenClient::from_bootstrap_with_observer(source.sources(), observer(&published))
            .await
            .unwrap();
    source.set_status(json!({"token":"second"}));
    let api = api(&client);
    let (a, b) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(api.get(RESOURCE_NAME), api.get(RESOURCE_NAME))
    })
    .await
    .expect("concurrent requests complete");
    a.unwrap();
    b.unwrap();
    assert_eq!(source.count(), 2, "initial exec plus one refresh");
    assert_eq!(*published.lock().unwrap(), vec![2]);
    assert_eq!(fixture.requests().len(), 4);
    assert_single_authorization(&fixture.requests());
    fixture.shutdown().await;
}

#[tokio::test]
async fn concurrent_proactive_exec_refresh_sends_only_new_token() {
    let fixture = Fixture::start().await;
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let source = ExecSource::new(
        &format!("http://{}", fixture.addr),
        "",
        json!({"token":"first"}),
    );
    let client = source.client().await;
    source.set_status(json!({"token":"second"}));
    seed_last_refresh(&client, Duration::from_secs(61));
    let api = api(&client);
    let (a, b) = tokio::join!(api.get(RESOURCE_NAME), api.get(RESOURCE_NAME));
    a.unwrap();
    b.unwrap();
    assert_eq!(source.count(), 2);
    assert_eq!(client.generation(), 2);
    assert_eq!(fixture.requests().len(), 2);
    assert!(
        fixture
            .requests()
            .iter()
            .all(|r| r.authorization.as_deref() == Some("Bearer second"))
    );
    fixture.shutdown().await;
}

async fn wait_for_pid(path: &Path) -> u32 {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(pid) = std::fs::read_to_string(path)
                .ok()
                .and_then(|s| s.trim().parse().ok())
            {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("exec child published complete PID")
}

#[tokio::test]
async fn management_fail_safe_cancels_exec_without_publication_and_releases_refresh_lock() {
    let fixture = Fixture::start().await;
    fixture.set_method_reply("GET", DEPLOYMENT_PATH, Reply::Json(200, deployment_json()));
    let source = ExecSource::new(
        &format!("http://{}", fixture.addr),
        "",
        json!({"token":"first"}),
    );
    let client = source.client().await;
    seed_last_refresh(&client, Duration::from_secs(61));
    let before = client.state.as_ref().unwrap().snapshot();
    let pid_path = source.dir.path().join("pid");
    let quoted = serde_json::to_string(&pid_path.to_string_lossy()).unwrap();
    std::fs::write(
        &source.script,
        format!("printf x >> \"$1\"\necho $$ > {quoted}\nexec /bin/sleep 30\n"),
    )
    .unwrap();
    let request_api = api(&client);
    let pending = tokio::spawn(async move { request_api.get(RESOURCE_NAME).await });
    let pid = wait_for_pid(&pid_path).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(16)).await;
    let result = pending.await.unwrap();
    tokio::time::resume();
    assert!(
        result.is_err(),
        "management fail-safe must stop credential execution"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while Path::new(&format!("/proc/{pid}")).exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cancelled credential child reaped");
    let after = client.state.as_ref().unwrap().snapshot();
    assert_eq!(after.generation, before.generation);
    assert_eq!(after.last_refresh, before.last_refresh);
    assert!(fixture.requests().is_empty());
    std::fs::write(&source.script, SCRIPT).unwrap();
    source.set_status(json!({"token":"second"}));
    tokio::time::timeout(Duration::from_secs(2), api(&client).get(RESOURCE_NAME))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(client.generation(), 2);
    assert_eq!(source.count(), 3);
    assert_eq!(
        fixture.requests()[0].authorization.as_deref(),
        Some("Bearer second")
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn initial_exec_certificate_is_used_and_refresh_keeps_tls_snapshot() {
    let tls = TlsServer::start(true).await;
    *tls.accepted.lock().unwrap() = "Bearer inline".into();
    let source = ExecSource::new(
        &format!("https://{}", tls.addr),
        "    token: inline\n",
        json!({
            "clientCertificateData": TLS_TEST_CERT_PEM, "clientKeyData": TLS_TEST_KEY_PEM,
        }),
    );
    let ca = source.dir.write("ca.crt", TLS_TEST_CERT_PEM);
    let config_path = &source.config;
    let config = std::fs::read_to_string(config_path).unwrap().replace(
        "    server:",
        &format!("    certificate-authority: {}\n    server:", ca.display()),
    );
    std::fs::write(config_path, &config).unwrap();
    let client = source.client().await;
    api(&client).get(RESOURCE_NAME).await.unwrap();
    assert_eq!(source.count(), 1);
    *tls.accepted.lock().unwrap() = "Bearer second".into();
    std::fs::write(
        config_path,
        config
            .replace("token: inline", "token: second")
            .replace(&format!("https://{}", tls.addr), "not-a-valid-uri"),
    )
    .unwrap();
    std::fs::write(ca, "invalid CA after construction").unwrap();
    source.set_status(json!({"clientCertificateData":"invalid replacement cert", "clientKeyData":"invalid replacement key"}));
    api(&client).get(RESOURCE_NAME).await.unwrap();
    assert_eq!(source.count(), 2);
    assert_eq!(client.generation(), 2);
    assert_eq!(tls.requests().len(), 3);
    assert_eq!(tls.peer_certs().len(), 3);
    assert!(
        tls.peer_certs()
            .iter()
            .all(|cert| cert == &pem_der(TLS_TEST_CERT_PEM))
    );
    tls.shutdown().await;
}
