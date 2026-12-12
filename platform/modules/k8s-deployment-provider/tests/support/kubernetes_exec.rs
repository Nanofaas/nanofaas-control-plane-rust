//! Private exec executor tests against synthetic local commands.
//!
//! The executor is a child module of `kubernetes_exec`, so these tests can use
//! its private concrete types. No bootstrap/client integration is exercised.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use kube::config::ExecConfig;
use serde_json::json;

use super::{ExecError, ExecUpdate, execute};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::SeqCst);
        let path =
            std::env::temp_dir().join(format!("nanofaas-exec-test-{}-{id}", std::process::id()));
        std::fs::create_dir_all(&path).expect("create exec test directory");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.path.join(name);
        std::fs::write(&path, contents).expect("write exec test file");
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn exec_config(
    command: &str,
    args: &[String],
    env: Option<Vec<(&str, &str)>>,
    api_version: &str,
) -> ExecConfig {
    exec_config_with_api(command, args, env, Some(api_version))
}

fn exec_config_with_api(
    command: &str,
    args: &[String],
    env: Option<Vec<(&str, &str)>>,
    api_version: Option<&str>,
) -> ExecConfig {
    let mut value = json!({
        "command": command,
        "args": args,
        "interactiveMode": "Never",
        "provideClusterInfo": false
    });
    if let Some(api_version) = api_version {
        value["apiVersion"] = json!(api_version);
    }
    if let Some(env) = env {
        let env: Vec<_> = env
            .into_iter()
            .map(|(name, value)| json!({"name": name, "value": value}))
            .collect();
        value["env"] = json!(env);
    }
    serde_json::from_value(value).expect("synthetic ExecConfig")
}

fn script_args(script: &Path, response: &Path) -> Vec<String> {
    vec![
        script.to_string_lossy().into_owned(),
        response.to_string_lossy().into_owned(),
    ]
}

fn token_json(token: &str) -> String {
    json!({
        "apiVersion": "client.authentication.k8s.io/v1beta1",
        "kind": "ExecCredential",
        "status": {"token": token}
    })
    .to_string()
}

fn token_yaml(token: &str) -> String {
    format!(
        "apiVersion: client.authentication.k8s.io/v1beta1\nkind: ExecCredential\nstatus:\n  token: {token}\n"
    )
}

fn certificate_json() -> String {
    json!({
        "apiVersion": "client.authentication.k8s.io/v1beta1",
        "kind": "ExecCredential",
        "status": {
            "clientCertificateData": "synthetic-certificate",
            "clientKeyData": "synthetic-key"
        }
    })
    .to_string()
}

#[tokio::test]
async fn json_token_is_selected() {
    let dir = TempDir::new();
    let response = dir.write("response", &token_json("synthetic-token"));
    let script = dir.write("script", "cat \"$1\"\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-token"
    ));
}

#[tokio::test]
async fn yaml_token_is_selected() {
    let dir = TempDir::new();
    let response = dir.write("response", &token_yaml("synthetic-yaml-token"));
    let script = dir.write("script", "cat \"$1\"\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-yaml-token"
    ));
}

#[tokio::test]
async fn empty_token_remains_distinct_from_absent_token() {
    let dir = TempDir::new();
    let response = dir.write("response", &token_json(""));
    let script = dir.write("script", "cat \"$1\"\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token.is_empty()
    ));

    let absent = json!({
        "apiVersion": "client.authentication.k8s.io/v1beta1",
        "kind": "ExecCredential",
        "status": {}
    })
    .to_string();
    let response = dir.write("absent", &absent);
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Unchanged
    ));
}

#[tokio::test]
async fn certificate_only_is_selected() {
    let dir = TempDir::new();
    let response = dir.write("response", &certificate_json());
    let script = dir.write("script", "cat \"$1\"\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    match execute(&config).await.expect("exec") {
        ExecUpdate::Certificate {
            client_certificate_data,
            client_key_data,
        } => {
            assert_eq!(client_certificate_data, "synthetic-certificate");
            assert_eq!(client_key_data, "synthetic-key");
        }
        other => panic!("expected certificate update, got {other:?}"),
    }
}

#[tokio::test]
async fn token_wins_over_certificate() {
    let dir = TempDir::new();
    let response = dir.write(
        "response",
        &json!({
            "apiVersion": "client.authentication.k8s.io/v1beta1",
            "kind": "ExecCredential",
            "status": {
                "token": "synthetic-token",
                "clientCertificateData": "synthetic-certificate",
                "clientKeyData": "synthetic-key"
            }
        })
        .to_string(),
    );
    let script = dir.write("script", "cat \"$1\"\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-token"
    ));
}

#[tokio::test]
async fn missing_and_mismatched_api_version_are_unchanged() {
    let dir = TempDir::new();
    let script = dir.write("script", "cat \"$1\"\n");
    for response in [
        json!({
            "kind": "ExecCredential",
            "status": {"token": "synthetic-token"}
        })
        .to_string(),
        json!({
            "apiVersion": "client.authentication.k8s.io/v1alpha1",
            "kind": "ExecCredential",
            "status": {"token": "synthetic-token"}
        })
        .to_string(),
    ] {
        let response = dir.write("response", &response);
        let config = exec_config(
            "/bin/sh",
            &script_args(&script, &response),
            None,
            "client.authentication.k8s.io/v1beta1",
        );
        assert!(matches!(
            execute(&config).await.expect("exec"),
            ExecUpdate::Unchanged
        ));
    }
}

#[tokio::test]
async fn absent_and_empty_api_versions_are_exactly_compared() {
    let dir = TempDir::new();
    let script = dir.write("script", "cat \"$1\"\n");
    let absent = json!({
        "kind": "ExecCredential",
        "status": {"token": "synthetic-token"}
    })
    .to_string();
    let empty = json!({
        "apiVersion": "",
        "kind": "ExecCredential",
        "status": {"token": "synthetic-token"}
    })
    .to_string();
    let absent_response = dir.write("absent", &absent);
    let empty_response = dir.write("empty", &empty);

    let absent_config = exec_config_with_api(
        "/bin/sh",
        &script_args(&script, &absent_response),
        None,
        None,
    );
    assert!(matches!(
        execute(&absent_config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-token"
    ));

    let absent_config = exec_config_with_api(
        "/bin/sh",
        &script_args(&script, &empty_response),
        None,
        None,
    );
    assert!(matches!(
        execute(&absent_config).await.expect("exec"),
        ExecUpdate::Unchanged
    ));

    let empty_config = exec_config_with_api(
        "/bin/sh",
        &script_args(&script, &absent_response),
        None,
        Some(""),
    );
    assert!(matches!(
        execute(&empty_config).await.expect("exec"),
        ExecUpdate::Unchanged
    ));

    let empty_config = exec_config_with_api(
        "/bin/sh",
        &script_args(&script, &empty_response),
        None,
        Some(""),
    );
    assert!(matches!(
        execute(&empty_config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-token"
    ));
}

#[tokio::test]
async fn scalar_string_fields_follow_serde_saphyr() {
    let dir = TempDir::new();
    let script = dir.write("script", "cat \"$1\"\n");
    let response = dir.write(
        "response",
        "{\"apiVersion\":12,\"kind\":12,\"status\":{\"token\":12,\"expirationTimestamp\":{}}}",
    );
    let config = exec_config_with_api(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        Some("12"),
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "12"
    ));

    let response = dir.write(
        "bool",
        "{\"apiVersion\":\"v1\",\"kind\":true,\"status\":{\"token\":true}}",
    );
    let config = exec_config("/bin/sh", &script_args(&script, &response), None, "v1");
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "true"
    ));

    let response = dir.write(
        "object",
        "{\"apiVersion\":\"v1\",\"kind\":{},\"status\":{\"token\":\"synthetic-token\"}}",
    );
    let config = exec_config("/bin/sh", &script_args(&script, &response), None, "v1");
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Unchanged
    ));
}

#[tokio::test]
async fn malformed_output_is_unchanged() {
    let dir = TempDir::new();
    let response = dir.write("response", "{not valid json");
    let script = dir.write("script", "cat \"$1\"\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Unchanged
    ));
}

#[tokio::test]
async fn json_with_trailing_text_is_selected() {
    let dir = TempDir::new();
    let response = dir.write(
        "response",
        "{\"apiVersion\":\"client.authentication.k8s.io/v1beta1\",\"status\":{\"token\":\"synthetic-trailing-token\"}} trailing-text",
    );
    let script = dir.write("script", "cat \"$1\"\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-trailing-token"
    ));
}

#[tokio::test]
async fn malformed_prefix_does_not_select_trailing_credential() {
    let dir = TempDir::new();
    let response = dir.write(
        "response",
        "{not valid json\n{\"apiVersion\":\"client.authentication.k8s.io/v1beta1\",\"status\":{\"token\":\"synthetic-trailing-token\"}}",
    );
    let script = dir.write("script", "cat \"$1\"\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Unchanged
    ));
}

#[tokio::test]
async fn valid_output_on_nonzero_exit_is_selected() {
    let dir = TempDir::new();
    let response = dir.write("response", &token_json("synthetic-nonzero-token"));
    let script = dir.write("script", "cat \"$1\"\nexit 7\n");
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-nonzero-token"
    ));
}

#[tokio::test]
async fn missing_and_nonexecutable_commands_are_unchanged() {
    let missing = exec_config(
        "definitely-missing-nanofaas-exec",
        &[],
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&missing).await.expect("missing command"),
        ExecUpdate::Unchanged
    ));

    let dir = TempDir::new();
    let non_executable = dir.write("non-executable", "#!/bin/sh\nexit 0\n");
    let config = exec_config(
        non_executable.to_str().expect("path"),
        &[],
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("non-executable command"),
        ExecUpdate::Unchanged
    ));
}

#[tokio::test]
async fn literal_dollar_argument_is_not_shell_expanded() {
    let dir = TempDir::new();
    let response = dir.write("response", &token_json("synthetic-literal-token"));
    let capture = dir.path().join("captured");
    let script = dir.write("script", "printf '%s' \"$2\" > \"$1\"\ncat \"$3\"\n");
    let literal = "$(printf synthetic-expanded)".to_string();
    let args = vec![
        script.to_string_lossy().into_owned(),
        capture.to_string_lossy().into_owned(),
        literal.clone(),
        response.to_string_lossy().into_owned(),
    ];
    let config = exec_config(
        "/bin/sh",
        &args,
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-literal-token"
    ));
    assert_eq!(
        std::fs::read_to_string(&capture).expect("captured argument"),
        literal,
        "exec arguments must be passed literally"
    );
}

#[tokio::test]
async fn stderr_before_or_after_stdout_is_discarded() {
    let dir = TempDir::new();
    let response = dir.write("response", &token_json("synthetic-stderr-token"));
    for script_text in [
        "printf 'synthetic diagnostic\\n' >&2\ncat \"$1\"\n",
        "cat \"$1\"\nprintf 'synthetic diagnostic\\n' >&2\n",
    ] {
        let script = dir.write("script", script_text);
        let config = exec_config(
            "/bin/sh",
            &script_args(&script, &response),
            None,
            "client.authentication.k8s.io/v1beta1",
        );
        assert!(matches!(
            execute(&config).await.expect("exec"),
            ExecUpdate::Token(token) if token == "synthetic-stderr-token"
        ));
    }
}

#[tokio::test]
async fn parent_path_is_resolved_before_child_env_override() {
    let dir = TempDir::new();
    let child_count = dir.path().join("child-count");
    let child_printf = dir.write(
        "printf",
        &format!(
            "#!/bin/sh\nprintf x >> \"{}\"\nprintf '%s\\n' '{}'\n",
            child_count.display(),
            token_json("synthetic-token-env").replace('\'', "'\\''")
        ),
    );
    std::fs::set_permissions(&child_printf, std::fs::Permissions::from_mode(0o755))
        .expect("make child printf executable");
    let config = exec_config(
        "printf",
        &["%s\\n".to_string(), token_json("synthetic-token-host")],
        Some(vec![("PATH", dir.path().to_str().expect("temp path"))]),
        "client.authentication.k8s.io/v1beta1",
    );
    assert!(matches!(
        execute(&config).await.expect("exec"),
        ExecUpdate::Token(token) if token == "synthetic-token-host"
    ));
    assert!(
        !child_count.exists(),
        "exec.env PATH must not be used for command lookup"
    );
}

#[tokio::test]
async fn empty_parent_path_entry_does_not_allow_child_env_relookup() {
    let executable = std::env::current_exe().expect("test executable");
    let name = "kubernetes_exec::kubernetes_exec_tests::path_edge_child";
    for (mode, expected) in [("executable", "cwd"), ("non-executable", "host")] {
        let output = std::process::Command::new(&executable)
            .args(["--exact", name, "--nocapture"])
            .env("PATH", ":/usr/bin:/bin")
            .env("NANOFAAS_EXEC_PATH_CHILD", mode)
            .output()
            .expect("path edge child");
        assert!(output.status.success(), "path edge child failed");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            text.contains(&format!("PATH_RESULT={expected}")),
            "expected candidate must be selected from the parent PATH: {text}"
        );
        assert!(
            !text.contains("PATH_RESULT=env"),
            "child env PATH must not trigger a second lookup"
        );
    }
}

#[tokio::test]
async fn path_edge_child() {
    let Ok(mode) = std::env::var("NANOFAAS_EXEC_PATH_CHILD") else {
        return;
    };
    let dir = TempDir::new();
    let cwd = dir.path().join("cwd");
    let env_dir = dir.path().join("env");
    std::fs::create_dir_all(&cwd).expect("cwd");
    std::fs::create_dir_all(&env_dir).expect("env");
    let cwd_printf = cwd.join("printf");
    std::fs::write(
        &cwd_printf,
        format!(
            "#!/bin/sh\nprintf '%s\\n' '{}'\n",
            token_json("synthetic-token-cwd").replace('\'', "'\\''")
        ),
    )
    .expect("cwd printf");
    let mode = if mode == "non-executable" {
        0o644
    } else {
        0o755
    };
    std::fs::set_permissions(&cwd_printf, std::fs::Permissions::from_mode(mode))
        .expect("set cwd printf mode");
    let env_printf = env_dir.join("printf");
    std::fs::write(
        &env_printf,
        format!(
            "#!/bin/sh\nprintf '%s\\n' '{}'\n",
            token_json("synthetic-token-env").replace('\'', "'\\''")
        ),
    )
    .expect("env printf");
    std::fs::set_permissions(&env_printf, std::fs::Permissions::from_mode(0o755))
        .expect("env printf executable");

    std::env::set_current_dir(&cwd).expect("set child cwd");
    let config = exec_config(
        "printf",
        &["%s\\n".to_string(), token_json("synthetic-token-host")],
        Some(vec![("PATH", env_dir.to_str().expect("env path"))]),
        "client.authentication.k8s.io/v1beta1",
    );
    let update = execute(&config).await.expect("exec");
    match update {
        ExecUpdate::Token(token) if token == "synthetic-token-cwd" => {
            println!("PATH_RESULT=cwd");
        }
        ExecUpdate::Token(token) if token == "synthetic-token-env" => {
            println!("PATH_RESULT=env");
        }
        ExecUpdate::Token(token) if token == "synthetic-token-host" => {
            println!("PATH_RESULT=host");
        }
        ExecUpdate::Unchanged => println!("PATH_RESULT=unchanged"),
        other => println!("PATH_RESULT=other:{other:?}"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn current_thread_timer_progresses_while_child_waits() {
    let dir = TempDir::new();
    let pid_file = dir.path().join("pid");
    let release_file = dir.path().join("release");
    let response = dir.write("response", &token_json("synthetic-progress-token"));
    let script = dir.write(
        "script",
        "echo $$ > \"$1\"\ni=0\nwhile [ ! -f \"$2\" ] && [ \"$i\" -lt 100 ]; do\n  sleep 0.01\n  i=$((i + 1))\ndone\ncat \"$3\"\n",
    );
    let config = exec_config(
        "/bin/sh",
        &[
            script.to_string_lossy().into_owned(),
            pid_file.to_string_lossy().into_owned(),
            release_file.to_string_lossy().into_owned(),
            response.to_string_lossy().into_owned(),
        ],
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    let future = execute(&config);
    tokio::pin!(future);
    tokio::select! {
        _ = &mut future => panic!("executor completed before the child was observed"),
        _ = wait_until(Duration::from_secs(2), "child pid file", None, || pid_file.exists()) => {}

    }

    let timer_fired = Arc::new(AtomicBool::new(false));
    let task_fired = Arc::clone(&timer_fired);
    let release = release_file.clone();
    let timer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        task_fired.store(true, Ordering::SeqCst);
        std::fs::write(&release, b"go").expect("release child");
    });
    let update = future.await.expect("exec");
    assert!(
        timer_fired.load(Ordering::SeqCst),
        "async timer must release the child before the executor completes"
    );
    timer.await.expect("timer task");
    assert!(matches!(
        update,
        ExecUpdate::Token(token) if token == "synthetic-progress-token"
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_kills_and_reaps_the_direct_child() {
    let dir = TempDir::new();
    let pid_file = dir.path().join("pid");
    let script = dir.write("script", "echo $$ > \"$1\"\nexec sleep 5\n");
    let config = exec_config(
        "/bin/sh",
        &[
            script.to_string_lossy().into_owned(),
            pid_file.to_string_lossy().into_owned(),
        ],
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    let handle = tokio::spawn(async move { execute(&config).await });
    wait_until(Duration::from_secs(2), "child pid file", None, || {
        pid_file.exists()
    })
    .await;
    let pid = std::fs::read_to_string(&pid_file)
        .expect("pid file")
        .trim()
        .parse::<u32>()
        .expect("child pid");
    handle.abort();
    let _ = handle.await;
    wait_until(
        Duration::from_secs(2),
        "direct child reaped",
        Some(pid),
        || !Path::new(&format!("/proc/{pid}")).exists(),
    )
    .await;
}

fn proc_status(pid: u32) -> String {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap_or_else(|_| "<absent>".to_string())
}

async fn wait_until<F: FnMut() -> bool>(
    timeout: Duration,
    label: &str,
    pid: Option<u32>,
    mut predicate: F,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if predicate() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            let detail = pid
                .map(proc_status)
                .unwrap_or_else(|| "<pid not observed>".to_string());
            panic!("{label} not met within {timeout:?}; /proc status: {detail}");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn diagnostics_child() {
    const SECRET: &str = "synthetic-diagnostic-secret";
    let Ok(mode) = std::env::var("NANOFAAS_EXEC_DIAGNOSTIC_CHILD") else {
        return;
    };
    if mode == "leak" {
        eprintln!("{SECRET}");
        return;
    }
    let dir = TempDir::new();
    let (script_text, response) = match mode.as_str() {
        "clean-token" => (
            "printf 'synthetic diagnostic\\n' >&2\ncat \"$1\"\n".to_string(),
            token_json(SECRET),
        ),
        "clean-exit7" => (
            "printf 'synthetic diagnostic\\n' >&2\ncat \"$1\"\nexit 7\n".to_string(),
            token_json(SECRET),
        ),
        "clean-malformed" => (
            "cat \"$1\"\n".to_string(),
            format!(
                "{{\"apiVersion\":\"client.authentication.k8s.io/v1beta1\",\"status\":{{\"token\":\"{SECRET}\""
            ),
        ),
        "clean-certificate" => (
            "cat \"$1\"\n".to_string(),
            json!({
                "apiVersion": "client.authentication.k8s.io/v1beta1",
                "kind": "ExecCredential",
                "status": {
                    "clientCertificateData": SECRET,
                    "clientKeyData": SECRET
                }
            })
            .to_string(),
        ),
        other => panic!("unknown diagnostic child mode {other}"),
    };
    let response = dir.write("response", &response);
    let script = dir.write("script", &script_text);
    let config = exec_config(
        "/bin/sh",
        &script_args(&script, &response),
        None,
        "client.authentication.k8s.io/v1beta1",
    );
    let update = execute(&config).await.expect("exec");
    assert!(!format!("{update:?}").contains(SECRET));
}

#[tokio::test]
async fn diagnostics_are_redacted_with_a_positive_control() {
    const SECRET: &str = "synthetic-diagnostic-secret";
    let executable = std::env::current_exe().expect("test executable");
    let name = "kubernetes_exec::kubernetes_exec_tests::diagnostics_child";
    let run = |mode: &str| {
        std::process::Command::new(&executable)
            .args(["--exact", name, "--nocapture"])
            .env("NANOFAAS_EXEC_DIAGNOSTIC_CHILD", mode)
            .output()
            .expect("diagnostic child")
    };
    for mode in [
        "clean-token",
        "clean-exit7",
        "clean-malformed",
        "clean-certificate",
    ] {
        let clean = run(mode);
        assert!(clean.status.success(), "{mode} child failed");
        let clean_output = format!(
            "{}{}",
            String::from_utf8_lossy(&clean.stdout),
            String::from_utf8_lossy(&clean.stderr)
        );
        assert!(
            !clean_output.contains(SECRET),
            "{mode} leaked the synthetic secret"
        );
    }

    let leak = run("leak");
    assert!(leak.status.success());
    let leak_output = format!(
        "{}{}",
        String::from_utf8_lossy(&leak.stdout),
        String::from_utf8_lossy(&leak.stderr)
    );
    assert!(
        leak_output.contains(SECRET),
        "positive control must observe the deliberate leak"
    );
}

#[test]
fn serde_saphyr_parser_observations() {
    let cases = [
        (
            "string-token",
            "{\"apiVersion\":\"v1\",\"status\":{\"token\":\"synthetic\"}}",
        ),
        (
            "number-token",
            "{\"apiVersion\":\"v1\",\"status\":{\"token\":12}}",
        ),
        (
            "bool-token",
            "{\"apiVersion\":\"v1\",\"status\":{\"token\":true}}",
        ),
        (
            "object-token",
            "{\"apiVersion\":\"v1\",\"status\":{\"token\":{}}}",
        ),
        (
            "object-expiry",
            "{\"apiVersion\":\"v1\",\"status\":{\"token\":\"synthetic\",\"expirationTimestamp\":{}}}",
        ),
        (
            "object-kind",
            "{\"apiVersion\":\"v1\",\"kind\":{},\"status\":{\"token\":\"synthetic\"}}",
        ),
        (
            "number-kind",
            "{\"apiVersion\":\"v1\",\"kind\":12,\"status\":{\"token\":\"synthetic\"}}",
        ),
        (
            "number-api",
            "{\"apiVersion\":12,\"status\":{\"token\":\"synthetic\"}}",
        ),
        (
            "trailing-text",
            "{\"apiVersion\":\"v1\",\"status\":{\"token\":\"synthetic\"}} trailing-text",
        ),
    ];
    for (case, input) in cases {
        let result = serde_saphyr::from_str::<super::ExecCredential>(input);
        match case {
            "string-token" => {
                let credential = result.expect("string token");
                assert_eq!(credential.api_version.as_deref(), Some("v1"));
                assert_eq!(
                    credential.status.expect("status").token.as_deref(),
                    Some("synthetic")
                );
            }
            "number-token" => {
                let credential = result.expect("number token coerces");
                assert_eq!(
                    credential.status.expect("status").token.as_deref(),
                    Some("12")
                );
            }
            "bool-token" => {
                let credential = result.expect("bool token coerces");
                assert_eq!(
                    credential.status.expect("status").token.as_deref(),
                    Some("true")
                );
            }
            "object-token" => assert!(result.is_err(), "object token must be rejected"),
            "object-expiry" => {
                let credential = result.expect("object expiry ignored");
                assert_eq!(
                    credential.status.expect("status").token.as_deref(),
                    Some("synthetic")
                );
            }
            "object-kind" => assert!(result.is_err(), "object kind must be rejected"),
            "number-kind" => {
                let credential = result.expect("number kind coerces");
                assert_eq!(credential.kind.as_deref(), Some("12"));
            }
            "number-api" => {
                let credential = result.expect("number apiVersion coerces");
                assert_eq!(credential.api_version.as_deref(), Some("12"));
            }
            "trailing-text" => {
                // Raw serde-saphyr rejects trailing text after a complete JSON
                // value, unlike Java. The executor closes that gap with the
                // leading-JSON-prefix path, which must preserve the token.
                assert!(result.is_err(), "raw serde-saphyr rejects trailing text");
                let credential =
                    super::parse_credential(input).expect("prefix parser accepts trailing text");
                assert_eq!(
                    credential.status.expect("status").token.as_deref(),
                    Some("synthetic")
                );
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn exec_error_debug_and_display_are_redacted() {
    let error = ExecError::Spawn(std::io::ErrorKind::Other);
    assert!(!format!("{error:?}").contains("synthetic"));
    assert!(!format!("{error}").contains("synthetic"));
}
