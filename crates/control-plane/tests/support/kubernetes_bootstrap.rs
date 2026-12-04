//! Private Kubernetes bootstrap source-selection tests.
//!
//! Explicit synthetic paths only: no environment, home directory, cluster or
//! real credential discovery. Selection scenarios mirror the published Java 11
//! and native 6 comparisons under the approved D26 expectations.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use kube::config::{AuthInfo, Kubeconfig, KubeconfigError};
use secrecy::ExposeSecret;
use serde_json::json;

use crate::kubernetes_bootstrap::{
    BootstrapError, BootstrapSources, CaBundleError, ServiceAccountCaError, SourceCredential,
    UnsupportedCredential, credential_from_auth_info, credential_from_token_bytes,
    extract_kubeconfig_credential, java_basic_auth, load, load_credential,
    parse_kubeconfig_snapshot, resolve_provider_namespace, resolve_selected_exec,
};
use crate::kubernetes_client::SharedTokenClient;
use crate::kubernetes_http_fixture::{Fixture, Reply};
use crate::kubernetes_management_retries_tests::{
    TLS_TEST_CERT_PEM, pem_der, start_tls_server, start_tls_server_with_headers,
};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

/// A PEM section whose base64 body decodes to invalid DER (`30 00`).
const INVALID_DER_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMAA=\n-----END CERTIFICATE-----\n";
/// A truncated CERTIFICATE block with no END marker.
const TRUNCATED_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMAA=\n";
/// A CERTIFICATE block whose body is not valid base64.
const INVALID_BASE64_CERT_PEM: &str =
    "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n";

fn base64_text(text: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(text.as_bytes())
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "nanofaas-bootstrap-sources-{}-{id}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create synthetic bootstrap directory");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        self.write_bytes(name, contents.as_bytes())
    }

    fn write_bytes(&self, name: &str, contents: &[u8]) -> PathBuf {
        let path = self.path.join(name);
        fs::write(&path, contents).expect("write synthetic bootstrap file");
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn document(label: &str, current: &str, server: &str, namespace: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c-{label}\n  cluster:\n    server: {server}\nusers:\n- name: u-{label}\n  user:\n    token: synthetic-{label}\ncontexts:\n- name: ctx-{label}\n  context:\n    cluster: c-{label}\n    user: u-{label}\n    namespace: {namespace}\ncurrent-context: {current}\n"
    )
}

fn sources(dir: &TempDir) -> BootstrapSources {
    BootstrapSources {
        kubeconfig_paths: vec![dir.path().join("config")],
        service_account_token_path: dir.path().join("sa-token"),
        service_account_ca_path: dir.path().join("sa-ca"),
        service_account_namespace_path: Some(dir.path().join("sa-namespace")),
        context: None,
        host: None,
        port: None,
    }
}

fn write_service_account(dir: &TempDir) {
    fs::write(dir.path().join("sa-token"), "synthetic-sa").expect("write SA token");
    fs::write(dir.path().join("sa-namespace"), "ns-sa\n").expect("write SA namespace");
}

fn expect_loaded(
    result: Result<crate::kubernetes_bootstrap::LoadedConfig, BootstrapError>,
) -> crate::kubernetes_bootstrap::LoadedConfig {
    result.expect("bootstrap load succeeds")
}

#[tokio::test]
async fn valid_kubeconfig_selects_context_and_namespace() {
    let dir = TempDir::new();
    dir.write(
        "config",
        &document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a"),
    );
    write_service_account(&dir);

    let loaded = expect_loaded(load(&sources(&dir)).await);

    assert_eq!(loaded.selected_context.as_deref(), Some("ctx-a"));
    assert_eq!(loaded.config.default_namespace, "ns-a");
    assert_eq!(loaded.config.cluster_url.to_string(), "http://127.0.0.1:1/");
    assert!(loaded.config.auth_info.token.is_some());
    assert_eq!(loaded.config.auth_info.token_file, None);
}

#[tokio::test]
async fn missing_empty_and_directory_kubeconfigs_fall_back_to_service_account() {
    for case in ["missing", "empty", "directory"] {
        let dir = TempDir::new();
        write_service_account(&dir);
        let path = dir.path().join("config");
        match case {
            "missing" => {}
            "empty" => {
                fs::write(&path, "").expect("write empty kubeconfig");
            }
            "directory" => {
                fs::create_dir(&path).expect("create directory kubeconfig path");
            }
            _ => unreachable!(),
        }
        let mut input = sources(&dir);
        input.kubeconfig_paths = vec![path];

        let loaded = expect_loaded(load(&input).await);

        assert_eq!(loaded.selected_context, None, "{case}");
        assert_eq!(loaded.config.default_namespace, "ns-sa", "{case}");
        assert_eq!(
            loaded.config.cluster_url.to_string(),
            "https://kubernetes.default.svc/",
            "{case}"
        );
        assert_eq!(
            loaded.config.auth_info.token_file.as_deref(),
            Some(dir.path().join("sa-token").to_str().unwrap()),
            "{case}"
        );
    }
}

#[tokio::test]
async fn whitespace_only_kubeconfig_fails_instead_of_falling_back() {
    let dir = TempDir::new();
    let path = dir.write("config", " \n\t");
    write_service_account(&dir);
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![path.clone()];

    let error = load(&input)
        .await
        .expect_err("whitespace-only config fails");

    assert!(
        matches!(error, BootstrapError::WhitespaceOnlyKubeconfig(ref failed) if failed == &path),
        "{error:?}"
    );
}

#[tokio::test]
async fn malformed_kubeconfig_fails_without_service_account_fallback() {
    let dir = TempDir::new();
    dir.write("config", "contexts: [invalid yaml");
    write_service_account(&dir);

    let error = load(&sources(&dir))
        .await
        .expect_err("malformed config fails");

    assert!(
        matches!(error, BootstrapError::Kubeconfig(KubeconfigError::Parse(_))),
        "{error:?}"
    );
}

#[tokio::test]
async fn nonempty_kubeconfig_without_current_context_fails() {
    let dir = TempDir::new();
    dir.write("config", "apiVersion: v1\nkind: Config\n");
    write_service_account(&dir);

    let error = load(&sources(&dir))
        .await
        .expect_err("missing current-context fails");

    assert!(
        matches!(
            error,
            BootstrapError::Kubeconfig(KubeconfigError::CurrentContextNotSet)
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn two_valid_files_use_the_first_selection() {
    let dir = TempDir::new();
    let a = dir.write("a", &document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a"));
    let b = dir.write("b", &document("b", "ctx-b", "http://127.0.0.1:2/", "ns-b"));
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![a, b];

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(loaded.selected_context.as_deref(), Some("ctx-a"));
    assert_eq!(loaded.config.default_namespace, "ns-a");
    assert_eq!(loaded.config.cluster_url.to_string(), "http://127.0.0.1:1/");
}

#[tokio::test]
async fn first_current_context_missing_is_rejected_under_d26() {
    let dir = TempDir::new();
    let a = dir.write("a", &document("a", "absent", "http://127.0.0.1:1/", "ns-a"));
    let b = dir.write("b", &document("b", "ctx-b", "http://127.0.0.1:2/", "ns-b"));
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![a, b];

    let error = load(&input)
        .await
        .expect_err("missing selected context fails");

    match error {
        BootstrapError::Kubeconfig(KubeconfigError::LoadContext(name)) => {
            assert_eq!(name, "absent");
        }
        other => panic!("expected LoadContext, got {other:?}"),
    }
}

#[tokio::test]
async fn empty_then_valid_kubeconfig_uses_the_second_file() {
    let dir = TempDir::new();
    let a = dir.write("a", "");
    let b = dir.write("b", &document("b", "ctx-b", "http://127.0.0.1:2/", "ns-b"));
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![a, b];

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(loaded.selected_context.as_deref(), Some("ctx-b"));
    assert_eq!(loaded.config.default_namespace, "ns-b");
}

#[tokio::test]
async fn malformed_then_valid_kubeconfig_still_fails() {
    let dir = TempDir::new();
    let a = dir.write("a", "contexts: [invalid yaml");
    let b = dir.write("b", &document("b", "ctx-b", "http://127.0.0.1:2/", "ns-b"));
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![a, b];

    let error = load(&input).await.expect_err("malformed first file fails");

    assert!(
        matches!(error, BootstrapError::Kubeconfig(KubeconfigError::Parse(_))),
        "{error:?}"
    );
}

#[tokio::test]
async fn invalid_utf8_kubeconfig_fails_without_fallback() {
    let dir = TempDir::new();
    write_service_account(&dir);
    dir.write_bytes("config", &[0xC3, 0x28]);

    let error = load(&sources(&dir)).await.expect_err("invalid UTF-8 fails");

    assert!(
        matches!(
            error,
            BootstrapError::Kubeconfig(KubeconfigError::ReadConfig(_, _))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn invalid_utf8_first_file_fails_without_selecting_later_valid_file() {
    let dir = TempDir::new();
    write_service_account(&dir);
    let a = dir.write_bytes("a", &[0xC3, 0x28]);
    let b = dir.write("b", &document("b", "ctx-b", "http://127.0.0.1:2/", "ns-b"));
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![a, b];

    let error = load(&input)
        .await
        .expect_err("invalid UTF-8 first file fails");

    assert!(
        matches!(
            error,
            BootstrapError::Kubeconfig(KubeconfigError::ReadConfig(_, _))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn malformed_utf16_bom_fails_without_fallback() {
    let dir = TempDir::new();
    write_service_account(&dir);
    // UTF-16 LE BOM followed by an odd number of bytes. Native `read_path`
    // would index past the final chunk; the loader must reject it explicitly.
    dir.write_bytes("config", &[0xFF, 0xFE, 0x41]);

    let error = load(&sources(&dir))
        .await
        .expect_err("malformed UTF-16 BOM fails");

    assert!(
        matches!(
            error,
            BootstrapError::Kubeconfig(KubeconfigError::ReadConfig(_, _))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn malformed_utf16_bom_first_file_fails_without_selecting_later_valid_file() {
    let dir = TempDir::new();
    write_service_account(&dir);
    let a = dir.write_bytes("a", &[0xFF, 0xFE, 0x41]);
    let b = dir.write("b", &document("b", "ctx-b", "http://127.0.0.1:2/", "ns-b"));
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![a, b];

    let error = load(&input)
        .await
        .expect_err("malformed UTF-16 BOM first file fails");

    assert!(
        matches!(
            error,
            BootstrapError::Kubeconfig(KubeconfigError::ReadConfig(_, _))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn invalid_utf16_surrogate_fails_without_fallback() {
    let dir = TempDir::new();
    write_service_account(&dir);
    // UTF-16 LE BOM followed by an unpaired high surrogate.
    dir.write_bytes("config", &[0xFF, 0xFE, 0x00, 0xD8]);

    let error = load(&sources(&dir))
        .await
        .expect_err("invalid UTF-16 fails");

    assert!(
        matches!(
            error,
            BootstrapError::Kubeconfig(KubeconfigError::ReadConfig(_, _))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn first_file_wins_when_named_entries_collide() {
    let dir = TempDir::new();
    let a = dir.write("a", &document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a"));
    // The second file defines the same cluster and context names with different
    // values; native merge keeps the first file's entries.
    let b = dir.write("b", &document("a", "ctx-a", "http://127.0.0.1:2/", "ns-b"));
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![a, b];

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(loaded.selected_context.as_deref(), Some("ctx-a"));
    assert_eq!(loaded.config.default_namespace, "ns-a");
    assert_eq!(loaded.config.cluster_url.to_string(), "http://127.0.0.1:1/");
}

#[tokio::test]
async fn explicit_context_override_is_usable_for_later_refresh() {
    let dir = TempDir::new();
    let a = dir.write("a", &document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a"));
    let b = dir.write("b", &document("b", "ctx-b", "http://127.0.0.1:2/", "ns-b"));
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![a, b];
    input.context = Some("ctx-b".to_string());

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(loaded.selected_context.as_deref(), Some("ctx-b"));
    assert_eq!(loaded.config.default_namespace, "ns-b");
    assert_eq!(loaded.config.cluster_url.to_string(), "http://127.0.0.1:2/");
}

#[tokio::test]
async fn empty_explicit_context_falls_back_to_current_context() {
    let dir = TempDir::new();
    dir.write(
        "config",
        &document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a"),
    );
    let mut input = sources(&dir);
    input.context = Some(String::new());

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(loaded.selected_context.as_deref(), Some("ctx-a"));
}

#[tokio::test]
async fn nonexistent_explicit_context_fails() {
    let dir = TempDir::new();
    dir.write(
        "config",
        &document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a"),
    );
    let mut input = sources(&dir);
    input.context = Some("absent".to_string());

    let error = load(&input)
        .await
        .expect_err("absent explicit context fails");

    match error {
        BootstrapError::Kubeconfig(KubeconfigError::LoadContext(name)) => {
            assert_eq!(name, "absent");
        }
        other => panic!("expected LoadContext, got {other:?}"),
    }
}

#[tokio::test]
async fn relative_token_and_ca_paths_resolve_from_the_originating_file() {
    let dir = TempDir::new();
    let token = dir.write("token", "synthetic-relative");
    dir.write("ca.crt", TLS_TEST_CERT_PEM);
    let config = "apiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: https://127.0.0.1:1/\n    certificate-authority: ca.crt\nusers:\n- name: u-a\n  user:\n    tokenFile: token\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-a\n    user: u-a\n    namespace: ns-a\ncurrent-context: ctx-a\n";
    dir.write("config", config);

    let loaded = expect_loaded(load(&sources(&dir)).await);

    assert_eq!(
        loaded.config.auth_info.token_file.as_deref(),
        Some(token.to_str().unwrap())
    );
    assert!(
        loaded
            .config
            .root_cert
            .as_ref()
            .is_some_and(|bundle| !bundle.is_empty())
    );
    assert_eq!(loaded.config.root_cert_file, None);
    assert!(!loaded.config.accept_invalid_certs);
}

fn kubeconfig_with_ca(server: &str, ca_field: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: {server}\n    {ca_field}\nusers:\n- name: u-a\n  user:\n    token: synthetic-a\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-a\n    user: u-a\n    namespace: probe\ncurrent-context: ctx-a\n"
    )
}

fn expect_invalid_ca(error: BootstrapError, expected_empty: bool) {
    match error {
        BootstrapError::InvalidCaBundle(CaBundleError::Empty) => {
            assert!(expected_empty, "expected an invalid certificate, got empty");
        }
        BootstrapError::InvalidCaBundle(CaBundleError::Certificate(error)) => {
            assert!(!error.to_string().is_empty());
            assert!(
                !expected_empty,
                "expected an empty bundle, got an invalid certificate"
            );
        }
        other => panic!("expected an invalid CA bundle, got {other:?}"),
    }
}

#[tokio::test]
async fn empty_kubeconfig_ca_fails_on_load_even_for_http() {
    let dir = TempDir::new();
    dir.write("ca.crt", "");
    dir.write(
        "config",
        &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: ca.crt"),
    );

    let error = load(&sources(&dir))
        .await
        .expect_err("empty CA fails at load");

    expect_invalid_ca(error, true);
}

#[tokio::test]
async fn arbitrary_text_kubeconfig_ca_fails_on_load() {
    let dir = TempDir::new();
    dir.write("ca.crt", "not a PEM certificate");
    dir.write(
        "config",
        &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: ca.crt"),
    );

    let error = load(&sources(&dir))
        .await
        .expect_err("arbitrary-text CA fails at load");

    expect_invalid_ca(error, true);
}

#[tokio::test]
async fn invalid_der_pem_kubeconfig_ca_fails_on_load() {
    let dir = TempDir::new();
    dir.write("ca.crt", INVALID_DER_CERT_PEM);
    dir.write(
        "config",
        &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: ca.crt"),
    );

    let error = load(&sources(&dir))
        .await
        .expect_err("invalid DER PEM CA fails at load");

    expect_invalid_ca(error, false);
}

#[tokio::test]
async fn mixed_valid_invalid_der_kubeconfig_ca_fails_in_both_orders() {
    for contents in [
        format!("{TLS_TEST_CERT_PEM}\n{INVALID_DER_CERT_PEM}"),
        format!("{INVALID_DER_CERT_PEM}\n{TLS_TEST_CERT_PEM}"),
    ] {
        let dir = TempDir::new();
        dir.write("ca.crt", &contents);
        dir.write(
            "config",
            &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: ca.crt"),
        );

        let error = load(&sources(&dir))
            .await
            .expect_err("mixed valid/invalid DER CA fails at load");

        expect_invalid_ca(error, false);
    }
}

#[tokio::test]
async fn valid_kubeconfig_ca_contains_only_supplied_roots() {
    let dir = TempDir::new();
    dir.write("ca.crt", TLS_TEST_CERT_PEM);
    dir.write(
        "config",
        &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: ca.crt"),
    );

    let loaded = expect_loaded(load(&sources(&dir)).await);

    assert_eq!(
        loaded.config.root_cert,
        Some(vec![pem_der(TLS_TEST_CERT_PEM)])
    );
    assert_eq!(loaded.config.root_cert_file, None);
}

#[tokio::test]
async fn pem_comments_and_whitespace_are_preserved() {
    let dir = TempDir::new();
    let ca = format!("# synthetic comment\n\n{TLS_TEST_CERT_PEM}\n\n# trailing comment\n");
    dir.write("ca.crt", &ca);
    dir.write(
        "config",
        &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: ca.crt"),
    );

    let loaded = expect_loaded(load(&sources(&dir)).await);

    assert_eq!(
        loaded.config.root_cert,
        Some(vec![pem_der(TLS_TEST_CERT_PEM)])
    );
}

#[tokio::test]
async fn valid_inline_kubeconfig_ca_is_accepted() {
    let dir = TempDir::new();
    dir.write(
        "config",
        &kubeconfig_with_ca(
            "http://127.0.0.1:1/",
            &format!(
                "certificate-authority-data: {}",
                base64_text(TLS_TEST_CERT_PEM)
            ),
        ),
    );

    let loaded = expect_loaded(load(&sources(&dir)).await);

    assert_eq!(
        loaded.config.root_cert,
        Some(vec![pem_der(TLS_TEST_CERT_PEM)])
    );
}

#[tokio::test]
async fn invalid_inline_kubeconfig_ca_fails_on_load() {
    for (data, expected_empty) in [
        (base64_text("not a PEM certificate"), true),
        (base64_text(INVALID_DER_CERT_PEM), false),
        (String::new(), true),
    ] {
        let dir = TempDir::new();
        dir.write(
            "config",
            &kubeconfig_with_ca(
                "http://127.0.0.1:1/",
                &format!("certificate-authority-data: \"{data}\""),
            ),
        );

        let error = load(&sources(&dir))
            .await
            .expect_err("invalid inline CA fails at load");

        expect_invalid_ca(error, expected_empty);
    }
}

#[tokio::test]
async fn invalid_base64_kubeconfig_ca_data_fails_on_load() {
    let dir = TempDir::new();
    dir.write(
        "config",
        &kubeconfig_with_ca(
            "http://127.0.0.1:1/",
            "certificate-authority-data: \"!!!!\"",
        ),
    );

    let error = load(&sources(&dir))
        .await
        .expect_err("invalid outer base64 CA data fails at load");

    match error {
        BootstrapError::InvalidCaBundle(CaBundleError::Base64(error)) => {
            assert!(!error.to_string().is_empty());
        }
        other => panic!("expected an invalid base64 CA bundle, got {other:?}"),
    }
}

#[tokio::test]
async fn missing_kubeconfig_ca_file_fails_on_load() {
    let dir = TempDir::new();
    dir.write(
        "config",
        &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: missing.crt"),
    );

    let error = load(&sources(&dir))
        .await
        .expect_err("missing CA file fails at load");

    match error {
        BootstrapError::InvalidCaBundle(CaBundleError::Io(error)) => {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        }
        other => panic!("expected a CA file I/O error, got {other:?}"),
    }
}

#[tokio::test]
async fn invalid_der_pem_service_account_ca_fails_on_load() {
    let dir = TempDir::new();
    write_service_account(&dir);
    dir.write("sa-ca", INVALID_DER_CERT_PEM);
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();

    let error = load(&input)
        .await
        .expect_err("invalid DER PEM SA CA fails at load");

    expect_invalid_ca(error, false);
}

#[tokio::test]
async fn mixed_valid_invalid_der_service_account_ca_fails_in_both_orders() {
    for contents in [
        format!("{TLS_TEST_CERT_PEM}\n{INVALID_DER_CERT_PEM}"),
        format!("{INVALID_DER_CERT_PEM}\n{TLS_TEST_CERT_PEM}"),
    ] {
        let dir = TempDir::new();
        write_service_account(&dir);
        dir.write("sa-ca", &contents);
        let mut input = sources(&dir);
        input.kubeconfig_paths.clear();

        let error = load(&input)
            .await
            .expect_err("mixed valid/invalid DER SA CA fails at load");

        expect_invalid_ca(error, false);
    }
}

#[tokio::test]
async fn valid_cert_then_truncated_pem_kubeconfig_ca_fails_in_both_orders() {
    for contents in [
        format!("{TLS_TEST_CERT_PEM}\n{TRUNCATED_CERT_PEM}"),
        format!("{TRUNCATED_CERT_PEM}\n{TLS_TEST_CERT_PEM}"),
    ] {
        let dir = TempDir::new();
        dir.write("ca.crt", &contents);
        dir.write(
            "config",
            &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: ca.crt"),
        );

        let error = load(&sources(&dir))
            .await
            .expect_err("truncated PEM CA fails at load");

        // A trailing truncated block is silently dropped by native
        // `pem::parse_many`, so the strict raw-source parse catches it. When
        // the truncated block is first, native parsing already fails.
        match error {
            BootstrapError::InvalidCaBundle(CaBundleError::Pem(_))
            | BootstrapError::Kubeconfig(KubeconfigError::ParseCertificates(_)) => {}
            other => panic!("expected a malformed PEM rejection, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn valid_cert_then_truncated_pem_inline_kubeconfig_ca_fails_in_both_orders() {
    for contents in [
        format!("{TLS_TEST_CERT_PEM}\n{TRUNCATED_CERT_PEM}"),
        format!("{TRUNCATED_CERT_PEM}\n{TLS_TEST_CERT_PEM}"),
    ] {
        let dir = TempDir::new();
        dir.write(
            "config",
            &kubeconfig_with_ca(
                "http://127.0.0.1:1/",
                &format!("certificate-authority-data: \"{}\"", base64_text(&contents)),
            ),
        );

        let error = load(&sources(&dir))
            .await
            .expect_err("truncated inline PEM CA fails at load");

        match error {
            BootstrapError::InvalidCaBundle(CaBundleError::Pem(_))
            | BootstrapError::Kubeconfig(KubeconfigError::ParseCertificates(_)) => {}
            other => panic!("expected a malformed PEM rejection, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn valid_cert_then_truncated_pem_service_account_ca_fails_in_both_orders() {
    for contents in [
        format!("{TLS_TEST_CERT_PEM}\n{TRUNCATED_CERT_PEM}"),
        format!("{TRUNCATED_CERT_PEM}\n{TLS_TEST_CERT_PEM}"),
    ] {
        let dir = TempDir::new();
        write_service_account(&dir);
        dir.write("sa-ca", &contents);
        let mut input = sources(&dir);
        input.kubeconfig_paths.clear();

        let error = load(&input)
            .await
            .expect_err("truncated SA PEM CA fails at load");

        match error {
            BootstrapError::ServiceAccountCa {
                source: ServiceAccountCaError::Pem(_),
                ..
            } => {}
            other => panic!("expected a strict SA PEM failure, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn invalid_base64_pem_kubeconfig_ca_fails_in_both_orders() {
    for contents in [
        format!("{TLS_TEST_CERT_PEM}\n{INVALID_BASE64_CERT_PEM}"),
        format!("{INVALID_BASE64_CERT_PEM}\n{TLS_TEST_CERT_PEM}"),
    ] {
        let dir = TempDir::new();
        dir.write("ca.crt", &contents);
        dir.write(
            "config",
            &kubeconfig_with_ca("http://127.0.0.1:1/", "certificate-authority: ca.crt"),
        );

        let error = load(&sources(&dir))
            .await
            .expect_err("invalid-base64 PEM CA fails at load");

        match error {
            BootstrapError::InvalidCaBundle(CaBundleError::Pem(_))
            | BootstrapError::Kubeconfig(KubeconfigError::ParseCertificates(_)) => {}
            other => panic!("expected a malformed PEM rejection, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn invalid_base64_pem_inline_kubeconfig_ca_fails_in_both_orders() {
    for contents in [
        format!("{TLS_TEST_CERT_PEM}\n{INVALID_BASE64_CERT_PEM}"),
        format!("{INVALID_BASE64_CERT_PEM}\n{TLS_TEST_CERT_PEM}"),
    ] {
        let dir = TempDir::new();
        dir.write(
            "config",
            &kubeconfig_with_ca(
                "http://127.0.0.1:1/",
                &format!("certificate-authority-data: \"{}\"", base64_text(&contents)),
            ),
        );

        let error = load(&sources(&dir))
            .await
            .expect_err("invalid-base64 inline PEM CA fails at load");

        match error {
            BootstrapError::InvalidCaBundle(CaBundleError::Pem(_))
            | BootstrapError::Kubeconfig(KubeconfigError::ParseCertificates(_)) => {}
            other => panic!("expected a malformed PEM rejection, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn invalid_base64_pem_service_account_ca_fails() {
    let dir = TempDir::new();
    write_service_account(&dir);
    dir.write("sa-ca", INVALID_BASE64_CERT_PEM);
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();

    let error = load(&input)
        .await
        .expect_err("invalid-base64 SA PEM CA fails at load");

    match error {
        BootstrapError::ServiceAccountCa {
            source: ServiceAccountCaError::Pem(_),
            ..
        } => {}
        other => panic!("expected a strict SA PEM failure, got {other:?}"),
    }
}

#[tokio::test]
async fn valid_service_account_ca_contains_only_supplied_roots() {
    let dir = TempDir::new();
    write_service_account(&dir);
    dir.write("sa-ca", TLS_TEST_CERT_PEM);
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(
        loaded.config.root_cert,
        Some(vec![pem_der(TLS_TEST_CERT_PEM)])
    );
    assert_eq!(loaded.config.root_cert_file, None);
}

#[tokio::test]
async fn service_account_endpoint_uses_host_port_and_brackets_ipv6() {
    for (host, port, expected) in [
        (
            Some("127.0.0.1".to_string()),
            Some(6443u16),
            "https://127.0.0.1:6443/",
        ),
        (
            Some("::1".to_string()),
            Some(6443u16),
            "https://[::1]:6443/",
        ),
        (
            Some("[::1]".to_string()),
            Some(6443u16),
            "https://[::1]:6443/",
        ),
        (
            Some("127.0.0.1".to_string()),
            None,
            "https://kubernetes.default.svc/",
        ),
        (None, Some(6443u16), "https://kubernetes.default.svc/"),
        (None, None, "https://kubernetes.default.svc/"),
    ] {
        let dir = TempDir::new();
        let mut input = sources(&dir);
        input.kubeconfig_paths.clear();
        input.host = host;
        input.port = port;

        let loaded = expect_loaded(load(&input).await);

        assert_eq!(loaded.selected_context, None);
        assert_eq!(loaded.config.cluster_url.to_string(), expected);
    }
}

#[tokio::test]
async fn provider_namespace_is_independent_and_preserves_raw_values() {
    assert_eq!(
        resolve_provider_namespace(Some(" ns "), Some("pod-ns")),
        " ns "
    );
    assert_eq!(
        resolve_provider_namespace(Some(" \t"), Some("pod-ns")),
        "pod-ns"
    );
    assert_eq!(
        resolve_provider_namespace(Some(""), Some("pod-ns")),
        "pod-ns"
    );
    assert_eq!(resolve_provider_namespace(Some("   "), None), "default");
    assert_eq!(resolve_provider_namespace(None, Some("pod-ns")), "pod-ns");
    assert_eq!(resolve_provider_namespace(None, None), "default");
    // Java Character.isWhitespace includes U+001C but not U+00A0.
    assert_eq!(
        resolve_provider_namespace(Some("\u{001C}"), Some("pod")),
        "pod"
    );
    assert_eq!(
        resolve_provider_namespace(Some("\u{00A0}"), Some("pod")),
        "\u{00A0}"
    );
}

#[tokio::test]
async fn loader_reevaluates_source_kind_on_each_call() {
    let dir = TempDir::new();
    write_service_account(&dir);
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![dir.path().join("config")];

    let first = expect_loaded(load(&input).await);
    assert_eq!(first.selected_context, None);

    dir.write(
        "config",
        &document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a"),
    );
    let second = expect_loaded(load(&input).await);
    assert_eq!(second.selected_context.as_deref(), Some("ctx-a"));

    fs::remove_file(dir.path().join("config")).expect("remove kubeconfig");
    let third = expect_loaded(load(&input).await);
    assert_eq!(third.selected_context, None);
}

fn get_request(path: &str) -> hyper::Request<Vec<u8>> {
    hyper::Request::get(path)
        .body(Vec::new())
        .expect("GET request")
}

fn authorization_header(header: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(header).ok()?;
    for line in text.split("\r\n") {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("authorization")
        {
            return Some(value.trim().to_string());
        }
    }
    None
}

#[tokio::test]
async fn empty_service_account_token_sends_no_authorization() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let headers = Arc::new(Mutex::new(Vec::new()));
    let (addr, handle) =
        start_tls_server_with_headers(Arc::clone(&accepted), Some(Arc::clone(&headers))).await;
    let dir = TempDir::new();
    dir.write("sa-token", "");
    dir.write("sa-ca", TLS_TEST_CERT_PEM);
    dir.write("sa-namespace", "ns-sa\n");
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();
    input.host = Some("127.0.0.1".to_string());
    input.port = Some(addr.port());

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(loaded.selected_context, None);
    assert_eq!(loaded.config.auth_info.token_file, None);

    let client = SharedTokenClient::for_management(loaded.config).expect("management client");
    client
        .client()
        .request_text(get_request("/version"))
        .await
        .expect("request succeeds without credentials");

    {
        let headers = headers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(headers.len(), 1);
        assert_eq!(authorization_header(&headers[0]), None);
    }

    handle.abort();
    let _ = handle.await;
}

#[tokio::test]
async fn nonempty_service_account_token_is_sent_unchanged() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let headers = Arc::new(Mutex::new(Vec::new()));
    let (addr, handle) =
        start_tls_server_with_headers(Arc::clone(&accepted), Some(Arc::clone(&headers))).await;
    let dir = TempDir::new();
    dir.write("sa-token", "synthetic-sa");
    dir.write("sa-ca", TLS_TEST_CERT_PEM);
    dir.write("sa-namespace", "ns-sa\n");
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();
    input.host = Some("127.0.0.1".to_string());
    input.port = Some(addr.port());

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(
        loaded.config.auth_info.token_file.as_deref(),
        Some(dir.path().join("sa-token").to_str().unwrap())
    );

    let client = SharedTokenClient::for_management(loaded.config).expect("management client");
    client
        .client()
        .request_text(get_request("/version"))
        .await
        .expect("request with service-account token succeeds");

    {
        let headers = headers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(headers.len(), 1);
        assert_eq!(
            authorization_header(&headers[0]).as_deref(),
            Some("Bearer synthetic-sa")
        );
    }

    handle.abort();
    let _ = handle.await;
}

#[tokio::test]
async fn loaded_kubeconfig_token_reaches_loopback_http() {
    let fixture = Fixture::start().await;
    fixture.set_reply("/version", Reply::Json(200, json!({"ok": true})));
    let dir = TempDir::new();
    dir.write(
        "config",
        &document("a", "ctx-a", &format!("http://{}/", fixture.addr), "probe"),
    );

    let loaded = expect_loaded(load(&sources(&dir)).await);
    let client = SharedTokenClient::for_management(loaded.config).expect("management client");
    let text = client
        .client()
        .request_text(get_request("/version"))
        .await
        .expect("request reaches loopback fixture");

    assert_eq!(text, r#"{"ok":true}"#);
    let requests = fixture.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Bearer synthetic-a")
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn loaded_kubeconfig_trusted_ca_reaches_loopback_https() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let (addr, handle) = start_tls_server(Arc::clone(&accepted)).await;
    let dir = TempDir::new();
    dir.write("ca.crt", TLS_TEST_CERT_PEM);
    let config = format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: https://{addr}/\n    certificate-authority: ca.crt\nusers:\n- name: u-a\n  user:\n    token: synthetic-a\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-a\n    user: u-a\n    namespace: probe\ncurrent-context: ctx-a\n"
    );
    dir.write("config", &config);

    let loaded = expect_loaded(load(&sources(&dir)).await);
    let client = SharedTokenClient::for_management(loaded.config).expect("management client");
    let text = client
        .client()
        .request_text(get_request("/version"))
        .await
        .expect("trusted CA request succeeds");

    assert_eq!(text, "{}");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    handle.abort();
    let _ = handle.await;
}

#[tokio::test]
async fn loaded_kubeconfig_untrusted_ca_fails() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let (addr, handle) = start_tls_server(Arc::clone(&accepted)).await;
    let dir = TempDir::new();
    let config = format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: https://{addr}/\nusers:\n- name: u-a\n  user:\n    token: synthetic-a\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-a\n    user: u-a\n    namespace: probe\ncurrent-context: ctx-a\n"
    );
    dir.write("config", &config);

    let loaded = expect_loaded(load(&sources(&dir)).await);
    let client = SharedTokenClient::for_management(loaded.config).expect("management client");
    client
        .client()
        .request_text(get_request("/version"))
        .await
        .expect_err("self-signed server is not trusted");

    handle.abort();
    let _ = handle.await;
}

#[tokio::test]
async fn malformed_kubeconfig_ca_fails_on_load() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    dir.write("ca.crt", "not a PEM certificate");
    dir.write(
        "config",
        &kubeconfig_with_ca(
            &format!("http://{}/", fixture.addr),
            "certificate-authority: ca.crt",
        ),
    );

    // An HTTP endpoint would never expose a TLS trust failure. D28 requires the
    // invalid supplied bundle to fail during load instead.
    let error = load(&sources(&dir))
        .await
        .expect_err("malformed CA must fail during load");

    expect_invalid_ca(error, true);
    assert!(fixture.requests().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn invalid_selected_context_makes_no_request() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    dir.write(
        "config",
        &format!(
            "apiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: http://{}/\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-a\ncurrent-context: absent\n",
            fixture.addr
        ),
    );

    let error = load(&sources(&dir))
        .await
        .expect_err("invalid selection fails");

    assert!(
        matches!(
            error,
            BootstrapError::Kubeconfig(KubeconfigError::LoadContext(_))
        ),
        "{error:?}"
    );
    assert!(fixture.requests().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn service_account_token_file_is_used_for_fallback_client() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let (addr, handle) = start_tls_server(Arc::clone(&accepted)).await;
    let dir = TempDir::new();
    write_service_account(&dir);
    dir.write("sa-ca", TLS_TEST_CERT_PEM);
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();
    input.host = Some("127.0.0.1".to_string());
    input.port = Some(addr.port());

    let loaded = expect_loaded(load(&input).await);

    assert_eq!(loaded.selected_context, None);
    assert_eq!(
        loaded.config.auth_info.token_file.as_deref(),
        Some(dir.path().join("sa-token").to_str().unwrap())
    );
    assert_eq!(loaded.config.root_cert_file, None);
    assert!(
        loaded
            .config
            .root_cert
            .as_ref()
            .is_some_and(|bundle| !bundle.is_empty())
    );
    assert_eq!(loaded.config.default_namespace, "ns-sa");

    let client = SharedTokenClient::for_management(loaded.config).expect("management client");
    let text = client
        .client()
        .request_text(get_request("/version"))
        .await
        .expect("service-account CA is trusted");

    assert_eq!(text, "{}");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    handle.abort();
    let _ = handle.await;
}

#[tokio::test]
async fn service_account_ca_is_a_load_time_snapshot() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let (addr, handle) = start_tls_server(Arc::clone(&accepted)).await;
    let dir = TempDir::new();
    write_service_account(&dir);
    dir.write("sa-ca", TLS_TEST_CERT_PEM);
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();
    input.host = Some("127.0.0.1".to_string());
    input.port = Some(addr.port());

    let loaded = expect_loaded(load(&input).await);
    let snapshot = loaded.config.root_cert.clone();
    assert!(snapshot.as_ref().is_some_and(|bundle| !bundle.is_empty()));
    assert_eq!(loaded.config.root_cert_file, None);

    // Replacing the file after load must not mutate the loaded trust snapshot.
    dir.write("sa-ca", "not a PEM certificate");
    assert_eq!(loaded.config.root_cert, snapshot);

    let client = SharedTokenClient::for_management(loaded.config).expect("management client");
    let text = client
        .client()
        .request_text(get_request("/version"))
        .await
        .expect("loaded CA snapshot still trusts the server");

    assert_eq!(text, "{}");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    handle.abort();
    let _ = handle.await;
}

// The two strict SA-CA rejection cases below encode the approved D28
// explicit-CA-only/fail-invalid policy. They are not claimed to match Java,
// whose explicit CA augments the default trust store.
#[tokio::test]
async fn empty_service_account_ca_fails_before_http() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    write_service_account(&dir);
    dir.write("sa-ca", "");
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();

    let error = load(&input).await.expect_err("empty CA fails");

    match error {
        BootstrapError::ServiceAccountCa { path, source } => {
            assert_eq!(path, dir.path().join("sa-ca"));
            assert!(
                matches!(
                    source,
                    crate::kubernetes_bootstrap::ServiceAccountCaError::Pem(
                        tokio_rustls::rustls::pki_types::pem::Error::NoItemsFound
                    )
                ),
                "{source:?}"
            );
        }
        other => panic!("expected a typed CA error, got {other:?}"),
    }
    assert!(fixture.requests().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn malformed_service_account_ca_fails_before_http() {
    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    write_service_account(&dir);
    dir.write("sa-ca", "not a PEM certificate");
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();

    let error = load(&input).await.expect_err("malformed CA fails");

    match error {
        BootstrapError::ServiceAccountCa { path, source } => {
            assert_eq!(path, dir.path().join("sa-ca"));
            assert!(
                matches!(
                    source,
                    crate::kubernetes_bootstrap::ServiceAccountCaError::Pem(_)
                ),
                "{source:?}"
            );
        }
        other => panic!("expected a typed CA error, got {other:?}"),
    }
    assert!(fixture.requests().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn invalid_service_account_host_is_a_typed_endpoint_error() {
    let dir = TempDir::new();
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();
    input.host = Some("bad host".to_string());
    input.port = Some(6443);

    let error = load(&input).await.expect_err("invalid host fails");

    match error {
        BootstrapError::ServiceAccountEndpoint(error) => {
            assert!(!error.to_string().is_empty());
        }
        other => panic!("expected a typed endpoint error, got {other:?}"),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn unreadable_service_account_ca_is_a_typed_read_error() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::start().await;
    let dir = TempDir::new();
    write_service_account(&dir);
    let ca = dir.write("sa-ca", TLS_TEST_CERT_PEM);
    fs::set_permissions(&ca, fs::Permissions::from_mode(0o000)).expect("make CA unreadable");
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();

    let error = load(&input).await.expect_err("unreadable CA fails");

    match error {
        BootstrapError::ServiceAccountCa {
            path,
            source: crate::kubernetes_bootstrap::ServiceAccountCaError::Read(error),
        } => {
            assert_eq!(path, ca);
            assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        }
        other => panic!("expected a typed CA read error, got {other:?}"),
    }
    assert!(fixture.requests().is_empty());
    fixture.shutdown().await;
}

fn utf16_bytes(text: &str, little_endian: bool) -> Vec<u8> {
    let mut bytes = if little_endian {
        vec![0xFF, 0xFE]
    } else {
        vec![0xFE, 0xFF]
    };
    for unit in text.encode_utf16() {
        let encoded = if little_endian {
            unit.to_le_bytes()
        } else {
            unit.to_be_bytes()
        };
        bytes.extend_from_slice(&encoded);
    }
    bytes
}

fn relative_reference_config() -> &'static str {
    "apiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: https://127.0.0.1:1/\n    certificate-authority: ca.crt\nusers:\n- name: u-a\n  user:\n    tokenFile: token\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-a\n    user: u-a\ncurrent-context: ctx-a\n"
}

#[test]
fn captured_snapshot_keeps_relative_paths_after_source_replacement() {
    let dir = TempDir::new();
    let token = dir.write("token", "synthetic-relative");
    let ca = dir.write("ca.crt", TLS_TEST_CERT_PEM);
    let config = dir.write("config", relative_reference_config());
    let captured = fs::read(&config).expect("capture kubeconfig bytes");

    dir.write(
        "config",
        &document("b", "ctx-b", "http://127.0.0.1:2/", "ns-b"),
    );

    let parsed =
        parse_kubeconfig_snapshot(&captured, &config).expect("captured snapshot still parses");
    assert_eq!(parsed.current_context.as_deref(), Some("ctx-a"));
    let auth = parsed.auth_infos[0]
        .auth_info
        .as_ref()
        .expect("auth info exists");
    assert_eq!(auth.token_file.as_deref(), token.to_str());
    let cluster = parsed.clusters[0].cluster.as_ref().expect("cluster exists");
    assert_eq!(cluster.certificate_authority.as_deref(), ca.to_str());
}

#[test]
fn captured_snapshot_survives_odd_length_utf16_replacement() {
    let dir = TempDir::new();
    let config = dir.write(
        "config",
        &document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a"),
    );
    let captured = fs::read(&config).expect("capture valid kubeconfig bytes");

    // This is the original panic interleaving: a second read of the path would
    // see an odd-length UTF-16 BOM and native `read_path` would index past the
    // final chunk. The captured snapshot must remain the original document.
    dir.write_bytes("config", &[0xFF, 0xFE, 0x41]);

    let parsed =
        parse_kubeconfig_snapshot(&captured, &config).expect("captured snapshot still parses");
    assert_eq!(parsed.current_context.as_deref(), Some("ctx-a"));
    let cluster = parsed.clusters[0].cluster.as_ref().expect("cluster exists");
    assert_eq!(cluster.server.as_deref(), Some("http://127.0.0.1:1/"));
}

#[test]
fn captured_snapshot_parses_after_source_removal() {
    let dir = TempDir::new();
    let token = dir.write("token", "synthetic-relative");
    let ca = dir.write("ca.crt", TLS_TEST_CERT_PEM);
    let config = dir.write("config", relative_reference_config());
    let captured = fs::read(&config).expect("capture kubeconfig bytes");

    fs::remove_file(&config).expect("remove kubeconfig source");

    let parsed = parse_kubeconfig_snapshot(&captured, &config).expect("captured snapshot parses");
    assert_eq!(parsed.current_context.as_deref(), Some("ctx-a"));
    let auth = parsed.auth_infos[0]
        .auth_info
        .as_ref()
        .expect("auth info exists");
    assert_eq!(auth.token_file.as_deref(), token.to_str());
    let cluster = parsed.clusters[0].cluster.as_ref().expect("cluster exists");
    assert_eq!(cluster.certificate_authority.as_deref(), ca.to_str());
}

#[test]
fn captured_snapshot_accepts_utf8_and_utf16_encodings() {
    let dir = TempDir::new();
    let path = dir.path().join("config");
    let text = document("a", "ctx-a", "http://127.0.0.1:1/", "ns-a");
    let mut utf8_bom = vec![0xEF, 0xBB, 0xBF];
    utf8_bom.extend_from_slice(text.as_bytes());

    for (label, bytes) in [
        ("utf-8", text.as_bytes().to_vec()),
        ("utf-8-bom", utf8_bom),
        ("utf-16-le", utf16_bytes(&text, true)),
        ("utf-16-be", utf16_bytes(&text, false)),
    ] {
        let parsed = parse_kubeconfig_snapshot(&bytes, &path)
            .unwrap_or_else(|error| panic!("{label}: {error:?}"));
        assert_eq!(parsed.current_context.as_deref(), Some("ctx-a"), "{label}");
        let cluster = parsed.clusters[0].cluster.as_ref().expect("cluster exists");
        assert_eq!(
            cluster.server.as_deref(),
            Some("http://127.0.0.1:1/"),
            "{label}"
        );
    }
}

#[test]
fn malformed_encoding_snapshots_are_path_bearing_errors() {
    let dir = TempDir::new();
    let path = dir.path().join("config");

    for (label, bytes) in [
        ("invalid-utf8", vec![0xC3, 0x28]),
        ("invalid-utf8-bom", vec![0xEF, 0xBB, 0xBF, 0xC3, 0x28]),
        ("odd-utf16-le", vec![0xFF, 0xFE, 0x41]),
        ("odd-utf16-be", vec![0xFE, 0xFF, 0x41]),
        ("invalid-utf16-le", vec![0xFF, 0xFE, 0x00, 0xD8]),
    ] {
        let error =
            parse_kubeconfig_snapshot(&bytes, &path).expect_err("malformed encoding is rejected");
        match error {
            BootstrapError::Kubeconfig(KubeconfigError::ReadConfig(_, failed)) => {
                assert_eq!(failed.as_path(), path.as_path(), "{label}");
            }
            other => panic!("{label}: expected ReadConfig, got {other:?}"),
        }
    }
}

#[test]
fn whitespace_and_bom_only_snapshots_preserve_selection_rules() {
    let dir = TempDir::new();
    let path = dir.path().join("config");

    let error =
        parse_kubeconfig_snapshot(b" \n\t", &path).expect_err("plain UTF-8 whitespace fails");
    match error {
        BootstrapError::WhitespaceOnlyKubeconfig(failed) => assert_eq!(failed, path),
        other => panic!("expected whitespace-only classification, got {other:?}"),
    }

    let parsed =
        parse_kubeconfig_snapshot(&[0xEF, 0xBB, 0xBF], &path).expect("BOM-only snapshot parses");
    assert_eq!(parsed.current_context, None);
}

#[test]
fn snapshot_rebases_relative_paths_and_leaves_bare_and_absolute_paths() {
    let dir = TempDir::new();
    let path = dir.path().join("config");
    let text = "apiVersion: v1\nkind: Config\nclusters:\n- name: c-rel\n  cluster:\n    server: https://127.0.0.1:1/\n    certificate-authority: ca.crt\n- name: c-abs\n  cluster:\n    server: https://127.0.0.1:2/\n    certificate-authority: /abs/ca.crt\nusers:\n- name: u-rel\n  user:\n    client-certificate: client.crt\n    client-key: client.key\n    tokenFile: token\n    exec:\n      command: bin/plugin\n      apiVersion: client.authentication.k8s.io/v1beta1\n- name: u-abs\n  user:\n    tokenFile: /abs/token\n    exec:\n      command: aws\n      apiVersion: client.authentication.k8s.io/v1beta1\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-rel\n    user: u-rel\ncurrent-context: ctx-a\n";

    let parsed = parse_kubeconfig_snapshot(text.as_bytes(), &path).expect("snapshot parses");

    let relative_cluster = parsed
        .clusters
        .iter()
        .find(|named| named.name == "c-rel")
        .and_then(|named| named.cluster.as_ref())
        .expect("relative cluster exists");
    assert_eq!(
        relative_cluster.certificate_authority.as_deref(),
        dir.path().join("ca.crt").to_str()
    );

    let absolute_cluster = parsed
        .clusters
        .iter()
        .find(|named| named.name == "c-abs")
        .and_then(|named| named.cluster.as_ref())
        .expect("absolute cluster exists");
    assert_eq!(
        absolute_cluster.certificate_authority.as_deref(),
        Some("/abs/ca.crt")
    );

    let relative_auth = parsed
        .auth_infos
        .iter()
        .find(|named| named.name == "u-rel")
        .and_then(|named| named.auth_info.as_ref())
        .expect("relative auth info exists");
    assert_eq!(
        relative_auth.client_certificate.as_deref(),
        dir.path().join("client.crt").to_str()
    );
    assert_eq!(
        relative_auth.client_key.as_deref(),
        dir.path().join("client.key").to_str()
    );
    assert_eq!(
        relative_auth.token_file.as_deref(),
        dir.path().join("token").to_str()
    );
    assert_eq!(
        relative_auth
            .exec
            .as_ref()
            .expect("relative exec exists")
            .command
            .as_deref(),
        dir.path().join("bin/plugin").to_str()
    );

    let absolute_auth = parsed
        .auth_infos
        .iter()
        .find(|named| named.name == "u-abs")
        .and_then(|named| named.auth_info.as_ref())
        .expect("absolute auth info exists");
    assert_eq!(absolute_auth.token_file.as_deref(), Some("/abs/token"));
    assert_eq!(
        absolute_auth
            .exec
            .as_ref()
            .expect("absolute exec exists")
            .command
            .as_deref(),
        Some("aws")
    );
}

#[test]
fn snapshot_keeps_first_document_values_across_multi_document_yaml() {
    let dir = TempDir::new();
    let path = dir.path().join("config");
    let text = "apiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: https://first/\nusers:\n- name: u-a\n  user:\n    token: first\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-a\n    user: u-a\ncurrent-context: ctx-a\n---\napiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: https://second/\n- name: c-b\n  cluster:\n    server: https://extra/\ncurrent-context: ctx-b\n";

    let parsed =
        parse_kubeconfig_snapshot(text.as_bytes(), &path).expect("multi-document snapshot parses");

    assert_eq!(parsed.current_context.as_deref(), Some("ctx-a"));
    assert_eq!(parsed.clusters.len(), 2);
    let first = parsed
        .clusters
        .iter()
        .find(|named| named.name == "c-a")
        .and_then(|named| named.cluster.as_ref())
        .expect("first cluster exists");
    assert_eq!(first.server.as_deref(), Some("https://first/"));
    let extra = parsed
        .clusters
        .iter()
        .find(|named| named.name == "c-b")
        .and_then(|named| named.cluster.as_ref())
        .expect("second-document cluster exists");
    assert_eq!(extra.server.as_deref(), Some("https://extra/"));
}

fn kubeconfig_with_auth(user: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: http://127.0.0.1:1/\nusers:\n- name: u\n  user:\n{user}contexts:\n- name: ctx\n  context:\n    cluster: c\n    user: u\n    namespace: probe\ncurrent-context: ctx\n"
    )
}

fn exec_user_yaml(prefix: &str, script: &Path, count: &Path, response: &Path) -> String {
    let quoted = |path: &Path| {
        serde_json::to_string(&path.to_string_lossy()).expect("quote synthetic exec path")
    };
    format!(
        "{prefix}    exec:\n      apiVersion: client.authentication.k8s.io/v1beta1\n      command: /bin/sh\n      args:\n      - {}\n      - {}\n      - {}\n      interactiveMode: Never\n",
        quoted(script),
        quoted(count),
        quoted(response),
    )
}

fn kubeconfig_with_missing_cluster(user: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters: []\nusers:\n- name: u\n  user:\n{user}contexts:\n- name: ctx\n  context:\n    cluster: absent-cluster\n    user: u\ncurrent-context: ctx\n"
    )
}

fn kubeconfig_with_broken_tls_paths(user: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: https://127.0.0.1:1/\n    certificate-authority: missing-ca.pem\nusers:\n- name: u\n  user:\n{user}    client-certificate: missing-client.crt\n    client-key: missing-client.key\ncontexts:\n- name: ctx\n  context:\n    cluster: c\n    user: u\ncurrent-context: ctx\n"
    )
}

fn two_context_kubeconfig(token_a: &str, token_b: &str, current: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c-a\n  cluster:\n    server: http://127.0.0.1:1/\n- name: c-b\n  cluster:\n    server: http://127.0.0.1:2/\nusers:\n- name: u-a\n  user:\n    token: {token_a}\n- name: u-b\n  user:\n    token: {token_b}\ncontexts:\n- name: ctx-a\n  context:\n    cluster: c-a\n    user: u-a\n- name: ctx-b\n  context:\n    cluster: c-b\n    user: u-b\ncurrent-context: {current}\n"
    )
}

fn kubeconfig_with_named_context(context: &str, token: &str) -> String {
    format!(
        "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: http://127.0.0.1:1/\nusers:\n- name: u\n  user:\n    token: {token}\ncontexts:\n- name: {context}\n  context:\n    cluster: c\n    user: u\ncurrent-context: {context}\n"
    )
}

fn parsed_auth(yaml: &str) -> AuthInfo {
    let config = Kubeconfig::from_yaml(yaml).expect("parse kubeconfig");
    config.auth_infos[0]
        .auth_info
        .clone()
        .expect("auth info exists")
}

fn assert_token(credential: &SourceCredential, expected: &[u8]) {
    match credential {
        SourceCredential::Token(bytes) => assert_eq!(bytes, expected),
        other => panic!("expected token, got {other:?}"),
    }
}

#[test]
fn inline_token_is_extracted_and_token_file_is_ignored() {
    let yaml = kubeconfig_with_auth("    token: synthetic-inline\n    tokenFile: ignored-token\n");
    let config = Kubeconfig::from_yaml(&yaml).expect("parse kubeconfig");

    let credential =
        extract_kubeconfig_credential(&config, "ctx").expect("inline token extraction");

    assert_token(&credential, b"synthetic-inline");
}

#[test]
fn token_file_only_is_ignored_without_reading_it() {
    let yaml = kubeconfig_with_auth("    tokenFile: missing-token\n");
    let config = Kubeconfig::from_yaml(&yaml).expect("parse kubeconfig");

    let credential = extract_kubeconfig_credential(&config, "ctx").expect("tokenFile is ignored");

    assert_eq!(credential, SourceCredential::Empty);
}

#[test]
fn nonempty_inline_token_suppresses_auth_provider() {
    let yaml = kubeconfig_with_auth(
        "    token: synthetic-inline\n    auth-provider:\n      name: gcp\n      config:\n        access-token: synthetic-provider\n",
    );
    let config = Kubeconfig::from_yaml(&yaml).expect("parse kubeconfig");

    let credential = extract_kubeconfig_credential(&config, "ctx").expect("inline token wins");

    assert_token(&credential, b"synthetic-inline");
}

#[test]
fn unresolved_exec_remains_explicitly_unsupported() {
    let yaml = kubeconfig_with_auth(
        "    token: synthetic-inline\n    exec:\n      apiVersion: client.authentication.k8s.io/v1beta1\n      command: /bin/false\n      interactiveMode: Never\n",
    );
    let config = Kubeconfig::from_yaml(&yaml).expect("parse kubeconfig");

    let credential = extract_kubeconfig_credential(&config, "ctx")
        .expect("pure extraction sees unresolved exec");

    assert_eq!(
        credential,
        SourceCredential::Unsupported(UnsupportedCredential::Exec)
    );
}

#[test]
fn empty_inline_token_with_auth_provider_is_explicitly_unsupported() {
    let yaml = kubeconfig_with_auth(
        "    auth-provider:\n      name: gcp\n      config:\n        access-token: synthetic-provider\n",
    );
    let config = Kubeconfig::from_yaml(&yaml).expect("parse kubeconfig");

    let credential = extract_kubeconfig_credential(&config, "ctx")
        .expect("auth-provider is a typed unsupported path");

    assert_eq!(
        credential,
        SourceCredential::Unsupported(UnsupportedCredential::AuthProvider)
    );
}

#[tokio::test]
async fn resolve_selected_exec_replaces_inline_token_and_clears_exec() {
    let dir = TempDir::new();
    let script = dir.write("exec.sh", "printf x >> \"$1\"\ncat \"$2\"\n");
    let count = dir.path().join("count");
    let response = dir.write(
        "response",
        r#"{"apiVersion":"client.authentication.k8s.io/v1beta1","status":{"token":"synthetic-exec"}}"#,
    );
    let yaml = kubeconfig_with_auth(&exec_user_yaml(
        "    token: synthetic-inline\n",
        &script,
        &count,
        &response,
    ));
    let mut auth = parsed_auth(&yaml);

    resolve_selected_exec(&mut auth)
        .await
        .expect("exec resolves into local AuthInfo");

    assert_eq!(
        credential_from_auth_info(&auth),
        SourceCredential::Token(b"synthetic-exec".to_vec())
    );
    assert!(auth.exec.is_none());
    assert!(auth.auth_provider.is_none());
    assert_eq!(fs::read(&count).expect("execution counter"), b"x");
}

#[tokio::test]
async fn resolve_selected_exec_empty_token_clears_inline_fallback() {
    let dir = TempDir::new();
    let script = dir.write("exec.sh", "printf x >> \"$1\"\ncat \"$2\"\n");
    let count = dir.path().join("count");
    let response = dir.write(
        "response",
        r#"{"apiVersion":"client.authentication.k8s.io/v1beta1","status":{"token":""}}"#,
    );
    let yaml = kubeconfig_with_auth(&exec_user_yaml(
        "    token: synthetic-inline\n",
        &script,
        &count,
        &response,
    ));
    let mut auth = parsed_auth(&yaml);

    resolve_selected_exec(&mut auth)
        .await
        .expect("empty exec token resolves");

    assert_eq!(credential_from_auth_info(&auth), SourceCredential::Empty);
    assert!(auth.exec.is_none());
}

#[tokio::test]
async fn resolve_selected_exec_certificate_preserves_inline_fallback_and_encodes_data() {
    let dir = TempDir::new();
    let script = dir.write("exec.sh", "printf x >> \"$1\"\ncat \"$2\"\n");
    let count = dir.path().join("count");
    let response = dir.write(
        "response",
        r#"{"apiVersion":"client.authentication.k8s.io/v1beta1","status":{"clientCertificateData":"synthetic-cert","clientKeyData":"synthetic-key"}}"#,
    );
    let yaml = kubeconfig_with_auth(&exec_user_yaml(
        "    token: synthetic-inline\n",
        &script,
        &count,
        &response,
    ));
    let mut auth = parsed_auth(&yaml);

    resolve_selected_exec(&mut auth)
        .await
        .expect("certificate-only exec resolves");

    assert_eq!(
        credential_from_auth_info(&auth),
        SourceCredential::Token(b"synthetic-inline".to_vec())
    );
    assert_eq!(
        auth.client_certificate_data.as_deref(),
        Some(base64_text("synthetic-cert").as_str())
    );
    assert_eq!(
        auth.client_key_data
            .as_ref()
            .expect("client key data")
            .expose_secret(),
        base64_text("synthetic-key")
    );
    assert!(auth.exec.is_none());
}

#[tokio::test]
async fn provider_branch_skips_exec_and_remains_unsupported() {
    let dir = TempDir::new();
    let script = dir.write("exec.sh", "printf x >> \"$1\"\ncat \"$2\"\n");
    let count = dir.path().join("count");
    let response = dir.write(
        "response",
        r#"{"apiVersion":"client.authentication.k8s.io/v1beta1","status":{"token":"synthetic-exec"}}"#,
    );
    let yaml = kubeconfig_with_auth(&exec_user_yaml(
        "    auth-provider:\n      name: gcp\n      config:\n        access-token: synthetic-provider\n",
        &script,
        &count,
        &response,
    ));
    let mut auth = parsed_auth(&yaml);

    resolve_selected_exec(&mut auth)
        .await
        .expect("provider branch does not execute");

    assert_eq!(
        credential_from_auth_info(&auth),
        SourceCredential::Unsupported(UnsupportedCredential::AuthProvider)
    );
    assert!(auth.exec.is_none());
    assert!(auth.auth_provider.is_some());
    assert!(!count.exists(), "provider branch must not execute exec");
}

#[tokio::test]
async fn ignored_provider_is_cleared_before_exec_replaces_inline_token() {
    let dir = TempDir::new();
    let script = dir.write("exec.sh", "printf x >> \"$1\"\ncat \"$2\"\n");
    let count = dir.path().join("count");
    let response = dir.write(
        "response",
        r#"{"apiVersion":"client.authentication.k8s.io/v1beta1","status":{"token":"synthetic-exec"}}"#,
    );
    let yaml = kubeconfig_with_auth(&exec_user_yaml(
        "    token: synthetic-inline\n    auth-provider:\n      name: gcp\n      config:\n        access-token: synthetic-provider\n",
        &script,
        &count,
        &response,
    ));
    let mut auth = parsed_auth(&yaml);

    resolve_selected_exec(&mut auth)
        .await
        .expect("ignored provider does not block exec");

    assert_eq!(
        credential_from_auth_info(&auth),
        SourceCredential::Token(b"synthetic-exec".to_vec())
    );
    assert!(auth.auth_provider.is_none());
    assert!(auth.exec.is_none());
    assert_eq!(fs::read(&count).expect("execution counter"), b"x");
}

#[test]
fn java_basic_eligibility_requires_nonempty_fields_and_ignores_basic_on_reload() {
    let both_nonempty = parsed_auth(&kubeconfig_with_auth(
        "    username: synthetic-user\n    password: synthetic-pass\n",
    ));
    assert!(java_basic_auth(&both_nonempty));

    let empty_username = parsed_auth(&kubeconfig_with_auth(
        "    username: \"\"\n    password: synthetic-pass\n",
    ));
    assert!(!java_basic_auth(&empty_username));

    let empty_password = parsed_auth(&kubeconfig_with_auth(
        "    username: synthetic-user\n    password: \"\"\n",
    ));
    assert!(!java_basic_auth(&empty_password));

    let username_only = parsed_auth(&kubeconfig_with_auth("    username: synthetic-user\n"));
    assert!(!java_basic_auth(&username_only));

    let whitespace = parsed_auth(&kubeconfig_with_auth(
        "    username: \" \"\n    password: \" \"\n",
    ));
    assert!(java_basic_auth(&whitespace));

    let basic_plus_token = parsed_auth(&kubeconfig_with_auth(
        "    username: synthetic-user\n    password: synthetic-pass\n    token: synthetic-inline\n",
    ));
    assert!(java_basic_auth(&basic_plus_token));
    let config = Kubeconfig::from_yaml(&kubeconfig_with_auth(
        "    username: synthetic-user\n    password: synthetic-pass\n    token: synthetic-inline\n",
    ))
    .expect("parse kubeconfig");
    let credential =
        extract_kubeconfig_credential(&config, "ctx").expect("reload extraction ignores Basic");
    assert_token(&credential, b"synthetic-inline");

    let basic_only = Kubeconfig::from_yaml(&kubeconfig_with_auth(
        "    username: synthetic-user\n    password: synthetic-pass\n",
    ))
    .expect("parse kubeconfig");
    let credential =
        extract_kubeconfig_credential(&basic_only, "ctx").expect("reload extraction ignores Basic");
    assert_eq!(credential, SourceCredential::Empty);
}

#[test]
fn extract_does_not_require_a_valid_cluster_or_read_ca_and_key_paths() {
    let yaml = kubeconfig_with_broken_tls_paths("    token: synthetic-inline\n");
    let config = Kubeconfig::from_yaml(&yaml).expect("parse kubeconfig");

    let credential = extract_kubeconfig_credential(&config, "ctx")
        .expect("credential extraction must not read CA/client-key files");

    assert_token(&credential, b"synthetic-inline");

    let missing_cluster = Kubeconfig::from_yaml(&kubeconfig_with_missing_cluster(
        "    token: synthetic-inline\n",
    ))
    .expect("parse missing-cluster kubeconfig");
    let credential = extract_kubeconfig_credential(&missing_cluster, "ctx")
        .expect("credential extraction must not require a live cluster");
    assert_token(&credential, b"synthetic-inline");
}

#[test]
fn extract_requires_the_selected_context_but_not_its_cluster() {
    let yaml = kubeconfig_with_missing_cluster("    token: synthetic-inline\n");
    let config = Kubeconfig::from_yaml(&yaml).expect("parse kubeconfig");

    let error = extract_kubeconfig_credential(&config, "absent")
        .expect_err("missing selected context fails");

    match error {
        BootstrapError::Kubeconfig(KubeconfigError::LoadContext(name)) => {
            assert_eq!(name, "absent");
        }
        other => panic!("expected LoadContext, got {other:?}"),
    }
}

#[test]
fn credential_from_token_bytes_preserves_initial_sa_snapshot() {
    assert_eq!(
        credential_from_token_bytes(Vec::new()),
        SourceCredential::Empty
    );
    assert_token(
        &credential_from_token_bytes(b"synthetic-sa".to_vec()),
        b"synthetic-sa",
    );
}

#[tokio::test]
async fn loaded_config_auth_snapshot_extracts_without_reparse() {
    let dir = TempDir::new();
    dir.write(
        "config",
        &kubeconfig_with_auth("    token: synthetic-inline\n"),
    );

    let loaded = expect_loaded(load(&sources(&dir)).await);
    let credential = credential_from_auth_info(&loaded.config.auth_info);

    assert_token(&credential, b"synthetic-inline");
}

#[tokio::test]
async fn load_credential_uses_pinned_context_and_shared_merge() {
    let dir = TempDir::new();
    let first = dir.write(
        "first",
        &two_context_kubeconfig("synthetic-a", "synthetic-first-b", "ctx-b"),
    );
    let second = dir.write(
        "second",
        &two_context_kubeconfig("synthetic-second-a", "synthetic-second-b", "ctx-b"),
    );
    let mut input = sources(&dir);
    input.kubeconfig_paths = vec![first, second];
    input.context = Some("ctx-a".to_string());

    let credential = load_credential(&input)
        .await
        .expect("merge first-wins with pinned context");
    assert_token(&credential, b"synthetic-a");

    input.context = Some("ctx-b".to_string());
    let credential = load_credential(&input)
        .await
        .expect("pinned context selects ctx-b");
    assert_token(&credential, b"synthetic-first-b");

    input.context = None;
    let credential = load_credential(&input)
        .await
        .expect("current context selects ctx-b");
    assert_token(&credential, b"synthetic-first-b");

    input.context = Some(String::new());
    let credential = load_credential(&input)
        .await
        .expect("empty override falls back to current");
    assert_token(&credential, b"synthetic-first-b");
}

#[tokio::test]
async fn load_credential_follows_source_transitions_with_sa_fallback() {
    let dir = TempDir::new();
    write_service_account(&dir);
    let config = dir.write(
        "config",
        &kubeconfig_with_auth("    token: synthetic-inline\n"),
    );
    let input = sources(&dir);

    let credential = load_credential(&input).await.expect("initial inline token");
    assert_token(&credential, b"synthetic-inline");

    fs::remove_file(&config).expect("remove kubeconfig");
    let credential = load_credential(&input).await.expect("SA fallback");
    assert_token(&credential, b"synthetic-sa");

    dir.write(
        "config",
        &kubeconfig_with_auth("    token: synthetic-rotated\n"),
    );
    let credential = load_credential(&input).await.expect("kubeconfig reappears");
    assert_token(&credential, b"synthetic-rotated");
}

#[tokio::test]
async fn load_credential_pins_context_across_sa_fallback() {
    let dir = TempDir::new();
    write_service_account(&dir);
    let config = dir.write(
        "config",
        &two_context_kubeconfig("synthetic-a", "synthetic-b", "ctx-a"),
    );
    let mut input = sources(&dir);
    input.context = Some("ctx-a".to_string());

    let credential = load_credential(&input)
        .await
        .expect("initial pinned context");
    assert_token(&credential, b"synthetic-a");

    fs::remove_file(&config).expect("remove kubeconfig");
    let credential = load_credential(&input)
        .await
        .expect("SA fallback keeps pinned context metadata");
    assert_token(&credential, b"synthetic-sa");

    dir.write(
        "config",
        &two_context_kubeconfig("synthetic-rotated", "synthetic-other", "ctx-b"),
    );
    let credential = load_credential(&input)
        .await
        .expect("pinned ctx-a remains selected even when current-context is ctx-b");
    assert_token(&credential, b"synthetic-rotated");

    dir.write(
        "config",
        &kubeconfig_with_named_context("ctx-b", "synthetic-other"),
    );
    let error = load_credential(&input)
        .await
        .expect_err("pinned ctx-a must fail when it is absent");
    match error {
        BootstrapError::Kubeconfig(KubeconfigError::LoadContext(name)) => {
            assert_eq!(name, "ctx-a");
        }
        other => panic!("expected LoadContext, got {other:?}"),
    }
}

#[tokio::test]
async fn load_credential_ignores_broken_ca_and_key_paths_and_missing_cluster() {
    let dir = TempDir::new();
    let input = sources(&dir);

    dir.write(
        "config",
        &kubeconfig_with_broken_tls_paths("    token: synthetic-inline\n"),
    );
    let credential = load_credential(&input)
        .await
        .expect("broken CA/client-key paths are not read");
    assert_token(&credential, b"synthetic-inline");

    dir.write(
        "config",
        &kubeconfig_with_missing_cluster("    token: synthetic-inline\n"),
    );
    let credential = load_credential(&input)
        .await
        .expect("missing cluster does not invalidate credential selection");
    assert_token(&credential, b"synthetic-inline");
}

#[tokio::test]
async fn load_credential_handles_empty_missing_and_malformed_sources() {
    let dir = TempDir::new();
    let mut input = sources(&dir);
    input.kubeconfig_paths.clear();
    input.service_account_token_path = dir.path().join("sa-token");

    dir.write_bytes("sa-token", b"");
    assert_eq!(
        load_credential(&input).await.expect("empty SA token"),
        SourceCredential::Empty
    );

    fs::remove_file(dir.path().join("sa-token")).expect("remove SA token");
    assert_eq!(
        load_credential(&input).await.expect("missing SA token"),
        SourceCredential::Empty
    );

    dir.write_bytes("sa-token", b"synthetic-sa-bytes");
    assert_token(
        &load_credential(&input).await.expect("nonempty SA token"),
        b"synthetic-sa-bytes",
    );

    input.kubeconfig_paths = vec![dir.write("malformed", "contexts: [invalid yaml")];
    dir.write("sa-token", "synthetic-sa");
    let error = load_credential(&input)
        .await
        .expect_err("malformed kubeconfig fails without SA fallback");
    assert!(
        matches!(error, BootstrapError::Kubeconfig(KubeconfigError::Parse(_))),
        "{error:?}"
    );

    input.kubeconfig_paths = vec![dir.write_bytes("invalid-utf8", &[0xC3, 0x28])];
    let error = load_credential(&input)
        .await
        .expect_err("invalid UTF-8 fails");
    assert!(
        matches!(
            error,
            BootstrapError::Kubeconfig(KubeconfigError::ReadConfig(_, _))
        ),
        "{error:?}"
    );

    input.kubeconfig_paths = vec![dir.write_bytes("empty", b"")];
    let credential = load_credential(&input)
        .await
        .expect("empty kubeconfig falls back to SA");
    assert_token(&credential, b"synthetic-sa");

    input.kubeconfig_paths = vec![dir.write("whitespace", " \n\t")];
    let error = load_credential(&input)
        .await
        .expect_err("whitespace-only kubeconfig fails");
    assert!(
        matches!(error, BootstrapError::WhitespaceOnlyKubeconfig(_)),
        "{error:?}"
    );
}

#[tokio::test]
async fn load_credential_reports_missing_current_context() {
    let dir = TempDir::new();
    let mut input = sources(&dir);
    let yaml = "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: http://127.0.0.1:1/\nusers:\n- name: u\n  user:\n    token: synthetic-inline\ncontexts:\n- name: ctx\n  context:\n    cluster: c\n    user: u\n";
    dir.write("config", yaml);

    let error = load_credential(&input)
        .await
        .expect_err("missing current context fails");
    match error {
        BootstrapError::Kubeconfig(KubeconfigError::CurrentContextNotSet) => {}
        other => panic!("expected CurrentContextNotSet, got {other:?}"),
    }

    input.context = Some("ctx".to_string());
    assert_token(
        &load_credential(&input)
            .await
            .expect("explicit context permits selection"),
        b"synthetic-inline",
    );
}
