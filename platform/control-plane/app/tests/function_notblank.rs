//! M2 NotBlank residue: registration name/image, callback execution-id and
//! catalog restart against the pinned Hibernate Validator observations.
//!
//! Expected rows are read from `tools/java-oracles/notblank-results.tsv`
//! (Hibernate Validator 9.1.6.Final, pinned Java source commit
//! `283e01a81fad40b05ff1f9a0b0586fcbf13e0205`). No Java server is claimed.

mod common;

use common::{HttpResponse, TestServer, request};
use nanofaas_control_plane::Config;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

const ORACLE: &str = include_str!("../../../../tools/java-oracles/notblank-results.tsv");

fn experimental() -> Config {
    Config {
        experimental_in_memory: true,
        ..Config::default()
    }
}

fn json_headers() -> Vec<(String, String)> {
    vec![("Content-Type".to_string(), "application/json".to_string())]
}

fn encode_segment(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(*byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn invoke_path(name: &str) -> String {
    format!("/v1/functions/{}:invoke", encode_segment(name))
}

fn function_path(name: &str) -> String {
    format!("/v1/functions/{}", encode_segment(name))
}

fn callback_path(execution_id: &str) -> String {
    format!(
        "/v1/internal/executions/{}:complete",
        encode_segment(execution_id)
    )
}

fn oracle_rows() -> Vec<(Option<String>, bool)> {
    ORACLE
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut fields = line.split('\t');
            let label = fields.next().expect("oracle label");
            let valid = fields.next().expect("oracle validity") == "true";
            let value = match label {
                "null" => None,
                "empty" => Some(String::new()),
                label => {
                    let mut text = String::new();
                    for code_point in label.split_whitespace() {
                        let hex = code_point
                            .strip_prefix("U+")
                            .expect("oracle code point label");
                        let value = u32::from_str_radix(hex, 16).expect("hex code point");
                        text.push(char::from_u32(value).expect("Unicode scalar"));
                    }
                    Some(text)
                }
            };
            (value, valid)
        })
        .collect()
}

async fn post_function(server: &TestServer, body: &Value) -> HttpResponse {
    request(
        server.api_addr,
        "POST",
        "/v1/functions",
        &json_headers(),
        &serde_json::to_vec(body).expect("registration JSON"),
    )
    .await
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        for attempt in 0..64 {
            let path = std::env::temp_dir().join(format!(
                "nanofaas-notblank-{label}-{}-{attempt}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("create test directory: {error}"),
            }
        }
        panic!("no unique test directory");
    }

    fn catalog(&self) -> PathBuf {
        self.0.join("functions.json")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The pinned `NotBlankValidator` rows drive registration validation for both
/// `@NotBlank` fields. A valid exotic name must round-trip through GET and
/// DELETE; a blank one must never enter the registry.
#[tokio::test]
async fn registration_name_follows_pinned_hibernate_notblank_oracle() {
    let server = TestServer::start(experimental()).await;
    for (index, (value, valid)) in oracle_rows().into_iter().enumerate() {
        let body = json!({
            "name": value,
            "image": "img:latest",
            "executionMode": "LOCAL",
            "maxRetries": 0,
        });
        let response = post_function(&server, &body).await;
        if valid {
            assert_eq!(
                response.status,
                201,
                "name row {index} {value:?}: {}",
                response.text()
            );
            let name = value.expect("valid row has a value");
            let get = request(server.api_addr, "GET", &function_path(&name), &[], &[]).await;
            assert_eq!(get.status, 200, "readback {name:?}: {}", get.text());
            assert_eq!(get.json()["name"], json!(name), "readback {name:?}");
            let delete = request(server.api_addr, "DELETE", &function_path(&name), &[], &[]).await;
            assert_eq!(delete.status, 204, "delete {name:?}: {}", delete.text());
        } else {
            assert_eq!(
                response.status,
                400,
                "name row {index} {value:?}: {}",
                response.text()
            );
            let body = response.json();
            assert_eq!(body["error"], "VALIDATION_ERROR", "name row {index}");
            assert!(
                body["details"]
                    .as_array()
                    .expect("details")
                    .iter()
                    .any(|detail| detail == "name: must not be blank"),
                "name row {index}: {body}"
            );
        }
    }
    server.shutdown().await;
}

/// Image validation uses the same pinned predicate. Nonblank exotic image text
/// is accepted and, with LOCAL execution, never contacts a provider.
#[tokio::test]
async fn registration_image_follows_oracle_and_local_identity_never_uses_provider() {
    let server = TestServer::start(experimental()).await;
    for (index, (value, valid)) in oracle_rows().into_iter().enumerate() {
        let name = format!("image-probe-{index}");
        let body = json!({
            "name": name,
            "image": value,
            "executionMode": "LOCAL",
            "maxRetries": 0,
        });
        let response = post_function(&server, &body).await;
        if valid {
            assert_eq!(
                response.status,
                201,
                "image row {index} {value:?}: {}",
                response.text()
            );
            let image = value.expect("valid row has a value");
            let get = request(server.api_addr, "GET", &function_path(&name), &[], &[]).await;
            assert_eq!(get.status, 200, "readback {name}: {}", get.text());
            assert_eq!(get.json()["image"], json!(image), "readback {name}");

            let invoke = request(
                server.api_addr,
                "POST",
                &invoke_path(&name),
                &json_headers(),
                br#"{"input":"probe"}"#,
            )
            .await;
            assert_eq!(
                invoke.status,
                200,
                "LOCAL invoke with exotic image {image:?}: {}",
                invoke.text()
            );
            let envelope = invoke.json();
            assert_eq!(envelope["status"], "success");
            assert_eq!(envelope["output"], "probe");
        } else {
            assert_eq!(
                response.status,
                400,
                "image row {index} {value:?}: {}",
                response.text()
            );
            let body = response.json();
            assert_eq!(body["error"], "VALIDATION_ERROR", "image row {index}");
            assert!(
                body["details"]
                    .as_array()
                    .expect("details")
                    .iter()
                    .any(|detail| detail == "image: must not be blank"),
                "image row {index}: {body}"
            );
        }
    }
    server.shutdown().await;
}

/// EXTERNAL registration also treats image as validated metadata, never as a
/// provider address: a nonblank exotic image is accepted and read back without
/// contacting anything at registration time.
#[tokio::test]
async fn external_registration_accepts_nonblank_exotic_image_without_provider_contact() {
    let server = TestServer::start(experimental()).await;
    let image = "\u{00A0}external\u{2007}";
    let response = post_function(
        &server,
        &json!({
            "name": "external-exotic-image",
            "image": image,
            "executionMode": "EXTERNAL",
            "endpointUrl": "http://127.0.0.1:9/never-contacted",
            "maxRetries": 0,
        }),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
    let get = request(
        server.api_addr,
        "GET",
        &function_path("external-exotic-image"),
        &[],
        &[],
    )
    .await;
    assert_eq!(get.status, 200, "{}", get.text());
    assert_eq!(get.json()["image"], json!(image));
    server.shutdown().await;
}

/// Callback path-variable validation uses Java blank semantics after body
/// binding and completion parsing, preserving the existing order. Nonblank
/// unknown ids reach completion and return 204.
#[tokio::test]
async fn callback_execution_id_uses_java_blank_after_valid_body() {
    let server = TestServer::start(experimental()).await;
    for (index, (value, valid)) in oracle_rows().into_iter().enumerate() {
        let Some(execution_id) = value else {
            continue; // A null path segment cannot be addressed.
        };
        let response = request(
            server.api_addr,
            "POST",
            &callback_path(&execution_id),
            &json_headers(),
            br#"{"success":true}"#,
        )
        .await;
        if valid {
            assert_eq!(
                response.status,
                204,
                "callback nonblank row {index} {execution_id:?}: {}",
                response.text()
            );
        } else {
            assert_eq!(
                response.status,
                400,
                "callback blank row {index} {execution_id:?}: {}",
                response.text()
            );
            let body = response.json();
            assert_eq!(body["error"], "VALIDATION_ERROR", "callback row {index}");
            assert_eq!(
                body["details"],
                json!(["executionId: Execution ID is required"]),
                "callback row {index}"
            );
        }
    }

    // Existing order: malformed JSON and media selection precede @NotBlank.
    let blank = "\u{001C}";
    let malformed = request(
        server.api_addr,
        "POST",
        &callback_path(blank),
        &json_headers(),
        br#"{"#,
    )
    .await;
    assert_eq!(malformed.status, 400, "{}", malformed.text());
    assert_eq!(malformed.json()["error"], "BAD_REQUEST");

    let wrong_media = request(
        server.api_addr,
        "POST",
        &callback_path(blank),
        &[("Content-Type".to_string(), "text/plain".to_string())],
        br#"{"success":true}"#,
    )
    .await;
    assert_eq!(wrong_media.status, 415, "{}", wrong_media.text());

    server.shutdown().await;
}

/// A nonblank exotic name/image survives durable catalog save, restart load and
/// restore; a blank name is refused before persistence.
#[tokio::test]
async fn nonblank_exotic_metadata_survives_catalog_restart_and_blank_is_rejected() {
    let dir = TempDir::new("catalog-restart");
    let catalog_path = dir.catalog();
    let name = "\u{00A0}\u{2007}";
    let image = "\u{00A0}\u{202F}";
    let config = Config {
        catalog_path: catalog_path.clone(),
        ..Config::default()
    };

    let server = TestServer::start(config.clone()).await;
    let response = post_function(
        &server,
        &json!({
            "name": name,
            "image": image,
            "executionMode": "LOCAL",
            "maxRetries": 0,
        }),
    )
    .await;
    assert_eq!(response.status, 201, "{}", response.text());
    server.shutdown().await;

    assert!(
        catalog_path.exists(),
        "registration must persist the catalog"
    );
    let server = TestServer::start(config).await;
    let get = request(server.api_addr, "GET", &function_path(name), &[], &[]).await;
    assert_eq!(get.status, 200, "restored readback: {}", get.text());
    assert_eq!(get.json()["name"], json!(name));
    assert_eq!(get.json()["image"], json!(image));

    let invoke = request(
        server.api_addr,
        "POST",
        &invoke_path(name),
        &json_headers(),
        br#"{"input":"after-restart"}"#,
    )
    .await;
    assert_eq!(
        invoke.status,
        200,
        "restored LOCAL invoke: {}",
        invoke.text()
    );
    assert_eq!(invoke.json()["output"], "after-restart");

    let blank_name = "\u{001C}\u{001F}";
    let rejected = post_function(
        &server,
        &json!({
            "name": blank_name,
            "image": "img:latest",
            "executionMode": "LOCAL",
            "maxRetries": 0,
        }),
    )
    .await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(rejected.json()["error"], "VALIDATION_ERROR");

    server.shutdown().await;

    // The rejected record must not have reached the durable catalog.
    let server = TestServer::start(Config {
        catalog_path,
        ..Config::default()
    })
    .await;
    let missing = request(server.api_addr, "GET", &function_path(blank_name), &[], &[]).await;
    assert_eq!(missing.status, 404, "{}", missing.text());
    let still_there = request(server.api_addr, "GET", &function_path(name), &[], &[]).await;
    assert_eq!(still_there.status, 200, "{}", still_there.text());
    server.shutdown().await;
}
