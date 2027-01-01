use super::*;

#[test]
fn function_update_checks_the_contract_and_sends_only_mutable_fields() {
    let temp = TempDir::new();
    let patch = temp.write(
        "update.yaml",
        "image: img:v2\nenv: {}\ntimeoutMs: 45000\nmaxRetries: null\nconcurrency: '3'\nconcurrencyControl:\n  mode: FIXED\n",
    );
    let immutable = temp.write("queue.yaml", "queueSize: 10\n");
    let empty = temp.write("empty.yaml", "maxRetries: null\n");
    let contract = || FakeResponse::body(200, FUNCTION_MANAGEMENT_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        FakeResponse::body(200, b"paths: {}".to_vec()),
        contract(),
        contract(),
        contract(),
        FakeResponse::json(200, function_details("echo name", "example/echo:1")),
    ]);
    let update = |file: &Path| {
        run_cli(
            &[
                "fn",
                "update",
                "echo name",
                "-f",
                file.to_str().unwrap(),
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            temp.path(),
        )
    };
    let missing = update(&temp.path().join("missing.yaml"));
    assert_exit(&missing, RUNTIME_EXIT);
    assert!(
        missing
            .stderr
            .contains("Function updates are not supported")
    );
    assert_exit(&update(&immutable), RUNTIME_EXIT);
    let no_change = update(&empty);
    assert_exit(&no_change, RUNTIME_EXIT);
    assert!(no_change.stderr.contains("Function update is empty"));
    let changed = update(&patch);
    assert_exit(&changed, 0);
    assert!(changed.stdout.is_empty());
    let requests = server.requests();
    assert_eq!(requests.len(), 5);
    assert!(
        requests[..4]
            .iter()
            .all(|r| r.method == "GET" && r.target == "/openapi.yaml")
    );
    assert_eq!(requests[4].method, "PATCH");
    assert_eq!(requests[4].target, "/v1/functions/echo%20name");
    let body = requests[4].json();
    assert_eq!(body.as_object().unwrap().len(), 5);
    assert_eq!(body["image"], "img:v2");
    assert_eq!(body["env"], json!({}));
    assert_eq!(body["timeoutMs"], 45000);
    assert_eq!(body["concurrency"], 3);
    assert_eq!(body["concurrencyControl"]["mode"], "FIXED");
}
