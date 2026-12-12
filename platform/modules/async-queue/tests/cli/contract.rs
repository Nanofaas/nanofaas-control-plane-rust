use super::*;

#[test]
fn enqueue_uses_the_advertised_contract_and_requires_accepted_status() {
    let temp = TempDir::new();
    let contract = |response| {
        FakeResponse::body(
            200,
            format!("paths:\n  /v1/functions/{{name}}:enqueue:\n    post:\n      responses:\n        '{response}': {{}}\n").into_bytes(),
        )
    };
    let server = FakeServer::start(vec![
        contract(501),
        contract(202),
        FakeResponse::json(202, json!({"executionId":"e1","status":"queued"})),
        contract(202),
        FakeResponse::json(200, json!({"executionId":"other","status":"success"}))
            .header("X-NanoFaaS-Function-Status", "true"),
        contract(202),
        FakeResponse::body(202, Vec::new()),
    ]);
    let endpoint = format!("http://{}/gateway/", server.addr);
    let run = |input| {
        run_cli(
            &[
                "enqueue",
                "echo space",
                "--endpoint",
                &endpoint,
                "--trace-id",
                "trace",
                "--idempotency-key=stable",
                "-d",
                input,
            ],
            &[],
            None,
            temp.path(),
        )
    };
    let disabled = run("@missing.json");
    assert_exit(&disabled, RUNTIME_EXIT);
    assert!(
        disabled
            .stderr
            .contains("Asynchronous invocation is not supported")
    );

    let accepted = run(r#"{"work":1}"#);
    assert_exit(&accepted, 0);
    assert_eq!(
        serde_json::from_str::<Value>(&accepted.stdout).unwrap(),
        json!({"executionId":"e1","status":"queued","output":null,"error":null,
               "statusCode":null,"headers":null,"encoding":null})
    );
    let unexpected = run("null");
    assert_exit(&unexpected, RUNTIME_EXIT);
    assert!(unexpected.stdout.is_empty());
    assert!(unexpected.stderr.contains("enqueue function"));
    let malformed = run("null");
    assert_exit(&malformed, RUNTIME_EXIT);
    assert!(malformed.stderr.contains("Failed to parse JSON"));

    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .map(|r| (r.method.as_str(), r.target.as_str()))
            .collect::<Vec<_>>(),
        [
            ("GET", "/gateway/openapi.yaml"),
            ("GET", "/gateway/openapi.yaml"),
            ("POST", "/gateway/v1/functions/echo%20space:enqueue"),
            ("GET", "/gateway/openapi.yaml"),
            ("POST", "/gateway/v1/functions/echo%20space:enqueue"),
            ("GET", "/gateway/openapi.yaml"),
            ("POST", "/gateway/v1/functions/echo%20space:enqueue"),
        ]
    );
    assert_eq!(requests[2].header("idempotency-key"), Some("stable"));
    assert_eq!(requests[2].header("x-trace-id"), Some("trace"));
    assert_eq!(requests[2].header("x-timeout-ms"), None);
    assert_eq!(
        requests[2].json(),
        json!({"input":{"work":1},"metadata":null,"headers":null})
    );
}

#[test]
fn enqueue_reads_file_and_stdin_after_discovery() {
    let home = TempDir::new();
    let file = home.write("input.json", r#"{"from":"file"}"#);
    let file_argument = format!("@{}", file.display());
    for (argument, stdin, source) in [
        (file_argument.as_str(), None, "file"),
        ("@-", Some(br#"{"from":"stdin"}"#.as_slice()), "stdin"),
    ] {
        let server = FakeServer::start(vec![
            FakeResponse::body(200, ASYNC_INVOCATION_SPEC.to_vec()),
            FakeResponse::json(202, json!({"executionId":"e1","status":"queued"})),
        ]);
        let run = run_cli(
            &[
                "enqueue",
                "echo",
                "-d",
                argument,
                "--endpoint",
                &server.url(),
            ],
            &[],
            stdin,
            home.path(),
        );
        assert_exit(&run, 0);
        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].target, "/openapi.yaml");
        assert_eq!(requests[1].method, "POST");
        assert_eq!(requests[1].target, "/v1/functions/echo:enqueue");
        assert_eq!(
            requests[1].json(),
            invocation_request(json!({"from":source}))
        );
    }
}

#[test]
fn enqueue_rejects_bad_input_without_posting_after_discovery() {
    let home = TempDir::new();
    let missing_argument = format!("@{}", home.path().join("missing.json").display());
    for (argument, message) in [
        (missing_argument.as_str(), "Failed to read input"),
        ("{", "Invalid JSON input"),
    ] {
        let server = FakeServer::start(vec![FakeResponse::body(
            200,
            ASYNC_INVOCATION_SPEC.to_vec(),
        )]);
        let run = run_cli(
            &[
                "enqueue",
                "echo",
                "-d",
                argument,
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(message), "{}", run.stderr);
        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].target, "/openapi.yaml");
    }
}

#[test]
fn enqueue_with_no_route_only_fetches_openapi() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::body(200, b"paths: {}".to_vec())]);
    let run = run_cli(
        &["enqueue", "echo", "-d", "{}", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(
        run.stderr
            .contains("Asynchronous invocation is not supported")
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].target, "/openapi.yaml");
}
