use super::*;

#[test]
fn function_replicas_checks_both_operations_and_accepts_zero() {
    let temp = TempDir::new();
    let contract = || FakeResponse::body(200, FUNCTION_MANAGEMENT_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        FakeResponse::body(
            200,
            b"paths:\n  /v1/functions/{name}/replicas:\n    get: {}\n".to_vec(),
        ),
        contract(),
        FakeResponse::json(
            200,
            json!({"name":"echo","desiredReplicas":2,"readyReplicas":1}),
        ),
        contract(),
        FakeResponse::json(200, json!({"function":"echo","replicas":0})),
        contract(),
        FakeResponse::json(200, json!({"function":"echo","replicas":3})),
    ]);
    let run = |operation, replicas: Option<&str>| {
        let endpoint = server.url();
        let mut args = vec!["fn", "replicas", operation, "echo", "--endpoint", &endpoint];
        args.extend(replicas);
        run_cli(&args, &[], None, temp.path())
    };
    let negative = run("set", Some("-1"));
    assert_exit(&negative, RUNTIME_EXIT);
    assert!(
        negative
            .stderr
            .contains("Replica count must not be negative")
    );
    let unsupported = run("get", None);
    assert_exit(&unsupported, RUNTIME_EXIT);
    assert!(
        unsupported
            .stderr
            .contains("Replica management is not supported")
    );
    let current = run("get", None);
    assert_exit(&current, 0);
    assert_eq!(
        serde_json::from_str::<Value>(&current.stdout).unwrap(),
        json!({"name":"echo","desiredReplicas":2,"readyReplicas":1})
    );
    for (argument, count) in [("0", 0), ("3", 3)] {
        let scaled = run("set", Some(argument));
        assert_exit(&scaled, 0);
        assert_stdout_json(&scaled, &json!({"function":"echo","replicas":count}));
    }
    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .map(|r| (r.method.as_str(), r.target.as_str()))
            .collect::<Vec<_>>(),
        [
            ("GET", "/openapi.yaml"),
            ("GET", "/openapi.yaml"),
            ("GET", "/v1/functions/echo/replicas"),
            ("GET", "/openapi.yaml"),
            ("PUT", "/v1/functions/echo/replicas"),
            ("GET", "/openapi.yaml"),
            ("PUT", "/v1/functions/echo/replicas"),
        ]
    );
    assert_eq!(requests[4].json(), json!({"replicas":0}));
    assert_eq!(requests[6].json(), json!({"replicas":3}));
    assert_eq!(requests[6].header("content-type"), Some("application/json"));
}

#[test]
fn function_resources_prints_the_status_and_puts_the_given_limits_as_written() {
    let temp = TempDir::new();
    let contract = || FakeResponse::body(200, FUNCTION_MANAGEMENT_SPEC.as_bytes().to_vec());
    let status = json!({
        "function":"echo","limits":{"cpu":1.5,"memoryMiB":512},"replicas":3,"appliedReplicas":2
    });
    let answer = r#"{"function":"echo","limits":{"cpu":1.50,"memoryMiB":512}}"#;
    let mut responses = vec![
        FakeResponse::body(
            200,
            b"paths:\n  /v1/functions/{name}/resources:\n    get: {}\n".to_vec(),
        ),
        contract(),
        FakeResponse::json(200, status.clone()),
    ];
    let changes: [(&[&str], &str); 3] = [
        (
            &["--cpu", "1.50", "--memory", "512"],
            r#"{"limits":{"cpu":1.50,"memoryMiB":512}}"#,
        ),
        (&["--cpu=1.50"], r#"{"limits":{"cpu":1.50}}"#),
        (&["--memory=512"], r#"{"limits":{"memoryMiB":512}}"#),
    ];
    for _ in changes {
        responses.push(contract());
        responses.push(FakeResponse::body(200, answer.as_bytes().to_vec()));
    }
    let server = FakeServer::start(responses);
    let run = |arguments: &[&str]| {
        let endpoint = server.url();
        let mut args = vec!["fn", "resources"];
        args.extend(arguments);
        args.extend(["--endpoint", &endpoint]);
        run_cli(&args, &[], None, temp.path())
    };
    for (arguments, message) in [
        (
            &["set", "echo", "--cpu", "much"][..],
            "Invalid CPU limit: 'much'",
        ),
        (
            &["set", "echo", "--memory", "1.5"],
            "Invalid memory limit: '1.5'",
        ),
        (
            &["set", "echo"],
            "Missing required option: '--cpu' or '--memory'",
        ),
        (
            &["set", "--cpu", "1"],
            "Missing required parameter: '<name>'",
        ),
        (&["set", "echo", "1"], "Unmatched argument: '1'"),
        (&["get", "echo", "1"], "Unmatched argument: '1'"),
        (&["get", "echo", "--cpu", "1"], "Unknown option: '--cpu'"),
        (&["scale"], "Unknown subcommand: 'scale'"),
        (&[], "Missing required subcommand"),
    ] {
        let refused = run(arguments);
        assert_exit(&refused, 2);
        assert!(refused.stderr.contains(message), "{}", refused.stderr);
    }
    let unsupported = run(&["set", "echo", "--cpu", "1.5"]);
    assert_exit(&unsupported, RUNTIME_EXIT);
    assert!(
        unsupported
            .stderr
            .contains("resource control is not supported by this control-plane build")
    );
    let current = run(&["get", "echo"]);
    assert_exit(&current, 0);
    assert_stdout_json(&current, &status);
    for (options, _) in changes {
        let changed = run(&[&["set", "echo"], options].concat());
        assert_exit(&changed, 0);
        assert_eq!(changed.stdout.trim(), answer);
    }

    let requests = server.requests();
    assert_eq!(requests.len(), 9);
    assert_eq!(requests[2].method, "GET");
    assert_eq!(requests[2].target, "/v1/functions/echo/resources");
    for (request, (_, body)) in requests[4..].iter().step_by(2).zip(changes) {
        assert_eq!(request.method, "PUT");
        assert_eq!(request.target, "/v1/functions/echo/resources");
        assert_eq!(request.body, body.as_bytes());
        assert_eq!(request.header("content-type"), Some("application/json"));
    }
}

#[test]
fn apply_replace_restores_managed_spec_and_replica_count_after_registration_failure() {
    let home = TempDir::new();
    let file = home.write(
        "spec.yaml",
        "name: echo\nimage: example/new:1\nqueueSize: 4096\n",
    );
    let mut previous = function_details("echo", "example/old:1");
    previous["requestedExecutionMode"] = json!("DEPLOYMENT");
    previous["effectiveExecutionMode"] = json!("DEPLOYMENT");
    previous["deploymentBackend"] = json!("container-local");
    previous["deploymentObjects"] = json!({"providerGenerated":"ignored"});
    for (registration, scale_response, expected) in [
        (
            FakeResponse::json(201, previous.clone()),
            Some(FakeResponse::json(
                200,
                json!({"function":"echo","replicas":2}),
            )),
            "the previous function was restored",
        ),
        (
            FakeResponse::json(201, previous.clone()),
            Some(FakeResponse::new(503)),
            "The previous function was re-registered. Restoring its replica count to 2 failed",
        ),
        (
            FakeResponse::body(503, b"cannot restore registration".to_vec()),
            None,
            "the previous function could not be restored",
        ),
    ] {
        let scales_replicas = scale_response.is_some();
        let mut responses = vec![
            FakeResponse::new(409),
            FakeResponse::json(200, previous.clone()),
            FakeResponse::json(
                200,
                json!({"name":"echo","desiredReplicas":2,"readyReplicas":1}),
            ),
            FakeResponse::new(204),
            FakeResponse::json(400, json!({"error":"IMAGE_NOT_FOUND"})),
            registration,
        ];
        responses.extend(scale_response);
        let server = FakeServer::start(responses);
        let run = run_cli(
            &[
                "fn",
                "apply",
                "-f",
                file.to_str().unwrap(),
                "--replace",
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(expected), "{}", run.stderr);
        assert!(run.stderr.contains("Image not found in registry"));
        let requests = server.requests();
        let mut expected_requests = vec![
            ("POST", "/v1/functions"),
            ("GET", "/v1/functions/echo"),
            ("GET", "/v1/functions/echo/replicas"),
            ("DELETE", "/v1/functions/echo"),
            ("POST", "/v1/functions"),
            ("POST", "/v1/functions"),
        ];
        if scales_replicas {
            expected_requests.push(("PUT", "/v1/functions/echo/replicas"));
        } else {
            assert!(
                run.stderr.contains("cannot restore registration"),
                "{}",
                run.stderr
            );
        }
        assert_eq!(
            requests
                .iter()
                .map(|r| (r.method.as_str(), r.target.as_str()))
                .collect::<Vec<_>>(),
            expected_requests,
        );
        assert_eq!(requests[4].json()["image"], "example/new:1");
        let restore = requests[5].json();
        assert_eq!(restore["image"], "example/old:1");
        assert_eq!(restore["executionMode"], "DEPLOYMENT");
        assert!(restore.get("deploymentObjects").is_none());
        if scales_replicas {
            assert_eq!(requests[6].json(), json!({"replicas":2}));
        }
    }
}
