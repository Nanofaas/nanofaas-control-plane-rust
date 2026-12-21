use super::*;

#[test]
fn runtime_config_cli_discovers_capability_and_reads_only_missing_revision() {
    let temp = TempDir::new();
    let values = temp.write(
        "values.yaml",
        "strategy: shared-queue\nvalues:\n  logLevel: on\n",
    );
    let explicit = temp.write(
        "revision.yaml",
        "expectedRevision: 7\nvalues:\n  strategy: per-function\n",
    );
    let spec = || FakeResponse::body(200, ADMIN_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        spec(),
        FakeResponse::json(200, json!({"revision":4})),
        FakeResponse::json(200, json!({"revision":5})),
        spec(),
        FakeResponse::json(200, json!({"revision":8})),
        spec(),
        FakeResponse::json(409, json!({"currentRevision":9})),
        spec(),
        FakeResponse::json(200, json!({"valid":true})),
    ]);
    let endpoint = format!("http://{}", server.addr);
    let run = |operation, file: &Path| {
        run_cli(
            &[
                "--endpoint",
                &endpoint,
                "control-plane",
                "config",
                operation,
                "scheduler",
                "-f",
                file.to_str().unwrap(),
            ],
            &[],
            None,
            temp.path(),
        )
    };

    let updated = run("patch", &values);
    assert!(updated.status.success(), "{}", updated.stderr);
    assert_eq!(
        serde_json::from_str::<Value>(&updated.stdout).unwrap(),
        json!({"revision":5})
    );
    let updated = run("patch", &explicit);
    assert_exit(&updated, 0);
    assert_stdout_json(&updated, &json!({"revision":8}));
    let stale = run("patch", &explicit);
    assert_eq!(stale.status.code(), Some(RUNTIME_EXIT));
    assert!(
        stale.stderr.contains("current revision is 9"),
        "{}",
        stale.stderr
    );
    let validated = run("validate", &values);
    assert!(validated.status.success(), "{}", validated.stderr);
    assert_eq!(
        serde_json::from_str::<Value>(&validated.stdout).unwrap(),
        json!({"valid":true})
    );

    let requests = server.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| (request.method.as_str(), request.target.as_str()))
            .collect::<Vec<_>>(),
        [
            ("GET", "/openapi.yaml"),
            ("GET", "/v1/admin/runtime-config"),
            ("PATCH", "/v1/admin/runtime-config/scheduler"),
            ("GET", "/openapi.yaml"),
            ("PATCH", "/v1/admin/runtime-config/scheduler"),
            ("GET", "/openapi.yaml"),
            ("PATCH", "/v1/admin/runtime-config/scheduler"),
            ("GET", "/openapi.yaml"),
            ("POST", "/v1/admin/runtime-config/scheduler/validate"),
        ]
    );
    assert_eq!(
        requests[2].json(),
        json!({"expectedRevision":4,"values":{"strategy":"shared-queue","values":{"logLevel":"on"}}})
    );
    assert_eq!(
        requests[4].json(),
        json!({"expectedRevision":7,"values":{"strategy":"per-function"}})
    );
    assert_eq!(requests[6].json(), requests[4].json());
    assert_eq!(
        requests[8].json(),
        json!({"strategy":"shared-queue","values":{"logLevel":"on"}})
    );
}

#[test]
fn runtime_config_get_selects_global_and_namespace_endpoints() {
    let home = TempDir::new();
    let namespace_values = json!({"maxQueueWait":"PT2S"});
    let snapshot = json!({"revision":7,"namespaces":{"con#trol":namespace_values}});
    let spec = || FakeResponse::body(200, ADMIN_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        spec(),
        FakeResponse::json(200, snapshot.clone()),
        spec(),
        FakeResponse::json(200, namespace_values.clone()),
    ]);
    let endpoint = server.url();
    for (namespace, expected) in [(None, snapshot), (Some("con#trol"), namespace_values)] {
        let mut args = vec!["--endpoint", &endpoint, "control-plane", "config", "get"];
        args.extend(namespace);
        let run = run_cli(&args, &[], None, home.path());
        assert_exit(&run, 0);
        assert_stdout_json(&run, &expected);
    }
    assert_eq!(
        server
            .requests()
            .iter()
            .map(|request| request.target.as_str())
            .collect::<Vec<_>>(),
        [
            "/openapi.yaml",
            "/v1/admin/runtime-config",
            "/openapi.yaml",
            "/v1/admin/runtime-config/con%23trol"
        ]
    );
}

#[test]
fn runtime_config_reports_missing_namespaces_and_validation_errors() {
    let home = TempDir::new();
    let values = home.write("invalid.yaml", "strategy: unavailable\n");
    let values = values.to_str().unwrap();
    let spec = || FakeResponse::body(200, ADMIN_SPEC.as_bytes().to_vec());
    let server = FakeServer::start(vec![
        spec(),
        FakeResponse::body(404, b"admin disabled".to_vec()),
        spec(),
        FakeResponse::json(
            404,
            json!({
                "error":"RUNTIME_CONFIG_NAMESPACE_NOT_FOUND",
                "message":"Runtime configuration namespace not found"
            }),
        ),
        spec(),
        FakeResponse::json(
            422,
            json!({"errors":["invalid strategy","queue is disabled"]}),
        ),
    ]);
    let endpoint = server.url();
    let disabled = run_cli(
        &["--endpoint", &endpoint, "control-plane", "config", "get"],
        &[],
        None,
        home.path(),
    );
    assert_exit(&disabled, RUNTIME_EXIT);
    assert!(disabled.stdout.is_empty());
    assert!(
        disabled
            .stderr
            .contains("nanofaas.admin.runtime-config.enabled=true")
    );
    let missing = run_cli(
        &[
            "--endpoint",
            &endpoint,
            "control-plane",
            "config",
            "get",
            "missing",
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&missing, RUNTIME_EXIT);
    assert!(
        missing
            .stderr
            .contains("Runtime configuration namespace not found")
    );
    let invalid = run_cli(
        &[
            "--endpoint",
            &endpoint,
            "control-plane",
            "config",
            "validate",
            "scheduler",
            "-f",
            values,
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&invalid, RUNTIME_EXIT);
    assert!(
        invalid
            .stderr
            .contains("invalid strategy; queue is disabled")
    );
}

#[test]
fn runtime_config_patch_stops_when_a_prerequisite_is_missing() {
    let home = TempDir::new();
    let patch = home.write("patch.yaml", "strategy: per-function\n");
    let absent = home.path().join("absent.yaml");
    for (spec, file, expected_route, diagnostic) in [
        (
            "paths: {}",
            &patch,
            None,
            "Runtime configuration is not supported",
        ),
        (
            ADMIN_SPEC,
            &patch,
            Some("/v1/admin/runtime-config"),
            "nanofaas.admin.runtime-config.enabled=true",
        ),
        (ADMIN_SPEC, &absent, None, "Failed to read runtime config"),
    ] {
        let server = FakeServer::start(vec![
            FakeResponse::body(200, spec.as_bytes().to_vec()),
            FakeResponse::body(404, b"admin disabled".to_vec()),
        ]);
        let run = run_cli(
            &[
                "--endpoint",
                &server.url(),
                "control-plane",
                "config",
                "patch",
                "scheduler",
                "-f",
                file.to_str().unwrap(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stdout.is_empty());
        assert!(run.stderr.contains(diagnostic), "{}", run.stderr);
        assert!(
            !run.stderr.contains("Control-plane HTTP 404"),
            "{}",
            run.stderr
        );
        let requests = server.requests();
        assert!(requests.iter().all(|request| request.method == "GET"));
        let expected = [Some("/openapi.yaml"), expected_route]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(
            requests
                .iter()
                .map(|request| request.target.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn runtime_config_patch_rejects_invalid_revision_without_sending_a_mutation() {
    let home = TempDir::new();
    for (spec, message) in [
        (
            "expectedRevision: null\nvalues: {}\n",
            "snapshot has no integer revision",
        ),
        (
            "expectedRevision: stale\nvalues: {}\n",
            "'expectedRevision' must be an integer",
        ),
        (
            "expectedRevision: 7.5\nvalues: {}\n",
            "'expectedRevision' must be an integer",
        ),
        (
            "expectedRevision: '7'\nvalues: {}\n",
            "'expectedRevision' must be an integer",
        ),
        (
            "expectedRevision: 7\nvalues: []\n",
            "'values' must be an object",
        ),
        ("- invalid\n", "must be a YAML object"),
    ] {
        let server = FakeServer::start(vec![
            FakeResponse::body(200, ADMIN_SPEC.as_bytes().to_vec()),
            FakeResponse::json(200, json!({"revision": "unknown"})),
        ]);
        let endpoint = server.url();
        let path = home.write("patch.yaml", spec);
        let run = run_cli(
            &[
                "--endpoint",
                &endpoint,
                "control-plane",
                "config",
                "patch",
                "scheduler",
                "-f",
                path.to_str().unwrap(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(run.stderr.contains(message), "{}", run.stderr);
        let requests = server.requests();
        assert_eq!(requests[0].target, "/openapi.yaml");
        let fetched_revision = spec.starts_with("expectedRevision: null");
        assert_eq!(requests.len(), 1 + usize::from(fetched_revision));
        if fetched_revision {
            assert_eq!(requests[1].target, "/v1/admin/runtime-config");
        }
        assert!(requests.iter().all(|request| request.method == "GET"));
    }
}
