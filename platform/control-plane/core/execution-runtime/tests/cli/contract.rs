use super::*;

#[test]
fn exec_get_prints_the_execution_json() {
    let home = TempDir::new();
    let body = br#"{
        "executionId":"e1","status":"success","startedAt":"2025-01-02T03:04:05.123456789Z",
        "finishedAt":"1969-12-31T23:59:58.500Z","output":{"z":1.000000000000000000001,"a":2},
        "error":{"code":"fixture","future":1},"coldStart":null,"futureField":42
    }"#;
    let server = FakeServer::start(vec![FakeResponse::body(200, body.to_vec())]);
    let run = run_cli(
        &["exec", "get", "e1", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(
        run.stdout.trim(),
        concat!(
            r#"{"executionId":"e1","status":"success","startedAt":1735787045.123456789,"finishedAt":-1.500000000,"#,
            r#""output":{"z":1.000000000000000000001,"a":2},"error":{"code":"fixture","message":null},"#,
            r#""coldStart":false,"initDurationMs":null,"statusCode":null,"headers":null,"encoding":null}"#
        )
    );
    assert_eq!(server.requests()[0].method, "GET");
    assert_eq!(server.requests()[0].target, "/v1/executions/e1");
}

#[test]
fn exec_watch_stops_on_each_terminal_status() {
    let home = TempDir::new();
    for statuses in [&["success"][..], &["timeout"], &["running", "error"]] {
        let responses = statuses
            .iter()
            .map(|status| FakeResponse::json(200, json!({"status": status})))
            .collect();
        let server = FakeServer::start(responses);
        let run = run_cli(
            &[
                "exec",
                "get",
                "e1",
                "--watch",
                "--interval=PT0.001S",
                "--timeout=PT2S",
                "--endpoint",
                &server.url(),
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, 0);
        let rows: Vec<Value> = run
            .stdout
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            rows.iter()
                .map(|row| row["status"].as_str().unwrap())
                .collect::<Vec<_>>(),
            statuses
        );
        let requests = server.requests();
        assert_eq!(requests.len(), statuses.len(), "{statuses:?}");
        assert!(
            requests.iter().all(|request| {
                request.method == "GET" && request.target == "/v1/executions/e1"
            })
        );
    }
}

#[test]
fn exec_watch_prints_intermediate_status_and_stops_at_terminal_status() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::body(200, b"{\n  \"status\":\"queued\"\n}".to_vec()),
        FakeResponse::body(200, br#"{"status":"running","startedAt":1E-9}"#.to_vec()),
        FakeResponse::json(200, execution_status()),
    ]);
    let run = run_cli(
        &[
            "exec",
            "get",
            "e1",
            "--watch",
            "--interval=pt0,001s",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    let statuses = run
        .stdout
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["status"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect::<Vec<_>>();
    let rows: Vec<Value> = run
        .stdout
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows[0].get("executionId"), Some(&Value::Null));
    assert_eq!(rows[0]["coldStart"], false);
    assert!(
        run.stdout
            .lines()
            .nth(1)
            .unwrap()
            .contains(r#""startedAt":1E-9"#)
    );
    assert!(rows[2]["finishedAt"].is_number());
    assert_eq!(statuses, ["queued", "running", "success"]);
    assert_eq!(server.request_count(), 3);
}

#[test]
fn exec_watch_never_polls_again_after_its_deadline() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![
        FakeResponse::json(200, json!({"status":"queued"})),
        FakeResponse::json(200, execution_status()),
    ]);
    let run = run_cli(
        &[
            "exec",
            "get",
            "e1",
            "--watch",
            "--timeout=PT0.4S",
            "--interval",
            "PT1S",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    let mut lines = run.stdout.lines();
    let status: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(status["status"], "queued");
    assert!(lines.next().is_none());
    assert!(run.stderr.contains("Timeout waiting for execution: e1"));
    assert_eq!(server.request_count(), 1);
}

#[test]
fn exec_watch_bounds_the_wait_for_a_response() {
    let home = TempDir::new();
    let mut slow = FakeResponse::json(200, execution_status());
    slow.delay = Duration::from_secs(1);
    let server = FakeServer::start(vec![slow]);
    let run = run_cli(
        &[
            "exec",
            "get",
            "e1",
            "--watch",
            "--timeout",
            "PT0.4S",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stdout.is_empty());
    assert!(run.stderr.contains("Timeout waiting for execution: e1"));
}

#[test]
fn exec_watch_rejects_negative_polling_interval_before_contacting_the_server() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![]);
    let run = run_cli(
        &[
            "exec",
            "get",
            "e1",
            "--watch",
            "--interval=-PT1S",
            "--endpoint",
            &server.url(),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("Invalid --interval duration: -PT1S"));
    assert_eq!(server.request_count(), 0);
}

#[test]
fn exec_watch_rejects_empty_time_components_in_either_case() {
    // Java issue #348: an empty lowercase time section was accepted by the JDK.
    let home = TempDir::new();
    let server = FakeServer::start(vec![]);
    let endpoint = server.url();
    for interval in ["P1DT", "P1Dt"] {
        let run = run_cli(
            &[
                "exec",
                "get",
                "e1",
                "--watch",
                "--interval",
                interval,
                "--endpoint",
                &endpoint,
            ],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, RUNTIME_EXIT);
        assert!(
            run.stderr
                .contains(&format!("Invalid --interval duration: {interval}"))
        );
    }
    assert_eq!(server.request_count(), 0);
}

#[test]
fn exec_get_reports_a_missing_execution_as_a_runtime_error() {
    let home = TempDir::new();
    let server = FakeServer::start(vec![FakeResponse::json(
        404,
        json!({"error": "EXECUTION_NOT_FOUND", "message": "not found"}),
    )]);
    let run = run_cli(
        &["exec", "get", "e1", "--endpoint", &server.url()],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, RUNTIME_EXIT);
    assert!(run.stderr.contains("Control-plane HTTP 404"));
}
