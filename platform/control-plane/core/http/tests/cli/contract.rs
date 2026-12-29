use super::*;

#[test]
fn control_plane_contract_prints_the_original_bytes() {
    let home = TempDir::new();
    let spec = "# keep this comment\nopenapi: 3.0.3\npaths: {}";
    let server = FakeServer::start(vec![FakeResponse::body(200, spec.as_bytes().to_vec())]);
    let run = run_cli(
        &[
            "control-plane",
            "contract",
            "--endpoint",
            &server.url_with_path("/gateway/"),
        ],
        &[],
        None,
        home.path(),
    );
    assert_exit(&run, 0);
    assert_eq!(run.stdout, spec);
    assert_eq!(server.requests()[0].target, "/gateway/openapi.yaml");
}

#[test]
fn metrics_asks_for_the_names_and_labels_and_prints_the_answer() {
    let home = TempDir::new();
    let rows = r#"{"labels":{"function":"a b"},"names":["x_total","y"],"rows":[]}"#;
    let server = FakeServer::start(vec![
        FakeResponse::body(200, rows.as_bytes().to_vec()),
        FakeResponse::body(200, rows.as_bytes().to_vec()),
    ]);
    let url = server.url();
    let command = ["--endpoint", &url, "control-plane", "metrics"];
    let all = [
        "--label",
        "function=a b",
        "--step=30s",
        "--name",
        "x_total",
        "--name=y",
        "--period",
        "5m",
    ];
    for options in [&all[..], &["--name", "x_total"]] {
        let run = run_cli(&[&command, options].concat(), &[], None, home.path());
        assert_exit(&run, 0);
        let printed: serde_json::Value = serde_json::from_str(&run.stdout).unwrap();
        assert_eq!(
            printed,
            serde_json::from_str::<serde_json::Value>(rows).unwrap()
        );
    }
    let targets = server.requests().into_iter().map(|request| request.target);
    assert_eq!(
        Vec::from_iter(targets),
        [
            "/v1/metrics?name=x_total&name=y&function=a%20b&period=5m&step=30s",
            "/v1/metrics?name=x_total",
        ]
    );
}

#[test]
fn metrics_needs_a_name_and_labels_with_a_value() {
    let home = TempDir::new();
    let command = [
        "--endpoint",
        "http://127.0.0.1:1",
        "control-plane",
        "metrics",
    ];
    for (options, reason) in [
        (&[][..], "Missing required option: '--name'"),
        (&["--name", "x", "--label", "function"], "--label"),
        (
            &["--name", "x", "--other", "1"],
            "Unknown option: '--other'",
        ),
        (&["--name", "x", "y"], "Unmatched argument: 'y'"),
    ] {
        let run = run_cli(&[&command, options].concat(), &[], None, home.path());
        assert_exit(&run, 2);
        assert!(run.stderr.contains(reason), "{}", run.stderr);
    }
}
