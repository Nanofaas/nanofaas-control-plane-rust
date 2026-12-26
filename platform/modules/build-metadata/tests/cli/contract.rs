use super::*;

#[test]
fn control_plane_info_fetches_only_advertised_metadata_and_accepts_a_missing_route() {
    let home = TempDir::new();
    let fetch = |body: &str| FakeResponse::body(200, body.as_bytes().to_vec());
    let core = "paths:\n  /v1/functions/{name}/replicas:\n    get: {}\n  /v1/functions/{name}:enqueue:\n    post:\n      responses:\n        '501': {}\n";
    let enabled = format!(
        "{FUNCTION_MANAGEMENT_SPEC}{}",
        concat!(
            "  /v1/functions/{name}:enqueue:\n    post:\n      responses:\n        '202': {}\n",
            "  /modules/build-metadata:\n    get: {}\n",
            "  /v1/admin/runtime-config:\n    get: {}\n",
            "  /v1/admin/runtime-config/{namespace}:\n    patch: {}\n",
            "  /v1/admin/runtime-config/{namespace}/validate:\n    post: {}\n",
        ),
    );
    let metadata = json!({"version":"0.1.0","revision":null,"modules":["build-metadata"],
                          "build":{"type":"rust"},"runtime":{"javaVersion":null}});
    let server = FakeServer::start(vec![
        fetch(core),
        FakeResponse::body(200, ASYNC_INVOCATION_SPEC.to_vec()),
        fetch(&enabled),
        FakeResponse::json(200, metadata.clone()),
        fetch(&enabled),
        FakeResponse::new(404),
    ]);
    let info = || {
        let run = run_cli(
            &["control-plane", "info", "--endpoint", &server.url()],
            &[],
            None,
            home.path(),
        );
        assert_exit(&run, 0);
        serde_json::from_str::<Value>(&run.stdout).unwrap()
    };
    assert_eq!(
        info(),
        json!({
            "metadata":null, "capabilities":{"functionUpdate":false,"replicas":false,"resources":false,
                "asyncInvocation":false,"buildMetadata":false,"runtimeConfig":false}
        })
    );
    assert_eq!(
        info(),
        json!({
            "metadata":null, "capabilities":{"functionUpdate":false,"replicas":false,"resources":false,
                "asyncInvocation":true,"buildMetadata":false,"runtimeConfig":false}
        })
    );
    let expected = json!({"functionUpdate":true,"replicas":true,"resources":true,"asyncInvocation":true,
                          "buildMetadata":true,"runtimeConfig":true});
    assert_eq!(info(), json!({"metadata":metadata,"capabilities":expected}));
    assert_eq!(info(), json!({"metadata":null,"capabilities":expected}));
    assert_eq!(
        server
            .requests()
            .iter()
            .map(|r| r.target.as_str())
            .collect::<Vec<_>>(),
        [
            "/openapi.yaml",
            "/openapi.yaml",
            "/openapi.yaml",
            "/modules/build-metadata",
            "/openapi.yaml",
            "/modules/build-metadata"
        ],
    );
}
