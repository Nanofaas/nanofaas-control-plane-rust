#![cfg(feature = "cli")]
#[test]
fn routing_diagnostics_include_the_terminal_execution() {
    let headers = std::cell::RefCell::new(Vec::new());
    nanofaas_offload::cli::show_routing(|key| headers.borrow_mut().push(key.to_owned()));
    assert_eq!(
        headers.into_inner(),
        [
            "X-NanoFaaS-Execution-Node",
            "X-NanoFaaS-Offloaded",
            "X-NanoFaaS-Terminal-Execution-Id"
        ]
    );
}

#[test]
fn parses_events_defaults_and_ranges() {
    use nanofaas_offload::cli::parse;

    let args = ["events", "4"].map(String::from);
    let request = parse(&args, str::to_owned).unwrap();
    assert_eq!(
        request.path,
        "v1/admin/offload/one-shot/epochs/4/events?after=0&limit=100"
    );
    for args in [vec!["events", "4", "--limit", "1001"], vec!["events", "-1"]] {
        let args = args.into_iter().map(String::from).collect::<Vec<_>>();
        assert!(parse(&args, str::to_owned).is_err());
    }
}

#[test]
fn response_policy_follows_the_command() {
    use nanofaas_offload::cli::parse;

    let policy = |args: &[&str]| {
        let args = args.iter().map(|arg| (*arg).into()).collect::<Vec<_>>();
        parse(&args, str::to_owned).unwrap().response
    };
    let failed = serde_json::json!({"status":"FAILED"});
    assert_eq!(policy(&["events", "1"]).exit_code(&failed), 0);
    assert_eq!(
        policy(&["session", "activate", "id", "1"]).exit_code(&failed),
        1
    );
    let drain = policy(&["drain-and-release"]);
    assert_eq!(drain.exit_code(&false.into()), 1);
    assert_eq!(drain.exit_code(&true.into()), 0);
    assert!(policy(&["status"]).error_message(404).is_some());
    assert!(drain.error_message(404).is_none());
}

#[test]
fn profile_upload_carries_revision_and_sha256_of_the_original_bytes() {
    use nanofaas_offload::cli::parse;

    let args = ["profile", "id", "--revision", "5", "-f", "profile.json"].map(String::from);
    let upload = parse(&args, str::to_owned).unwrap().upload.unwrap();
    assert_eq!(upload.file, "profile.json");
    assert_eq!(
        upload.headers(b"abc"),
        [
            ("If-Match", "5".into()),
            (
                "X-Content-SHA256",
                "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".into()
            ),
        ]
    );
}
