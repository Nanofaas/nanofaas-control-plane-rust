use nanofaas_protocol::{ExecutionMode, FunctionResponse, FunctionSpec};

const FORWARD: &str =
    r#"{"name":"e","image":"i","env":{"Z_BASE":"value","A_USE":"$(Z_BASE)","M_USE":"$(A_USE)"}}"#;
const REVERSED: &str =
    r#"{"name":"e","image":"i","env":{"M_USE":"$(A_USE)","A_USE":"$(Z_BASE)","Z_BASE":"value"}}"#;

fn env_keys(spec: &FunctionSpec) -> Vec<String> {
    spec.env
        .as_ref()
        .expect("env present")
        .keys()
        .cloned()
        .collect()
}

#[test]
fn function_spec_preserves_raw_json_env_insertion_order() {
    let forward: FunctionSpec = serde_json::from_str(FORWARD).expect("forward JSON");
    assert_eq!(env_keys(&forward), ["Z_BASE", "A_USE", "M_USE"]);

    let reversed: FunctionSpec = serde_json::from_str(REVERSED).expect("reversed JSON");
    assert_eq!(env_keys(&reversed), ["M_USE", "A_USE", "Z_BASE"]);

    let encoded = serde_json::to_string(&forward).expect("serialize forward");
    let env_start = encoded.find("\"env\":").expect("env field");
    let env = &encoded[env_start..];
    let z = env.find("\"Z_BASE\"").expect("Z_BASE");
    let a = env.find("\"A_USE\"").expect("A_USE");
    let m = env.find("\"M_USE\"").expect("M_USE");
    assert!(z < a && a < m, "serialized env order: {env}");
}

#[test]
fn duplicate_env_keys_keep_first_position_and_last_value() {
    let spec: FunctionSpec = serde_json::from_str(
        r#"{"name":"e","image":"i","env":{"Z_BASE":"first","A_USE":"x","M_USE":"y","Z_BASE":"last"}}"#,
    )
    .expect("duplicate JSON");
    let env = spec.env.expect("env present");
    assert_eq!(
        env.keys().cloned().collect::<Vec<_>>(),
        ["Z_BASE", "A_USE", "M_USE"]
    );
    assert_eq!(env["Z_BASE"], "last");
}

#[test]
fn env_map_equality_ignores_insertion_order() {
    let forward: FunctionSpec = serde_json::from_str(FORWARD).expect("forward JSON");
    let reversed: FunctionSpec = serde_json::from_str(REVERSED).expect("reversed JSON");
    assert_eq!(forward.env, reversed.env);
}

#[test]
fn absent_null_and_empty_env_remain_distinct_inputs() {
    let absent: FunctionSpec =
        serde_json::from_str(r#"{"name":"e","image":"i"}"#).expect("absent JSON");
    assert!(absent.env.is_none());

    let null: FunctionSpec =
        serde_json::from_str(r#"{"name":"e","image":"i","env":null}"#).expect("null JSON");
    assert!(null.env.is_none());

    let empty: FunctionSpec =
        serde_json::from_str(r#"{"name":"e","image":"i","env":{}}"#).expect("empty JSON");
    assert_eq!(empty.env.expect("env present").len(), 0);
}

#[test]
fn image_pull_secrets_preserve_null_elements_and_absent_null_empty_shapes() {
    let absent: FunctionSpec =
        serde_json::from_str(r#"{"name":"e","image":"i"}"#).expect("absent JSON");
    assert_eq!(absent.image_pull_secrets, None);

    let null: FunctionSpec =
        serde_json::from_str(r#"{"name":"e","image":"i","imagePullSecrets":null}"#)
            .expect("null JSON");
    assert_eq!(null.image_pull_secrets, None);

    let empty: FunctionSpec =
        serde_json::from_str(r#"{"name":"e","image":"i","imagePullSecrets":[]}"#)
            .expect("empty JSON");
    assert_eq!(empty.image_pull_secrets, Some(Vec::new()));

    let mixed: FunctionSpec = serde_json::from_str(
        r#"{"name":"e","image":"i","imagePullSecrets":[null,"","  secret  ","secret",null]}"#,
    )
    .expect("mixed JSON");
    assert_eq!(
        serde_json::to_value(&mixed.image_pull_secrets).expect("serialize secrets"),
        serde_json::json!([null, "", "  secret  ", "secret", null])
    );
    let encoded = serde_json::to_string(&mixed).expect("serialize mixed");
    assert!(
        encoded.contains(r#""imagePullSecrets":[null,"","  secret  ","secret",null]"#),
        "{encoded}"
    );
}

#[test]
fn function_response_serializes_env_in_insertion_order() {
    let response = FunctionResponse {
        name: "e".to_string(),
        image: "i".to_string(),
        command: Vec::new(),
        env: [
            ("Z_BASE".to_string(), "value".to_string()),
            ("A_USE".to_string(), "$(Z_BASE)".to_string()),
            ("M_USE".to_string(), "$(A_USE)".to_string()),
        ]
        .into_iter()
        .collect(),
        resources: None,
        timeout_ms: 30_000,
        concurrency: 4,
        queue_size: 100,
        max_retries: 0,
        endpoint_url: None,
        requested_execution_mode: ExecutionMode::External,
        effective_execution_mode: ExecutionMode::External,
        deployment_backend: None,
        degradation_reason: None,
        runtime_mode: None,
        runtime_command: None,
        scaling_config: None,
        image_pull_secrets: None,
        offload: None,
        deployment_objects: Default::default(),
    };
    let encoded = serde_json::to_string(&response).expect("serialize response");
    let env_start = encoded.find("\"env\":").expect("env field");
    let env = &encoded[env_start..];
    let z = env.find("\"Z_BASE\"").expect("Z_BASE");
    let a = env.find("\"A_USE\"").expect("A_USE");
    let m = env.find("\"M_USE\"").expect("M_USE");
    assert!(z < a && a < m, "serialized response env order: {env}");
}
