//! Exact source oracles: Java RawJsonDeserializerTest.shapeCountsAreTheSameWhetherThePayloadIsCopiedOrCutOutOfTheRequest.
//! RawJsonReader counts a container marker and object keys, not only JSON values.
use nanofaas_control_plane::{Config, invocation::validate_input};
use serde_json::value::RawValue;

#[test]
fn input_shape_limits_match_the_java_token_counts() {
    for (json, nodes, depth, width) in [
        (r#""scalar""#, 1, 0, 0),
        ("true", 1, 0, 0),
        ("42", 1, 0, 0),
        ("2.50", 1, 0, 0),
        ("1e3", 1, 0, 0),
        ("12345678901234567890123", 1, 0, 0),
        (r#"{"$serde_json::private::Number":"2.50"}"#, 4, 1, 3),
        ("[]", 2, 1, 1),
        ("{}", 2, 1, 1),
        ("[1, 2, 3]", 5, 1, 4),
        (r#"{"a":1,"b":2}"#, 6, 1, 5),
        (r#"{"a":[1,2,{"b":null}],"s":"x"}"#, 13, 3, 5),
        (
            r#"[[[[1]]], {"k": {"k": {"k": []}}}, "s", 1.5, false]"#,
            23,
            5,
            6,
        ),
        (
            r#"{"records": [{"id": 1, "tags": ["a", "b"]}, {"id": 2, "tags": []}]}"#,
            21,
            4,
            5,
        ),
        // Repeated keys remain in the forwarded raw JSON and must also count.
        (r#"{"a":1,"a":2}"#, 6, 1, 5),
    ] {
        let raw: Box<RawValue> = serde_json::from_str(json).unwrap();
        let config = Config {
            experimental_in_memory: true,
            retained_input_max_nodes: nodes,
            retained_input_max_depth: depth,
            retained_input_max_entries: width.max(1),
            ..Config::default()
        };
        assert!(
            validate_input(&raw, &config).is_ok(),
            "exact boundary: {json}"
        );
        if nodes > 1 {
            let smaller = Config {
                retained_input_max_nodes: nodes - 1,
                ..config.clone()
            };
            assert_eq!(
                validate_input(&raw, &smaller),
                Err("node_limit"),
                "node bound: {json}"
            );
        }
        if width > 1 {
            let smaller = Config {
                retained_input_max_entries: width - 1,
                ..config.clone()
            };
            assert_eq!(
                validate_input(&raw, &smaller),
                Err("container_width_limit"),
                "width bound: {json}"
            );
        }
        if depth > 0 {
            let smaller = Config {
                retained_input_max_depth: depth - 1,
                ..config
            };
            assert_eq!(
                validate_input(&raw, &smaller),
                Err("depth_limit"),
                "depth bound: {json}"
            );
        }
    }
}
