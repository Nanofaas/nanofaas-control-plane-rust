use nanofaas_offload::api::TargetPolicy;
#[test]
fn explicit_opt_out_is_distinct_from_inheritance() {
    let policy = TargetPolicy {
        enabled: true,
        already_forwarded: false,
        function_enabled: Some(false),
        function_target: None,
        fallback_target: None,
    };
    assert_ne!(policy.function_enabled, None);
}
