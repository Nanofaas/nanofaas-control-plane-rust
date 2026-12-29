use nanofaas_protocol::java_duration::parse_nanos;

#[test]
fn rejects_overflow_during_fraction_normalization_and_negation() {
    assert_eq!(parse_nanos("PT-9223372036854775808.1S"), None);
    assert_eq!(parse_nanos("-PT-9223372036854775808S"), None);
    assert_eq!(
        parse_nanos("PT-9223372036854775808S"),
        Some(i128::from(i64::MIN) * 1_000_000_000)
    );
    assert_eq!(
        parse_nanos("-PT9223372036854775807.999999999S"),
        Some(i128::from(i64::MIN) * 1_000_000_000 + 1)
    );
}

#[test]
fn checks_component_sums_in_java_order() {
    assert_eq!(parse_nanos("P-1DT1M9223372036854775807S"), None);
    assert_eq!(
        parse_nanos("P106751991167300DT16H-86400S"),
        Some(9_223_372_036_854_691_200_000_000_000)
    );
}
