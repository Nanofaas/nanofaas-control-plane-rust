//! Independent comparison with actual JDK25 whitespace observations.
#[test]
fn shared_whitespace_predicate_matches_jdk_for_every_unicode_scalar() {
    let java: std::collections::BTreeSet<u32> =
        include_str!("../../../../../tools/java-oracles/java-whitespace-codepoints.txt")
            .lines()
            .map(|line| u32::from_str_radix(line, 16).unwrap())
            .collect();
    assert_eq!(java.len(), 25);
    for scalar in 0..=0x10ffff {
        if let Some(character) = char::from_u32(scalar) {
            assert_eq!(
                crate::java_text::java_is_whitespace(character),
                java.contains(&scalar),
                "U+{scalar:06X}"
            );
        }
    }
    // Blank characters embedded in a name must not make the entire name blank.
    for value in [
        "\u{001c}name",
        "name\u{001f}",
        " \u{00a0} ",
        "\u{2003}x\u{2003}",
    ] {
        assert!(!crate::java_text::java_is_blank(value), "{value:?}");
    }
}
