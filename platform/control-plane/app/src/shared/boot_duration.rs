//! Minimal native port of Spring Boot 4.2.0 `StringToDurationConverter`.
//!
//! The converter delegates to `DurationStyle` for the two accepted shapes:
//!
//! - `SIMPLE`: `^([+-]?\d+)([a-zA-Z]{0,2})$`, a signed integer with an
//!   optional case-insensitive `ns`/`us`/`ms`/`s`/`m`/`h`/`d` suffix; an
//!   absent suffix means milliseconds.
//! - `ISO8601`: `^[+-]?[pP].*$`, delegated to the JDK `Duration.parse`
//!   grammar (`PnDTnHnMn.nS`, case-insensitive, signed components and up to
//!   nine fractional-second digits).
//!
//! `ObjectUtils.isEmpty` maps only the empty string to an absent value. No
//! whitespace is trimmed. The parser keeps a signed total in nanoseconds so
//! source-specific normalization can distinguish absent, nonpositive and
//! positive values before constructing a `std::time::Duration`. It enforces
//! the JDK's `long` seconds, component multiplication and intermediate
//! addition overflow rules and never panics on malformed input.

/// A converter result before source-specific normalization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParsedDuration {
    /// The source was empty: Spring's converter returns `null`.
    Absent,
    /// The exact signed duration, in nanoseconds.
    Nanos(i128),
}

/// Parses one source value with the actual Boot converter grammar.
pub(crate) fn parse(source: &str) -> Result<ParsedDuration, ()> {
    if source.is_empty() {
        return Ok(ParsedDuration::Absent);
    }
    // `DurationStyle.detect` tries SIMPLE first. A SIMPLE match whose suffix is
    // unknown or whose integer overflows is an error; it must not fall through
    // to the ISO style.
    if simple_match(source).is_some() {
        return parse_simple(source).map(ParsedDuration::Nanos);
    }
    if iso_candidate(source) {
        return nanofaas_protocol::java_duration::parse_nanos(source)
            .map(ParsedDuration::Nanos)
            .ok_or(());
    }
    Err(())
}

/// `DurationStyle.SIMPLE` regex `^([+-]?\d+)([a-zA-Z]{0,2})$` without a regex
/// dependency. Returns `(signed number, suffix)`.
fn simple_match(source: &str) -> Option<(&str, &str)> {
    let bytes = source.as_bytes();
    let mut index = 0;
    if matches!(bytes.first(), Some(b'+' | b'-')) {
        index += 1;
    }
    let digits_start = index;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
    }
    if index == digits_start {
        return None;
    }
    let number_end = index;
    let suffix_start = index;
    while index < bytes.len() && bytes[index].is_ascii_alphabetic() {
        index += 1;
    }
    let suffix = &source[suffix_start..index];
    if suffix.len() > 2 || index != bytes.len() {
        return None;
    }
    Some((&source[..number_end], suffix))
}

/// `DurationStyle.SIMPLE.parse` / `DurationStyle.Unit.parse`.
fn parse_simple(source: &str) -> Result<i128, ()> {
    let (number, suffix) = simple_match(source).ok_or(())?;
    let amount = number.parse::<i64>().map_err(|_| ())?;
    let unit = if suffix.is_empty() {
        SimpleUnit::Millis
    } else {
        match suffix.to_ascii_lowercase().as_str() {
            "ns" => SimpleUnit::Nanos,
            "us" => SimpleUnit::Micros,
            "ms" => SimpleUnit::Millis,
            "s" => SimpleUnit::Seconds,
            "m" => SimpleUnit::Minutes,
            "h" => SimpleUnit::Hours,
            "d" => SimpleUnit::Days,
            // `Unit.fromSuffix` rejects every other suffix.
            _ => return Err(()),
        }
    };
    unit.total_nanos(amount)
}

enum SimpleUnit {
    Nanos,
    Micros,
    Millis,
    Seconds,
    Minutes,
    Hours,
    Days,
}

impl SimpleUnit {
    /// `Duration.of(amount, unit)` in signed nanoseconds. The JDK checks the
    /// `long` seconds multiplication for the minute/hour/day units with
    /// `Math.multiplyExact`; the sub-second units cannot overflow `long`
    /// seconds for any `long` amount.
    fn total_nanos(self, amount: i64) -> Result<i128, ()> {
        match self {
            Self::Nanos => Ok(i128::from(amount)),
            Self::Micros => Ok(i128::from(amount) * 1_000),
            Self::Millis => Ok(i128::from(amount) * 1_000_000),
            Self::Seconds => Ok(i128::from(amount) * 1_000_000_000),
            Self::Minutes => scaled_seconds(amount, 60),
            Self::Hours => scaled_seconds(amount, 3_600),
            Self::Days => scaled_seconds(amount, 86_400),
        }
    }
}

fn scaled_seconds(amount: i64, seconds_per_unit: i64) -> Result<i128, ()> {
    let seconds = amount.checked_mul(seconds_per_unit).ok_or(())?;
    Ok(i128::from(seconds) * 1_000_000_000)
}

/// Boot's `ISO8601` regex `^[+-]?[pP].*$`.
fn iso_candidate(source: &str) -> bool {
    let bytes = source.as_bytes();
    let index = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    matches!(bytes.get(index), Some(b'p' | b'P'))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The executed Boot/JDK oracle. Its 58 cases are the actual
    /// `StringToDurationConverter` output, not hand-derived expectations.
    const ORACLE: &str = include_str!("../../../../../tools/java-oracles/duration-corpus.json");

    fn decode_hex(hex: &str) -> String {
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).expect("hex"))
            .collect();
        String::from_utf8(bytes).expect("oracle input is UTF-8")
    }

    #[test]
    fn actual_converter_oracle_all_58_cases() {
        check_oracle(ORACLE, 58);
    }

    #[test]
    fn independent_converter_review_all_134_cases() {
        check_oracle(
            include_str!("../../../../../tools/java-oracles/duration-review-corpus.json"),
            134,
        );
    }

    fn check_oracle(source: &str, count: usize) {
        let oracle: serde_json::Value = serde_json::from_str(source).expect("oracle JSON");
        let cases = oracle["cases"].as_array().expect("cases");
        assert_eq!(cases.len(), count);
        for case in cases {
            let input = decode_hex(case["inputHex"].as_str().expect("inputHex"));
            match case["kind"].as_str().expect("kind") {
                "absent" => {
                    assert_eq!(parse(&input), Ok(ParsedDuration::Absent), "{input:?}");
                }
                "duration" => {
                    let seconds = case["seconds"].as_i64().expect("seconds");
                    let nanos = case["nanos"].as_i64().expect("nanos");
                    assert_eq!(
                        parse(&input),
                        Ok(ParsedDuration::Nanos(
                            i128::from(seconds) * 1_000_000_000 + i128::from(nanos)
                        )),
                        "{input:?}"
                    );
                }
                "error" => assert_eq!(parse(&input), Err(()), "{input:?}"),
                other => panic!("unexpected oracle kind {other}"),
            }
        }
    }

    #[test]
    fn rejects_fractional_simple_suffix_and_keeps_iso_fraction_precision() {
        assert_eq!(parse("1.5s"), Err(()));
        assert_eq!(parse("1.5ms"), Err(()));
        assert_eq!(parse("PT1.5S"), Ok(ParsedDuration::Nanos(1_500_000_000)));
        assert_eq!(
            parse("PT1.123456789S"),
            Ok(ParsedDuration::Nanos(1_123_456_789))
        );
        assert_eq!(parse("PT1.1234567890S"), Err(()));
    }

    #[test]
    fn absent_is_only_the_empty_string() {
        assert_eq!(parse(""), Ok(ParsedDuration::Absent));
        for input in [" ", "\t", " 1s", "1s ", "1 s"] {
            assert_eq!(parse(input), Err(()), "{input:?}");
        }
    }

    #[test]
    fn signed_simple_and_iso_components_keep_the_jdk_sign_rules() {
        assert_eq!(parse("-1ns"), Ok(ParsedDuration::Nanos(-1)));
        assert_eq!(parse("-0ms"), Ok(ParsedDuration::Nanos(0)));
        assert_eq!(parse("PT-0.5S"), Ok(ParsedDuration::Nanos(-500_000_000)));
        assert_eq!(parse("-PT-0.5S"), Ok(ParsedDuration::Nanos(500_000_000)));
        assert_eq!(
            parse("PT-1H2M-3.5S"),
            Ok(ParsedDuration::Nanos(-3_483_500_000_000))
        );
        assert_eq!(
            parse("-P1DT2H"),
            Ok(ParsedDuration::Nanos(-93_600_000_000_000))
        );
    }

    #[test]
    fn unit_multipliers_are_case_insensitive_and_default_to_millis() {
        assert_eq!(parse("100"), Ok(ParsedDuration::Nanos(100_000_000)));
        assert_eq!(parse("1MS"), Ok(ParsedDuration::Nanos(1_000_000)));
        assert_eq!(parse("1US"), Ok(ParsedDuration::Nanos(1_000)));
        assert_eq!(parse("1S"), Ok(ParsedDuration::Nanos(1_000_000_000)));
        assert_eq!(parse("01s"), Ok(ParsedDuration::Nanos(1_000_000_000)));
        assert_eq!(parse("1w"), Err(()));
        assert_eq!(parse("0x10ms"), Err(()));
    }

    #[test]
    fn long_range_and_intermediate_overflow_match_the_jdk() {
        assert_eq!(
            parse("9223372036854775807ns"),
            Ok(ParsedDuration::Nanos(9_223_372_036_854_775_807))
        );
        assert_eq!(parse("9223372036854775808ns"), Err(()));
        assert_eq!(
            parse("9223372036854775807s"),
            Ok(ParsedDuration::Nanos(
                9_223_372_036_854_775_807_i128 * 1_000_000_000
            ))
        );
        assert_eq!(parse("9223372036854775807d"), Err(()));
        assert_eq!(
            parse("-9223372036854775808ns"),
            Ok(ParsedDuration::Nanos(-9_223_372_036_854_775_808))
        );
        assert_eq!(parse("-9223372036854775809ns"), Err(()));
        assert_eq!(parse("PT9223372036854775808S"), Err(()));
        // The JDK rejects negating exactly `Long.MIN_VALUE` seconds.
        assert_eq!(parse("-PT9223372036854775808S"), Err(()));
    }

    #[test]
    fn iso_structure_rejects_bare_p_t_and_wrong_order() {
        for input in ["P", "PT", "P1DT", "P1W", "P1M", "P1H", "PT1S1M"] {
            assert_eq!(parse(input), Err(()), "{input:?}");
        }
        assert_eq!(
            parse("p1dt2h3m4.5s"),
            Ok(ParsedDuration::Nanos(93_784_500_000_000))
        );
        assert_eq!(parse("+PT1S"), Ok(ParsedDuration::Nanos(1_000_000_000)));
    }
}
