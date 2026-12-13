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
        return parse_iso(source).map(ParsedDuration::Nanos);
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

/// JDK `Duration.parse` for `PnDTnHnMn.nS`.
fn parse_iso(source: &str) -> Result<i128, ()> {
    let bytes = source.as_bytes();
    let mut index = 0;
    let mut negate = false;
    if matches!(bytes.first(), Some(b'+' | b'-')) {
        negate = bytes[0] == b'-';
        index += 1;
    }
    if !matches!(bytes.get(index), Some(b'p' | b'P')) {
        return Err(());
    }
    index += 1;

    let mut days = 0i64;
    let mut saw_days = false;
    if component_start(bytes.get(index).copied()) {
        let (value, next) = parse_signed_number(bytes, index)?;
        index = next;
        if !matches!(bytes.get(index), Some(b'd' | b'D')) {
            return Err(());
        }
        index += 1;
        days = value;
        saw_days = true;
    }

    let mut saw_time = false;
    let mut hours = 0i64;
    let mut minutes = 0i64;
    let mut seconds = 0i64;
    let mut saw_hours = false;
    let mut saw_minutes = false;
    let mut saw_seconds = false;
    let mut fraction_nanos = 0i32;
    if matches!(bytes.get(index), Some(b't' | b'T')) {
        saw_time = true;
        index += 1;

        // The first component after `T` may be hours, minutes or seconds; its
        // suffix selects the slot. Later components must follow H, M, S order.
        if component_start(bytes.get(index).copied()) {
            let component_start_index = index;
            let (value, next) = parse_signed_number(bytes, index)?;
            index = next;
            match lowercase(bytes.get(index).copied()) {
                Some(b'h') => {
                    hours = value;
                    saw_hours = true;
                    index += 1;
                }
                Some(b'm') => {
                    minutes = value;
                    saw_minutes = true;
                    index += 1;
                }
                Some(b's') => {
                    seconds = value;
                    saw_seconds = true;
                    index += 1;
                }
                Some(b'.' | b',') => {
                    let (fraction, next) =
                        parse_seconds_fraction(bytes, index, bytes[component_start_index] == b'-')?;
                    fraction_nanos = fraction;
                    index = next;
                    seconds = value;
                    saw_seconds = true;
                }
                _ => return Err(()),
            }
        }
        if saw_hours && component_start(bytes.get(index).copied()) {
            let component_start_index = index;
            let (value, next) = parse_signed_number(bytes, index)?;
            index = next;
            match lowercase(bytes.get(index).copied()) {
                Some(b'm') => {
                    minutes = value;
                    saw_minutes = true;
                    index += 1;
                }
                Some(b's') => {
                    seconds = value;
                    saw_seconds = true;
                    index += 1;
                }
                Some(b'.' | b',') => {
                    let (fraction, next) =
                        parse_seconds_fraction(bytes, index, bytes[component_start_index] == b'-')?;
                    fraction_nanos = fraction;
                    index = next;
                    seconds = value;
                    saw_seconds = true;
                }
                _ => return Err(()),
            }
        }
        if saw_minutes && component_start(bytes.get(index).copied()) {
            let component_start_index = index;
            let (value, next) = parse_signed_number(bytes, index)?;
            index = next;
            if matches!(bytes.get(index), Some(b'.' | b',')) {
                let (fraction, next) =
                    parse_seconds_fraction(bytes, index, bytes[component_start_index] == b'-')?;
                fraction_nanos = fraction;
                index = next;
            } else if matches!(bytes.get(index), Some(b's' | b'S')) {
                index += 1;
            } else {
                return Err(());
            }
            seconds = value;
            saw_seconds = true;
        }
        // `Duration.parse` rejects a `T` with no time section, including a
        // bare `PT` and a trailing `P1DT`.
        if !saw_hours && !saw_minutes && !saw_seconds {
            return Err(());
        }
    }
    if index != bytes.len() {
        return Err(());
    }
    if !saw_days && !saw_time {
        return Err(());
    }

    let days_seconds = if saw_days {
        days.checked_mul(86_400).ok_or(())?
    } else {
        0
    };
    let hours_seconds = if saw_hours {
        hours.checked_mul(3_600).ok_or(())?
    } else {
        0
    };
    let minutes_seconds = if saw_minutes {
        minutes.checked_mul(60).ok_or(())?
    } else {
        0
    };
    // Match the JDK's exact addition grouping: days + (hours + (minutes + seconds)).
    let seconds_sum = days_seconds
        .checked_add(
            hours_seconds
                .checked_add(minutes_seconds.checked_add(seconds).ok_or(())?)
                .ok_or(())?,
        )
        .ok_or(())?;

    // `Duration.ofSeconds` normalizes a negative nano adjustment by borrowing
    // one second; the `long` addition is checked.
    let borrow = i64::from(fraction_nanos < 0);
    let normalized_seconds = seconds_sum.checked_add(-borrow).ok_or(())?;
    let normalized_nanos = if fraction_nanos < 0 {
        fraction_nanos + 1_000_000_000
    } else {
        fraction_nanos
    } as u32;

    let total = i128::from(normalized_seconds) * 1_000_000_000 + i128::from(normalized_nanos);
    if negate {
        // `Duration.negated()` is a checked BigDecimal negation; only the exact
        // `Long.MIN_VALUE` seconds with zero nanos exceeds the `long` range.
        if normalized_seconds == i64::MIN && normalized_nanos == 0 {
            return Err(());
        }
        Ok(-total)
    } else {
        Ok(total)
    }
}

fn component_start(byte: Option<u8>) -> bool {
    matches!(byte, Some(b'+' | b'-')) || byte.is_some_and(|value| value.is_ascii_digit())
}

fn lowercase(byte: Option<u8>) -> Option<u8> {
    byte.map(|value| value.to_ascii_lowercase())
}

/// Parses the optional fraction and the required `S` suffix of a seconds
/// component. `separator_index` points at the `.` or `,`.
fn parse_seconds_fraction(
    bytes: &[u8],
    separator_index: usize,
    negative_seconds: bool,
) -> Result<(i32, usize), ()> {
    let mut index = separator_index + 1;
    let fraction_start = index;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
    }
    if index - fraction_start > 9 {
        return Err(());
    }
    if !matches!(bytes.get(index), Some(b's' | b'S')) {
        return Err(());
    }
    Ok((
        parse_fraction(&bytes[fraction_start..index], negative_seconds),
        index + 1,
    ))
}

/// Parses `[-+]?[0-9]+` as a JDK `long`, returning the value and the index
/// after the digits.
fn parse_signed_number(bytes: &[u8], start: usize) -> Result<(i64, usize), ()> {
    let mut index = start;
    if matches!(bytes.get(index), Some(b'+' | b'-')) {
        index += 1;
    }
    let digits_start = index;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
    }
    if index == digits_start {
        return Err(());
    }
    let text = std::str::from_utf8(&bytes[start..index]).map_err(|_| ())?;
    let value = text.parse::<i64>().map_err(|_| ())?;
    Ok((value, index))
}

/// `Duration.parseFraction`: scale up to nine digits and apply the seconds
/// sign. The caller has already rejected more than nine digits.
fn parse_fraction(digits: &[u8], negative: bool) -> i32 {
    let mut fraction = 0i32;
    for digit in digits {
        fraction = fraction * 10 + i32::from(digit - b'0');
    }
    for _ in digits.len()..9 {
        fraction *= 10;
    }
    if negative { -fraction } else { fraction }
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
