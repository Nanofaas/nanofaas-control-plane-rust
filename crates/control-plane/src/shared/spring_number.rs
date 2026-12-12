//! Java/Spring numeric conversion shared by header binding and startup inputs.
//!
//! Spring's `StringToNumberConverterFactory` delegates to `NumberUtils`, which
//! removes all Java whitespace and selects `Integer.decode`/`Long.decode` for a
//! hexadecimal form or `Integer.parseInt`/`Long.parseLong` for decimal. An
//! empty source converts to null. The startup-input layer and the HTTP header
//! binding use the same helpers so the two paths cannot drift.

/// Java `Character.isWhitespace` is shared with the other Java-text call
/// sites; re-exported here so the numeric binding helpers keep one import path.
pub(crate) use crate::java_text::java_is_whitespace;

/// `StringUtils.trimAllWhitespace`: leading, trailing and in-between Java
/// whitespace is removed before Spring parses a number.
fn trim_all_java_whitespace(value: &str) -> String {
    value
        .chars()
        .filter(|character| !java_is_whitespace(*character))
        .collect()
}

/// `NumberUtils.isHexNumber`: an optional sign followed by `0x`, `0X` or `#`.
fn is_hex_number(value: &str) -> bool {
    let index = usize::from(value.starts_with('-') || value.starts_with('+'));
    let rest = &value[index..];
    rest.starts_with("0x") || rest.starts_with("0X") || rest.starts_with('#')
}

/// The hexadecimal branch of `Integer.decode`. `decode` rejects a sign that
/// appears after the radix prefix (`Sign character in wrong position`); for a
/// negative value it parses the magnitude and retries with the sign so that
/// `-0x80000000` reaches `Integer.MIN_VALUE`.
fn decode_hex_i32(value: &str) -> Option<i32> {
    let (negative, rest) = match value.as_bytes().first() {
        Some(b'-') => (true, &value[1..]),
        Some(b'+') => (false, &value[1..]),
        _ => (false, value),
    };
    let digits = rest
        .strip_prefix("0x")
        .or_else(|| rest.strip_prefix("0X"))
        .or_else(|| rest.strip_prefix('#'))?;
    if digits.starts_with('-') || digits.starts_with('+') {
        return None;
    }
    if negative {
        let signed = format!("-{digits}");
        i32::from_str_radix(&signed, 16).ok()
    } else {
        i32::from_str_radix(digits, 16).ok()
    }
}

/// The hexadecimal branch of `Long.decode`, mirroring `decode_hex_i32`.
fn decode_hex_i64(value: &str) -> Option<i64> {
    let (negative, rest) = match value.as_bytes().first() {
        Some(b'-') => (true, &value[1..]),
        Some(b'+') => (false, &value[1..]),
        _ => (false, value),
    };
    let digits = rest
        .strip_prefix("0x")
        .or_else(|| rest.strip_prefix("0X"))
        .or_else(|| rest.strip_prefix('#'))?;
    if digits.starts_with('-') || digits.starts_with('+') {
        return None;
    }
    if negative {
        let signed = format!("-{digits}");
        i64::from_str_radix(&signed, 16).ok()
    } else {
        i64::from_str_radix(digits, 16).ok()
    }
}

/// Spring `StringToNumberConverterFactory` for an `Integer` target. An empty
/// source converts to null; otherwise all Java whitespace is removed and
/// `NumberUtils.parseNumber` chooses `Integer.decode` for hexadecimal forms or
/// decimal `Integer.parseInt` semantics. Overflow and malformed values fail the
/// conversion.
pub(crate) fn spring_integer(value: &str) -> Result<Option<i32>, ()> {
    if value.is_empty() {
        return Ok(None);
    }
    let trimmed = trim_all_java_whitespace(value);
    let parsed = if is_hex_number(&trimmed) {
        decode_hex_i32(&trimmed)
    } else {
        trimmed.parse::<i32>().ok()
    };
    parsed.map(Some).ok_or(())
}

/// The `Long` counterpart of [`spring_integer`], used by the execution-store
/// and invocation-capacity properties whose Java type is `long`.
pub(crate) fn spring_long(value: &str) -> Result<Option<i64>, ()> {
    if value.is_empty() {
        return Ok(None);
    }
    let trimmed = trim_all_java_whitespace(value);
    let parsed = if is_hex_number(&trimmed) {
        decode_hex_i64(&trimmed)
    } else {
        trimmed.parse::<i64>().ok()
    };
    parsed.map(Some).ok_or(())
}

/// Spring's nullable Double conversion uses Java Double syntax after removing
/// all Java whitespace from a nonempty source.
#[cfg(feature = "p2p-membership-preview")]
pub(crate) fn spring_double(value: &str) -> Result<Option<f64>, ()> {
    if value.is_empty() {
        return Ok(None);
    }
    parse_java_double(&trim_all_java_whitespace(value))
        .map(Some)
        .ok_or(())
}

#[cfg(any(test, feature = "p2p-membership-preview"))]
#[allow(unused_imports)]
pub(crate) use nanofaas_core_api::java_number::parse_java_double;

/// Positive integer after Java's untyped JSON number binding.
#[cfg(feature = "runtime-config")]
pub(crate) fn positive_json_integer(value: &serde_json::Value) -> Option<i64> {
    let number = value.as_number()?;
    if let Some(value) = number.as_i64() {
        return (value > 0).then_some(value);
    }
    // Untyped decimal JSON numbers arrive as Double in the Java mapper. Parse
    // its equivalent decimal representation to retain exact signed bounds.
    if !number.as_str().contains(['.', 'e', 'E']) {
        return None;
    }
    let value = number.as_f64()?;
    if value.fract() != 0.0 {
        return None;
    }
    value
        .to_string()
        .parse::<i64>()
        .ok()
        .filter(|value| *value > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `NumberUtils.parseNumber`/`Integer.decode` for an `Integer` target, as
    /// probed against Spring 7.1.0. Empty converts to null; all Java whitespace
    /// is removed; a hexadecimal prefix selects `Integer.decode`, which rejects
    /// a sign after the prefix; decimal parsing uses `Integer.parseInt`.
    #[test]
    fn spring_integer_conversion_matches_pinned_number_utils() {
        for (value, expected) in [
            ("", None),
            ("0x10", Some(16)),
            ("#10", Some(16)),
            ("+0x10", Some(16)),
            ("010", Some(10)),
            ("1 0", Some(10)),
            ("+1", Some(1)),
            (" 12 ", Some(12)),
            ("\u{000B}12\u{000C}", Some(12)),
            ("-0x80000000", Some(i32::MIN)),
            ("-1", Some(-1)),
            ("0", Some(0)),
        ] {
            assert_eq!(spring_integer(value), Ok(expected), "{value:?}");
        }
        for value in [
            "0x+10",
            "-0x-10",
            "#-10",
            "2147483648",
            "0x80000000",
            " ",
            "nope",
            "1\u{00A0}0",
        ] {
            assert_eq!(spring_integer(value), Err(()), "{value:?}");
        }
    }

    #[test]
    fn spring_long_conversion_matches_pinned_number_utils() {
        for (value, expected) in [
            ("", None),
            ("0x10", Some(16)),
            ("#10", Some(16)),
            ("+0x10", Some(16)),
            ("010", Some(10)),
            ("1 0", Some(10)),
            (" 12 ", Some(12)),
            ("-0x8000000000000000", Some(i64::MIN)),
            ("9223372036854775807", Some(i64::MAX)),
        ] {
            assert_eq!(spring_long(value), Ok(expected), "{value:?}");
        }
        for value in [
            "0x+10",
            "-0x-10",
            "#-10",
            "9223372036854775808",
            "0x8000000000000000",
            " ",
            "nope",
        ] {
            assert_eq!(spring_long(value), Err(()), "{value:?}");
        }
    }
}
