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

/// Java trimmable ASCII controls, signed special values, and an optional
/// decimal or hexadecimal floating-point suffix.
#[cfg(any(
    test,
    feature = "p2p-membership-preview",
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
pub(crate) fn parse_java_double(value: &str) -> Option<f64> {
    let value = value.trim_matches(|character: char| character <= '\u{0020}');
    let unsigned = value.strip_prefix(['+', '-']).unwrap_or(value);
    let negative = value.starts_with('-');
    match unsigned {
        "NaN" => return Some(f64::NAN),
        "Infinity" if negative => return Some(f64::NEG_INFINITY),
        "Infinity" => return Some(f64::INFINITY),
        _ => {}
    }
    let numeric = value.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(value);
    let unsigned = numeric.strip_prefix(['+', '-']).unwrap_or(numeric);
    if let Some(hex) = unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        let value = parse_hex_float(hex)?;
        return Some(if negative { -value } else { value });
    }
    // Rust parses the decimal grammar directly. Exclude its additional
    // case-insensitive spellings of infinity and NaN.
    if numeric
        .bytes()
        .all(|byte| matches!(byte, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
    {
        numeric.parse().ok()
    } else {
        None
    }
}

#[cfg(any(
    test,
    feature = "p2p-membership-preview",
    all(
        feature = "autoscaler",
        any(
            feature = "k8s-deployment-provider",
            feature = "container-deployment-provider"
        )
    )
))]
fn parse_hex_float(value: &str) -> Option<f64> {
    let (mantissa, exponent) = value.split_once(['p', 'P'])?;
    let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let power = digits.bytes().fold(0_i64, |power, byte| {
        power
            .saturating_mul(10)
            .saturating_add(i64::from(byte - b'0'))
    });
    let power = if exponent.starts_with('-') {
        -power
    } else {
        power
    };

    // Retain at most the 53 binary64 significand bits, a rounding bit,
    // and whether any later bit is set. This also handles long inputs.
    let mut prefix = 0_u64;
    let mut bits = 0_i64;
    let mut sticky = false;
    let mut seen_digit = false;
    let mut after_point = false;
    let mut fraction = 0_i64;
    for character in mantissa.chars() {
        if character == '.' && !after_point {
            after_point = true;
            continue;
        }
        let digit = character.to_digit(16)?;
        seen_digit = true;
        if after_point {
            fraction = fraction.saturating_add(4);
        }
        for shift in (0..4).rev() {
            let bit = u64::from((digit >> shift) & 1);
            if bits == 0 && bit == 0 {
                continue;
            }
            if bits < 54 {
                prefix = (prefix << 1) | bit;
            } else {
                sticky |= bit != 0;
            }
            bits += 1;
        }
    }
    if !seen_digit {
        return None;
    }
    if bits == 0 {
        return Some(0.0);
    }
    let exponent = power.saturating_sub(fraction).saturating_add(bits - 1);
    if exponent > 1023 {
        return Some(f64::INFINITY);
    }
    if exponent < -1075 {
        return Some(0.0);
    }

    let normal = exponent >= -1022;
    let width = if normal { 53 } else { exponent + 1075 };
    let available = bits.min(54);
    let rounded = if available <= width {
        prefix << (width - available)
    } else {
        let dropped = available - width;
        let retained = prefix >> dropped;
        let remainder = prefix & ((1_u64 << dropped) - 1);
        let half = 1_u64 << (dropped - 1);
        retained
            + u64::from(remainder > half || (remainder == half && (sticky || retained & 1 != 0)))
    };
    let raw = if normal {
        (((exponent + 1023) as u64) << 52) + (rounded - (1_u64 << 52))
    } else {
        rounded
    };
    Some(f64::from_bits(raw))
}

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
