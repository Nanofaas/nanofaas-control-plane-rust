/// Java trimmable ASCII controls, signed special values, and an optional
/// decimal or hexadecimal floating-point suffix.
pub fn parse_java_double(value: &str) -> Option<f64> {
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
