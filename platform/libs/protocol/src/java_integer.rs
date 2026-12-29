//! Decimal integer decoding used by Java-compatible consumers.

/// BMP code points of decimal digit zero, from JDK 25
/// `Character.digit((char) c, 10)`. Each entry is a contiguous zero..zero+9
/// range; together they are all 370 BMP decimal digit characters.
const BMP_DECIMAL_ZEROES: [u32; 37] = [
    48, 1632, 1776, 1984, 2406, 2534, 2662, 2790, 2918, 3046, 3174, 3302, 3430, 3558, 3664, 3792,
    3872, 4160, 4240, 6112, 6160, 6470, 6608, 6784, 6800, 6992, 7088, 7232, 7248, 42528, 43216,
    43264, 43472, 43504, 43600, 44016, 65296,
];

/// Java `Character.digit(character, 10)` for BMP decimal digits. Java's
/// `Integer.parseInt` iterates UTF-16 chars, so supplementary code points
/// (surrogate pairs) are not digits and must be rejected.
fn java_decimal_digit(character: char) -> Option<u32> {
    if character.is_ascii_digit() {
        return Some(character as u32 - u32::from(b'0'));
    }
    let code = character as u32;
    if code > 0xFFFF {
        return None;
    }
    let index = BMP_DECIMAL_ZEROES.partition_point(|&zero| zero <= code);
    let zero = *BMP_DECIMAL_ZEROES.get(index.checked_sub(1)?)?;
    (code < zero + 10).then_some(code - zero)
}

/// Parse an integer with Java `Integer.parseInt` sign, digit and range rules.
pub fn parse_i32(value: &str) -> Option<i32> {
    let (negative, digits) = if let Some(digits) = value.strip_prefix('-') {
        (true, digits)
    } else {
        (false, value.strip_prefix('+').unwrap_or(value))
    };
    if digits.is_empty() {
        return None;
    }
    let mut magnitude = 0i64;
    for character in digits.chars() {
        magnitude = magnitude * 10 + i64::from(java_decimal_digit(character)?);
        if magnitude > i64::from(i32::MAX) + 1 {
            return None;
        }
    }
    i32::try_from(if negative { -magnitude } else { magnitude }).ok()
}
