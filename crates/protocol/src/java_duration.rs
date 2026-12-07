/// Java `Duration.parse` semantics: case-insensitive units, optional signs on
/// the whole value and on each component, days as exactly 24 hours, and an
/// optional dot/comma second fraction of at most nine digits. The caller
/// supplies its own bounds and does not inherit calendar units.
pub fn parse_nanos(text: &str) -> Option<i128> {
    let bytes = text.as_bytes();
    let mut index = 0;
    let mut negate = false;
    match bytes.get(index) {
        Some(&b'+') => index += 1,
        Some(&b'-') => {
            negate = true;
            index += 1;
        }
        _ => {}
    }
    if !byte_is(bytes, index, b'P', b'p') {
        return None;
    }
    index += 1;

    let mut days = None;
    let mut hours = None;
    let mut minutes = None;
    let mut seconds = None;

    if is_digit(bytes, index) || byte_is(bytes, index, b'+', b'-') {
        let (value, next) = parse_signed_integer(bytes, index)?;
        index = next;
        if !byte_is(bytes, index, b'D', b'd') {
            return None;
        }
        index += 1;
        days = Some(value);
    }

    if byte_is(bytes, index, b'T', b't') {
        index += 1;
        if let Some((value, next)) = try_component(bytes, index, b'H', b'h') {
            index = next;
            hours = Some(value);
        }
        if let Some((value, next)) = try_component(bytes, index, b'M', b'm') {
            index = next;
            minutes = Some(value);
        }
        if let Some((value, next)) = try_seconds_component(bytes, index) {
            index = next;
            seconds = Some(value);
        }
        if hours.is_none() && minutes.is_none() && seconds.is_none() {
            return None;
        }
    }

    if index != bytes.len()
        || (days.is_none() && hours.is_none() && minutes.is_none() && seconds.is_none())
    {
        return None;
    }

    let days_as_seconds = days.unwrap_or(0).checked_mul(86_400)?;
    let hours_as_seconds = hours.unwrap_or(0).checked_mul(3_600)?;
    let minutes_as_seconds = minutes.unwrap_or(0).checked_mul(60)?;
    let (seconds_value, nanos) = seconds.unwrap_or((0, 0));
    // Checked component sums are evaluated from seconds toward days by Java.
    let total_seconds = seconds_value
        .checked_add(minutes_as_seconds)?
        .checked_add(hours_as_seconds)?
        .checked_add(days_as_seconds)?;
    const NANOS_PER_SECOND: i128 = 1_000_000_000;
    const MIN_NANOS: i128 = i64::MIN as i128 * NANOS_PER_SECOND;
    let total_nanos = i128::from(total_seconds) * NANOS_PER_SECOND + i128::from(nanos);
    // Fraction normalization can underflow the seconds field. Negating the
    // minimum duration also overflows that field.
    if total_nanos < MIN_NANOS || (negate && total_nanos == MIN_NANOS) {
        return None;
    }
    Some(if negate { -total_nanos } else { total_nanos })
}

fn parse_signed_integer(bytes: &[u8], start: usize) -> Option<(i64, usize)> {
    let mut index = start;
    let mut negative = false;
    match bytes.get(index) {
        Some(&b'+') => index += 1,
        Some(&b'-') => {
            negative = true;
            index += 1;
        }
        _ => {}
    }
    let digits_start = index;
    let mut magnitude: i128 = 0;
    let maximum_magnitude = i128::from(i64::MAX) + 1;
    while is_digit(bytes, index) {
        magnitude = magnitude
            .checked_mul(10)?
            .checked_add(i128::from(bytes[index] - b'0'))?;
        if magnitude > maximum_magnitude {
            return None;
        }
        index += 1;
    }
    if index == digits_start {
        return None;
    }
    let value = if negative {
        if magnitude == maximum_magnitude {
            i64::MIN
        } else {
            -(magnitude as i64)
        }
    } else {
        i64::try_from(magnitude).ok()?
    };
    Some((value, index))
}

fn try_component(bytes: &[u8], start: usize, upper: u8, lower: u8) -> Option<(i64, usize)> {
    if !is_digit(bytes, start) && !byte_is(bytes, start, b'+', b'-') {
        return None;
    }
    let (value, next) = parse_signed_integer(bytes, start)?;
    if !byte_is(bytes, next, upper, lower) {
        return None;
    }
    Some((value, next + 1))
}

fn try_seconds_component(bytes: &[u8], start: usize) -> Option<((i64, i32), usize)> {
    if !is_digit(bytes, start) && !byte_is(bytes, start, b'+', b'-') {
        return None;
    }
    let (value, mut index) = parse_signed_integer(bytes, start)?;
    let mut nanos = 0;
    if matches!(bytes.get(index), Some(&b'.' | &b',')) {
        index += 1;
        let digits_start = index;
        while is_digit(bytes, index) {
            index += 1;
        }
        let digits = index - digits_start;
        if digits > 9 {
            return None;
        }
        if digits > 0 {
            let mut fraction: i64 = 0;
            for &byte in &bytes[digits_start..index] {
                fraction = fraction * 10 + i64::from(byte - b'0');
            }
            for _ in digits..9 {
                fraction *= 10;
            }
            nanos = if bytes.get(start) == Some(&b'-') {
                -(fraction as i32)
            } else {
                fraction as i32
            };
        }
    }
    if !byte_is(bytes, index, b'S', b's') {
        return None;
    }
    Some(((value, nanos), index + 1))
}

fn is_digit(bytes: &[u8], index: usize) -> bool {
    bytes.get(index).is_some_and(u8::is_ascii_digit)
}

fn byte_is(bytes: &[u8], index: usize, first: u8, second: u8) -> bool {
    bytes
        .get(index)
        .is_some_and(|byte| *byte == first || *byte == second)
}
