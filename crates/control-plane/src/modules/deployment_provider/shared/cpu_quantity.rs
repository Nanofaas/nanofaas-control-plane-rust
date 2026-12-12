#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CpuQuantityError {
    Precision,
    Range,
}

/// Converts an exact JSON CPU number to millicores within the catalog's
/// nine-integral-digit domain. Trailing zeroes do not change the quantity.
pub(crate) fn millicores(value: &serde_json::Number) -> Result<i64, CpuQuantityError> {
    use CpuQuantityError::{Precision, Range};

    let text = value.as_str();
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(unsigned) => (true, unsigned),
        None => (false, text),
    };
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let exponent = i64::from(exponent.parse::<i32>().map_err(|_| Range)?);
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{integer}{fraction}");
    let digits = digits.trim_start_matches('0');
    let significant = digits.trim_end_matches('0');
    if significant.is_empty() {
        return Ok(0);
    }

    let fraction_len = i64::try_from(fraction.len()).map_err(|_| Range)?;
    let trailing_zeroes = i64::try_from(digits.len() - significant.len()).map_err(|_| Range)?;
    let power = (exponent + 3)
        .checked_sub(fraction_len - trailing_zeroes)
        .ok_or(Range)?;
    if power < 0 {
        return Err(Precision);
    }
    if power >= 12 || significant.len() > 12 - power as usize {
        return Err(Range);
    }
    let magnitude = significant.parse::<i64>().map_err(|_| Range)? * 10_i64.pow(power as u32);
    Ok(if negative { -magnitude } else { magnitude })
}
