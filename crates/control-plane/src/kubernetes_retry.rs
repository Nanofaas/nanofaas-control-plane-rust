//! Test-only Kubernetes management retry policy and Retry-After parsing.
//!
//! Compiled for the private test suite and the optional provider feature. The
//! policy follows Fabric8 8.0.0's bounded
//! management retries, with D24 using the computed Retry-After delay instead
//! of the dependency's premature retry timing.

use std::error::Error as StdError;
use std::time::Duration;

use k8s_openapi::jiff::Timestamp;

pub(crate) const MAX_MANAGEMENT_RETRIES: u32 = 10;

const BASE_BACKOFF_MILLIS: u64 = 100;
const MAX_BACKOFF_EXPONENT: u32 = 5;
const MILLIS_PER_DAY: i64 = 86_400_000;

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

pub(crate) fn backoff(retry_index: u32) -> Duration {
    Duration::from_millis(BASE_BACKOFF_MILLIS << retry_index.min(MAX_BACKOFF_EXPONENT))
}

pub(crate) fn retry_delay(
    backoff: Duration,
    retry_after: Option<&str>,
    now: Timestamp,
) -> Duration {
    backoff.max(retry_after_duration(retry_after, now))
}

/// Fabric8's `retryAfterMillis` semantics, except that negative numeric values
/// are represented as zero here. The policy applies `max(backoff, value)`, so a
/// negative Fabric8 result and zero produce the same effective delay.
pub(crate) fn retry_after_duration(value: Option<&str>, now: Timestamp) -> Duration {
    let Some(value) = value else {
        return Duration::ZERO;
    };
    // On readable ASCII HTTP headers, this matches Java's signed 32-bit
    // seconds, including a leading plus and overflow rejection.
    if let Ok(seconds) = value.parse::<i32>() {
        return if seconds > 0 {
            Duration::from_millis(seconds as u64 * 1000)
        } else {
            Duration::ZERO
        };
    }
    let Some(after) = parse_retry_after_date(value) else {
        return Duration::ZERO;
    };
    let millis = after.as_millisecond().saturating_sub(now.as_millisecond());
    if millis <= 0 {
        Duration::ZERO
    } else {
        Duration::from_millis(millis as u64)
    }
}

pub(crate) fn should_retry_status(status: hyper::StatusCode) -> bool {
    status.as_u16() == 429 || status.as_u16() >= 500
}

/// Parses the RFC 1123 date form with the lexical normalization Fabric8's
/// `DateTimeFormatter.RFC_1123_DATE_TIME` accepts. This is a finite
/// compatibility set, not a general HTTP-date parser.
pub(crate) fn parse_retry_after_date(value: &str) -> Option<Timestamp> {
    // Java's formatter consumes the entire input; leading or trailing spaces
    // are rejected.
    if value.trim() != value {
        return None;
    }
    let (prefix, zone) = value.rsplit_once(' ')?;
    let offset = normalize_offset(zone)?;

    let tokens: Vec<&str> = prefix.split(' ').collect();
    let (weekday, fields) = if value.contains(',') {
        if tokens.len() != 5 {
            return None;
        }
        let weekday = tokens[0].strip_suffix(',')?;
        if weekday.is_empty() {
            return None;
        }
        (Some(weekday), &tokens[1..])
    } else {
        if tokens.len() != 4 {
            return None;
        }
        (None, &tokens[0..])
    };

    let day = parse_digits(fields[0])?;
    if !(1..=31).contains(&day) {
        return None;
    }
    let month = month_number(fields[1])?;
    let year = parse_digits(fields[2])?;
    let (time, rollover) = normalize_time(fields[3])?;

    let year = i16::try_from(year).ok()?;
    let month = i8::try_from(month).ok()?;
    // Java resolves DAY_OF_MONTH with SMART, clamping an overflowing day to the
    // last day of the month (29 Feb 2051 -> 28 Feb 2051).
    let days_in_month = k8s_openapi::jiff::civil::Date::new(year, month, 1)
        .ok()?
        .days_in_month() as u32;
    let day = day.min(days_in_month);
    let day = i8::try_from(day).ok()?;

    let weekday_part = weekday
        .map(|weekday| format!("{weekday}, "))
        .unwrap_or_default();
    let month_name = MONTHS[(month - 1) as usize];
    let normalized = format!("{weekday_part}{day:02} {month_name} {year:04} {time} {offset}");
    let format = match (weekday.is_some(), fields[3].matches(':').count()) {
        (true, 2) => "%a, %d %b %Y %H:%M:%S %z",
        (true, 1) => "%a, %d %b %Y %H:%M %z",
        (false, 2) => "%d %b %Y %H:%M:%S %z",
        (false, 1) => "%d %b %Y %H:%M %z",
        _ => return None,
    };

    let parsed = k8s_openapi::jiff::fmt::strtime::parse(format, &normalized).ok()?;
    let timestamp = parsed.to_timestamp().ok()?;
    if rollover {
        // Java's SMART resolver treats 24:00:00 as the start of the next day.
        Timestamp::from_millisecond(timestamp.as_millisecond().checked_add(MILLIS_PER_DAY)?).ok()
    } else {
        Some(timestamp)
    }
}

fn parse_digits(token: &str) -> Option<u32> {
    if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    token.parse().ok()
}

fn month_number(token: &str) -> Option<u32> {
    MONTHS
        .iter()
        .position(|month| month.eq_ignore_ascii_case(token))
        .map(|index| index as u32 + 1)
}

/// Fabric8 accepts "GMT" and numeric offsets in "+HHMM" or "+HH" form; a colon
/// separator is not accepted. Normalize the two-digit hour form to "+HH00" for
/// Jiff's `%z`.
fn normalize_offset(zone: &str) -> Option<String> {
    if zone.eq_ignore_ascii_case("GMT") {
        return Some("+0000".to_string());
    }
    let bytes = zone.as_bytes();
    let sign = match bytes.first()? {
        b'+' | b'-' => bytes[0],
        _ => return None,
    };
    let digits = &bytes[1..];
    if !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let (hour, minute) = match digits.len() {
        2 => ((digits[0] - b'0') * 10 + (digits[1] - b'0'), 0u8),
        4 => (
            (digits[0] - b'0') * 10 + (digits[1] - b'0'),
            (digits[2] - b'0') * 10 + (digits[3] - b'0'),
        ),
        _ => return None,
    };
    // Java's ZoneOffset accepts at most +-18:00, and 18:00 only exactly.
    if hour > 18 || minute > 59 || (hour == 18 && minute != 0) {
        return None;
    }
    match digits.len() {
        2 => Some(format!("{}{}00", sign as char, &zone[1..])),
        4 => Some(zone.to_string()),
        _ => None,
    }
}

/// Java parses each numeric field leniently (variable width) and resolves with
/// SMART: minute/second must be in range, and only 24:00:00 rolls over.
fn normalize_time(token: &str) -> Option<(String, bool)> {
    let parts: Vec<&str> = token.split(':').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return None;
    }
    let hour = parse_digits(parts[0])?;
    let minute = parse_digits(parts[1])?;
    let second = if parts.len() == 3 {
        parse_digits(parts[2])?
    } else {
        0
    };
    if minute > 59 || second > 59 {
        return None;
    }
    let rollover = hour == 24 && minute == 0 && second == 0;
    if hour > 24 || (hour == 24 && !rollover) {
        return None;
    }
    let hour = if rollover { 0 } else { hour };
    let time = if parts.len() == 3 {
        format!("{hour:02}:{minute:02}:{second:02}")
    } else {
        format!("{hour:02}:{minute:02}")
    };
    Some((time, rollover))
}

pub(crate) fn is_retryable_transport(error: &kube::Error) -> bool {
    match error {
        kube::Error::HyperError(error) => hyper_transport(error),
        kube::Error::Service(error) => service_transport(error.as_ref()),
        _ => false,
    }
}

fn hyper_transport(error: &hyper::Error) -> bool {
    error.is_closed()
        || error.is_incomplete_message()
        || error.is_timeout()
        || error.is_parse()
        || error
            .source()
            .is_some_and(|source| source.is::<std::io::Error>())
}

fn service_transport(error: &(dyn StdError + Send + Sync + 'static)) -> bool {
    if contains_tls_trust_failure(error) {
        return false;
    }
    if let Some(legacy) = error.downcast_ref::<hyper_util::client::legacy::Error>() {
        if legacy.is_connect() {
            return true;
        }
        // SendRequest and ChannelClosed wrap the underlying hyper error.
        // Canceled and user/configuration errors have no source and are not
        // transport failures.
        return legacy
            .source()
            .and_then(|source| source.downcast_ref::<hyper::Error>())
            .is_some_and(hyper_transport);
    }
    if let Some(hyper) = error.downcast_ref::<hyper::Error>() {
        return hyper_transport(hyper);
    }
    error.downcast_ref::<std::io::Error>().is_some()
}

fn contains_tls_trust_failure(error: &(dyn StdError + 'static)) -> bool {
    if let Some(rustls_error) = error.downcast_ref::<tokio_rustls::rustls::Error>() {
        return matches!(
            rustls_error,
            tokio_rustls::rustls::Error::InvalidCertificate(_)
                | tokio_rustls::rustls::Error::NoCertificatesPresented
        );
    }
    // `io::Error::source` delegates to the wrapped error's own source, so the
    // rustls error stored by `io::Error::other` is reachable through get_ref.
    error
        .downcast_ref::<std::io::Error>()
        .and_then(std::io::Error::get_ref)
        .map(|inner| inner as &(dyn StdError + 'static))
        .or_else(|| error.source())
        .is_some_and(contains_tls_trust_failure)
}
