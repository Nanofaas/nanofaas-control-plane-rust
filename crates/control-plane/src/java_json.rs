//! Shared JSON decoding for bounded Java wire records.

use std::fmt;

use serde::de::{Error as _, MapAccess, Visitor, value::MapAccessDeserializer};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

pub(crate) struct JsonObject<T>(pub(crate) T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for JsonObject<T> {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        object(decoder).map(Self)
    }
}

/// Require named fields even when a derived Serde struct also accepts arrays.
pub(crate) fn object<'de, D, T>(decoder: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Object<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a JSON object with named fields")
        }

        fn visit_map<A: MapAccess<'de>>(self, entries: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(entries))
        }
    }
    decoder.deserialize_map(Object(std::marker::PhantomData))
}

pub(crate) fn finite_number<'de, D: Deserializer<'de>>(decoder: D) -> Result<f64, D::Error> {
    let raw = <&RawValue>::deserialize(decoder)?.get();
    if !bounded_digits(raw) {
        return Err(D::Error::custom("number exceeds 64 digits"));
    }
    raw.parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| D::Error::custom("expected a finite number"))
}

fn bounded_digits(raw: &str) -> bool {
    raw.bytes().filter(u8::is_ascii_digit).take(65).count() <= 64
}

/// Convert an already validated JSON decimal number in seconds to nanos.
/// Keep all decimal digits until truncating subnanosecond precision.
#[cfg(any(feature = "offload-runtime-preview", test))]
pub(crate) fn decimal_seconds_nanos(raw: &str) -> Option<i128> {
    if !bounded_digits(raw) {
        return None;
    }
    let (negative, raw) = raw
        .strip_prefix('-')
        .map_or((false, raw), |raw| (true, raw));
    let (number, exponent) = match raw.split_once(['e', 'E']) {
        Some((number, exponent)) => (number, exponent.parse::<i32>().ok()?),
        None => (raw, 0),
    };
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let scale = i64::from(exponent) + 9 - i64::try_from(fraction.len()).ok()?;
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    let weight = if scale >= 0 {
        digits
            .parse::<i128>()
            .ok()?
            .checked_mul(10_i128.checked_pow(u32::try_from(scale).ok()?)?)?
    } else {
        let count = digits.len().saturating_sub(usize::try_from(-scale).ok()?);
        if count == 0 {
            0
        } else {
            digits.get(..count)?.parse().ok()?
        }
    };
    if negative {
        weight.checked_neg()
    } else {
        Some(weight)
    }
}
