//! Reusable runtime-configuration patch validation.

use serde_json::{Map, Value};

pub const ADMISSION_LIMIT_KEYS: [&str; 7] = [
    "rateMaxPerSecond",
    "maxExecutionsGlobal",
    "maxExecutionsPerFunction",
    "maxCanonicalInputBytesGlobal",
    "maxCanonicalInputBytesPerFunction",
    "maxWaitersGlobal",
    "maxWaitersPerFunction",
];

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmissionLimits {
    pub rate_max_per_second: i32,
    pub executions_global: u64,
    pub executions_per_function: u64,
    pub input_bytes_global: u64,
    pub input_bytes_per_function: u64,
    pub waiters_global: u64,
    pub waiters_per_function: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidationErrors(pub Vec<String>);

/// Applies a control-plane patch and enforces the Java-compatible cross-field limits.
pub fn apply_admission_patch(
    mut limits: AdmissionLimits,
    values: &Map<String, Value>,
) -> Result<AdmissionLimits, ValidationErrors> {
    if values.is_empty() {
        return Err(ValidationErrors(vec![
            "control-plane patch must not be empty".into(),
        ]));
    }
    if values
        .keys()
        .any(|key| !ADMISSION_LIMIT_KEYS.contains(&key.as_str()))
    {
        return Err(ValidationErrors(vec![
            "control-plane patch contains unsupported keys".into(),
        ]));
    }
    let mut errors = Vec::new();
    if let Some(value) = values.get(ADMISSION_LIMIT_KEYS[0]) {
        if let Some(rate) = positive_integer(value).and_then(|value| i32::try_from(value).ok()) {
            limits.rate_max_per_second = rate;
        } else {
            errors.push("rateMaxPerSecond must be a positive integer".into());
        }
    }
    let fields = [
        &mut limits.executions_global,
        &mut limits.executions_per_function,
        &mut limits.input_bytes_global,
        &mut limits.input_bytes_per_function,
        &mut limits.waiters_global,
        &mut limits.waiters_per_function,
    ];
    for (field, key) in fields.into_iter().zip(&ADMISSION_LIMIT_KEYS[1..]) {
        if let Some(value) = values.get(*key) {
            if let Some(value) = positive_integer(value) {
                *field = value;
            } else {
                errors.push(format!("{key} must be a positive integer"));
            }
        }
    }
    for ((global, per_function), keys) in [
        (limits.executions_global, limits.executions_per_function),
        (limits.input_bytes_global, limits.input_bytes_per_function),
        (limits.waiters_global, limits.waiters_per_function),
    ]
    .into_iter()
    .zip(ADMISSION_LIMIT_KEYS[1..].as_chunks::<2>().0)
    {
        if per_function > global {
            errors.push(format!("{} must not exceed {}", keys[1], keys[0]));
        }
    }
    if errors.is_empty() {
        Ok(limits)
    } else {
        Err(ValidationErrors(errors))
    }
}

fn positive_integer(value: &Value) -> Option<u64> {
    let number = value.as_number()?;
    let integer = if let Some(value) = number.as_i64() {
        value
    } else {
        if !number.as_str().contains(['.', 'e', 'E']) {
            return None;
        }
        let value = number.as_f64()?;
        if value.fract() != 0.0 {
            return None;
        }
        value.to_string().parse::<i64>().ok()?
    };
    u64::try_from(integer).ok().filter(|value| *value > 0)
}
