mod client;
mod command;

pub use client::{Method, Request, ResponseError, response};
pub use command::{
    Command, HELP_CONFIG, HELP_CONFIG_GET, HELP_CONFIG_PATCH, HELP_CONFIG_VALIDATE, run,
};

use serde_json::{Map, Value};

#[derive(Debug, Eq, PartialEq)]
pub struct ConfigInput {
    pub expected_revision: Option<i64>,
    pub values: Map<String, Value>,
}

/// Parses the YAML form accepted by `config validate` and `config patch`.
pub fn parse_yaml(bytes: &[u8]) -> Result<ConfigInput, String> {
    let Value::Object(mut object) = serde_yaml::from_slice::<Value>(bytes)
        .map_err(|error| format!("Failed to parse runtime config YAML: {error}"))?
    else {
        return Err("Runtime config input must be a YAML object".into());
    };
    let Some(revision) = object.remove("expectedRevision") else {
        return Ok(ConfigInput {
            expected_revision: None,
            values: object,
        });
    };
    let Some(Value::Object(values)) = object.remove("values") else {
        return Err("Runtime config 'values' must be an object".into());
    };
    let expected_revision = if revision.is_null() {
        None
    } else {
        Some(
            revision
                .as_i64()
                .ok_or_else(|| "Runtime config 'expectedRevision' must be an integer".to_owned())?,
        )
    };
    Ok(ConfigInput {
        expected_revision,
        values,
    })
}
