use crate::CliError;
use crate::client::{ControlPlaneClient, InvokeOutcome};
use crate::input::{MAX_INPUT_BYTES, normalize_path, read_file_capped};
use base64::Engine as _;
use serde_json::{Number, Value};
use std::fs;
use std::path::{Path, PathBuf};

struct Payload {
    description: String,
    input: Value,
    expected: Value,
    expected_status: i32,
}

pub(crate) async fn run(
    client: ControlPlaneClient,
    function: &str,
    path: &Path,
    timeout_ms: Option<i64>,
) -> Result<i32, CliError> {
    let files = payload_files(path)?;
    let mut passed = 0;
    let mut failed = 0;
    for file in files {
        let payload = read_payload(&file)?;
        let name = file.file_name().unwrap_or_default().to_string_lossy();
        let outcome = match client
            .invoke_sync(
                function,
                payload.input,
                Default::default(),
                None,
                None,
                timeout_ms,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                println!("❌ {name} - invocation failed: {}", error.message());
                failed += 1;
                continue;
            }
        };
        if report_case(
            &name,
            &payload.description,
            payload.expected_status,
            &payload.expected,
            outcome,
        ) {
            passed += 1;
        } else {
            failed += 1;
        }
    }
    println!("{passed} passed, {failed} failed");
    Ok(i32::from(failed != 0))
}

fn report_case(
    name: &str,
    description: &str,
    expected_status: i32,
    expected: &Value,
    outcome: InvokeOutcome,
) -> bool {
    let InvokeOutcome {
        http_status,
        response,
    } = outcome;
    let status = response.status.as_deref().unwrap_or("null");
    if !status.eq_ignore_ascii_case("success") {
        println!("❌ {name} - {description}");
        println!("  http status: {http_status}\n  status: {status}");
        if let Some(error) = response.error {
            println!("  error:  {}", serde_json::json!(error));
        }
        return false;
    }

    let actual = response.output.as_ref().unwrap_or(&Value::Null);
    if i32::from(http_status) != expected_status {
        println!("❌ {name} - {description}");
        println!(
            "  expected http status: {expected_status}\n  actual http status:   {http_status}\n  output: {actual}"
        );
        return false;
    }
    if same_json(actual, expected) {
        println!("✅ {name} - {description}");
        return true;
    }
    println!("❌ {name} - {description}");
    println!("  expected: {expected}\n  actual:   {actual}");
    false
}

fn payload_files(source: &Path) -> Result<Vec<PathBuf>, CliError> {
    if source.is_file() {
        return Ok(vec![source.to_owned()]);
    }
    if !source.is_dir() {
        return Err(CliError::Runtime(format!(
            "Payload path does not exist: {}",
            source.display()
        )));
    }
    let fail = || CliError::Runtime(format!("Failed to list payloads: {}", source.display()));
    let mut files = Vec::new();
    for entry in fs::read_dir(source).map_err(|_| fail())? {
        let entry = entry.map_err(|_| fail())?;
        if entry.file_name().to_string_lossy().ends_with(".json") && entry.path().is_file() {
            files.push(entry.path());
        }
    }
    if files.is_empty() {
        return Err(CliError::Runtime(format!(
            "No JSON payload files found in: {}",
            source.display()
        )));
    }
    files.sort_by(|left, right| {
        left.file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .encode_utf16()
            .cmp(
                right
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .encode_utf16(),
            )
    });
    Ok(files)
}

fn read_payload(file: &Path) -> Result<Payload, CliError> {
    let message = || format!("Invalid payload JSON: {}", file.display());
    let bytes = read_file_capped(
        file,
        MAX_INPUT_BYTES,
        message(),
        format!(
            "Payload exceeds {MAX_INPUT_BYTES}-byte limit: {}",
            file.display()
        ),
    )?;
    let payload: Value =
        serde_json::from_slice(&bytes).map_err(|_| CliError::Runtime(message()))?;
    let Value::Object(mut object) = payload else {
        return Err(CliError::Runtime(format!(
            "Payload must be a JSON object: {}",
            file.display()
        )));
    };
    let mut required = |field| {
        object.remove(field).ok_or_else(|| {
            CliError::Runtime(format!(
                "Payload missing required field '{field}': {}",
                file.display()
            ))
        })
    };
    let input = required("input")?;
    let expected = required("expected")?;
    let description = match object.get("description") {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Object(_) | Value::Array(_)) => String::new(),
        Some(value) if !value.is_null() => value.to_string(),
        _ => file
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned(),
    };
    let input = match input.as_str().and_then(|text| text.strip_prefix('@')) {
        Some(reference) => read_reference(
            file,
            reference,
            object.get("input-encoding").and_then(Value::as_str),
        )?,
        None => input,
    };
    let expected_status = object
        .get("expectedStatusCode")
        .and_then(status_code)
        .unwrap_or(200);
    Ok(Payload {
        description,
        input,
        expected,
        expected_status,
    })
}

fn read_reference(file: &Path, reference: &str, encoding: Option<&str>) -> Result<Value, CliError> {
    let directory = file
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let path = normalize_path(directory.join(reference));
    let message = || format!("Failed to read input reference: @{reference}");
    let bytes = read_file_capped(
        &path,
        MAX_INPUT_BYTES,
        message(),
        format!("Input reference exceeds {MAX_INPUT_BYTES}-byte limit: @{reference}"),
    )?;
    if encoding.is_some_and(|value| value.eq_ignore_ascii_case("base64")) {
        return Ok(Value::String(
            base64::engine::general_purpose::STANDARD.encode(bytes),
        ));
    }
    if path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_ascii_lowercase()
        .ends_with(".json")
    {
        serde_json::from_slice(&bytes).map_err(|_| CliError::Runtime(message()))
    } else {
        String::from_utf8(bytes)
            .map(Value::String)
            .map_err(|_| CliError::Runtime(message()))
    }
}

fn status_code(value: &Value) -> Option<i32> {
    match value {
        Value::Bool(value) => Some(i32::from(*value)),
        Value::String(value) => value
            .trim()
            .parse::<i32>()
            .ok()
            .or_else(|| value.trim().parse::<f64>().ok().map(|number| number as i32)),
        Value::Number(number) => number
            .as_i64()
            .map(|number| number as i32)
            .or_else(|| number.as_u64().map(|number| number as i32))
            .or_else(|| number.as_f64().map(|number| number as i32)),
        _ => None,
    }
}

fn same_json(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .all(|(key, value)| right.get(key).is_some_and(|other| same_json(value, other)))
        }
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| same_json(left, right))
        }
        (Value::Number(left), Value::Number(right)) => same_number(left, right),
        _ => left == right,
    }
}

// Jackson compares floating nodes as doubles and keeps them distinct from
// integral nodes. serde_json keeps the original number lexemes in this CLI.
fn same_number(left: &Number, right: &Number) -> bool {
    let decimal = |number: &Number| number.as_str().contains(['.', 'e', 'E']);
    match (decimal(left), decimal(right)) {
        (true, true) => {
            left == right
                || left
                    .as_f64()
                    .zip(right.as_f64())
                    .is_some_and(|(left, right)| left.to_bits() == right.to_bits())
        }
        (false, false) => {
            left == right
                || left
                    .as_i64()
                    .zip(right.as_i64())
                    .is_some_and(|(left, right)| left == right)
        }
        _ => false,
    }
}
