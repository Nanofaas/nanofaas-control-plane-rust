use crate::{
    CliError,
    client::{ClientError, ControlPlaneClient},
    spec::ErrorInfo,
};
use nanofaas_protocol::java_duration::parse_nanos;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Number, Value, value::RawValue};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecutionStatus {
    execution_id: Option<String>,
    status: Option<String>,
    #[serde(default, deserialize_with = "timestamp")]
    started_at: Option<Box<RawValue>>,
    #[serde(default, deserialize_with = "timestamp")]
    finished_at: Option<Box<RawValue>>,
    output: Option<Value>,
    error: Option<ErrorInfo>,
    #[serde(default, deserialize_with = "cold_start")]
    cold_start: bool,
    init_duration_ms: Option<i64>,
    status_code: Option<i32>,
    headers: Option<Map<String, Value>>,
    encoding: Option<String>,
}

fn timestamp<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<RawValue>>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum WireTimestamp {
        Iso(String),
        Epoch(Number),
    }

    let Some(value) = Option::<WireTimestamp>::deserialize(deserializer)? else {
        return Ok(None);
    };
    let number = match value {
        WireTimestamp::Iso(value) => {
            let time: jiff::Timestamp = value.parse().map_err(serde::de::Error::custom)?;
            epoch_seconds(time.as_nanosecond())
        }
        WireTimestamp::Epoch(value) => epoch_seconds(
            decimal_nanos(value.as_str())
                .ok_or_else(|| serde::de::Error::custom("epoch timestamp out of range"))?,
        ),
    };
    RawValue::from_string(number)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn decimal_nanos(value: &str) -> Option<i128> {
    let (negative, value) = match value.strip_prefix('-') {
        Some(magnitude) => (true, magnitude),
        None => (false, value),
    };
    let (mantissa, exponent) = match value.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (value, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    // The JSON number has already been validated. Keep the nanosecond
    // positions and truncate any remaining digits toward zero, like Jackson.
    let places = (whole.len() as i64)
        .saturating_add(exponent)
        .saturating_add(9);
    if places <= 0 {
        return Some(0);
    }
    let digits = whole.bytes().chain(fraction.bytes());
    let zeros = digits.clone().take_while(|digit| *digit == b'0').count() as i64;
    let places = places.saturating_sub(zeros);
    if places <= 0 || zeros as usize == whole.len() + fraction.len() {
        return Some(0);
    }
    if places > 39 {
        return None;
    }
    let magnitude = digits
        .skip(zeros as usize)
        .chain(std::iter::repeat(b'0'))
        .take(places as usize)
        .try_fold(0i128, |value, digit| {
            value.checked_mul(10)?.checked_add(i128::from(digit - b'0'))
        })?;
    Some(if negative { -magnitude } else { magnitude })
}

fn epoch_seconds(nanos: i128) -> String {
    if nanos == 0 {
        return "0.0".into();
    }
    let sign = if nanos < 0 { "-" } else { "" };
    let magnitude = nanos.unsigned_abs();
    // Jackson prints values smaller than one microsecond in scientific notation.
    if magnitude < 1_000 {
        let digits = magnitude.to_string();
        let exponent = 10 - digits.len();
        let (first, rest) = digits.split_at(1);
        return if rest.is_empty() {
            format!("{sign}{first}E-{exponent}")
        } else {
            format!("{sign}{first}.{rest}E-{exponent}")
        };
    }
    let seconds = magnitude / 1_000_000_000;
    let fraction = magnitude % 1_000_000_000;
    format!("{sign}{seconds}.{fraction:09}")
}

fn cold_start<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    Ok(Option::<bool>::deserialize(deserializer)?.unwrap_or_default())
}

fn print_status(body: &[u8]) -> Result<Option<String>, CliError> {
    let status: ExecutionStatus = serde_json::from_slice(body)
        .map_err(|_| ClientError::Parse("Failed to parse JSON").into_cli())?;
    let json = serde_json::to_string(&status)
        .map_err(|error| CliError::Runtime(format!("Failed to serialize JSON: {error}")))?;
    println!("{json}");
    Ok(status.status)
}

#[derive(Debug)]
pub(crate) struct Watch {
    interval: Duration,
    timeout: Duration,
}

impl Watch {
    pub(crate) fn parse(interval: &str, timeout: &str) -> Result<Self, CliError> {
        let invalid =
            |option, value| CliError::Runtime(format!("Invalid {option} duration: {value}"));
        let interval = parse_nanos(interval)
            // Java's polling sleep takes whole milliseconds.
            .and_then(|nanos| i64::try_from(nanos / 1_000_000).ok())
            .and_then(|millis| u64::try_from(millis).ok())
            .map(Duration::from_millis)
            .ok_or_else(|| invalid("--interval", interval))?;
        let timeout = parse_nanos(timeout)
            .and_then(|nanos| i64::try_from(nanos).ok())
            .map(|nanos| Duration::from_nanos(nanos.max(0) as u64))
            .ok_or_else(|| invalid("--timeout", timeout))?;
        Ok(Self { interval, timeout })
    }
}

pub(crate) async fn get(
    client: ControlPlaneClient,
    execution_id: &str,
    watch: Option<Watch>,
) -> Result<i32, CliError> {
    let Some(watch) = watch else {
        let body = client
            .get_execution_body(execution_id)
            .await
            .map_err(ClientError::into_cli)?;
        print_status(&body)?;
        return Ok(0);
    };

    let deadline = Instant::now()
        .checked_add(watch.timeout)
        .ok_or_else(|| CliError::Runtime("Watch timeout is out of range".to_string()))?;
    let timed_out = || CliError::Runtime(format!("Timeout waiting for execution: {execution_id}"));
    loop {
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        let result = timeout_at(deadline, client.get_execution_body(execution_id))
            .await
            .map_err(|_| timed_out())?;
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        let status = print_status(&result.map_err(ClientError::into_cli)?)?;
        if matches!(status.as_deref(), Some("success" | "error" | "timeout")) {
            return Ok(0);
        }
        sleep(
            watch
                .interval
                .min(deadline.saturating_duration_since(Instant::now())),
        )
        .await;
    }
}

pub(crate) fn invoke(
    globals: &crate::GlobalOptions,
    name: String,
    data: String,
    timeout_ms: Option<i64>,
    trace_id: Option<String>,
    idempotency_key: Option<String>,
    options: crate::client::InvocationOptions,
) -> Result<i32, CliError> {
    use crate::{input, run_http};
    let input = input::read_json_input(&data)?;
    run_http(globals, |client| async move {
        let outcome = client
            .invoke_sync(
                &name,
                input,
                options,
                idempotency_key.as_deref(),
                trace_id.as_deref(),
                timeout_ms,
            )
            .await
            .map_err(ClientError::into_cli)?;
        if outcome.http_status == 204 {
            println!("{{\"statusCode\":204}}");
        } else {
            let json = serde_json::to_string(&outcome.response)
                .map_err(|error| CliError::Runtime(format!("Failed to serialize JSON: {error}")))?;
            println!("{json}");
        }
        Ok(if (200..=299).contains(&outcome.http_status) {
            0
        } else {
            1
        })
    })
}

pub(crate) const HELP_INVOKE: &str = "\
Usage: nanofaas invoke <name> -d <data> [options]

Options:
  -d, --data <data>          JSON payload, @file, or @- for stdin (required).
  --timeout-ms <millis>      X-Timeout-Ms header.
  --metadata KEY=VALUE       Request metadata (repeatable).
  --trace-id <id>            X-Trace-Id header.
  --idempotency-key <key>    Idempotency-Key header.
  --endpoint <url>           Control-plane base URL.
  --config <path>            Config file.
";

pub(crate) const HELP_EXEC: &str = "\
Usage: nanofaas exec <subcommand> [<args>]

Subcommands:
  get      Get execution status/result by id.
";

pub(crate) const HELP_EXEC_GET: &str = "\
Usage: nanofaas exec get <execution-id> [--watch] [--endpoint <url>] [--config <path>]

Options:
  --watch                 Print statuses until the execution finishes.
  --interval <duration>   Polling interval (default: PT1S).
  --timeout <duration>    Overall polling timeout (default: PT5M).
";
