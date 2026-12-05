use crate::{
    CliError,
    client::{ClientError, ControlPlaneClient},
};
use nanofaas_protocol::java_duration::parse_nanos;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};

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
        let (body, _) = client
            .get_execution_json(execution_id)
            .await
            .map_err(ClientError::into_cli)?;
        println!("{}", String::from_utf8_lossy(&body).trim());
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
        let result = timeout_at(deadline, client.get_execution_json(execution_id))
            .await
            .map_err(|_| timed_out())?;
        if Instant::now() >= deadline {
            return Err(timed_out());
        }
        let (_, value) = result.map_err(ClientError::into_cli)?;
        println!("{value}");
        if matches!(
            value.get("status").and_then(serde_json::Value::as_str),
            Some("success" | "error" | "timeout")
        ) {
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
