use std::borrow::Cow;
use std::fmt::Write as _;
use std::io::Write as _;
use std::time::SystemTime;

use serde::Serialize;
use serde_json::{Map, Value};

use crate::config::{LogFormat, LogLevel, LoggingConfig};
use crate::java_text::java_is_blank;
use crate::utc_time::format_rfc3339;
use nanofaas_core_api::log_events::{self, Level};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogEvent<'a> {
    level: LogLevel,
    logger: &'a str,
    message: &'a str,
    #[serde(skip_serializing_if = "absent")]
    pub execution_id: Option<&'a str>,
    #[serde(skip_serializing_if = "absent")]
    pub trace_id: Option<&'a str>,
    #[serde(skip_serializing_if = "absent")]
    pub function_name: Option<&'a str>,
    #[serde(skip_serializing_if = "absent")]
    pub event: Option<&'a str>,
    #[serde(skip_serializing_if = "nonpositive_attempt")]
    pub attempt: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attributes: Option<&'a Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exception: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonRecord<'a> {
    schema_version: u8,
    timestamp: &'a str,
    service: &'a str,
    #[serde(flatten)]
    event: &'a LogEvent<'a>,
}

fn absent(value: &Option<&str>) -> bool {
    value.is_none_or(java_is_blank)
}

fn nonpositive_attempt(value: &Option<i32>) -> bool {
    value.is_none_or(|attempt| attempt < 1)
}

impl<'a> LogEvent<'a> {
    pub(crate) fn new(level: LogLevel, logger: &'a str, message: &'a str) -> Self {
        Self {
            level,
            logger,
            message,
            execution_id: None,
            trace_id: None,
            function_name: None,
            event: None,
            attempt: None,
            attributes: None,
            exception: None,
        }
    }

    pub(crate) fn emit(&self, config: &LoggingConfig) {
        if self.level < config.level {
            return;
        }
        let timestamp = format_rfc3339(SystemTime::now());
        if let Ok(line) = self.encode(config, &timestamp) {
            let _ = writeln!(std::io::stdout().lock(), "{}", single_line(&line));
            log_events::record(match self.level {
                LogLevel::Trace => Level::Trace,
                LogLevel::Debug => Level::Debug,
                LogLevel::Info => Level::Info,
                LogLevel::Warn => Level::Warn,
                LogLevel::Error | LogLevel::Fatal | LogLevel::Off => Level::Error,
            });
        }
    }

    fn encode(&self, config: &LoggingConfig, timestamp: &str) -> serde_json::Result<String> {
        match config.format {
            LogFormat::Json => serde_json::to_string(&JsonRecord {
                schema_version: 1,
                timestamp,
                service: &config.service,
                event: self,
            }),
            LogFormat::Text => {
                let mut line = format!(
                    "{timestamp} {} {} {}",
                    self.level.as_str(),
                    config.service,
                    self.logger
                );
                for (key, value) in [
                    ("executionId", self.execution_id),
                    ("traceId", self.trace_id),
                    ("functionName", self.function_name),
                    ("event", self.event),
                ] {
                    if let Some(value) = value.filter(|value| !java_is_blank(value)) {
                        let _ = write!(line, " {key}={value}");
                    }
                }
                if let Some(attempt) = self.attempt.filter(|attempt| *attempt > 0) {
                    let _ = write!(line, " attempt={attempt}");
                }
                let _ = write!(line, " - {}", self.message);
                if let Some(attributes) = self.attributes {
                    let _ = write!(line, " attributes={}", serde_json::to_string(attributes)?);
                }
                if let Some(exception) = self.exception {
                    let _ = write!(line, " exception={exception}");
                }
                Ok(line)
            }
        }
    }
}

pub(crate) fn single_line(text: &str) -> Cow<'_, str> {
    const SEPARATORS: [char; 5] = ['\r', '\n', '\u{0085}', '\u{2028}', '\u{2029}'];
    if !text.contains(SEPARATORS) {
        return Cow::Borrowed(text);
    }
    let mut line = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\r' => line.push_str("\\r"),
            '\n' => line.push_str("\\n"),
            '\u{0085}' => line.push_str("\\u0085"),
            '\u{2028}' => line.push_str("\\u2028"),
            '\u{2029}' => line.push_str("\\u2029"),
            other => line.push(other),
        }
    }
    Cow::Owned(line)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CORPUS: &str = include_str!("../../../../../../tools/java-oracles/logging-corpus.json");

    #[test]
    fn console_log_matches_the_shared_sdk_corpus() {
        let config = LoggingConfig {
            format: LogFormat::Json,
            service: "function-runtime".into(),
            ..LoggingConfig::default()
        };
        let corpus: Value = serde_json::from_str(CORPUS).unwrap();
        for case in corpus["cases"].as_array().unwrap() {
            let input = &case["input"];
            let expected = &case["expected"];
            let level = match input["level"].as_str().unwrap() {
                "INFO" => LogLevel::Info,
                "WARN" => LogLevel::Warn,
                "ERROR" => LogLevel::Error,
                other => panic!("unmapped corpus level {other}"),
            };
            let mut event = LogEvent::new(level, "contract", input["message"].as_str().unwrap());
            event.execution_id = input["executionId"].as_str();
            event.trace_id = input["traceId"].as_str();
            event.attributes = input["attributes"].as_object();
            event.exception = input["exception"].as_str();
            let timestamp = expected["timestamp"].as_str().unwrap();
            let encoded = event.encode(&config, timestamp).unwrap();
            let line = single_line(&encoded);
            assert_eq!(line.lines().count(), 1);
            let record: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(&record, expected, "{}", case["name"]);
        }
    }

    #[test]
    fn console_log_keeps_each_format_to_one_line() {
        let mut config = LoggingConfig::default();
        let message = "first\r\nsecond\u{0085}third\u{2028}fourth\u{2029}fifth";
        let mut event = LogEvent::new(LogLevel::Info, "scheduler", message);
        event.trace_id = Some(" ");
        event.attempt = Some(0);
        let timestamp = "2026-10-10T10:00:00Z";
        let text = event.encode(&config, timestamp).unwrap();
        assert_eq!(
            single_line(&text),
            r"2026-10-10T10:00:00Z INFO control-plane scheduler - first\r\nsecond\u0085third\u2028fourth\u2029fifth"
        );
        assert!(matches!(single_line("clean"), Cow::Borrowed(_)));

        config.format = LogFormat::Json;
        for logger in ["common", "execution-runtime", "offload", "p2p-discovery"] {
            event.logger = logger;
            let json = event.encode(&config, timestamp).unwrap();
            let line = single_line(&json);
            assert_eq!(line.lines().count(), 1);
            let record: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(record["service"], "control-plane");
            assert_eq!(record["logger"], logger);
            assert_eq!(record["message"], message);
            assert!(record.get("executionId").is_none());
            assert!(record.get("traceId").is_none());
            assert!(record.get("attempt").is_none());
        }
    }
}
