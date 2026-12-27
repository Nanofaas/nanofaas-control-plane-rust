//! `GET /v1/metrics`: the recent past of the metrics listed in `nanofaas.metrics.keep`, as rows.

use crate::api::api_error;
use crate::function_usage;
use crate::metric_history::{
    KEPT_SECONDS, MetricHistory, Row, RowsError, TICK_SECONDS, USAGE_TICK_SECONDS,
};
use crate::prometheus::Labels;
use crate::utc_time::format_rfc3339;
use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, routing::get};
use serde::Serialize;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

const MAX_NAMES: usize = 20;

pub(crate) fn routes<S>(history: Arc<MetricHistory>) -> Router<S> {
    Router::new()
        .route("/v1/metrics", get(metrics))
        .with_state(history)
}

/// The values of a row follow the order of the names.
#[derive(Serialize)]
struct MetricsResponse {
    labels: Labels,
    names: Vec<String>,
    rows: Vec<RowResponse>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RowResponse {
    from: String,
    to: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation: Option<u64>,
    configuration_changed: bool,
    values: Vec<Option<f64>>,
}

impl From<Row> for RowResponse {
    fn from(row: Row) -> Self {
        let time = |seconds| {
            format_rfc3339(UNIX_EPOCH + Duration::from_secs(seconds)).replace(".000000000", "")
        };
        Self {
            from: time(row.from),
            to: time(row.to),
            generation: row.generation,
            configuration_changed: row.configuration_changed,
            values: row.values,
        }
    }
}

struct Question {
    names: Vec<String>,
    labels: Labels,
    period: u64,
    step: u64,
}

async fn metrics(State(history): State<Arc<MetricHistory>>, RawQuery(query): RawQuery) -> Response {
    let query = query.unwrap_or_default();
    let question = match question(&query, history.keep()) {
        Ok(question) => question,
        Err(message) => return bad_request(&message),
    };
    let Question {
        names,
        labels,
        period,
        step,
    } = question;
    match history.rows(&names, &labels, period, step) {
        Ok(rows) => {
            let rows = rows.into_iter().map(RowResponse::from).collect();
            Json(MetricsResponse {
                labels,
                names,
                rows,
            })
            .into_response()
        }
        Err(RowsError::NoSeries(message)) => {
            api_error(StatusCode::NOT_FOUND, "NOT_FOUND", &message)
        }
        Err(RowsError::Ambiguous(message)) => bad_request(&message),
    }
}

fn bad_request(message: &str) -> Response {
    api_error(StatusCode::BAD_REQUEST, "BAD_REQUEST", message)
}

/// Every parameter that is not `name`, `period` or `step` is a label.
fn question(query: &str, keep: &BTreeSet<String>) -> Result<Question, String> {
    let mut names = Vec::new();
    let mut labels = Labels::new();
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        if key == "name" {
            names.push(value.into_owned());
        } else if labels.insert(key.to_string(), value.into_owned()).is_some() {
            return Err(format!("{key} is given more than once"));
        }
    }
    if names.is_empty() || names.len() > MAX_NAMES || names.iter().any(String::is_empty) {
        return Err(format!("name must be given from 1 to {MAX_NAMES} times"));
    }
    if let Some(name) = names.iter().find(|name| !keep.contains(*name)) {
        return Err(format!(
            "{name} is not kept: add it to nanofaas.metrics.keep"
        ));
    }
    let mut seconds = |name: &str, otherwise| match labels.remove(name) {
        None => Ok(otherwise),
        Some(value) => duration(&value).ok_or_else(|| {
            format!("{name} must be a number of seconds or minutes, such as 15s or 10m")
        }),
    };
    let period = seconds("period", KEPT_SECONDS)?;
    let step = seconds("step", USAGE_TICK_SECONDS)?;
    let (tick, reason) = if names.iter().any(|name| function_usage::publishes(name)) {
        (
            USAGE_TICK_SECONDS,
            ", how often the usage of functions is read",
        )
    } else {
        (TICK_SECONDS, "")
    };
    if step == 0 || step % tick != 0 {
        return Err(format!("step must be a multiple of {tick}s{reason}"));
    }
    if period < step || period > KEPT_SECONDS {
        let longest = KEPT_SECONDS / 60;
        return Err(format!("period must be from one step to {longest}m"));
    }
    Ok(Question {
        names,
        labels,
        period,
        step,
    })
}

fn duration(value: &str) -> Option<u64> {
    let (digits, unit) = match value.strip_suffix('s') {
        Some(digits) => (digits, 1),
        None => (value.strip_suffix('m')?, 60),
    };
    let valid = matches!(digits.len(), 1..=6) && digits.bytes().all(|it| it.is_ascii_digit());
    valid
        .then(|| digits.parse::<u64>().ok())?
        .map(|it| it * unit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metric_history::Configuration;
    use crate::prometheus::{Sample, Series};
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    /// 2026-12-27T14:05:00Z
    const T: u64 = 1_798_380_300 / TICK_SECONDS;

    fn filled() -> Arc<MetricHistory> {
        let keep = [
            "function_success_total",
            "function_dispatch_total",
            "queue_depth",
            "function_cpu_seconds_total",
        ];
        let history = MetricHistory::new(keep.map(str::to_owned).into());
        for tick in 0..=6 {
            let i = tick as f64;
            let success = if tick < 4 {
                100.0 + i * 178.0 / 3.0
            } else {
                278.0 + (i - 3.0) * 181.0 / 3.0
            };
            let sample = |value, counter| Sample { value, counter };
            let function = ("function", "word-stats");
            let samples = [
                (
                    Series::new("function_success_total", &[function]),
                    sample(success, true),
                ),
                (
                    Series::new("queue_depth", &[("function", "")]),
                    sample(i, false),
                ),
                (
                    Series::new("function_dispatch_total", &[function, ("path", "sync")]),
                    sample(i, true),
                ),
                (
                    Series::new("function_dispatch_total", &[function, ("path", "async")]),
                    sample(i, true),
                ),
            ];
            let configuration = Configuration {
                generation: 7,
                backend: None,
                cpu_limit: Some(if tick < 5 { 1.0 } else { 2.0 }),
                memory_limit_mib: Some(512),
                settings: String::new(),
            };
            let functions = [("word-stats".to_owned(), configuration)].into();
            history.record(T + tick, samples.into(), functions);
        }
        Arc::new(history)
    }

    async fn ask(query: &str) -> (u16, Value) {
        let request = Request::get(format!("/v1/metrics?{query}"));
        let router = routes::<()>(filled());
        let answer = router
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = answer.status().as_u16();
        let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn the_rows_of_a_function() {
        let (status, body) = ask("name=function_success_total&function=word-stats").await;
        assert_eq!(status, 200);
        let row = |from, to, changed, value: f64| {
            json!({"from": from, "to": to, "generation": 7, "configurationChanged": changed,
                   "values": [value]})
        };
        assert_eq!(
            body,
            json!({"labels": {"function": "word-stats"}, "names": ["function_success_total"], "rows": [
                row("2026-12-27T14:05:00Z", "2026-12-27T14:05:15Z", false, 178.0),
                row("2026-12-27T14:05:15Z", "2026-12-27T14:05:30Z", true, 181.0)]})
        );
    }

    #[tokio::test]
    async fn a_metric_of_no_function_has_no_generation() {
        let (status, body) = ask("name=queue_depth&period=15s&step=15s").await;
        assert_eq!(status, 200);
        assert_eq!(
            body,
            json!({"labels": {}, "names": ["queue_depth"], "rows": [
                {"from": "2026-12-27T14:05:15Z", "to": "2026-12-27T14:05:30Z",
                 "configurationChanged": false, "values": [6.0]}]})
        );
    }

    #[tokio::test]
    async fn a_request_that_cannot_be_answered_says_why() {
        for (query, reason) in [
            ("function=f", "name"),
            ("name", "name"),
            (
                "name=function_success_total&name=other_total",
                "nanofaas.metrics.keep",
            ),
            ("name=function_success_total&step=7s", "step"),
            ("name=function_success_total&step=0s", "step"),
            (
                "name=queue_depth&name=function_cpu_seconds_total&step=20s",
                "step must be a multiple of 15s, how often the usage of functions is read",
            ),
            ("name=queue_depth&step=7s", "step must be a multiple of 5s"),
            ("name=function_success_total&step=1h", "step"),
            ("name=function_success_total&step=99999999999999s", "step"),
            ("name=function_success_total&step=5s&step=10s", "step"),
            ("name=function_success_total&period=11m", "period"),
            ("name=function_success_total&period=10s", "period"),
            (
                "name=function_success_total&function=a&function=b",
                "function",
            ),
            ("name=function_dispatch_total&function=word-stats", "path"),
        ] {
            let (status, body) = ask(query).await;
            assert_eq!(
                (status, &body["error"]),
                (400, &json!("BAD_REQUEST")),
                "{query}"
            );
            let message = body["message"].as_str().unwrap();
            assert!(message.contains(reason), "{query}: {message}");
        }
    }

    #[tokio::test]
    async fn more_than_twenty_names_are_refused() {
        assert_eq!(ask(&"name=queue_depth&".repeat(21)).await.0, 400);
    }

    #[tokio::test]
    async fn labels_no_series_has_are_not_found() {
        let (status, body) = ask("name=function_success_total&function=nobody").await;
        assert_eq!((status, &body["error"]), (404, &json!("NOT_FOUND")));
    }
}
