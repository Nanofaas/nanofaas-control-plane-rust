//! HTTP contract for immutable Oracle traces. This adapter owns body and wire
//! limits. Trace validation, revision checks and publication are store-owned.

use std::{error::Error, fmt, sync::Arc};

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use jiff::Timestamp;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, SeqAccess, Visitor},
};

use crate::{
    forecast_oracle::{
        MAX_ENTRIES, OracleEntry, OracleForecastStore, OracleReplaceError, OracleSummary,
        OracleTrace,
    },
    spring_number::spring_long,
};

const MAX_BYTES: usize = 8 * 1024 * 1024;
const TRACE_PATH: &str = "/v1/admin/forecasting/trace";

pub(crate) fn routes<S: Clone + Send + Sync + 'static>(
    store: Arc<OracleForecastStore>,
) -> Router<S> {
    Router::new()
        .route(TRACE_PATH, get(summary).put(upload))
        .with_state(store)
}

async fn summary(State(store): State<Arc<OracleForecastStore>>) -> Response {
    Json(WireSummary::from(store.summary())).into_response()
}

async fn upload(State(store): State<Arc<OracleForecastStore>>, request: Request) -> Response {
    let headers = request.headers();
    let media = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next());
    if !media.is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json")) {
        return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
    }
    let Some(expected) = headers
        .get(header::IF_MATCH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| spring_long(value).ok().flatten())
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let bytes = match to_bytes(request.into_body(), MAX_BYTES).await {
        Ok(bytes) => bytes,
        Err(error)
            if error
                .source()
                .is_some_and(|cause| cause.is::<http_body_util::LengthLimitError>()) =>
        {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let Ok(trace) = serde_json::from_slice::<WireTrace>(&bytes) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    drop(bytes);
    let Ok(expected) = u64::try_from(expected) else {
        return StatusCode::CONFLICT.into_response();
    };
    match store.replace(expected, trace.into()) {
        Ok(summary) => Json(WireSummary::from(summary)).into_response(),
        Err(OracleReplaceError::RevisionConflict) => StatusCode::CONFLICT.into_response(),
        Err(OracleReplaceError::InvalidTrace) => StatusCode::BAD_REQUEST.into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WireTrace {
    schema_version: i32,
    node_id: String,
    #[serde(deserialize_with = "signed_id")]
    revision: u64,
    provider: String,
    #[serde(deserialize_with = "timestamp")]
    produced_at: i128,
    #[serde(deserialize_with = "rows")]
    entries: Vec<OracleEntry>,
}

impl From<WireTrace> for OracleTrace {
    fn from(trace: WireTrace) -> Self {
        Self {
            schema_version: trace.schema_version,
            node_id: trace.node_id,
            revision: trace.revision,
            provider: trace.provider,
            produced_at: trace.produced_at,
            entries: trace.entries,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireEntry {
    function: String,
    #[serde(deserialize_with = "signed_id")]
    generation: u64,
    #[serde(deserialize_with = "timestamp")]
    start: i128,
    #[serde(deserialize_with = "timestamp")]
    end: i128,
    rate: f64,
    unit: String,
}

fn signed_id<'de, D: Deserializer<'de>>(decoder: D) -> Result<u64, D::Error> {
    u64::try_from(i64::deserialize(decoder)?).map_err(de::Error::custom)
}

fn timestamp<'de, D: Deserializer<'de>>(decoder: D) -> Result<i128, D::Error> {
    let text = String::deserialize(decoder)?;
    // Jiff also accepts the more permissive Temporal syntax. Keep the
    // documented date-time form and Java's nine-digit fractional bound.
    let bytes = text.as_bytes();
    let Some(tail) = bytes.get(19..) else {
        return Err(de::Error::custom("expected RFC 3339 timestamp"));
    };
    let zone_at = tail
        .iter()
        .position(|byte| matches!(byte, b'Z' | b'z' | b'+' | b'-'))
        .ok_or_else(|| de::Error::custom("expected UTC offset"))?;
    let (fraction, zone) = tail.split_at(zone_at);
    let valid_fraction = fraction.is_empty()
        || ((2..=10).contains(&fraction.len())
            && fraction[0] == b'.'
            && fraction[1..].iter().all(u8::is_ascii_digit));
    let valid_zone = match zone {
        [b'Z' | b'z'] => true,
        [b'+' | b'-', h1, h2, b':', m1, m2] => [h1, h2, m1, m2].into_iter().all(u8::is_ascii_digit),
        _ => false,
    };
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
        || !valid_fraction
        || !valid_zone
    {
        return Err(de::Error::custom("expected RFC 3339 timestamp"));
    }
    text.parse::<Timestamp>()
        .map(|timestamp| timestamp.as_nanosecond())
        .map_err(de::Error::custom)
}

fn rows<'de, D: Deserializer<'de>>(decoder: D) -> Result<Vec<OracleEntry>, D::Error> {
    struct Rows;

    impl<'de> Visitor<'de> for Rows {
        type Value = Vec<OracleEntry>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "an array of at most {MAX_ENTRIES} forecast rows")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut values: A) -> Result<Self::Value, A::Error> {
            let mut rows = Vec::new();
            while let Some(row) = values.next_element::<WireEntry>()? {
                if rows.len() == MAX_ENTRIES {
                    return Err(de::Error::custom("too many forecast rows"));
                }
                rows.push(OracleEntry {
                    function: row.function,
                    generation: row.generation,
                    start: row.start,
                    end: row.end,
                    rate: row.rate,
                    unit: row.unit,
                });
            }
            Ok(rows)
        }
    }

    decoder.deserialize_seq(Rows)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WireSummary {
    revision: u64,
    entry_count: usize,
    node_id: Option<String>,
    produced_at: Option<String>,
}

impl From<OracleSummary> for WireSummary {
    fn from(summary: OracleSummary) -> Self {
        Self {
            revision: summary.revision,
            entry_count: summary.entry_count,
            node_id: summary.node_id,
            produced_at: summary.produced_at.map(|nanos| {
                let timestamp = Timestamp::from_nanosecond(nanos)
                    .expect("wire timestamps are parsed into the same representation");
                let fraction = nanos.rem_euclid(1_000_000_000);
                let digits = if fraction == 0 {
                    0
                } else if fraction % 1_000_000 == 0 {
                    3
                } else if fraction % 1_000 == 0 {
                    6
                } else {
                    9
                };
                format!("{timestamp:.digits$}")
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use serde_json::{Value, json};
    use std::time::Duration;
    use tower::ServiceExt;

    const TRACE: &str = "/v1/admin/forecasting/trace";

    fn payload() -> Value {
        json!({
            "schemaVersion": 1,
            "nodeId": "edge",
            "revision": 1,
            "provider": "oracle",
            "producedAt": "2026-10-04T12:00:00.123456789-04:00",
            "entries": [{
                "function": "echo",
                "generation": 1,
                "start": "2026-10-04T16:00:01Z",
                "end": "2026-10-04T16:00:02Z",
                "rate": 12,
                "unit": "requests/s"
            }]
        })
    }

    fn upload(expected: &str, body: impl Into<Body>) -> Request<Body> {
        Request::put(TRACE)
            .header("Content-Type", "application/json")
            .header("If-Match", expected)
            .body(body.into())
            .unwrap()
    }

    async fn decoded(response: axum::response::Response) -> Value {
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn trace_endpoint_validates_and_replaces_the_installed_snapshot() {
        let store = Arc::new(OracleForecastStore::new(Duration::from_secs(60)).unwrap());
        use crate::forecast_observations::{ForecastObservations, ForecastSettings};
        use crate::{AppState, Config};

        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let disabled = crate::router(state.clone());
        let res = disabled
            .clone()
            .oneshot(Request::get(TRACE).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let res = disabled
            .oneshot(upload("0", payload().to_string()))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(store.summary().revision, 0);

        let observations = ForecastObservations::new(ForecastSettings {
            window: Duration::from_secs(10),
            max_age: Duration::from_secs(60),
            max_functions: 2,
            history: 16,
            alpha: 0.5,
        })
        .unwrap();
        let router = crate::router(state.with_forecasting(observations, Arc::clone(&store), || 0));
        let res = router
            .clone()
            .oneshot(Request::get(TRACE).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            decoded(res).await,
            json!({"revision": 0, "entryCount": 0, "nodeId": null, "producedAt": null})
        );

        let res = router
            .clone()
            .oneshot(upload("0", payload().to_string()))
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            decoded(res).await,
            json!({
                "revision": 1, "entryCount": 1, "nodeId": "edge", "producedAt": "2026-10-04T16:00:00.123456789Z"
            })
        );
        let stale = router
            .clone()
            .oneshot(upload("0", payload().to_string()))
            .await
            .unwrap();
        assert_eq!(stale.status(), StatusCode::CONFLICT);

        let mut invalid = payload();
        invalid["revision"] = json!(2);
        invalid["entries"][0]["unexpected"] = json!(true);
        let invalid = router
            .clone()
            .oneshot(upload("1", invalid.to_string()))
            .await
            .unwrap();
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);

        let accepted = store.summary();
        let incomplete = router
            .clone()
            .oneshot(upload("1", r#"{"schemaVersion":1,"revision":2}"#))
            .await
            .unwrap();
        assert_eq!(incomplete.status(), StatusCode::BAD_REQUEST);
        assert_eq!(store.summary(), accepted);
        for (field, invalid_value) in [
            ("/schemaVersion", json!(2)),
            ("/schemaVersion", json!(1.5)),
            ("/entries/0/generation", json!(1.5)),
        ] {
            let mut document = payload();
            document["revision"] = json!(2);
            *document.pointer_mut(field).unwrap() = invalid_value;
            let result = router
                .clone()
                .oneshot(upload("1", document.to_string()))
                .await
                .unwrap();
            assert_eq!(result.status(), StatusCode::BAD_REQUEST, "{field}");
            assert_eq!(store.summary(), accepted);
        }

        let too_large = router
            .oneshot(upload("1", " ".repeat(8 * 1024 * 1024 + 1)))
            .await
            .unwrap();
        assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(store.summary().revision, 1);
    }
}
