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

use super::super::forecast_oracle::{
    MAX_ENTRIES, OracleEntry, OracleForecastStore, OracleReplaceError, OracleSummary, OracleTrace,
};

const MAX_BYTES: usize = 8 * 1024 * 1024;
const TRACE_PATH: &str = "/v1/admin/forecasting/trace";

#[derive(Clone)]
struct TraceState {
    store: Arc<OracleForecastStore>,
    parse_revision: fn(&str) -> Option<i64>,
}

pub(super) fn routes<S: Clone + Send + Sync + 'static>(
    store: Arc<OracleForecastStore>,
    parse_revision: fn(&str) -> Option<i64>,
) -> Router<S> {
    Router::new()
        .route(TRACE_PATH, get(summary).put(upload))
        .with_state(TraceState {
            store,
            parse_revision,
        })
}

async fn summary(State(state): State<TraceState>) -> Response {
    Json(WireSummary::from(state.store.summary())).into_response()
}

async fn upload(State(state): State<TraceState>, request: Request) -> Response {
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
        .and_then(state.parse_revision)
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
    match state.store.replace(expected, trace.into()) {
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
