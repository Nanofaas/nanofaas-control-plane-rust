//! Bounded Java-compatible wire records for logical epoch initiation.
//! The owner supplies peer/session membership and canonical label checks.

use std::fmt;

use jiff::{SignedDuration, Timestamp};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::java_json::JsonObject;
use crate::java_text::java_is_blank;
use crate::offload_settings::{duration_nanos, instant};

pub(super) const MAX_PACKET_BYTES: usize = 8192;
const MAX_TEXT_UNITS: usize = 256;
const MAX_DELAY: SignedDuration = SignedDuration::from_secs(86_400);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum Kind {
    Propose,
    StatusRequest,
    Status,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Message {
    pub(super) schema_version: i32,
    pub(super) kind: Kind,
    pub(super) session_id: String,
    pub(super) sender_id: String,
    pub(super) incarnation: String,
    pub(super) epoch: i64,
    #[serde(deserialize_with = "instant", serialize_with = "serialize_text")]
    pub(super) starts_at: Timestamp,
    #[serde(deserialize_with = "instant", serialize_with = "serialize_text")]
    pub(super) ends_at: Timestamp,
    #[serde(deserialize_with = "duration", serialize_with = "serialize_text")]
    pub(super) activation_delay: SignedDuration,
}

impl Message {
    pub(super) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() || bytes.len() > MAX_PACKET_BYTES {
            return None;
        }
        let JsonObject(message): JsonObject<Self> = serde_json::from_slice(bytes).ok()?;
        message.valid().then_some(message)
    }

    pub(super) fn encode(&self) -> Option<Vec<u8>> {
        if !self.valid() {
            return None;
        }
        let bytes = serde_json::to_vec(self).ok()?;
        (bytes.len() <= MAX_PACKET_BYTES).then_some(bytes)
    }

    fn valid(&self) -> bool {
        self.schema_version == 2
            && self.epoch >= 0
            && self.starts_at < self.ends_at
            && valid_activation_delay(self.activation_delay)
            && bounded_identity(&self.session_id)
            && bounded_identity(&self.sender_id)
            && bounded_identity(&self.incarnation)
    }
}

pub(super) fn valid_activation_delay(delay: SignedDuration) -> bool {
    delay > SignedDuration::ZERO && delay <= MAX_DELAY
}

fn duration<'de, D: Deserializer<'de>>(decoder: D) -> Result<SignedDuration, D::Error> {
    i64::try_from(duration_nanos(decoder)?)
        .map(SignedDuration::from_nanos)
        .map_err(|_| D::Error::custom("invalid activation delay"))
}

fn serialize_text<S: Serializer>(
    value: &impl fmt::Display,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

fn bounded_identity(value: &str) -> bool {
    value.encode_utf16().take(MAX_TEXT_UNITS + 1).count() <= MAX_TEXT_UNITS && !java_is_blank(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    const JAVA: &str = concat!(
        r#"{"schemaVersion":2,"kind":"PROPOSE","sessionId":"session-a","#,
        r#""senderId":"peer-a","incarnation":"inc-1","epoch":7,"#,
        r#""startsAt":"2026-10-04T10:00:00Z","endsAt":"2026-10-04T10:05:00Z","#,
        r#""activationDelay":"PT30S"}"#,
    );

    fn sample() -> Message {
        Message::decode(JAVA.as_bytes()).unwrap()
    }

    #[test]
    fn offload_java_initiation_payload_decodes_and_reencodes_as_textual_iso() {
        let message = sample();
        assert_eq!(message.schema_version, 2);
        assert_eq!(message.kind, Kind::Propose);
        assert_eq!(message.session_id, "session-a");
        assert_eq!(message.sender_id, "peer-a");
        assert_eq!(message.incarnation, "inc-1");
        assert_eq!(message.epoch, 7);
        assert_eq!(
            message.starts_at,
            "2026-10-04T10:00:00Z".parse::<Timestamp>().unwrap()
        );
        assert_eq!(
            message.ends_at,
            "2026-10-04T10:05:00Z".parse::<Timestamp>().unwrap()
        );
        assert_eq!(message.activation_delay, SignedDuration::from_secs(30));

        let encoded = message.encode().unwrap();
        assert!(encoded.len() <= MAX_PACKET_BYTES);
        assert_eq!(Message::decode(&encoded), Some(message));
        let value: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(value["kind"].as_str(), Some("PROPOSE"));
        assert!(value["startsAt"].is_string());
        assert!(value["endsAt"].is_string());
        assert!(value["activationDelay"].is_string());

        for (wire, kind) in [
            ("PROPOSE", Kind::Propose),
            ("STATUS_REQUEST", Kind::StatusRequest),
            ("STATUS", Kind::Status),
        ] {
            let input = JAVA.replace("\"PROPOSE\"", &format!("\"{wire}\""));
            assert_eq!(Message::decode(input.as_bytes()).unwrap().kind, kind);
        }
    }

    #[test]
    fn offload_initiation_accepts_numeric_instant_and_duration_forms() {
        let numeric = JAVA
            .replace("\"2026-10-04T10:00:00Z\"", "1791108000")
            .replace("\"2026-10-04T10:05:00Z\"", "1791108300")
            .replace("\"PT30S\"", "30");
        assert_eq!(Message::decode(numeric.as_bytes()), Some(sample()));

        let fractional = JAVA.replace("\"2026-10-04T10:00:00Z\"", "1791108000.5");
        let message = Message::decode(fractional.as_bytes()).unwrap();
        assert_eq!(message.starts_at.as_nanosecond(), 1_791_108_000_500_000_000);
    }

    #[test]
    fn offload_initiation_rejects_malformed_payloads() {
        for input in [
            JAVA.replace("\"schemaVersion\":2", "\"schemaVersion\":2,\"extra\":1"),
            JAVA.replace(
                "\"schemaVersion\":2",
                "\"schemaVersion\":2,\"schemaVersion\":2",
            ),
            JAVA.replace("\"epoch\":7,", ""),
            JAVA.replace("\"schemaVersion\":2", "\"schemaVersion\":null"),
            JAVA.replace("\"schemaVersion\":2", "\"schemaVersion\":1"),
            JAVA.replace("\"epoch\":7", "\"epoch\":7.0"),
            JAVA.replace("\"epoch\":7", "\"epoch\":-1"),
            JAVA.replace("\"kind\":\"PROPOSE\"", "\"kind\":null"),
            JAVA.replace("\"kind\":\"PROPOSE\"", "\"kind\":\"propose\""),
            JAVA.replace("\"kind\":\"PROPOSE\"", "\"kind\":\"PROPOSED\""),
            JAVA.replace("\"session-a\"", "null"),
            JAVA.replace("\"session-a\"", "\"   \""),
            JAVA.replace("\"session-a\"", &format!("\"{}\"", "🙂".repeat(129))),
            JAVA.replace("\"2026-10-04T10:05:00Z\"", "\"2026-10-04T10:00:00Z\""),
            JAVA.replace("\"2026-10-04T10:05:00Z\"", "\"2026-10-04T09:59:59Z\""),
            JAVA.replace("\"2026-10-04T10:00:00Z\"", "\"not-a-time\""),
            JAVA.replace("\"PT30S\"", "\"PT0S\""),
            JAVA.replace("\"PT30S\"", "\"-PT1S\""),
            JAVA.replace("\"PT30S\"", "\"PT86400.000000001S\""),
            format!("{JAVA} 1"),
            format!("[{JAVA}]"),
        ] {
            assert!(Message::decode(input.as_bytes()).is_none(), "{input}");
        }
    }

    #[test]
    fn offload_initiation_accepts_boundary_values_and_guards_packet_size() {
        let max_identity = format!("\"{}\"", "🙂".repeat(128));
        assert!(Message::decode(JAVA.replace("\"session-a\"", &max_identity).as_bytes()).is_some());
        assert!(Message::decode(JAVA.replace("\"PT30S\"", "\"PT86400S\"").as_bytes()).is_some());

        let mut padded = JAVA.as_bytes().to_vec();
        padded.resize(MAX_PACKET_BYTES, b' ');
        assert!(Message::decode(&padded).is_some());
        padded.push(b' ');
        assert!(Message::decode(&padded).is_none());

        let mut invalid = sample();
        invalid.sender_id = "🙂".repeat(129);
        assert!(invalid.encode().is_none());
        let mut invalid = sample();
        invalid.activation_delay = SignedDuration::ZERO;
        assert!(invalid.encode().is_none());
        let mut invalid = sample();
        invalid.epoch = -1;
        assert!(invalid.encode().is_none());
    }
}
