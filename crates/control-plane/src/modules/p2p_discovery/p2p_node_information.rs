//! Private, test-only Java-compatible P2P `NodeInformation` application-message
//! codec.
//!
//! P2P discovery is not part of the current public Rust surface, so this module
//! is compiled only for the control plane's unit tests. It mirrors the Java
//! `NodeInformation`/`NodeInformationCodec`/`ImageInventory` records and the
//! bounded wire contract exercised by `tools/java-oracles/p2p-node-information`.
//!
//! A 1 MiB body limit applies before JSON parsing. The parsed tree is
//! checked for nesting, string values, names and numeric lengths, including
//! unknown fields retained by the parser. Duplicate members collapse to the
//! last value before that check. The codec accepts RFC 3339 timestamps and
//! preserves the Java encoder fixtures. It does not model Jackson scalar
//! coercion, numeric timestamps or every decimal spelling.

use std::io;

use jiff::Timestamp;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use nanofaas_protocol::ExecutionMode;

pub(crate) const MAX_BYTES: usize = 1024 * 1024;
pub(crate) const CATEGORY_BYTES: usize = 300 * 1024;
pub(crate) const MAX_ENTRIES: usize = 5000;
const MAX_NESTING_DEPTH: usize = 16;
const MAX_STRING_UNITS: usize = 16_384;
const MAX_NAME_UNITS: usize = 50_000;
const MAX_NUMBER_BYTES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodecError {
    PayloadLimit,
    ReadConstraint,
    InvalidJson,
    InvalidSnapshot,
    EncodeLimit,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NodeInformation {
    pub(crate) schema_version: i32,
    pub(crate) node_id: String,
    #[serde(deserialize_with = "instant", serialize_with = "serialize_instant")]
    pub(crate) sampled_at: Timestamp,
    pub(crate) functions: Category<Vec<FunctionInfo>>,
    pub(crate) images: Category<ImageInventory>,
    pub(crate) resources: Category<ResourceInfo>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum CategoryStatus {
    Available,
    Partial,
    Disabled,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", bound(deserialize = "T: Deserialize<'de>"))]
pub(crate) struct Category<T> {
    pub(crate) status: CategoryStatus,
    #[serde(
        default,
        deserialize_with = "optional_instant",
        serialize_with = "serialize_optional_instant"
    )]
    pub(crate) collected_at: Option<Timestamp>,
    #[serde(default)]
    pub(crate) source: Option<String>,
    #[serde(default)]
    pub(crate) scope: Option<String>,
    #[serde(default)]
    pub(crate) reason_code: Option<String>,
    #[serde(default)]
    pub(crate) data: Option<T>,
    #[serde(default, deserialize_with = "zero_on_null_i64")]
    pub(crate) age_millis: i64,
}

impl<T> Category<T> {
    pub(crate) fn disabled() -> Self {
        Self {
            status: CategoryStatus::Disabled,
            collected_at: None,
            source: None,
            scope: None,
            reason_code: None,
            data: None,
            age_millis: 0,
        }
    }

    pub(crate) fn unavailable(reason: &str) -> Self {
        Self {
            status: CategoryStatus::Unavailable,
            collected_at: None,
            source: None,
            scope: None,
            reason_code: Some(reason.to_owned()),
            data: None,
            age_millis: 0,
        }
    }

    fn metadata_valid(&self) -> bool {
        if self.age_millis < 0 {
            return false;
        }
        match self.status {
            CategoryStatus::Available | CategoryStatus::Partial => {
                self.collected_at.is_some() && self.source.is_some() && self.scope.is_some()
            }
            CategoryStatus::Disabled | CategoryStatus::Unavailable => self.data.is_none(),
        }
    }
}

#[cfg(feature = "p2p-membership-preview")]
const MAX_AGE_MILLIS: i64 = 15_000;

#[cfg(feature = "p2p-membership-preview")]
impl<T: Clone> Category<T> {
    pub(crate) fn aged(&self, elapsed: std::time::Duration) -> Self {
        if !matches!(
            self.status,
            CategoryStatus::Available | CategoryStatus::Partial
        ) {
            return self.clone();
        }
        let elapsed = elapsed.as_millis().min(MAX_AGE_MILLIS as u128) as i64;
        let age_millis = self.age_millis.saturating_add(elapsed);
        if age_millis >= MAX_AGE_MILLIS {
            return Self::unavailable("STALE");
        }
        let mut category = self.clone();
        category.age_millis = age_millis;
        category
    }
}

impl<T: CategoryData> Category<T> {
    fn entry_count(&self) -> usize {
        self.data.as_ref().map_or(0, CategoryData::entry_count)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FunctionInfo {
    pub(crate) name: String,
    pub(crate) execution_mode: ExecutionMode,
    #[serde(default)]
    pub(crate) image: Option<String>,
    #[serde(default)]
    pub(crate) backend: Option<String>,
}

impl FunctionInfo {
    fn valid(&self) -> bool {
        !java_is_blank(&self.name)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ImageInventory {
    pub(crate) backend: String,
    pub(crate) scope: String,
    #[serde(deserialize_with = "instant", serialize_with = "serialize_instant")]
    pub(crate) collected_at: Timestamp,
    pub(crate) status: ImageStatus,
    #[serde(default)]
    pub(crate) reason_code: Option<String>,
    pub(crate) entries: Vec<Entry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ImageStatus {
    Available,
    Partial,
    Unavailable,
}

impl ImageInventory {
    fn valid(&self) -> bool {
        (self.status != ImageStatus::Unavailable || self.entries.is_empty())
            && self.entries.iter().all(Entry::valid)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Entry {
    #[serde(default)]
    pub(crate) node_id: Option<String>,
    pub(crate) references: Vec<String>,
    #[serde(default)]
    pub(crate) digest: Option<String>,
    #[serde(default)]
    pub(crate) image_id: Option<String>,
}

impl Entry {
    fn valid(&self) -> bool {
        !(self.references.is_empty()
            && self.digest.as_deref().is_none_or(java_is_blank)
            && self.image_id.as_deref().is_none_or(java_is_blank))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ResourceInfo {
    #[serde(default)]
    pub(crate) environment_cpu_ratio: Option<f64>,
    #[serde(default)]
    pub(crate) environment_memory_used_bytes: Option<i64>,
    #[serde(default)]
    pub(crate) environment_memory_total_bytes: Option<i64>,
    #[serde(default)]
    pub(crate) process_cpu_ratio: Option<f64>,
    #[serde(default)]
    pub(crate) jvm_heap_used_bytes: Option<i64>,
    #[serde(default)]
    pub(crate) jvm_heap_max_bytes: Option<i64>,
    pub(crate) functions: Vec<FunctionLoad>,
}

impl ResourceInfo {
    fn valid(&self) -> bool {
        valid_ratio(self.environment_cpu_ratio)
            && valid_ratio(self.process_cpu_ratio)
            && valid_bytes(self.environment_memory_used_bytes)
            && valid_bytes(self.environment_memory_total_bytes)
            && valid_bytes(self.jvm_heap_used_bytes)
            && valid_bytes(self.jvm_heap_max_bytes)
            && match (
                self.environment_memory_used_bytes,
                self.environment_memory_total_bytes,
            ) {
                (Some(used), Some(total)) => used <= total,
                _ => true,
            }
            && self.functions.iter().all(FunctionLoad::valid)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FunctionLoad {
    pub(crate) name: String,
    #[serde(default, deserialize_with = "zero_on_null_i32")]
    pub(crate) queue_depth: i32,
    #[serde(default, deserialize_with = "zero_on_null_i32")]
    pub(crate) in_flight: i32,
    #[serde(default, deserialize_with = "zero_on_null_i32")]
    pub(crate) effective_concurrency: i32,
    #[serde(default, deserialize_with = "zero_on_null_i32")]
    pub(crate) dispatchable_backlog: i32,
}

impl FunctionLoad {
    fn valid(&self) -> bool {
        !java_is_blank(&self.name)
            && self.queue_depth >= 0
            && self.in_flight >= 0
            && self.effective_concurrency >= 0
            && self.dispatchable_backlog >= 0
    }
}

fn valid_ratio(value: Option<f64>) -> bool {
    value.is_none_or(|ratio| ratio.is_finite() && (0.0..=1.0).contains(&ratio))
}

fn valid_bytes(value: Option<i64>) -> bool {
    value.is_none_or(|bytes| bytes >= 0)
}

pub(crate) trait CategoryData {
    fn entry_count(&self) -> usize;
    fn valid(&self) -> bool;
}

impl CategoryData for Vec<FunctionInfo> {
    fn entry_count(&self) -> usize {
        self.len()
    }

    fn valid(&self) -> bool {
        self.iter().all(FunctionInfo::valid)
    }
}

impl CategoryData for ImageInventory {
    fn entry_count(&self) -> usize {
        self.entries.len()
    }

    fn valid(&self) -> bool {
        ImageInventory::valid(self)
    }
}

impl CategoryData for ResourceInfo {
    fn entry_count(&self) -> usize {
        self.functions.len()
    }

    fn valid(&self) -> bool {
        ResourceInfo::valid(self)
    }
}

/// Encode a snapshot, replacing any invalid or oversized category with
/// `UNAVAILABLE`/`LIMIT_EXCEEDED` exactly as the Java codec does. Other
/// categories are retained.
#[cfg(test)]
pub(crate) fn encode(info: &NodeInformation) -> Result<Vec<u8>, CodecError> {
    let bounded = NodeInformation {
        schema_version: info.schema_version,
        node_id: info.node_id.clone(),
        sampled_at: info.sampled_at,
        functions: bounded_category(info.functions.clone()),
        images: bounded_category(info.images.clone()),
        resources: bounded_category(info.resources.clone()),
    };
    encode_bounded(&bounded)
}

/// Serialize a snapshot whose categories were already bounded at collection.
pub(crate) fn encode_bounded(info: &NodeInformation) -> Result<Vec<u8>, CodecError> {
    let mut writer = LimitedWriter::new(MAX_BYTES);
    serde_json::to_writer(&mut writer, info).map_err(|_| CodecError::EncodeLimit)?;
    Ok(writer.finish())
}

/// Decode a snapshot, rejecting wrong identities, trailing data and any
/// category that violates the Java record constraints or the size/entry bounds.
pub(crate) fn decode(bytes: &[u8], expected_node_id: &str) -> Result<NodeInformation, CodecError> {
    if bytes.len() > MAX_BYTES {
        return Err(CodecError::PayloadLimit);
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|_| CodecError::InvalidJson)?;
    if !within_read_constraints(&value) {
        return Err(CodecError::ReadConstraint);
    }
    let info: NodeInformation =
        serde_json::from_value(value).map_err(|_| CodecError::InvalidJson)?;
    if info.schema_version != 1
        || info.node_id.as_str() != expected_node_id
        || java_is_blank(&info.node_id)
    {
        return Err(CodecError::InvalidSnapshot);
    }
    if !category_valid(&info.functions)
        || !category_valid(&info.images)
        || !category_valid(&info.resources)
    {
        return Err(CodecError::InvalidSnapshot);
    }
    Ok(info)
}

pub(crate) fn bounded_category<T: CategoryData + Serialize>(category: Category<T>) -> Category<T> {
    if category_valid(&category) {
        category
    } else {
        Category::unavailable("LIMIT_EXCEEDED")
    }
}

fn category_valid<T: CategoryData + Serialize>(category: &Category<T>) -> bool {
    category.metadata_valid()
        && match category.status {
            CategoryStatus::Available | CategoryStatus::Partial => {
                category.data.as_ref().is_some_and(CategoryData::valid)
            }
            CategoryStatus::Disabled | CategoryStatus::Unavailable => true,
        }
        && category.entry_count() <= MAX_ENTRIES
        && serialized_within(category, CATEGORY_BYTES)
}

fn serialized_within<T: Serialize>(value: &T, limit: usize) -> bool {
    let mut writer = LimitedWriter::new(limit);
    if serde_json::to_writer(&mut writer, value).is_err() {
        return false;
    }
    serde_json::from_slice(&writer.finish()).is_ok_and(|value| within_read_constraints(&value))
}

/// Check the retained tree before Serde drops unknown application fields.
fn within_read_constraints(value: &Value) -> bool {
    check_value(value, 1)
}

fn check_value(value: &Value, depth: usize) -> bool {
    match value {
        Value::Array(items) => {
            depth <= MAX_NESTING_DEPTH && items.iter().all(|item| check_value(item, depth + 1))
        }
        Value::Object(fields) => {
            depth <= MAX_NESTING_DEPTH
                && fields.iter().all(|(key, item)| {
                    utf16_within(key, MAX_NAME_UNITS) && check_value(item, depth + 1)
                })
        }
        Value::String(text) => utf16_within(text, MAX_STRING_UNITS),
        Value::Number(number) => number.to_string().len() <= MAX_NUMBER_BYTES,
        Value::Null | Value::Bool(_) => true,
    }
}

fn utf16_within(value: &str, limit: usize) -> bool {
    value.encode_utf16().take(limit + 1).count() <= limit
}

fn java_is_blank(value: &str) -> bool {
    value.chars().all(java_is_whitespace)
}

/// Java `Character.isWhitespace`, including the C0 separators and excluding
/// the non-breaking spaces that Rust's Unicode predicate accepts.
fn java_is_whitespace(character: char) -> bool {
    matches!(
        character,
        '\t' | '\n' | '\u{000B}' | '\u{000C}' | '\r' | '\u{001C}'..='\u{001F}'
    ) || (character.is_whitespace()
        && !matches!(character, '\u{00A0}' | '\u{2007}' | '\u{202F}' | '\u{0085}'))
}

fn instant<'de, D: Deserializer<'de>>(decoder: D) -> Result<Timestamp, D::Error> {
    let text = String::deserialize(decoder)?;
    parse_instant(&text).ok_or_else(|| D::Error::custom("invalid RFC 3339 timestamp"))
}

fn optional_instant<'de, D: Deserializer<'de>>(decoder: D) -> Result<Option<Timestamp>, D::Error> {
    match Option::<String>::deserialize(decoder)? {
        Some(text) => parse_instant(&text)
            .map(Some)
            .ok_or_else(|| D::Error::custom("invalid RFC 3339 timestamp")),
        None => Ok(None),
    }
}

fn parse_instant(text: &str) -> Option<Timestamp> {
    text.parse::<Timestamp>().ok()
}

fn serialize_instant<S: Serializer>(value: &Timestamp, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&java_instant_string(*value))
}

fn serialize_optional_instant<S: Serializer>(
    value: &Option<Timestamp>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match value {
        Some(timestamp) => serialize_instant(timestamp, serializer),
        None => serializer.serialize_none(),
    }
}

/// `Instant.toString` emits 0, 3, 6 or 9 fractional digits. jiff emits the
/// same RFC 3339 value with a minimal fractional part, so trim and regroup.
fn java_instant_string(value: Timestamp) -> String {
    let text = value.to_string();
    let Some((prefix, tail)) = text.split_once('.') else {
        return text;
    };
    let Some(fraction) = tail.strip_suffix('Z') else {
        return text;
    };
    let fraction = fraction.trim_end_matches('0');
    if fraction.is_empty() {
        return format!("{prefix}Z");
    }
    let mut digits = String::from(fraction);
    while digits.len() % 3 != 0 {
        digits.push('0');
    }
    format!("{prefix}.{digits}Z")
}

fn zero_on_null_i64<'de, D: Deserializer<'de>>(decoder: D) -> Result<i64, D::Error> {
    Ok(Option::<i64>::deserialize(decoder)?.unwrap_or(0))
}

fn zero_on_null_i32<'de, D: Deserializer<'de>>(decoder: D) -> Result<i32, D::Error> {
    Ok(Option::<i32>::deserialize(decoder)?.unwrap_or(0))
}

struct LimitedWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl LimitedWriter {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

impl io::Write for LimitedWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let remaining = self
            .limit
            .checked_sub(self.bytes.len())
            .ok_or_else(limit_exceeded)?;
        if buffer.len() > remaining {
            return Err(limit_exceeded());
        }
        self.bytes.extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn limit_exceeded() -> io::Error {
    io::Error::other("JSON byte limit exceeded")
}

#[cfg(test)]
mod tests {
    use super::*;

    const WIRE: &str =
        include_str!("../../../../../tools/java-oracles/p2p-node-information/wire.jsonl");

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled NodeInformationTcpProbe classpath"]
    async fn node_information_crosses_the_java_application_transport() {
        use std::{process::Command, time::Duration};

        use tokio::io::AsyncWriteExt;

        use crate::{p2p_application_envelope as envelope, p2p_frame};
        const CLASS: &str = "it.unimib.datai.nanofaas.modules.p2pdiscovery.NodeInformationTcpProbe";
        let classpath = std::env::var_os("NANOFAAS_JAVA_NODE_INFO_PROBE_CLASSPATH")
            .expect("set the probe classpath as described in the Java oracle README");
        let fixture_file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/java-oracles/p2p-node-information/wire.jsonl");
        let request = envelope::encode(
            "127.0.0.1:4801",
            envelope::ApplicationMessage::Request {
                topic: "nanofaas.node-info.v1",
                correlation: "node-info-1",
            },
            &[],
        )
        .unwrap();
        let payload = encode(&decode_fixture(0)).unwrap();
        let reply = envelope::encode(
            "127.0.0.1:4802",
            envelope::ApplicationMessage::Response {
                correlation: "node-info-1",
            },
            &payload,
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut java = Command::new("java")
            .arg("-cp")
            .arg(classpath)
            .arg(CLASS)
            .arg(listener.local_addr().unwrap().port().to_string())
            .arg(fixture_file)
            .spawn()
            .unwrap();

        let exchange = tokio::time::timeout(Duration::from_secs(8), async {
            let (mut socket, _) = listener.accept().await?;
            let received = p2p_frame::read_frame(&mut socket).await?;
            if received.as_deref() != Some(request.as_slice()) {
                return Err(std::io::Error::other("unexpected node information request"));
            }
            p2p_frame::write_frame(&mut socket, &reply).await?;
            socket.shutdown().await
        })
        .await;
        if !matches!(&exchange, Ok(Ok(()))) {
            let _ = java.kill();
        }
        let status = java.wait().unwrap();
        exchange
            .expect("node information exchange timed out")
            .unwrap();
        assert!(
            status.success(),
            "Java rejected the Rust node information reply"
        );
    }

    fn fixture(index: usize) -> &'static str {
        WIRE.lines()
            .filter(|line| !line.is_empty())
            .nth(index)
            .expect("fixture line")
    }

    fn fixture_time() -> Timestamp {
        "2026-01-02T03:04:05.123456789Z"
            .parse()
            .expect("fixture timestamp")
    }

    fn decode_fixture(index: usize) -> NodeInformation {
        decode(fixture(index).as_bytes(), "peer-a").expect("fixture decodes")
    }

    fn assert_decode_rejected(info: &NodeInformation) {
        let bytes = serde_json::to_vec(info).expect("serialize invalid snapshot");
        assert!(bytes.len() <= MAX_BYTES, "test payload exceeds body bound");
        assert!(
            decode(&bytes, "peer-a").is_err(),
            "invalid snapshot accepted"
        );
    }

    fn valid_snapshot() -> NodeInformation {
        let time = fixture_time();
        NodeInformation {
            schema_version: 1,
            node_id: "peer-a".to_owned(),
            sampled_at: time,
            functions: Category {
                status: CategoryStatus::Available,
                collected_at: Some(time),
                source: Some("catalog".to_owned()),
                scope: Some("node".to_owned()),
                reason_code: None,
                data: Some(vec![FunctionInfo {
                    name: "echo".to_owned(),
                    execution_mode: ExecutionMode::Deployment,
                    image: Some("registry.invalid/echo:v1".to_owned()),
                    backend: Some("container-local".to_owned()),
                }]),
                age_millis: 500,
            },
            images: Category {
                status: CategoryStatus::Available,
                collected_at: Some(time),
                source: Some("runtime".to_owned()),
                scope: Some("node".to_owned()),
                reason_code: None,
                data: Some(ImageInventory {
                    backend: "container-local".to_owned(),
                    scope: "node".to_owned(),
                    collected_at: time,
                    status: ImageStatus::Available,
                    reason_code: None,
                    entries: vec![Entry {
                        node_id: None,
                        references: vec!["registry.invalid/echo:v1".to_owned()],
                        digest: None,
                        image_id: Some("sha256:example".to_owned()),
                    }],
                }),
                age_millis: 500,
            },
            resources: Category {
                status: CategoryStatus::Available,
                collected_at: Some(time),
                source: Some("process".to_owned()),
                scope: Some("node".to_owned()),
                reason_code: None,
                data: Some(ResourceInfo {
                    environment_cpu_ratio: Some(0.25),
                    environment_memory_used_bytes: Some(16),
                    environment_memory_total_bytes: Some(64),
                    process_cpu_ratio: Some(0.125),
                    jvm_heap_used_bytes: None,
                    jvm_heap_max_bytes: None,
                    functions: vec![FunctionLoad {
                        name: "echo".to_owned(),
                        queue_depth: 2,
                        in_flight: 1,
                        effective_concurrency: 4,
                        dispatchable_backlog: 1,
                    }],
                }),
                age_millis: 500,
            },
        }
    }

    #[test]
    fn java_wire_fixtures_round_trip() {
        for line in WIRE.lines().filter(|line| !line.is_empty()) {
            let info = decode(line.as_bytes(), "peer-a").expect("fixture decodes");
            let encoded = encode(&info).expect("fixture encodes");
            assert_eq!(encoded.as_slice(), line.as_bytes());
        }
    }

    #[test]
    fn fixture_preserves_null_and_availability_semantics() {
        let info = decode_fixture(1);
        assert_eq!(info.functions.status, CategoryStatus::Available);
        assert_eq!(info.functions.data.as_deref(), Some([].as_slice()));
        assert_eq!(info.functions.age_millis, 500);

        assert_eq!(info.images.status, CategoryStatus::Disabled);
        assert!(info.images.collected_at.is_none());
        assert!(info.images.source.is_none());
        assert!(info.images.scope.is_none());
        assert!(info.images.reason_code.is_none());
        assert!(info.images.data.is_none());
        assert_eq!(info.images.age_millis, 0);

        assert_eq!(info.resources.status, CategoryStatus::Unavailable);
        assert_eq!(info.resources.reason_code.as_deref(), Some("NOT_COLLECTED"));
        assert!(info.resources.data.is_none());
        assert_eq!(info.resources.age_millis, 0);

        let limited = decode_fixture(2);
        assert_eq!(limited.functions.status, CategoryStatus::Unavailable);
        assert_eq!(
            limited.functions.reason_code.as_deref(),
            Some("LIMIT_EXCEEDED")
        );
        assert!(limited.functions.data.is_none());
        assert_eq!(limited.functions.age_millis, 0);
    }

    #[test]
    fn encode_replaces_oversized_functions_exactly_like_java() {
        let time = fixture_time();
        let limited_functions = (0..100)
            .map(|index| FunctionInfo {
                name: format!("fn{index}"),
                execution_mode: ExecutionMode::Local,
                image: Some("x".repeat(4_000)),
                backend: None,
            })
            .collect();
        let info = NodeInformation {
            schema_version: 1,
            node_id: "peer-a".to_owned(),
            sampled_at: time,
            functions: Category {
                status: CategoryStatus::Available,
                collected_at: Some(time),
                source: Some("catalog".to_owned()),
                scope: Some("node".to_owned()),
                reason_code: None,
                data: Some(limited_functions),
                age_millis: 500,
            },
            images: Category::disabled(),
            resources: Category::unavailable("NOT_COLLECTED"),
        };
        let encoded = encode(&info).expect("encode");
        assert_eq!(encoded.as_slice(), fixture(2).as_bytes());
    }

    #[test]
    fn encode_replaces_only_the_invalid_category() {
        let mut info = decode_fixture(0);
        info.functions.data = Some(vec![FunctionInfo {
            name: " \t".to_owned(),
            execution_mode: ExecutionMode::Local,
            image: None,
            backend: None,
        }]);
        let encoded = encode(&info).expect("encode");
        let bounded = decode(&encoded, "peer-a").expect("bounded snapshot decodes");

        assert_eq!(bounded.functions.status, CategoryStatus::Unavailable);
        assert_eq!(
            bounded.functions.reason_code.as_deref(),
            Some("LIMIT_EXCEEDED")
        );
        assert!(bounded.functions.data.is_none());
        assert_eq!(bounded.images.status, CategoryStatus::Partial);
        assert!(bounded.images.data.is_some());
        assert_eq!(bounded.resources.status, CategoryStatus::Available);
        assert!(bounded.resources.data.is_some());
    }

    #[test]
    fn encode_replaces_category_over_entry_limit() {
        let mut info = decode_fixture(0);
        let time = info.sampled_at;
        info.images.data = Some(ImageInventory {
            backend: "container-local".to_owned(),
            scope: "node".to_owned(),
            collected_at: time,
            status: ImageStatus::Available,
            reason_code: None,
            entries: (0..=MAX_ENTRIES)
                .map(|_| Entry {
                    node_id: None,
                    references: Vec::new(),
                    digest: Some("d".to_owned()),
                    image_id: None,
                })
                .collect(),
        });
        let encoded = encode(&info).expect("encode");
        let bounded = decode(&encoded, "peer-a").expect("bounded snapshot decodes");

        assert_eq!(bounded.images.status, CategoryStatus::Unavailable);
        assert_eq!(
            bounded.images.reason_code.as_deref(),
            Some("LIMIT_EXCEEDED")
        );
        assert!(bounded.images.data.is_none());
        assert_eq!(bounded.functions.status, CategoryStatus::Available);
        assert_eq!(bounded.resources.status, CategoryStatus::Available);
    }

    #[test]
    fn decode_rejects_wrong_identity_and_trailing_tokens() {
        let line = fixture(1);
        assert!(decode(line.as_bytes(), "peer-b").is_err());
        assert!(decode(format!("{line} {{}}").as_bytes(), "peer-a").is_err());
        assert!(decode(b"", "peer-a").is_err());
    }

    #[test]
    fn decode_rejects_wrong_schema_and_blank_identity() {
        let mut info = valid_snapshot();
        info.schema_version = 2;
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        info.node_id = " \t".to_owned();
        let bytes = serde_json::to_vec(&info).expect("serialize");
        assert!(decode(&bytes, "peer-a").is_err());
        assert!(decode(&bytes, " \t").is_err());
    }

    #[test]
    fn unknown_fields_are_ignored_within_the_read_constraints() {
        let line = fixture(1);
        let shallow = format!("{{\"futureField\":true,{}", &line[1..]);
        let info = decode(shallow.as_bytes(), "peer-a").expect("shallow unknown field accepted");
        assert_eq!(encode(&info).expect("encode").as_slice(), line.as_bytes());

        let deep = format!(
            "{{\"future\":{}0{},{}",
            "[".repeat(18),
            "]".repeat(18),
            &line[1..]
        );
        assert!(decode(deep.as_bytes(), "peer-a").is_err());

        let long_string = format!("{{\"future\":\"{}\",{}", "x".repeat(20_000), &line[1..]);
        assert!(decode(long_string.as_bytes(), "peer-a").is_err());

        let long_number = format!("{{\"future\":{},{}", "1".repeat(100), &line[1..]);
        assert!(decode(long_number.as_bytes(), "peer-a").is_err());
    }

    #[test]
    fn accepts_the_java_fixture_with_a_multibyte_category_source() {
        let source = "è".repeat(9_000);
        let snapshot = fixture(0).replace("\"catalog\"", &format!("\"{source}\""));
        let decoded = decode(snapshot.as_bytes(), "peer-a").expect("Java-compatible source");
        assert_eq!(decoded.functions.source.as_deref(), Some(source.as_str()));
    }

    #[test]
    fn names_and_string_values_have_distinct_utf16_limits() {
        let line = fixture(1);
        let with_field = |name: &str, value: &str| format!("{{\"{name}\":{value},{}", &line[1..]);
        let long_name = with_field(&"x".repeat(17_000), "null");
        assert!(decode(long_name.as_bytes(), "peer-a").is_ok());
        let oversized_name = with_field(&"x".repeat(51_000), "null");
        assert_eq!(
            decode(oversized_name.as_bytes(), "peer-a"),
            Err(CodecError::ReadConstraint)
        );
        let oversized_value = with_field("future", &format!("\"{}\"", "😀".repeat(9_000)));
        assert_eq!(
            decode(oversized_value.as_bytes(), "peer-a"),
            Err(CodecError::ReadConstraint)
        );
    }

    #[test]
    fn encode_drops_a_category_that_would_fail_its_read_constraints() {
        let mut info = valid_snapshot();
        info.functions.source = Some("x".repeat(20_000));
        let encoded = encode(&info).expect("replace oversized source");
        let decoded = decode(&encoded, "peer-a").expect("replacement must be readable");
        assert_eq!(
            decoded.functions.reason_code.as_deref(),
            Some("LIMIT_EXCEEDED")
        );
        assert_eq!(decoded.images, info.images);
        assert_eq!(decoded.resources, info.resources);
    }

    #[test]
    fn decode_rejects_payload_over_one_mib() {
        let mut bytes = fixture(1).as_bytes().to_vec();
        bytes.resize(MAX_BYTES + 1, b' ');
        assert!(decode(&bytes, "peer-a").is_err());
    }

    #[test]
    fn encode_rejects_body_over_one_mib() {
        let mut info = valid_snapshot();
        info.node_id = "x".repeat(MAX_BYTES);
        assert!(encode(&info).is_err());
    }

    #[test]
    fn decode_rejects_category_over_300_kib() {
        let time = fixture_time();
        let functions = (0..100)
            .map(|index| FunctionInfo {
                name: format!("fn{index}"),
                execution_mode: ExecutionMode::Local,
                image: Some("x".repeat(4_000)),
                backend: None,
            })
            .collect();
        let info = NodeInformation {
            schema_version: 1,
            node_id: "peer-a".to_owned(),
            sampled_at: time,
            functions: Category {
                status: CategoryStatus::Available,
                collected_at: Some(time),
                source: Some("catalog".to_owned()),
                scope: Some("node".to_owned()),
                reason_code: None,
                data: Some(functions),
                age_millis: 500,
            },
            images: Category::disabled(),
            resources: Category::unavailable("NOT_COLLECTED"),
        };
        let bytes = serde_json::to_vec(&info).expect("serialize");
        assert!(bytes.len() < MAX_BYTES);
        assert!(decode(&bytes, "peer-a").is_err());
    }

    fn inventory_snapshot(entries: usize) -> Vec<u8> {
        let time = fixture_time();
        let info = NodeInformation {
            schema_version: 1,
            node_id: "peer-a".to_owned(),
            sampled_at: time,
            functions: Category::disabled(),
            images: Category {
                status: CategoryStatus::Available,
                collected_at: Some(time),
                source: Some("runtime".to_owned()),
                scope: Some("node".to_owned()),
                reason_code: None,
                data: Some(ImageInventory {
                    backend: "container-local".to_owned(),
                    scope: "node".to_owned(),
                    collected_at: time,
                    status: ImageStatus::Available,
                    reason_code: None,
                    entries: (0..entries)
                        .map(|_| Entry {
                            node_id: None,
                            references: Vec::new(),
                            digest: Some("d".to_owned()),
                            image_id: None,
                        })
                        .collect(),
                }),
                age_millis: 0,
            },
            resources: Category::unavailable("NOT_COLLECTED"),
        };
        serde_json::to_vec(&info).expect("serialize inventory snapshot")
    }

    #[test]
    fn entry_count_limit_is_5000() {
        let accepted = inventory_snapshot(MAX_ENTRIES);
        assert!(accepted.len() < MAX_BYTES);
        let decoded = decode(&accepted, "peer-a").expect("5000 entries accepted");
        assert_eq!(
            decoded.images.data.expect("images").entries.len(),
            MAX_ENTRIES
        );

        let rejected = inventory_snapshot(MAX_ENTRIES + 1);
        assert!(rejected.len() < MAX_BYTES);
        assert!(decode(&rejected, "peer-a").is_err());
    }

    #[test]
    fn decode_rejects_category_metadata_violations() {
        let mut info = valid_snapshot();
        info.functions.data = None;
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        info.functions.status = CategoryStatus::Unavailable;
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        info.images.status = CategoryStatus::Disabled;
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        info.resources.age_millis = -1;
        assert_decode_rejected(&info);
    }

    #[test]
    fn decode_preserves_untagged_image_identity_without_digest() {
        let mut info = valid_snapshot();
        let entry = &mut info.images.data.as_mut().expect("images").entries[0];
        entry.references.clear();
        entry.digest = None;
        entry.image_id = Some("sha256:abc".to_owned());

        let bytes = serde_json::to_vec(&info).expect("serialize");
        let decoded = decode(&bytes, "peer-a").expect("untagged image decodes");
        let inventory = decoded.images.data.expect("images");
        let entry = &inventory.entries[0];
        assert!(entry.references.is_empty());
        assert_eq!(entry.digest, None);
        assert_eq!(entry.image_id.as_deref(), Some("sha256:abc"));
    }

    #[test]
    fn decode_rejects_typed_constraint_violations() {
        let mut info = valid_snapshot();
        info.resources
            .data
            .as_mut()
            .expect("resources")
            .environment_cpu_ratio = Some(1.5);
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        info.resources
            .data
            .as_mut()
            .expect("resources")
            .environment_memory_used_bytes = Some(-1);
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        {
            let resources = info.resources.data.as_mut().expect("resources");
            resources.environment_memory_used_bytes = Some(65);
            resources.environment_memory_total_bytes = Some(64);
        }
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        info.images.data.as_mut().expect("images").status = ImageStatus::Unavailable;
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        {
            let entry = &mut info.images.data.as_mut().expect("images").entries[0];
            entry.references.clear();
            entry.digest = None;
            entry.image_id = None;
        }
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        info.functions.data.as_mut().expect("functions")[0].name = " \t".to_owned();
        assert_decode_rejected(&info);

        let mut info = valid_snapshot();
        info.resources.data.as_mut().expect("resources").functions[0].queue_depth = -1;
        assert_decode_rejected(&info);
    }

    #[test]
    fn null_primitive_fields_follow_java_defaults() {
        let info = valid_snapshot();
        let mut value = serde_json::to_value(&info).expect("to_value");
        value["functions"]["ageMillis"] = Value::Null;
        value["resources"]["data"]["functions"][0]["queueDepth"] = Value::Null;
        let bytes = serde_json::to_vec(&value).expect("serialize");
        let decoded = decode(&bytes, "peer-a").expect("null primitives decode");
        assert_eq!(decoded.functions.age_millis, 0);
        assert_eq!(
            decoded.resources.data.expect("resources").functions[0].queue_depth,
            0
        );
    }

    #[test]
    fn timestamps_use_java_instant_fraction_groups() {
        let mut info = valid_snapshot();

        info.sampled_at = "2026-01-02T03:04:05.5Z".parse().expect("timestamp");
        let text = String::from_utf8(encode(&info).expect("encode")).expect("UTF-8");
        assert!(text.contains("\"sampledAt\":\"2026-01-02T03:04:05.500Z\""));

        info.sampled_at = "2026-01-02T03:04:05.123456Z".parse().expect("timestamp");
        let text = String::from_utf8(encode(&info).expect("encode")).expect("UTF-8");
        assert!(text.contains("\"sampledAt\":\"2026-01-02T03:04:05.123456Z\""));

        info.sampled_at = fixture_time();
        let text = String::from_utf8(encode(&info).expect("encode")).expect("UTF-8");
        assert!(text.contains("\"sampledAt\":\"2026-01-02T03:04:05.123456789Z\""));
    }
}
