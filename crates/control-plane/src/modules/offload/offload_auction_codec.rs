//! Bounded Java-compatible wire records for the one-shot auction.
//! The caller owns transport identity, phase progression and receipt deduplication.

use std::{fmt, io};

use jiff::Timestamp;
use serde::de::{Error as _, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use crate::java_json::{JsonObject, decimal_seconds_nanos, finite_number, object};
use crate::java_text::java_is_blank;
use crate::offload_auction_state::{Assignment, AuctionState, ReceivedBid, RoundEnvelope};
use crate::offload_bids::{Bid, MAX_EXACT_UNITS, Offer};

pub(crate) const MAX_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_BATCH_MESSAGES: usize = 1000;

#[derive(Debug)]
pub(crate) enum CodecError {
    Size,
    Json(serde_json::Error),
    InvalidBatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum Phase {
    Hello,
    Offers,
    Bids,
    Grants,
    Check,
    Ready,
    ReadyAck,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Kind {
    Offer,
    Bid,
    Grant,
    ReadyConfirm,
}

impl Phase {
    fn kind(self) -> Option<Kind> {
        match self {
            Self::Hello | Self::Check => None,
            Self::Offers => Some(Kind::Offer),
            Self::Bids => Some(Kind::Bid),
            Self::Grants => Some(Kind::Grant),
            Self::Ready | Self::ReadyAck => Some(Kind::ReadyConfirm),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Batch {
    schema_version: u32,
    sender_id: String,
    incarnation: String,
    epoch: i64,
    round: i32,
    phase: Phase,
    #[serde(deserialize_with = "instant")]
    starts_at: Timestamp,
    #[serde(deserialize_with = "instant")]
    ends_at: Timestamp,
    changed: bool,
    #[serde(deserialize_with = "messages")]
    messages: Vec<Message>,
    #[serde(deserialize_with = "finite_number")]
    flow_quantum: f64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct LogicalBatch {
    schema_version: u32,
    session_id: String,
    max_rounds: i32,
    #[serde(deserialize_with = "object")]
    batch: Batch,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Envelope {
    schema_version: u32,
    sender_id: String,
    incarnation: String,
    epoch: i64,
    round: i32,
    message_id: String,
    plan_revision: i64,
    #[serde(deserialize_with = "instant")]
    valid_from: Timestamp,
    #[serde(deserialize_with = "instant")]
    valid_until: Timestamp,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Message {
    #[serde(deserialize_with = "object")]
    envelope: Envelope,
    kind: Kind,
    target: String,
    #[serde(deserialize_with = "nullable_object")]
    offer: Option<WireOffer>,
    #[serde(deserialize_with = "nullable_object")]
    bid: Option<WireBid>,
    #[serde(deserialize_with = "nullable_object")]
    assignment: Option<WireAssignment>,
}

// Remote derives give the existing domain values a wire shape without adding
// Serde, wire names or parser dependencies to the auction calculations.
#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct WireOffer(#[serde(with = "OfferFields")] Offer);

#[derive(Serialize, Deserialize)]
#[serde(remote = "Offer", rename_all = "camelCase", deny_unknown_fields)]
struct OfferFields {
    seller_id: String,
    incarnation: String,
    function: String,
    version: String,
    generation: i64,
    quantity: i64,
    #[serde(rename = "residualMemoryMiB")]
    residual_memory_mib: i64,
    #[serde(rename = "memoryMiB")]
    memory_mib: i64,
    #[serde(deserialize_with = "finite_number")]
    demand_seconds: f64,
    #[serde(deserialize_with = "finite_number")]
    utilization: f64,
    #[serde(deserialize_with = "finite_number")]
    price: f64,
    #[serde(deserialize_with = "finite_number")]
    beta: f64,
    #[serde(deserialize_with = "finite_number")]
    latency_seconds: f64,
    #[serde(deserialize_with = "finite_number")]
    fairness: f64,
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct WireBid(#[serde(with = "BidFields")] Bid);

#[derive(Serialize, Deserialize)]
#[serde(remote = "Bid", rename_all = "camelCase", deny_unknown_fields)]
struct BidFields {
    function: String,
    version: String,
    buyer_generation: i64,
    quantity: i64,
    #[serde(deserialize_with = "finite_number")]
    price: f64,
    memory_only: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct WireAssignment(#[serde(with = "AssignmentFields")] Assignment);

#[derive(Serialize, Deserialize)]
#[serde(remote = "Assignment", rename_all = "camelCase", deny_unknown_fields)]
struct AssignmentFields {
    id: String,
    #[serde(rename = "buyerId")]
    buyer: String,
    buyer_incarnation: String,
    #[serde(rename = "sellerId")]
    seller: String,
    seller_incarnation: String,
    function: String,
    version: String,
    seller_generation: i64,
    buyer_generation: i64,
    epoch: i64,
    quantity: i64,
    #[serde(rename = "readyConfirmed")]
    ready: bool,
}

fn instant<'de, D: Deserializer<'de>>(decoder: D) -> Result<Timestamp, D::Error> {
    let raw = <&RawValue>::deserialize(decoder)?.get();
    if raw.len() > 1024 {
        return Err(D::Error::custom("timestamp too long"));
    }
    let timestamp = if raw.starts_with('"') {
        serde_json::from_str::<String>(raw)
            .ok()
            .and_then(|value| value.parse().ok())
    } else {
        decimal_seconds_nanos(raw).and_then(|nanos| Timestamp::from_nanosecond(nanos).ok())
    };
    timestamp.ok_or_else(|| D::Error::custom("invalid timestamp"))
}

fn nullable_object<'de, D, T>(decoder: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<JsonObject<T>>::deserialize(decoder).map(|value| value.map(|JsonObject(item)| item))
}

fn messages<'de, D: Deserializer<'de>>(decoder: D) -> Result<Vec<Message>, D::Error> {
    struct Messages;
    impl<'de> Visitor<'de> for Messages {
        type Value = Vec<Message>;

        fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(out, "an array of at most {MAX_BATCH_MESSAGES} messages")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut messages = Vec::new();
            while messages.len() < MAX_BATCH_MESSAGES {
                let Some(JsonObject(message)) = seq.next_element()? else {
                    return Ok(messages);
                };
                messages.push(message);
            }
            if seq.next_element::<IgnoredAny>()?.is_some() {
                return Err(A::Error::custom("too many auction messages"));
            }
            Ok(messages)
        }
    }
    decoder.deserialize_seq(Messages)
}

fn texts(values: &[&str]) -> bool {
    values
        .iter()
        .all(|value| value.encode_utf16().take(257).count() <= 256 && !java_is_blank(value))
}

impl Message {
    fn valid(&self, batch: &Batch) -> bool {
        let envelope = &self.envelope;
        if Some(self.kind) != batch.phase.kind()
            || envelope.schema_version != 1
            || envelope.plan_revision < 0
            || envelope.sender_id != batch.sender_id
            || envelope.incarnation != batch.incarnation
            || envelope.epoch != batch.epoch
            || envelope.round != batch.round
            || envelope.valid_from != batch.starts_at
            || envelope.valid_until != batch.ends_at
            || !texts(&[&envelope.message_id, &self.target])
        {
            return false;
        }
        match (self.kind, &self.offer, &self.bid, &self.assignment) {
            (Kind::Offer, Some(WireOffer(offer)), None, None) => {
                offer.is_valid()
                    && offer.price >= 0.0
                    && offer.beta >= 0.0
                    && offer.utilization <= 1.0
                    && offer.seller_id == batch.sender_id
                    && offer.incarnation == batch.incarnation
                    && texts(&[&offer.function, &offer.version])
            }
            (Kind::Bid, None, Some(WireBid(bid)), None) => {
                texts(&[&bid.function, &bid.version])
                    && bid.buyer_generation > 0
                    && (0..=MAX_EXACT_UNITS).contains(&bid.quantity)
                    && bid.memory_only == (bid.quantity == 0)
                    && bid.price.is_finite()
                    && bid.price >= 0.0
            }
            (Kind::Grant | Kind::ReadyConfirm, None, None, Some(WireAssignment(assignment))) => {
                texts(&[
                    &assignment.id,
                    &assignment.buyer,
                    &assignment.buyer_incarnation,
                    &assignment.seller,
                    &assignment.seller_incarnation,
                    &assignment.function,
                    &assignment.version,
                ]) && assignment.epoch == batch.epoch
                    && assignment.buyer_generation > 0
                    && assignment.seller_generation > 0
                    && (0..=MAX_EXACT_UNITS).contains(&assignment.quantity)
            }
            _ => false,
        }
    }

    fn apply(self, auction: &mut AuctionState) -> bool {
        let envelope = RoundEnvelope {
            sender: self.envelope.sender_id,
            incarnation: self.envelope.incarnation,
            target: self.target,
            round: self.envelope.round,
            message: self.envelope.message_id,
            epoch: self.envelope.epoch,
            start: self.envelope.valid_from.as_nanosecond(),
            end: self.envelope.valid_until.as_nanosecond(),
            revision: self.envelope.plan_revision,
        };
        match (self.kind, self.offer, self.bid, self.assignment) {
            (Kind::Offer, Some(WireOffer(offer)), None, None) => {
                auction.receive_offer(envelope, offer)
            }
            (Kind::Bid, None, Some(WireBid(bid)), None) => {
                auction.receive_bid(ReceivedBid { envelope, bid })
            }
            (Kind::Grant, None, None, Some(WireAssignment(grant))) => {
                auction.receive_grant(envelope, grant)
            }
            _ => false,
        }
    }
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, CodecError> {
    if bytes.is_empty() || bytes.len() > MAX_BYTES {
        return Err(CodecError::Size);
    }
    serde_json::from_slice::<JsonObject<T>>(bytes)
        .map(|JsonObject(batch)| batch)
        .map_err(CodecError::Json)
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, CodecError> {
    #[derive(Default)]
    struct Bounded {
        bytes: Vec<u8>,
        full: bool,
    }

    impl io::Write for Bounded {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if data.len() > MAX_BYTES - self.bytes.len() {
                self.full = true;
                return Err(io::Error::other("auction batch exceeds byte limit"));
            }
            let needed = self.bytes.len() + data.len();
            if needed > self.bytes.capacity() {
                let capacity = needed
                    .max(self.bytes.capacity().saturating_mul(2))
                    .min(MAX_BYTES);
                self.bytes
                    .try_reserve_exact(capacity - self.bytes.len())
                    .map_err(io::Error::other)?;
            }
            self.bytes.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut buffer = Bounded::default();
    match serde_json::to_writer(&mut buffer, value) {
        Ok(()) => Ok(buffer.bytes),
        Err(_) if buffer.full => Err(CodecError::Size),
        Err(error) => Err(CodecError::Json(error)),
    }
}

pub(crate) enum RoundPayload<'a> {
    Hello,
    Offers(&'a [Offer]),
    Bids(&'a [Bid]),
    Grants(&'a [Assignment]),
    Check(bool),
    Ready(&'a [Assignment]),
    ReadyAck(&'a [Assignment]),
}

impl RoundPayload<'_> {
    pub(crate) fn phase(&self) -> Phase {
        match self {
            Self::Hello => Phase::Hello,
            Self::Offers(_) => Phase::Offers,
            Self::Bids(_) => Phase::Bids,
            Self::Grants(_) => Phase::Grants,
            Self::Check(_) => Phase::Check,
            Self::Ready(_) => Phase::Ready,
            Self::ReadyAck(_) => Phase::ReadyAck,
        }
    }
}

impl Batch {
    pub(crate) fn outgoing(
        envelope: &RoundEnvelope,
        quantum: f64,
        payload: RoundPayload<'_>,
    ) -> Result<Self, CodecError> {
        let phase = payload.phase();
        let starts_at =
            Timestamp::from_nanosecond(envelope.start).map_err(|_| CodecError::InvalidBatch)?;
        let ends_at =
            Timestamp::from_nanosecond(envelope.end).map_err(|_| CodecError::InvalidBatch)?;
        let message = |index, kind, offer, bid, assignment| Message {
            envelope: Envelope {
                schema_version: 1,
                sender_id: envelope.sender.clone(),
                incarnation: envelope.incarnation.clone(),
                epoch: envelope.epoch,
                round: envelope.round,
                message_id: format!("{phase:?}:{index}"),
                plan_revision: envelope.revision,
                valid_from: starts_at,
                valid_until: ends_at,
            },
            kind,
            target: envelope.target.clone(),
            offer,
            bid,
            assignment,
        };
        let messages = match payload {
            RoundPayload::Offers(offers) => offers
                .iter()
                .take(MAX_BATCH_MESSAGES + 1)
                .enumerate()
                .map(|(index, offer)| {
                    message(
                        index,
                        Kind::Offer,
                        Some(WireOffer(offer.clone())),
                        None,
                        None,
                    )
                })
                .collect(),
            RoundPayload::Bids(bids) => bids
                .iter()
                .take(MAX_BATCH_MESSAGES + 1)
                .enumerate()
                .map(|(index, bid)| {
                    message(index, Kind::Bid, None, Some(WireBid(bid.clone())), None)
                })
                .collect(),
            RoundPayload::Grants(grants) => grants
                .iter()
                .filter(|grant| grant.buyer == envelope.target)
                .take(MAX_BATCH_MESSAGES + 1)
                .enumerate()
                .map(|(index, grant)| {
                    message(
                        index,
                        Kind::Grant,
                        None,
                        None,
                        Some(WireAssignment(grant.clone())),
                    )
                })
                .collect(),
            RoundPayload::Ready(assignments) | RoundPayload::ReadyAck(assignments) => assignments
                .iter()
                .take(MAX_BATCH_MESSAGES + 1)
                .enumerate()
                .map(|(index, assignment)| {
                    message(
                        index,
                        Kind::ReadyConfirm,
                        None,
                        None,
                        Some(WireAssignment(assignment.clone())),
                    )
                })
                .collect(),
            RoundPayload::Hello | RoundPayload::Check(_) => Vec::new(),
        };

        Ok(Self {
            schema_version: 1,
            sender_id: envelope.sender.clone(),
            incarnation: envelope.incarnation.clone(),
            epoch: envelope.epoch,
            round: envelope.round,
            phase,
            starts_at,
            ends_at,
            changed: matches!(payload, RoundPayload::Check(true)),
            messages,
            flow_quantum: quantum,
        })
    }

    pub(crate) fn confirmations(&self) -> impl Iterator<Item = (&str, &Assignment)> {
        self.messages.iter().filter_map(|message| {
            message
                .assignment
                .as_ref()
                .map(|assignment| (message.target.as_str(), &assignment.0))
        })
    }

    pub(crate) fn sender(&self) -> (&str, &str) {
        (&self.sender_id, &self.incarnation)
    }

    pub(crate) fn position(&self) -> (i32, Phase) {
        (self.round, self.phase)
    }

    pub(crate) fn matches_epoch(
        &self,
        epoch: i64,
        starts_at: i128,
        ends_at: i128,
        quantum: f64,
    ) -> bool {
        self.epoch == epoch
            && self.starts_at.as_nanosecond() == starts_at
            && self.ends_at.as_nanosecond() == ends_at
            && self.flow_quantum == quantum
    }

    fn valid(&self) -> bool {
        self.schema_version == 1
            && texts(&[&self.sender_id, &self.incarnation])
            && self.epoch >= 0
            && self.round >= 0
            && self.starts_at < self.ends_at
            && self.flow_quantum.is_finite()
            && self.flow_quantum > 0.0
            && self.messages.len() <= MAX_BATCH_MESSAGES
            && self.messages.iter().all(|message| message.valid(self))
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let batch: Self = decode(bytes)?;
        batch
            .valid()
            .then_some(batch)
            .ok_or(CodecError::InvalidBatch)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if !self.valid() {
            return Err(CodecError::InvalidBatch);
        }
        encode(self)
    }

    /// The caller checks peer, session and phase before delivering the batch.
    /// READY and READY_ACK belong to the separate actuation exchange.
    pub(crate) fn apply_round(self, auction: &mut AuctionState) -> usize {
        self.messages
            .into_iter()
            .map(|message| usize::from(message.apply(auction)))
            .sum()
    }
}

impl LogicalBatch {
    pub(crate) fn outgoing(session_id: String, max_rounds: i32, batch: Batch) -> Self {
        Self {
            schema_version: 2,
            session_id,
            max_rounds,
            batch,
        }
    }

    pub(crate) fn for_session(self, session: &str, max_rounds: i32) -> Option<Batch> {
        (self.session_id == session && self.max_rounds == max_rounds).then_some(self.batch)
    }

    fn valid(&self) -> bool {
        self.schema_version == 2
            && texts(&[&self.session_id])
            && (1..=1000).contains(&self.max_rounds)
            && self.batch.round < self.max_rounds
            && self.batch.valid()
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let batch: Self = decode(bytes)?;
        batch
            .valid()
            .then_some(batch)
            .ok_or(CodecError::InvalidBatch)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if !self.valid() {
            return Err(CodecError::InvalidBatch);
        }
        encode(self)
    }
}

impl fmt::Display for CodecError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Size => out.write_str("auction batch must contain 1 to 1048576 bytes"),
            Self::Json(error) => write!(out, "invalid auction JSON: {error}"),
            Self::InvalidBatch => out.write_str("invalid auction batch fields"),
        }
    }
}

impl std::error::Error for CodecError {}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    const JAVA: &str =
        include_str!("../../../../../tools/java-oracles/one-shot-auction-codec/results.tsv");

    fn fixture(name: &str) -> &str {
        JAVA.lines()
            .find_map(|line| {
                let (label, value) = line.split_once('\t')?;
                (label == name).then_some(value)
            })
            .unwrap()
    }

    fn json(bytes: &[u8]) -> Value {
        serde_json::from_slice(bytes).unwrap()
    }

    #[test]
    fn java_batches_round_trip() {
        for name in [
            "hello",
            "offer",
            "bid",
            "grant",
            "check",
            "ready",
            "ready_ack",
            "logical",
        ] {
            let bytes = fixture(name).as_bytes();
            let encoded = if name == "logical" {
                LogicalBatch::decode(bytes).unwrap().encode().unwrap()
            } else {
                Batch::decode(bytes).unwrap().encode().unwrap()
            };
            assert_eq!(json(&encoded), json(bytes), "{name}");
        }
    }

    #[test]
    fn aggregate_batch_payload_grows_only_with_quantity_digits() {
        let mut input = json(fixture("bid").as_bytes());
        for quantum in [1.0, 0.001] {
            input["flowQuantum"] = Value::from(quantum);
            let lengths = [1_i64, 1_000_000, MAX_EXACT_UNITS].map(|quantity| {
                input["messages"][0]["bid"]["quantity"] = Value::from(quantity);
                let bytes = serde_json::to_vec(&input).unwrap();
                let batch = Batch::decode(&bytes).unwrap();
                let encoded = batch.encode().unwrap();
                assert_eq!(json(&encoded), input);
                encoded.len()
            });
            assert_eq!(lengths[1] - lengths[0], 6);
            assert_eq!(lengths[2] - lengths[0], 15);
        }
    }

    #[test]
    fn matches_java_strict_fields_and_numeric_instants() {
        let bid = fixture("bid");
        for (name, old, new) in [
            ("missing_offer", "\"offer\":null,", ""),
            ("null_round", "\"round\":2", "\"round\":null"),
            (
                "extra_field",
                "\"schemaVersion\":1",
                "\"schemaVersion\":1,\"extra\":true",
            ),
            ("null_slot", "\"offer\":null", "\"offer\":[]"),
            ("wrong_phase", "\"phase\":\"BIDS\"", "\"phase\":\"CHECK\""),
            ("numeric_phase", "\"phase\":\"BIDS\"", "\"phase\":2"),
            ("negative_price", "\"price\":0.01", "\"price\":-0.01"),
            ("negative_zero", "\"price\":0.01", "\"price\":-0.0"),
            ("float_integer", "\"epoch\":42", "\"epoch\":42.0"),
            (
                "numeric_time",
                "\"2026-10-04T10:00:00.123456789Z\"",
                "1791108000.123456789",
            ),
        ] {
            let input = bid.replace(old, new);
            assert_ne!(input, bid, "{name}");
            let result = Batch::decode(input.as_bytes());
            match fixture(name).strip_prefix("accept\t") {
                Some(expected) => {
                    let output = result.unwrap().encode().unwrap();
                    assert_eq!(json(&output), json(expected.as_bytes()), "{name}");
                    if name == "negative_zero" {
                        assert!(
                            String::from_utf8(output)
                                .unwrap()
                                .contains("\"price\":-0.0")
                        );
                    }
                }
                None => assert!(result.is_err(), "{name}"),
            }
        }
    }

    #[test]
    fn rejects_an_unknown_schema_in_an_otherwise_valid_batch() {
        let wire = fixture("bid");
        let mut batch = json(wire.as_bytes());
        assert_eq!(batch["schemaVersion"], 1);
        assert!(Batch::decode(wire.as_bytes()).is_ok());
        batch["schemaVersion"] = Value::from(2);
        assert!(matches!(
            Batch::decode(&serde_json::to_vec(&batch).unwrap()),
            Err(CodecError::InvalidBatch),
        ));
    }

    #[test]
    fn rejects_bad_identity_payload_count_and_byte_size() {
        let bid = fixture("bid");
        for input in [
            bid.replacen("edge-a", "other", 1),
            bid.replace("\"epoch\":42", "\"epoch\":-1"),
            bid.replace("9007199254740991", "9007199254740992"),
            bid.replace("image-v1", &"🙂".repeat(129)),
            bid.replace("image-v1", "\u{2003}"),
            format!("{bid}{{}}"),
        ] {
            assert!(Batch::decode(input.as_bytes()).is_err());
        }
        let mut batch = json(bid.as_bytes());
        let message = batch["messages"][0].clone();
        batch["messages"] = Value::Array(vec![message.clone(); 1000]);
        assert!(Batch::decode(&serde_json::to_vec(&batch).unwrap()).is_ok());
        batch["messages"].as_array_mut().unwrap().push(message);
        assert!(Batch::decode(&serde_json::to_vec(&batch).unwrap()).is_err());
        assert!(
            LogicalBatch::decode(
                fixture("logical")
                    .replace("\"maxRounds\":4", "\"maxRounds\":2")
                    .as_bytes()
            )
            .is_err()
        );

        let mut padded = bid.as_bytes().to_vec();
        padded.resize(MAX_BYTES, b' ');
        assert!(Batch::decode(&padded).is_ok());
        padded.push(b' ');
        assert!(matches!(Batch::decode(&padded), Err(CodecError::Size)));
        assert!(matches!(
            encode(&"a".repeat(MAX_BYTES)),
            Err(CodecError::Size)
        ));
    }
}
