//! Typed ScalaCube failure detector pings, relay requests and acknowledgements.

use std::{io, sync::Arc};

use super::{Class, Member, decode_control, encode_control};
use crate::p2p_frame::MAX_PAYLOAD_BYTES;
use crate::p2p_java_wire::{END_BLOCK_DATA, ENUM, NULL, OBJECT, invalid};

const PING: &str = "sc/fdetector/ping";
const PING_REQ: &str = "sc/fdetector/pingReq";
const ACK: &str = "sc/fdetector/pingAck";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AckType {
    DestOk,
    DestGone,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Kind {
    Ping,
    PingReq,
    Ack(AckType),
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct DetectorMessage {
    pub(crate) sender: String,
    pub(crate) correlation: String,
    pub(crate) from: Arc<Member>,
    pub(crate) to: Arc<Member>,
    pub(crate) original_issuer: Option<Arc<Member>>,
    pub(crate) kind: Kind,
}

pub(crate) fn decode(bytes: &[u8]) -> io::Result<DetectorMessage> {
    let (mut decoder, headers) = decode_control(bytes)?;
    if !matches!(headers.qualifier.as_str(), PING | PING_REQ | ACK)
        || decoder.reader.read_u8()? != OBJECT
    {
        return Err(invalid("expected ScalaCube failure detector message"));
    }
    decoder.object(Class::PingData)?;
    let from = decoder.member()?;
    let to = decoder.member()?;
    let original_issuer = decoder.optional_member()?;
    let kind = match (headers.qualifier.as_str(), decoder.reader.read_u8()?) {
        (PING, NULL) => Kind::Ping,
        (PING_REQ, NULL) if original_issuer.is_none() => Kind::PingReq,
        (ACK, ENUM) => {
            decoder.object(Class::AckType)?;
            match decoder.string()?.as_str() {
                "DEST_OK" => Kind::Ack(AckType::DestOk),
                "DEST_GONE" => Kind::Ack(AckType::DestGone),
                _ => return Err(invalid("unknown ScalaCube failure detector outcome")),
            }
        }
        _ => return Err(invalid("unexpected ScalaCube failure detector outcome")),
    };
    decoder.end()?;
    if !decoder.reader.is_empty() {
        return Err(invalid(
            "trailing bytes in ScalaCube failure detector message",
        ));
    }
    Ok(DetectorMessage {
        sender: headers.sender,
        correlation: headers.correlation,
        from,
        to,
        original_issuer,
        kind,
    })
}

pub(crate) fn encode(message: &DetectorMessage) -> io::Result<Vec<u8>> {
    let qualifier = match message.kind {
        Kind::Ping => PING,
        Kind::PingReq if message.original_issuer.is_none() => PING_REQ,
        Kind::PingReq => return Err(invalid("unexpected issuer on ScalaCube ping request")),
        Kind::Ack(_) => ACK,
    };
    let mut encoder = encode_control(qualifier, &message.sender, &message.correlation)?;
    encoder.object(OBJECT, Class::PingData)?;
    encoder.member(&message.from)?;
    encoder.member(&message.to)?;
    if let Some(issuer) = &message.original_issuer {
        encoder.member(issuer)?;
    } else {
        encoder.bytes.push(NULL);
    }
    match message.kind {
        Kind::Ping | Kind::PingReq => encoder.bytes.push(NULL),
        Kind::Ack(outcome) => {
            encoder.object(ENUM, Class::AckType)?;
            encoder.string(match outcome {
                AckType::DestOk => "DEST_OK",
                AckType::DestGone => "DEST_GONE",
            })?;
        }
    }
    encoder.bytes.push(END_BLOCK_DATA);
    if encoder.bytes.len() > MAX_PAYLOAD_BYTES as usize {
        return Err(invalid(
            "ScalaCube failure detector message exceeds the frame limit",
        ));
    }
    Ok(encoder.bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capture(qualifier: &str) -> Vec<u8> {
        let table =
            include_str!("../../../tools/java-oracles/p2p-membership/observed-control-wire.tsv");
        let (_, wire) = table
            .lines()
            .find(|row| {
                row.split_once('\t')
                    .is_some_and(|(key, _)| key == qualifier)
            })
            .unwrap()
            .rsplit_once('\t')
            .unwrap();
        from_hex(wire)
    }

    fn from_hex(wire: &str) -> Vec<u8> {
        (0..wire.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&wire[index..index + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn captured_java_direct_ping_and_ack_round_trip_exactly() {
        let ping_wire = capture("sc/fdetector/ping");
        let ack_wire = capture("sc/fdetector/pingAck");
        let ping = decode(&ping_wire).unwrap();
        let ack = decode(&ack_wire).unwrap();
        assert_eq!(ping.kind, Kind::Ping);
        assert_eq!(ack.kind, Kind::Ack(AckType::DestOk));
        assert_eq!(ping.correlation, ack.correlation);
        assert_eq!(ping.from, ack.from);
        assert_eq!(ping.to, ack.to);
        assert_eq!(ping.from.address, ping.sender);
        assert_eq!(ping.to.address, ack.sender);
        assert!(ping.original_issuer.is_none());
        assert!(ack.original_issuer.is_none());
        assert_eq!(encode(&ping).unwrap(), ping_wire);
        assert_eq!(encode(&ack).unwrap(), ack_wire);
    }

    #[test]
    fn java_destination_gone_round_trips_exactly() {
        let wire = include_str!("../../../tools/java-oracles/p2p-membership/ping-dest-gone.hex");
        let frame = from_hex(wire.trim());
        let reply = decode(&frame).unwrap();
        assert_eq!(reply.kind, Kind::Ack(AckType::DestGone));
        assert_eq!(reply.from.alias.as_deref(), Some("mélèze"));
        assert_eq!(reply.to.id, "edge-two");
        assert_eq!(reply.sender, reply.to.address);
        assert!(reply.original_issuer.is_none());
        assert_eq!(encode(&reply).unwrap(), frame);
    }

    #[test]
    fn ping_preserves_the_original_issuer_member_reference() {
        let mut ping = decode(&capture(PING)).unwrap();
        ping.original_issuer = Some(Arc::clone(&ping.from));
        let decoded = decode(&encode(&ping).unwrap()).unwrap();
        assert!(Arc::ptr_eq(
            &decoded.from,
            decoded.original_issuer.as_ref().unwrap()
        ));
        assert_eq!(decoded, ping);
    }

    #[test]
    fn java_ping_request_round_trips_exactly() {
        let wire = include_str!("../../../tools/java-oracles/p2p-membership/ping-request.hex");
        let frame = from_hex(wire.trim());
        let request = decode(&frame).unwrap();
        assert_eq!(request.kind, Kind::PingReq);
        assert_eq!(request.correlation, "ping-probe");
        assert_eq!(request.from.address, request.sender);
        assert!(request.original_issuer.is_none());
        assert_eq!(encode(&request).unwrap(), frame);
    }
}
