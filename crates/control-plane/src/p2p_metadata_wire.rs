//! Typed ScalaCube metadata messages. The embedded metadata stays opaque.

use super::{Class, Member, decode_control, encode_control};
use crate::p2p_frame::MAX_PAYLOAD_BYTES;
use crate::p2p_java_wire::{END_BLOCK_DATA, OBJECT, invalid, write_block};
use std::{io, sync::Arc};

// ObjectOutputStream buffers primitive data in blocks of at most 1024 bytes.
const JAVA_BLOCK_SIZE: usize = 1024;

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Payload {
    Request(Arc<Member>),
    Response { member: Arc<Member>, bytes: Vec<u8> },
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct MetadataEnvelope {
    pub(crate) sender: String,
    pub(crate) correlation: String,
    pub(crate) payload: Payload,
}

pub(crate) fn decode(bytes: &[u8]) -> io::Result<MetadataEnvelope> {
    let (mut decoder, headers) = decode_control(bytes)?;
    let class = match headers.qualifier.as_str() {
        "sc/metadata/req" => Class::MetadataRequest,
        "sc/metadata/resp" => Class::MetadataResponse,
        _ => return Err(invalid("unsupported metadata qualifier")),
    };
    if decoder.reader.read_u8()? != OBJECT {
        return Err(invalid("expected ScalaCube metadata object"));
    }
    decoder.object(class)?;
    let member = decoder.member()?;
    let payload = if class == Class::MetadataResponse {
        let length = decoder.reader.read_block_u32()? as usize;
        let bytes = decoder.reader.read_block_bytes(length)?;
        Payload::Response { member, bytes }
    } else {
        Payload::Request(member)
    };
    decoder.end()?;
    if !decoder.reader.is_empty() {
        return Err(invalid("trailing bytes in metadata envelope"));
    }
    Ok(MetadataEnvelope {
        sender: headers.sender,
        correlation: headers.correlation,
        payload,
    })
}

pub(crate) fn encode(message: &MetadataEnvelope) -> io::Result<Vec<u8>> {
    let (qualifier, class, member) = match &message.payload {
        Payload::Request(member) => ("sc/metadata/req", Class::MetadataRequest, member),
        Payload::Response { member, .. } => ("sc/metadata/resp", Class::MetadataResponse, member),
    };
    let mut encoder = encode_control(qualifier, &message.sender, &message.correlation)?;
    encoder.object(OBJECT, class)?;
    encoder.member(member)?;
    if let Payload::Response { bytes, .. } = &message.payload {
        if bytes.len() > MAX_PAYLOAD_BYTES as usize {
            return Err(invalid("ScalaCube metadata exceeds the frame limit"));
        }
        let first = bytes.len().min(JAVA_BLOCK_SIZE - 4);
        let mut block = Vec::with_capacity(4 + first);
        block.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        block.extend_from_slice(&bytes[..first]);
        write_block(&mut encoder.bytes, &block)?;
        for chunk in bytes[first..].chunks(JAVA_BLOCK_SIZE) {
            write_block(&mut encoder.bytes, chunk)?;
        }
    }
    encoder.bytes.push(END_BLOCK_DATA);
    if encoder.bytes.len() > MAX_PAYLOAD_BYTES as usize {
        return Err(invalid(
            "ScalaCube metadata envelope exceeds the frame limit",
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
            .find(|row| row.split('\t').next() == Some(qualifier))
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
    fn captured_java_metadata_round_trips_exactly() {
        let request = capture("sc/metadata/req");
        let response = capture("sc/metadata/resp");
        let decoded_request = decode(&request).unwrap();
        let decoded_response = decode(&response).unwrap();
        let Payload::Request(target) = &decoded_request.payload else {
            panic!("expected request")
        };
        let Payload::Response { member, bytes } = &decoded_response.payload else {
            panic!("expected response")
        };
        assert_eq!(target, member);
        assert_eq!(member.address, decoded_response.sender);
        assert_eq!(decoded_request.correlation, decoded_response.correlation);
        assert_eq!(bytes, &[0xac, 0xed, 0, 5, 0x70]);
        assert_eq!(encode(&decoded_request).unwrap(), request);
        assert_eq!(encode(&decoded_response).unwrap(), response);
    }

    #[test]
    fn captured_java_multiblock_metadata_round_trips_exactly() {
        let wire =
            include_str!("../../../tools/java-oracles/p2p-membership/metadata-multiblock.hex");
        let frame = from_hex(wire.trim());
        let decoded = decode(&frame).unwrap();
        let Payload::Response { member, bytes } = &decoded.payload else {
            panic!("expected response")
        };
        assert_eq!(decoded.correlation, "metadata-probe");
        assert_eq!(decoded.sender, "127.0.0.1:7733");
        assert_eq!(member.id, "edge-one");
        assert_eq!(member.alias.as_deref(), Some("mélèze"));
        assert_eq!(member.namespace, "default");
        assert_eq!(&bytes[..7], &[0xac, 0xed, 0, 5, 0x74, 0x08, 0x34]);
        assert_eq!(&bytes[7..], "edge-é".repeat(300).as_bytes());
        assert_eq!(encode(&decoded).unwrap(), frame);
    }

    #[test]
    fn metadata_crosses_block_boundaries_without_interpreting_bytes() {
        let mut message = decode(&capture("sc/metadata/resp")).unwrap();
        let Payload::Response { bytes, .. } = &mut message.payload else {
            panic!("expected response")
        };
        *bytes = (0..=255).cycle().take(2 * JAVA_BLOCK_SIZE + 9).collect();
        assert_eq!(decode(&encode(&message).unwrap()).unwrap(), message);
    }

    #[test]
    fn metadata_rejects_truncation_and_trailing_bytes() {
        let mut frame = capture("sc/metadata/resp");
        for end in 0..frame.len() {
            assert!(decode(&frame[..end]).is_err());
        }
        frame.push(0);
        assert!(decode(&frame).is_err());
    }
}
