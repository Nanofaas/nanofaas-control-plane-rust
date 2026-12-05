//! NanoFaaS application messages carried by the ScalaCube compatibility path.
//! The writer emits only the fixed application headers and a byte-array
//! payload. The decoder accepts the same JDK ObjectOutputStream envelope model
//! and classifies only `p2p.req`, `p2p.res` and `p2p.msg`. Membership control
//! objects remain outside this module.
//!
//! The decoder is deliberately not a general Java object resolver. Header
//! names use block-mode modified UTF and header values are `TC_STRING` or a
//! reference to an earlier `TC_STRING`. `TC_LONGSTRING` is rejected: the tested
//! application messages carry the fixed `q`, `sender`, `topic` and `cid`
//! headers, whose values the Rust writer bounds to a 16-bit modified UTF
//! length. The payload is the exact serialized `byte[]` descriptor or
//! `TC_NULL`, which is normalized to an empty slice. Other classes, including
//! the membership payloads in the Java oracle, are rejected.

use std::io;

use crate::p2p_frame::MAX_PAYLOAD_BYTES;

const STREAM_HEADER: [u8; 4] = [0xac, 0xed, 0, 5];
const BLOCK_DATA: u8 = 0x77;
const STRING: u8 = 0x74;
const REFERENCE: u8 = 0x71;
const NULL: u8 = 0x70;
const ARRAY: u8 = 0x75;
const CLASS_DESCRIPTOR: u8 = 0x72;
const END_BLOCK_DATA: u8 = 0x78;
const BLOCK_DATA_LONG: u8 = 0x7a;
const BASE_WIRE_HANDLE: u32 = 0x7e0000;
const MAX_HEADERS: u32 = 16;
const BYTE_ARRAY_UID: [u8; 8] = [0xac, 0xf3, 0x17, 0xf8, 0x06, 0x08, 0x54, 0xe0];
const BYTE_ARRAY_FLAGS: u8 = 0x02;
// TC_ARRAY followed by the Java byte[] class descriptor with serialVersionUID
// acf317f8060854e0, SC_SERIALIZABLE, no fields and no superclass descriptor.
const BYTE_ARRAY: [u8; 19] = [
    0x75, 0x72, 0, 2, b'[', b'B', 0xac, 0xf3, 0x17, 0xf8, 0x06, 0x08, 0x54, 0xe0, 2, 0, 0, 0x78,
    0x70,
];

pub(crate) enum ApplicationMessage<'a> {
    Send {
        topic: &'a str,
    },
    Request {
        topic: &'a str,
        correlation: &'a str,
    },
    Response {
        correlation: &'a str,
    },
}

pub(crate) fn encode(
    sender: &str,
    message: ApplicationMessage<'_>,
    payload: &[u8],
) -> io::Result<Vec<u8>> {
    let (qualifier, topic, correlation) = match message {
        ApplicationMessage::Send { topic } => ("p2p.msg", Some(topic), None),
        ApplicationMessage::Request { topic, correlation } => {
            ("p2p.req", Some(topic), Some(correlation))
        }
        ApplicationMessage::Response { correlation } => ("p2p.res", None, Some(correlation)),
    };
    let header_count = 2 + u32::from(topic.is_some()) + u32::from(correlation.is_some());
    let mut envelope = STREAM_HEADER.to_vec();
    let mut block = header_count.to_be_bytes().to_vec();
    for (name, value) in [
        ("q", Some(qualifier)),
        ("sender", Some(sender)),
        ("topic", topic),
        ("cid", correlation),
    ] {
        let Some(value) = value else { continue };
        block.extend_from_slice(&(name.len() as u16).to_be_bytes());
        block.extend_from_slice(name.as_bytes());
        envelope.extend_from_slice(&[BLOCK_DATA, block.len() as u8]);
        envelope.append(&mut block);
        envelope.push(STRING);
        write_modified_utf(&mut envelope, value)?;
    }

    let max_payload = (MAX_PAYLOAD_BYTES as usize)
        .saturating_sub(envelope.len() + BYTE_ARRAY.len() + size_of::<u32>());
    if payload.len() > max_payload {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "P2P envelope too large",
        ));
    }
    envelope.extend_from_slice(&BYTE_ARRAY);
    envelope.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    envelope.extend_from_slice(payload);
    Ok(envelope)
}

fn write_modified_utf(output: &mut Vec<u8>, value: &str) -> io::Result<()> {
    let offset = output.len();
    output.extend_from_slice(&[0, 0]);
    let start = output.len();
    for unit in value.encode_utf16() {
        match unit {
            1..=0x7f => output.push(unit as u8),
            0..=0x7ff => {
                output.extend_from_slice(&[0xc0 | (unit >> 6) as u8, 0x80 | (unit & 0x3f) as u8])
            }
            _ => output.extend_from_slice(&[
                0xe0 | (unit >> 12) as u8,
                0x80 | ((unit >> 6) & 0x3f) as u8,
                0x80 | (unit & 0x3f) as u8,
            ]),
        }
        if output.len() - start > usize::from(u16::MAX) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "P2P header too long",
            ));
        }
    }
    let length = (output.len() - start) as u16;
    output[offset..start].copy_from_slice(&length.to_be_bytes());
    Ok(())
}

/// A decoded inbound application message. Header order is not retained; each
/// variant carries exactly the fields its qualifier defines.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InboundApplication<'a> {
    Send {
        sender: String,
        topic: String,
        payload: &'a [u8],
    },
    Request {
        sender: String,
        topic: String,
        correlation: String,
        payload: &'a [u8],
    },
    Response {
        sender: String,
        correlation: String,
        payload: &'a [u8],
    },
}

/// Decode one inbound application envelope from an already length-framed
/// ScalaCube payload. Membership control messages and other Java objects are
/// rejected. The returned payload borrows the input; `TC_NULL` is normalized
/// to an empty slice.
pub(crate) fn decode(bytes: &[u8]) -> io::Result<InboundApplication<'_>> {
    if bytes.len() > MAX_PAYLOAD_BYTES as usize {
        return Err(invalid("P2P application envelope exceeds the frame limit"));
    }
    let mut reader = Reader::new(bytes);
    if reader.read_slice(STREAM_HEADER.len())? != &STREAM_HEADER[..] {
        return Err(invalid("missing Java object stream header"));
    }
    let header_count = reader.read_block_u32()?;
    if header_count > MAX_HEADERS {
        return Err(invalid("P2P envelope has too many headers"));
    }
    let mut headers = Headers::default();
    let mut strings = Vec::new();
    for _ in 0..header_count {
        let name = reader.read_block_utf()?;
        if reader.block_remaining != 0 {
            return Err(invalid("unexpected primitive data after a P2P header name"));
        }
        let value = read_header_value(&mut reader, &mut strings)?;
        headers.set(&name, value)?;
    }
    if reader.block_remaining != 0 {
        return Err(invalid("unexpected primitive data after P2P headers"));
    }
    let payload = read_payload(&mut reader)?;
    if !reader.is_empty() {
        return Err(invalid("trailing bytes after P2P application envelope"));
    }
    headers.classify(payload)
}

fn read_header_value(reader: &mut Reader<'_>, strings: &mut Vec<String>) -> io::Result<String> {
    match reader.read_u8()? {
        STRING => {
            let value = reader.read_raw_utf()?;
            strings.push(value.clone());
            Ok(value)
        }
        REFERENCE => {
            let handle = reader.read_u32()?;
            let index = handle
                .checked_sub(BASE_WIRE_HANDLE)
                .ok_or_else(|| invalid("invalid P2P string reference"))?;
            let index =
                usize::try_from(index).map_err(|_| invalid("invalid P2P string reference"))?;
            strings
                .get(index)
                .cloned()
                .ok_or_else(|| invalid("P2P string reference has no earlier value"))
        }
        _ => Err(invalid("unsupported P2P header value")),
    }
}

fn read_payload<'a>(reader: &mut Reader<'a>) -> io::Result<&'a [u8]> {
    match reader.read_u8()? {
        NULL => Ok(&[]),
        ARRAY => {
            if reader.read_u8()? != CLASS_DESCRIPTOR {
                return Err(invalid("P2P payload is not a byte array"));
            }
            if reader.read_raw_class_name()? != &b"[B"[..] {
                return Err(invalid("unsupported P2P payload class"));
            }
            if reader.read_slice(BYTE_ARRAY_UID.len())? != &BYTE_ARRAY_UID[..] {
                return Err(invalid("unexpected byte[] serialVersionUID"));
            }
            if reader.read_u8()? != BYTE_ARRAY_FLAGS {
                return Err(invalid("unexpected byte[] class flags"));
            }
            if reader.read_u16()? != 0 {
                return Err(invalid("unexpected byte[] fields"));
            }
            if reader.read_u8()? != END_BLOCK_DATA {
                return Err(invalid("unexpected byte[] class annotation"));
            }
            if reader.read_u8()? != NULL {
                return Err(invalid("unexpected byte[] superclass"));
            }
            let length = usize::try_from(reader.read_u32()?).map_err(|_| truncated())?;
            reader.read_slice(length)
        }
        _ => Err(invalid("unsupported P2P payload")),
    }
}

#[derive(Default)]
struct Headers {
    qualifier: Option<String>,
    sender: Option<String>,
    topic: Option<String>,
    correlation: Option<String>,
}

impl Headers {
    fn set(&mut self, name: &str, value: String) -> io::Result<()> {
        let slot = match name {
            "q" => &mut self.qualifier,
            "sender" => &mut self.sender,
            "topic" => &mut self.topic,
            "cid" => &mut self.correlation,
            _ => return Err(invalid("unsupported P2P header name")),
        };
        if slot.is_some() {
            return Err(invalid("duplicate P2P header"));
        }
        *slot = Some(value);
        Ok(())
    }

    fn classify<'a>(self, payload: &'a [u8]) -> io::Result<InboundApplication<'a>> {
        let qualifier = self
            .qualifier
            .ok_or_else(|| invalid("missing P2P qualifier"))?;
        let sender = self.sender.ok_or_else(|| invalid("missing P2P sender"))?;
        match qualifier.as_str() {
            "p2p.req" => {
                let topic = self.topic.ok_or_else(|| invalid("missing p2p.req topic"))?;
                let correlation = self
                    .correlation
                    .ok_or_else(|| invalid("missing p2p.req correlation"))?;
                Ok(InboundApplication::Request {
                    sender,
                    topic,
                    correlation,
                    payload,
                })
            }
            "p2p.res" => {
                if self.topic.is_some() {
                    return Err(invalid("p2p.res must not carry a topic"));
                }
                let correlation = self
                    .correlation
                    .ok_or_else(|| invalid("missing p2p.res correlation"))?;
                Ok(InboundApplication::Response {
                    sender,
                    correlation,
                    payload,
                })
            }
            "p2p.msg" => {
                if self.correlation.is_some() {
                    return Err(invalid("p2p.msg must not carry a correlation"));
                }
                let topic = self.topic.ok_or_else(|| invalid("missing p2p.msg topic"))?;
                Ok(InboundApplication::Send {
                    sender,
                    topic,
                    payload,
                })
            }
            _ => Err(invalid("unsupported P2P qualifier")),
        }
    }
}

struct Reader<'a> {
    input: &'a [u8],
    position: usize,
    block_remaining: usize,
}

impl<'a> Reader<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self {
            input,
            position: 0,
            block_remaining: 0,
        }
    }

    fn remaining(&self) -> usize {
        self.input.len() - self.position
    }

    fn is_empty(&self) -> bool {
        self.position == self.input.len()
    }

    fn read_u8(&mut self) -> io::Result<u8> {
        let byte = self
            .input
            .get(self.position)
            .copied()
            .ok_or_else(truncated)?;
        self.position += 1;
        Ok(byte)
    }

    fn read_u16(&mut self) -> io::Result<u16> {
        let mut bytes = [0; 2];
        bytes.copy_from_slice(self.read_slice(2)?);
        Ok(u16::from_be_bytes(bytes))
    }

    fn read_u32(&mut self) -> io::Result<u32> {
        let mut bytes = [0; 4];
        bytes.copy_from_slice(self.read_slice(4)?);
        Ok(u32::from_be_bytes(bytes))
    }

    fn read_slice(&mut self, length: usize) -> io::Result<&'a [u8]> {
        let end = self.position.checked_add(length).ok_or_else(truncated)?;
        let bytes = self.input.get(self.position..end).ok_or_else(truncated)?;
        self.position = end;
        Ok(bytes)
    }

    fn read_block_u32(&mut self) -> io::Result<u32> {
        let mut bytes = [0; 4];
        self.read_block_exact(&mut bytes)?;
        Ok(u32::from_be_bytes(bytes))
    }

    fn read_block_utf(&mut self) -> io::Result<String> {
        let mut length = [0; 2];
        self.read_block_exact(&mut length)?;
        let length = usize::from(u16::from_be_bytes(length));
        let mut bytes = vec![0; length];
        self.read_block_exact(&mut bytes)?;
        decode_modified_utf(&bytes)
    }

    fn read_raw_utf(&mut self) -> io::Result<String> {
        let length = usize::from(self.read_u16()?);
        decode_modified_utf(self.read_slice(length)?)
    }

    fn read_raw_class_name(&mut self) -> io::Result<&'a [u8]> {
        let length = usize::from(self.read_u16()?);
        self.read_slice(length)
    }

    /// Read primitive bytes from Java block-data tokens. A primitive may span
    /// consecutive blocks; an object token is only valid once a primitive has
    /// been fully consumed.
    fn read_block_exact(&mut self, output: &mut [u8]) -> io::Result<()> {
        let mut filled = 0;
        while filled < output.len() {
            if self.block_remaining == 0 {
                let length = match self.read_u8()? {
                    BLOCK_DATA => usize::from(self.read_u8()?),
                    BLOCK_DATA_LONG => {
                        usize::try_from(self.read_u32()?).map_err(|_| truncated())?
                    }
                    _ => return Err(invalid("expected Java block data")),
                };
                if length > self.remaining() {
                    return Err(truncated());
                }
                self.block_remaining = length;
            }
            let take = (output.len() - filled).min(self.block_remaining);
            output[filled..filled + take].copy_from_slice(self.read_slice(take)?);
            filled += take;
            self.block_remaining -= take;
        }
        Ok(())
    }
}

fn decode_modified_utf(bytes: &[u8]) -> io::Result<String> {
    let mut units = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let first = bytes[index];
        index += 1;
        match first {
            0x01..=0x7f => units.push(u16::from(first)),
            0xc0..=0xdf => {
                let second = *bytes
                    .get(index)
                    .ok_or_else(|| invalid("malformed modified UTF-8"))?;
                if second & 0xc0 != 0x80 {
                    return Err(invalid("malformed modified UTF-8"));
                }
                index += 1;
                let unit = (u16::from(first & 0x1f) << 6) | u16::from(second & 0x3f);
                if unit < 0x80 && unit != 0 {
                    return Err(invalid("overlong modified UTF-8"));
                }
                units.push(unit);
            }
            0xe0..=0xef => {
                let second = *bytes
                    .get(index)
                    .ok_or_else(|| invalid("malformed modified UTF-8"))?;
                let third = *bytes
                    .get(index + 1)
                    .ok_or_else(|| invalid("malformed modified UTF-8"))?;
                if second & 0xc0 != 0x80 || third & 0xc0 != 0x80 {
                    return Err(invalid("malformed modified UTF-8"));
                }
                index += 2;
                let unit = (u16::from(first & 0x0f) << 12)
                    | (u16::from(second & 0x3f) << 6)
                    | u16::from(third & 0x3f);
                if unit < 0x800 {
                    return Err(invalid("overlong modified UTF-8"));
                }
                units.push(unit);
            }
            _ => return Err(invalid("malformed modified UTF-8")),
        }
    }
    String::from_utf16(&units).map_err(|_| invalid("unpaired surrogate in modified UTF-8"))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn truncated() -> io::Error {
    io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "truncated P2P application envelope",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modified_utf_uses_java_code_units() {
        let mut bytes = Vec::new();
        write_modified_utf(&mut bytes, "a\0😀").unwrap();
        assert_eq!(
            bytes,
            [0, 9, b'a', 0xc0, 0x80, 0xed, 0xa0, 0xbd, 0xed, 0xb8, 0x80]
        );
    }

    #[test]
    fn outbound_envelope_bounds_text_and_bytes() {
        let long_topic = "x".repeat(usize::from(u16::MAX) + 1);
        let oversized = vec![0; MAX_PAYLOAD_BYTES as usize];
        for (topic, body) in [(&long_topic[..], &[][..]), ("topic", oversized.as_slice())] {
            let error =
                encode("127.0.0.1:4801", ApplicationMessage::Send { topic }, body).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
    }

    fn java_frames() -> std::collections::BTreeMap<&'static str, Vec<u8>> {
        include_str!("../../../tools/java-oracles/p2p-cluster-envelope/wire.tsv")
            .lines()
            .map(|line| {
                let mut fields = line.split('\t');
                let name = fields.next().unwrap();
                let hex = fields.nth(2).unwrap();
                let payload = (0..hex.len())
                    .step_by(2)
                    .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).unwrap())
                    .collect();
                (name, payload)
            })
            .collect()
    }

    enum TestValue<'a> {
        String(&'a str),
        Reference(u32),
        Raw(&'a [u8]),
        Null,
    }

    enum TestPayload<'a> {
        Bytes(&'a [u8]),
        Null,
    }

    fn envelope(headers: &[(&str, TestValue<'_>)], payload: TestPayload<'_>) -> Vec<u8> {
        let mut output = STREAM_HEADER.to_vec();
        let mut block = (headers.len() as u32).to_be_bytes().to_vec();
        for (name, value) in headers {
            let mut encoded_name = Vec::new();
            write_modified_utf(&mut encoded_name, name).unwrap();
            block.extend_from_slice(&encoded_name);
            flush_block(&mut output, &mut block);
            match value {
                TestValue::String(value) => {
                    output.push(STRING);
                    write_modified_utf(&mut output, value).unwrap();
                }
                TestValue::Reference(handle) => {
                    output.push(REFERENCE);
                    output.extend_from_slice(&handle.to_be_bytes());
                }
                TestValue::Raw(bytes) => {
                    output.push(STRING);
                    output.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
                    output.extend_from_slice(bytes);
                }
                TestValue::Null => output.push(NULL),
            }
        }
        match payload {
            TestPayload::Bytes(bytes) => {
                output.extend_from_slice(&BYTE_ARRAY);
                output.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                output.extend_from_slice(bytes);
            }
            TestPayload::Null => output.push(NULL),
        }
        output
    }

    fn flush_block(output: &mut Vec<u8>, block: &mut Vec<u8>) {
        if block.is_empty() {
            return;
        }
        if block.len() <= usize::from(u8::MAX) {
            output.push(BLOCK_DATA);
            output.push(block.len() as u8);
        } else {
            output.push(BLOCK_DATA_LONG);
            output.extend_from_slice(&(block.len() as u32).to_be_bytes());
        }
        output.append(block);
    }

    fn assert_invalid(bytes: &[u8]) {
        assert_eq!(
            decode(bytes).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn decodes_java_request_reply_and_send_fixtures() {
        let frames = java_frames();
        assert_eq!(
            decode(&frames["application"]).unwrap(),
            InboundApplication::Request {
                sender: "127.0.0.1:4801".to_owned(),
                topic: "test-topic".to_owned(),
                correlation: "request-1".to_owned(),
                payload: &[1, 2, 3],
            }
        );
        assert_eq!(
            decode(&frames["application-response"]).unwrap(),
            InboundApplication::Response {
                sender: "127.0.0.1:4802".to_owned(),
                correlation: "request-1".to_owned(),
                payload: &[4, 5, 6],
            }
        );
        assert_eq!(
            decode(&frames["application-send"]).unwrap(),
            InboundApplication::Send {
                sender: "127.0.0.1:4801".to_owned(),
                topic: "caffè-😀".to_owned(),
                payload: &[],
            }
        );
    }

    #[test]
    fn header_order_does_not_change_the_typed_result() {
        let bytes = envelope(
            &[
                ("cid", TestValue::String("request-1")),
                ("topic", TestValue::String("test-topic")),
                ("sender", TestValue::String("127.0.0.1:4801")),
                ("q", TestValue::String("p2p.req")),
            ],
            TestPayload::Bytes(&[1, 2, 3]),
        );
        assert_eq!(
            decode(&bytes).unwrap(),
            InboundApplication::Request {
                sender: "127.0.0.1:4801".to_owned(),
                topic: "test-topic".to_owned(),
                correlation: "request-1".to_owned(),
                payload: &[1, 2, 3],
            }
        );
    }

    #[test]
    fn resolves_string_references_and_normalizes_null_payload() {
        let referenced = envelope(
            &[
                ("q", TestValue::String("p2p.msg")),
                ("sender", TestValue::String("127.0.0.1:4801")),
                ("topic", TestValue::Reference(BASE_WIRE_HANDLE + 1)),
            ],
            TestPayload::Bytes(&[]),
        );
        assert_eq!(
            decode(&referenced).unwrap(),
            InboundApplication::Send {
                sender: "127.0.0.1:4801".to_owned(),
                topic: "127.0.0.1:4801".to_owned(),
                payload: &[],
            }
        );

        let null = envelope(
            &[
                ("q", TestValue::String("p2p.res")),
                ("sender", TestValue::String("127.0.0.1:4802")),
                ("cid", TestValue::String("request-1")),
            ],
            TestPayload::Null,
        );
        assert_eq!(
            decode(&null).unwrap(),
            InboundApplication::Response {
                sender: "127.0.0.1:4802".to_owned(),
                correlation: "request-1".to_owned(),
                payload: &[],
            }
        );
    }

    #[test]
    fn rejects_membership_unknown_and_role_mismatched_shapes() {
        assert_invalid(&envelope(
            &[
                ("q", TestValue::String("sc/membership/sync")),
                ("sender", TestValue::String("peer")),
                ("topic", TestValue::String("t")),
                ("cid", TestValue::String("c")),
            ],
            TestPayload::Null,
        ));
        assert_invalid(&envelope(
            &[
                ("q", TestValue::String("p2p.res")),
                ("sender", TestValue::String("peer")),
                ("topic", TestValue::String("t")),
                ("cid", TestValue::String("c")),
            ],
            TestPayload::Null,
        ));
        assert_invalid(&envelope(
            &[
                ("q", TestValue::String("p2p.msg")),
                ("sender", TestValue::String("peer")),
                ("topic", TestValue::String("t")),
                ("cid", TestValue::String("c")),
            ],
            TestPayload::Null,
        ));
        assert_invalid(&envelope(
            &[
                ("q", TestValue::String("p2p.req")),
                ("sender", TestValue::String("peer")),
                ("topic", TestValue::String("t")),
            ],
            TestPayload::Null,
        ));
        assert_invalid(&envelope(
            &[
                ("q", TestValue::String("p2p.req")),
                ("sender", TestValue::String("peer")),
                ("topic", TestValue::String("t")),
                ("cid", TestValue::String("c")),
                ("extra", TestValue::String("x")),
            ],
            TestPayload::Null,
        ));
        assert_invalid(&envelope(
            &[
                ("q", TestValue::String("p2p.req")),
                ("q", TestValue::String("p2p.req")),
                ("sender", TestValue::String("peer")),
                ("topic", TestValue::String("t")),
                ("cid", TestValue::String("c")),
            ],
            TestPayload::Null,
        ));
        assert_invalid(&envelope(
            &[
                ("q", TestValue::String("p2p.msg")),
                ("sender", TestValue::String("peer")),
                ("topic", TestValue::Null),
            ],
            TestPayload::Null,
        ));
    }

    #[test]
    fn bounds_the_header_count_before_reading_names() {
        let headers: Vec<(&str, TestValue<'_>)> = (0..17)
            .map(|_| ("q", TestValue::String("p2p.req")))
            .collect();
        assert_invalid(&envelope(&headers, TestPayload::Null));
    }

    #[test]
    fn rejects_malformed_modified_utf() {
        let raw_values: [&[u8]; 7] = [
            &[0x00],
            &[0x80],
            &[0xf0, 0x9f, 0x98, 0x80],
            &[0xc1, 0x81],
            &[0xe0, 0x80, 0x80],
            &[0xed, 0xa0, 0x80],
            &[0xc0],
        ];
        for raw in raw_values {
            let bytes = envelope(
                &[
                    ("q", TestValue::String("p2p.msg")),
                    ("sender", TestValue::String("peer")),
                    ("topic", TestValue::Raw(raw)),
                ],
                TestPayload::Bytes(&[]),
            );
            assert_invalid(&bytes);
        }
    }

    #[test]
    fn rejects_wrong_class_descriptors_trailing_bytes_and_truncation() {
        let frames = java_frames();
        let application = &frames["application"];

        let mut wrong_class = application.clone();
        let class_name = wrong_class
            .windows(2)
            .position(|window| window == &b"[B"[..])
            .unwrap();
        wrong_class[class_name + 1] = b'C';
        assert_invalid(&wrong_class);

        let mut wrong_uid = application.clone();
        let uid = wrong_uid
            .windows(BYTE_ARRAY_UID.len())
            .position(|window| window == &BYTE_ARRAY_UID[..])
            .unwrap();
        wrong_uid[uid] ^= 1;
        assert_invalid(&wrong_uid);

        let mut wrong_flags = application.clone();
        let descriptor = wrong_flags
            .windows(BYTE_ARRAY.len())
            .position(|window| window == &BYTE_ARRAY[..])
            .unwrap();
        wrong_flags[descriptor + 14] ^= 1;
        assert_invalid(&wrong_flags);

        let mut trailing = application.clone();
        trailing.push(0);
        assert_invalid(&trailing);

        for length in [1, 4, 8] {
            let truncated = &application[..application.len() - length];
            assert_eq!(
                decode(truncated).unwrap_err().kind(),
                std::io::ErrorKind::UnexpectedEof
            );
        }
        assert_eq!(
            decode(&[]).unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            decode(&application[..3]).unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );

        let oversized = vec![0; MAX_PAYLOAD_BYTES as usize + 1];
        assert_invalid(&oversized);
    }

    #[test]
    fn rejects_payload_length_mismatch() {
        let frames = java_frames();
        let application = &frames["application"];
        let length_position = application.len() - 3 - 4;

        let mut too_long = application.clone();
        too_long[length_position..length_position + 4].copy_from_slice(&4_u32.to_be_bytes());
        assert_eq!(
            decode(&too_long).unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );

        let mut too_short = application.clone();
        too_short[length_position..length_position + 4].copy_from_slice(&2_u32.to_be_bytes());
        assert_invalid(&too_short);
    }

    #[test]
    fn rejects_unresolved_string_references() {
        for handle in [BASE_WIRE_HANDLE - 1, BASE_WIRE_HANDLE + 5] {
            let bytes = envelope(
                &[
                    ("q", TestValue::String("p2p.msg")),
                    ("sender", TestValue::String("peer")),
                    ("topic", TestValue::Reference(handle)),
                ],
                TestPayload::Bytes(&[]),
            );
            assert_invalid(&bytes);
        }
    }

    #[test]
    fn rejects_non_byte_array_payloads() {
        let mut bytes = envelope(
            &[
                ("q", TestValue::String("p2p.res")),
                ("sender", TestValue::String("peer")),
                ("cid", TestValue::String("c")),
            ],
            TestPayload::Bytes(&[]),
        );
        let array = bytes
            .windows(BYTE_ARRAY.len())
            .position(|window| window == &BYTE_ARRAY[..])
            .unwrap();
        bytes[array] = STRING;
        assert_invalid(&bytes);
    }
}
