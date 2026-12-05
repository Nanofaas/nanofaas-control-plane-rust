//! Outbound application messages carried by the ScalaCube compatibility path.
//! Only NanoFaaS headers and byte-array payloads use this writer.

use std::io;

use crate::p2p_frame::MAX_PAYLOAD_BYTES;

const STREAM_HEADER: [u8; 4] = [0xac, 0xed, 0, 5];
const BLOCK_DATA: u8 = 0x77;
const STRING: u8 = 0x74;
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
}
