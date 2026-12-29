//! ScalaCube envelopes containing text headers and a Java byte array.

use std::io;

use crate::frame::MAX_PAYLOAD_BYTES;
use crate::java_wire::{
    ARRAY, BASE_WIRE_HANDLE, CLASS_DESCRIPTOR, END_BLOCK_DATA, NULL, REFERENCE, Reader,
    STREAM_HEADER, STRING, invalid, truncated, write_block, write_modified_utf,
};

const MAX_HEADERS: u32 = 16;
const BYTE_ARRAY_UID: [u8; 8] = [0xac, 0xf3, 0x17, 0xf8, 0x06, 0x08, 0x54, 0xe0];
const BYTE_ARRAY_FLAGS: u8 = 0x02;
// TC_ARRAY followed by the Java byte[] class descriptor with serialVersionUID
// acf317f8060854e0, SC_SERIALIZABLE, no fields and no superclass descriptor.
const BYTE_ARRAY: [u8; 19] = [
    0x75, 0x72, 0, 2, b'[', b'B', 0xac, 0xf3, 0x17, 0xf8, 0x06, 0x08, 0x54, 0xe0, 2, 0, 0, 0x78,
    0x70,
];

pub fn encode(headers: &[(&str, Option<&str>)], payload: &[u8]) -> io::Result<Vec<u8>> {
    let header_count = headers.iter().filter(|(_, value)| value.is_some()).count();
    if header_count > MAX_HEADERS as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "P2P envelope has too many headers",
        ));
    }
    let header_count = header_count as u32;
    let mut envelope = STREAM_HEADER.to_vec();
    let mut block = header_count.to_be_bytes().to_vec();
    if header_count == 0 {
        write_block(&mut envelope, &block)?;
    }
    for &(name, value) in headers {
        let Some(value) = value else { continue };
        write_modified_utf(&mut block, name)?;
        write_block(&mut envelope, &block)?;
        block.clear();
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

pub fn decode(
    bytes: &[u8],
    mut accept_header: impl FnMut(&str, String) -> io::Result<()>,
) -> io::Result<&[u8]> {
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
    let mut strings = Vec::new();
    for _ in 0..header_count {
        let name = reader.read_block_utf()?;
        reader.expect_block_consumed()?;
        let value = read_header_value(&mut reader, &mut strings)?;
        accept_header(&name, value)?;
    }
    reader.expect_block_consumed()?;
    let payload = read_payload(&mut reader)?;
    if !reader.is_empty() {
        return Err(invalid("trailing bytes after P2P application envelope"));
    }
    Ok(payload)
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
}
