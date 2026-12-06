//! Primitive tokens of the Java `ObjectOutputStream` wire format shared by the
//! private P2P payload codecs.
//!
//! This module owns only the stream header, block-data framing, modified UTF
//! and the byte-level reader. Each codec keeps its own typed envelope and
//! fail-closed class rules; nothing here resolves arbitrary Java objects.

use std::io;

pub(crate) const STREAM_HEADER: [u8; 4] = [0xac, 0xed, 0, 5];
pub(crate) const BASE_WIRE_HANDLE: u32 = 0x7e0000;

pub(crate) const BLOCK_DATA: u8 = 0x77;
pub(crate) const BLOCK_DATA_LONG: u8 = 0x7a;
pub(crate) const NULL: u8 = 0x70;
pub(crate) const REFERENCE: u8 = 0x71;
pub(crate) const CLASS_DESCRIPTOR: u8 = 0x72;
pub(crate) const OBJECT: u8 = 0x73;
pub(crate) const STRING: u8 = 0x74;
#[cfg(test)]
pub(crate) const ARRAY: u8 = 0x75;
pub(crate) const ENUM: u8 = 0x7e;
pub(crate) const END_BLOCK_DATA: u8 = 0x78;

pub(crate) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub(crate) fn truncated() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "truncated P2P Java payload")
}

pub(crate) fn write_block(output: &mut Vec<u8>, data: &[u8]) -> io::Result<()> {
    if data.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "P2P block data too long",
        ));
    }
    if data.len() <= usize::from(u8::MAX) {
        output.push(BLOCK_DATA);
        output.push(data.len() as u8);
    } else {
        output.push(BLOCK_DATA_LONG);
        output.extend_from_slice(&(data.len() as u32).to_be_bytes());
    }
    output.extend_from_slice(data);
    Ok(())
}

pub(crate) fn write_modified_utf(output: &mut Vec<u8>, value: &str) -> io::Result<()> {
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
                "P2P modified UTF value too long",
            ));
        }
    }
    let length = (output.len() - start) as u16;
    output[offset..start].copy_from_slice(&length.to_be_bytes());
    Ok(())
}

pub(crate) fn decode_modified_utf(bytes: &[u8]) -> io::Result<String> {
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

pub(crate) struct Reader<'a> {
    input: &'a [u8],
    position: usize,
    block_remaining: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(input: &'a [u8]) -> Self {
        Self {
            input,
            position: 0,
            block_remaining: 0,
        }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.input.len() - self.position
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.position == self.input.len()
    }

    pub(crate) fn read_u8(&mut self) -> io::Result<u8> {
        let byte = self
            .input
            .get(self.position)
            .copied()
            .ok_or_else(truncated)?;
        self.position += 1;
        Ok(byte)
    }

    pub(crate) fn read_u16(&mut self) -> io::Result<u16> {
        let mut bytes = [0; 2];
        bytes.copy_from_slice(self.read_slice(2)?);
        Ok(u16::from_be_bytes(bytes))
    }

    pub(crate) fn read_u32(&mut self) -> io::Result<u32> {
        let mut bytes = [0; 4];
        bytes.copy_from_slice(self.read_slice(4)?);
        Ok(u32::from_be_bytes(bytes))
    }

    pub(crate) fn read_u64(&mut self) -> io::Result<u64> {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(self.read_slice(8)?);
        Ok(u64::from_be_bytes(bytes))
    }

    pub(crate) fn read_slice(&mut self, length: usize) -> io::Result<&'a [u8]> {
        let end = self.position.checked_add(length).ok_or_else(truncated)?;
        let bytes = self.input.get(self.position..end).ok_or_else(truncated)?;
        self.position = end;
        Ok(bytes)
    }

    pub(crate) fn read_block_u32(&mut self) -> io::Result<u32> {
        let mut bytes = [0; 4];
        self.read_block_exact(&mut bytes)?;
        Ok(u32::from_be_bytes(bytes))
    }

    pub(crate) fn read_block_i32(&mut self) -> io::Result<i32> {
        Ok(self.read_block_u32()? as i32)
    }

    pub(crate) fn read_block_i64(&mut self) -> io::Result<i64> {
        let mut bytes = [0; 8];
        self.read_block_exact(&mut bytes)?;
        Ok(i64::from_be_bytes(bytes))
    }

    pub(crate) fn read_block_bytes(&mut self, length: usize) -> io::Result<Vec<u8>> {
        if length > self.remaining() {
            return Err(invalid("Java block data length exceeds remaining input"));
        }
        let mut bytes = vec![0; length];
        self.read_block_exact(&mut bytes)?;
        Ok(bytes)
    }

    pub(crate) fn read_block_bool(&mut self) -> io::Result<bool> {
        match self.read_block_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid("unexpected Java boolean value")),
        }
    }

    fn read_block_u8(&mut self) -> io::Result<u8> {
        let mut byte = [0; 1];
        self.read_block_exact(&mut byte)?;
        Ok(byte[0])
    }

    pub(crate) fn read_block_utf(&mut self) -> io::Result<String> {
        self.read_bounded_block_utf(usize::from(u16::MAX))
    }

    pub(crate) fn read_bounded_block_utf(&mut self, max_bytes: usize) -> io::Result<String> {
        let mut length = [0; 2];
        self.read_block_exact(&mut length)?;
        let length = usize::from(u16::from_be_bytes(length));
        if length > max_bytes {
            return Err(invalid("P2P modified UTF value exceeds its limit"));
        }
        let mut bytes = vec![0; length];
        self.read_block_exact(&mut bytes)?;
        decode_modified_utf(&bytes)
    }

    pub(crate) fn read_raw_utf(&mut self) -> io::Result<String> {
        let length = usize::from(self.read_u16()?);
        decode_modified_utf(self.read_slice(length)?)
    }

    pub(crate) fn read_raw_class_name(&mut self) -> io::Result<&'a [u8]> {
        let length = usize::from(self.read_u16()?);
        self.read_slice(length)
    }

    pub(crate) fn expect_block_consumed(&self) -> io::Result<()> {
        if self.block_remaining != 0 {
            return Err(invalid("unexpected primitive data after a P2P object"));
        }
        Ok(())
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
