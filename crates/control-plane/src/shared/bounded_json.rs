//! Serialize JSON into a buffer with a caller-provided byte limit.

use std::io::{self, Write};

pub(crate) enum JsonEncodeError {
    TooLarge { limit: usize },
    Serialize(serde_json::Error),
}

pub(crate) fn serialize_json_bounded(
    value: &impl serde::Serialize,
    limit: usize,
) -> Result<Vec<u8>, JsonEncodeError> {
    let mut output = BoundedJson {
        bytes: Vec::new(),
        limit,
        exceeded: false,
    };
    if let Err(error) = serde_json::to_writer(&mut output, value) {
        return Err(if output.exceeded {
            JsonEncodeError::TooLarge { limit }
        } else {
            JsonEncodeError::Serialize(error)
        });
    }
    Ok(output.bytes)
}

/// Stops the serializer when its next write would exceed the document budget.
/// Grow geometrically, capped at the limit, without reserving the whole limit
/// for a small document. This bounds the output buffer, not the caller's input.
struct BoundedJson {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            self.exceeded = true;
            return Err(io::Error::other("JSON byte limit exceeded"));
        }
        let needed = self.bytes.len() + bytes.len();
        if needed > self.bytes.capacity() {
            let capacity = needed
                .max(self.bytes.capacity().saturating_mul(2))
                .min(self.limit);
            self.bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .map_err(io::Error::other)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
