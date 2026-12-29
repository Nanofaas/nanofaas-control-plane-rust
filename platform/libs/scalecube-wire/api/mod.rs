//! Transport framing and application envelopes.
pub use crate::byte_envelope::{decode, encode};
pub use crate::frame::{MAX_PAYLOAD_BYTES, read_frame, write_frame};
