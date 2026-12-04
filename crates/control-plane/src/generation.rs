//! Private process-wide generation identity allocation.
//!
//! One checked `AtomicU64`, initially 1, is shared by the production registry
//! and the private capacity foundation. An allocation returns the current value
//! and advances with `checked_add`; at `u64::MAX` it returns `None` without
//! wrapping or reusing an identity. A discarded catalog candidate may consume
//! an unused identity; it never changes live capacity, registry contents or
//! transport ownership.
//!
//! This module is private to the crate and is not a public API. The
//! `FunctionGeneration` value type remains in the test-only scheduler until the
//! production capacity increment needs it.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::java_text::java_is_blank;

/// Internal function incarnation identity: the function name plus the
/// monotonic id minted by the shared allocator. It is never a public identifier
/// or metric label.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FunctionGeneration {
    pub(crate) function: String,
    pub(crate) id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GenerationError {
    BlankFunction,
    NonPositiveId,
}

impl FunctionGeneration {
    pub(crate) fn new(function: impl Into<String>, id: u64) -> Result<Self, GenerationError> {
        let function = function.into();
        if java_is_blank(&function) {
            return Err(GenerationError::BlankFunction);
        }
        if id == 0 {
            return Err(GenerationError::NonPositiveId);
        }
        Ok(Self { function, id })
    }
}

static NEXT_GENERATION_ID: AtomicU64 = AtomicU64::new(1);

/// Allocates the next process-wide identity, or `None` at `u64::MAX`.
pub(crate) fn allocate() -> Option<u64> {
    allocate_from(&NEXT_GENERATION_ID)
}

/// Checked allocation from a caller-supplied counter. Tests use an isolated
/// local counter for exhaustion; production calls always use the static above.
pub(crate) fn allocate_from(counter: &AtomicU64) -> Option<u64> {
    counter
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
            current.checked_add(1)
        })
        .ok()
}

/// Sets the UUID version and variant bits and formats the caller-supplied bytes.
pub(crate) fn format_uuid_v4(mut bytes: [u8; 16]) -> String {
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}
