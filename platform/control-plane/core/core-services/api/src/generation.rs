//! Function identity shared across all execution profiles.

use crate::java_text::java_is_blank;

/// Internal function incarnation identity: the function name plus the
/// monotonic id minted by the shared allocator. It is never a public identifier
/// or metric label.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FunctionGeneration {
    pub function: String,
    pub id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationError {
    BlankFunction,
    NonPositiveId,
}

impl FunctionGeneration {
    pub fn new(function: impl Into<String>, id: u64) -> Result<Self, GenerationError> {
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
