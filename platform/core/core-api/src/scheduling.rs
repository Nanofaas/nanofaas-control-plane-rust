//! Scheduling contracts shared by both queue strategies and external consumers.

mod tickets;

// Older strategies import the generation identity from this module.
pub use crate::generation::{FunctionGeneration, GenerationError};
pub use tickets::*;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn blank_ids_match_java_not_unicode_trim() {
        assert_eq!(
            TicketId::new("\u{001f}", 1),
            Err(TicketIdError::BlankExecutionId)
        );
        assert!(TicketId::new("\u{a0}", 1).is_ok());
        assert_eq!(
            FunctionGeneration::new("x", 0),
            Err(GenerationError::NonPositiveId)
        );
    }
    #[test]
    fn java_utf16_order_precedes_attempt_number() {
        let first = TicketId::new("\u{10000}", 2).unwrap();
        let second = TicketId::new("\u{e000}", 1).unwrap();
        assert!(first.compare_for_scheduling(&second).is_lt());
    }
}
