//! Java `Character.isWhitespace` / `String.isBlank` text predicates.
//!
//! Hibernate Validator 9.1.6.Final `NotBlankValidator` delegates to
//! `String.isBlank`, which is defined in terms of `Character.isWhitespace`.
//! This module is private to the crate: it is not a public API.
//!
//! Java includes the C0 separators `U+001C..U+001F`, which Rust's Unicode
//! `is_whitespace` omits, and excludes the non-breaking spaces
//! `U+00A0`/`U+2007`/`U+202F` and `U+0085`, which Rust includes. Both cases are
//! corrected here. The predicate is shared by numeric header/startup binding,
//! HTTP validation, registration resolution, catalog validation and scheduler
//! identity checks so those paths cannot drift.

/// Java `Character.isWhitespace` for a single character.
pub(crate) fn java_is_whitespace(character: char) -> bool {
    matches!(
        character,
        '\t' | '\n' | '\u{000B}' | '\u{000C}' | '\r' | '\u{001C}'..='\u{001F}'
    ) || (character.is_whitespace()
        && !matches!(character, '\u{00A0}' | '\u{2007}' | '\u{202F}' | '\u{0085}'))
}

/// Java `String.isBlank`: true for an empty string and for strings containing
/// only `Character.isWhitespace` code points. A missing value is handled by the
/// caller as blank, matching Hibernate `@NotBlank`.
pub(crate) fn java_is_blank(value: &str) -> bool {
    value.chars().all(java_is_whitespace)
}
