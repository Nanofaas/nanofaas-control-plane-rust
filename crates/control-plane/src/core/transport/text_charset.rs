//! Approved D12 `text/plain` charset decoding.
//!
//! Only seven charsets are supported: UTF-8 (also the default when no charset
//! parameter is declared), US-ASCII, ISO-8859-1, UTF-16/LE/BE and windows-1252,
//! including the JDK aliases recorded by the executed Netty oracle in
//! `tests/contracts/text-charsets.json`. Any other declared charset is rejected
//! explicitly; there is no silent UTF-8 fallback.
//!
//! The decoders reproduce the executed Temurin 25 / Netty 4.2.20.Final
//! `ByteBuf.toString(Charset)` oracle. In particular Netty's US-ASCII fast path
//! maps each octet to a Latin-1 character rather than the JDK US-ASCII decoder,
//! and the JDK UTF-8/UTF-16 decoders replace malformed sequences exactly as the
//! corpus records (for example `EDA080` becomes one U+FFFD, not Rust's lossy
//! three replacements).

use std::borrow::Cow;

const REPLACEMENT: char = '\u{fffd}';

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TextCharset {
    Utf8,
    UsAscii,
    Iso88591,
    Utf16,
    Utf16Le,
    Utf16Be,
    Windows1252,
}

/// The canonical names and the aliases `Charset.aliases()` reported for the
/// seven approved charsets. Matching is ASCII case-insensitive, as
/// `Charset.forName` is.
const UTF8_NAMES: &[&str] = &["UTF-8", "UTF8", "unicode-1-1-utf-8"];
const US_ASCII_NAMES: &[&str] = &[
    "US-ASCII",
    "646",
    "ANSI_X3.4-1968",
    "ANSI_X3.4-1986",
    "ASCII",
    "IBM367",
    "ISO646-US",
    "ISO_646.irv:1991",
    "ascii7",
    "cp367",
    "csASCII",
    "iso-ir-6",
    "iso_646.irv:1983",
    "us",
];
const ISO_8859_1_NAMES: &[&str] = &[
    "ISO-8859-1",
    "819",
    "8859_1",
    "IBM-819",
    "IBM819",
    "ISO8859-1",
    "ISO8859_1",
    "ISO_8859-1",
    "ISO_8859-1:1987",
    "ISO_8859_1",
    "cp819",
    "csISOLatin1",
    "iso-ir-100",
    "l1",
    "latin1",
];
const UTF16_NAMES: &[&str] = &["UTF-16", "UTF_16", "UnicodeBig", "unicode", "utf16"];
const UTF16_LE_NAMES: &[&str] = &[
    "UTF-16LE",
    "UTF_16LE",
    "UnicodeLittleUnmarked",
    "X-UTF-16LE",
];
const UTF16_BE_NAMES: &[&str] = &[
    "UTF-16BE",
    "ISO-10646-UCS-2",
    "UTF_16BE",
    "UnicodeBigUnmarked",
    "X-UTF-16BE",
];
const WINDOWS_1252_NAMES: &[&str] = &["windows-1252", "cp1252", "cp5348", "ibm-1252", "ibm1252"];

impl TextCharset {
    /// Resolve a declared charset label against the seven approved sets.
    /// Returns `None` for any label outside them, including labels the JDK
    /// knows but D12 does not support.
    pub(crate) fn from_label(label: &str) -> Option<Self> {
        if name_in(UTF8_NAMES, label) {
            Some(Self::Utf8)
        } else if name_in(US_ASCII_NAMES, label) {
            Some(Self::UsAscii)
        } else if name_in(ISO_8859_1_NAMES, label) {
            Some(Self::Iso88591)
        } else if name_in(UTF16_NAMES, label) {
            Some(Self::Utf16)
        } else if name_in(UTF16_LE_NAMES, label) {
            Some(Self::Utf16Le)
        } else if name_in(UTF16_BE_NAMES, label) {
            Some(Self::Utf16Be)
        } else if name_in(WINDOWS_1252_NAMES, label) {
            Some(Self::Windows1252)
        } else {
            None
        }
    }

    pub(crate) fn decode(self, bytes: &[u8]) -> String {
        match self {
            Self::Utf8 => decode_utf8(bytes),
            // Netty's US-ASCII fast path and the JDK ISO-8859-1 decoder both map
            // each octet to the code point of the same value.
            Self::UsAscii | Self::Iso88591 => decode_latin1(bytes),
            Self::Utf16 => decode_utf16(bytes, Utf16Order::None),
            Self::Utf16Le => decode_utf16(bytes, Utf16Order::Little),
            Self::Utf16Be => decode_utf16(bytes, Utf16Order::Big),
            Self::Windows1252 => decode_windows1252(bytes),
        }
    }
}

fn name_in(names: &[&str], label: &str) -> bool {
    names.iter().any(|name| name.eq_ignore_ascii_case(label))
}

fn decode_latin1(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len());
    for &byte in bytes {
        output.push(byte as char);
    }
    output
}

/// windows-1252 maps `0x00..=0x7F` and `0xA0..=0xFF` to the same code point;
/// the five undefined octets in `0x80..=0x9F` become U+FFFD.
const WINDOWS_1252_HIGH: [char; 32] = [
    '\u{20ac}', '\u{fffd}', '\u{201a}', '\u{0192}', '\u{201e}', '\u{2026}', '\u{2020}', '\u{2021}',
    '\u{02c6}', '\u{2030}', '\u{0160}', '\u{2039}', '\u{0152}', '\u{fffd}', '\u{017d}', '\u{fffd}',
    '\u{fffd}', '\u{2018}', '\u{2019}', '\u{201c}', '\u{201d}', '\u{2022}', '\u{2013}', '\u{2014}',
    '\u{02dc}', '\u{2122}', '\u{0161}', '\u{203a}', '\u{0153}', '\u{fffd}', '\u{017e}', '\u{0178}',
];

fn decode_windows1252(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len());
    for &byte in bytes {
        if (0x80..=0x9f).contains(&byte) {
            output.push(WINDOWS_1252_HIGH[(byte - 0x80) as usize]);
        } else {
            output.push(byte as char);
        }
    }
    output
}

/// Decode UTF-8 with the JDK `UTF_8.Decoder` replacement rules. Valid input
/// uses the native validator and a single copy; only malformed input needs the
/// replacement loop. JDK treats an `ED A0..BF` surrogate prefix as a malformed
/// sequence of two bytes (three when the next byte continues it), while
/// `std::str::from_utf8` reports only the first byte, so that one case is
/// adapted explicitly. A truncated sequence consumes the remaining bytes.
fn decode_utf8(bytes: &[u8]) -> String {
    if let Ok(text) = std::str::from_utf8(bytes) {
        return text.to_owned();
    }
    let mut output = String::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match std::str::from_utf8(&bytes[index..]) {
            Ok(valid) => {
                output.push_str(valid);
                break;
            }
            Err(error) => {
                let valid_up_to = error.valid_up_to();
                let valid = std::str::from_utf8(&bytes[index..index + valid_up_to])
                    .expect("valid_up_to is a UTF-8 boundary");
                output.push_str(valid);
                index += valid_up_to;
                if bytes[index] == 0xed
                    && index + 1 < bytes.len()
                    && (0xa0..=0xbf).contains(&bytes[index + 1])
                {
                    let length = if index + 2 < bytes.len() && (bytes[index + 2] & 0xc0) == 0x80 {
                        3
                    } else {
                        2
                    };
                    output.push(REPLACEMENT);
                    index += length;
                } else {
                    let length = error.error_len().unwrap_or(bytes.len() - index);
                    output.push(REPLACEMENT);
                    index += length;
                }
            }
        }
    }
    output
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Utf16Order {
    /// `UTF-16`: the first code unit may select the byte order and is consumed
    /// when it is a BOM; otherwise the default is big-endian.
    None,
    Big,
    Little,
}

/// JDK `UnicodeDecoder` with `CodingErrorAction.REPLACE`. Explicit UTF-16LE/BE
/// keep a leading BOM in the output; UTF-16 consumes only a leading BOM.
fn decode_utf16(bytes: &[u8], mode: Utf16Order) -> String {
    let mut output = String::with_capacity(bytes.len() / 2);
    let mut order = mode;
    let mut index = 0;
    while index + 1 < bytes.len() {
        let b1 = bytes[index];
        let b2 = bytes[index + 1];
        if order == Utf16Order::None {
            let unit = u16::from_be_bytes([b1, b2]);
            if unit == 0xfeff {
                order = Utf16Order::Big;
                index += 2;
                continue;
            }
            if unit == 0xfffe {
                order = Utf16Order::Little;
                index += 2;
                continue;
            }
            order = Utf16Order::Big;
        }
        let unit = match order {
            Utf16Order::Big => u16::from_be_bytes([b1, b2]),
            Utf16Order::Little => u16::from_le_bytes([b1, b2]),
            Utf16Order::None => unreachable!("byte order resolved before decoding"),
        };
        if (0xd800..=0xdbff).contains(&unit) {
            let next = index + 2;
            if bytes.len() - next < 2 {
                // JDK rewinds to the start of the high surrogate and lets the
                // end-of-input path replace every remaining byte as one unit.
                output.push(REPLACEMENT);
                index = bytes.len();
                break;
            }
            let low = match order {
                Utf16Order::Big => u16::from_be_bytes([bytes[next], bytes[next + 1]]),
                Utf16Order::Little => u16::from_le_bytes([bytes[next], bytes[next + 1]]),
                Utf16Order::None => unreachable!("byte order resolved before decoding"),
            };
            if !(0xdc00..=0xdfff).contains(&low) {
                // A high surrogate followed by a non-low code unit consumes both
                // units (four bytes) and produces one replacement, as JDK does.
                output.push(REPLACEMENT);
                index += 4;
                continue;
            }
            let code_point = 0x10000 + (((unit as u32) - 0xd800) << 10) + ((low as u32) - 0xdc00);
            output.push(char::from_u32(code_point).expect("valid UTF-16 surrogate pair"));
            index += 4;
            continue;
        }
        if (0xdc00..=0xdfff).contains(&unit) {
            output.push(REPLACEMENT);
            index += 2;
            continue;
        }
        output.push(char::from_u32(unit as u32).expect("valid BMP code unit"));
        index += 2;
    }
    if index < bytes.len() {
        // One trailing byte is a truncated code unit.
        output.push(REPLACEMENT);
    }
    output
}

/// A parsed `Content-Type` value following the pinned Spring probe cases.
/// The media type and parameter names borrow the header value; only a quoted
/// charset containing escapes needs an owned unquoted string.
pub(crate) struct ContentType<'a> {
    type_: &'a str,
    subtype: &'a str,
    charset: Option<Cow<'a, str>>,
}

impl ContentType<'_> {
    pub(crate) fn is_text_plain(&self) -> bool {
        self.type_.eq_ignore_ascii_case("text") && self.subtype.eq_ignore_ascii_case("plain")
    }

    pub(crate) fn is_json(&self) -> bool {
        (self.type_.eq_ignore_ascii_case("application")
            && self.subtype.eq_ignore_ascii_case("json"))
            || (self.subtype.len() >= 5
                && self.subtype[self.subtype.len() - 5..].eq_ignore_ascii_case("+json"))
    }

    pub(crate) fn charset(&self) -> Option<&str> {
        self.charset.as_deref()
    }
}

pub(crate) fn parse_content_type(input: &str) -> Result<ContentType<'_>, String> {
    let bytes = input.as_bytes();
    let index = skip_whitespace(bytes, 0);
    if index == bytes.len() {
        return Err("'mimeType' must not be empty".to_string());
    }
    let (type_, subtype, mut index) = parse_media_type(input, bytes, index)?;

    // Spring allows whitespace after the subtype only when a ';' follows; a
    // parameter without the separator is rejected.
    if index < bytes.len() {
        match bytes[index] {
            b';' => index += 1,
            b' ' | b'\t' => {
                index = skip_whitespace(bytes, index);
                if index < bytes.len() {
                    if bytes[index] != b';' {
                        return Err(format!(
                            "Unexpected character '{}', expected ';'",
                            first_char(&input[index..])
                        ));
                    }
                    index += 1;
                }
            }
            _ => {
                return Err(format!(
                    "Unexpected character '{}', expected ';'",
                    first_char(&input[index..])
                ));
            }
        }
    }

    let mut names: Vec<&str> = Vec::new();
    let mut charset: Option<Cow<'_, str>> = None;
    loop {
        // Spring's WHITESPACE state skips spaces, tabs and repeated ';'.
        while index < bytes.len() && matches!(bytes[index], b' ' | b'\t' | b';') {
            index += 1;
        }
        if index == bytes.len() {
            break;
        }

        let name_start = index;
        while index < bytes.len() && !matches!(bytes[index], b'=' | b';' | b' ' | b'\t') {
            index += 1;
        }
        if index == name_start {
            return Err("missing parameter name before '='".to_string());
        }
        let name = &input[name_start..index];
        if index == bytes.len() {
            return Err(format!("missing value for parameter '{name}'"));
        }
        match bytes[index] {
            b';' => return Err(format!("missing value for parameter '{name}'")),
            b' ' | b'\t' => {
                index = skip_whitespace(bytes, index);
                if index == bytes.len() {
                    return Err(format!("missing value for parameter '{name}'"));
                }
                if bytes[index] != b'=' {
                    return Err(format!(
                        "Unexpected character '{}' after parameter name",
                        first_char(&input[index..])
                    ));
                }
            }
            b'=' => {}
            _ => unreachable!("parameter name scan stops at a delimiter"),
        }
        index += 1;
        index = skip_whitespace(bytes, index);
        if index == bytes.len() || bytes[index] == b';' {
            return Err(format!("missing value for parameter '{name}'"));
        }

        let (raw_value, next) = parse_parameter_value(input, bytes, index)?;
        index = next;

        check_token(name)?;
        if names
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(name))
        {
            return Err(format!("duplicate parameter '{name}={raw_value}'"));
        }
        names.push(name);
        if !is_quoted_string(raw_value) {
            check_token(raw_value)?;
        }
        if name.eq_ignore_ascii_case("charset") {
            charset = Some(unquote(raw_value));
        }

        // Spring's PARAM_SEPARATOR: whitespace, then ';' or end.
        index = skip_whitespace(bytes, index);
        if index < bytes.len() {
            if bytes[index] != b';' {
                return Err(format!(
                    "Unexpected character '{}', expected ';'",
                    first_char(&input[index..])
                ));
            }
            index += 1;
        }
    }

    Ok(ContentType {
        type_,
        subtype,
        charset,
    })
}

fn parse_media_type<'a>(
    input: &'a str,
    bytes: &[u8],
    start: usize,
) -> Result<(&'a str, &'a str, usize), String> {
    let mut index = start;
    while index < bytes.len() && !matches!(bytes[index], b'/' | b';' | b' ' | b'\t') {
        index += 1;
    }
    if index < bytes.len() && bytes[index] == b'/' {
        let type_ = &input[start..index];
        if type_.is_empty() {
            return Err("'type' must not be empty".to_string());
        }
        let mut end = index + 1;
        while end < bytes.len() && !matches!(bytes[end], b';' | b' ' | b'\t') {
            end += 1;
        }
        let subtype = &input[index + 1..end];
        if subtype.is_empty() {
            return Err("'subtype' must not be empty".to_string());
        }
        check_token(type_)?;
        check_token(subtype)?;
        if type_ == "*" && subtype != "*" {
            return Err("wildcard type is legal only in '*/*' (all mime types)".to_string());
        }
        Ok((type_, subtype, end))
    } else {
        // Spring accepts the bare '*' shorthand for */*.
        let candidate = &input[start..index];
        if candidate != "*" {
            return Err("does not contain '/'".to_string());
        }
        Ok(("*", "*", index))
    }
}

fn parse_parameter_value<'a>(
    input: &'a str,
    bytes: &[u8],
    start: usize,
) -> Result<(&'a str, usize), String> {
    if bytes[start] == b'"' {
        let mut index = start + 1;
        let mut escaped = false;
        while index < bytes.len() {
            let byte = bytes[index];
            if escaped {
                escaped = false;
                index += 1;
                continue;
            }
            if byte == b'\\' {
                escaped = true;
                index += 1;
                continue;
            }
            if byte == b'"' {
                return Ok((&input[start..=index], index + 1));
            }
            index += 1;
        }
        return Err("unterminated quoted parameter value".to_string());
    }
    let mut index = start;
    while index < bytes.len() && !matches!(bytes[index], b';' | b' ' | b'\t') {
        index += 1;
    }
    if index == start {
        return Err("missing parameter value".to_string());
    }
    Ok((&input[start..index], index))
}

fn skip_whitespace(bytes: &[u8], mut index: usize) -> usize {
    while index < bytes.len() && matches!(bytes[index], b' ' | b'\t') {
        index += 1;
    }
    index
}

fn first_char(text: &str) -> char {
    text.chars().next().unwrap_or('\0')
}

/// Spring `MimeType.checkToken`: RFC 2616 token characters only.
fn check_token(token: &str) -> Result<(), String> {
    for &byte in token.as_bytes() {
        if !is_token_byte(byte) {
            return Err(format!("invalid token character in \"{token}\""));
        }
    }
    Ok(())
}

fn is_token_byte(byte: u8) -> bool {
    if byte > 0x7f || byte <= 0x1f || byte == 0x7f {
        return false;
    }
    !matches!(
        byte,
        b'(' | b')'
            | b'<'
            | b'>'
            | b'@'
            | b','
            | b';'
            | b':'
            | b'\\'
            | b'"'
            | b'/'
            | b'['
            | b']'
            | b'?'
            | b'='
            | b'{'
            | b'}'
            | b' '
            | b'\t'
    )
}

/// Spring `MimeType.isQuotedString`: both double and single quotes delimit a
/// quoted value, although only double quotes are special to the parser.
fn is_quoted_string(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() >= 2
        && ((bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"')
            || (bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\''))
}

/// Spring `MimeType.unquote`, including quoted-pair escapes. Borrows the inner
/// slice when there is nothing to unescape.
fn unquote(value: &str) -> Cow<'_, str> {
    if !is_quoted_string(value) {
        return Cow::Borrowed(value);
    }
    let inner = &value[1..value.len() - 1];
    if !inner.contains('\\') {
        return Cow::Borrowed(inner);
    }
    let mut unquoted = String::with_capacity(inner.len());
    let mut characters = inner.chars();
    while let Some(character) = characters.next() {
        if character == '\\' {
            match characters.next() {
                Some(escaped) => unquoted.push(escaped),
                None => unquoted.push('\\'),
            }
        } else {
            unquoted.push(character);
        }
    }
    Cow::Owned(unquoted)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn corpus() -> serde_json::Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/contracts/text-charsets.json");
        let contents = std::fs::read_to_string(path).expect("read executed charset corpus");
        serde_json::from_str(&contents).expect("parse executed charset corpus")
    }

    fn hex_decode(hex: &str) -> Vec<u8> {
        assert!(
            hex.len().is_multiple_of(2),
            "hex length must be even: {hex}"
        );
        hex.as_bytes()
            .chunks(2)
            .map(|pair| {
                let text = std::str::from_utf8(pair).expect("ascii hex pair");
                u8::from_str_radix(text, 16).expect("valid hex pair")
            })
            .collect()
    }

    fn codepoints(text: &str) -> Vec<u32> {
        text.chars().map(|character| character as u32).collect()
    }

    #[test]
    fn every_executed_netty_case_matches_the_rust_decoder() {
        let corpus = corpus();
        let cases = corpus["cases"].as_array().expect("cases array");
        assert_eq!(
            cases.len(),
            4503,
            "the corpus is the executed 4,503-case oracle"
        );
        let mut failures = Vec::new();
        for case in cases {
            let charset_name = case["charset"].as_str().expect("charset name");
            let hex = case["hex"].as_str().expect("hex bytes");
            let expected: Vec<u32> = case["codepoints"]
                .as_array()
                .expect("codepoints")
                .iter()
                .map(|value| value.as_u64().expect("u32 code point") as u32)
                .collect();
            let charset = TextCharset::from_label(charset_name)
                .unwrap_or_else(|| panic!("corpus charset {charset_name} is approved"));
            let actual = codepoints(&charset.decode(&hex_decode(hex)));
            if actual != expected {
                failures.push(format!(
                    "{charset_name}:{hex}: expected {expected:?}, got {actual:?}"
                ));
            }
        }
        assert!(
            failures.is_empty(),
            "{} corpus mismatches:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }

    #[test]
    fn every_jdk_alias_resolves_case_insensitively() {
        let corpus = corpus();
        let aliases = corpus["aliases"].as_object().expect("aliases object");
        let mut failures = Vec::new();
        for (canonical, values) in aliases {
            let expected = TextCharset::from_label(canonical)
                .unwrap_or_else(|| panic!("canonical charset {canonical} is approved"));
            assert_eq!(
                TextCharset::from_label(canonical),
                Some(expected),
                "canonical name {canonical}"
            );
            for alias in values.as_array().expect("alias array") {
                let alias = alias.as_str().expect("alias string");
                for variant in [
                    alias.to_string(),
                    alias.to_ascii_uppercase(),
                    alias.to_ascii_lowercase(),
                ] {
                    if TextCharset::from_label(&variant) != Some(expected) {
                        failures.push(format!("{canonical} alias {variant} did not resolve"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn focused_d12_semantics_match_the_netty_oracle() {
        let cases: &[(&str, &[u8], &str)] = &[
            // Invalid default UTF-8 is replacement, not a refusal.
            ("UTF-8", &[0x61, 0xff, 0x62], "a\u{fffd}b"),
            // A UTF-8 surrogate is ONE replacement, not Rust lossy's three.
            ("UTF-8", &[0xed, 0xa0, 0x80], "\u{fffd}"),
            // Independently executed truncated-prefix probe cases that are not
            // in the committed corpus (CharsetPrefixProbe.java).
            ("UTF-8", &[0xed, 0xa0], "\u{fffd}"),
            ("UTF-8", &[0xed, 0xbf], "\u{fffd}"),
            ("UTF-8", &[0xf0, 0x90, 0x80], "\u{fffd}"),
            ("UTF-8", &[0xf4, 0x8f], "\u{fffd}"),
            ("UTF-8", &[0xe0, 0xa0], "\u{fffd}"),
            ("UTF-8", &[0xe0, 0x80], "\u{fffd}\u{fffd}"),
            ("UTF-8", &[0xf4, 0x90], "\u{fffd}\u{fffd}"),
            ("UTF-8", &[0xf0, 0x80], "\u{fffd}\u{fffd}"),
            // A leading UTF-8 BOM is preserved.
            ("UTF-8", &[0xef, 0xbb, 0xbf, 0x41], "\u{feff}A"),
            // ISO-8859-1 byte 0x80 is U+0080, not the euro sign.
            ("ISO-8859-1", &[0x80], "\u{80}"),
            // Netty's US-ASCII fast path is Latin-1, not JDK ASCII replacement.
            ("US-ASCII", &[0x80, 0xff], "\u{80}\u{ff}"),
            // Undefined windows-1252 octets become U+FFFD.
            ("windows-1252", &[0x81], "\u{fffd}"),
            // An explicit UTF-16LE BOM is preserved.
            ("UTF-16LE", &[0xff, 0xfe, 0x41, 0x00], "\u{feff}A"),
            // UTF-16 consumes its automatic BOM.
            ("UTF-16", &[0xff, 0xfe, 0x41, 0x00], "A"),
            // An unpaired high surrogate consumes the following code unit too.
            (
                "UTF-16BE",
                &[0x00, 0x41, 0xd8, 0x00, 0x00, 0x42],
                "A\u{fffd}",
            ),
        ];
        for (charset, bytes, expected) in cases {
            let decoded = TextCharset::from_label(charset).unwrap().decode(bytes);
            assert_eq!(&decoded, expected, "{charset} {bytes:02x?}");
        }
    }

    #[test]
    fn content_type_parsing_matches_the_spring_probe() {
        let parsed = parse_content_type("TEXT/PLAIN; Charset=UtF8").unwrap();
        assert!(parsed.is_text_plain());
        assert_eq!(parsed.charset(), Some("UtF8"));

        let parsed = parse_content_type("text/plain; charset=\"UTF-8\"").unwrap();
        assert_eq!(parsed.charset(), Some("UTF-8"));

        let parsed = parse_content_type("text/plain; charset='UTF-8'").unwrap();
        assert_eq!(parsed.charset(), Some("UTF-8"));

        let parsed = parse_content_type("text/plain; foo=\"a;b\"; charset=latin1").unwrap();
        assert_eq!(parsed.charset(), Some("latin1"));

        assert!(parse_content_type("text/plain;charset=ISO-8859-1;charset=UTF-8").is_err());
        assert!(parse_content_type("text/plain;charset=").is_err());
        assert!(parse_content_type("text/plain; charset").is_err());

        let json = parse_content_type("application/json; charset=UTF-16LE").unwrap();
        assert!(json.is_json());
        assert_eq!(json.charset(), Some("UTF-16LE"));

        let base64 = parse_content_type("application/octet-stream").unwrap();
        assert!(!base64.is_json() && !base64.is_text_plain());

        assert!(parse_content_type("").is_err());
        assert!(parse_content_type("not-a-mime").is_err());
    }
}
