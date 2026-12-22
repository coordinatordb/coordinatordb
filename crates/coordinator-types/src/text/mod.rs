/*!
 * The text form of every value of every type, as the engine writes and reads it.
 *
 * - `write` — [`write_text`], a value as text in one of the [`TextStyle`]s, and the
 *   string escapers behind them.
 * - `read` — [`read_text`] and [`read_text_or_null`], a value from text as
 *   `CAST(String AS T)` reads it, and [`read_text_constant`], a string constant as a
 *   comparison converts it.
 * - `json` — the `JSON` type's reader: strict JSON text, paths, typed paths, and the
 *   types the engine infers for the rest.
 *
 * The temporal types' text lives in [`crate::time`], the numbers' in the `num`
 * module; this module composes them per type.
 */

mod json;
mod read;
mod write;

pub(crate) use read::text_read_order;
pub use read::{
    read_quoted_checked, read_text, read_text_checked, read_text_constant, read_text_or_null,
    read_uuid,
};
pub use write::{TextStyle, write_escaped, write_json_string, write_quoted, write_text};

use crate::{Error, ErrorCode};

/** Read unsigned decimal digits short enough that every intermediate fits in UInt64.
 * Other forms use the bound numeric conversion, including its overflow and error rules. */
#[inline]
pub fn short_unsigned(input: &[u8]) -> Option<u64> {
    if input.is_empty() || input.len() > 19 {
        return None;
    }
    input.iter().try_fold(0u64, |n, &b| {
        b.is_ascii_digit().then(|| n * 10 + u64::from(b - b'0'))
    })
}

/** Uppercase hexadecimal digits for one byte, most significant nibble first. */
#[inline]
pub fn hex_pair(byte: u8) -> [u8; 2] {
    const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
    [
        DIGITS[usize::from(byte >> 4)],
        DIGITS[usize::from(byte & 15)],
    ]
}

/** Parse a whole unsigned decimal, accepting a leading plus and rejecting overflow.
 * Optional conversions consume the missing value directly for malformed input. */
#[inline]
pub fn checked_unsigned(input: &[u8]) -> Option<u64> {
    let digits = input.strip_prefix(b"+").unwrap_or(input);
    if digits.len() <= 19 {
        return short_unsigned(digits);
    }
    digits.iter().try_fold(0u64, |n, &b| {
        let digit = b.checked_sub(b'0').filter(|&d| d < 10)?;
        n.checked_mul(10)?.checked_add(u64::from(digit))
    })
}

/** The longest text quoted in a parse error; longer text is cut and marked with `...`. */
pub(crate) const QUOTED_TEXT_LIMIT: usize = 64;

/** `text` in single quotes for an error message, cut at [`QUOTED_TEXT_LIMIT`] bytes. */
pub(crate) fn quote(text: &[u8]) -> String {
    let shown = &text[..text.len().min(QUOTED_TEXT_LIMIT)];
    let ellipsis = if shown.len() < text.len() { "..." } else { "" };
    format!("'{}{ellipsis}'", String::from_utf8_lossy(shown))
}

/** The `CANNOT_PARSE_TEXT` error for `text` that is not a value of `type_name`. */
pub(crate) fn cannot_parse(text: &[u8], type_name: &str) -> Error {
    parse_error(ErrorCode::CannotParseText, text, type_name)
}

/**
 * The error `code` for `text` that is not a value of `type_name`, where the reader of
 * the type's family detects why: `CANNOT_PARSE_DATE` for a text that begins with no
 * date, `CANNOT_PARSE_TEXT` ([`cannot_parse`]) for a date followed by more text.
 */
pub(crate) fn parse_error(code: ErrorCode, text: &[u8], type_name: &str) -> Error {
    Error::new(code, format!("Cannot parse {} as {type_name}", quote(text)))
}

pub use json::{
    JsonNode, JsonParseFail, dynamic_json, extract_json, json_array_length, json_container_length,
    json_node_text, json_valid, parse_json, write_json_node,
};
