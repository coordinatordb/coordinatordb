/*! Lossless RFC 8259 JSON parser and exact base-10 number comparison for benchmark results. */

use crate::model::protocol;
use coordinator_types::Result;
use std::collections::BTreeMap;

const MAX_DEPTH: usize = 1000;

/**
 * A JSON value parsed without rounding numeric lexemes to `f64`.
 *
 * Keeps raw validated JSON numbers intact so `UInt64`, `Int128`, and high-precision `Decimal`
 * values are compared exactly without enabling `serde_json/arbitrary_precision` across the
 * workspace.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Number(JsonNumber),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

impl JsonValue {
    pub fn get(&self, key: &str) -> Option<&Self> {
        match self {
            Self::Object(map) => map.get(key),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Number(number) => number.as_u64(),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(text) => Some(text.as_str()),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Self]> {
        match self {
            Self::Array(items) => Some(items.as_slice()),
            _ => None,
        }
    }

    pub fn as_object(&self) -> Option<&BTreeMap<String, Self>> {
        match self {
            Self::Object(map) => Some(map),
            _ => None,
        }
    }
}

/** A validated RFC 8259 JSON number preserving its exact source lexeme. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonNumber {
    raw: String,
}

impl JsonNumber {
    /** Return true when the JSON number has no decimal point or exponent part. */
    pub fn is_integer_syntax(&self) -> bool {
        !self.raw.contains(['.', 'e', 'E'])
    }

    pub fn as_u64(&self) -> Option<u64> {
        self.raw.parse().ok()
    }

    pub fn as_f64(&self) -> Option<f64> {
        self.raw
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
    }

    /** Parse the exact mathematical base-10 value without any binary floating-point rounding. */
    pub fn exact_decimal(&self) -> Option<ExactDecimal> {
        ExactDecimal::parse(&self.raw)
    }
}

/**
 * Canonical exact base-10 representation of a JSON number.
 *
 * Non-zero values are stored as `(-1)^negative * int(digits) * 10^exponent` where `digits`
 * has neither leading nor trailing zeros. Zero (`0`, `-0`, `0.0`, `0e5`) always normalizes to
 * `negative = false`, `digits = ""`, `exponent = 0`.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactDecimal {
    negative: bool,
    digits: String,
    exponent: i128,
}

impl ExactDecimal {
    fn zero() -> Self {
        Self {
            negative: false,
            digits: String::new(),
            exponent: 0,
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        let (negative, rest) = match raw.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, raw),
        };
        let (mantissa, exp_part) = match rest.find(['e', 'E']) {
            Some(index) => (&rest[..index], Some(&rest[index + 1..])),
            None => (rest, None),
        };
        let (int_part, frac_part) = match mantissa.find('.') {
            Some(index) => (&mantissa[..index], &mantissa[index + 1..]),
            None => (mantissa, ""),
        };
        if int_part.is_empty()
            || !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let mut combined = String::with_capacity(int_part.len() + frac_part.len());
        combined.push_str(int_part);
        combined.push_str(frac_part);
        let trimmed_leading = combined.trim_start_matches('0');
        if trimmed_leading.is_empty() {
            return Some(Self::zero());
        }
        let parsed_exp = match exp_part {
            Some(exp) => exp.parse::<i128>().ok()?,
            None => 0,
        };
        let trimmed = trimmed_leading.trim_end_matches('0');
        let trailing_zeros = (trimmed_leading.len() - trimmed.len()) as i128;
        let exponent = parsed_exp
            .checked_sub(frac_part.len() as i128)?
            .checked_add(trailing_zeros)?;
        Some(Self {
            negative,
            digits: trimmed.to_owned(),
            exponent,
        })
    }
}

/** Parse one complete RFC 8259 JSON value from UTF-8 bytes. */
pub fn parse_value(bytes: &[u8]) -> Result<JsonValue> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| protocol(format!("JSON response is not UTF-8: {error}")))?;
    parse_str(text)
}

/** Parse one complete RFC 8259 JSON value from a string slice. */
pub fn parse_str(text: &str) -> Result<JsonValue> {
    let mut parser = Parser::new(text);
    parser.skip_ws();
    let value = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(protocol(format!(
            "Trailing JSON characters at byte {}: {text}",
            parser.pos
        )));
    }
    Ok(value)
}

/** Parse newline-delimited JSON rows (`json_lines` / `JSONLines`) without losing numeric precision. */
pub fn parse_json_lines(bytes: &[u8]) -> Result<Vec<JsonValue>> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| protocol(format!("json_lines response is not UTF-8: {error}")))?;
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            parse_str(line)
                .map_err(|error| protocol(format!("Invalid json_lines row {line}: {error}")))
        })
        .collect()
}

struct Parser<'a> {
    text: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            bytes: text.as_bytes(),
            pos: 0,
        }
    }

    fn skip_ws(&mut self) {
        while let Some(&byte) = self.bytes.get(self.pos) {
            if matches!(byte, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_value(&mut self, depth: usize) -> Result<JsonValue> {
        if depth > MAX_DEPTH {
            return Err(protocol("JSON nesting depth exceeded"));
        }
        self.skip_ws();
        match self.peek() {
            Some(b'n') => self.parse_literal(b"null", JsonValue::Null),
            Some(b't') => self.parse_literal(b"true", JsonValue::Bool(true)),
            Some(b'f') => self.parse_literal(b"false", JsonValue::Bool(false)),
            Some(b'"') => Ok(JsonValue::String(self.parse_string()?)),
            Some(b'[') => self.parse_array(depth + 1),
            Some(b'{') => self.parse_object(depth + 1),
            Some(b'-' | b'0'..=b'9') => Ok(JsonValue::Number(self.parse_number()?)),
            Some(byte) => Err(protocol(format!(
                "Unexpected JSON byte 0x{byte:02x} at position {}",
                self.pos
            ))),
            None => Err(protocol("Unexpected end of JSON input")),
        }
    }

    fn parse_literal(&mut self, expected: &[u8], value: JsonValue) -> Result<JsonValue> {
        if self.bytes[self.pos..].starts_with(expected) {
            self.pos += expected.len();
            Ok(value)
        } else {
            Err(protocol(format!(
                "Invalid JSON literal at byte {}",
                self.pos
            )))
        }
    }

    fn parse_string(&mut self) -> Result<String> {
        let start = self.pos;
        if self.peek() != Some(b'"') {
            return Err(protocol(format!("Expected '\"' at byte {}", self.pos)));
        }
        self.pos += 1;
        while let Some(&byte) = self.bytes.get(self.pos) {
            match byte {
                b'"' => {
                    self.pos += 1;
                    let slice = &self.text[start..self.pos];
                    return serde_json::from_str::<String>(slice).map_err(|error| {
                        protocol(format!("Invalid JSON string at byte {start}: {error}"))
                    });
                }
                b'\\' => {
                    self.pos += 1;
                    if self.pos >= self.bytes.len() {
                        return Err(protocol("Unterminated escape in JSON string"));
                    }
                    self.pos += 1;
                }
                _ => self.pos += 1,
            }
        }
        Err(protocol("Unterminated JSON string"))
    }

    fn parse_number(&mut self) -> Result<JsonNumber> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => {
                return Err(protocol(format!(
                    "Invalid JSON number integer part at byte {start}"
                )));
            }
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            let frac_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err(protocol(format!(
                    "Invalid JSON number fractional part at byte {start}"
                )));
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(protocol(format!(
                    "Invalid JSON number exponent at byte {start}"
                )));
            }
        }
        Ok(JsonNumber {
            raw: self.text[start..self.pos].to_owned(),
        })
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonValue> {
        self.pos += 1; // '['
        self.skip_ws();
        let mut items = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            items.push(self.parse_value(depth)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JsonValue::Array(items));
                }
                _ => {
                    return Err(protocol(format!(
                        "Expected ',' or ']' in JSON array at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonValue> {
        self.pos += 1; // '{'
        self.skip_ws();
        let mut map = BTreeMap::new();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(protocol(format!(
                    "Expected ':' after JSON object key at byte {}",
                    self.pos
                )));
            }
            self.pos += 1;
            let value = self.parse_value(depth)?;
            map.insert(key, value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(JsonValue::Object(map));
                }
                _ => {
                    return Err(protocol(format!(
                        "Expected ',' or '}}' in JSON object at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_decimal_normalizes_equivalent_forms_and_distinguishes_large_numbers() {
        assert_eq!(ExactDecimal::parse("0"), ExactDecimal::parse("-0"));
        assert_eq!(ExactDecimal::parse("0"), ExactDecimal::parse("0.000"));
        assert_eq!(
            ExactDecimal::parse("0"),
            ExactDecimal::parse("-0.0e+9999999999999999999999")
        );
        assert_eq!(ExactDecimal::parse("42"), ExactDecimal::parse("42.0"));
        assert_eq!(ExactDecimal::parse("42"), ExactDecimal::parse("42.00"));
        assert_eq!(
            ExactDecimal::parse("123.45"),
            ExactDecimal::parse("123.4500")
        );
        assert_eq!(
            ExactDecimal::parse("123.45"),
            ExactDecimal::parse("1.2345e2")
        );
        assert_eq!(ExactDecimal::parse("0.005"), ExactDecimal::parse("5e-3"));

        assert_ne!(
            ExactDecimal::parse("1000000000"),
            ExactDecimal::parse("1000000001")
        );
        assert_ne!(
            ExactDecimal::parse("18446744073709551615"),
            ExactDecimal::parse("18446744073709551614")
        );
        assert_ne!(
            ExactDecimal::parse("-170141183460469231731687303715884105728"),
            ExactDecimal::parse("-170141183460469231731687303715884105727")
        );
        assert_ne!(
            ExactDecimal::parse("99999999999999999999.0000000001"),
            ExactDecimal::parse("99999999999999999999.0000000002")
        );
        assert_ne!(
            ExactDecimal::parse("100000000.01"),
            ExactDecimal::parse("100000000.02")
        );
    }

    #[test]
    fn parses_nested_json_lines_losslessly() {
        let input = concat!(
            "{\"u64\":18446744073709551615,\"dec\":99999999999999999999.01,",
            "\"s\":\"a\\\"b\\n\\u00e9\\uD83D\\uDE00\",\"arr\":[1,-2,null,true,false]}\n",
            "\n",
            "{\"nested\":{\"k\":1.5e-3}}\n"
        );
        let rows = parse_json_lines(input.as_bytes()).expect("valid json_lines");
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].get("u64").and_then(JsonValue::as_u64),
            Some(u64::MAX)
        );
        assert_eq!(
            rows[0].get("s").and_then(JsonValue::as_str),
            Some("a\"b\né😀")
        );
        let Some(JsonValue::Number(dec)) = rows[0].get("dec") else {
            panic!("expected decimal number");
        };
        assert!(!dec.is_integer_syntax());
        assert_ne!(
            dec.exact_decimal(),
            ExactDecimal::parse("99999999999999999999.02")
        );
    }

    #[test]
    fn rejects_invalid_json_numbers_and_trailing_tokens() {
        assert!(parse_str("01").is_err());
        assert!(parse_str("1.").is_err());
        assert!(parse_str("1e+").is_err());
        assert!(parse_str("{\"a\":1} trailing").is_err());
        assert!(parse_str("[1, 2,]").is_err());
    }
}
