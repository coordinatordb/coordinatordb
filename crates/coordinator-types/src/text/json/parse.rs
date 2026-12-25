/*!
 * The strict JSON (RFC 8259) parser behind the `JSON` type, and the compact text of a
 * parsed element.
 *
 * [`parse`] accepts RFC 8259 JSON: no comments, trailing commas, unquoted keys,
 * leading zeros, `NaN`, or invalid UTF-8. An integer that fits `Int64` or `UInt64`
 * stays an integer; one that fits neither becomes a string of its digits. A number
 * with a fraction or an exponent becomes a finite `Float64`.
 */

use crate::num::write_f64_text;
use crate::text::write_json_string;

/**
 * The deepest nesting of arrays inside a value, and one more than the deepest nesting
 * of objects, that a text may have. This fixed limit also bounds parser recursion.
 */
pub(crate) const MAX_DEPTH: usize = 1000;

/** A parsed JSON element. */
#[derive(Debug, Clone, PartialEq)]
pub enum Node {
    Null,
    Bool(bool),
    /** An integer that fits `Int64`. */
    Int(i64),
    /** An integer above `Int64`'s maximum that fits `UInt64`. */
    UInt(u64),
    /** A number with a fraction or an exponent. */
    Float(f64),
    /** A string, its escapes decoded; also an integer that fits no 64-bit type, as its digits. */
    String(Vec<u8>),
    Array(Vec<Node>),
    /** The members in text order; a key may repeat. */
    Object(Vec<(String, Node)>),
}

/** Why a text is not a JSON element. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseFail {
    /** The text is not RFC 8259 JSON. */
    Syntax,
    /** The text nests deeper than [`MAX_DEPTH`]. */
    TooDeep,
}

/**
 * Parse all of `text` as one JSON element; whitespace may surround it.
 *
 * # Errors
 *
 * [`ParseFail::Syntax`] for a text that is not one RFC 8259 element, including invalid
 * UTF-8, a lone surrogate escape, and a number too large for a `Float64`;
 * [`ParseFail::TooDeep`] for one nested deeper than [`MAX_DEPTH`].
 */
pub(crate) fn parse(text: &[u8]) -> Result<Node, ParseFail> {
    if std::str::from_utf8(text).is_err() {
        return Err(ParseFail::Syntax);
    }
    let mut p = Parser { text, pos: 0 };
    p.space();
    let node = p.element(0, 0)?;
    p.space();
    if p.pos != text.len() {
        return Err(ParseFail::Syntax);
    }
    Ok(node)
}

/** Validate one complete JSON document without retaining its object and array tree. */
pub(crate) fn valid(text: &[u8]) -> bool {
    if std::str::from_utf8(text).is_err() {
        return false;
    }
    let mut parser = Parser { text, pos: 0 };
    parser.space();
    if parser.skip_element(0, 0).is_err() {
        return false;
    }
    parser.space();
    parser.pos == text.len()
}

/** Return the number of root array items, or None for malformed JSON and non-arrays. */
pub(crate) fn array_length(text: &[u8]) -> Option<u64> {
    std::str::from_utf8(text).ok()?;
    let mut parser = Parser { text, pos: 0 };
    parser.space();
    if !parser.eat(b'[') {
        return None;
    }
    parser.space();
    let mut length = 0;
    if !parser.eat(b']') {
        loop {
            parser.space();
            parser.skip_element(0, 1).ok()?;
            length += 1;
            parser.space();
            if parser.eat(b']') {
                break;
            }
            if !parser.eat(b',') {
                return None;
            }
        }
    }
    parser.space();
    (parser.pos == text.len()).then_some(length)
}

/**
 * Return the number of top-level items in a strict JSON root array or object without
 * allocating a parsed tree, or `0` for malformed JSON or non-container roots.
 */
pub(crate) fn container_length(text: &[u8]) -> u64 {
    if std::str::from_utf8(text).is_err() {
        return 0;
    }
    let mut parser = Parser { text, pos: 0 };
    parser.space();
    let object = if parser.eat(b'{') {
        true
    } else if parser.eat(b'[') {
        false
    } else {
        return 0;
    };
    let end = if object { b'}' } else { b']' };
    parser.space();
    let mut length = 0u64;
    if !parser.eat(end) {
        loop {
            parser.space();
            if object {
                if parser.peek() != Some(b'"') {
                    return 0;
                }
                if parser.skip_string().is_err() {
                    return 0;
                }
                parser.space();
                if !parser.eat(b':') {
                    return 0;
                }
                parser.space();
            }
            if parser
                .skip_element(usize::from(object), usize::from(!object))
                .is_err()
            {
                return 0;
            }
            length += 1;
            parser.space();
            if parser.eat(end) {
                break;
            }
            if !parser.eat(b',') {
                return 0;
            }
        }
    }
    parser.space();
    if parser.pos == text.len() { length } else { 0 }
}

struct Parser<'a> {
    text: &'a [u8],
    pos: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.text.get(self.pos).copied()
    }

    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    fn eat(&mut self, c: u8) -> bool {
        let next = self.peek() == Some(c);
        self.pos += next as usize;
        next
    }

    fn word(&mut self, word: &[u8]) -> Result<(), ParseFail> {
        if self.text[self.pos..].starts_with(word) {
            self.pos += word.len();
            Ok(())
        } else {
            Err(ParseFail::Syntax)
        }
    }

    /**
     * One element; `objects` and `arrays` count the objects and the arrays it is in.
     * objects may nest 999 deep and arrays 1000 deep.
     */
    fn element(&mut self, objects: usize, arrays: usize) -> Result<Node, ParseFail> {
        match self.peek().ok_or(ParseFail::Syntax)? {
            b'{' => {
                if objects + arrays + 1 >= MAX_DEPTH {
                    return Err(ParseFail::TooDeep);
                }
                self.pos += 1;
                let mut members = Vec::new();
                self.space();
                if self.eat(b'}') {
                    return Ok(Node::Object(members));
                }
                loop {
                    self.space();
                    if self.peek() != Some(b'"') {
                        return Err(ParseFail::Syntax);
                    }
                    let key = self.string()?;
                    self.space();
                    if !self.eat(b':') {
                        return Err(ParseFail::Syntax);
                    }
                    self.space();
                    let value = self.element(objects + 1, arrays)?;
                    // The text is valid UTF-8 and the escapes decode to characters, so a key is UTF-8.
                    members.push((
                        String::from_utf8(key).map_err(|_| ParseFail::Syntax)?,
                        value,
                    ));
                    self.space();
                    if self.eat(b',') {
                        continue;
                    }
                    if self.eat(b'}') {
                        return Ok(Node::Object(members));
                    }
                    return Err(ParseFail::Syntax);
                }
            }
            b'[' => {
                if arrays + 1 > MAX_DEPTH {
                    return Err(ParseFail::TooDeep);
                }
                self.pos += 1;
                let mut items = Vec::new();
                self.space();
                if self.eat(b']') {
                    return Ok(Node::Array(items));
                }
                loop {
                    self.space();
                    items.push(self.element(objects, arrays + 1)?);
                    self.space();
                    if self.eat(b',') {
                        continue;
                    }
                    if self.eat(b']') {
                        return Ok(Node::Array(items));
                    }
                    return Err(ParseFail::Syntax);
                }
            }
            b'"' => Ok(Node::String(self.string()?)),
            b't' => self.word(b"true").map(|()| Node::Bool(true)),
            b'f' => self.word(b"false").map(|()| Node::Bool(false)),
            b'n' => self.word(b"null").map(|()| Node::Null),
            b'-' | b'0'..=b'9' => self.number(),
            _ => Err(ParseFail::Syntax),
        }
    }

    /** Validate an element without retaining an object or array tree or allocating strings. */
    fn skip_element(&mut self, objects: usize, arrays: usize) -> Result<(), ParseFail> {
        match self.peek().ok_or(ParseFail::Syntax)? {
            b'[' | b'{' => {
                let object = self.eat(b'{');
                let (next_objects, next_arrays) = if object {
                    if objects + arrays + 1 >= MAX_DEPTH {
                        return Err(ParseFail::TooDeep);
                    }
                    (objects + 1, arrays)
                } else {
                    if arrays + 1 > MAX_DEPTH {
                        return Err(ParseFail::TooDeep);
                    }
                    self.pos += 1;
                    (objects, arrays + 1)
                };
                let end = if object { b'}' } else { b']' };
                self.space();
                if self.eat(end) {
                    return Ok(());
                }
                loop {
                    self.space();
                    if object {
                        if self.peek() != Some(b'"') {
                            return Err(ParseFail::Syntax);
                        }
                        self.skip_string()?;
                        self.space();
                        if !self.eat(b':') {
                            return Err(ParseFail::Syntax);
                        }
                        self.space();
                    }
                    self.skip_element(next_objects, next_arrays)?;
                    self.space();
                    if self.eat(end) {
                        return Ok(());
                    }
                    if !self.eat(b',') {
                        return Err(ParseFail::Syntax);
                    }
                }
            }
            b'"' => self.skip_string(),
            b't' => self.word(b"true"),
            b'f' => self.word(b"false"),
            b'n' => self.word(b"null"),
            b'-' | b'0'..=b'9' => self.skip_number(),
            _ => Err(ParseFail::Syntax),
        }
    }

    /** Validate a JSON string literal at the cursor without heap allocation. */
    fn skip_string(&mut self) -> Result<(), ParseFail> {
        self.pos += 1;
        let bytes = self.text;
        while self.pos < bytes.len() {
            let c = bytes[self.pos];
            self.pos += 1;
            if c == b'"' {
                return Ok(());
            }
            if c >= 0x20 && c != b'\\' {
                continue;
            }
            if c < 0x20 {
                return Err(ParseFail::Syntax);
            }
            let e = self.peek().ok_or(ParseFail::Syntax)?;
            self.pos += 1;
            match e {
                b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {}
                b'u' => {
                    let code = self.hex4()?;
                    if (0xD800..0xDC00).contains(&code) {
                        if !(self.eat(b'\\') && self.eat(b'u')) {
                            return Err(ParseFail::Syntax);
                        }
                        let low = self.hex4()?;
                        if !(0xDC00..0xE000).contains(&low) {
                            return Err(ParseFail::Syntax);
                        }
                    } else if (0xDC00..0xE000).contains(&code) {
                        return Err(ParseFail::Syntax);
                    }
                }
                _ => return Err(ParseFail::Syntax),
            }
        }
        Err(ParseFail::Syntax)
    }

    /** Validate a JSON number literal at the cursor without allocating or parsing short values. */
    fn skip_number(&mut self) -> Result<(), ParseFail> {
        let start = self.pos;
        self.eat(b'-');
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            _ => return Err(ParseFail::Syntax),
        }
        let mut float = false;
        let mut has_exp = false;
        if self.eat(b'.') {
            float = true;
            self.required_digits()?;
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            float = true;
            has_exp = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            self.required_digits()?;
        }
        // Only exponentiated or huge decimals can overflow f64; short decimals and all integers are valid.
        if float && (has_exp || self.pos - start > 300) {
            let text =
                std::str::from_utf8(&self.text[start..self.pos]).map_err(|_| ParseFail::Syntax)?;
            let x: f64 = text.parse().map_err(|_| ParseFail::Syntax)?;
            if !x.is_finite() {
                return Err(ParseFail::Syntax);
            }
        }
        Ok(())
    }

    /** A string at the cursor, its escapes decoded. */
    fn string(&mut self) -> Result<Vec<u8>, ParseFail> {
        self.pos += 1;
        let mut out = Vec::new();
        loop {
            let c = self.peek().ok_or(ParseFail::Syntax)?;
            self.pos += 1;
            match c {
                b'"' => return Ok(out),
                b'\\' => {
                    let e = self.peek().ok_or(ParseFail::Syntax)?;
                    self.pos += 1;
                    match e {
                        b'"' | b'\\' | b'/' => out.push(e),
                        b'b' => out.push(0x08),
                        b'f' => out.push(0x0C),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'u' => {
                            let mut code = self.hex4()?;
                            if (0xD800..0xDC00).contains(&code) {
                                // A high surrogate must be followed by an escaped low one.
                                if !(self.eat(b'\\') && self.eat(b'u')) {
                                    return Err(ParseFail::Syntax);
                                }
                                let low = self.hex4()?;
                                if !(0xDC00..0xE000).contains(&low) {
                                    return Err(ParseFail::Syntax);
                                }
                                code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                            } else if (0xDC00..0xE000).contains(&code) {
                                return Err(ParseFail::Syntax);
                            }
                            let ch = char::from_u32(code).ok_or(ParseFail::Syntax)?;
                            out.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
                        }
                        _ => return Err(ParseFail::Syntax),
                    }
                }
                0x00..=0x1F => return Err(ParseFail::Syntax),
                c => out.push(c),
            }
        }
    }

    fn hex4(&mut self) -> Result<u32, ParseFail> {
        let digits = self
            .text
            .get(self.pos..self.pos + 4)
            .ok_or(ParseFail::Syntax)?;
        let text = std::str::from_utf8(digits).map_err(|_| ParseFail::Syntax)?;
        if !digits.iter().all(u8::is_ascii_hexdigit) {
            return Err(ParseFail::Syntax);
        }
        self.pos += 4;
        u32::from_str_radix(text, 16).map_err(|_| ParseFail::Syntax)
    }

    /** `-? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)?` at the cursor. */
    fn number(&mut self) -> Result<Node, ParseFail> {
        let start = self.pos;
        let negative = self.eat(b'-');
        let digits_from = self.pos;
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            _ => return Err(ParseFail::Syntax),
        }
        let digits_to = self.pos;
        let mut float = false;
        if self.eat(b'.') {
            float = true;
            self.required_digits()?;
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            self.required_digits()?;
        }
        // The text is ASCII here, so it is a `str`.
        let text =
            std::str::from_utf8(&self.text[start..self.pos]).map_err(|_| ParseFail::Syntax)?;
        if float {
            let x: f64 = text.parse().map_err(|_| ParseFail::Syntax)?;
            return if x.is_finite() {
                Ok(Node::Float(x))
            } else {
                Err(ParseFail::Syntax)
            };
        }
        if let Ok(v) = text.parse::<i64>() {
            return Ok(Node::Int(v));
        }
        if !negative && let Ok(v) = text[digits_from - start..digits_to - start].parse::<u64>() {
            return Ok(Node::UInt(v));
        }
        Ok(Node::String(text.as_bytes().to_vec()))
    }

    fn required_digits(&mut self) -> Result<(), ParseFail> {
        let from = self.pos;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.pos += 1;
        }
        if self.pos == from {
            Err(ParseFail::Syntax)
        } else {
            Ok(())
        }
    }
}

/**
 * Append the compact JSON text of `node`, as the engine prints a JSON element: floats
 * in their shortest form (`1.0` is `1`, `1e23` stays `1e23`), strings escaped with
 * [`write_json_string`] (`/` as `\/`), no whitespace.
 */
pub(crate) fn write_node(node: &Node, out: &mut Vec<u8>) {
    match node {
        Node::Null => out.extend_from_slice(b"null"),
        Node::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Node::Int(v) => out.extend_from_slice(v.to_string().as_bytes()),
        Node::UInt(v) => out.extend_from_slice(v.to_string().as_bytes()),
        Node::Float(x) => write_f64_text(*x, out),
        Node::String(s) => write_json_string(s, out),
        Node::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_node(item, out);
            }
            out.push(b']');
        }
        Node::Object(members) => {
            out.push(b'{');
            for (i, (key, value)) in members.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_json_string(key.as_bytes(), out);
                out.push(b':');
                write_node(value, out);
            }
            out.push(b'}');
        }
    }
}

/** The compact JSON text of `node` (see [`write_node`]), for messages. */
pub(crate) fn node_text(node: &Node) -> String {
    let mut out = Vec::new();
    write_node(node, &mut out);
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(json: &str) -> Result<String, ParseFail> {
        parse(json.as_bytes()).map(|n| node_text(&n))
    }

    #[test]
    fn reads_rfc_8259() {
        assert_eq!(
            text(r#" {"a" : [1, -2, 1.50, 1E2, -0.0, true, null, "x\u00e9\/"] } "#).unwrap(),
            r#"{"a":[1,-2,1.5,100,-0,true,null,"xé\/"]}"#
        );
        assert_eq!(
            parse(b"18446744073709551615").unwrap(),
            Node::UInt(u64::MAX)
        );
        assert_eq!(parse(b"-9223372036854775808").unwrap(), Node::Int(i64::MIN));
        assert_eq!(
            parse(b"18446744073709551616").unwrap(),
            Node::String(b"18446744073709551616".to_vec())
        );
        assert_eq!(
            parse(b"-9223372036854775809").unwrap(),
            Node::String(b"-9223372036854775809".to_vec())
        );
        assert_eq!(parse(b"-0").unwrap(), Node::Int(0));
        assert_eq!(parse(b"1e-400").unwrap(), Node::Float(0.0));
        assert_eq!(
            parse(br#""\ud83d\ude00""#).unwrap(),
            Node::String("😀".as_bytes().to_vec())
        );
        assert_eq!(
            parse(br#"{"a":1,"a":2}"#).unwrap(),
            Node::Object(vec![("a".into(), Node::Int(1)), ("a".into(), Node::Int(2))])
        );
    }

    #[test]
    fn refuses_what_simdjson_refuses() {
        for bad in [
            "",
            "{} x",
            "{\"a\":1}{}",
            "01",
            "1.",
            ".5",
            "+1",
            "-",
            "1E400",
            "NaN",
            "tru",
            "{a:1}",
            "{\"a\":1,}",
            "[1,]",
            "\"\\q\"",
            "\"\t\"",
            "\"\\ud800\"",
            "\"\\udc00\"",
            "\"\\u12\"",
        ] {
            assert_eq!(parse(bad.as_bytes()), Err(ParseFail::Syntax), "{bad:?}");
        }
        assert_eq!(parse(b"{\"a\":\"\xFF\"}"), Err(ParseFail::Syntax));
    }

    #[test]
    fn bounds_the_nesting() {
        let objects = |n: usize| format!("{}1{}", "{\"a\":".repeat(n), "}".repeat(n));
        assert!(parse(objects(999).as_bytes()).is_ok());
        assert_eq!(parse(objects(1000).as_bytes()), Err(ParseFail::TooDeep));
        let arrays = |n: usize| format!("{{\"a\":{}{}}}", "[".repeat(n), "]".repeat(n));
        assert!(parse(arrays(1000).as_bytes()).is_ok());
        assert_eq!(parse(arrays(1001).as_bytes()), Err(ParseFail::TooDeep));
    }
}
