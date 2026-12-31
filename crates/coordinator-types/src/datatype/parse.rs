/*!
 * Parsing type names: [`DataType::from_name`].
 *
 * Parsing has two steps. The grammar step reads the text into a
 * small syntax tree — a family name with its argument list — and fails only on
 * malformed text (`SYNTAX_ERROR`). The factory step resolves the family name,
 * including every SQL and MySQL alias, and checks the arguments the family takes. So
 * `Tuple(DOUBLE PRECISION)` is well-formed (an element named `DOUBLE` of type
 * `PRECISION`) and fails in the factory with `UNKNOWN_TYPE`, exactly.
 *
 * Family names are case-sensitive except for the families and aliases the engine
 * marks case-insensitive: `Int32` parses, `int32` does not, while `DateTime`,
 * `datetime`, and `INTEGER` all do.
 */

use std::sync::Arc;

use super::{
    AggregateParam, AggregateSignature, DEFAULT_DYNAMIC_TYPES, DEFAULT_SUBSECOND_PRECISION,
    DataType, EnumDef, GeoKind, IntervalKind, JsonDef, MAX_DYNAMIC_PATHS, MAX_DYNAMIC_TYPES,
    tuple_def,
};
use crate::time::TimeZone;
use crate::{Error, ErrorCode, Regex, Result};

/** The deepest nesting of type arguments accepted, which bounds the parser's recursion. */
const MAX_DEPTH: usize = 256;

impl DataType {
    /**
     * Parse a type name in the engine syntax: a family with optional arguments
     * (`Decimal(10, 2)`, `Map(String, Array(Nullable(Int8)))`), or one of the SQL and
     * MySQL aliases (`INTEGER`, `VARCHAR(255)`, `DOUBLE PRECISION`, `INT(11) UNSIGNED`).
     * Comments and any whitespace may separate the tokens.
     *
     * This is the factory-level parse: the checks a column type gets on top of it
     * (suspicious `LowCardinality`, similar `Variant` members, `Nothing` in a table)
     * are [`DataType::validate_column`]. Whether an `AggregateFunction` names a real
     * function is checked by the function registry, not here.
     *
     * # Errors
     *
     * - `SYNTAX_ERROR` — the text is not a type name, has unmatched parentheses, or has
     *   text after the type.
     * - `UNKNOWN_TYPE` — no family or alias has this name (names are case-sensitive
     *   unless the family is marked otherwise).
     * - `UNKNOWN_TIMEZONE` — a `DateTime` or `DateTime64` names a zone that does not exist.
     * - `INVALID_TYPE_DEFINITION` — the family does not take these arguments: a wrong
     *   count, a wrong kind, or a value out of range (`Decimal(77, 0)`, `FixedString(0)`,
     *   `Nullable(Array(Int8))`, `Enum8('a' = 1, 'a' = 2)`, ...).
     * - `SQL_LIMIT_EXCEEDED` — the arguments nest more than 256 levels deep.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, ErrorCode};
     *
     * assert_eq!(DataType::from_name("INT(11) UNSIGNED").unwrap(), DataType::UInt32);
     * assert_eq!(DataType::from_name("Enum('b' = 2, 'a' = 1)").unwrap().to_string(), "Enum8('a' = 1, 'b' = 2)");
     * assert_eq!(DataType::from_name("int32").unwrap_err().error_code(), ErrorCode::UnknownType);
     * assert_eq!(DataType::from_name("Decimal(77, 0)").unwrap_err().error_code(), ErrorCode::InvalidTypeDefinition);
     * assert_eq!(DataType::from_name("Array(Int8").unwrap_err().error_code(), ErrorCode::SyntaxError);
     * ```
     */
    pub fn from_name(text: &str) -> Result<DataType> {
        let tokens = lex(text)?;
        let mut p = Parser {
            tokens: &tokens,
            pos: 0,
            depth: 0,
        };
        let ast = p
            .data_type()?
            .ok_or_else(|| p.syntax_error("expected a data type"))?;
        if !p.at(&Tok::End) {
            return Err(p.syntax_error("unexpected text after the data type"));
        }
        build(&ast, 0)
    }
}

// ---------------------------------------------------------------------------
// Lexer
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    /** A bare word: letters, digits, `_`, `$`, and non-ASCII bytes, not starting with a digit. */
    Word(String),
    /** A back-quoted or double-quoted identifier, unescaped. */
    Quoted(String),
    /** A single-quoted string literal, unescaped. */
    Str(String),
    /** A number literal as written. */
    Num(String),
    LParen,
    RParen,
    Comma,
    Eq,
    Dot,
    Minus,
    Plus,
    End,
}

struct Token {
    tok: Tok,
    /** Byte offset of the token in the text, for error messages. */
    pos: usize,
}

fn syntax_error_at(pos: usize, what: &str) -> Error {
    Error::new(
        ErrorCode::SyntaxError,
        format!("syntax error in data type at position {}: {what}", pos + 1),
    )
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn lex(text: &str) -> Result<Vec<Token>> {
    let s = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < s.len() {
        let c = s[i];
        let start = i;
        let tok = match c {
            b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => {
                i += 1;
                continue;
            }
            b'-' if s.get(i + 1) == Some(&b'-') => {
                while i < s.len() && s[i] != b'\n' {
                    i += 1;
                }
                continue;
            }
            b'/' if s.get(i + 1) == Some(&b'*') => {
                let end = text[i + 2..]
                    .find("*/")
                    .ok_or_else(|| syntax_error_at(i, "unterminated comment"))?;
                i += 2 + end + 2;
                continue;
            }
            b'(' => Tok::LParen,
            b')' => Tok::RParen,
            b',' => Tok::Comma,
            b'=' => Tok::Eq,
            b'-' => Tok::Minus,
            b'+' => Tok::Plus,
            b'.' if !s.get(i + 1).is_some_and(u8::is_ascii_digit) => Tok::Dot,
            b'\'' => {
                let (value, end) = unquote(text, i, b'\'')?;
                i = end;
                out.push(Token {
                    tok: Tok::Str(value),
                    pos: start,
                });
                continue;
            }
            b'`' | b'"' => {
                let (value, end) = unquote(text, i, c)?;
                i = end;
                out.push(Token {
                    tok: Tok::Quoted(value),
                    pos: start,
                });
                continue;
            }
            b'0'..=b'9' | b'.' => {
                i = number_end(s, i);
                if i < s.len() && is_word_byte(s[i]) {
                    return Err(syntax_error_at(start, "malformed number"));
                }
                out.push(Token {
                    tok: Tok::Num(text[start..i].to_string()),
                    pos: start,
                });
                continue;
            }
            c if is_word_byte(c) => {
                while i < s.len() && is_word_byte(s[i]) {
                    i += 1;
                }
                out.push(Token {
                    tok: Tok::Word(text[start..i].to_string()),
                    pos: start,
                });
                continue;
            }
            _ => return Err(syntax_error_at(i, "unexpected character")),
        };
        i += 1;
        out.push(Token { tok, pos: start });
    }
    out.push(Token {
        tok: Tok::End,
        pos: s.len(),
    });
    Ok(out)
}

/** The end of the number starting at `i`: `0x`/`0b` integers, or digits with a fraction and an exponent. */
fn number_end(s: &[u8], mut i: usize) -> usize {
    if s[i] == b'0'
        && matches!(s.get(i + 1), Some(b'x' | b'X'))
        && s.get(i + 2).is_some_and(u8::is_ascii_hexdigit)
    {
        i += 2;
        while i < s.len() && s[i].is_ascii_hexdigit() {
            i += 1;
        }
        return i;
    }
    if s[i] == b'0'
        && matches!(s.get(i + 1), Some(b'b' | b'B'))
        && matches!(s.get(i + 2), Some(b'0' | b'1'))
    {
        i += 2;
        while i < s.len() && matches!(s[i], b'0' | b'1') {
            i += 1;
        }
        return i;
    }
    while i < s.len() && s[i].is_ascii_digit() {
        i += 1;
    }
    if i < s.len() && s[i] == b'.' {
        i += 1;
        while i < s.len() && s[i].is_ascii_digit() {
            i += 1;
        }
    }
    if i < s.len() && matches!(s[i], b'e' | b'E') {
        let mut j = i + 1;
        if j < s.len() && matches!(s[j], b'+' | b'-') {
            j += 1;
        }
        if j < s.len() && s[j].is_ascii_digit() {
            i = j;
            while i < s.len() && s[i].is_ascii_digit() {
                i += 1;
            }
        }
    }
    i
}

/**
 * Read the quoted text starting at `start` (the opening `quote`), returning its value
 * and the offset after the closing quote. A doubled quote stands for itself, and a
 * backslash escapes the next character the way the engine reads it: `\n`, `\t`,
 * `\xHH`, ... decode, and an unknown escape keeps both characters.
 */
fn unquote(text: &str, start: usize, quote: u8) -> Result<(String, usize)> {
    let s = text.as_bytes();
    let mut out: Vec<u8> = Vec::new();
    let mut i = start + 1;
    loop {
        let Some(&c) = s.get(i) else {
            return Err(syntax_error_at(start, "unterminated quoted text"));
        };
        if c == quote {
            if s.get(i + 1) == Some(&quote) {
                out.push(quote);
                i += 2;
                continue;
            }
            i += 1;
            break;
        }
        if c == b'\\' {
            let Some(&e) = s.get(i + 1) else {
                return Err(syntax_error_at(start, "unterminated quoted text"));
            };
            i += 2;
            match e {
                b'n' => out.push(b'\n'),
                b't' => out.push(b'\t'),
                b'r' => out.push(b'\r'),
                b'b' => out.push(0x08),
                b'f' => out.push(0x0c),
                b'0' => out.push(0),
                b'a' => out.push(0x07),
                b'v' => out.push(0x0b),
                b'e' => out.push(0x1b),
                b'x' if s.get(i).is_some_and(u8::is_ascii_hexdigit)
                    && s.get(i + 1).is_some_and(u8::is_ascii_hexdigit) =>
                {
                    if let Ok(byte) = u8::from_str_radix(&text[i..i + 2], 16) {
                        out.push(byte);
                    }
                    i += 2;
                }
                b'\\' | b'\'' | b'"' | b'`' | b'/' | b'=' => out.push(e),
                other => {
                    out.push(b'\\');
                    out.push(other);
                }
            }
            continue;
        }
        out.push(c);
        i += 1;
    }
    let value = String::from_utf8(out)
        .map_err(|_| syntax_error_at(start, "quoted text is not valid UTF-8"))?;
    Ok((value, i))
}

// ---------------------------------------------------------------------------
// Grammar
// ---------------------------------------------------------------------------

/** A literal argument. */
#[derive(Debug, Clone)]
enum Lit {
    UInt(u64),
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
    Null,
}

/** One argument of a type, in the shape the grammar read it. */
#[derive(Debug, Clone)]
enum Arg {
    Lit(Lit),
    /** `'name' = value`, an enum element (any two literals parse; the factory checks). */
    Equals(Lit, Lit),
    Type(TypeAst),
    /** `name Type`: a named tuple or nested element. */
    Named(String, TypeAst),
    /** `name = number`: a `Dynamic` or `JSON` setting. */
    Setting(String, Lit),
    /** A `JSON` typed path: `a.b UInt32`. */
    TypedPath(String, TypeAst),
    SkipPath(String),
    SkipRegexp(String),
    /** The leading state version of an `AggregateFunction`. */
    Version(u64),
    /** An aggregate function name with its parameters. */
    Function(String, Vec<Lit>),
}

#[derive(Debug, Clone)]
struct TypeAst {
    name: String,
    /** The arguments; empty both for `T` and for `T()`. */
    args: Vec<Arg>,
}

/** Words a column declaration reads before the type, which therefore cannot be type names. */
const RESERVED_TYPE_NAMES: &[&str] = &[
    "NOT",
    "NULL",
    "DEFAULT",
    "REALIZED",
    "EPHEMERAL",
    "ALIAS",
    "AUTO",
    "PRIMARY",
    "TTL",
    "COMMENT",
    "CODEC",
    "SETTINGS",
    "STATISTICS",
];

/** The names that take MySQL's display width `(N)` and `SIGNED`/`UNSIGNED` suffix. */
const INTEGER_TYPE_NAMES: &[&str] = &[
    "INT8",
    "INT16",
    "INT32",
    "INT64",
    "INT128",
    "INT256",
    "UINT8",
    "UINT16",
    "UINT32",
    "UINT64",
    "UINT128",
    "UINT256",
    "TINYINT",
    "SMALLINT",
    "MEDIUMINT",
    "INT",
    "INTEGER",
    "BIGINT",
    "INT1",
];

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
    depth: usize,
}

impl Parser<'_> {
    fn peek(&self) -> &Tok {
        &self.tokens[self.pos].tok
    }

    fn peek_at(&self, ahead: usize) -> &Tok {
        &self.tokens[(self.pos + ahead).min(self.tokens.len() - 1)].tok
    }

    fn at(&self, tok: &Tok) -> bool {
        self.peek() == tok
    }

    fn eat(&mut self, tok: &Tok) -> bool {
        if self.at(tok) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn here(&self) -> usize {
        self.tokens[self.pos].pos
    }

    fn syntax_error(&self, what: &str) -> Error {
        syntax_error_at(self.here(), what)
    }

    /** Consume the bare words of `keyword` (case-insensitive, `LARGE OBJECT` is two words). */
    fn eat_keyword(&mut self, keyword: &str) -> bool {
        let words: Vec<&str> = keyword.split(' ').collect();
        for (k, w) in words.iter().enumerate() {
            match self.peek_at(k) {
                Tok::Word(t) if t.eq_ignore_ascii_case(w) => {}
                _ => return false,
            }
        }
        self.pos += words.len();
        true
    }

    /** An identifier: a bare word or a quoted name. */
    fn identifier(&mut self) -> Option<String> {
        match self.peek().clone() {
            Tok::Word(w) => {
                self.pos += 1;
                Some(w)
            }
            Tok::Quoted(q) => {
                self.pos += 1;
                Some(q)
            }
            _ => None,
        }
    }

    /** `a.b.c`, each part bare or quoted; the parts are joined with `.`. */
    fn compound_identifier(&mut self) -> Option<String> {
        let mut name = self.identifier()?;
        while self.at(&Tok::Dot) && matches!(self.peek_at(1), Tok::Word(_) | Tok::Quoted(_)) {
            self.pos += 1;
            if let Some(part) = self.identifier() {
                name.push('.');
                name.push_str(&part);
            }
        }
        Some(name)
    }

    /** A number with an optional sign: `5`, `-1`, `+3`, `0.5`, `0x10`. */
    fn number(&mut self) -> Option<Lit> {
        let save = self.pos;
        let negative = if self.eat(&Tok::Minus) {
            true
        } else {
            self.eat(&Tok::Plus);
            false
        };
        let Tok::Num(raw) = self.peek().clone() else {
            self.pos = save;
            return None;
        };
        self.pos += 1;
        Some(number_literal(&raw, negative))
    }

    /** A literal: a number, a string, `NULL`, `true`, or `false`. */
    fn literal(&mut self) -> Option<Lit> {
        match self.peek().clone() {
            Tok::Str(s) => {
                self.pos += 1;
                Some(Lit::Str(s))
            }
            Tok::Word(w) if w.eq_ignore_ascii_case("null") => {
                self.pos += 1;
                Some(Lit::Null)
            }
            Tok::Word(w) if w.eq_ignore_ascii_case("true") || w.eq_ignore_ascii_case("false") => {
                self.pos += 1;
                Some(Lit::Bool(w.eq_ignore_ascii_case("true")))
            }
            _ => self.number(),
        }
    }

    /**
     * A data type, or `None` (with the position restored) when the text here does not
     * start one. Errors are syntax errors inside a type that did start.
     */
    fn data_type(&mut self) -> Result<Option<TypeAst>> {
        let start = self.pos;
        let Some(name) = self.identifier() else {
            return Ok(None);
        };
        let b = name.as_bytes();
        let plain = !b.is_empty()
            && !b[0].is_ascii_digit()
            && b.iter()
                .all(|&c| c.is_ascii_alphanumeric() || c == b'_' || c == b'$');
        if !plain
            || RESERVED_TYPE_NAMES
                .iter()
                .any(|r| name.eq_ignore_ascii_case(r))
        {
            self.pos = start;
            return Ok(None);
        }
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!("data type nests deeper than {MAX_DEPTH} levels"),
            ));
        }
        let result = self.data_type_after_name(name);
        self.depth -= 1;
        result.map(Some)
    }

    fn data_type_after_name(&mut self, name: String) -> Result<TypeAst> {
        let upper = name.to_ascii_uppercase();
        let mut suffix: Option<&str> = None;
        // Several words form one name only after certain first words, as in the SQL
        // standard; otherwise there is no telling how many words the type takes.
        if upper == "NATIONAL" {
            for k in [
                "CHARACTER LARGE OBJECT",
                "CHARACTER VARYING",
                "CHAR VARYING",
                "CHARACTER",
                "CHAR",
            ] {
                if self.eat_keyword(k) {
                    suffix = Some(k);
                    break;
                }
            }
        } else if matches!(upper.as_str(), "BINARY" | "CHARACTER" | "CHAR" | "NCHAR") {
            for k in ["LARGE OBJECT", "VARYING"] {
                if self.eat_keyword(k) {
                    suffix = Some(k);
                    break;
                }
            }
        } else if upper == "DOUBLE" {
            if self.eat_keyword("PRECISION") {
                suffix = Some("PRECISION");
            }
        } else if INTEGER_TYPE_NAMES.contains(&upper.as_str()) {
            // MySQL: SIGNED/UNSIGNED, or a display width `(N)` that is read and dropped.
            if self.eat_keyword("SIGNED") {
                suffix = Some("SIGNED");
            } else if self.eat_keyword("UNSIGNED") {
                suffix = Some("UNSIGNED");
            } else if self.eat(&Tok::LParen) {
                if matches!(self.peek(), Tok::Num(_)) {
                    self.pos += 1;
                }
                if !self.eat(&Tok::RParen) {
                    return Err(self.syntax_error("expected ')' after the display width"));
                }
                if self.eat_keyword("SIGNED") {
                    suffix = Some("SIGNED");
                } else if self.eat_keyword("UNSIGNED") {
                    suffix = Some("UNSIGNED");
                }
            }
        }
        let name = match suffix {
            Some(s) => format!("{upper} {s}"),
            None => name,
        };
        // A trailing comma before the closing parenthesis is allowed: `Tuple(Int8, String,)`.
        if self.at(&Tok::Comma) && self.peek_at(1) == &Tok::RParen {
            self.pos += 1;
        }
        if !self.eat(&Tok::LParen) {
            return Ok(TypeAst {
                name,
                args: Vec::new(),
            });
        }
        let mut args = Vec::new();
        let mut first = true;
        loop {
            if !first && !self.eat(&Tok::Comma) {
                break;
            }
            let arg = self.argument(&name, args.len())?;
            first = false;
            match arg {
                Some(arg) => args.push(arg),
                None => break,
            }
        }
        if !self.eat(&Tok::RParen) {
            return Err(self.syntax_error("expected ',' or ')' in the type arguments"));
        }
        Ok(TypeAst { name, args })
    }

    /** One argument of the type `family`, or `None` when none starts here. */
    fn argument(&mut self, family: &str, index: usize) -> Result<Option<Arg>> {
        let save = self.pos;
        match family {
            "Dynamic" => {
                let Some(name) = self.identifier() else {
                    return Ok(None);
                };
                if !self.eat(&Tok::Eq) {
                    self.pos = save;
                    return Ok(None);
                }
                match self.number() {
                    Some(n) => Ok(Some(Arg::Setting(name, n))),
                    None => {
                        self.pos = save;
                        Ok(None)
                    }
                }
            }
            f if f.eq_ignore_ascii_case("json") => self.json_argument(),
            "Nested" => self.named_type(),
            "Tuple" => match self.named_type()? {
                Some(arg) => Ok(Some(arg)),
                None => Ok(self.data_type()?.map(Arg::Type)),
            },
            "AggregateFunction" | "SimpleAggregateFunction" => {
                if index == 0
                    && family == "AggregateFunction"
                    && let Tok::Num(raw) = self.peek().clone()
                    && let Ok(version) = raw.parse::<u64>()
                {
                    self.pos += 1;
                    return Ok(Some(Arg::Version(version)));
                }
                let function_slot = index == 0
                    || (index == 1 && family == "AggregateFunction" && self.prev_was_version());
                if function_slot {
                    let Some(name) = self.identifier() else {
                        return Ok(self.literal().map(Arg::Lit));
                    };
                    if !self.eat(&Tok::LParen) {
                        return Ok(Some(Arg::Function(name, Vec::new())));
                    }
                    let mut params = Vec::new();
                    if !self.eat(&Tok::RParen) {
                        loop {
                            params.push(self.literal().ok_or_else(|| {
                                self.syntax_error("expected a literal parameter")
                            })?);
                            if self.eat(&Tok::RParen) {
                                break;
                            }
                            if !self.eat(&Tok::Comma) {
                                return Err(self.syntax_error(
                                    "expected ',' or ')' in the function parameters",
                                ));
                            }
                        }
                    }
                    return Ok(Some(Arg::Function(name, params)));
                }
                Ok(self.data_type()?.map(Arg::Type))
            }
            _ => {
                if let Some(left) = self.literal() {
                    if self.eat(&Tok::Eq) {
                        let Some(right) = self.literal() else {
                            return Err(self.syntax_error("expected a literal after '='"));
                        };
                        return Ok(Some(Arg::Equals(left, right)));
                    }
                    return Ok(Some(Arg::Lit(left)));
                }
                self.pos = save;
                Ok(self.data_type()?.map(Arg::Type))
            }
        }
    }

    /** True when the argument just before the current position was an aggregate version. */
    fn prev_was_version(&self) -> bool {
        // The version is the only numeric first argument; it was consumed two tokens back
        // (the number, then the comma).
        self.pos >= 2 && matches!(self.tokens[self.pos - 2].tok, Tok::Num(_))
    }

    /** `name Type`, or `None` (position restored) when the text is not one. */
    fn named_type(&mut self) -> Result<Option<Arg>> {
        let save = self.pos;
        let Some(name) = self.identifier() else {
            return Ok(None);
        };
        match self.data_type()? {
            Some(t) => Ok(Some(Arg::Named(name, t))),
            None => {
                self.pos = save;
                Ok(None)
            }
        }
    }

    /** `SKIP REGEXP 're'`, `SKIP a.b`, `name = N`, or `a.b Type`. */
    fn json_argument(&mut self) -> Result<Option<Arg>> {
        let save = self.pos;
        if self.eat_keyword("SKIP") {
            if self.eat_keyword("REGEXP") {
                if let Tok::Str(re) = self.peek().clone() {
                    self.pos += 1;
                    return Ok(Some(Arg::SkipRegexp(re)));
                }
                return Err(self.syntax_error("expected a string literal after SKIP REGEXP"));
            }
            return match self.compound_identifier() {
                Some(path) => Ok(Some(Arg::SkipPath(path))),
                None => Err(self.syntax_error("expected a path after SKIP")),
            };
        }
        let Some(path) = self.compound_identifier() else {
            return Ok(None);
        };
        if self.eat(&Tok::Eq) {
            return match self.number() {
                Some(n) => Ok(Some(Arg::Setting(path, n))),
                None => Err(self.syntax_error("expected a number after '='")),
            };
        }
        match self.data_type()? {
            Some(t) => Ok(Some(Arg::TypedPath(path, t))),
            None => {
                self.pos = save;
                Ok(None)
            }
        }
    }
}

/** The literal of a number token, negated when a `-` preceded it. */
fn number_literal(raw: &str, negative: bool) -> Lit {
    let unsigned = if let Some(hex) = raw.strip_prefix("0x").or_else(|| raw.strip_prefix("0X")) {
        u64::from_str_radix(hex, 16).ok()
    } else if let Some(bin) = raw.strip_prefix("0b").or_else(|| raw.strip_prefix("0B")) {
        u64::from_str_radix(bin, 2).ok()
    } else if raw.bytes().all(|b| b.is_ascii_digit()) {
        raw.parse::<u64>().ok()
    } else {
        None
    };
    match unsigned {
        Some(v) if !negative => Lit::UInt(v),
        Some(v) if v <= i64::MAX as u64 + 1 => Lit::Int((v as i64).wrapping_neg()),
        _ => {
            let f: f64 = raw.parse().unwrap_or(f64::NAN);
            Lit::Float(if negative { -f } else { f })
        }
    }
}

// ---------------------------------------------------------------------------
// Factory
// ---------------------------------------------------------------------------

/** The family a (possibly aliased) name resolves to. */
#[derive(Debug, Clone, Copy, PartialEq)]
enum Family {
    Nothing,
    Bool,
    Int(DataTypeIntegral),
    Float16,
    Float(u8),
    String,
    FixedString,
    Decimal,
    DecimalN(u8),
    Date,
    Date32,
    DateTime,
    DateTime32,
    DateTime64,
    Time,
    Time64,
    Uuid,
    IPv4,
    IPv6,
    Enum,
    Enum8,
    Enum16,
    Interval(IntervalKind),
    Nullable,
    LowCardinality,
    Array,
    Tuple,
    Map,
    Variant,
    Dynamic,
    Json,
    AggregateFunction,
    SimpleAggregateFunction,
    QBit,
    Nested,
    Geo(GeoKind),
    Bitmap,
}

/** An integer family, and whether it is one of the wide ones that take no display width. */
#[derive(Debug, Clone, Copy, PartialEq)]
struct DataTypeIntegral {
    index: u8,
}

const INTEGERS: [DataType; 12] = [
    DataType::UInt8,
    DataType::UInt16,
    DataType::UInt32,
    DataType::UInt64,
    DataType::UInt128,
    DataType::UInt256,
    DataType::Int8,
    DataType::Int16,
    DataType::Int32,
    DataType::Int64,
    DataType::Int128,
    DataType::Int256,
];

const fn int(index: u8) -> Family {
    Family::Int(DataTypeIntegral { index })
}

const U8: Family = int(0);
const U16: Family = int(1);
const U32: Family = int(2);
const U64: Family = int(3);
const I8: Family = int(6);
const I16: Family = int(7);
const I32: Family = int(8);
const I64: Family = int(9);

/** Families whose names are case-sensitive. */
const SENSITIVE_FAMILIES: &[(&str, Family)] = &[
    ("Nothing", Family::Nothing),
    ("UInt8", U8),
    ("UInt16", U16),
    ("UInt32", U32),
    ("UInt64", U64),
    ("UInt128", int(4)),
    ("UInt256", int(5)),
    ("Int8", I8),
    ("Int16", I16),
    ("Int32", I32),
    ("Int64", I64),
    ("Int128", int(10)),
    ("Int256", int(11)),
    ("Float16", Family::Float16),
    ("BFloat16", Family::Float(16)),
    ("Float32", Family::Float(32)),
    ("Float64", Family::Float(64)),
    ("String", Family::String),
    ("FixedString", Family::FixedString),
    ("UUID", Family::Uuid),
    ("IPv4", Family::IPv4),
    ("IPv6", Family::IPv6),
    ("Enum8", Family::Enum8),
    ("Enum16", Family::Enum16),
    (
        "IntervalNanosecond",
        Family::Interval(IntervalKind::Nanosecond),
    ),
    (
        "IntervalMicrosecond",
        Family::Interval(IntervalKind::Microsecond),
    ),
    (
        "IntervalMillisecond",
        Family::Interval(IntervalKind::Millisecond),
    ),
    ("IntervalSecond", Family::Interval(IntervalKind::Second)),
    ("IntervalMinute", Family::Interval(IntervalKind::Minute)),
    ("IntervalHour", Family::Interval(IntervalKind::Hour)),
    ("IntervalDay", Family::Interval(IntervalKind::Day)),
    ("IntervalWeek", Family::Interval(IntervalKind::Week)),
    ("IntervalMonth", Family::Interval(IntervalKind::Month)),
    ("IntervalQuarter", Family::Interval(IntervalKind::Quarter)),
    ("IntervalYear", Family::Interval(IntervalKind::Year)),
    ("Nullable", Family::Nullable),
    ("LowCardinality", Family::LowCardinality),
    ("Array", Family::Array),
    ("Tuple", Family::Tuple),
    ("Map", Family::Map),
    ("Variant", Family::Variant),
    ("Dynamic", Family::Dynamic),
    ("AggregateFunction", Family::AggregateFunction),
    ("SimpleAggregateFunction", Family::SimpleAggregateFunction),
    ("QBit", Family::QBit),
    ("Nested", Family::Nested),
    ("Point", Family::Geo(GeoKind::Point)),
    ("Ring", Family::Geo(GeoKind::Ring)),
    ("LineString", Family::Geo(GeoKind::LineString)),
    ("MultiLineString", Family::Geo(GeoKind::MultiLineString)),
    ("Polygon", Family::Geo(GeoKind::Polygon)),
    ("MultiPolygon", Family::Geo(GeoKind::MultiPolygon)),
    ("MultiPoint", Family::Geo(GeoKind::MultiPoint)),
    ("Geometry", Family::Geo(GeoKind::Geometry)),
    // The one case-sensitive alias.
    ("GEOMETRY", Family::Geo(GeoKind::Geometry)),
];

/** Families and aliases whose names match in any case. */
const INSENSITIVE_NAMES: &[(&str, Family)] = &[
    ("Bool", Family::Bool),
    ("Date", Family::Date),
    ("Date32", Family::Date32),
    ("DateTime", Family::DateTime),
    ("DateTime32", Family::DateTime32),
    ("DateTime64", Family::DateTime64),
    ("Decimal", Family::Decimal),
    ("Decimal32", Family::DecimalN(9)),
    ("Decimal64", Family::DecimalN(18)),
    ("Decimal128", Family::DecimalN(38)),
    ("Decimal256", Family::DecimalN(76)),
    ("Enum", Family::Enum),
    ("Array", Family::Array),
    ("Map", Family::Map),
    ("JSON", Family::Json),
    ("Bitmap", Family::Bitmap),
    ("Time", Family::Time),
    ("Time64", Family::Time64),
    ("BIGINT", I64),
    ("BIGINT SIGNED", I64),
    ("BIGINT UNSIGNED", U64),
    ("BINARY", Family::FixedString),
    ("BINARY LARGE OBJECT", Family::String),
    ("BINARY VARYING", Family::String),
    ("BIT", U64),
    ("BLOB", Family::String),
    ("BYTE", I8),
    ("BYTEA", Family::String),
    ("CHAR", Family::String),
    ("CHAR LARGE OBJECT", Family::String),
    ("CHAR VARYING", Family::String),
    ("CHARACTER", Family::String),
    ("CHARACTER LARGE OBJECT", Family::String),
    ("CHARACTER VARYING", Family::String),
    ("CLOB", Family::String),
    ("DEC", Family::Decimal),
    ("DOUBLE", Family::Float(64)),
    ("DOUBLE PRECISION", Family::Float(64)),
    ("FIXED", Family::Decimal),
    ("FLOAT", Family::Float(32)),
    ("INET4", Family::IPv4),
    ("INET6", Family::IPv6),
    ("INT", I32),
    ("INT SIGNED", I32),
    ("INT UNSIGNED", U32),
    ("INT1", I8),
    ("INT1 SIGNED", I8),
    ("INT1 UNSIGNED", U8),
    ("INTEGER", I32),
    ("INTEGER SIGNED", I32),
    ("INTEGER UNSIGNED", U32),
    ("LONGBLOB", Family::String),
    ("LONGTEXT", Family::String),
    ("MEDIUMBLOB", Family::String),
    ("MEDIUMINT", I32),
    ("MEDIUMINT SIGNED", I32),
    ("MEDIUMINT UNSIGNED", U32),
    ("MEDIUMTEXT", Family::String),
    ("NATIONAL CHAR", Family::String),
    ("NATIONAL CHAR VARYING", Family::String),
    ("NATIONAL CHARACTER", Family::String),
    ("NATIONAL CHARACTER LARGE OBJECT", Family::String),
    ("NATIONAL CHARACTER VARYING", Family::String),
    ("NCHAR", Family::String),
    ("NCHAR LARGE OBJECT", Family::String),
    ("NCHAR VARYING", Family::String),
    ("NUMERIC", Family::Decimal),
    ("NVARCHAR", Family::String),
    ("REAL", Family::Float(32)),
    ("SET", U64),
    ("SIGNED", I64),
    ("SINGLE", Family::Float(32)),
    ("SMALLINT", I16),
    ("SMALLINT SIGNED", I16),
    ("SMALLINT UNSIGNED", U16),
    ("TEXT", Family::String),
    ("TIMESTAMP", Family::DateTime),
    ("TINYBLOB", Family::String),
    ("TINYINT", I8),
    ("TINYINT SIGNED", I8),
    ("TINYINT UNSIGNED", U8),
    ("TINYTEXT", Family::String),
    ("UNSIGNED", U64),
    ("VARBINARY", Family::String),
    ("VARCHAR", Family::String),
    ("VARCHAR2", Family::String),
    ("YEAR", U16),
    ("BOOLEAN", Family::Bool),
    ("INET4", Family::IPv4),
];

fn resolve_family(name: &str) -> Option<Family> {
    SENSITIVE_FAMILIES
        .iter()
        .find(|(n, _)| *n == name)
        .or_else(|| {
            INSENSITIVE_NAMES
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
        })
        .map(|&(_, f)| f)
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::InvalidTypeDefinition, message.into())
}

/** The type an argument names; an argument of another shape is an error. */
fn type_arg(arg: &Arg, family: &str, depth: usize) -> Result<DataType> {
    match arg {
        Arg::Type(t) => build(t, depth + 1),
        _ => Err(invalid(format!(
            "{family} data type family expects a data type as its argument"
        ))),
    }
}

fn exactly_types(args: &[Arg], n: usize, family: &str, depth: usize) -> Result<Vec<DataType>> {
    if args.len() != n {
        return Err(invalid(format!(
            "{family} data type family must have exactly {n} argument{}",
            if n == 1 { "" } else { "s" }
        )));
    }
    args.iter().map(|a| type_arg(a, family, depth)).collect()
}

fn no_args(args: &[Arg], family: &str) -> Result<()> {
    if args.is_empty() {
        Ok(())
    } else {
        Err(invalid(format!("Data type {family} cannot have arguments")))
    }
}

fn lit_u64(arg: &Arg) -> Option<u64> {
    match arg {
        Arg::Lit(Lit::UInt(v)) => Some(*v),
        _ => None,
    }
}

fn lit_string(arg: &Arg) -> Option<&str> {
    match arg {
        Arg::Lit(Lit::Str(s)) => Some(s),
        _ => None,
    }
}

/** A time zone argument: `None` for `''`, which means the session zone. */
fn time_zone(name: &str) -> Result<Option<TimeZone>> {
    if name.is_empty() {
        Ok(None)
    } else {
        TimeZone::get(name).map(Some)
    }
}

fn build(ast: &TypeAst, depth: usize) -> Result<DataType> {
    let Some(family) = resolve_family(&ast.name).or_else(|| {
        let explicit_enum =
            !ast.args.is_empty() && ast.args.iter().all(|arg| matches!(arg, Arg::Equals(_, _)));
        if !explicit_enum {
            return None;
        }
        if ast.name.eq_ignore_ascii_case("Enum8") {
            Some(Family::Enum8)
        } else if ast.name.eq_ignore_ascii_case("Enum16") {
            Some(Family::Enum16)
        } else {
            None
        }
    }) else {
        return Err(Error::new(
            ErrorCode::UnknownType,
            format!("Unknown data type family: {}", ast.name),
        ));
    };
    let args = ast.args.as_slice();
    let name = ast.name.as_str();
    match family {
        Family::Nothing => no_args(args, name).map(|_| DataType::Nothing),
        Family::Bool => no_args(args, name).map(|_| DataType::Bool),
        Family::Uuid => no_args(args, name).map(|_| DataType::Uuid),
        Family::IPv4 => no_args(args, name).map(|_| DataType::IPv4),
        Family::IPv6 => no_args(args, name).map(|_| DataType::IPv6),
        Family::Date => no_args(args, name).map(|_| DataType::Date),
        Family::Date32 => no_args(args, name).map(|_| DataType::Date32),
        Family::Interval(kind) => no_args(args, name).map(|_| DataType::Interval(kind)),
        Family::Geo(kind) => no_args(args, name).map(|_| DataType::Geo(kind)),
        Family::Bitmap => no_args(args, name).map(|_| DataType::Bitmap),
        Family::Int(i) => {
            let t = INTEGERS[i.index as usize].clone();
            // The 128- and 256-bit families take no arguments; the others take one,
            // MySQL's display width, which is ignored.
            if matches!(
                t,
                DataType::UInt128 | DataType::UInt256 | DataType::Int128 | DataType::Int256
            ) {
                no_args(args, name)?;
            } else if args.len() > 1 {
                return Err(invalid(format!(
                    "{t} data type family must not have more than one argument - display width"
                )));
            }
            Ok(t)
        }
        Family::Float16 => {
            if args.len() > 2 {
                return Err(invalid(format!(
                    "{name} data type family must not have more than two arguments - total number of digits and number of digits following the decimal point"
                )));
            }
            Ok(DataType::Float16)
        }
        Family::Float(bits) => {
            if args.len() > 2 {
                return Err(invalid(format!(
                    "{name} data type family must not have more than two arguments - total number of digits and number of digits following the decimal point"
                )));
            }
            Ok(match bits {
                16 => DataType::BFloat16,
                32 => DataType::Float32,
                _ => DataType::Float64,
            })
        }
        Family::String => {
            if args.len() > 1 {
                return Err(invalid(
                    "String data type family mustn't have more than one argument - size in characters",
                ));
            }
            if let Some(arg) = args.first()
                && lit_u64(arg).is_none()
            {
                return Err(invalid(
                    "String data type family may have only a number (positive integer) as its argument",
                ));
            }
            Ok(DataType::String)
        }
        Family::FixedString => {
            if args.len() != 1 {
                return Err(invalid(
                    "FixedString data type family must have exactly one argument - size in bytes",
                ));
            }
            match lit_u64(&args[0]) {
                None => Err(invalid(
                    "FixedString data type family must have a number (positive integer) as its argument",
                )),
                Some(n) => DataType::fixed_string(n),
            }
        }
        Family::Decimal => {
            if args.is_empty() {
                return Ok(DataType::Decimal {
                    precision: 10,
                    scale: 0,
                });
            }
            if args.len() > 2 {
                return Err(invalid(
                    "Decimal data type family must have precision and optional scale arguments",
                ));
            }
            let precision = lit_u64(&args[0])
                .ok_or_else(|| invalid("Decimal argument precision is invalid"))?;
            let scale = match args.get(1) {
                None => 0,
                Some(Arg::Lit(Lit::UInt(s))) => *s,
                Some(Arg::Lit(Lit::Int(s))) => *s as u64,
                Some(_) => return Err(invalid("Decimal argument scale is invalid")),
            };
            DataType::decimal(precision, scale)
        }
        Family::DecimalN(precision) => {
            if args.len() != 1 {
                return Err(invalid(format!(
                    "{name} data type family must have exactly one argument: scale"
                )));
            }
            let scale = match &args[0] {
                Arg::Lit(Lit::UInt(s)) => *s,
                Arg::Lit(Lit::Int(s)) => *s as u64,
                _ => {
                    return Err(invalid(format!(
                        "{name} data type family must have a one number as its argument"
                    )));
                }
            };
            DataType::decimal(precision as u64, scale)
        }
        Family::DateTime => {
            if args.is_empty() {
                return Ok(DataType::DateTime(None));
            }
            // `DateTime(scale[, tz])` or `DateTime(tz)`; arguments after those are ignored.
            let scale = lit_u64(&args[0]);
            let tz = args
                .get(if scale.is_some() { 1 } else { 0 })
                .and_then(lit_string);
            if scale.is_none() && tz.is_none() {
                return Err(invalid(
                    "Parameter #0 'scale' for DateTime has wrong type, expected UInt64 literal",
                ));
            }
            let tz = time_zone(tz.unwrap_or(""))?;
            match scale {
                Some(s) if s != 0 => DataType::date_time64(s, tz),
                _ => Ok(DataType::DateTime(tz)),
            }
        }
        Family::DateTime32 => {
            if args.is_empty() {
                return Ok(DataType::DateTime(None));
            }
            if args.len() != 1 {
                return Err(invalid(
                    "DateTime32 data type can optionally have only one argument - time zone name",
                ));
            }
            let tz = lit_string(&args[0]).ok_or_else(|| invalid("Parameter #0 'timezone' for DateTime32 has wrong type, expected String literal"))?;
            Ok(DataType::DateTime(time_zone(tz)?))
        }
        Family::DateTime64 => {
            if args.is_empty() {
                return Ok(DataType::DateTime64(DEFAULT_SUBSECOND_PRECISION, None));
            }
            if args.len() > 2 {
                return Err(invalid(
                    "DateTime64 data type can optionally have two argument - scale and time zone name",
                ));
            }
            let scale = lit_u64(&args[0]).ok_or_else(|| {
                invalid(
                    "Parameter #0 'scale' for DateTime64 has wrong type, expected UInt64 literal",
                )
            })?;
            let tz = args.get(1).and_then(lit_string).unwrap_or("");
            DataType::date_time64(scale, time_zone(tz)?)
        }
        Family::Time => {
            if args.is_empty() {
                return Ok(DataType::Time);
            }
            let scale = lit_u64(&args[0]);
            let tz = args
                .get(if scale.is_some() { 1 } else { 0 })
                .and_then(lit_string);
            if tz.is_some_and(|t| !t.is_empty()) {
                return Err(invalid("Specifying timezone for Time type is not allowed"));
            }
            match scale {
                None if tz.is_none() => Err(invalid(
                    "Parameter #0 'scale' for Time has wrong type, expected UInt64 literal",
                )),
                Some(s) if s != 0 => DataType::time64(s),
                _ => Ok(DataType::Time),
            }
        }
        Family::Time64 => {
            if args.is_empty() {
                return Ok(DataType::Time64(DEFAULT_SUBSECOND_PRECISION));
            }
            if args.len() > 2 {
                return Err(invalid(
                    "Time64 data type can optionally have only one argument - scale",
                ));
            }
            let scale = lit_u64(&args[0]).ok_or_else(|| {
                invalid("Parameter #0 'scale' for Time64 has wrong type, expected UInt64 literal")
            })?;
            if args
                .get(1)
                .and_then(lit_string)
                .is_some_and(|t| !t.is_empty())
            {
                return Err(invalid(
                    "Specifying timezone for Time64 type is not allowed",
                ));
            }
            DataType::time64(scale)
        }
        Family::Enum | Family::Enum8 | Family::Enum16 => build_enum(family, args),
        Family::Nullable => DataType::nullable(exactly_types(args, 1, name, depth)?.remove(0)),
        Family::LowCardinality => {
            DataType::low_cardinality(exactly_types(args, 1, name, depth)?.remove(0))
        }
        Family::Array => Ok(DataType::array(
            exactly_types(args, 1, name, depth)?.remove(0),
        )),
        Family::Map => {
            let [key, value]: [DataType; 2] = exactly_types(args, 2, name, depth)?
                .try_into()
                .map_err(|_| invalid("Map requires exactly 2 type arguments"))?;
            DataType::map(key, value)
        }
        Family::Tuple => {
            let mut elements = Vec::with_capacity(args.len());
            let mut names = Vec::new();
            for arg in args {
                match arg {
                    Arg::Named(n, t) => {
                        names.push(n.as_str().into());
                        elements.push(build(t, depth + 1)?);
                    }
                    other => elements.push(type_arg(other, name, depth)?),
                }
            }
            let names = if names.is_empty() {
                None
            } else if names.len() != elements.len() {
                return Err(invalid(
                    "Names are specified not for all elements of Tuple type",
                ));
            } else {
                Some(names)
            };
            DataType::tuple(elements, names)
        }
        Family::Nested => {
            if args.is_empty() {
                return Err(invalid("Nested cannot be empty"));
            }
            let mut elements = Vec::with_capacity(args.len());
            let mut names = Vec::with_capacity(args.len());
            for arg in args {
                let Arg::Named(n, t) = arg else {
                    return Err(invalid(
                        "Data type Nested accepts only pairs with name and type",
                    ));
                };
                names.push(n.as_str().into());
                elements.push(build(t, depth + 1)?);
            }
            Ok(DataType::Nested(Arc::new(tuple_def(
                elements,
                Some(names),
            )?)))
        }
        Family::Variant => {
            let members = args
                .iter()
                .map(|a| type_arg(a, name, depth))
                .collect::<Result<Vec<_>>>()?;
            DataType::variant(members)
        }
        Family::Dynamic => {
            if args.len() > 1 {
                return Err(invalid(
                    "Dynamic data type can have only one optional argument - the maximum number of dynamic types in a form 'Dynamic(max_types=N)'",
                ));
            }
            let mut max_types = DEFAULT_DYNAMIC_TYPES;
            if let Some(arg) = args.first() {
                match arg {
                    Arg::Setting(key, Lit::UInt(n))
                        if key == "max_types" && *n <= MAX_DYNAMIC_TYPES as u64 =>
                    {
                        max_types = *n as u8
                    }
                    Arg::Setting(key, _) if key == "max_types" => {
                        return Err(invalid(format!(
                            "'max_types' argument for Dynamic type should be a positive integer between 0 and {MAX_DYNAMIC_TYPES}"
                        )));
                    }
                    Arg::Setting(key, _) => {
                        return Err(invalid(format!(
                            "Unexpected identifier: {key}. Dynamic data type argument should be in a form 'max_types=N'"
                        )));
                    }
                    _ => {
                        return Err(invalid(
                            "Dynamic data type argument should be in a form 'max_types=N'",
                        ));
                    }
                }
            }
            Ok(DataType::Dynamic { max_types })
        }
        Family::Json => build_json(args, depth),
        Family::AggregateFunction | Family::SimpleAggregateFunction => {
            build_aggregate(family, args, depth)
        }
        Family::QBit => {
            if args.len() != 2 && args.len() != 3 {
                return Err(invalid(
                    "QBit data type family must have two or three arguments: type of vector elements, their number, and optionally the stride",
                ));
            }
            let element = type_arg(&args[0], name, depth)?;
            if !matches!(
                element,
                DataType::Int8
                    | DataType::Float16
                    | DataType::BFloat16
                    | DataType::Float32
                    | DataType::Float64
            ) {
                return Err(invalid(format!(
                    "QBit data type only supports Int8, Float16, BFloat16, Float32, or Float64 as element type. Got: {element}"
                )));
            }
            let dimension = match lit_u64(&args[1]) {
                Some(d) if d > 0 && d <= u32::MAX as u64 => d as u32,
                _ => {
                    return Err(invalid(
                        "QBit data type must have a number (positive integer) as its second argument",
                    ));
                }
            };
            let stride = match args.get(2) {
                None => None,
                Some(arg) => match lit_u64(arg) {
                    Some(s) if s > 0 && s <= u32::MAX as u64 => Some(s as u32),
                    _ => {
                        return Err(invalid(
                            "QBit data type stride must be a number (positive integer) as its third argument",
                        ));
                    }
                },
            };
            DataType::qbit(element, dimension, stride)
        }
    }
}

/**
 * `Enum`, `Enum8`, or `Enum16` from `'name' = value` and `'name'` elements.
 *
 * Elements without a value are numbered: either every element after
 * the first has no value, and they count up from the first element's value (or from
 * 1), or only the first element lacks one, and it gets 1. Any other mix is an error.
 * The generic `Enum` becomes `Enum8` when every value fits `Int8`, else `Enum16`.
 */
fn build_enum(family: Family, args: &[Arg]) -> Result<DataType> {
    const SHAPE: &str = "Elements of Enum data type must be of form: 'name' = number or 'name', where name is string literal and number is an integer";
    if args.is_empty() {
        return Err(invalid("Enum data type cannot be empty"));
    }
    let implicit_after_first = args[1..]
        .iter()
        .filter(|a| matches!(a, Arg::Lit(_)))
        .count();
    if implicit_after_first != 0 && implicit_after_first != args.len() - 1 {
        return Err(invalid(format!(
            "All {}",
            SHAPE.replacen("Elements", "elements", 1)
        )));
    }
    let explicit_value = |value: &Lit| -> Result<i64> {
        match value {
            Lit::UInt(v) if *v <= i64::MAX as u64 => Ok(*v as i64),
            Lit::UInt(_) => Ok(i64::MAX),
            Lit::Int(v) => Ok(*v),
            _ => Err(invalid(SHAPE)),
        }
    };
    let mut base = 1i64;
    let mut items: Vec<(Box<str>, i64)> = Vec::with_capacity(args.len());
    let mut assigned = 0i64;
    for (i, arg) in args.iter().enumerate() {
        match arg {
            Arg::Lit(Lit::Str(name)) => {
                if i > 0 {
                    assigned += 1;
                }
                let value = base.checked_add(assigned).ok_or_else(|| {
                    invalid("Auto-assigned value for Enum element overflows Int64")
                })?;
                items.push((name.as_str().into(), value));
            }
            Arg::Equals(Lit::Str(name), value) => {
                let value = explicit_value(value)?;
                if i == 0 {
                    base = value;
                }
                items.push((name.as_str().into(), value));
            }
            _ => return Err(invalid(SHAPE)),
        }
    }
    let (min, max) = items.iter().fold((i64::MAX, i64::MIN), |(lo, hi), (_, v)| {
        (lo.min(*v), hi.max(*v))
    });
    let (is_enum8, range_name, lo, hi) = match family {
        Family::Enum8 => (true, "Int8", i8::MIN as i64, i8::MAX as i64),
        Family::Enum16 => (false, "Int16", i16::MIN as i64, i16::MAX as i64),
        _ => {
            let fits8 = min >= i8::MIN as i64 && max <= i8::MAX as i64;
            (
                fits8,
                if fits8 { "Int8" } else { "Int16" },
                i16::MIN as i64,
                i16::MAX as i64,
            )
        }
    };
    if let Some((name, v)) = items.iter().find(|(_, v)| *v < lo || *v > hi) {
        return Err(invalid(format!(
            "Value {v} for element '{name}' exceeds range of {range_name}"
        )));
    }
    let def = Arc::new(EnumDef::new(
        items.into_iter().map(|(n, v)| (n, v as i16)).collect(),
    )?);
    Ok(if is_enum8 {
        DataType::Enum8(def)
    } else {
        DataType::Enum16(def)
    })
}

fn build_json(args: &[Arg], depth: usize) -> Result<DataType> {
    let mut def = JsonDef::default();
    let mut typed: Vec<(Box<str>, DataType)> = Vec::new();
    let mut skip_paths: Vec<Box<str>> = Vec::new();
    let mut skip_regexps: Vec<Regex> = Vec::new();
    for arg in args {
        match arg {
            Arg::Setting(key, value) if key == "max_dynamic_paths" => match value {
                Lit::UInt(n) if *n <= MAX_DYNAMIC_PATHS as u64 => def.max_dynamic_paths = *n as u32,
                _ => {
                    return Err(invalid(format!(
                        "'max_dynamic_paths' parameter for JSON type should be a positive integer between 0 and {MAX_DYNAMIC_PATHS}"
                    )));
                }
            },
            Arg::Setting(key, value) if key == "max_dynamic_types" => match value {
                Lit::UInt(n) if *n <= MAX_DYNAMIC_TYPES as u64 => def.max_dynamic_types = *n as u8,
                _ => {
                    return Err(invalid(format!(
                        "'max_dynamic_types' parameter for JSON type should be a positive integer between 0 and {MAX_DYNAMIC_TYPES}"
                    )));
                }
            },
            Arg::Setting(key, _) => {
                return Err(invalid(format!("Unexpected parameter in JSON type: {key}")));
            }
            Arg::TypedPath(path, t) => {
                if typed.iter().any(|(p, _)| p.as_ref() == path) {
                    return Err(invalid(format!("Found duplicated path with type: {path}")));
                }
                let t = build(t, depth + 1)?;
                check_typed_path_type(&t)?;
                typed.push((path.as_str().into(), t));
            }
            Arg::SkipPath(path) => skip_paths.push(path.as_str().into()),
            Arg::SkipRegexp(re) => {
                let compiled =
                    Regex::new(re).map_err(|e| invalid(format!("Invalid regexp '{re}': {e}")))?;
                skip_regexps.push(compiled);
            }
            _ => return Err(invalid("Unexpected argument in JSON type")),
        }
    }
    // A typed path always has a value, so a SKIP that would drop it contradicts it.
    for (path, t) in &typed {
        if let Some(skip) = skip_paths.iter().find(|s| is_path_prefix(s, path)) {
            return Err(invalid(format!(
                "Path '{path}' is specified with the data type ('{t}') and matches the SKIP path prefix '{skip}'"
            )));
        }
    }
    typed.sort_by(|a, b| a.0.cmp(&b.0));
    skip_paths.sort();
    skip_paths.dedup();
    skip_regexps.sort();
    skip_regexps.dedup();
    def.typed_paths = typed.into();
    def.skip_paths = skip_paths.into();
    def.skip_regexps = skip_regexps.into();
    Ok(DataType::Json(Arc::new(def)))
}

/** Whether `prefix` is the JSON path `path` or one of the objects it is inside (`a` of `a.b`, not of `ab`). */
pub(crate) fn is_path_prefix(prefix: &str, path: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

/**
 * Refuse `t`, the type of a typed JSON path or a type inside it, when a JSON value
 * cannot be read as it: `Nothing`, `BFloat16`, the intervals, `QBit`, an aggregate
 * state, and a `Map` whose keys are not strings.
 */
fn check_typed_path_type(t: &DataType) -> Result<()> {
    let refuse = |what: String| {
        Err(invalid(format!(
            "JSON serialization doesn't support the return type schema: {what}"
        )))
    };
    match t {
        DataType::Nothing
        | DataType::BFloat16
        | DataType::Interval(_)
        | DataType::QBit(_)
        | DataType::Bitmap
        | DataType::AggregateFunction(_) => return refuse(t.to_string()),
        DataType::Map(def) if !matches!(def.key.remove_low_cardinality(), DataType::String) => {
            return refuse(format!("{t} with key type not String"));
        }
        _ => {}
    }
    let mut result = Ok(());
    t.for_each_child(&mut |child| {
        if result.is_ok() {
            result = check_typed_path_type(child);
        }
    });
    result
}

/**
 * The aggregate functions of this engine by every name they answer to, in lower case,
 * with the canonical spelling a state type writes: `group_concat` and `string_agg` are
 * The engine's `groupConcat`, and `SUM` is `sum`. The function registry checks that this
 * names each aggregate it has, and each by its canonical spelling.
 */
pub const AGGREGATE_SPELLINGS: &[(&str, &str)] = &[
    ("any", "any"),
    ("anyHeavy", "anyHeavy"),
    ("anyLast", "anyLast"),
    ("argMax", "argMax"),
    ("argMin", "argMin"),
    ("first_value", "any"),
    ("last_value", "anyLast"),
    ("avg", "avg"),
    ("avgWeighted", "avgWeighted"),
    ("bitmap_agg", "bitmap_agg"),
    ("bitmap_intersect_agg", "bitmap_intersect_agg"),
    ("bitmap_union", "bitmap_union_agg"),
    ("bitmap_union_agg", "bitmap_union_agg"),
    ("bitmap_union_count", "bitmap_union_count"),
    ("bitmap_xor_agg", "bitmap_xor_agg"),
    ("bool_and", "bool_and"),
    ("bool_or", "bool_or"),
    ("corr", "corr"),
    ("count", "count"),
    ("covarPop", "covarPop"),
    ("covarSamp", "covarSamp"),
    ("covar_pop", "covarPop"),
    ("covar_samp", "covarSamp"),
    ("every", "bool_and"),
    ("groupArray", "groupArray"),
    ("groupArrayInsertAt", "groupArrayInsertAt"),
    ("groupArrayIntersect", "groupArrayIntersect"),
    ("groupArrayLast", "groupArrayLast"),
    ("groupArraySample", "groupArraySample"),
    ("groupArraySorted", "groupArraySorted"),
    ("groupUniqArray", "groupUniqArray"),
    ("group_concat", "groupConcat"),
    ("groupConcat", "groupConcat"),
    ("json_agg", "json_agg"),
    ("json_object_agg", "json_object_agg"),
    ("kurtosis", "kurtosis"),
    ("kurtosis_pop", "kurtosis_pop"),
    ("max", "max"),
    ("median", "quantile"),
    ("medianDeterministic", "quantileDeterministic"),
    ("medianExactWeighted", "quantileExactWeighted"),
    ("medianTDigest", "quantileTDigest"),
    ("medianTDigestWeighted", "quantileTDigestWeighted"),
    ("medianTiming", "quantileTiming"),
    ("medianTimingWeighted", "quantileTimingWeighted"),
    ("min", "min"),
    ("mode", "mode"),
    ("percentile_cont", "percentile_cont"),
    ("percentile_disc", "percentile_disc"),
    ("product", "product"),
    ("quantile", "quantile"),
    ("quantileDeterministic", "quantileDeterministic"),
    ("quantileExact", "quantileExact"),
    ("quantileExactWeighted", "quantileExactWeighted"),
    ("quantileTDigest", "quantileTDigest"),
    ("quantileTDigestWeighted", "quantileTDigestWeighted"),
    ("quantileTiming", "quantileTiming"),
    ("quantileTimingWeighted", "quantileTimingWeighted"),
    ("quantiles", "quantiles"),
    ("quantilesDeterministic", "quantilesDeterministic"),
    ("quantilesExact", "quantilesExact"),
    ("quantilesExactWeighted", "quantilesExactWeighted"),
    ("quantilesTDigest", "quantilesTDigest"),
    ("quantilesTDigestWeighted", "quantilesTDigestWeighted"),
    ("quantilesTiming", "quantilesTiming"),
    ("quantilesTimingWeighted", "quantilesTimingWeighted"),
    ("regr_avgx", "regr_avgx"),
    ("regr_avgy", "regr_avgy"),
    ("regr_count", "regr_count"),
    ("regr_intercept", "regr_intercept"),
    ("regr_r2", "regr_r2"),
    ("regr_slope", "regr_slope"),
    ("regr_sxx", "regr_sxx"),
    ("regr_sxy", "regr_sxy"),
    ("regr_syy", "regr_syy"),
    ("retention", "retention"),
    ("sequence_count", "sequence_count"),
    ("sequence_match", "sequence_match"),
    ("sequence_next_node", "sequence_next_node"),
    ("skewness", "skewness"),
    ("stddev", "stddevSamp"),
    ("stddevPop", "stddevPop"),
    ("stddevSamp", "stddevSamp"),
    ("stddev_pop", "stddevPop"),
    ("stddev_samp", "stddevSamp"),
    ("string_agg", "groupConcat"),
    ("sum", "sum"),
    ("sumCount", "sumCount"),
    ("sumMapWithOverflow", "sumMapWithOverflow"),
    ("sumWithOverflow", "sumWithOverflow"),
    ("topK", "topK"),
    ("topKWeighted", "topKWeighted"),
    ("uniq", "uniq"),
    ("uniqCombined", "uniqCombined"),
    ("uniqCombined64", "uniqCombined64"),
    ("uniqExact", "uniqExact"),
    ("uniqHLL12", "uniqHLL12"),
    ("uniqTheta", "uniqTheta"),
    ("uniqUpTo", "uniqUpTo"),
    ("varPop", "varPop"),
    ("varSamp", "varSamp"),
    ("var_pop", "varPop"),
    ("var_samp", "varSamp"),
    ("variance", "varSamp"),
    ("window_funnel", "window_funnel"),
];

/**
 * The canonical spelling of the aggregate function `name`, which an `AggregateFunction`
 * or `SimpleAggregateFunction` type writes whatever spelling or alias named it, as
 * The engine does: so `AggregateFunction(SUM, UInt8)` and the state type `sumState`
 * gives are one type, and `AggregateFunction(string_agg, String)` is
 * `AggregateFunction(groupConcat, String)`. A name this engine has no aggregate for is
 * returned as written; the function registry refuses it where the type is used.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::canonical_aggregate_name;
 *
 * assert_eq!(canonical_aggregate_name("SUM"), "sum");
 * assert_eq!(canonical_aggregate_name("string_agg"), "groupConcat");
 * assert_eq!(canonical_aggregate_name("quantiles"), "quantiles");
 * ```
 */
pub fn canonical_aggregate_name(name: &str) -> &str {
    AGGREGATE_SPELLINGS
        .iter()
        .find(|(alias, _)| {
            if alias.bytes().any(|byte| byte.is_ascii_uppercase())
                || matches!(*alias, "any" | "median" | "quantile" | "quantiles" | "uniq")
            {
                *alias == name
            } else {
                alias.eq_ignore_ascii_case(name)
            }
        })
        .map_or(name, |(_, canonical)| canonical)
}

/** The functions whose state equals their result, the only ones `SimpleAggregateFunction` takes. */
pub(crate) const SIMPLE_AGGREGATE_FUNCTIONS: &[&str] = &[
    "any",
    "any_respect_nulls",
    "anyLast",
    "anyLast_respect_nulls",
    "min",
    "max",
    "sum",
    "sumWithOverflow",
    "groupBitAnd",
    "groupBitOr",
    "groupBitXor",
    "sumMap",
    "minMap",
    "maxMap",
    "groupArrayArray",
    "groupArrayLastArray",
    "groupUniqArrayArray",
    "groupUniqArrayArrayMap",
    "sumMappedArrays",
    "minMappedArrays",
    "maxMappedArrays",
    "bitmap_union_agg",
];

fn build_aggregate(family: Family, args: &[Arg], depth: usize) -> Result<DataType> {
    let simple = family == Family::SimpleAggregateFunction;
    let label = if simple {
        "SimpleAggregateFunction"
    } else {
        "AggregateFunction"
    };
    let (version, rest) = match args.first() {
        Some(Arg::Version(v)) if !simple => {
            let v = u32::try_from(*v)
                .map_err(|_| invalid("AggregateFunction state version is out of range"))?;
            // Keep explicit zero distinct from an omitted version: versioned aggregates
            // choose their own default only for the latter. Canonical printing omits zero.
            (Some(v), &args[1..])
        }
        _ => (None, args),
    };
    let Some(first) = rest.first() else {
        return Err(invalid(format!(
            "Data type {label} requires parameters: name of aggregate function and list of data types for arguments"
        )));
    };
    let (function, params) = match first {
        Arg::Function(name, params) => (canonical_aggregate_name(name), params),
        _ => {
            return Err(invalid(format!(
                "Aggregate function name for data type {label} must be passed as identifier (without quotes) or function"
            )));
        }
    };
    let params = params
        .iter()
        .map(|p| match p {
            Lit::UInt(v) => Ok(AggregateParam::UInt(*v)),
            Lit::Int(v) => Ok(AggregateParam::Int(*v)),
            Lit::Float(v) => Ok(AggregateParam::Float(*v)),
            Lit::Str(s) => Ok(AggregateParam::String(s.as_str().into())),
            Lit::Bool(v) => Ok(AggregateParam::Bool(*v)),
            Lit::Null => Ok(AggregateParam::Null),
        })
        .collect::<Result<Vec<_>>>()?;
    let arg_types = rest[1..]
        .iter()
        .map(|a| type_arg(a, label, depth))
        .collect::<Result<Vec<_>>>()?;
    let sig = Arc::new(AggregateSignature {
        version,
        function: function.into(),
        params: params.into(),
        args: arg_types.into(),
    });
    if simple {
        if sig.args.len() != 1 {
            return Err(invalid(format!(
                "SimpleAggregateFunction({function}, ...) must have exactly one argument type, its storage type"
            )));
        }
        if !SIMPLE_AGGREGATE_FUNCTIONS.contains(&function) {
            return Err(invalid(format!(
                "Unsupported aggregate function {function} for SimpleAggregateFunction, supported functions are {}",
                SIMPLE_AGGREGATE_FUNCTIONS.join(",")
            )));
        }
        return Ok(DataType::SimpleAggregateFunction(sig));
    }
    Ok(DataType::AggregateFunction(sig))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(text: &str) -> String {
        DataType::from_name(text)
            .map(|t| t.to_string())
            .unwrap_or_else(|e| format!("!{}", e.error_code().name()))
    }

    #[test]
    fn comments_whitespace_and_trailing_commas() {
        assert_eq!(name("Nullable( -- c\n Int8 /* x */ )"), "Nullable(Int8)");
        assert_eq!(name("Tuple(Int8, String,)"), "Tuple(Int8, String)");
        assert_eq!(name("Map(String, Int8,)"), "Map(String, Int8)");
        assert_eq!(name("Tuple(,)"), "!SYNTAX_ERROR");
        assert_eq!(name("Nullable(,)"), "!SYNTAX_ERROR");
        assert_eq!(name("FixedString(0x10)"), "FixedString(16)");
        assert_eq!(name("`Int8`"), "Int8");
        assert_eq!(name("`a b`"), "!SYNTAX_ERROR");
        assert_eq!(name("Int8 NULL"), "!SYNTAX_ERROR");
        assert_eq!(name("NULL"), "!SYNTAX_ERROR");
    }

    #[test]
    fn reference_case_rules_cover_composites_and_explicit_enums() {
        assert_eq!(name("array(int)"), "Array(Int32)");
        assert_eq!(name("map(String, array(int))"), "Map(String, Array(Int32))");
        assert_eq!(name("array(uint8)"), "!UNKNOWN_TYPE");
        assert_eq!(name("eNuM8('a' = 1)"), "Enum8('a' = 1)");
        assert_eq!(name("enum8('a')"), "!UNKNOWN_TYPE");
    }

    #[test]
    fn json_declarations_are_checked() {
        let error = |text: &str| DataType::from_name(text).unwrap_err().message().to_string();
        assert_eq!(
            name("JSON(SKIP REGEXP 'b', SKIP REGEXP 'a', SKIP REGEXP 'b')"),
            "JSON(SKIP REGEXP 'a', SKIP REGEXP 'b')"
        );
        assert_eq!(name("JSON(SKIP REGEXP 'a**')"), "!INVALID_TYPE_DEFINITION");
        assert_eq!(
            error("JSON(SKIP REGEXP 'a**')"),
            "Invalid regexp 'a**': a repetition operator repeats a repetition"
        );
        assert_eq!(
            error("JSON(`a.b` UInt8, SKIP a)"),
            "Path 'a.b' is specified with the data type ('UInt8') and matches the SKIP path prefix 'a'"
        );
        assert_eq!(name("JSON(ab UInt8, SKIP a)"), "JSON(ab UInt8, SKIP a)");
        for refused in [
            "BFloat16",
            "Array(BFloat16)",
            "Nothing",
            "IntervalDay",
            "QBit(Float32, 2)",
            "AggregateFunction(sum, UInt64)",
            "Map(UInt8, String)",
        ] {
            assert_eq!(
                name(&format!("JSON(a {refused})")),
                "!INVALID_TYPE_DEFINITION",
                "{refused}"
            );
        }
        assert_eq!(
            error("JSON(a Map(UInt8, String))"),
            "JSON serialization doesn't support the return type schema: Map(UInt8, String) with key type not String"
        );
        assert_eq!(
            name("JSON(a Map(LowCardinality(String), UInt8))"),
            "JSON(a Map(LowCardinality(String), UInt8))"
        );
        assert_eq!(
            name("JSON(a SimpleAggregateFunction(sum, UInt64))"),
            "JSON(a SimpleAggregateFunction(sum, UInt64))"
        );
    }

    #[test]
    fn enum_numbering() {
        assert_eq!(name("Enum8('a', 'b' = 2, 'c')"), "!INVALID_TYPE_DEFINITION");
        assert_eq!(name("Enum('a' = 32767, 'b')"), "!INVALID_TYPE_DEFINITION");
        assert_eq!(name("Enum('a' = -32768)"), "Enum16('a' = -32768)");
        assert_eq!(
            name("Enum8('a' = 18446744073709551615)"),
            "!INVALID_TYPE_DEFINITION"
        );
    }

    #[test]
    fn deep_nesting_is_bounded() {
        let deep = format!("{}Int8{}", "Array(".repeat(300), ")".repeat(300));
        assert_eq!(name(&deep), "!SQL_LIMIT_EXCEEDED");
        let ok = format!("{}Int8{}", "Array(".repeat(100), ")".repeat(100));
        assert_eq!(name(&ok), ok);
    }
}
