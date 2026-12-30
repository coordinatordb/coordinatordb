/*!
 * Native SQL tokenizer: numbers, quoted names, backslash escapes, brackets, and
 * the `::`, `.N`, `.:`, `.^` postfix forms.
 *
 * A [`Token`] carries only its kind and byte span. Unquoted identifiers and
 * keywords keep no owned text: the parser recovers their spelling by slicing the
 * original SQL with the span (preserving original case, allocating nothing).
 * Quoted identifiers, string literals and blobs carry their *decoded* payload,
 * because the decoded form differs from the raw source slice.
 */

use std::borrow::Cow;

use coordinator_types::{Error, ErrorCode, Result};

use crate::ast_expr::NumberValue;
use crate::keyword::Keyword;

/**
 * How an identifier was quoted. Both quotes make an identifier: a
 * double-quoted name is never a string.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteKind {
    /** `"name"`; a doubled `""` inside escapes one quote. */
    Double,
    /** `` `name` ``; a doubled backtick inside escapes one. */
    Backtick,
}

/** A lexical bind-parameter placeholder token. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParamToken {
    /** `?` anonymous placeholder, assigned 1-based positions `1..N` in source order by the parser. */
    Anonymous,
    /** `$1`, `$2`, ... 1-based positional placeholder. */
    Positional(u32),
    /** `:name` or `@name` named placeholder. */
    Named(String),
    /** `{name:Type}` typed named placeholder. */
    TypedNamed { name: String, type_name: String },
}

/** The lexical category of a token, with any decoded payload. */
#[derive(Debug, Clone, PartialEq)]
pub enum TokenKind {
    /**
     * An unsigned number: a decimal or `0x` integer that fits `u64` is
     * [`NumberValue::UInt64`], and a number with a fraction or an exponent, or an
     * integer beyond `u64`, is [`NumberValue::Float64`]. Right after a [`TokenKind::Dot`]
     * the number is only decimal digits, the position of a tuple element, so `t.1.2`
     * is two steps rather than the step `1.2`.
     */
    Number(NumberValue),
    /** `'...'` string literal, decoded (`''` collapsed to `'`). */
    Str(String),
    /** `x'..'` / `X'..'` blob literal, decoded to raw bytes. */
    Blob(Vec<u8>),
    /** Unquoted identifier; spelling is the source slice `[start, end)`. */
    Ident,
    /**
     * Quoted identifier, decoded (delimiter removed, doubled delimiter collapsed);
     * `quote` records which delimiter was used.
     */
    QuotedIdent { value: String, quote: QuoteKind },
    /** A keyword; original spelling is the source slice `[start, end)`. */
    Keyword(Keyword),
    /** A query bind parameter (`?`, `$1`, `:name`, `@name`, or `{name:Type}`). */
    Param(ParamToken),

    // Operators and punctuation.
    /** `+` */
    Plus,
    /** `-` */
    Minus,
    /** `->`, a higher-order lambda. */
    Arrow,
    /** `*` */
    Star,
    /** `**`, exponentiation. */
    DoubleStar,
    /** `/` */
    Slash,
    /** `//`, truncating integer division. */
    DoubleSlash,
    /** `%` */
    Percent,
    /** `||` */
    Concat,
    /** `&` */
    Amp,
    /** `|` */
    Pipe,
    /** `~` */
    Tilde,
    /** `<<` */
    Shl,
    /** `>>` */
    Shr,
    /** `=` or `==` */
    Eq,
    /** `!=` or `<>` */
    Ne,
    /** `<` */
    Lt,
    /** `<=` */
    LtEq,
    /** `<=>`: the engine's NULL-safe equality, `IS NOT DISTINCT FROM`. */
    NullSafeEq,
    /** `>` */
    Gt,
    /** `>=` */
    GtEq,
    /** `(` */
    LParen,
    /** `)` */
    RParen,
    /** `[` */
    LBracket,
    /** `]` */
    RBracket,
    /** `,` */
    Comma,
    /** `.` */
    Dot,
    /** `..`, the inclusive integer range separator in `FOR i IN 1..10 LOOP`. */
    DotDot,
    /** `::`, the cast operator. */
    DoubleColon,
    /** `:=`, the procedural assignment and default-value operator. */
    ColonEq,
    /** `:` right after a [`TokenKind::Dot`], as in the JSON typed path `j.a.:Int64`. */
    Colon,
    /** `^`: exponentiation in expressions, or JSON sub-object path `j.^a` after `.`. */
    Caret,
    /** `;` */
    Semicolon,
    /** End of input sentinel (always the final token). */
    Eof,
}

/** A lexical token: its kind and the byte range it spans in the source. */
#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    /** The token's category and decoded payload. */
    pub kind: TokenKind,
    /** Byte offset of the token's first byte in the source. */
    pub start: usize,
    /** Byte offset one past the token's last byte; equals `start` for [`TokenKind::Eof`]. */
    pub end: usize,
}

impl Token {
    /**
     * This token's raw source lexeme, `src[start..end]`: the text exactly as written,
     * with original case, quotes, and escapes.
     *
     * # Panics
     *
     * Panics if `src` is not the string this token came from and the span falls
     * outside it or off a UTF-8 character boundary.
     */
    pub fn text<'a>(&self, src: &'a str) -> &'a str {
        &src[self.start..self.end]
    }

    /**
     * The keyword this token is, if any. A quoted spelling (`"select"`) is a
     * [`TokenKind::QuotedIdent`], not a keyword.
     */
    pub fn keyword(&self) -> Option<Keyword> {
        match self.kind {
            TokenKind::Keyword(k) => Some(k),
            _ => None,
        }
    }
}

/**
 * Tokenize an entire SQL string into a token stream terminated by [`TokenKind::Eof`].
 *
 * Skips whitespace and both comment forms (`-- ...` to end of line, and C-style block
 * comments with an unterminated trailing block allowed). Each token
 * records its byte span in `sql`, so a caller can recover the written spelling with
 * [`Token::text`] and report byte offsets in errors.
 *
 * # Returns
 *
 * The tokens in source order. The last one is always [`TokenKind::Eof`], with an
 * empty span at `sql.len()`, so an empty input yields just that token.
 *
 * # Errors
 *
 * Returns the first lexical error:
 *
 * - `INCOMPLETE_INPUT` - input ends inside a string literal, a quoted identifier
 *   (`"`, `` ` ``), or a blob literal;
 * - `SYNTAX_ERROR` - invalid digits in a binary or hex literal; a number directly
 *   followed by an identifier character (`123abc`, `1_`, `0x`); or a character
 *   that starts no token (`#`).
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{tokenize, Keyword, TokenKind};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let sql = "SELECT Name FROM t -- trailing comment";
 * let tokens = tokenize(sql)?;
 * assert_eq!(tokens[0].kind, TokenKind::Keyword(Keyword::Select));
 * assert_eq!(tokens[1].kind, TokenKind::Ident);
 * assert_eq!(tokens[1].text(sql), "Name"); // spelling comes from the span
 * assert_eq!(tokens.len(), 5); // SELECT, Name, FROM, t, Eof
 * assert_eq!(tokens[4].kind, TokenKind::Eof);
 *
 * assert!(tokenize("SELECT 'unterminated").is_err());
 * # Ok(())
 * # }
 * ```
 */
pub fn tokenize(sql: &str) -> Result<Vec<Token>> {
    Lexer::new(sql).run()
}

/** Tokens accepted before a lexical error, for editors that must keep highlighting partial input. */
#[derive(Debug, Clone, PartialEq)]
pub struct LossyTokens {
    /** Complete tokens before the error, or all tokens including [`TokenKind::Eof`] on success. */
    pub tokens: Vec<Token>,
    /** Byte offset of the first invalid or incomplete token; `None` when tokenization succeeded. */
    pub error_start: Option<usize>,
}

/**
 * Tokenize as much of `sql` as possible without failing on incomplete editor input.
 * Trivia remains between token spans, just as with [`tokenize`].
 */
pub fn tokenize_lossy(sql: &str) -> LossyTokens {
    Lexer::new(sql).run_lossy()
}

/**
 * Find the first semicolon token without reading the remainder of the script.
 * `None` means the whole input is whitespace and comments. A leading semicolon is
 * returned to the parser so it can report an empty query rather than disappear.
 */
pub(crate) fn statement_prefix_len(sql: &str) -> Result<Option<usize>> {
    let mut lexer = Lexer::new(sql);
    let mut previous: Option<Token> = None;
    let mut block_depth: usize = 0;
    let mut case_depth: usize = 0;
    let mut paren_depth: usize = 0;
    // Track whether the statement header permits compound `BEGIN ... END` blocks (`DO`,
    // `CREATE [OR REPLACE] PROCEDURE`, or `CREATE [OR REPLACE] TRIGGER`). Ordinary queries
    // and DDL such as `SELECT begin FROM t; SELECT 2;` or `CREATE TABLE t (begin Int64);`
    // must not treat the non-reserved keyword `begin` as opening a compound block.
    let mut create_header_stage: u8 = 0;
    let mut allows_blocks = false;
    let mut allows_declare = false;
    let mut in_declare = false;
    let mut pending_end = false;
    loop {
        let token = lexer.next_token(previous.as_ref())?;
        if pending_end {
            pending_end = false;
            // `END IF`, `END LOOP`, `END WHILE`, `END FOR` close a nested control construct,
            // not a `BEGIN ... END` block.
            let is_control_end =
                matches!(token.kind, TokenKind::Keyword(Keyword::If | Keyword::For))
                    || (matches!(token.kind, TokenKind::Ident)
                        && (token.text(sql).eq_ignore_ascii_case("loop")
                            || token.text(sql).eq_ignore_ascii_case("while")));
            if !is_control_end {
                if case_depth > 0 {
                    case_depth -= 1;
                } else {
                    block_depth = block_depth.saturating_sub(1);
                }
            }
        }
        if previous.is_none() {
            match token.kind {
                TokenKind::Keyword(Keyword::Do) => {
                    allows_blocks = true;
                    allows_declare = true;
                }
                TokenKind::Keyword(Keyword::Create) => {
                    create_header_stage = 1;
                }
                _ => {}
            }
        } else if create_header_stage > 0 {
            create_header_stage = match (create_header_stage, &token.kind) {
                (1, TokenKind::Keyword(Keyword::Or)) => 2,
                (2, TokenKind::Keyword(Keyword::Replace)) => 3,
                (1 | 3, TokenKind::Ident) if token.text(sql).eq_ignore_ascii_case("procedure") => {
                    allows_blocks = true;
                    allows_declare = true;
                    0
                }
                (1 | 3, TokenKind::Keyword(Keyword::Trigger)) => {
                    allows_blocks = true;
                    0
                }
                _ => 0,
            };
        }
        match token.kind {
            TokenKind::Semicolon if block_depth == 0 && !in_declare => {
                return Ok(Some(token.end));
            }
            TokenKind::Eof if previous.is_none() => return Ok(None),
            TokenKind::Eof => return Ok(Some(sql.len())),
            TokenKind::LParen => {
                paren_depth += 1;
            }
            TokenKind::RParen => {
                paren_depth = paren_depth.saturating_sub(1);
            }
            TokenKind::Ident
                if allows_declare
                    && block_depth == 0
                    && paren_depth == 0
                    && token.text(sql).eq_ignore_ascii_case("declare") =>
            {
                in_declare = true;
            }
            TokenKind::Keyword(Keyword::Begin)
                if allows_blocks
                    && paren_depth == 0
                    && opens_compound_block(sql, block_depth, previous.as_ref()) =>
            {
                in_declare = false;
                block_depth += 1;
            }
            TokenKind::Keyword(Keyword::Case) if allows_blocks => {
                case_depth += 1;
            }
            TokenKind::Keyword(Keyword::End)
                if allows_blocks && (block_depth > 0 || case_depth > 0) =>
            {
                pending_end = true;
            }
            _ => {}
        }
        previous = Some(token);
    }
}

/**
 * Whether a `BEGIN` token inside a `DO` / `CREATE PROCEDURE` / `CREATE TRIGGER` statement
 * opens a compound `BEGIN ... END` block rather than appearing as a column or table name
 * (e.g. `ON begin` or `SELECT begin FROM t`).
 */
fn opens_compound_block(sql: &str, block_depth: usize, previous: Option<&Token>) -> bool {
    let Some(prev) = previous else {
        return false;
    };
    if block_depth == 0 {
        !matches!(
            prev.kind,
            TokenKind::Dot | TokenKind::Keyword(Keyword::On | Keyword::Trigger | Keyword::Exists)
        ) && !(matches!(prev.kind, TokenKind::Ident)
            && prev.text(sql).eq_ignore_ascii_case("procedure"))
    } else {
        matches!(
            prev.kind,
            TokenKind::Semicolon
                | TokenKind::Keyword(Keyword::Begin | Keyword::Then | Keyword::Else | Keyword::Do)
        ) || (matches!(prev.kind, TokenKind::Ident) && prev.text(sql).eq_ignore_ascii_case("loop"))
    }
}

pub(crate) type FormattedInsertPrefix = (usize, usize, String, usize, usize);

/**
 * Locate `INSERT ... FORMAT <identifier>` before raw payload reaches the SQL lexer.
 * Returns the SQL-prefix end, FORMAT start, format, data start, and script boundary.
 */
pub(crate) fn formatted_insert_prefix(sql: &str) -> Result<Option<FormattedInsertPrefix>> {
    let mut lexer = Lexer::new(sql);
    let mut previous: Option<Token> = None;
    let mut paren_depth: usize = 0;
    loop {
        let token = lexer.next_token(previous.as_ref())?;
        match &token.kind {
            TokenKind::Eof | TokenKind::Semicolon => return Ok(None),
            TokenKind::Keyword(Keyword::Insert) if previous.is_none() => {}
            TokenKind::LParen => {
                paren_depth += 1;
            }
            TokenKind::RParen => {
                paren_depth = paren_depth.saturating_sub(1);
            }
            TokenKind::Keyword(Keyword::Select | Keyword::With) if paren_depth == 0 => {
                return Ok(None);
            }
            TokenKind::Keyword(Keyword::Values) if paren_depth == 0 => {
                // `INSERT INTO t DEFAULT VALUES ...` is not a raw formatted payload.
                if matches!(
                    previous.as_ref().map(|t| &t.kind),
                    Some(TokenKind::Keyword(Keyword::Default))
                ) {
                    return Ok(None);
                }
                let consumed = statement_prefix_len(sql)?.unwrap_or(sql.len());
                // Parameterized `INSERT INTO t VALUES ($1, ?)` and SQL clauses such as
                // `ON CONFLICT`, `RETURNING`, or trailing `SETTINGS <ident> = ...` must go
                // through the SQL parser rather than the raw `sql_values` literal decoder.
                let payload_sql = &sql[token.end..consumed];
                let mut probe = Lexer::new(payload_sql);
                let mut probe_prev: Option<Token> = None;
                let mut needs_sql_parser = false;
                let mut paren_depth: usize = 0;
                let mut settings_stage: u8 = 0;
                while let Ok(tok) = probe.next_token(probe_prev.as_ref()) {
                    match tok.kind {
                        TokenKind::Eof | TokenKind::Semicolon => break,
                        TokenKind::Param(_)
                        | TokenKind::Keyword(Keyword::Returning | Keyword::On) => {
                            needs_sql_parser = true;
                            break;
                        }
                        TokenKind::LParen => {
                            paren_depth += 1;
                            settings_stage = 0;
                        }
                        TokenKind::RParen => {
                            paren_depth = paren_depth.saturating_sub(1);
                            settings_stage = 0;
                        }
                        TokenKind::Ident
                            if paren_depth == 0
                                && settings_stage == 0
                                && tok.text(payload_sql).eq_ignore_ascii_case("settings") =>
                        {
                            settings_stage = 1;
                        }
                        TokenKind::Ident | TokenKind::QuotedIdent { .. }
                            if paren_depth == 0 && settings_stage == 1 =>
                        {
                            settings_stage = 2;
                        }
                        TokenKind::Keyword(kw)
                            if paren_depth == 0
                                && settings_stage == 1
                                && kw.can_be_identifier() =>
                        {
                            settings_stage = 2;
                        }
                        TokenKind::Eq if paren_depth == 0 && settings_stage == 2 => {
                            needs_sql_parser = true;
                            break;
                        }
                        _ => {
                            settings_stage = 0;
                        }
                    }
                    probe_prev = Some(tok);
                }
                if needs_sql_parser {
                    return Ok(None);
                }
                let mut data_start = token.end;
                if data_start < sql.len() && is_space(sql.as_bytes()[data_start]) {
                    data_start += 1;
                }
                return Ok(Some((
                    token.end,
                    token.start,
                    "sql_values".to_owned(),
                    data_start,
                    consumed,
                )));
            }
            TokenKind::Ident
                if paren_depth == 0
                    && token.text(sql).eq_ignore_ascii_case("format")
                    && !matches!(
                        previous.as_ref().map(|t| &t.kind),
                        Some(
                            TokenKind::Keyword(
                                Keyword::Insert | Keyword::Into | Keyword::Table | Keyword::As
                            ) | TokenKind::Dot
                        )
                    ) =>
            {
                let format_start = token.start;
                let name = lexer.next_token(previous.as_ref())?;
                if !matches!(name.kind, TokenKind::Ident | TokenKind::Keyword(_)) {
                    return Ok(None);
                }
                let statement_end = name.end;
                let mut data_start = statement_end;
                if data_start < sql.len() && sql.as_bytes()[data_start] == b';' {
                    return Err(Error::new(
                        ErrorCode::SyntaxError,
                        "excessive `;` before INSERT data",
                    ));
                }
                if data_start < sql.len() {
                    if !is_space(sql.as_bytes()[data_start]) {
                        return Err(Error::new(
                            ErrorCode::SyntaxError,
                            "expected whitespace before INSERT data",
                        ));
                    }
                    data_start += 1;
                    if data_start < sql.len()
                        && sql.as_bytes()[data_start - 1] == b'\r'
                        && sql.as_bytes()[data_start] == b'\n'
                    {
                        data_start += 1;
                    }
                }
                let consumed = inline_data_end(sql, data_start);
                return Ok(Some((
                    statement_end,
                    format_start,
                    name.text(sql).to_owned(),
                    data_start,
                    consumed,
                )));
            }
            _ if previous.is_none() => return Ok(None),
            _ => {}
        }
        previous = Some(token);
    }
}

/** Find the empty line ending inline non-VALUES data, in either LF or CRLF form. */
fn inline_data_end(sql: &str, start: usize) -> usize {
    let bytes = sql.as_bytes();
    let mut index = start;
    while index + 1 < bytes.len() {
        if bytes[index] == b'\n' && bytes[index + 1] == b'\n' {
            return index + 2;
        }
        if index + 3 < bytes.len() && bytes[index..index + 4] == *b"\r\n\r\n" {
            return index + 4;
        }
        if index + 2 < bytes.len() && bytes[index..index + 3] == *b"\n\r\n" {
            return index + 3;
        }
        index += 1;
    }
    sql.len()
}

/** Skip a malformed statement through its next lexical semicolon, or to EOF. */
pub fn statement_recovery_offset(sql: &str) -> usize {
    let mut lexer = Lexer::new(sql);
    let mut previous: Option<Token> = None;
    loop {
        match lexer.next_token(previous.as_ref()) {
            Ok(Token {
                kind: TokenKind::Semicolon,
                end,
                ..
            }) => return end,
            Ok(Token {
                kind: TokenKind::Eof,
                ..
            }) => return sql.len(),
            Ok(token) => previous = Some(token),
            Err(_) if lexer.pos < sql.len() => {
                lexer.pos += 1;
                while lexer.pos < sql.len() && !sql.is_char_boundary(lexer.pos) {
                    lexer.pos += 1;
                }
                previous = None;
            }
            Err(_) => return sql.len(),
        }
    }
}

/**
 * Cursor state for one [`tokenize`] call. Scanning dispatches on single bytes; the
 * `&str` view is kept for slicing spellings and decoding multi-byte characters.
 */
struct Lexer<'a> {
    /** The SQL being tokenized. */
    src: &'a str,
    /** `src` as bytes. */
    bytes: &'a [u8],
    /**
     * Byte offset of the next unread byte. Between tokens it is always on a UTF-8
     * character boundary.
     */
    pos: usize,
    /** Byte offset of the token being scanned, retained if its scanner fails. */
    token_start: usize,
}

/** Whitespace between tokens: space, tab, LF, CR, and form feed. */
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0c)
}

/**
 * A byte that may *start* an unquoted identifier: ASCII letter, `_`, `$`, or
 * any non-ASCII byte.
 *
 * Public so that tools working on SQL text (such as completion in an interactive
 * client) find word boundaries and decide on quoting by the tokenizer's own rule.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::is_ident_start;
 *
 * assert!(is_ident_start(b'u') && is_ident_start(b'_') && is_ident_start(0xC3));
 * assert!(is_ident_start(b'$') && !is_ident_start(b'1'));
 * ```
 */
pub fn is_ident_start(b: u8) -> bool {
    b == b'_' || b == b'$' || b.is_ascii_alphabetic() || b >= 0x80
}

/**
 * A byte that may *continue* an unquoted identifier: [`is_ident_start`] plus ASCII
 * digits and `$`.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::is_ident_continue;
 *
 * assert!("user_id$2".bytes().all(is_ident_continue));
 * assert!(!is_ident_continue(b' ') && !is_ident_continue(b'.'));
 * ```
 */
pub fn is_ident_continue(b: u8) -> bool {
    is_ident_start(b) || b.is_ascii_digit() || b == b'$'
}

/**
 * Drop the readability `_` separators from a numeric literal before it is parsed.
 * Borrows the common no-underscore case so the hot path stays allocation-free.
 */
fn strip_underscores(s: &str) -> std::borrow::Cow<'_, str> {
    if s.as_bytes().contains(&b'_') {
        std::borrow::Cow::Owned(s.chars().filter(|&c| c != '_').collect())
    } else {
        std::borrow::Cow::Borrowed(s)
    }
}

/**
 * Unrecorded lexical error used inside [`Lexer`] so [`tokenize_lossy`] (used by secret
 * redaction and editor highlighting) never pollutes global `system.errors` telemetry when
 * scanning non-SQL prose or partial input. Converted into [`Error`] only on strict paths.
 */
struct LexError {
    code: ErrorCode,
    msg: Cow<'static, str>,
}

type LexResult<T> = std::result::Result<T, LexError>;

impl From<LexError> for Error {
    fn from(err: LexError) -> Self {
        Error::new(err.code, err.msg)
    }
}

impl<'a> Lexer<'a> {
    /** A lexer positioned at the start of `src`. */
    fn new(src: &'a str) -> Self {
        Lexer {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            token_start: 0,
        }
    }

    /** The byte at the cursor, or `None` at end of input. */
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    /** The byte `off` bytes past the cursor, or `None` past end of input. */
    fn peek_at(&self, off: usize) -> Option<u8> {
        self.bytes.get(self.pos + off).copied()
    }

    /**
     * Fail with a lexical error. Each call site names the code, because only it knows
     * the cause: input that ends inside a token is `INCOMPLETE_INPUT` (a client may
     * read more lines), a malformed token is `SYNTAX_ERROR`.
     *
     * # Errors
     *
     * Always returns an error with `code` carrying `msg`.
     */
    fn err<T>(&self, code: ErrorCode, msg: impl Into<Cow<'static, str>>) -> LexResult<T> {
        Err(LexError {
            code,
            msg: msg.into(),
        })
    }

    /**
     * Scan the whole input: one token per lexeme, then the final [`TokenKind::Eof`].
     *
     * # Errors
     *
     * Returns the first error a token scanner reports (see [`tokenize`]).
     */
    fn run(mut self) -> Result<Vec<Token>> {
        let mut out = Vec::new();
        loop {
            let token = self.next_token(out.last())?;
            let done = token.kind == TokenKind::Eof;
            out.push(token);
            if done {
                return Ok(out);
            }
        }
    }

    /** Keep every complete token before the first scanner failure. */
    fn run_lossy(mut self) -> LossyTokens {
        let mut tokens = Vec::new();
        loop {
            match self.next_token(tokens.last()) {
                Ok(token) => {
                    let done = token.kind == TokenKind::Eof;
                    tokens.push(token);
                    if done {
                        return LossyTokens {
                            tokens,
                            error_start: None,
                        };
                    }
                }
                Err(_) => {
                    return LossyTokens {
                        tokens,
                        error_start: Some(self.token_start),
                    };
                }
            }
        }
    }

    /** Read one token, leaving trailing whitespace and comments for the next call. */
    fn next_token(&mut self, previous: Option<&Token>) -> LexResult<Token> {
        self.skip_trivia()?;
        let start = self.pos;
        self.token_start = start;
        let Some(b) = self.peek() else {
            return Ok(Token {
                kind: TokenKind::Eof,
                start,
                end: start,
            });
        };
        let kind = self.next_kind(b, previous)?;
        Ok(Token {
            kind,
            start,
            end: self.pos,
        })
    }

    /**
     * Skip whitespace and the engine comments. Block comments nest; an unterminated
     * trailing block remains trivia, which the console distinguishes from a complete
     * statement when it needs more interactive input.
     */
    fn skip_trivia(&mut self) -> LexResult<()> {
        loop {
            match self.peek() {
                Some(b) if is_space(b) => self.pos += 1,
                Some(b'-' | b'#')
                    if matches!(
                        (self.peek(), self.peek_at(1)),
                        (Some(b'-'), Some(b'-')) | (Some(b'#'), Some(b'!' | b' '))
                    ) =>
                {
                    self.pos += 2;
                    while let Some(b) = self.peek() {
                        self.pos += 1;
                        if b == b'\n' {
                            break;
                        }
                    }
                }
                Some(b'/') if self.peek_at(1) == Some(b'*') => {
                    self.pos += 2;
                    let mut depth = 1usize;
                    while depth != 0 {
                        match (self.peek(), self.peek_at(1)) {
                            (Some(b'/'), Some(b'*')) => {
                                self.pos += 2;
                                depth += 1;
                            }
                            (Some(b'*'), Some(b'/')) => {
                                self.pos += 2;
                                depth -= 1;
                            }
                            (Some(_), _) => self.pos += 1,
                            (None, _) => break,
                        }
                    }
                }
                _ => return Ok(()),
            }
        }
    }

    /**
     * Scan one token whose first byte is `b` (the byte at the cursor) and leave the
     * cursor just past it; `prev` is the token before it. `x'`/`X'` is tested before
     * the identifier rule so a blob literal is not read as the identifier `x`
     * followed by a string.
     *
     * The previous token decides three readings:
     *
     * - `.` before a digit is a [`TokenKind::Dot`] after a name, a `)`, a `]`, or a
     *   number (`t.1`, `f(x).2`, `t.1.2`), and starts a number such as `.5` elsewhere.
     *   A keyword counts as a name only when the dot touches it (`key.1`), because a
     *   keyword such as `LIKE` also ends right before an operand (`LIKE .5`).
     * - A number right after a [`TokenKind::Dot`] is decimal digits only.
     * - `:` right after a [`TokenKind::Dot`] is a [`TokenKind::Colon`] (`j.a.:Int64`);
     *   elsewhere `:name` is a bind parameter.
     *
     * # Errors
     *
     * Returns the error of the scanner it dispatches to.
     */
    fn next_kind(&mut self, b: u8, prev: Option<&Token>) -> LexResult<TokenKind> {
        let after_dot = prev.is_some_and(|t| t.kind == TokenKind::Dot);
        match b {
            b'\'' => self.string_literal(),
            b'"' => self.quoted_ident(b'"', QuoteKind::Double),
            b'`' => self.quoted_ident(b'`', QuoteKind::Backtick),
            b'$' if self.heredoc_tag_len().is_some() => self.heredoc(),
            b'$' if self.positional_param_len().is_some() => self.positional_param(),
            b':' if self.peek_at(1) == Some(b':') => {
                self.pos += 2;
                Ok(TokenKind::DoubleColon)
            }
            b':' if self.peek_at(1) == Some(b'=') => {
                self.pos += 2;
                Ok(TokenKind::ColonEq)
            }
            b':' if after_dot => {
                self.pos += 1;
                Ok(TokenKind::Colon)
            }
            b'?' => {
                self.pos += 1;
                Ok(TokenKind::Param(ParamToken::Anonymous))
            }
            b':' | b'@' => self.named_param(),
            b'{' => self.typed_named_param(),
            b'0'..=b'9' if after_dot => self.element_position(),
            b'0'..=b'9' => self.number(),
            b'.' if self.peek_at(1).is_some_and(|c| c.is_ascii_digit())
                && !self.dot_follows_operand(prev) =>
            {
                self.number()
            }
            _ if (b == b'x' || b == b'X' || b == b'b' || b == b'B')
                && self.peek_at(1) == Some(b'\'') =>
            {
                self.blob_literal()
            }
            _ if is_ident_start(b) => Ok(self.ident_or_keyword()),
            _ => self.operator(b),
        }
    }

    /**
     * Whether a `.` at the cursor follows an operand, so that `.5` is a step to the
     * element 5 rather than the number 0.5 (see [`Lexer::next_kind`]).
     */
    fn dot_follows_operand(&self, prev: Option<&Token>) -> bool {
        match prev.map(|t| (&t.kind, t.end)) {
            Some((
                TokenKind::Ident
                | TokenKind::QuotedIdent { .. }
                | TokenKind::Param(_)
                | TokenKind::RParen
                | TokenKind::RBracket
                | TokenKind::Number(_),
                _,
            )) => true,
            Some((TokenKind::Keyword(kw), end)) => kw.can_be_identifier() && end == self.pos,
            _ => false,
        }
    }

    /** Length of a `$tag$` or `$$` heredoc tag at the cursor, excluding dollars. */
    fn heredoc_tag_len(&self) -> Option<usize> {
        if self.peek() != Some(b'$') {
            return None;
        }
        let mut end = self.pos + 1;
        while self
            .bytes
            .get(end)
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
        {
            end += 1;
        }
        (self.bytes.get(end) == Some(&b'$')).then_some(end - self.pos - 1)
    }

    /**
     * Digit count of a `$1`, `$2`, ... positional parameter at the cursor, or `None`
     * when `$` introduces a heredoc (`$tag$...$tag$`) or an identifier (`$abc`).
     */
    fn positional_param_len(&self) -> Option<usize> {
        if self.peek() != Some(b'$') {
            return None;
        }
        let mut end = self.pos + 1;
        while self.bytes.get(end).is_some_and(u8::is_ascii_digit) {
            end += 1;
        }
        if end == self.pos + 1 {
            return None;
        }
        // Only a positional parameter if not immediately followed by another identifier character.
        if self.bytes.get(end).is_some_and(|&b| is_ident_continue(b)) {
            return None;
        }
        Some(end - self.pos - 1)
    }

    /** Scan `$1`, `$2`, ... into [`TokenKind::Param`] with a 1-based `u32` index. */
    fn positional_param(&mut self) -> LexResult<TokenKind> {
        let len = self
            .positional_param_len()
            .expect("positional param dispatch checked digits");
        let digits = &self.src[self.pos + 1..self.pos + 1 + len];
        let index: u32 = digits.parse().map_err(|_| LexError {
            code: ErrorCode::SyntaxError,
            msg: format!("positional query parameter ${digits} index is out of range").into(),
        })?;
        if index == 0 {
            return self.err(
                ErrorCode::SyntaxError,
                "positional query parameter index must be >= 1 ($0 is not valid)",
            );
        }
        self.pos += 1 + len;
        Ok(TokenKind::Param(ParamToken::Positional(index)))
    }

    /** Scan `:name` or `@name` into [`TokenKind::Param`]. */
    fn named_param(&mut self) -> LexResult<TokenKind> {
        let sigil = self.peek().expect("named param starts with ':' or '@'") as char;
        let start = self.pos + 1;
        if !self
            .bytes
            .get(start)
            .is_some_and(|&b| is_ident_start(b) && b != b'$')
        {
            return self.err(
                ErrorCode::SyntaxError,
                format!("expected parameter name after '{sigil}'"),
            );
        }
        let mut end = start;
        while self
            .bytes
            .get(end)
            .is_some_and(|&b| is_ident_continue(b) && b != b'$')
        {
            end += 1;
        }
        let name = self.src[start..end].to_owned();
        self.pos = end;
        Ok(TokenKind::Param(ParamToken::Named(name)))
    }

    /** Scan `{name:Type}` into [`TokenKind::Param`], handling nested type arguments. */
    fn typed_named_param(&mut self) -> LexResult<TokenKind> {
        self.pos += 1; // consume '{'
        while matches!(self.peek(), Some(b' ' | b'\t')) {
            self.pos += 1;
        }
        let name_start = self.pos;
        match self.peek() {
            None => {
                return self.err(
                    ErrorCode::IncompleteInput,
                    "unterminated typed query parameter",
                );
            }
            Some(b) if is_ident_start(b) && b != b'$' => {
                while self
                    .peek()
                    .is_some_and(|b| is_ident_continue(b) && b != b'$')
                {
                    self.pos += 1;
                }
            }
            Some(_) => {
                return self.err(ErrorCode::SyntaxError, "expected parameter name after '{'");
            }
        }
        let name = self.src[name_start..self.pos].to_owned();
        while matches!(self.peek(), Some(b' ' | b'\t')) {
            self.pos += 1;
        }
        match self.peek() {
            None => {
                return self.err(
                    ErrorCode::IncompleteInput,
                    "unterminated typed query parameter",
                );
            }
            Some(b':') => self.pos += 1,
            Some(_) => {
                return self.err(
                    ErrorCode::SyntaxError,
                    "expected ':' after parameter name in '{name:Type}'",
                );
            }
        }
        let type_start = self.pos;
        let mut paren_depth: usize = 0;
        let mut in_quote = false;
        let type_end = loop {
            match self.peek() {
                None => {
                    return self.err(
                        ErrorCode::IncompleteInput,
                        "unterminated typed query parameter",
                    );
                }
                Some(b'\\') if in_quote => {
                    self.pos += 1;
                    if self.peek().is_none() {
                        return self.err(
                            ErrorCode::IncompleteInput,
                            "unterminated typed query parameter",
                        );
                    }
                    self.pos += 1;
                }
                Some(b'\'') if in_quote => {
                    self.pos += 1;
                    if self.peek() == Some(b'\'') {
                        self.pos += 1;
                    } else {
                        in_quote = false;
                    }
                }
                Some(_) if in_quote => self.pos += 1,
                Some(b'\'') => {
                    in_quote = true;
                    self.pos += 1;
                }
                Some(b'(') => {
                    paren_depth += 1;
                    self.pos += 1;
                }
                Some(b')') => {
                    paren_depth = paren_depth.saturating_sub(1);
                    self.pos += 1;
                }
                Some(b'}') if paren_depth == 0 => {
                    let end = self.pos;
                    self.pos += 1;
                    break end;
                }
                Some(_) => self.pos += 1,
            }
        };
        let type_name = self.src[type_start..type_end].trim().to_owned();
        if type_name.is_empty() {
            return self.err(
                ErrorCode::SyntaxError,
                "empty type name in typed query parameter",
            );
        }
        Ok(TokenKind::Param(ParamToken::TypedNamed { name, type_name }))
    }

    /** Read `$tag$...$tag$` as a string without interpreting escapes or semicolons. */
    fn heredoc(&mut self) -> LexResult<TokenKind> {
        let tag_len = self
            .heredoc_tag_len()
            .expect("heredoc dispatch checked the tag");
        let marker_len = tag_len + 2;
        let tag_start = self.pos + 1;
        self.pos += marker_len;
        let content_start = self.pos;
        let mut search = self.pos;
        while search + marker_len <= self.bytes.len() {
            if self.bytes[search] == b'$'
                && self.bytes[search + 1..search + 1 + tag_len]
                    == self.bytes[tag_start..tag_start + tag_len]
                && self.bytes[search + 1 + tag_len] == b'$'
            {
                let text = self.src[content_start..search].to_owned();
                self.pos = search + marker_len;
                return Ok(TokenKind::Str(text));
            }
            search += 1;
        }
        self.err(ErrorCode::IncompleteInput, "unterminated heredoc")
    }

    /**
     * `'...'` string literal with `''` escape, decoded into a [`TokenKind::Str`].
     *
     * # Errors
     *
     * Returns `INCOMPLETE_INPUT` if input ends before the closing quote.
     */
    fn string_literal(&mut self) -> LexResult<TokenKind> {
        self.pos += 1;
        let mut bytes = Vec::new();
        loop {
            match self.peek() {
                None => return self.err(ErrorCode::IncompleteInput, "unterminated string literal"),
                Some(b'\'') => {
                    self.pos += 1;
                    if self.peek() == Some(b'\'') {
                        bytes.push(b'\'');
                        self.pos += 1;
                    } else {
                        return Ok(match String::from_utf8(bytes) {
                            Ok(text) => TokenKind::Str(text),
                            Err(error) => TokenKind::Blob(error.into_bytes()),
                        });
                    }
                }
                Some(b'\\') => self.escaped_byte(&mut bytes)?,
                Some(byte) => {
                    bytes.push(byte);
                    self.pos += 1;
                }
            }
        }
    }

    /** Decode one backslash escape; unknown escapes retain their backslash. */
    fn escaped_byte(&mut self, out: &mut Vec<u8>) -> LexResult<()> {
        self.pos += 1;
        let Some(byte) = self.peek() else {
            return self.err(ErrorCode::IncompleteInput, "unterminated escape");
        };
        self.pos += 1;
        let decoded = match byte {
            b'a' => 7,
            b'b' => 8,
            b'e' => 27,
            b'f' => 12,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'v' => 11,
            b'0' => 0,
            b'\'' | b'"' | b'`' | b'\\' | b'/' | b'=' => byte,
            b'x' if self.peek().is_some_and(|b| b.is_ascii_hexdigit())
                && self.peek_at(1).is_some_and(|b| b.is_ascii_hexdigit()) =>
            {
                let value = hex_val(self.bytes[self.pos]) * 16 + hex_val(self.bytes[self.pos + 1]);
                self.pos += 2;
                value
            }
            _ => {
                out.push(b'\\');
                byte
            }
        };
        out.push(decoded);
        Ok(())
    }

    /** Quoted identifiers share string escapes; their decoded bytes must be UTF-8. */
    fn quoted_ident(&mut self, delim: u8, quote: QuoteKind) -> LexResult<TokenKind> {
        self.pos += 1;
        let mut bytes = Vec::new();
        loop {
            match self.peek() {
                None => {
                    return self.err(ErrorCode::IncompleteInput, "unterminated quoted identifier");
                }
                Some(byte) if byte == delim => {
                    self.pos += 1;
                    if self.peek() == Some(delim) {
                        bytes.push(delim);
                        self.pos += 1;
                    } else {
                        let value = String::from_utf8(bytes).map_err(|_| LexError {
                            code: ErrorCode::SyntaxError,
                            msg: Cow::Borrowed("Identifier is not valid UTF-8"),
                        })?;
                        return Ok(TokenKind::QuotedIdent { value, quote });
                    }
                }
                Some(b'\\') => self.escaped_byte(&mut bytes)?,
                Some(byte) => {
                    bytes.push(byte);
                    self.pos += 1;
                }
            }
        }
    }

    /**
     * `x'..'` / `X'..'` blob literal — an even number of hex digits.
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` if a non-hex character appears before the closing quote or
     * the digit count is odd, and `INCOMPLETE_INPUT` if the closing quote is missing.
     */
    fn blob_literal(&mut self) -> LexResult<TokenKind> {
        let binary = matches!(self.peek(), Some(b'b' | b'B'));
        self.pos += 2;
        let start = self.pos;
        while let Some(byte) = self.peek() {
            if byte == b'\'' {
                break;
            }
            if if binary {
                !matches!(byte, b'0' | b'1')
            } else {
                !byte.is_ascii_hexdigit()
            } {
                return self.err(ErrorCode::SyntaxError, "Invalid digit in byte literal");
            }
            self.pos += 1;
        }
        if self.peek() != Some(b'\'') {
            return self.err(ErrorCode::IncompleteInput, "Unterminated byte literal");
        }
        let digits = &self.bytes[start..self.pos];
        self.pos += 1;
        let per_byte = if binary { 8 } else { 2 };
        let mut out = Vec::with_capacity(digits.len().div_ceil(per_byte));
        let mut width = digits.len() % per_byte;
        if width == 0 {
            width = per_byte;
        }
        let mut at = 0;
        while at < digits.len() {
            let mut value = 0;
            for &digit in &digits[at..at + width] {
                value = if binary {
                    value * 2 + (digit - b'0')
                } else {
                    value * 16 + hex_val(digit)
                };
            }
            out.push(value);
            at += width;
            width = per_byte;
        }
        Ok(TokenKind::Blob(out))
    }

    /**
     * A numeric literal: a decimal integer, a `0x` hex integer, or a real with a
     * fraction and/or an exponent, as an unsigned [`TokenKind::Number`]. An integer
     * beyond `u64` is the nearest `Float64`.
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` if an identifier character directly follows the number
     * (`123abc`, `1_`, `0x` with no hex digit).
     */
    fn number(&mut self) -> LexResult<TokenKind> {
        let start = self.pos;

        // Hex integer: 0x / 0X followed by at least one hex digit.
        if self.peek() == Some(b'0')
            && matches!(self.peek_at(1), Some(b'x') | Some(b'X'))
            && self.peek_at(2).is_some_and(|c| c.is_ascii_hexdigit())
        {
            self.pos += 2;
            let digits_start = self.pos;
            // A single `_` between two hex digits is a readability separator, stripped
            // before parsing; in `0x1_` and `0x1__2` the `_` is
            // left to be rejected as a trailing ident char. (`0x_1` never reaches this
            // branch: its third byte is not a hex digit, so it fails on the `x`.)
            self.consume_digit_run(u8::is_ascii_hexdigit);
            self.reject_trailing_ident_char()?;
            let digits = strip_underscores(&self.src[digits_start..self.pos]);
            let value = match u64::from_str_radix(&digits, 16) {
                Ok(v) => NumberValue::UInt64(v),
                Err(_) => NumberValue::Float64(hex_to_f64(&digits)),
            };
            return Ok(TokenKind::Number(value));
        }

        // A single `_` between two decimal digits is a readability separator. It is
        // only consumed when both neighbours are digits, so it never
        // crosses a `.`/`e` boundary (`1_.0`, `1e_1` stay invalid) and is stripped
        // before the value is parsed.
        let mut is_real = false;
        self.consume_digit_run(u8::is_ascii_digit);
        if self.peek() == Some(b'.') && self.peek_at(1) != Some(b'.') {
            is_real = true;
            self.pos += 1;
            self.consume_digit_run(u8::is_ascii_digit);
        }
        if matches!(self.peek(), Some(b'e') | Some(b'E')) {
            // Only an exponent if a sign/digit follows; otherwise `e` starts an ident.
            let after = self.peek_at(1);
            let exp_ok = match after {
                Some(b'+') | Some(b'-') => self.peek_at(2).is_some_and(|c| c.is_ascii_digit()),
                Some(c) => c.is_ascii_digit(),
                None => false,
            };
            if exp_ok {
                is_real = true;
                self.pos += 1; // e
                if matches!(self.peek(), Some(b'+') | Some(b'-')) {
                    self.pos += 1;
                }
                self.consume_digit_run(u8::is_ascii_digit);
            }
        }

        self.reject_trailing_ident_char()?;
        let raw = &self.src[start..self.pos];
        let text = strip_underscores(raw);
        if !is_real && let Ok(v) = text.parse::<u64>() {
            return Ok(TokenKind::Number(NumberValue::UInt64(v)));
        }
        // A real, or an integer too large for u64: the engine reads it as a Float64.
        let v: f64 = text.parse().map_err(|_| LexError {
            code: ErrorCode::SyntaxError,
            msg: format!("malformed number: {raw}").into(),
        })?;
        Ok(TokenKind::Number(NumberValue::Float64(v)))
    }

    /**
     * The decimal digits of a tuple element's position right after a `.` (`t.1.2`): an
     * integer, never a fraction, so the next `.` is the next step.
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` if an identifier character directly follows the digits
     * (`t.1e1`, `t.0x1`).
     */
    fn element_position(&mut self) -> LexResult<TokenKind> {
        let start = self.pos;
        self.consume_digit_run(u8::is_ascii_digit);
        self.reject_trailing_ident_char()?;
        let text = strip_underscores(&self.src[start..self.pos]);
        Ok(TokenKind::Number(match text.parse::<u64>() {
            Ok(v) => NumberValue::UInt64(v),
            Err(_) => NumberValue::Float64(text.parse().unwrap_or(f64::INFINITY)),
        }))
    }

    /**
     * Consume a run of digits (per `is_digit`) with optional single `_` separators,
     * each of which must sit BETWEEN two digits. An `_` is only stepped over when the
     * following byte is itself a digit, and it is only reached after a digit has been
     * consumed — so `1_2` advances past all three, while `1_`, `1__2`, and a leading
     * `_` leave the `_` in place (to be rejected as a stray token).
     */
    fn consume_digit_run(&mut self, is_digit: fn(&u8) -> bool) {
        while self.peek().is_some_and(|c| is_digit(&c)) {
            self.pos += 1;
            if self.peek() == Some(b'_') && self.peek_at(1).is_some_and(|c| is_digit(&c)) {
                self.pos += 1;
            }
        }
    }

    /**
     * After a numeric literal, an identifier character with no separating space is
     * an invalid numeric literal (for example, `123abc`).
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` if the byte at the cursor can start an identifier.
     */
    fn reject_trailing_ident_char(&mut self) -> LexResult<()> {
        if self.peek().is_some_and(is_ident_start) {
            return self.err(
                ErrorCode::SyntaxError,
                "unrecognized token: number followed by identifier character",
            );
        }
        Ok(())
    }

    /**
     * Scan an unquoted identifier and classify it: [`TokenKind::Keyword`] if its
     * spelling (any case) is a keyword, else [`TokenKind::Ident`]. Neither carries
     * text; the parser slices the span.
     */
    fn ident_or_keyword(&mut self) -> TokenKind {
        let start = self.pos;
        while self.peek().is_some_and(is_ident_continue) {
            self.pos += 1;
        }
        let text = &self.src[start..self.pos];
        match Keyword::lookup(text) {
            Some(kw) => TokenKind::Keyword(kw),
            None => TokenKind::Ident,
        }
    }

    /**
     * Scan an operator or punctuation token whose first byte is `b`, taking the
     * longest match (`->>` before `->` before `-`).
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` for `!` not followed by `=`, and for any byte that
     * starts no token.
     */
    fn operator(&mut self, b: u8) -> LexResult<TokenKind> {
        let two = self.peek_at(1);
        let kind = match b {
            b'+' => {
                self.pos += 1;
                TokenKind::Plus
            }
            b'-' => {
                if two == Some(b'>') {
                    self.pos += 2;
                    TokenKind::Arrow
                } else {
                    self.pos += 1;
                    TokenKind::Minus
                }
            }
            b'*' => {
                if two == Some(b'*') {
                    self.pos += 2;
                    TokenKind::DoubleStar
                } else {
                    self.pos += 1;
                    TokenKind::Star
                }
            }
            b'/' => {
                if two == Some(b'/') {
                    self.pos += 2;
                    TokenKind::DoubleSlash
                } else {
                    self.pos += 1;
                    TokenKind::Slash
                }
            }
            b'%' => {
                self.pos += 1;
                TokenKind::Percent
            }
            b'|' if two == Some(b'|') => {
                self.pos += 2;
                TokenKind::Concat
            }
            b'|' => {
                self.pos += 1;
                TokenKind::Pipe
            }
            b'&' => {
                self.pos += 1;
                TokenKind::Amp
            }
            b'~' => {
                self.pos += 1;
                TokenKind::Tilde
            }
            b'<' => match two {
                Some(b'<') => {
                    self.pos += 2;
                    TokenKind::Shl
                }
                Some(b'=') if self.peek_at(2) == Some(b'>') => {
                    self.pos += 3;
                    TokenKind::NullSafeEq
                }
                Some(b'=') => {
                    self.pos += 2;
                    TokenKind::LtEq
                }
                Some(b'>') => {
                    self.pos += 2;
                    TokenKind::Ne
                }
                _ => {
                    self.pos += 1;
                    TokenKind::Lt
                }
            },
            b'>' => match two {
                Some(b'>') => {
                    self.pos += 2;
                    TokenKind::Shr
                }
                Some(b'=') => {
                    self.pos += 2;
                    TokenKind::GtEq
                }
                _ => {
                    self.pos += 1;
                    TokenKind::Gt
                }
            },
            b'=' => {
                if two == Some(b'=') {
                    self.pos += 2;
                } else {
                    self.pos += 1;
                }
                TokenKind::Eq
            }
            b'!' => {
                if two == Some(b'=') {
                    self.pos += 2;
                    TokenKind::Ne
                } else {
                    return self.err(
                        ErrorCode::SyntaxError,
                        "unrecognized token: '!' (did you mean '!=' ?)",
                    );
                }
            }
            b'(' => {
                self.pos += 1;
                TokenKind::LParen
            }
            b'[' => {
                self.pos += 1;
                TokenKind::LBracket
            }
            b']' => {
                self.pos += 1;
                TokenKind::RBracket
            }
            b'^' => {
                self.pos += 1;
                TokenKind::Caret
            }
            b')' => {
                self.pos += 1;
                TokenKind::RParen
            }
            b',' => {
                self.pos += 1;
                TokenKind::Comma
            }
            b'.' if self.peek_at(1) == Some(b'.') => {
                self.pos += 2;
                TokenKind::DotDot
            }
            b'.' => {
                self.pos += 1;
                TokenKind::Dot
            }
            b';' => {
                self.pos += 1;
                TokenKind::Semicolon
            }
            other => {
                return self.err(
                    ErrorCode::SyntaxError,
                    format!("unrecognized token: {:?}", other as char),
                );
            }
        };
        Ok(kind)
    }
}

/**
 * The value of hex digits too many for `u64`, as the nearest `f64`. Up to 32 digits
 * go through `u128`, whose conversion rounds once; longer ones fold digit by digit.
 */
fn hex_to_f64(digits: &str) -> f64 {
    match u128::from_str_radix(digits, 16) {
        Ok(v) => v as f64,
        Err(_) => digits
            .bytes()
            .fold(0.0, |acc, b| acc * 16.0 + f64::from(hex_val(b))),
    }
}

/**
 * The value of one ASCII hex digit. Any other byte gives 0; callers pass only bytes
 * already checked with `is_ascii_hexdigit`.
 */
fn hex_val(b: u8) -> u8 {
    match b {
        b'0'..=b'9' => b - b'0',
        b'a'..=b'f' => b - b'a' + 10,
        b'A'..=b'F' => b - b'A' + 10,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /** Tokenize `sql` (panicking on error) and keep only the token kinds. */
    fn kinds(sql: &str) -> Vec<TokenKind> {
        tokenize(sql).unwrap().into_iter().map(|t| t.kind).collect()
    }

    fn uint(v: u64) -> TokenKind {
        TokenKind::Number(NumberValue::UInt64(v))
    }

    fn float(v: f64) -> TokenKind {
        TokenKind::Number(NumberValue::Float64(v))
    }

    #[test]
    fn integers_and_reals() {
        assert_eq!(kinds("42"), vec![uint(42), TokenKind::Eof]);
        assert_eq!(kinds("0xff"), vec![uint(255), TokenKind::Eof]);
        assert_eq!(kinds("2.75"), vec![float(2.75), TokenKind::Eof]);
        assert_eq!(kinds("1e3"), vec![float(1000.0), TokenKind::Eof]);
        assert_eq!(kinds(".5"), vec![float(0.5), TokenKind::Eof]);
        assert_eq!(kinds("2.5e-1"), vec![float(0.25), TokenKind::Eof]);
    }

    #[test]
    fn integers_beyond_u64_are_floats() {
        // The engine: an integer literal is UInt64 up to its maximum and Float64 past it,
        // in decimal and in hex alike.
        assert_eq!(
            kinds("18446744073709551615"),
            vec![uint(u64::MAX), TokenKind::Eof]
        );
        assert_eq!(
            kinds("0xFFFFFFFFFFFFFFFF"),
            vec![uint(u64::MAX), TokenKind::Eof]
        );
        assert_eq!(
            kinds("18446744073709551616"),
            vec![float(18446744073709551616.0), TokenKind::Eof]
        );
        assert_eq!(
            kinds("0x1FFFFFFFFFFFFFFFF"),
            vec![float(36893488147419103232.0), TokenKind::Eof]
        );
        assert_eq!(
            kinds(&format!("0x{}", "F".repeat(40))),
            vec![float(16f64.powi(40)), TokenKind::Eof]
        );
    }

    #[test]
    fn a_dot_after_an_operand_is_a_step() {
        // `.5` is a number at the start of an operand, and a step to element 5 after
        // one; after a step the position is digits only, so `t.1.2` is two steps.
        assert_eq!(
            kinds("t.1.2"),
            vec![
                TokenKind::Ident,
                TokenKind::Dot,
                uint(1),
                TokenKind::Dot,
                uint(2),
                TokenKind::Eof
            ]
        );
        assert_eq!(
            kinds("t .1"),
            vec![TokenKind::Ident, TokenKind::Dot, uint(1), TokenKind::Eof]
        );
        assert_eq!(
            kinds("f(x).2"),
            [
                &kinds("f(x)")[..4],
                &[TokenKind::Dot, uint(2), TokenKind::Eof]
            ]
            .concat()
        );
        assert_eq!(
            kinds("[1].1"),
            vec![
                TokenKind::LBracket,
                uint(1),
                TokenKind::RBracket,
                TokenKind::Dot,
                uint(1),
                TokenKind::Eof
            ]
        );
        assert_eq!(
            kinds("1.5.3"),
            vec![float(1.5), TokenKind::Dot, uint(3), TokenKind::Eof]
        );
        assert_eq!(
            kinds("key.1"),
            vec![
                TokenKind::Keyword(Keyword::Key),
                TokenKind::Dot,
                uint(1),
                TokenKind::Eof
            ]
        );
        assert_eq!(
            kinds("LIKE .5"),
            vec![
                TokenKind::Keyword(Keyword::Like),
                float(0.5),
                TokenKind::Eof
            ]
        );
        assert_eq!(
            kinds("= .5"),
            vec![TokenKind::Eq, float(0.5), TokenKind::Eof]
        );
        assert!(tokenize("t.1e1").is_err());
    }

    #[test]
    fn brackets_colons_and_carets() {
        assert_eq!(
            kinds("[]"),
            vec![TokenKind::LBracket, TokenKind::RBracket, TokenKind::Eof]
        );
        assert_eq!(
            kinds("x::Int8"),
            vec![
                TokenKind::Ident,
                TokenKind::DoubleColon,
                TokenKind::Ident,
                TokenKind::Eof
            ]
        );
        assert_eq!(
            kinds("j.a.:Int64"),
            vec![
                TokenKind::Ident,
                TokenKind::Dot,
                TokenKind::Ident,
                TokenKind::Dot,
                TokenKind::Colon,
                TokenKind::Ident,
                TokenKind::Eof
            ]
        );
        assert_eq!(
            kinds("j.^a"),
            vec![
                TokenKind::Ident,
                TokenKind::Dot,
                TokenKind::Caret,
                TokenKind::Ident,
                TokenKind::Eof
            ]
        );
        // `:name` is a named bind parameter; a lone `:` surrounded by spaces is still invalid.
        assert_eq!(
            kinds(":a"),
            vec![
                TokenKind::Param(ParamToken::Named("a".into())),
                TokenKind::Eof
            ]
        );
        assert_eq!(
            tokenize("a : b").unwrap_err().error_code(),
            ErrorCode::SyntaxError
        );
    }

    #[test]
    fn strings_blobs_idents() {
        assert_eq!(
            kinds("'it''s'"),
            vec![TokenKind::Str("it's".into()), TokenKind::Eof]
        );
        assert_eq!(
            kinds("x'41ff'"),
            vec![TokenKind::Blob(vec![0x41, 0xff]), TokenKind::Eof]
        );
        assert_eq!(
            kinds("\"a b\""),
            vec![
                TokenKind::QuotedIdent {
                    value: "a b".into(),
                    quote: QuoteKind::Double
                },
                TokenKind::Eof
            ]
        );
        assert_eq!(
            kinds("`a b`"),
            vec![
                TokenKind::QuotedIdent {
                    value: "a b".into(),
                    quote: QuoteKind::Backtick
                },
                TokenKind::Eof
            ]
        );
        assert_eq!(kinds("foo"), vec![TokenKind::Ident, TokenKind::Eof]);
        assert_eq!(
            kinds("select"),
            vec![TokenKind::Keyword(Keyword::Select), TokenKind::Eof]
        );
    }

    #[test]
    fn operators_and_comments() {
        assert_eq!(
            kinds("a || b -- trailing\n"),
            vec![
                TokenKind::Ident,
                TokenKind::Concat,
                TokenKind::Ident,
                TokenKind::Eof
            ]
        );
        assert_eq!(
            kinds("1 /* block */ + /* eof-unterminated"),
            vec![uint(1), TokenKind::Plus, TokenKind::Eof]
        );
        assert_eq!(
            kinds("<= >= <> != == <=>"),
            vec![
                TokenKind::LtEq,
                TokenKind::GtEq,
                TokenKind::Ne,
                TokenKind::Ne,
                TokenKind::Eq,
                TokenKind::NullSafeEq,
                TokenKind::Eof
            ]
        );
    }

    #[test]
    fn errors_are_loud() {
        assert!(tokenize("'unterminated").is_err());
        assert!(tokenize("x'abc'").is_ok()); // a leading half byte is zero-padded
        assert!(tokenize("123abc").is_err());
        assert!(tokenize("!").is_err());
    }

    #[test]
    fn spans_recover_original_text() {
        let sql = "SeLeCt Foo";
        let toks = tokenize(sql).unwrap();
        assert_eq!(toks[0].text(sql), "SeLeCt");
        assert_eq!(toks[1].text(sql), "Foo");
    }

    #[test]
    fn numeric_underscore_separators() {
        // A single `_` BETWEEN two digits of a numeric literal is accepted for
        // readability; it is stripped before the value is parsed. This pins both the
        // happy cases and the "only between two digits" rule — a coverage the happy-path
        // `integer_literal_underscore_separator` conformance test (which only checks
        // `1_000`) cannot provide (it would stay green if `1_` were wrongly accepted as
        // `1`). Accepted: `_` flanked by digits across decimal / hex / fraction / exponent.
        assert_eq!(kinds("1_000"), vec![uint(1000), TokenKind::Eof]);
        assert_eq!(kinds("0xFF_FF"), vec![uint(0xFFFF), TokenKind::Eof]);
        assert_eq!(kinds("1_000.5"), vec![float(1000.5), TokenKind::Eof]);
        assert_eq!(kinds("1.5_5"), vec![float(1.55), TokenKind::Eof]);
        assert_eq!(kinds("1e1_0"), vec![float(1e10), TokenKind::Eof]);
        // Rejected: a `_` NOT between two digits is a stray identifier char after the
        // number → "unrecognized token" (never silently accepted as if it were absent).
        // A trailing `_`, a doubled `__`, and a hex `_` with no following digit all error
        // rather than tokenizing as the bare number.
        assert!(tokenize("1_").is_err(), "trailing _ must error");
        assert!(tokenize("1__2").is_err(), "doubled __ must error");
        assert!(
            tokenize("0x1_").is_err(),
            "trailing _ after hex digits must error"
        );
    }

    #[test]
    fn bind_parameter_tokens_and_disambiguation() {
        assert_eq!(
            kinds("? $1 $23 :name @user {id:Int64} {arr:Array(Nullable(String))}"),
            vec![
                TokenKind::Param(ParamToken::Anonymous),
                TokenKind::Param(ParamToken::Positional(1)),
                TokenKind::Param(ParamToken::Positional(23)),
                TokenKind::Param(ParamToken::Named("name".into())),
                TokenKind::Param(ParamToken::Named("user".into())),
                TokenKind::Param(ParamToken::TypedNamed {
                    name: "id".into(),
                    type_name: "Int64".into(),
                }),
                TokenKind::Param(ParamToken::TypedNamed {
                    name: "arr".into(),
                    type_name: "Array(Nullable(String))".into(),
                }),
                TokenKind::Eof,
            ]
        );
        // Heredoc and `$abc` identifiers stay untouched.
        assert_eq!(
            kinds("$tag$hello $1 world$tag$ $abc"),
            vec![
                TokenKind::Str("hello $1 world".into()),
                TokenKind::Ident,
                TokenKind::Eof,
            ]
        );
        // Typed parameter with nested parens and quoted timezone string.
        assert_eq!(
            kinds("{ts:DateTime64(3, 'UTC')} {d:Decimal(10, 2)}"),
            vec![
                TokenKind::Param(ParamToken::TypedNamed {
                    name: "ts".into(),
                    type_name: "DateTime64(3, 'UTC')".into(),
                }),
                TokenKind::Param(ParamToken::TypedNamed {
                    name: "d".into(),
                    type_name: "Decimal(10, 2)".into(),
                }),
                TokenKind::Eof,
            ]
        );
        // Invalid parameter forms error with the right codes.
        assert_eq!(
            tokenize("$0").unwrap_err().error_code(),
            ErrorCode::SyntaxError
        );
        assert_eq!(
            tokenize("@").unwrap_err().error_code(),
            ErrorCode::SyntaxError
        );
        assert_eq!(
            tokenize("{x:}").unwrap_err().error_code(),
            ErrorCode::SyntaxError
        );
        assert_eq!(
            tokenize("{x:Int64").unwrap_err().error_code(),
            ErrorCode::IncompleteInput
        );
    }
}
