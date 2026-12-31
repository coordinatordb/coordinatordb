/*!
 * Recursive-descent / Pratt parser. `Parser` holds the token stream and a cursor;
 * its `impl` blocks are split across sibling files by concern:
 * - `mod.rs` — cursor + token helpers, the statement dispatcher, and the small
 *   utility statements (transactions, database selection, settings, and maintenance).
 * - `expr.rs` — the Pratt expression parser.
 * - `select.rs` — SELECT / compound / FROM / WITH.
 * - `ddl.rs` — CREATE {DATABASE,TABLE,INDEX,VIEW}, DROP, ALTER TABLE.
 * - `dml.rs` — INSERT and DELETE.
 * - `show.rs` — SHOW, DESCRIBE / DESC, EXISTS.
 *
 * # Errors
 *
 * The parsing methods share one set of codes; "a parse error" in their docs means one
 * of them:
 *
 * - `SYNTAX_ERROR` - the input is malformed (see [`Parser::error_at`]);
 * - `INCOMPLETE_INPUT` - the same, found at the end of the input;
 * - `SQL_LIMIT_EXCEEDED` - a nesting or width limit is exceeded. Any method that parses
 *   a nested expression, subquery, or statement can hit one.
 */

mod backup;
mod ddl;
mod dml;
mod expr;
mod proc;
mod rbac;
mod select;
mod show;
#[cfg(test)]
mod tests;

use crate::ast_stmt::{
    Ast, ExplainFormat, ExplainOptions, FormattedInsert, QualifiedName, Statement, StatementPrefix,
    SystemAction,
};
use crate::keyword::Keyword;
use crate::token::{Token, TokenKind, formatted_insert_prefix, statement_prefix_len, tokenize};
use coordinator_types::{Error, ErrorCode, Result};
use std::cell::RefCell;

pub use backup::parse_backup_destination_text;

/**
 * Parse a whole SQL program into an [`Ast`]. Entry point behind the crate's
 * `pub fn parse`.
 *
 * # Errors
 *
 * Returns the tokenizer's error, a syntax error (`SYNTAX_ERROR`, or `INCOMPLETE_INPUT`
 * at the end of input), `SQL_LIMIT_EXCEEDED` for an exceeded nesting or width limit,
 * `UNSUPPORTED_FEATURE` for an unsupported statement, or `INTERNAL_ERROR` for a parser
 * bug (see [`crate::parse`]).
 */
pub fn parse_program(sql: &str) -> Result<Ast> {
    let mut p = Parser::new(sql)?;
    p.parse_program()
}

/**
 * Return a keyword mask parallel to [`tokenize`]. The parser marks only words it
 * actually accepts as grammar, including contextual identifiers, and retains marks
 * accepted before a syntax error. Names and unrecognized words remain unmarked.
 */
pub fn highlight_keywords(sql: &str) -> Vec<bool> {
    let Ok(mut parser) = Parser::new(sql) else {
        return Vec::new();
    };
    parser.keyword_highlight = Some(RefCell::new(vec![false; parser.tokens.len()]));
    if let Ok(Some((start, _))) = output_format_clause(sql)
        && let Some(pos) = parser.tokens.iter().position(|token| token.start == start)
    {
        parser.mark_keyword(pos);
    }
    let _ = parser.parse_program();
    parser.keyword_highlight.expect("initialized").into_inner()
}

/**
 * Parse only the first statement, leaving every later byte unexamined. This is the
 * console seam that lets earlier statements execute before a later error is found.
 */
pub fn parse_statement_prefix(sql: &str) -> Result<Option<StatementPrefix>> {
    if let Some((statement_end, format_start, format, data_start, consumed)) =
        formatted_insert_prefix(sql)?
    {
        let prefix = sql[..format_start].trim_end().to_owned();
        let placeholder;
        let parse_sql = if format.eq_ignore_ascii_case("sql_values") {
            placeholder = format!("{prefix} VALUES (NULL)");
            &placeholder
        } else {
            &sql[..statement_end]
        };
        let mut ast = parse_program(parse_sql)?;
        let source = ast.statement_sources.remove(0);
        return Ok(Some(StatementPrefix::Statement {
            statement: ast.statements.remove(0),
            source,
            consumed,
            output_format: None,
            formatted_insert: Some(FormattedInsert {
                prefix,
                format,
                data: sql[data_start..consumed]
                    .trim_end_matches(['\r', '\n'])
                    .to_owned(),
            }),
        }));
    }
    let Some(consumed) = statement_prefix_len(sql)? else {
        return Ok(None);
    };
    let output = output_format_clause(&sql[..consumed])?;
    let sql_end = output.as_ref().map_or(consumed, |(start, _)| *start);
    let ast = parse_program(&sql[..sql_end])?;
    if ast.statements.is_empty() {
        return Ok(Some(StatementPrefix::Empty { consumed }));
    }
    if ast.statements.len() != 1 {
        return Err(Error::internal(
            "statement prefix parser produced more than one statement",
        ));
    }
    let mut statements = ast.statements;
    let mut sources = ast.statement_sources;
    Ok(Some(StatementPrefix::Statement {
        statement: statements.remove(0),
        source: sources.remove(0),
        consumed,
        output_format: output.map(|(_, name)| name),
        formatted_insert: None,
    }))
}

/** Parse one possibly schema-qualified identifier without trailing tokens. */
pub fn parse_qualified_name_text(sql: &str) -> Result<QualifiedName> {
    let mut parser = Parser::new(sql)?;
    let name = parser.parse_qualified_name()?;
    if parser.kind() != &TokenKind::Eof {
        return parser.error("unexpected tokens after qualified name");
    }
    Ok(name)
}

/**
 * Parse a standalone SQL scalar expression without trailing tokens.
 *
 * Used by stored predicates such as `ROW POLICY` `USING` / `WITH CHECK` expressions when
 * re-binding persisted canonical SQL text during planning.
 *
 * # Errors
 *
 * Returns the lexer error or a parse error if `sql` is not a valid single expression.
 */
pub fn parse_expr(sql: &str) -> Result<crate::ast_expr::Expr> {
    let mut parser = Parser::new(sql)?;
    let expr = parser.parse_expr()?;
    if parser.kind() != &TokenKind::Eof {
        return parser.error("unexpected tokens after expression");
    }
    if let Some(e) = parser.collation_error.take() {
        return Err(e);
    }
    Ok(expr)
}

/** Return the start and name of a trailing client-side `FORMAT name` clause. */
fn output_format_clause(sql: &str) -> Result<Option<(usize, String)>> {
    let tokens = tokenize(sql)?;
    let significant: Vec<_> = tokens
        .iter()
        .filter(|token| !matches!(token.kind, TokenKind::Semicolon | TokenKind::Eof))
        .collect();
    if significant.len() < 2 {
        return Ok(None);
    }
    let name = significant[significant.len() - 1];
    let keyword = significant[significant.len() - 2];
    let valid_name = matches!(name.kind, TokenKind::Ident)
        || matches!(name.kind, TokenKind::Keyword(kw) if kw.can_be_identifier());
    if !valid_name
        || !matches!(keyword.kind, TokenKind::Ident)
        || !keyword.text(sql).eq_ignore_ascii_case("format")
    {
        return Ok(None);
    }
    // Do not mistake an identifier named `format` followed by a bare alias
    // (e.g. `SELECT * FROM format f`, `SELECT * FROM db.format f`, `SELECT format f`)
    // for a trailing `FORMAT <name>` output clause.
    if significant.len() >= 3
        && matches!(
            significant[significant.len() - 3].kind,
            TokenKind::Keyword(
                Keyword::From
                    | Keyword::Join
                    | Keyword::Select
                    | Keyword::Into
                    | Keyword::Table
                    | Keyword::View
                    | Keyword::Update
                    | Keyword::As
            ) | TokenKind::Comma
                | TokenKind::Dot
        )
    {
        return Ok(None);
    }
    Ok(Some((keyword.start, name.text(sql).to_owned())))
}

/**
 * Maximum nesting depth of the recursive-descent parser.
 *
 * Bounded recursion rejects pathological parenthesis, subquery, and unary-operator
 * chains before they overflow a query thread's stack.
 *
 * The value is calibrated for the *heaviest* recursion construct on the
 * *tightest* stack: on a 2 MiB debug thread, nested subqueries (each carrying a
 * full `parse_select_core` frame) reach the cliff below 32 levels after table-function
 * arguments widened those frames — ~depth 64, since a subquery nests through both
 * `parse_select` and `parse_table_or_subquery`. A limit of 32 keeps even that case
 * (≤16 subquery levels) well clear of the cliff, with head-room for frame-size drift.
 * Optimized builds have smaller frames and far more room, so this is a conservative
 * floor, not a tight fit.
 */
pub(crate) const MAX_PARSE_DEPTH: u32 = 32;

// Width limits on the loop-built, left-nested AST chains (compound SELECT terms,
// join tables, expression folds). MAX_PARSE_DEPTH above bounds parse *recursion*
// (nesting); these bound sibling *width*, which the recursion counter never sees.
// These per-chain limits bound flat trees independently of recursion. A composed
// expression can exceed a single chain's height; iterative AST Drop keeps teardown
// safe even when a later consumer rejects the complete expression.
/** Max terms (SELECT cores) in one compound SELECT. */
pub(crate) const MAX_COMPOUND_SELECT_TERMS: u32 = 500;
/** Max tables in one join. */
pub(crate) const MAX_JOIN_TABLES: u32 = 64;
/**
 * Max expression-fold height per `parse_expr_bp_inner` level, not total tree height.
 */
pub(crate) const MAX_EXPR_DEPTH: u32 = 1000;

/** Saved parser state for speculative parsing and clean backtracking. */
#[derive(Clone, Copy)]
pub(crate) struct ParserCheckpoint {
    pos: usize,
    depth: u32,
    nesting: u32,
    next_anon_param: u32,
    had_collation_error: bool,
}

/**
 * The parser state: the source text, its full token stream, and a cursor into it.
 *
 * The whole input is tokenized up front, so look-ahead is plain indexing and the
 * cursor never runs past the trailing [`TokenKind::Eof`]. Statement and clause
 * parsers live in `impl` blocks across the sibling files (see the module docs).
 */
pub(crate) struct Parser<'a> {
    /** The SQL text; unquoted identifiers and keywords take their spelling from it. */
    pub(crate) src: &'a str,
    /** Every token of `src`, ending with [`TokenKind::Eof`]. */
    pub(crate) tokens: Vec<Token>,
    /** Index of the current token in `tokens`. */
    pub(crate) pos: usize,
    /** Current recursion depth of the descent (see [`MAX_PARSE_DEPTH`]). */
    pub(crate) depth: u32,
    /**
     * How many `(` and `[` the cursor is inside: each one the cursor moves past opens a
     * level, each `)` or `]` closes one. It tells the outermost level of an expression
     * from the inside of its parentheses (see `column_default`).
     */
    pub(crate) nesting: u32,
    /**
     * The `nesting` of the unparenthesized column `DEFAULT` expression being read, or
     * `None` outside one. At that level `NOT NULL` and `COLLATE` are not operators but
     * end the expression: they are the column's modifier and collation
     * (`a Int8 DEFAULT 1 NOT NULL`) there.
     */
    pub(crate) column_default: Option<u32>,
    /**
     * The error of the first `COLLATE 'locale'` of the statement being parsed that names
     * no collation (`UNSUPPORTED_COLLATION_LOCALE`). It is raised once the statement and
     * its `;` have parsed, so a syntax error anywhere in the statement comes first, and
     * before anything else checks the statement: the engine checks the locales when it
     * builds the query tree of a parsed statement, before it resolves a table or a
     * column.
     */
    pub(crate) collation_error: Option<Error>,
    /** Token indices accepted as grammar words when highlighting; disabled for ordinary parsing. */
    keyword_highlight: Option<RefCell<Vec<bool>>>,
    /** Sequential 1-based counter for anonymous `?` placeholders within one top-level statement. */
    pub(crate) next_anon_param: u32,
    /** Whether the current top-level `SELECT` inside a procedure may capture `INTO [STRICT] vars`. */
    pub(crate) allow_select_into: bool,
    /** Captured `INTO [STRICT] var1, var2, ...` targets for the active procedural `SELECT`. */
    pub(crate) select_into: Option<(Vec<String>, bool)>,
    /** Whether bare table/column aliases must stop before contextual `LOOP` (in unparenthesized `FOR rec IN SELECT ... LOOP`). */
    pub(crate) stop_at_loop: bool,
}

impl<'a> Parser<'a> {
    /**
     * Tokenize `src` and position the cursor on its first token.
     *
     * # Errors
     *
     * Propagates the tokenizer's error (see [`tokenize`]).
     */
    pub(crate) fn new(src: &'a str) -> Result<Self> {
        let tokens = tokenize(src)?;
        Ok(Parser {
            src,
            tokens,
            pos: 0,
            depth: 0,
            nesting: 0,
            column_default: None,
            collation_error: None,
            keyword_highlight: None,
            next_anon_param: 0,
            allow_select_into: false,
            select_into: None,
            stop_at_loop: false,
        })
    }

    /**
     * Enter one level of recursive descent, failing loudly if the nesting limit
     * would be exceeded. Checks *before* incrementing so the depth counter never
     * runs past the limit, and every successful `enter` must be balanced by a
     * [`Parser::leave`] on unwind — the guarded recursion heads
     * (`parse_statement`, `parse_expr_bp`, `parse_select`,
     * `parse_table_or_subquery`) do this via a thin wrapper. Balancing matters:
     * only *nesting* must count toward the limit, never the *width* of a sibling
     * list (a 10 000-element `IN (...)` or a wide `SELECT` column list recurses
     * one level at a time and must not accumulate).
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` (`parser stack overflow: ...`) when the depth is
     * already [`MAX_PARSE_DEPTH`]; the counter is left unchanged.
     */
    pub(crate) fn enter(&mut self) -> Result<()> {
        if self.depth >= MAX_PARSE_DEPTH {
            return self.fail_at(
                self.pos,
                ErrorCode::SqlLimitExceeded,
                "parser stack overflow: statement or expression nests too deeply",
            );
        }
        self.depth += 1;
        Ok(())
    }

    /** Leave one level of recursive descent, balancing a successful [`Parser::enter`]. */
    pub(crate) fn leave(&mut self) {
        self.depth -= 1;
    }

    /**
     * Capture parser cursor and auxiliary state before speculative parsing so backtracking
     * restores token position, recursion depth, bracket nesting, anonymous `?` numbering,
     * and deferred collation errors cleanly.
     */
    pub(crate) fn checkpoint(&self) -> ParserCheckpoint {
        ParserCheckpoint {
            pos: self.pos,
            depth: self.depth,
            nesting: self.nesting,
            next_anon_param: self.next_anon_param,
            had_collation_error: self.collation_error.is_some(),
        }
    }

    /** Restore parser state captured by [`Parser::checkpoint`]. */
    pub(crate) fn restore(&mut self, cp: ParserCheckpoint) {
        self.pos = cp.pos;
        self.depth = cp.depth;
        self.nesting = cp.nesting;
        self.next_anon_param = cp.next_anon_param;
        if !cp.had_collation_error {
            self.collation_error = None;
        }
    }

    /**
     * Fail when a loop-built, left-nested chain
     * exceeds `max` items. Shared by the three width-bounded productions —
     * compound SELECT terms, join tables, and expression folds — so an oversized
     * chain errors fast instead of building a tree whose teardown could be deep.
     * Centralizing the check keeps the three loops consistent. `count` is the
     * running item count; `msg` identifies the exceeded limit.
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` with `msg` when `count > max`.
     */
    pub(crate) fn enforce_max(&self, count: u32, max: u32, msg: &str) -> Result<()> {
        if count > max {
            self.fail_at(self.pos, ErrorCode::SqlLimitExceeded, msg)
        } else {
            Ok(())
        }
    }

    // --- cursor / token access ------------------------------------------------

    /** The kind of the current token (always valid: the stream ends in `Eof`). */
    pub(crate) fn kind(&self) -> &TokenKind {
        &self.tokens[self.pos].kind
    }

    /** The kind `off` tokens ahead (saturates at the trailing `Eof`). */
    pub(crate) fn kind_at(&self, off: usize) -> &TokenKind {
        let i = (self.pos + off).min(self.tokens.len() - 1);
        &self.tokens[i].kind
    }

    /** Whether the cursor is on the trailing [`TokenKind::Eof`]. */
    pub(crate) fn at_eof(&self) -> bool {
        matches!(self.kind(), TokenKind::Eof)
    }

    /** Record a grammar word only in a parser created for editor highlighting. */
    fn mark_keyword(&self, pos: usize) {
        if let Some(marks) = &self.keyword_highlight {
            marks.borrow_mut()[pos] = true;
        }
    }

    /**
     * Advance one token, returning the position that was current, and count the
     * parentheses and brackets it passes (see `nesting`). On the trailing
     * [`TokenKind::Eof`] the cursor stays put.
     */
    pub(crate) fn bump(&mut self) -> usize {
        let p = self.pos;
        if matches!(self.tokens[p].kind, TokenKind::Keyword(_)) {
            self.mark_keyword(p);
        }
        match self.tokens[p].kind {
            TokenKind::LParen | TokenKind::LBracket => self.nesting += 1,
            TokenKind::RParen | TokenKind::RBracket => {
                self.nesting = self.nesting.saturating_sub(1)
            }
            _ => {}
        }
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        p
    }

    /** The keyword of the current token, if it is one. */
    pub(crate) fn kw(&self) -> Option<Keyword> {
        match self.kind() {
            TokenKind::Keyword(k) => Some(*k),
            _ => None,
        }
    }

    /** The keyword of the token `off` ahead, if it is one (saturates at `Eof`). */
    pub(crate) fn kw_at(&self, off: usize) -> Option<Keyword> {
        match self.kind_at(off) {
            TokenKind::Keyword(k) => Some(*k),
            _ => None,
        }
    }

    // --- punctuation / operator matching -------------------------------------

    /** Whether the current token is exactly `k` (payload included). */
    pub(crate) fn check(&self, k: &TokenKind) -> bool {
        self.kind() == k
    }

    /** Consume the current token if it is `k`; returns whether it did. */
    pub(crate) fn eat(&mut self, k: &TokenKind) -> bool {
        if self.check(k) {
            self.bump();
            true
        } else {
            false
        }
    }

    /**
     * Consume the current token, which must be `k`.
     *
     * # Errors
     *
     * Returns a parse error `expected {what}, near ...` when the current token is
     * not `k`; nothing is consumed.
     */
    pub(crate) fn expect(&mut self, k: &TokenKind, what: &str) -> Result<()> {
        if self.eat(k) {
            Ok(())
        } else {
            self.error(&format!("expected {what}"))
        }
    }

    // --- keyword matching -----------------------------------------------------

    /** Whether the current token is the keyword `kw`. */
    pub(crate) fn check_kw(&self, kw: Keyword) -> bool {
        self.kw() == Some(kw)
    }

    /** Consume the current token if it is the keyword `kw`; returns whether it did. */
    pub(crate) fn eat_kw(&mut self, kw: Keyword) -> bool {
        if self.check_kw(kw) {
            self.bump();
            true
        } else {
            false
        }
    }

    /**
     * Consume the current token, which must be the keyword `kw`.
     *
     * # Errors
     *
     * Returns a parse error `expected keyword KW, near ...` otherwise; nothing is
     * consumed.
     */
    pub(crate) fn expect_kw(&mut self, kw: Keyword) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            self.error(&format!("expected keyword {}", kw.as_str()))
        }
    }

    /** Match a two-keyword sequence without consuming unless both are present. */
    pub(crate) fn eat_kw2(&mut self, a: Keyword, b: Keyword) -> bool {
        if self.kw() == Some(a) && self.kw_at(1) == Some(b) {
            self.bump();
            self.bump();
            true
        } else {
            false
        }
    }

    // --- identifiers ----------------------------------------------------------

    /**
     * Parse one identifier: an unquoted identifier, a quoted identifier, or a
     * non-reserved keyword used as a name. Reserved keywords are rejected (they
     * would have to be quoted).
     *
     * # Returns
     *
     * The name: the source spelling for an unquoted identifier or keyword (original
     * case), the decoded text for a quoted one.
     *
     * # Errors
     *
     * Returns a parse error `expected an identifier` when the current token is not
     * one of those; nothing is consumed.
     */
    pub(crate) fn parse_ident(&mut self) -> Result<String> {
        let pos = self.pos;
        let name = match &self.tokens[pos].kind {
            TokenKind::Ident => self.tokens[pos].text(self.src).to_string(),
            TokenKind::QuotedIdent { value, .. } => value.clone(),
            TokenKind::Keyword(kw) if kw.can_be_identifier() => {
                self.tokens[pos].text(self.src).to_string()
            }
            _ => return self.error("expected an identifier"),
        };
        self.pos += 1;
        Ok(name)
    }

    /**
     * The name after a `.`, at the cursor: an identifier, or any keyword as written,
     * reserved ones too, since nothing but a name follows a dot (`n.null`, `m.values`).
     *
     * # Errors
     *
     * Returns a parse error `expected an identifier` when the token is neither.
     */
    pub(crate) fn parse_dot_name(&mut self) -> Result<String> {
        if let TokenKind::Keyword(_) = self.tokens[self.pos].kind {
            let name = self.tokens[self.pos].text(self.src).to_string();
            self.pos += 1;
            return Ok(name);
        }
        self.parse_ident()
    }

    /**
     * Whether token `pos + off` is an unquoted identifier or keyword equal
     * (ASCII case-insensitively) to `word`, without mutating highlight marks.
     */
    pub(crate) fn peek_ident_eq(&self, off: usize, word: &str) -> bool {
        let idx = (self.pos + off).min(self.tokens.len() - 1);
        matches!(
            self.tokens[idx].kind,
            TokenKind::Ident | TokenKind::Keyword(_)
        ) && self.tokens[idx].text(self.src).eq_ignore_ascii_case(word)
    }

    /**
     * Whether the current token is an *unquoted* identifier equal (case-insensitively)
     * to `s`. Used for contextual words that remain ordinary identifiers.
     */
    pub(crate) fn at_ident_eq(&self, s: &str) -> bool {
        let matched = matches!(self.kind(), TokenKind::Ident | TokenKind::Keyword(_))
            && self.tokens[self.pos].text(self.src).eq_ignore_ascii_case(s);
        if matched {
            self.mark_keyword(self.pos);
        }
        matched
    }

    /**
     * Consume the current token if it is an unquoted identifier or keyword equal
     * (ASCII case-insensitively) to `word`, marking it as a keyword for highlighting.
     */
    pub(crate) fn eat_contextual_kw(&mut self, word: &str) -> bool {
        if self.at_ident_eq(word) {
            self.bump();
            true
        } else {
            false
        }
    }

    /** Whether the current token can start an identifier (for optional aliases). */
    pub(crate) fn at_ident(&self) -> bool {
        match self.kind() {
            TokenKind::Ident | TokenKind::QuotedIdent { .. } => true,
            TokenKind::Keyword(kw) => kw.can_be_identifier(),
            _ => false,
        }
    }

    /**
     * A possibly schema-qualified name: `name` or `schema.name`.
     *
     * # Errors
     *
     * Returns a parse error when either part is not an identifier.
     */
    pub(crate) fn parse_qualified_name(&mut self) -> Result<QualifiedName> {
        let first = self.parse_ident()?;
        if self.eat(&TokenKind::Dot) {
            let name = self.parse_ident()?;
            Ok(QualifiedName {
                schema: Some(first),
                name,
            })
        } else {
            Ok(QualifiedName {
                schema: None,
                name: first,
            })
        }
    }

    // --- errors ---------------------------------------------------------------

    /**
     * Fail with a syntax error at the current token.
     *
     * # Errors
     *
     * Always returns a syntax error; see [`Parser::error_at`] for its code and message.
     */
    pub(crate) fn error<T>(&self, msg: &str) -> Result<T> {
        self.error_at(self.pos, msg)
    }

    /**
     * Fail with a syntax error at token index `pos` (clamped to the trailing `Eof`).
     *
     * A syntax error reported at `Eof` means the statement stopped too early, so it is
     * `INCOMPLETE_INPUT` rather than `SYNTAX_ERROR`: an interactive client reads more
     * lines on that code instead of matching the message text.
     *
     * # Errors
     *
     * Always returns `SYNTAX_ERROR` as `{msg}, near '{token text}' (byte offset N)`,
     * or `INCOMPLETE_INPUT` as `{msg}, near end of input (byte offset N)` at `Eof`.
     */
    pub(crate) fn error_at<T>(&self, pos: usize, msg: &str) -> Result<T> {
        let at_eof = matches!(
            self.tokens[pos.min(self.tokens.len() - 1)].kind,
            TokenKind::Eof
        );
        let code = if at_eof {
            ErrorCode::IncompleteInput
        } else {
            ErrorCode::SyntaxError
        };
        self.fail_at(pos, code, msg)
    }

    /**
     * Fail with `code` at token index `pos` (clamped to the trailing `Eof`). Unlike
     * [`Parser::error_at`] the code is kept at `Eof`: a limit hit on the last token is
     * still a limit, not unfinished input.
     *
     * # Errors
     *
     * Always returns `code` as `{msg}, near '{token text}' (byte offset N)`, or
     * `near end of input` at `Eof`.
     */
    pub(crate) fn fail_at<T>(&self, pos: usize, code: ErrorCode, msg: &str) -> Result<T> {
        let tok = &self.tokens[pos.min(self.tokens.len() - 1)];
        let near = if matches!(tok.kind, TokenKind::Eof) {
            "end of input".to_string()
        } else {
            format!("'{}'", tok.text(self.src))
        };
        Err(Error::new(
            code,
            format!("{msg}, near {near} (byte offset {})", tok.start),
        ))
    }

    /**
     * Fail on an unsupported SQL form.
     *
     * # Errors
     *
     * Always returns `UNSUPPORTED_FEATURE` `unsupported: {what}`, with no position.
     */
    pub(crate) fn unsupported<T>(&self, what: &str) -> Result<T> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("unsupported: {what}"),
        ))
    }

    // --- program / statement list --------------------------------------------

    /**
     * Parse every `;`-separated statement up to `Eof`, recording each statement's
     * verbatim source next to it.
     *
     * # Errors
     *
     * Returns a parse error when a statement fails to parse or is followed by
     * anything other than `;` or end of input, `UNSUPPORTED_FEATURE` for an
     * unsupported statement, and `INTERNAL_ERROR` when a statement parser returns
     * without consuming a token (a parser bug).
     */
    fn parse_program(&mut self) -> Result<Ast> {
        let mut statements = Vec::new();
        let mut statement_sources = Vec::new();
        loop {
            // Skip empty statements (`;;`) and a trailing separator.
            while self.eat(&TokenKind::Semicolon) {}
            if self.at_eof() {
                break;
            }
            // The statement's source span runs from its first token's start byte to
            // its last token's end byte. `parse_statement` consumes exactly the
            // statement and stops on the following `;`/`Eof`, so the last token is at
            // `pos - 1`. Slicing token-to-token (not raw text) is what makes a `;`
            // inside a string/quoted-identifier/blob/comment a non-issue — those are
            // single tokens, never the `Semicolon` separator. Token starts are past
            // `skip_trivia`, so leading/trailing whitespace and comments fall outside
            // the span; the terminating `;` is a separate later token, also outside.
            let first = self.pos;
            self.next_anon_param = 0;
            let stmt = self.parse_statement()?;
            // Every statement parser consumes at least its leading keyword, so the
            // statement's last token is at `pos - 1`. Guard that invariant explicitly
            // (not only via `debug_assert`, which is compiled out) so a statement
            // parser that returned Ok without advancing fails loud here instead of
            // underflowing `pos - 1` into a reversed/out-of-bounds slice in release.
            if self.pos <= first {
                return self.fail_at(
                    self.pos,
                    ErrorCode::InternalError,
                    "internal parser error: statement consumed no tokens",
                );
            }
            let span = self.tokens[first].start..self.tokens[self.pos - 1].end;
            statements.push(stmt);
            statement_sources.push(self.src[span].to_string());
            // A statement is followed by `;` or end of input.
            if !self.at_eof() && !self.check(&TokenKind::Semicolon) {
                return self.error("expected ';' or end of input after statement");
            }
            if let Some(e) = self.collation_error.take() {
                return Err(e);
            }
            if self.at_eof() {
                break;
            }
        }
        // The two vectors are filled in lockstep above; pin the parallel-length
        // invariant so an edit that pushes one without the other fails a test.
        debug_assert_eq!(statements.len(), statement_sources.len());
        Ok(Ast {
            statements,
            statement_sources,
        })
    }

    /**
     * Dispatch on the leading keyword to the right statement parser. Guards
     * recursion depth (a repeated `EXPLAIN` prefix recurses here); see
     * [`MAX_PARSE_DEPTH`].
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` when the nesting limit is hit, a syntax error when
     * the current token starts no statement, or the statement parser's own error.
     */
    pub(crate) fn parse_statement(&mut self) -> Result<Statement> {
        self.enter()?;
        let r = self.parse_statement_inner();
        self.leave();
        r
    }

    /**
     * The body of [`Parser::parse_statement`], run inside its depth guard: an
     * `EXPLAIN [ANALYZE] [(options...)]` prefix, then dispatch on the leading keyword.
     *
     * # Errors
     *
     * Same as [`Parser::parse_statement`], minus the depth check.
     */
    fn parse_statement_inner(&mut self) -> Result<Statement> {
        // EXPLAIN [ANALYZE] [(options...)] <stmt>
        if self.eat_kw(Keyword::Explain) {
            let options = self.parse_explain_options()?;
            let statement = self.parse_statement()?;
            return Ok(Statement::Explain {
                options,
                statement: Box::new(statement),
            });
        }

        // `(SELECT 1) UNION ALL (SELECT 2)`: a query may start with a parenthesized one.
        if self.paren_query_end(0).is_some() {
            let mut sel = self.parse_select()?;
            sel.settings = self.parse_query_settings()?;
            return Ok(Statement::Select(Box::new(sel)));
        }
        // These maintenance words are not keywords (a column may have either name); they start
        // a statement only here, by spelling.
        if self.at_ident_eq("truncate") {
            return self.parse_truncate();
        }
        if self.at_ident_eq("optimize") {
            return self.parse_optimize();
        }
        if self.at_ident_eq("system") {
            return self.parse_system();
        }
        if self.at_ident_eq("refresh") {
            return self.parse_refresh_materialized_view();
        }
        if self.at_ident_eq("show") {
            return self.parse_show();
        }
        if self.at_ident_eq("describe") {
            return self.parse_describe();
        }
        if self.at_ident_eq("kill") {
            return self.parse_kill();
        }
        if self.at_ident_eq("backup") {
            return self.parse_backup();
        }
        if self.at_ident_eq("restore") {
            return self.parse_restore();
        }
        // `START`, `SAVEPOINT`, and `RELEASE` are not reserved keywords: they start statements only here.
        if self.at_ident_eq("start") {
            return self.parse_start_transaction();
        }
        if self.at_ident_eq("savepoint") {
            return self.parse_savepoint();
        }
        if self.at_ident_eq("release") {
            return self.parse_release_savepoint();
        }
        if self.at_ident_eq("use") {
            self.bump();
            return Ok(Statement::UseDatabase(self.parse_ident()?));
        }
        if self.at_ident_eq("call") {
            return self.parse_call();
        }
        if self.at_ident_eq("grant") {
            return self.parse_grant();
        }
        if self.at_ident_eq("revoke") {
            return self.parse_revoke();
        }
        let Some(kw) = self.kw() else {
            return self.error("expected a statement");
        };

        match kw {
            Keyword::With | Keyword::Select | Keyword::Values => self.parse_dml_or_select_stmt(),
            Keyword::Rename => {
                self.bump();
                self.expect_kw(Keyword::Table)?;
                let from = self.parse_qualified_name()?;
                self.expect_kw(Keyword::To)?;
                let to = self.parse_qualified_name()?;
                Ok(Statement::RenameTable { from, to })
            }
            Keyword::Insert | Keyword::Replace => {
                let ins = self.parse_insert(None)?;
                Ok(Statement::Insert(Box::new(ins)))
            }
            Keyword::Update => {
                let update = self.parse_update(None)?;
                Ok(Statement::Update(Box::new(update)))
            }
            Keyword::Delete => {
                let del = self.parse_delete(None)?;
                Ok(Statement::Delete(Box::new(del)))
            }
            Keyword::Merge => {
                let merge = self.parse_merge(None)?;
                Ok(Statement::Merge(Box::new(merge)))
            }
            Keyword::Create => self.parse_create(),
            Keyword::Drop => self.parse_drop(),
            Keyword::Alter => self.parse_alter(),
            Keyword::Begin => self.parse_begin(),
            Keyword::Commit => self.parse_commit(),
            Keyword::Rollback => self.parse_rollback(),
            Keyword::Set => {
                self.bump();
                if self.eat_kw(Keyword::Transaction) {
                    let mode = self.parse_transaction_mode()?;
                    Ok(Statement::SetTransaction { mode })
                } else if self.at_ident_eq("role") && !matches!(self.kind_at(1), TokenKind::Eq) {
                    self.parse_set_role()
                } else {
                    Ok(Statement::Set(self.parse_setting_list()?))
                }
            }
            Keyword::Vacuum | Keyword::Analyze | Keyword::Reindex => {
                self.error("expected a statement")
            }
            Keyword::Desc => self.parse_describe(),
            Keyword::Exists => self.parse_exists(),
            Keyword::Prepare => self.parse_prepare(),
            Keyword::Execute => self.parse_execute(),
            Keyword::Deallocate => self.parse_deallocate(),
            Keyword::Do => self.parse_do(),
            _ => self.error("expected a statement"),
        }
    }

    /** Parse a query or row-change statement, with its optional leading `WITH`. */
    fn parse_dml_or_select_stmt(&mut self) -> Result<Statement> {
        let with = if self.check_kw(Keyword::With) {
            Some(self.parse_with()?)
        } else {
            None
        };
        match self.kw() {
            Some(Keyword::Select) | Some(Keyword::Values) => {
                let mut sel = self.parse_select_after_with(with)?;
                sel.settings = self.parse_query_settings()?;
                Ok(Statement::Select(Box::new(sel)))
            }
            Some(Keyword::Insert) | Some(Keyword::Replace) => {
                let ins = self.parse_insert(with)?;
                Ok(Statement::Insert(Box::new(ins)))
            }
            Some(Keyword::Update) => {
                let update = self.parse_update(with)?;
                Ok(Statement::Update(Box::new(update)))
            }
            Some(Keyword::Delete) => {
                let del = self.parse_delete(with)?;
                Ok(Statement::Delete(Box::new(del)))
            }
            Some(Keyword::Merge) => {
                let merge = self.parse_merge(with)?;
                Ok(Statement::Merge(Box::new(merge)))
            }
            _ => self.error(
                "expected SELECT, VALUES, INSERT, REPLACE, UPDATE, DELETE or MERGE after WITH",
            ),
        }
    }

    /** `TRUNCATE TABLE [IF EXISTS] [schema.]name [SYNC]`. */
    fn parse_truncate(&mut self) -> Result<Statement> {
        self.bump();
        self.expect_kw(Keyword::Table)?;
        let if_exists = self.eat_kw(Keyword::If);
        if if_exists {
            self.expect_kw(Keyword::Exists)?;
        }
        let table = self.parse_qualified_name()?;
        if self.at_ident_eq("sync") {
            self.bump();
        }
        Ok(Statement::Truncate { table, if_exists })
    }

    /**
     * `OPTIMIZE TABLE [schema.]name [FINAL]`.
     *
     * # Errors
     *
     * Returns a parse error when `TABLE` or the table name is missing.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::{parse, Statement};
     *
     * let ast = parse("OPTIMIZE TABLE main.t FINAL").unwrap();
     * let Statement::Optimize { table, partition, final_ } = &ast.statements[0] else { unreachable!() };
     * assert_eq!(table.name, "t");
     * assert!(partition.is_none());
     * assert!(*final_);
     * ```
     */
    fn parse_optimize(&mut self) -> Result<Statement> {
        self.bump();
        self.expect_kw(Keyword::Table)?;
        let table = self.parse_qualified_name()?;
        let partition = if self.eat_kw(Keyword::Partition) {
            Some(self.parse_partition_target()?)
        } else {
            None
        };
        let final_ = self.at_ident_eq("final");
        if final_ {
            self.bump();
        }
        Ok(Statement::Optimize {
            table,
            partition,
            final_,
        })
    }

    /**
     * `KILL MUTATION WHERE selection [SYNC | ASYNC | TEST]`. None of
     * the words but `WHERE` is a keyword: each is matched by spelling here.
     *
     * # Errors
     *
     * Returns a parse error when `MUTATION` or the `WHERE` is missing.
     */
    fn parse_kill(&mut self) -> Result<Statement> {
        self.bump();
        if self.at_ident_eq("backup") {
            self.mark_keyword(self.pos);
            self.bump();
            let id = self.parse_expr()?;
            return Ok(Statement::KillBackup { id });
        }
        if !self.at_ident_eq("mutation") {
            return self.error("expected MUTATION or BACKUP after KILL");
        }
        self.bump();
        self.expect_kw(Keyword::Where)?;
        let selection = self.parse_expr()?;
        use crate::ast_stmt::KillMode;
        let mode = if self.at_ident_eq("sync") {
            KillMode::Sync
        } else if self.at_ident_eq("test") {
            KillMode::Test
        } else {
            KillMode::Async
        };
        if mode != KillMode::Async || self.at_ident_eq("async") {
            self.bump();
        }
        Ok(Statement::KillMutation { selection, mode })
    }

    /**
     * `SYSTEM {STOP | START} MERGES [[schema.]name]` or `SYSTEM FLUSH LOGS [[schema.]name]`.
     * `SYSTEM`, `STOP`, `START`, `MERGES`, `FLUSH`, and `LOGS` are not keywords: each is
     * matched by spelling here.
     *
     * # Errors
     *
     * Returns a parse error when the subcommand or its second word is missing or unknown.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::{parse, Statement, SystemAction};
     *
     * let ast = parse("SYSTEM STOP MERGES main.t").unwrap();
     * let Statement::System { action, table } = &ast.statements[0] else { unreachable!() };
     * assert_eq!(*action, SystemAction::StopMerges);
     * assert_eq!(table.as_ref().unwrap().name, "t");
     * ```
     */
    fn parse_system(&mut self) -> Result<Statement> {
        self.bump();
        let action = if self.at_ident_eq("stop") {
            self.bump();
            if !self.at_ident_eq("merges") {
                return self.error("expected MERGES");
            }
            SystemAction::StopMerges
        } else if self.at_ident_eq("start") {
            self.bump();
            if !self.at_ident_eq("merges") {
                return self.error("expected MERGES");
            }
            SystemAction::StartMerges
        } else if self.at_ident_eq("flush") {
            self.bump();
            if self.at_ident_eq("logs") {
                SystemAction::FlushLogs
            } else if self.at_ident_eq("async") {
                self.bump();
                if !self.at_ident_eq("insert") {
                    return self.error("expected INSERT after FLUSH ASYNC");
                }
                self.bump();
                if !self.at_ident_eq("queue") {
                    return self.error("expected QUEUE after FLUSH ASYNC INSERT");
                }
                SystemAction::FlushAsyncInsertQueue
            } else {
                return self.error("expected LOGS or ASYNC INSERT QUEUE");
            }
        } else if self.at_ident_eq("sync") {
            self.bump();
            if self.at_ident_eq("replica") {
                SystemAction::SyncReplica
            } else if self.at_ident_eq("storage") {
                self.bump();
                if !self.at_ident_eq("metadata") {
                    return self.error("expected METADATA after SYNC STORAGE");
                }
                self.bump();
                let disk = if matches!(self.kind(), TokenKind::Str(_)) {
                    Some(self.expect_str_lit()?)
                } else {
                    None
                };
                return Ok(Statement::System {
                    action: SystemAction::SyncStorageMetadata { disk },
                    table: None,
                });
            } else {
                return self.error("expected REPLICA or STORAGE METADATA");
            }
        } else if self.eat_kw(Keyword::Drop) {
            if !self.at_ident_eq("filesystem") {
                return self.error("expected FILESYSTEM CACHE after DROP");
            }
            self.bump();
            if !self.at_ident_eq("cache") {
                return self.error("expected CACHE after DROP FILESYSTEM");
            }
            self.bump();
            let disk = if matches!(self.kind(), TokenKind::Str(_)) {
                Some(self.expect_str_lit()?)
            } else {
                None
            };
            return Ok(Statement::System {
                action: SystemAction::DropFilesystemCache { disk },
                table: None,
            });
        } else if self.at_ident_eq("pause") {
            self.bump();
            if self.at_ident_eq("replication") {
                SystemAction::PauseReplication
            } else if self.at_ident_eq("refresh") {
                SystemAction::PauseRefresh
            } else {
                return self.error("expected REPLICATION or REFRESH");
            }
        } else if self.at_ident_eq("resume") {
            self.bump();
            if self.at_ident_eq("replication") {
                SystemAction::ResumeReplication
            } else if self.at_ident_eq("refresh") {
                SystemAction::ResumeRefresh
            } else {
                return self.error("expected REPLICATION or REFRESH");
            }
        } else if self.at_ident_eq("promote") {
            self.bump();
            if !self.at_ident_eq("replica") {
                return self.error("expected REPLICA");
            }
            SystemAction::PromoteReplica
        } else if self.eat_kw(Keyword::Add) {
            if !self.at_ident_eq("node") {
                return self.error("expected NODE after ADD");
            }
            self.bump();
            let node_id = self.expect_str_lit()?;
            if !self.at_ident_eq("address") {
                return self.error("expected ADDRESS '<host:port>' after node id");
            }
            self.bump();
            let address = self.expect_str_lit()?;
            let mut shard_id = None;
            let mut role = None;
            let mut weight = None;
            let mut max_disk_usage_percent = None;
            let mut tls = false;
            loop {
                if self.at_ident_eq("shard") {
                    self.bump();
                    shard_id = Some(self.expect_str_lit()?);
                } else if self.at_ident_eq("role") {
                    self.bump();
                    let r = if self.eat_kw(Keyword::Primary) {
                        "PRIMARY".to_owned()
                    } else if matches!(self.kind(), TokenKind::Str(_)) {
                        self.expect_str_lit()?
                    } else if self.at_ident() {
                        self.parse_ident()?
                    } else {
                        return self.error("expected PRIMARY or REPLICA after ROLE");
                    };
                    role = Some(r);
                } else if self.at_ident_eq("weight") {
                    self.bump();
                    let n = self.expect_u64_lit("WEIGHT")?;
                    let Ok(w) = u32::try_from(n) else {
                        return self.error("WEIGHT must fit in UInt32");
                    };
                    weight = Some(w);
                } else if self.at_ident_eq("max_disk_usage_percent") {
                    self.bump();
                    let n = self.expect_u64_lit("MAX_DISK_USAGE_PERCENT")?;
                    let Ok(p) = u8::try_from(n) else {
                        return self.error("MAX_DISK_USAGE_PERCENT must be between 1 and 99");
                    };
                    max_disk_usage_percent = Some(p);
                } else if self.at_ident_eq("tls") {
                    self.bump();
                    tls = true;
                } else {
                    break;
                }
            }
            return Ok(Statement::System {
                action: SystemAction::AddNode {
                    node_id,
                    address,
                    shard_id,
                    role,
                    weight,
                    max_disk_usage_percent,
                    tls,
                },
                table: None,
            });
        } else if self.at_ident_eq("remove") {
            self.bump();
            if !self.at_ident_eq("node") {
                return self.error("expected NODE after REMOVE");
            }
            self.bump();
            let node_id = self.expect_str_lit()?;
            return Ok(Statement::System {
                action: SystemAction::RemoveNode { node_id },
                table: None,
            });
        } else if self.at_ident_eq("failover") {
            self.bump();
            if !self.at_ident_eq("shard") {
                return self.error("expected SHARD after FAILOVER");
            }
            self.bump();
            let shard_id = self.expect_str_lit()?;
            let target_replica_id = if self.eat_kw(Keyword::To) {
                Some(self.expect_str_lit()?)
            } else {
                None
            };
            return Ok(Statement::System {
                action: SystemAction::FailoverShard {
                    shard_id,
                    target_replica_id,
                },
                table: None,
            });
        } else if self.eat_kw(Keyword::Step) {
            if !self.at_ident_eq("down") {
                return self.error("expected DOWN after STEP");
            }
            self.bump();
            if !self.at_ident_eq("metastore") {
                return self.error("expected METASTORE after STEP DOWN");
            }
            self.bump();
            return Ok(Statement::System {
                action: SystemAction::StepDownMetastore,
                table: None,
            });
        } else if self.at_ident_eq("reload") {
            self.bump();
            let reload_action = if self.at_ident_eq("config") {
                SystemAction::ReloadConfig
            } else if self.at_ident_eq("tls") {
                SystemAction::ReloadTls
            } else {
                return self.error("expected CONFIG or TLS after RELOAD");
            };
            self.bump();
            return Ok(Statement::System {
                action: reload_action,
                table: None,
            });
        } else if self.at_ident_eq("upgrade") {
            self.bump();
            if !self.at_ident_eq("cluster") {
                return self.error("expected CLUSTER after UPGRADE");
            }
            self.bump();
            if !self.at_ident_eq("finalize") {
                return self.error("expected FINALIZE after UPGRADE CLUSTER");
            }
            self.bump();
            let target = if self.eat_kw(Keyword::To) {
                Some(self.expect_str_lit()?)
            } else {
                None
            };
            return Ok(Statement::System {
                action: SystemAction::UpgradeClusterFinalize { target },
                table: None,
            });
        } else if self.at_ident_eq("drain") {
            self.bump();
            return Ok(Statement::System {
                action: SystemAction::Drain,
                table: None,
            });
        } else {
            return self.error(
                "expected STOP, START, FLUSH, SYNC, DROP, PAUSE, RESUME, PROMOTE, ADD, REMOVE, FAILOVER, STEP, RELOAD, UPGRADE, or DRAIN after SYSTEM",
            );
        };
        self.bump();
        let table = if self.at_ident() {
            Some(self.parse_qualified_name()?)
        } else {
            None
        };
        Ok(Statement::System { action, table })
    }

    fn expect_str_lit(&mut self) -> Result<String> {
        match &self.tokens[self.pos].kind {
            TokenKind::Str(s) => {
                let val = s.clone();
                self.pos += 1;
                Ok(val)
            }
            _ => self.error("expected string literal"),
        }
    }

    fn expect_u64_lit(&mut self, label: &str) -> Result<u64> {
        match &self.tokens[self.pos].kind {
            TokenKind::Number(crate::ast_expr::NumberValue::UInt64(n)) => {
                let val = *n;
                self.pos += 1;
                Ok(val)
            }
            _ => self.error(&format!("expected non-negative integer after {label}")),
        }
    }

    // --- transactions ---------------------------------------------------------

    /**
     * Parse `BEGIN [TRANSACTION] [READ WRITE | READ ONLY]`.
     *
     * # Errors
     *
     * `SYNTAX_ERROR` when a trailing mode clause is malformed.
     */
    fn parse_begin(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Begin)?;
        let _ = self.eat_kw(Keyword::Transaction);
        let mode = self.parse_optional_transaction_mode()?;
        Ok(Statement::Begin { mode })
    }

    /**
     * Parse `START TRANSACTION [READ WRITE | READ ONLY]`.
     *
     * # Errors
     *
     * `SYNTAX_ERROR` when `TRANSACTION` does not follow `START` or a mode clause is malformed.
     */
    fn parse_start_transaction(&mut self) -> Result<Statement> {
        self.bump();
        if !self.eat_kw(Keyword::Transaction) {
            return self.fail_at(
                self.pos,
                ErrorCode::SyntaxError,
                "expected TRANSACTION after START",
            );
        }
        let mode = self.parse_optional_transaction_mode()?;
        Ok(Statement::Begin { mode })
    }

    /** Parse `COMMIT [TRANSACTION]`. */
    fn parse_commit(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Commit)?;
        let _ = self.eat_kw(Keyword::Transaction);
        Ok(Statement::Commit)
    }

    /** Parse `ROLLBACK [TRANSACTION] [TO [SAVEPOINT] name]`. */
    fn parse_rollback(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Rollback)?;
        let _ = self.eat_kw(Keyword::Transaction);
        if self.eat_kw(Keyword::To) {
            if self.at_ident_eq("savepoint") {
                self.bump();
            }
            let name = self.parse_ident()?;
            return Ok(Statement::RollbackToSavepoint(name));
        }
        Ok(Statement::Rollback)
    }

    /** Parse `SAVEPOINT name`. */
    fn parse_savepoint(&mut self) -> Result<Statement> {
        self.bump();
        let name = self.parse_ident()?;
        Ok(Statement::Savepoint(name))
    }

    /** Parse `RELEASE [SAVEPOINT] name`. */
    fn parse_release_savepoint(&mut self) -> Result<Statement> {
        self.bump();
        if self.at_ident_eq("savepoint") {
            self.bump();
        }
        let name = self.parse_ident()?;
        Ok(Statement::ReleaseSavepoint(name))
    }

    /** Parse an optional `READ WRITE | READ ONLY` access mode. */
    fn parse_optional_transaction_mode(&mut self) -> Result<Option<crate::TransactionMode>> {
        if self.at_ident_eq("read") {
            return self.parse_transaction_mode().map(Some);
        }
        Ok(None)
    }

    /** Parse a required `READ WRITE | READ ONLY` access mode. */
    fn parse_transaction_mode(&mut self) -> Result<crate::TransactionMode> {
        if !self.at_ident_eq("read") {
            return self.error("expected READ WRITE or READ ONLY");
        }
        self.bump();
        if self.at_ident_eq("write") {
            self.bump();
            Ok(crate::TransactionMode::ReadWrite)
        } else if self.eat_kw(Keyword::Only) {
            Ok(crate::TransactionMode::ReadOnly)
        } else {
            self.error("expected WRITE or ONLY after READ")
        }
    }

    // --- prepared statements --------------------------------------------------

    /**
     * Parse `PREPARE name [(type1, type2, ...)] AS <statement>`.
     *
     * # Errors
     *
     * Returns a parse error when the name, parameter type list, `AS`, or inner
     * statement is malformed.
     */
    fn parse_prepare(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Prepare)?;
        let name = self.parse_ident()?;
        let mut param_types = Vec::new();
        if self.eat(&TokenKind::LParen) && !self.eat(&TokenKind::RParen) {
            loop {
                param_types.push(self.parse_type_name()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RParen, "')' after PREPARE parameter types")?;
        }
        self.expect_kw(Keyword::As)?;
        let statement = Box::new(self.parse_statement()?);
        Ok(Statement::Prepare {
            name,
            param_types,
            statement,
        })
    }

    /**
     * Parse `EXECUTE name [(arg1, arg2, ...)]`.
     *
     * # Errors
     *
     * Returns a parse error when the name or argument list is malformed.
     */
    fn parse_execute(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Execute)?;
        let name = self.parse_ident()?;
        let mut args = Vec::new();
        if self.eat(&TokenKind::LParen) && !self.eat(&TokenKind::RParen) {
            loop {
                args.push(self.parse_expr()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RParen, "')' after EXECUTE arguments")?;
        }
        Ok(Statement::Execute { name, args })
    }

    /**
     * Parse `DEALLOCATE [PREPARE] { ALL | name }`.
     *
     * # Errors
     *
     * Returns a parse error when the target name or `ALL` is missing.
     */
    fn parse_deallocate(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Deallocate)?;
        let _ = self.eat_kw(Keyword::Prepare);
        if self.eat_kw(Keyword::All) {
            Ok(Statement::Deallocate { name: None })
        } else {
            let name = self.parse_ident()?;
            Ok(Statement::Deallocate { name: Some(name) })
        }
    }

    /**
     * Parse optional `EXPLAIN` modifiers immediately after the `EXPLAIN` keyword:
     *
     * - `EXPLAIN <stmt>` -> `ExplainOptions::default()` (`analyze: false, format: None, io: false`)
     * - `EXPLAIN ANALYZE <stmt>` -> `ExplainOptions { analyze: true, format: None, io: true }`
     * - `EXPLAIN ANALYZE (FORMAT JSON|TREE|TEXT [, IO|BUFFERS [TRUE|FALSE]]) <stmt>`
     * - `EXPLAIN (ANALYZE [TRUE|FALSE], FORMAT JSON|TREE|TEXT, IO [TRUE|FALSE], BUFFERS [TRUE|FALSE]) <stmt>`
     *
     * Parenthesized queries such as `EXPLAIN (SELECT 1)` and `EXPLAIN ANALYZE (SELECT 1)`
     * are left unconsumed so the following statement or query parser handles them.
     *
     * # Errors
     *
     * Returns `SYNTAX_ERROR` (or `INCOMPLETE_INPUT` at end of input) for `EXPLAIN QUERY ...`,
     * an empty option list `EXPLAIN ()`, an unknown or duplicate option, or an invalid
     * option value.
     */
    pub(crate) fn parse_explain_options(&mut self) -> Result<ExplainOptions> {
        if self.check_kw(Keyword::Query) {
            return self.error("unexpected QUERY after EXPLAIN");
        }
        let leading_analyze = self.eat_kw(Keyword::Analyze);
        let mut options = if leading_analyze {
            ExplainOptions {
                analyze: true,
                format: None,
                io: true,
            }
        } else {
            ExplainOptions::default()
        };

        // Leave parenthesized queries like `EXPLAIN (SELECT 1)` unconsumed.
        if self.check(&TokenKind::LParen) && self.paren_query_end(0).is_none() {
            self.bump(); // '('
            if self.check(&TokenKind::RParen) {
                return self.error("EXPLAIN option list cannot be empty");
            }
            let mut seen_analyze = leading_analyze;
            let mut seen_format = false;
            let mut seen_io = false;
            loop {
                if self.eat_kw(Keyword::Analyze) {
                    if seen_analyze {
                        return self.error("duplicate ANALYZE option in EXPLAIN");
                    }
                    seen_analyze = true;
                    options.analyze = self.parse_opt_explain_bool()?;
                } else if self.at_ident_eq("format") {
                    if seen_format {
                        return self.error("duplicate FORMAT option in EXPLAIN");
                    }
                    self.bump();
                    seen_format = true;
                    options.format = Some(self.parse_explain_format()?);
                } else if self.at_ident_eq("io") || self.at_ident_eq("buffers") {
                    if seen_io {
                        return self.error("duplicate IO / BUFFERS option in EXPLAIN");
                    }
                    self.bump();
                    seen_io = true;
                    options.io = self.parse_opt_explain_bool()?;
                } else {
                    return self.error("expected EXPLAIN option (ANALYZE, FORMAT, IO, or BUFFERS)");
                }
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RParen, "')' after EXPLAIN options")?;
        }

        Ok(options)
    }

    /**
     * Parse an optional boolean value (`TRUE` or `FALSE`) for a boolean `EXPLAIN` option.
     * Omitting the value before `,` or `)` defaults to `true`.
     */
    fn parse_opt_explain_bool(&mut self) -> Result<bool> {
        if self.check(&TokenKind::Comma) || self.check(&TokenKind::RParen) {
            return Ok(true);
        }
        if self.at_ident_eq("true") {
            self.bump();
            Ok(true)
        } else if self.at_ident_eq("false") {
            self.bump();
            Ok(false)
        } else {
            self.error("expected TRUE or FALSE for EXPLAIN option")
        }
    }

    /** Parse the format name (`TREE`, `TEXT`, or `JSON`) after `FORMAT` in `EXPLAIN (...)`. */
    fn parse_explain_format(&mut self) -> Result<ExplainFormat> {
        if self.at_ident_eq("tree") {
            self.bump();
            Ok(ExplainFormat::Tree)
        } else if self.at_ident_eq("text") {
            self.bump();
            Ok(ExplainFormat::Text)
        } else if self.at_ident_eq("json") {
            self.bump();
            Ok(ExplainFormat::Json)
        } else {
            self.error("expected TREE, TEXT, or JSON after FORMAT in EXPLAIN")
        }
    }

    // --- utility statements ---------------------------------------------------
}

/** Test helper: parse a program and return just its first statement. */
#[cfg(test)]
pub(crate) fn parse_one(sql: &str) -> Result<Statement> {
    let ast = parse_program(sql)?;
    match ast.statements.into_iter().next() {
        Some(s) => Ok(s),
        None => Err(Error::new(ErrorCode::SyntaxError, "no statement")),
    }
}

/** Parse a single standalone expression (used by the precedence tests). */
#[cfg(test)]
pub(crate) fn parse_expr_str(sql: &str) -> Result<crate::ast_expr::Expr> {
    let mut p = Parser::new(sql)?;
    let e = p.parse_expr()?;
    if !p.at_eof() {
        return p.error("trailing tokens after expression");
    }
    Ok(e)
}
