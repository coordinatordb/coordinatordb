use coordinator::{Connection, Value};
use coordinator_sql::{Keyword, Token, TokenKind, is_ident_continue, is_ident_start, tokenize};
use std::cmp::Ordering;

/** The completions of the word at the cursor. */
#[derive(Debug, Default, PartialEq)]
pub struct Completion {
    /** Byte offset in the text where the word to replace starts. */
    pub start: usize,
    /** The replacements, sorted ignoring ASCII case and quotes, without duplicates. */
    pub candidates: Vec<String>,
}

/**
 * Complete the word that ends at byte offset `cursor` of `text`.
 *
 * `text` is the statement being typed, including any text after the cursor;
 * the names come from `db`, the session's own connection. Catalog queries that
 * fail (for example on a table that does not exist) contribute no names; they do
 * not fail the completion.
 *
 * # Returns
 *
 * The start of the word and its candidates. No candidates (with `start` equal to
 * `cursor`) when the cursor is inside a string literal or a comment, after `AS`,
 * right after a literal or a closing quote or bracket, or when the text before
 * the word has a lexical error.
 *
 * # Panics
 *
 * When `cursor` is past the end of `text` or not on a character boundary;
 * `protocol::decode_request` guarantees both for a received request.
 *
 * # Examples
 *
 * ```text
 * CREATE TABLE users(id, name);
 * complete(db, "SELECT * FROM us", 16)      -> { start: 14, candidates: ["users"] }
 * complete(db, "SELECT na FROM users", 9)   -> { start: 7, candidates: ["name", "natural"] }
 * complete(db, "SELECT u. FROM users u", 9) -> { start: 9, candidates: ["id", "name"] }
 * ```
 */
pub fn complete(db: &mut Connection, text: &str, cursor: usize) -> Completion {
    let none = Completion {
        start: cursor,
        candidates: Vec::new(),
    };
    let head = &text[..cursor];
    let Some((start, quote)) = locate_word(head) else {
        return none;
    };
    // Only what precedes the word decides its context. A lexical error there means
    // the statement is broken before the cursor; there is nothing sensible to offer.
    let Ok(before) = tokenize(&text[..start]) else {
        return none;
    };
    let before = current_statement(&before[..before.len() - 1]);
    if start == cursor
        && before
            .last()
            .is_some_and(|token| token.end == start && glues_to_next(&token.kind))
    {
        // `'abc'|` or `count(*)|`: a word typed here would merge with that token.
        return none;
    }
    // The whole statement, after the cursor too, names the tables whose columns are
    // offered; only the contexts that offer columns read it.
    let refs = || match tokenize(text) {
        Ok(tokens) => table_refs(statement_around(&tokens, start), text, start),
        // The whole text does not tokenize when the word is an unclosed quote that
        // swallows the rest: read the parts before the word and after the cursor.
        Err(_) => {
            let mut refs = table_refs(before, text, start);
            let tail = &text[cursor..];
            if let Ok(tokens) = tokenize(tail) {
                // No token of the tail is the word, so nothing is skipped there.
                refs.extend(table_refs(statement_around(&tokens, 0), tail, usize::MAX));
            }
            refs
        }
    };

    let raw = &head[start..];
    let prefix = match quote {
        Some(delimiter) => unquote_prefix(&raw[1..], delimiter),
        None => raw.to_owned(),
    };
    let mut out = Candidates::new(&prefix, quote);
    let mut catalog = Catalog { db, schemas: None };
    match context(before, text) {
        Context::Member { schema, name } => {
            let refs = refs();
            let (table_schema, table) = resolve(&refs, schema.as_deref(), &name);
            for column in catalog.columns(table_schema, table) {
                out.push_name(&column);
            }
            if let Some(database) = schema
                .is_none()
                .then(|| catalog.database_of(&name))
                .flatten()
            {
                out.push_tables_of(&mut catalog, &database);
            }
        }
        Context::Table => out.push_tables(&mut catalog, true),
        Context::Format { input } => {
            for info in coordinator_fileformat::format::FORMATS {
                let available = if input {
                    info.is_input()
                } else {
                    info.is_output
                };
                if available {
                    out.push_name(info.name);
                }
            }
        }
        Context::Setting => {
            for setting in coordinator::QUERY_SETTINGS {
                out.push_name(setting.name);
            }
        }
        Context::NewName => return none,
        Context::Any => {
            out.push_keywords();
            out.push_rbac_keywords(before, text);
            out.push_tables(&mut catalog, false);
            for table in &refs() {
                for column in catalog.columns(table.schema.as_deref(), &table.name) {
                    out.push_name(&column);
                }
            }
        }
    }
    Completion {
        start,
        candidates: out.finish(),
    }
}

/**
 * Find the word that ends at the end of `head`.
 *
 * # Returns
 *
 * The byte offset where the word starts and, for an unclosed quoted identifier,
 * its opening delimiter (`"`, `` ` ``, or `[`). An empty word starts at the end of
 * `head`. `None` when no word can be completed here: inside a string literal or a
 * comment, or when the identifier-like run starts like a number or a parameter
 * (`12ab`, `$name`).
 */
fn locate_word(head: &str) -> Option<(usize, Option<u8>)> {
    match trailing_state(head) {
        Trailing::Code => {
            let bytes = head.as_bytes();
            // Non-ASCII bytes continue an identifier, so this stops on an ASCII byte and
            // `start` is always a character boundary.
            let start = bytes
                .iter()
                .rposition(|&byte| !is_ident_continue(byte))
                .map_or(0, |index| index + 1);
            match bytes.get(start) {
                Some(&first) if !is_ident_start(first) => None,
                _ => Some((start, None)),
            }
        }
        Trailing::Quoted(start) => Some((start, Some(head.as_bytes()[start]))),
        Trailing::Literal | Trailing::Comment => None,
    }
}

/** What the end of a text is inside of. */
#[derive(Debug, PartialEq)]
enum Trailing {
    /** Ordinary SQL. */
    Code,
    /** An unclosed quoted identifier that starts at this byte offset. */
    Quoted(usize),
    /** An unclosed string or blob literal. */
    Literal,
    /** A `--` comment or an unclosed `/* */` comment. */
    Comment,
}

/**
 * Scan `text` for quotes and comments, by the tokenizer's rules: `'` strings and
 * `"` / `` ` `` identifiers end at an undoubled closing quote, `[` identifiers at
 * the first `]`, `--` comments at a newline, `/*` comments at `*/`.
 *
 * The tokenizer itself only reports that something is unterminated, not where it
 * starts, and the start is exactly what completion needs.
 */
fn trailing_state(text: &str) -> Trailing {
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let rest = &bytes[index + 1..];
        index = match (bytes[index], rest.first()) {
            (b'\'', _) => match closing_string_quote(bytes, index + 1) {
                Some(end) => end,
                None => return Trailing::Literal,
            },
            (quote @ (b'"' | b'`'), _) => match closing_quote(bytes, index + 1, quote) {
                Some(end) => end,
                None => return Trailing::Quoted(index),
            },
            (b'[', _) => match rest.iter().position(|&byte| byte == b']') {
                Some(offset) => index + offset + 2,
                None => return Trailing::Quoted(index),
            },
            (b'-', Some(b'-')) => match rest.iter().position(|&byte| byte == b'\n') {
                Some(offset) => index + offset + 2,
                None => return Trailing::Comment,
            },
            (b'/', Some(b'*')) => match rest[1..].windows(2).position(|pair| pair == b"*/") {
                Some(offset) => index + offset + 4,
                None => return Trailing::Comment,
            },
            _ => index + 1,
        };
    }
    Trailing::Code
}

/**
 * The offset just past the `'` that closes a SQL string literal starting at `from`,
 * recognizing both `''` and backslash escapes (`\'`, `\\`) matching the SQL tokenizer.
 */
fn closing_string_quote(bytes: &[u8], mut i: usize) -> Option<usize> {
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => {
                if i + 1 >= bytes.len() {
                    return None;
                }
                i += 2;
            }
            b'\'' => {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                } else {
                    return Some(i + 1);
                }
            }
            _ => i += 1,
        }
    }
    None
}

/**
 * The offset just past the quote that closes a quoted run starting at `from`, where
 * a doubled `quote` stands for one quote character; `None` when it is not closed.
 */
fn closing_quote(bytes: &[u8], mut from: usize, quote: u8) -> Option<usize> {
    loop {
        let at = from + bytes[from..].iter().position(|&byte| byte == quote)?;
        if bytes.get(at + 1) != Some(&quote) {
            return Some(at + 1);
        }
        from = at + 2;
    }
}

/**
 * The typed part of an unclosed quoted identifier, after its opening `delimiter`,
 * with doubled quotes collapsed (`my ""x` is `my "x`). A `[` identifier has no
 * escapes.
 */
fn unquote_prefix(typed: &str, delimiter: u8) -> String {
    match delimiter {
        b'"' => typed.replace("\"\"", "\""),
        b'`' => typed.replace("``", "`"),
        _ => typed.to_owned(),
    }
}

/**
 * `true` for a token that a word typed right after it would merge with: a name, a
 * keyword, a literal, `)`, or `]`. Punctuation and operators separate.
 */
fn glues_to_next(kind: &TokenKind) -> bool {
    matches!(
        kind,
        TokenKind::Number(_)
            | TokenKind::Str(_)
            | TokenKind::Blob(_)
            | TokenKind::Ident
            | TokenKind::QuotedIdent { .. }
            | TokenKind::Keyword(_)
            | TokenKind::RParen
            | TokenKind::RBracket
    )
}

/**
 * The tokens of the last statement in `tokens`: everything after the last `;`.
 */
fn current_statement(tokens: &[Token]) -> &[Token] {
    let from = tokens
        .iter()
        .rposition(|token| token.kind == TokenKind::Semicolon)
        .map_or(0, |index| index + 1);
    &tokens[from..]
}

/**
 * The tokens of the statement that contains byte offset `at`: from the last `;`
 * that ends at or before `at` up to the next `;` or the end.
 */
fn statement_around(tokens: &[Token], at: usize) -> &[Token] {
    let is_end = |token: &Token| matches!(token.kind, TokenKind::Semicolon | TokenKind::Eof);
    let from = tokens
        .iter()
        .rposition(|token| token.kind == TokenKind::Semicolon && token.end <= at)
        .map_or(0, |index| index + 1);
    let to = tokens[from..]
        .iter()
        .position(is_end)
        .map_or(tokens.len(), |offset| from + offset);
    &tokens[from..to]
}

/** The token at `index` read as a name, or `None` when it cannot be one. */
fn name_at(tokens: &[Token], src: &str, index: usize) -> Option<String> {
    let token = tokens.get(index)?;
    match &token.kind {
        TokenKind::Ident => Some(token.text(src).to_owned()),
        TokenKind::QuotedIdent { value, .. } => Some(value.clone()),
        TokenKind::Keyword(keyword) if keyword.can_be_identifier() => {
            Some(token.text(src).to_owned())
        }
        _ => None,
    }
}

/** `true` when the token at `index` is `keyword`. */
fn is_keyword(tokens: &[Token], index: usize, keyword: Keyword) -> bool {
    tokens
        .get(index)
        .is_some_and(|token| token.kind == TokenKind::Keyword(keyword))
}

/** `true` for `CREATE [UNIQUE | TEMP ...] INDEX` and `CREATE [TEMP ...] TRIGGER`. */
fn creates_index_or_trigger(statement: &[Token]) -> bool {
    is_keyword(statement, 0, Keyword::Create)
        && statement.iter().skip(1).take(3).any(|token| {
            matches!(
                token.kind,
                TokenKind::Keyword(Keyword::Index | Keyword::Trigger)
            )
        })
}

/** Where the word stands, which decides what kind of names it may be. */
#[derive(Debug, PartialEq)]
enum Context {
    /** After `[schema.]name.`: a column of that table, or a table of schema `name`. */
    Member {
        schema: Option<String>,
        name: String,
    },
    /** A table or view name. */
    Table,
    /** A registered input or output format after FORMAT. */
    Format { input: bool },
    /** A query setting after SET, SETTINGS, or an assignment-list comma. */
    Setting,
    /** A new name being introduced (after `AS`). */
    NewName,
    /** Any other place in a statement. */
    Any,
}

/** Decide the [`Context`] of a word from the statement tokens that precede it. */
fn context(before: &[Token], src: &str) -> Context {
    let Some(last) = before.last() else {
        return Context::Any;
    };
    let at = before.len() - 1;
    if last.text(src).eq_ignore_ascii_case("format") && clause_prefix(before) {
        return Context::Format {
            input: is_keyword(before, 0, Keyword::Insert),
        };
    }
    if last.text(src).eq_ignore_ascii_case("settings") && clause_prefix(before) {
        return Context::Setting;
    }
    match &last.kind {
        TokenKind::Keyword(Keyword::Set) if at == 0 => Context::Setting,
        TokenKind::Dot => match at
            .checked_sub(1)
            .and_then(|index| name_at(before, src, index))
        {
            Some(name) => {
                let schema = (at >= 3 && before[at - 2].kind == TokenKind::Dot)
                    .then(|| name_at(before, src, at - 3))
                    .flatten();
                Context::Member { schema, name }
            }
            None => Context::Any,
        },
        TokenKind::Keyword(Keyword::From | Keyword::Join | Keyword::Into | Keyword::Update)
        | TokenKind::Keyword(Keyword::Table | Keyword::View) => Context::Table,
        TokenKind::Keyword(Keyword::On) if creates_index_or_trigger(before) => Context::Table,
        // `DROP TABLE IF EXISTS |`
        TokenKind::Keyword(Keyword::Exists)
            if at >= 2
                && is_keyword(before, at - 1, Keyword::If)
                && (is_keyword(before, at - 2, Keyword::Table)
                    || is_keyword(before, at - 2, Keyword::View)) =>
        {
            Context::Table
        }
        TokenKind::Keyword(Keyword::As) => Context::NewName,
        TokenKind::Comma if in_settings(&before[..at], src) => Context::Setting,
        TokenKind::Comma if in_from_list(&before[..at]) => Context::Table,
        _ => Context::Any,
    }
}

/** Inspect top-level tokens so completion neither parses incomplete SQL nor records errors. */
fn clause_prefix(tokens: &[Token]) -> bool {
    let Some(at) = tokens.len().checked_sub(2) else {
        return false;
    };
    let ends_expression = match &tokens[at].kind {
        TokenKind::Ident
        | TokenKind::QuotedIdent { .. }
        | TokenKind::Number(_)
        | TokenKind::Str(_)
        | TokenKind::Blob(_)
        | TokenKind::RParen
        | TokenKind::RBracket => true,
        TokenKind::Keyword(Keyword::Table | Keyword::View) => false,
        TokenKind::Keyword(keyword) => keyword.can_be_identifier() || *keyword == Keyword::Null,
        TokenKind::Star => {
            at > 0
                && matches!(
                    tokens[at - 1].kind,
                    TokenKind::Dot
                        | TokenKind::Comma
                        | TokenKind::Keyword(Keyword::Select | Keyword::Distinct | Keyword::All)
                )
        }
        _ => false,
    };
    if !ends_expression {
        return false;
    }
    let mut depth = 0usize;
    for token in &tokens[..tokens.len() - 1] {
        match token.kind {
            TokenKind::LParen | TokenKind::LBracket => depth += 1,
            TokenKind::RParen | TokenKind::RBracket if depth == 0 => return false,
            TokenKind::RParen | TokenKind::RBracket => depth -= 1,
            _ => {}
        }
    }
    depth == 0
}

/** Recognize a setting list without completing commas inside its value expressions. */
fn in_settings(tokens: &[Token], src: &str) -> bool {
    let mut depth = 0;
    for (index, token) in tokens.iter().enumerate().rev() {
        match token.kind {
            TokenKind::RParen | TokenKind::RBracket => depth += 1,
            TokenKind::LParen | TokenKind::LBracket if depth == 0 => return false,
            TokenKind::LParen | TokenKind::LBracket => depth -= 1,
            TokenKind::Keyword(Keyword::Set) if depth == 0 => return index == 0,
            _ if depth == 0
                && token.text(src).eq_ignore_ascii_case("settings")
                && clause_prefix(&tokens[..=index])
                && tokens
                    .get(index + 2)
                    .is_some_and(|token| token.kind == TokenKind::Eq) =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

/**
 * `true` when the tokens end inside a `FROM` list: walking back over names, `.`,
 * `AS`, and `,` reaches `FROM` (or `JOIN`) before anything else.
 */
fn in_from_list(tokens: &[Token]) -> bool {
    for token in tokens.iter().rev() {
        match token.kind {
            TokenKind::Keyword(Keyword::From | Keyword::Join) => return true,
            TokenKind::Ident
            | TokenKind::QuotedIdent { .. }
            | TokenKind::Dot
            | TokenKind::Comma
            | TokenKind::Keyword(Keyword::As) => {}
            TokenKind::Keyword(keyword) if keyword.can_be_identifier() => {}
            _ => return false,
        }
    }
    false
}

/** A table the statement names, as `[schema.]name [[AS] alias]`. */
#[derive(Debug, PartialEq)]
struct TableRef {
    schema: Option<String>,
    name: String,
    alias: Option<String>,
}

/**
 * The tables `statement` names after `FROM` (with its `,` list), `JOIN`, `INTO`,
 * `UPDATE`, `TABLE`, and `ON` of `CREATE INDEX` / `CREATE TRIGGER`. A reference
 * with a token that starts at `skip_at` holds the word being completed and is left
 * out.
 */
fn table_refs(statement: &[Token], src: &str, skip_at: usize) -> Vec<TableRef> {
    let on_names_a_table = creates_index_or_trigger(statement);
    let mut refs = Vec::new();
    let mut index = 0;
    while index < statement.len() {
        let list = match statement[index].kind {
            TokenKind::Keyword(Keyword::From) => true,
            TokenKind::Keyword(
                Keyword::Join | Keyword::Into | Keyword::Update | Keyword::Table,
            ) => false,
            TokenKind::Keyword(Keyword::On) if on_names_a_table => false,
            _ => {
                index += 1;
                continue;
            }
        };
        index += 1;
        // `TABLE IF NOT EXISTS t`, `TABLE IF EXISTS t`
        if is_keyword(statement, index, Keyword::If) {
            index += if is_keyword(statement, index + 1, Keyword::Not) {
                3
            } else {
                2
            };
        }
        while let Some((table, next)) = table_ref_at(statement, src, index) {
            if !statement[index..next]
                .iter()
                .any(|token| token.start == skip_at)
            {
                refs.push(table);
            }
            index = next;
            if !(list
                && statement
                    .get(index)
                    .is_some_and(|token| token.kind == TokenKind::Comma))
            {
                break;
            }
            index += 1;
        }
    }
    refs
}

/**
 * Read `[schema.]name [[AS] alias]` at `index`.
 *
 * # Returns
 *
 * The reference and the index just past it, or `None` when no name starts there
 * (a subquery, a keyword).
 */
fn table_ref_at(tokens: &[Token], src: &str, index: usize) -> Option<(TableRef, usize)> {
    let first = name_at(tokens, src, index)?;
    let qualified = tokens
        .get(index + 1)
        .is_some_and(|token| token.kind == TokenKind::Dot);
    let (schema, name, mut next) =
        match qualified.then(|| name_at(tokens, src, index + 2)).flatten() {
            Some(name) => (Some(first), name, index + 3),
            None => (None, first, index + 1),
        };
    let is_final_kw = |idx: usize| {
        tokens.get(idx).is_some_and(|token| {
            token.kind == TokenKind::Ident && token.text(src).eq_ignore_ascii_case("final")
        })
    };
    if is_final_kw(next) {
        next += 1;
    }
    let alias = match tokens.get(next).map(|token| &token.kind) {
        Some(TokenKind::Keyword(Keyword::As)) => {
            next += 1;
            let alias = name_at(tokens, src, next);
            next += usize::from(alias.is_some());
            alias
        }
        // Without `AS` only a plain or quoted name is an alias: a keyword here is the
        // next clause (`WHERE`, `JOIN`, `SET`, ...).
        Some(TokenKind::Ident | TokenKind::QuotedIdent { .. }) => {
            next += 1;
            name_at(tokens, src, next - 1)
        }
        _ => None,
    };
    if is_final_kw(next) {
        next += 1;
    }
    Some((
        TableRef {
            schema,
            name,
            alias,
        },
        next,
    ))
}

/**
 * The table that `[schema.]name.` denotes: an alias of the statement, else a table
 * of the statement with that name (keeping its schema), else the table `name`
 * itself in `schema`.
 */
fn resolve<'a>(
    refs: &'a [TableRef],
    schema: Option<&'a str>,
    name: &'a str,
) -> (Option<&'a str>, &'a str) {
    if schema.is_none() {
        let by_alias = refs.iter().find(|table| {
            table
                .alias
                .as_deref()
                .is_some_and(|alias| alias.eq_ignore_ascii_case(name))
        });
        let by_name = || {
            refs.iter()
                .find(|table| table.alias.is_none() && table.name.eq_ignore_ascii_case(name))
        };
        if let Some(table) = by_alias.or_else(by_name) {
            return (table.schema.as_deref(), &table.name);
        }
    }
    (schema, name)
}

/**
 * The session's names, read with catalog queries on its connection. Each query
 * runs only when the context needs it; the schema list is read at most once.
 */
struct Catalog<'a> {
    db: &'a mut Connection,
    schemas: Option<Vec<String>>,
}

impl Catalog<'_> {
    fn schemas(&mut self) -> &[String] {
        if self.schemas.is_none() {
            self.schemas = Some(names(
                self.db,
                "SELECT object_name FROM system.database_catalog",
                "object_name",
            ));
        }
        self.schemas.as_deref().unwrap_or_default()
    }

    fn database_of(&mut self, name: &str) -> Option<String> {
        if name == "system" {
            return Some(name.to_owned());
        }
        self.schemas()
            .iter()
            .find(|known| known.as_str() == name)
            .cloned()
    }

    /**
     * The tables and views of the database `schema` (`''` for the temporary ones);
     * without one, those an unqualified name finds: the temporary ones and those of
     * the current database.
     */
    fn tables(&mut self, schema: Option<&str>) -> Vec<String> {
        let sql = match schema {
            Some(schema) => format!(
                "SELECT object_name FROM system.table_catalog WHERE database_name = {}",
                quote_literal(schema)
            ),
            None => {
                "SELECT object_name FROM system.table_catalog WHERE database_name = current_database() OR is_session_scoped"
                    .to_owned()
            }
        };
        names(self.db, &sql, "object_name")
    }

    /**
     * The columns of `table`, in `schema` or, without one, wherever name resolution
     * finds it: the rows of `DESCRIBE`, `ALIAS` columns included.
     */
    fn columns(&mut self, schema: Option<&str>, table: &str) -> Vec<String> {
        let sql = match schema {
            Some(schema) => format!(
                "DESCRIBE {}.{}",
                quote_identifier(schema),
                quote_identifier(table)
            ),
            None => format!("DESCRIBE {}", quote_identifier(table)),
        };
        names(self.db, &sql, "name")
    }
}

/** Internal savepoint isolating best-effort completion queries from an active transaction. */
const COMPLETION_SAVEPOINT: &str = "__coordinatordb_complete_sp";

/**
 * Run `sql` and collect the string values of its `column` that are UTF-8, as every
 * name the catalog holds is. A failing query yields no names: completion is a
 * best-effort hint and never reports catalog errors or aborts an active transaction.
 */
fn names(db: &mut Connection, sql: &str, column: &str) -> Vec<String> {
    if db.is_tx_aborted() {
        return Vec::new();
    }
    // Inside an explicit transaction, a failed catalog lookup (e.g. `DESCRIBE` on a
    // partial or unknown qualifier) would otherwise transition the session to `Aborted`.
    // Guard the probe with a transient savepoint so failures roll back only the probe.
    let result = if db.in_transaction() {
        if db
            .execute(&format!("SAVEPOINT {COMPLETION_SAVEPOINT}"))
            .is_err()
        {
            return Vec::new();
        }
        let queried = db.query(sql);
        if queried.is_err() || db.is_tx_aborted() {
            let _ = db.execute(&format!("ROLLBACK TO SAVEPOINT {COMPLETION_SAVEPOINT}"));
        }
        let _ = db.execute(&format!("RELEASE SAVEPOINT {COMPLETION_SAVEPOINT}"));
        match queried {
            Ok(result) => result,
            Err(_) => return Vec::new(),
        }
    } else {
        match db.query(sql) {
            Ok(result) => result,
            Err(_) => return Vec::new(),
        }
    };
    let Some(index) = result.columns.iter().position(|name| name == column) else {
        return Vec::new();
    };
    result
        .rows
        .into_iter()
        .filter_map(|row| match row.into_iter().nth(index) {
            Some(Value::String(name)) => String::from_utf8(name.into_vec()).ok(),
            _ => None,
        })
        .collect()
}

/** `name` as a `"..."` identifier, with `"` doubled. */
fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/** `text` as a properly escaped SQL string literal. */
fn quote_literal(text: &str) -> String {
    coordinator_sql::quote_string(text.as_bytes())
}

/** The candidates being collected for one prefix. */
struct Candidates<'p> {
    /** The typed prefix without its opening quote and with escapes collapsed. */
    prefix: &'p str,
    /** The opening delimiter when the word is an unclosed quoted identifier. */
    quote: Option<u8>,
    out: Vec<String>,
}

impl<'p> Candidates<'p> {
    fn new(prefix: &'p str, quote: Option<u8>) -> Self {
        Candidates {
            prefix,
            quote,
            out: Vec::new(),
        }
    }

    /** `true` when `candidate` starts with the prefix, ignoring ASCII case. */
    fn matches(&self, candidate: &str) -> bool {
        starts_with_ignore_case(candidate, self.prefix)
    }

    /**
     * Add every keyword that matches, in the case of the prefix: lower case when the
     * prefix has lower-case letters and no upper-case ones, upper case otherwise. A
     * quoted word is never a keyword.
     */
    fn push_keywords(&mut self) {
        if self.quote.is_some() {
            return;
        }
        let lower = self.prefix.bytes().any(|byte| byte.is_ascii_lowercase())
            && !self.prefix.bytes().any(|byte| byte.is_ascii_uppercase());
        for keyword in Keyword::ALL {
            let spelling = keyword.as_str();
            if self.matches(spelling) {
                self.out.push(if lower {
                    spelling.to_ascii_lowercase()
                } else {
                    spelling.to_owned()
                });
            }
        }
    }

    /**
     * Add context-sensitive Wave 1 SQL RBAC keywords only where RBAC grammar applies so
     * ordinary `SELECT` / DML column completion is never polluted by non-reserved words.
     */
    fn push_rbac_keywords(&mut self, before: &[Token], src: &str) {
        if self.quote.is_some() {
            return;
        }
        let lower = self.prefix.bytes().any(|byte| byte.is_ascii_lowercase())
            && !self.prefix.bytes().any(|byte| byte.is_ascii_uppercase());
        let first_is = |word: &str| {
            before
                .first()
                .is_some_and(|t| t.text(src).eq_ignore_ascii_case(word))
        };
        let second_is = |word: &str| {
            before
                .get(1)
                .is_some_and(|t| t.text(src).eq_ignore_ascii_case(word))
        };
        let third_is = |word: &str| {
            before
                .get(2)
                .is_some_and(|t| t.text(src).eq_ignore_ascii_case(word))
        };
        let words: &[&str] = if before.is_empty() {
            &["GRANT", "REVOKE"]
        } else if before.len() == 1
            && (is_keyword(before, 0, Keyword::Create)
                || is_keyword(before, 0, Keyword::Alter)
                || is_keyword(before, 0, Keyword::Drop))
        {
            &["USER", "ROLE", "ROW", "SETTINGS", "QUOTA"]
        } else if before.len() == 2
            && (is_keyword(before, 0, Keyword::Create)
                || is_keyword(before, 0, Keyword::Alter)
                || is_keyword(before, 0, Keyword::Drop))
            && second_is("row")
        {
            &["POLICY"]
        } else if before.len() == 2
            && (is_keyword(before, 0, Keyword::Create)
                || is_keyword(before, 0, Keyword::Alter)
                || is_keyword(before, 0, Keyword::Drop))
            && second_is("settings")
        {
            &["PROFILE"]
        } else if before.len() == 1 && first_is("show") {
            &[
                "USERS", "ROLES", "GRANTS", "ROW", "SETTINGS", "QUOTAS", "QUOTA",
            ]
        } else if before.len() == 2 && first_is("show") && second_is("row") {
            &["POLICIES"]
        } else if before.len() == 2 && first_is("show") && second_is("settings") {
            &["PROFILES"]
        } else if before.len() == 2 && first_is("show") && second_is("quota") {
            &["CURRENT"]
        } else if before.len() == 2 && first_is("show") && is_keyword(before, 1, Keyword::Create) {
            &["USER", "ROLE", "ROW", "SETTINGS", "QUOTA"]
        } else if before.len() == 3
            && first_is("show")
            && is_keyword(before, 1, Keyword::Create)
            && third_is("row")
        {
            &["POLICY"]
        } else if before.len() == 3
            && first_is("show")
            && is_keyword(before, 1, Keyword::Create)
            && third_is("settings")
        {
            &["PROFILE"]
        } else if first_is("grant") || first_is("revoke") {
            &[
                "PRIVILEGES",
                "OPTION",
                "GRANT",
                "ADMIN",
                "DICTIONARY",
                "PROCEDURE",
                "ACCESS",
                "SYSTEM",
                "EXECUTE",
                "BACKUP",
                "RESTORE",
                "OPTIMIZE",
                "ALTER",
            ]
        } else if (is_keyword(before, 0, Keyword::Create)
            || is_keyword(before, 0, Keyword::Alter)
            || is_keyword(before, 0, Keyword::Drop))
            && (second_is("user") || second_is("role"))
        {
            &[
                "PASSWORD",
                "HASH",
                "VALID",
                "UNTIL",
                "ENABLE",
                "DISABLE",
                "ADMIN",
                "NOADMIN",
                "NONE",
                "RENAME",
                "CURRENT_USER",
            ]
        } else if (is_keyword(before, 0, Keyword::Create)
            || is_keyword(before, 0, Keyword::Alter)
            || is_keyword(before, 0, Keyword::Drop))
            && second_is("row")
            && third_is("policy")
        {
            &[
                "ON",
                "AS",
                "PERMISSIVE",
                "RESTRICTIVE",
                "FOR",
                "ALL",
                "SELECT",
                "INSERT",
                "UPDATE",
                "DELETE",
                "USING",
                "WITH",
                "CHECK",
                "TO",
                "EXCEPT",
                "NONE",
                "RENAME",
            ]
        } else if (is_keyword(before, 0, Keyword::Create)
            || is_keyword(before, 0, Keyword::Alter)
            || is_keyword(before, 0, Keyword::Drop))
            && second_is("settings")
            && third_is("profile")
        {
            &[
                "SETTINGS", "MIN", "MAX", "READONLY", "WRITABLE", "INHERIT", "TO", "EXCEPT",
                "NONE", "RENAME",
            ]
        } else if (is_keyword(before, 0, Keyword::Create)
            || is_keyword(before, 0, Keyword::Alter)
            || is_keyword(before, 0, Keyword::Drop))
            && second_is("quota")
        {
            &[
                "KEYED",
                "BY",
                "NONE",
                "USER_NAME",
                "CLIENT_KEY",
                "FOR",
                "RANDOMIZED",
                "INTERVAL",
                "MAX",
                "NO",
                "LIMITS",
                "TRACKING",
                "ONLY",
                "TO",
                "EXCEPT",
                "RENAME",
            ]
        } else if is_keyword(before, 0, Keyword::Set) && second_is("role") {
            &["ALL", "DEFAULT", "NONE"]
        } else if first_is("show") && second_is("grants") {
            &["FOR", "CURRENT_USER"]
        } else if (in_from_list(before)
            && before.last().is_some_and(|token| {
                !matches!(
                    token.kind,
                    TokenKind::Keyword(Keyword::From | Keyword::Join | Keyword::As)
                        | TokenKind::Comma
                        | TokenKind::Dot
                ) && !(token.kind == TokenKind::Ident
                    && token.text(src).eq_ignore_ascii_case("final"))
            }))
            || (first_is("optimize")
                && is_keyword(before, 1, Keyword::Table)
                && before.len() >= 3
                && !before.last().is_some_and(|token| {
                    token.kind == TokenKind::Ident && token.text(src).eq_ignore_ascii_case("final")
                }))
        {
            &["FINAL"]
        } else {
            &[]
        };
        for &spelling in words {
            if self.matches(spelling) {
                self.out.push(if lower {
                    spelling.to_ascii_lowercase()
                } else {
                    spelling.to_owned()
                });
            }
        }
    }

    /**
     * Add the tables and views an unqualified name finds; with `schemas`, also the
     * database names (where a table is expected, `aux.items` may follow).
     */
    fn push_tables(&mut self, catalog: &mut Catalog<'_>, schemas: bool) {
        for table in catalog.tables(None) {
            self.push_name(&table);
        }
        if schemas {
            for schema in catalog.schemas().to_vec() {
                self.push_name(&schema);
            }
        }
    }

    /** Add the tables and views of the database `schema`. */
    fn push_tables_of(&mut self, catalog: &mut Catalog<'_>, schema: &str) {
        for table in catalog.tables(Some(schema)) {
            self.push_name(&table);
        }
    }

    /**
     * Add `name` if it matches, written so that it parses as that name: in the
     * delimiter the user opened, or in `"..."` when it is not a plain identifier.
     * Names with control characters are skipped: they cannot be typed on one line.
     */
    fn push_name(&mut self, name: &str) {
        if !self.matches(name) || name.chars().any(char::is_control) {
            return;
        }
        let written = match self.quote {
            Some(b'[') if !name.contains(']') => format!("[{name}]"),
            Some(b'`') => format!("`{}`", name.replace('`', "``")),
            Some(_) => quote_identifier(name),
            None if needs_quotes(name) => quote_identifier(name),
            None => name.to_owned(),
        };
        self.out.push(written);
    }

    /**
     * The candidates sorted ignoring ASCII case and an opening quote (`"my table"`
     * sorts under `m`), without duplicates.
     */
    fn finish(mut self) -> Vec<String> {
        self.out.sort_unstable_by(|a, b| {
            compare_ignore_case(sort_key(a), sort_key(b)).then_with(|| a.cmp(b))
        });
        self.out.dedup();
        self.out
    }
}

/**
 * `true` when `name` must be quoted to parse as a name: it is not a plain
 * identifier by the tokenizer's rules, or it is a keyword that cannot stand for a
 * name (`select`, `from`, ...).
 */
fn needs_quotes(name: &str) -> bool {
    let bytes = name.as_bytes();
    let plain = bytes.first().is_some_and(|&first| is_ident_start(first))
        && bytes.iter().all(|&byte| is_ident_continue(byte));
    !plain || Keyword::lookup(name).is_some_and(|keyword| !keyword.can_be_identifier())
}

/** A candidate without its opening quote, the part it is sorted by. */
fn sort_key(candidate: &str) -> &str {
    candidate.strip_prefix(['"', '`', '[']).unwrap_or(candidate)
}

/** `text` starts with `prefix`, comparing ASCII letters without case. */
fn starts_with_ignore_case(text: &str, prefix: &str) -> bool {
    text.len() >= prefix.len()
        && text.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

/** Order two strings by their ASCII-lower-cased bytes. */
fn compare_ignore_case(a: &str, b: &str) -> Ordering {
    a.bytes()
        .map(|byte| byte.to_ascii_lowercase())
        .cmp(b.bytes().map(|byte| byte.to_ascii_lowercase()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session() -> Connection {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute(
            "CREATE TABLE users(id Int64 PRIMARY KEY, name String NULL, \"user email\" String NULL);
             CREATE TABLE orders(id Int64 PRIMARY KEY, user_id Int64 NULL, total Int64 NULL);
             CREATE VIEW big_orders AS SELECT * FROM orders WHERE total > 100;
             CREATE TABLE \"my table\"(x Int64 NULL);
             CREATE TABLE \"select\"(x Int64 NULL);
             CREATE TEMPORARY TABLE scratch(v Int64 NULL);
             CREATE DATABASE aux;
             CREATE TABLE aux.items(sku Int64 NULL, price Int64 NULL);",
        )
        .unwrap();
        db
    }

    /** Complete at the `^` in `marked` (the marker is removed from the text). */
    fn at(db: &mut Connection, marked: &str) -> Completion {
        let cursor = marked.find('^').expect("a ^ marks the cursor");
        let text = marked.replacen('^', "", 1);
        complete(db, &text, cursor)
    }

    /** The candidates at the `^` in `marked`. */
    fn candidates(db: &mut Connection, marked: &str) -> Vec<String> {
        at(db, marked).candidates
    }

    #[test]
    fn keywords_take_the_case_of_the_prefix() {
        let mut db = session();
        assert_eq!(candidates(&mut db, "upd^"), ["update"]);
        assert_eq!(candidates(&mut db, "UPD^"), ["UPDATE"]);
        assert_eq!(candidates(&mut db, "Upd^"), ["UPDATE"]);
        // The table named "select" matches too, quoted because SELECT is reserved.
        assert_eq!(candidates(&mut db, "sel^"), ["select", "\"select\""]);
        assert_eq!(
            at(&mut db, "SELECT 1; upd^"),
            Completion {
                start: 10,
                candidates: vec!["update".into()]
            }
        );
    }

    #[test]
    fn format_and_setting_names_follow_the_shared_registries() {
        let mut db = session();
        db.execute("CREATE TABLE preferences(format String, settings String)")
            .unwrap();
        for (sql, column) in [
            ("SELECT format ^ FROM preferences", "format"),
            ("SELECT settings ^ FROM preferences", "settings"),
            ("SELECT settings, fo^ FROM preferences", "format"),
            ("SELECT format settings, fo^ FROM preferences", "format"),
            ("SELECT * FROM preferences settings, pre^", "preferences"),
        ] {
            assert!(
                candidates(&mut db, sql).iter().any(|name| name == column),
                "{sql}"
            );
        }
        assert_eq!(candidates(&mut db, "SELECT 1 FORMAT jso^"), ["json_lines"]);
        assert_eq!(candidates(&mut db, "SELECT 1 FORMAT cha^"), ["chart"]);
        assert_eq!(
            candidates(&mut db, "INSERT INTO users FORMAT cha^"),
            Vec::<String>::new()
        );
        assert_eq!(
            candidates(&mut db, "SELECT 1 FORMAT one^"),
            ["one_field_per_line"]
        );
        assert_eq!(
            candidates(&mut db, "SELECT 1 FORMAT tsv^"),
            [
                "tsv",
                "tsv_with_column_names",
                "tsv_with_column_names_and_types"
            ]
        );
        assert_eq!(
            candidates(&mut db, "SELECT 1 FORMAT sql^"),
            Vec::<String>::new()
        );
        assert_eq!(
            candidates(&mut db, "INSERT INTO users FORMAT sql^"),
            ["sql_values"]
        );
        assert_eq!(
            candidates(&mut db, "INSERT INTO users FORMAT ta^"),
            Vec::<String>::new()
        );
        for prefix in [
            "msgpack",
            "tabseparated",
            "native",
            "jsoneachrow",
            "csvwithnames",
            "rowbinary",
            "prettycompact",
            "vertical",
            "values",
        ] {
            assert!(candidates(&mut db, &format!("SELECT 1 FORMAT {prefix}^")).is_empty());
        }
        let mut output_names = coordinator_fileformat::format::FORMATS
            .iter()
            .filter(|info| info.is_output)
            .map(|info| info.name.to_owned())
            .collect::<Vec<_>>();
        output_names.sort_by(|a, b| compare_ignore_case(a, b));
        assert_eq!(candidates(&mut db, "SELECT 1 FORMAT ^"), output_names);
        for (prefix, names) in [
            (
                "regexp_",
                vec![
                    "regexp_pattern",
                    "regexp_skip_unmatched_lines",
                    "regexp_value_format",
                ],
            ),
            (
                "protobuf_",
                vec![
                    "protobuf_generate_schema",
                    "protobuf_schema",
                    "protobuf_schema_directory",
                ],
            ),
            (
                "messagepack_",
                vec!["messagepack_columns_per_row", "messagepack_uuid_format"],
            ),
            (
                "chart_",
                vec![
                    "chart_bins",
                    "chart_color",
                    "chart_heading",
                    "chart_kind",
                    "chart_render",
                    "chart_series_column",
                    "chart_svg_height",
                    "chart_svg_width",
                    "chart_text_cols",
                    "chart_text_rows",
                    "chart_value_columns",
                    "chart_x_column",
                    "chart_y_columns",
                ],
            ),
            ("max_chart_", vec!["max_chart_rows"]),
        ] {
            for sql in [
                format!("SET {prefix}^"),
                format!("SELECT 1 SETTINGS {prefix}^"),
                format!("SELECT 1 SETTINGS max_workers = 1, {prefix}^"),
            ] {
                assert_eq!(candidates(&mut db, &sql), names, "{sql}");
            }
        }
    }

    #[test]
    fn table_names_follow_from_join_into_update_and_table() {
        let mut db = session();
        assert_eq!(candidates(&mut db, "SELECT * FROM us^"), ["users"]);
        assert_eq!(
            candidates(&mut db, "SELECT * FROM users JOIN o^"),
            ["orders"]
        );
        assert_eq!(
            candidates(&mut db, "SELECT * FROM users, b^"),
            ["big_orders"]
        );
        assert_eq!(candidates(&mut db, "INSERT INTO aux.it^"), ["items"]);
        assert_eq!(candidates(&mut db, "UPDATE sc^"), ["scratch"]);
        assert_eq!(candidates(&mut db, "DROP TABLE IF EXISTS u^"), ["users"]);
        assert_eq!(candidates(&mut db, "CREATE INDEX i ON o^"), ["orders"]);
        // Where a table is expected, databases are offered too, and keywords are not.
        assert_eq!(candidates(&mut db, "SELECT * FROM a^"), ["aux"]);
        let everything = candidates(&mut db, "SELECT * FROM ^");
        assert_eq!(
            everything,
            [
                "aux",
                "big_orders",
                "default",
                "\"my table\"",
                "orders",
                "scratch",
                "\"select\"",
                "system",
                "users"
            ]
        );
    }

    #[test]
    fn columns_come_from_the_tables_of_the_statement() {
        let mut db = session();
        // The table follows the cursor.
        assert_eq!(
            candidates(&mut db, "SELECT na^ FROM users"),
            ["name", "natural"]
        );
        assert_eq!(
            candidates(&mut db, "SELECT us^ FROM users"),
            ["\"user email\"", "users", "using"]
        );
        // `orders` is not named, so its `total` is not offered.
        assert_eq!(
            candidates(&mut db, "SELECT to^ FROM users"),
            ["to", "totals"]
        );
        assert_eq!(
            candidates(&mut db, "INSERT INTO orders(us^"),
            ["user_id", "users", "using"]
        );
        assert_eq!(
            candidates(&mut db, "UPDATE orders SET to^"),
            ["to", "total", "totals"]
        );
        assert_eq!(
            candidates(&mut db, "UPDATE orders SET total = 1, to^"),
            ["to", "total", "totals"]
        );
    }

    #[test]
    fn a_qualifier_selects_columns_or_tables() {
        let mut db = session();
        assert_eq!(
            candidates(&mut db, "SELECT u.^ FROM users AS u"),
            ["id", "name", "\"user email\""]
        );
        assert_eq!(
            candidates(
                &mut db,
                "SELECT o.t^ FROM users u JOIN orders o ON o.user_id = u.id"
            ),
            ["total"]
        );
        assert_eq!(candidates(&mut db, "SELECT users.n^ FROM users"), ["name"]);
        // A table the statement does not name yet.
        assert_eq!(candidates(&mut db, "SELECT orders.to^"), ["total"]);
        assert_eq!(candidates(&mut db, "SELECT default.users.n^"), ["name"]);
        assert_eq!(candidates(&mut db, "SELECT * FROM aux.^"), ["items"]);
        // Database names match exactly, as they do in queries.
        assert!(candidates(&mut db, "SELECT * FROM AUX.^").is_empty());
        assert_eq!(candidates(&mut db, "SELECT * FROM default.us^"), ["users"]);
        assert_eq!(
            candidates(&mut db, "SELECT * FROM SYSTEM.data^"),
            Vec::<String>::new()
        );
        // Temporary tables resolve without a database qualifier.
        assert_eq!(candidates(&mut db, "SELECT * FROM scratch^"), ["scratch"]);
        assert_eq!(
            candidates(&mut db, "SELECT * FROM system.data^"),
            ["data_formats", "data_parts", "database_catalog"]
        );
        assert_eq!(
            candidates(&mut db, "SELECT system.data_parts.object_n^"),
            ["object_name"]
        );
        assert!(candidates(&mut db, "SELECT * FROM system.parts^").is_empty());
        assert!(candidates(&mut db, "SELECT system.data_parts.part_name^").is_empty());
        assert_eq!(
            candidates(&mut db, "SELECT * FROM aux.items JOIN users ON items.p^"),
            ["price"]
        );
    }

    #[test]
    fn names_are_quoted_when_they_must_be() {
        let mut db = session();
        assert_eq!(candidates(&mut db, "SELECT * FROM my^"), ["\"my table\""]);
        assert_eq!(candidates(&mut db, "SELECT * FROM sel^"), ["\"select\""]);
        // The delimiter the user opened is kept and closed; the word starts at it.
        assert_eq!(
            at(&mut db, "SELECT * FROM \"my^"),
            Completion {
                start: 14,
                candidates: vec!["\"my table\"".into()]
            }
        );
        assert_eq!(candidates(&mut db, "SELECT * FROM [my t^"), ["[my table]"]);
        assert_eq!(candidates(&mut db, "SELECT * FROM `my^"), ["`my table`"]);
        assert_eq!(
            candidates(&mut db, "SELECT \"user e^ FROM users"),
            ["\"user email\""]
        );
    }

    #[test]
    fn nothing_is_offered_inside_literals_comments_or_new_names() {
        let mut db = session();
        assert_eq!(
            at(&mut db, "SELECT 'us^"),
            Completion {
                start: 10,
                candidates: vec![]
            }
        );
        assert!(candidates(&mut db, "SELECT x'0^").is_empty());
        assert!(candidates(&mut db, "SELECT 1 -- us^").is_empty());
        assert!(candidates(&mut db, "SELECT 1 /* us^").is_empty());
        assert!(candidates(&mut db, "SELECT * FROM users AS u^").is_empty());
        // Right after a literal or `)`, a word would merge with it.
        assert!(candidates(&mut db, "SELECT 'a'^").is_empty());
        assert!(candidates(&mut db, "SELECT count(*)^").is_empty());
        // A number or a parameter is not a word.
        assert!(candidates(&mut db, "SELECT 12ab^").is_empty());
        assert!(candidates(&mut db, "SELECT $us^").is_empty());
        // Closed comments and literals before the word do not matter.
        assert_eq!(
            candidates(&mut db, "SELECT 'it''s' /* a */ -- b\nFROM us^"),
            ["users"]
        );
    }

    #[test]
    fn table_completion_respects_the_current_database() {
        let mut db = session();
        assert_eq!(
            candidates(&mut db, "SELECT * FROM default.s^"),
            ["\"select\""]
        );
        assert!(candidates(&mut db, "SELECT * FROM ite^").is_empty());
        db.execute("USE aux").unwrap();
        assert_eq!(candidates(&mut db, "SELECT * FROM ite^"), ["items"]);
        assert_eq!(candidates(&mut db, "SELECT * FROM scratch^"), ["scratch"]);
    }

    #[test]
    fn the_start_is_an_offset_in_the_whole_text() {
        let mut db = session();
        assert_eq!(
            at(&mut db, "SELECT *\n  FROM us^"),
            Completion {
                start: 16,
                candidates: vec!["users".into()]
            }
        );
        // The cursor in the middle of a word completes the part before it.
        assert_eq!(
            at(&mut db, "SELECT * FROM us^ers"),
            Completion {
                start: 14,
                candidates: vec!["users".into()]
            }
        );
        // An empty word after punctuation starts at the cursor.
        assert_eq!(at(&mut db, "SELECT count(^").start, 13);
    }

    #[test]
    fn trailing_state_follows_the_tokenizer_rules() {
        assert_eq!(
            trailing_state("SELECT 'a''b' AS \"x\"\"y\" FROM [t]"),
            Trailing::Code
        );
        assert_eq!(trailing_state("SELECT 'a''"), Trailing::Literal);
        assert_eq!(trailing_state("SELECT \"a\"\"b"), Trailing::Quoted(7));
        assert_eq!(trailing_state("SELECT [a"), Trailing::Quoted(7));
        assert_eq!(trailing_state("SELECT 1 -- c\n, 2"), Trailing::Code);
        assert_eq!(trailing_state("SELECT 1 /* c */ /*/"), Trailing::Comment);
        assert_eq!(trailing_state("SELECT 1 /*/ */"), Trailing::Code);
        assert_eq!(trailing_state("SELECT 1 - -2"), Trailing::Code);
    }

    #[test]
    fn rbac_keywords_complete_in_rbac_contexts_only() {
        let mut db = session();
        assert!(candidates(&mut db, "GRA^").contains(&"GRANT".to_owned()));
        assert!(candidates(&mut db, "REV^").contains(&"REVOKE".to_owned()));
        assert!(candidates(&mut db, "CREATE US^").contains(&"USER".to_owned()));
        assert!(candidates(&mut db, "CREATE RO^").contains(&"ROLE".to_owned()));
        assert!(candidates(&mut db, "SHOW GR^").contains(&"GRANTS".to_owned()));
        assert!(candidates(&mut db, "SHOW US^").contains(&"USERS".to_owned()));
        assert!(candidates(&mut db, "SHOW RO^").contains(&"ROLES".to_owned()));
        assert!(
            candidates(&mut db, "CREATE USER alice WITH PASS^").contains(&"PASSWORD".to_owned())
        );
        assert!(candidates(&mut db, "SET ROLE NO^").contains(&"NONE".to_owned()));
    }

    #[test]
    fn failing_lookup_inside_active_transaction_does_not_abort_it() {
        let mut db = session();
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO users VALUES (1, 'ada', 'ada@example.com')")
            .unwrap();
        db.execute("CREATE TABLE tx_staged(tx_col Int64)").unwrap();
        db.execute("SAVEPOINT user_sp").unwrap();

        // Unknown table/alias qualifiers trigger failing DESCRIBE queries internally;
        // completion must isolate them and leave the active transaction intact.
        assert!(candidates(&mut db, "SELECT missing_alias.^").is_empty());
        assert!(candidates(&mut db, "SELECT ghost.col^ FROM nonexistent_table").is_empty());
        assert!(!db.is_tx_aborted());
        assert!(db.in_transaction());

        // Uncommitted objects from the same transaction remain visible to completion.
        assert_eq!(candidates(&mut db, "SELECT tx_staged.^"), ["tx_col"]);
        assert!(candidates(&mut db, "SELECT * FROM tx_^").contains(&"tx_staged".to_owned()));

        // Existing user savepoints and staged writes survive intact.
        db.execute("RELEASE SAVEPOINT user_sp").unwrap();
        db.execute("COMMIT").unwrap();
        let rows = db.query("SELECT id, name FROM users").unwrap().rows;
        assert_eq!(rows, vec![vec![Value::Int64(1), Value::string("ada")]]);
    }

    #[test]
    fn failing_lookup_inside_read_only_transaction_does_not_abort_it() {
        let mut db = session();
        db.execute("BEGIN READ ONLY").unwrap();
        assert!(candidates(&mut db, "SELECT u.^").is_empty());
        assert!(!db.is_tx_aborted());
        assert_eq!(candidates(&mut db, "SELECT users.n^"), ["name"]);
        assert_eq!(
            db.query("SELECT 1").unwrap().rows,
            vec![vec![Value::UInt64(1)]]
        );
        db.execute("COMMIT").unwrap();
    }
}
