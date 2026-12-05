use coordinator_sql::{
    ColumnPosition, Keyword, Setting, Statement, Token, TokenKind, parse, tokenize,
};
use coordinator_types::{DataType, Error, Result};

/**
 * Tokenize the stored schema `sql` of a page-1 row.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - `sql` does not tokenize; the message carries the tokenizer's.
 */
fn tokenize_stored(sql: &str) -> Result<Vec<Token>> {
    tokenize(sql).map_err(|e| {
        Error::format(format!(
            "stored schema sql does not tokenize: {}",
            e.message()
        ))
    })
}

pub(crate) fn splice_column_into_create(create_sql: &str, column_def: &str) -> Result<String> {
    let toks = tokenize_stored(create_sql)?;
    let open_idx = toks
        .iter()
        .position(|t| t.kind == TokenKind::LParen)
        .ok_or_else(|| Error::format("CREATE TABLE has no column list to add a column to"))?;

    // Walk the column list tracking paren depth. `at_item_start` marks the first
    // token of a depth-1 list item (immediately after the opening `(` or a depth-1
    // `,`). Stop at the first item that leads with a table-constraint keyword
    // (splice before it) or, failing that, at the closing `)`.
    let mut depth: usize = 0;
    let mut at_item_start = false;
    // (byte offset to splice at, whether it is before a table constraint).
    let mut splice: Option<(usize, bool)> = None;
    for (i, t) in toks.iter().enumerate().skip(open_idx) {
        match t.kind {
            TokenKind::LParen => {
                depth += 1;
                if depth == 1 {
                    at_item_start = true;
                }
                continue;
            }
            TokenKind::RParen => {
                depth -= 1;
                if depth == 0 {
                    splice = Some((t.start, false));
                    break;
                }
                continue;
            }
            TokenKind::Comma if depth == 1 => {
                at_item_start = true;
                continue;
            }
            _ => {}
        }
        if at_item_start && depth == 1 {
            at_item_start = false;
            if is_table_constraint_lead(&toks[i..], create_sql) {
                splice = Some((t.start, true));
                break;
            }
        }
    }
    let (pos, before_constraint) =
        splice.ok_or_else(|| Error::format("CREATE TABLE column list has no matching )"))?;

    // Both shapes leave exactly one ", " between the new column and its neighbours;
    // only which side carries the separator differs:
    //   before a constraint: "..., <col>, CONSTRAINT chk CHECK(...)"  (col + ", " before the item)
    //   before the ")":       "..., <col>)"            (", " + col before the paren)
    let mut out = String::with_capacity(create_sql.len() + column_def.len() + 2);
    out.push_str(&create_sql[..pos]);
    if before_constraint {
        out.push_str(column_def);
        out.push_str(", ");
    } else {
        out.push_str(", ");
        out.push_str(column_def);
    }
    out.push_str(&create_sql[pos..]);
    Ok(out)
}

/** Whether explicitly declared Nested columns expand into arrays, as the engine's `flatten_nested = 1`. */
const EXPAND_NESTED: bool = true;

/**
 * Flatten the `Nested` columns of a user's `CREATE TABLE` text under [`EXPAND_NESTED`]:
 * each column `n Nested(a T, b U) <rest>` becomes the columns
 * `"n.a" Array(T) <rest>, "n.b" Array(U) <rest>`, where `<rest>` (a `DEFAULT`, a
 * `COMMENT`, any constraint) is the column's text after its type, copied to each. An
 * element that is itself a `Nested` stays one column, `Array(Nested(...))`. Everything
 * else in the text is kept byte for byte.
 *
 * Only the statement a user writes is flattened: a `CREATE TABLE ... AS SELECT` whose
 * `SELECT` has a `Nested` column keeps it, so the engine calls this
 * for a `CREATE TABLE` with a column list only.
 *
 * # Returns
 *
 * The flattened text, or `None` when no column has a `Nested` type (also when a type
 * spelled `Nested(...)` does not parse: the table builder reports that error).
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - `create_sql` does not tokenize or has no balanced column list;
 *   it is the text of a statement the parser accepted.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::flatten_nested_columns;
 *
 * let sql = "CREATE TABLE t(id Int64, n Nested(a UInt8, b String) COMMENT 'c')";
 * assert_eq!(
 *     flatten_nested_columns(sql).unwrap().as_deref(),
 *     Some("CREATE TABLE t(id Int64, \"n.a\" Array(UInt8) COMMENT 'c', \"n.b\" Array(String) COMMENT 'c')"),
 * );
 * assert_eq!(flatten_nested_columns("CREATE TABLE t(id Int64)").unwrap(), None);
 * ```
 */
pub fn flatten_nested_columns(create_sql: &str) -> Result<Option<String>> {
    if !EXPAND_NESTED {
        return Ok(None);
    }
    let toks = tokenize(create_sql).map_err(|e| {
        Error::internal(format!(
            "CREATE TABLE cannot re-tokenize its own sql: {}",
            e.message()
        ))
    })?;
    let malformed = || Error::internal("CREATE TABLE has no balanced column list to flatten");
    let open_idx = toks
        .iter()
        .position(|t| t.kind == TokenKind::LParen)
        .ok_or_else(malformed)?;
    let close_idx = matching_close_paren(&toks, open_idx).map_err(|_| malformed())?;
    let mut out = String::with_capacity(create_sql.len());
    let mut cursor = 0;
    for (first, last) in depth1_items(&toks, open_idx, close_idx) {
        if let Some(columns) = flatten_nested_item(create_sql, &toks[first..=last]) {
            out.push_str(&create_sql[cursor..toks[first].start]);
            out.push_str(&columns.join(", "));
            cursor = toks[last].end;
        }
    }
    if cursor == 0 {
        return Ok(None);
    }
    out.push_str(&create_sql[cursor..]);
    Ok(Some(out))
}

/**
 * The column definitions the column definition `column_def` (the text after `ADD
 * [COLUMN]` of an `CHANGE TABLE`) flattens into, as [`flatten_nested_columns`] flattens a
 * column of a `CREATE TABLE`, or `None` when its type is not `Nested`.
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - `column_def` does not tokenize; it is the text of a statement
 *   the parser accepted.
 *
 * # Examples
 *
 * ```text
 * n Nested(a UInt8, b String)   ["\"n.a\" Array(UInt8)", "\"n.b\" Array(String)"]
 * c UInt8                       None
 * ```
 */
pub(crate) fn flatten_nested_column_def(column_def: &str) -> Result<Option<Vec<String>>> {
    let toks = tokenize(column_def).map_err(|e| {
        Error::internal(format!(
            "CHANGE TABLE cannot re-tokenize its own column: {}",
            e.message()
        ))
    })?;
    let end = toks
        .iter()
        .position(|t| is_terminator(&t.kind))
        .unwrap_or(toks.len());
    if end == 0 {
        return Ok(None);
    }
    Ok(flatten_nested_item(column_def, &toks[..end]))
}

/**
 * The flattened column definitions of the column-definition tokens `item` of `sql`
 * (see [`flatten_nested_columns`]), or `None` when it is not a column whose type parses
 * as a `Nested` type.
 */
fn flatten_nested_item(sql: &str, item: &[Token]) -> Option<Vec<String>> {
    let name = column_def_name(item, sql)?;
    let family = item.get(1)?;
    if family.kind != TokenKind::Ident
        || family.text(sql) != "Nested"
        || item.get(2)?.kind != TokenKind::LParen
    {
        return None;
    }
    let close = matching_close_paren(item, 2).ok()?;
    if !matches!(
        DataType::from_name(&sql[family.start..item[close].end]),
        Ok(DataType::Nested(_))
    ) {
        return None;
    }
    let rest = match item.get(close + 1) {
        Some(t) => &sql[t.start..item.last()?.end],
        None => "",
    };
    let mut columns = Vec::new();
    for (first, last) in depth1_items(item, 2, close) {
        // The type parsed, so each element is `name Type`.
        let element = match &item[first].kind {
            TokenKind::QuotedIdent { value, .. } => value.clone(),
            _ => item[first].text(sql).to_string(),
        };
        let ty = &sql[item.get(first + 1)?.start..item[last].end];
        let mut column = format!(
            "{} Array({ty})",
            quote_ident_if_needed(&format!("{name}.{element}"))
        );
        if !rest.is_empty() {
            column.push(' ');
            column.push_str(rest);
        }
        columns.push(column);
    }
    Some(columns)
}

/**
 * Recognize the first token of a table constraint in a depth-one list item.
 * PROJECTION also starts ordinary column definitions, so look ahead for its SELECT.
 */
fn is_table_constraint_lead(item: &[Token], sql: &str) -> bool {
    let Some(tok) = item.first() else {
        return false;
    };
    // PROJECTION remains a valid column name outside a projection declaration.
    if tok.kind == TokenKind::Ident && tok.text(sql).eq_ignore_ascii_case("projection") {
        return item.get(3).and_then(Token::keyword) == Some(Keyword::Select);
    }
    matches!(
        tok.keyword(),
        Some(
            Keyword::Constraint
                | Keyword::Index
                | Keyword::Primary
                | Keyword::Unique
                | Keyword::Check
                | Keyword::Foreign
        )
    )
}

pub(crate) fn rename_column_in_create(create_sql: &str, from: &str, to: &str) -> Result<String> {
    let toks = tokenize_stored(create_sql)?;
    let open_idx = toks
        .iter()
        .position(|t| t.kind == TokenKind::LParen)
        .ok_or_else(|| Error::format("CREATE TABLE has no column list"))?;
    let close_idx = matching_close_paren(&toks, open_idx)?;
    // Start inside the column list and continue through trailing storage clauses so
    // keys and lifecycle expressions use the new name. The table name stays untouched.
    let region = &toks[open_idx + 1..];
    let _ = close_idx;
    replace_matching_idents(create_sql, region, from, to)
}

pub(crate) fn remove_column_from_create(create_sql: &str, col: &str) -> Result<String> {
    let toks = tokenize_stored(create_sql)?;
    let open_idx = toks
        .iter()
        .position(|t| t.kind == TokenKind::LParen)
        .ok_or_else(|| Error::format("CREATE TABLE has no column list"))?;
    let close_idx = matching_close_paren(&toks, open_idx)?;
    let items = depth1_items(&toks, open_idx, close_idx);

    let target = items
        .iter()
        .position(|&(first, _)| {
            column_def_name(&toks[first..], create_sql)
                .is_some_and(|name| name.eq_ignore_ascii_case(col))
        })
        .ok_or_else(|| {
            Error::internal(format!(
                "the stored CREATE TABLE has no column \"{col}\" to drop"
            ))
        })?;

    if items.len() == 1 {
        return Err(Error::internal(format!(
            "cannot drop column \"{col}\": the stored CREATE TABLE has no other columns"
        )));
    }

    let (first, last) = items[target];
    // Delete the item together with exactly one adjoining comma so the surviving list
    // keeps a single ", " between each neighbour: a non-last item takes the comma and
    // gap AFTER it (up to the next item's first token); the last item takes the comma
    // and gap BEFORE it (from the previous item's last token).
    let (del_start, del_end) = if target + 1 < items.len() {
        (toks[first].start, toks[items[target + 1].0].start)
    } else {
        (toks[items[target - 1].1].end, toks[last].end)
    };

    let mut out = String::with_capacity(create_sql.len());
    out.push_str(&create_sql[..del_start]);
    out.push_str(&create_sql[del_end..]);
    Ok(out)
}

/**
 * Splice the column definition `column_def` into a stored `CREATE TABLE` at `position`: before
 * the first list item for `FIRST`, right after the item of a column for `AFTER`.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - `create_sql` does not tokenize or has no balanced column list.
 * * `INTERNAL_ERROR` - no list item leads with the column `AFTER` names, or the list is empty.
 */
pub(crate) fn splice_column_at(
    create_sql: &str,
    column_def: &str,
    position: &ColumnPosition,
) -> Result<String> {
    let toks = tokenize_stored(create_sql)?;
    let open_idx = toks
        .iter()
        .position(|t| t.kind == TokenKind::LParen)
        .ok_or_else(|| Error::format("CREATE TABLE has no column list"))?;
    let close_idx = matching_close_paren(&toks, open_idx)?;
    let items = depth1_items(&toks, open_idx, close_idx);
    let (at, text) = match position {
        ColumnPosition::First => {
            let first = items
                .first()
                .ok_or_else(|| Error::internal("the stored CREATE TABLE has no columns"))?;
            (toks[first.0].start, format!("{column_def}, "))
        }
        ColumnPosition::After(name) => {
            let item = items
                .iter()
                .find(|&&(first, _)| {
                    column_def_name(&toks[first..], create_sql)
                        .is_some_and(|n| n.eq_ignore_ascii_case(name))
                })
                .ok_or_else(|| {
                    Error::internal(format!("the stored CREATE TABLE has no column \"{name}\""))
                })?;
            (toks[item.1].end, format!(", {column_def}"))
        }
    };
    Ok(format!("{}{text}{}", &create_sql[..at], &create_sql[at..]))
}

/**
 * Replace the list item of column `col` of a stored `CREATE TABLE` with the text `column_def`.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - `create_sql` does not tokenize or has no balanced column list.
 * * `INTERNAL_ERROR` - no list item leads with `col`.
 */
pub(crate) fn replace_column_in_create(
    create_sql: &str,
    col: &str,
    column_def: &str,
) -> Result<String> {
    let toks = tokenize_stored(create_sql)?;
    let open_idx = toks
        .iter()
        .position(|t| t.kind == TokenKind::LParen)
        .ok_or_else(|| Error::format("CREATE TABLE has no column list"))?;
    let close_idx = matching_close_paren(&toks, open_idx)?;
    let items = depth1_items(&toks, open_idx, close_idx);
    let item = items
        .iter()
        .find(|&&(first, _)| {
            column_def_name(&toks[first..], create_sql).is_some_and(|n| n.eq_ignore_ascii_case(col))
        })
        .ok_or_else(|| {
            Error::internal(format!("the stored CREATE TABLE has no column \"{col}\""))
        })?;
    Ok(format!(
        "{}{column_def}{}",
        &create_sql[..toks[item.0].start],
        &create_sql[toks[item.1].end..]
    ))
}

/**
 * Set the settings `changes` in the storage clause of the stored `CREATE TABLE` text
 * `create_sql`, for `CHANGE TABLE ... MODIFY SETTING`: a setting the `SETTINGS` list
 * already gives takes the new value in place (every time the list gives it), any other is
 * appended to the list, and a text without `SETTINGS` gets one at its end. A setting
 * `changes` gives twice takes its last value, as the list is read. Everything else is
 * kept byte for byte.
 *
 * The storage clause follows the column list and ends the stored text, and its
 * `SETTINGS` comes last in it (the parser takes no other order). `SETTINGS` is a word, not
 * a keyword, so the list starts at the depth-0 word `settings` after the column list that
 * is followed by a name and `=`: no sorting key expression has that shape there.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - `create_sql` does not tokenize, has no balanced column list, or has a
 *   `SETTINGS` list that is not `name = value, ...`.
 *
 * # Examples
 *
 * ```ignore
 * let sql = "CREATE TABLE t(a Int64) ENGINE = Memory SETTINGS max_rows = 10";
 * let changes = parse_settings("max_rows = 20, min_rows = 5");
 * assert_eq!(
 *     modify_settings_in_create(sql, &changes)?,
 *     "CREATE TABLE t(a Int64) ENGINE = Memory SETTINGS max_rows = 20, min_rows = 5",
 * );
 * ```
 */
pub(crate) fn modify_settings_in_create(create_sql: &str, changes: &[Setting]) -> Result<String> {
    let toks = tokenize_stored(create_sql)?;
    let open_idx = toks
        .iter()
        .position(|t| t.kind == TokenKind::LParen)
        .ok_or_else(|| Error::format("CREATE TABLE has no column list"))?;
    let close_idx = matching_close_paren(&toks, open_idx)?;
    let end_idx = toks
        .iter()
        .rposition(|t| !is_terminator(&t.kind))
        .unwrap_or(close_idx);
    let is_name = |t: &Token| {
        matches!(
            t.kind,
            TokenKind::Ident | TokenKind::QuotedIdent { .. } | TokenKind::Keyword(_)
        )
    };
    let mut depth = 0usize;
    let mut list_start = None;
    for i in close_idx + 1..=end_idx {
        match toks[i].kind {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen => depth = depth.saturating_sub(1),
            TokenKind::Ident
                if depth == 0
                    && toks[i].text(create_sql).eq_ignore_ascii_case("settings")
                    && toks.get(i + 1).is_some_and(is_name)
                    && toks.get(i + 2).is_some_and(|t| t.kind == TokenKind::Eq) =>
            {
                list_start = Some(i + 1);
            }
            _ => {}
        }
    }
    // The last change of each name wins; the order of first appearance is kept.
    let mut last: Vec<(&str, String)> = Vec::new();
    for change in changes {
        match last.iter_mut().find(|(name, _)| *name == change.name) {
            Some(entry) => entry.1 = change.value.sql(),
            None => last.push((change.name.as_str(), change.value.sql())),
        }
    }
    // (byte span, text) replacements in ascending order, and what goes after the list.
    let mut spans: Vec<(usize, usize, String)> = Vec::new();
    let mut appended: Vec<String> = Vec::new();
    let append_at = match list_start {
        Some(start) => {
            let items = settings_items(&toks, start, end_idx, create_sql)?;
            for (name, value) in &last {
                let mut found = false;
                for item in items.iter().filter(|item| item.0 == *name) {
                    spans.push((item.1, item.2, value.clone()));
                    found = true;
                }
                if !found {
                    appended.push(format!("{} = {value}", quote_ident_if_needed(name)));
                }
            }
            spans.sort_by_key(|span| span.0);
            if !appended.is_empty() {
                appended.insert(0, String::new());
            }
            toks[end_idx].end
        }
        None => {
            appended.push(" SETTINGS ".to_string());
            let list: Vec<String> = last
                .iter()
                .map(|(name, value)| format!("{} = {value}", quote_ident_if_needed(name)))
                .collect();
            appended.push(list.join(", "));
            toks[end_idx].end
        }
    };
    let mut out = String::with_capacity(create_sql.len() + 32);
    let mut at = 0;
    for (start, end, text) in spans {
        out.push_str(&create_sql[at..start]);
        out.push_str(&text);
        at = end;
    }
    out.push_str(&create_sql[at..append_at]);
    if list_start.is_some() {
        out.push_str(&appended.join(", "));
    } else {
        out.push_str(&appended.concat());
    }
    out.push_str(&create_sql[append_at..]);
    Ok(out)
}

/**
 * The items of the `SETTINGS` list whose first name is the token at `start`, through the
 * token at `end`: each item's setting name and the byte span of its value (a sign
 * included).
 *
 * # Errors
 *
 * `FORMAT_ERROR` - an item is not `name = [+|-]value`, or the items are not separated by
 * commas.
 */
fn settings_items(
    toks: &[Token],
    start: usize,
    end: usize,
    sql: &str,
) -> Result<Vec<(String, usize, usize)>> {
    let malformed =
        || Error::format("the SETTINGS list of a stored CREATE TABLE is not name = value, ...");
    let mut items = Vec::new();
    let mut i = start;
    loop {
        let name = match &toks.get(i).ok_or_else(malformed)?.kind {
            TokenKind::Ident | TokenKind::Keyword(_) => toks[i].text(sql).to_string(),
            TokenKind::QuotedIdent { value, .. } => value.clone(),
            _ => return Err(malformed()),
        };
        if toks.get(i + 1).map(|t| &t.kind) != Some(&TokenKind::Eq) {
            return Err(malformed());
        }
        let value_start = i + 2;
        let mut value_end = value_start;
        if matches!(
            toks.get(value_start).map(|t| &t.kind),
            Some(TokenKind::Minus | TokenKind::Plus)
        ) {
            value_end += 1;
        }
        if value_end > end {
            return Err(malformed());
        }
        items.push((name, toks[value_start].start, toks[value_end].end));
        if value_end == end {
            return Ok(items);
        }
        if toks[value_end + 1].kind != TokenKind::Comma {
            return Err(malformed());
        }
        i = value_end + 2;
    }
}

/**
 * The `(first, last)` token indices (inclusive) of each depth-1 list item between the
 * column-list `(` at `open_idx` and its matching `)` at `close_idx`. Items are
 * separated by depth-1 commas; a nested `(...)` (a `CHECK(...)`, `DECIMAL(10,2)`) is
 * part of whichever item encloses it, and a comma inside a string literal is a single
 * `Str` token so it never splits an item.
 */
fn depth1_items(toks: &[Token], open_idx: usize, close_idx: usize) -> Vec<(usize, usize)> {
    let mut items = Vec::new();
    let mut depth: usize = 0;
    let mut item_start: Option<usize> = None;
    for (offset, token) in toks[open_idx..=close_idx].iter().enumerate() {
        let i = open_idx + offset;
        match token.kind {
            TokenKind::LParen => {
                depth += 1;
                if depth == 1 {
                    // The outer `(` itself is not part of any item.
                    continue;
                }
            }
            TokenKind::RParen => {
                depth -= 1;
                if depth == 0 {
                    if let Some(s) = item_start.take() {
                        items.push((s, i - 1));
                    }
                    break;
                }
            }
            TokenKind::Comma if depth == 1 => {
                if let Some(s) = item_start.take() {
                    items.push((s, i - 1));
                }
                continue;
            }
            _ => {}
        }
        if depth >= 1 && item_start.is_none() && toks[i].kind != TokenKind::LParen {
            item_start = Some(i);
        }
    }
    items
}

/**
 * The index of the `)` that closes the `(` at `open_idx`, tracking paren depth so a
 * nested `(...)` (a `CHECK(...)`, `DECIMAL(10,2)`) does not end the scan early.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - the tokens end before the paren closes.
 */
fn matching_close_paren(toks: &[Token], open_idx: usize) -> Result<usize> {
    let mut depth: usize = 0;
    for (i, t) in toks.iter().enumerate().skip(open_idx) {
        match t.kind {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen => {
                depth -= 1;
                if depth == 0 {
                    return Ok(i);
                }
            }
            _ => {}
        }
    }
    Err(Error::format(
        "unbalanced parentheses in stored CREATE statement",
    ))
}

/**
 * The name a `CREATE TABLE` column definition declares, given the LEADING token of a
 * depth-1 list item, or `None` when the item is a table constraint.
 *
 * By the grammar every item that does not lead with a table-constraint keyword is a
 * column def, and its leading token is the column name whatever its kind: a bare
 * identifier (spelling recovered from the source, case preserved), a quoted identifier
 * (its decoded value), or a non-reserved keyword used as a name (`CREATE TABLE t(key)`).
 */
fn column_def_name(item: &[Token], sql: &str) -> Option<String> {
    let lead = item.first()?;
    if is_table_constraint_lead(item, sql) {
        return None;
    }
    match &lead.kind {
        TokenKind::Ident | TokenKind::Keyword(_) => Some(lead.text(sql).to_string()),
        TokenKind::QuotedIdent { value, .. } => Some(value.clone()),
        _ => None,
    }
}

/**
 * Whether the keyword token `tok` of the stored statement `sql` is used as a name - a
 * column named like a non-reserved keyword, such as `key` - rather than as syntax, such
 * as the `KEY` of `PRIMARY KEY`.
 *
 * The grammar decides, not the neighbouring tokens: the token is a name exactly when
 * `sql` parses to the same statement with the token written as a backtick-quoted
 * identifier, which can only be a name. A reserved keyword cannot be a name, so it is
 * answered without parsing.
 *
 * Cost: one parse of `sql` per call, plus one of the original, cached in `original`
 * across calls. Only a keyword spelled like the column being renamed is classified,
 * which only a keyword-named column has, during an `CHANGE TABLE`.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - `sql` does not parse (a corrupt schema row).
 *
 * # Examples
 *
 * ```text
 * CREATE TABLE t(key, PRIMARY KEY(key))
 *                ^^^ name     ^^^ syntax  ^^^ name
 * ```
 */
fn keyword_is_name(sql: &str, tok: &Token, original: &mut Option<Vec<Statement>>) -> Result<bool> {
    if !tok.keyword().is_some_and(Keyword::can_be_identifier) {
        return Ok(false);
    }
    let original = match original {
        Some(statements) => statements,
        None => {
            let ast = parse(sql).map_err(|error| {
                let message = error.message();
                Error::format(format!("cannot parse a stored CREATE statement: {message}"))
            })?;
            original.insert(ast.statements)
        }
    };
    let quoted = format!(
        "{}`{}`{}",
        &sql[..tok.start],
        tok.text(sql),
        &sql[tok.end..]
    );
    Ok(parse(&quoted).is_ok_and(|ast| ast.statements == *original))
}

/**
 * Splice `sql`, replacing the byte span of every token in `region` that names `from`
 * (ASCII case-insensitive) with `to`, quoted only if needed. A token names `from` when
 * it is a bare identifier spelled `from`, a quoted identifier whose decoded value is
 * `from`, or a keyword spelled `from` that the grammar reads as a name there (see
 * [`keyword_is_name`]). `region` is a contiguous token slice of `sql`; tokens outside
 * it (and non-matching tokens inside it) are copied verbatim, so all whitespace,
 * comments, and unrelated identifiers are preserved. The walk is left-to-right and
 * each replaced span is disjoint, so byte offsets stay valid as the output is built.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - a keyword spelled `from` has to be classified and `sql` does not
 *   parse.
 */
fn replace_matching_idents(sql: &str, region: &[Token], from: &str, to: &str) -> Result<String> {
    let replacement = quote_ident_if_needed(to);
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    let mut original = None;
    for t in region {
        let names_from = match &t.kind {
            TokenKind::Ident => t.text(sql).eq_ignore_ascii_case(from),
            TokenKind::QuotedIdent { value, .. } => value.eq_ignore_ascii_case(from),
            TokenKind::Keyword(_) => {
                t.text(sql).eq_ignore_ascii_case(from) && keyword_is_name(sql, t, &mut original)?
            }
            _ => false,
        };
        if names_from {
            out.push_str(&sql[cursor..t.start]);
            out.push_str(&replacement);
            cursor = t.end;
        }
    }
    out.push_str(&sql[cursor..]);
    Ok(out)
}

/**
 * Render `name` as a SQL identifier: bare when it is a plain identifier that is not
 * a keyword, else double-quoted with any embedded `"` doubled. Quoting a keyword or
 * a name with unusual characters is what keeps the rewritten `sql` re-parseable.
 */
fn quote_ident_if_needed(name: &str) -> String {
    if is_plain_identifier(name) && Keyword::lookup(name).is_none() {
        return name.to_string();
    }
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for ch in name.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

/**
 * A plain ASCII identifier: a leading letter/`_` then letters/digits/`_`. Anything
 * else (empty, leading digit, non-ASCII, punctuation, spaces) needs quoting.
 */
fn is_plain_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c == '_' || c.is_ascii_alphabetic() => {}
        _ => return false,
    }
    chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

/** A statement-terminating token: the trailing `;` or the EOF sentinel. */
fn is_terminator(kind: &TokenKind) -> bool {
    matches!(kind, TokenKind::Semicolon | TokenKind::Eof)
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- extract_add_column_def ------------------------------------------------

    // --- splice_column_into_create --------------------------------------------

    #[test]
    fn splice_appends_before_closing_paren() {
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a INTEGER)", "b TEXT").unwrap(),
            "CREATE TABLE t(a INTEGER, b TEXT)"
        );
    }

    #[test]
    fn splice_lands_before_the_outer_paren_with_nested_parens() {
        // DECIMAL(10,2): the inner `)` must not be mistaken for the column list's.
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a DECIMAL(10,2))", "b TEXT").unwrap(),
            "CREATE TABLE t(a DECIMAL(10,2), b TEXT)"
        );
    }

    #[test]
    fn splice_lands_before_the_first_table_constraint() {
        // a table constraint, so the new column goes before it, not before the `)`.
        assert_eq!(
            splice_column_into_create(
                "CREATE TABLE t(a INT, CONSTRAINT chk CHECK(a > 0))",
                "b TEXT"
            )
            .unwrap(),
            "CREATE TABLE t(a INT, b TEXT, CONSTRAINT chk CHECK(a > 0))"
        );
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a, b, PRIMARY KEY(a))", "c").unwrap(),
            "CREATE TABLE t(a, b, c, PRIMARY KEY(a))"
        );
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a, UNIQUE(a))", "b TEXT").unwrap(),
            "CREATE TABLE t(a, b TEXT, UNIQUE(a))"
        );
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a, FOREIGN KEY(a) REFERENCES u(x))", "b")
                .unwrap(),
            "CREATE TABLE t(a, b, FOREIGN KEY(a) REFERENCES u(x))"
        );
        // A named CONSTRAINT leads the tail too.
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a, CONSTRAINT pk PRIMARY KEY(a))", "b")
                .unwrap(),
            "CREATE TABLE t(a, b, CONSTRAINT pk PRIMARY KEY(a))"
        );
        // Only the FIRST constraint matters; everything from it on is the tail.
        assert_eq!(
            splice_column_into_create(
                "CREATE TABLE t(a, UNIQUE(a), CONSTRAINT chk CHECK(a > 0))",
                "b"
            )
            .unwrap(),
            "CREATE TABLE t(a, b, UNIQUE(a), CONSTRAINT chk CHECK(a > 0))"
        );
    }

    #[test]
    fn splice_does_not_mistake_a_column_level_constraint_for_a_table_one() {
        // `PRIMARY KEY` / `CHECK` appearing MID-item (a column-level constraint) is
        // not a table constraint: the item leads with the column name, so the new
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a INTEGER PRIMARY KEY)", "b").unwrap(),
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b)"
        );
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a INT CHECK(a > 0))", "b").unwrap(),
            "CREATE TABLE t(a INT CHECK(a > 0), b)"
        );
    }

    #[test]
    fn spliced_sql_reparses_with_columns_before_constraints() {
        // Property: after splicing into a table WITH a table constraint, the result
        // re-parses and every column def precedes every table constraint (the exact
        for (create, col) in [
            (
                "CREATE TABLE t(a Int64, b Int64, CONSTRAINT chk CHECK(a+b>0))",
                "c INTEGER",
            ),
            (
                "CREATE TABLE t(a INT, CONSTRAINT chk CHECK(a > 0))",
                "b TEXT DEFAULT 'x'",
            ),
            (
                "CREATE TABLE t(a Int64, CONSTRAINT chk CHECK(a>0))",
                "b String",
            ),
        ] {
            let out = splice_column_into_create(create, col).unwrap();
            let ast = coordinator_sql::parse(&out)
                .unwrap_or_else(|e| panic!("spliced sql {out:?} must re-parse: {e}"));
            let ct = match ast.statements.as_slice() {
                [coordinator_sql::Statement::CreateTable(ct)] => ct,
                other => panic!("expected one CREATE TABLE, got {other:?}"),
            };
            let columns = match &ct.body {
                coordinator_sql::CreateTableBody::Columns {
                    columns,
                    constraints,
                    ..
                } => {
                    assert!(!constraints.is_empty(), "test input has a table constraint");
                    columns
                }
                other => panic!("expected a column-list body, got {other:?}"),
            };
            // The new column is present and is the LAST column def (so it precedes
            let last = columns.last().expect("at least one column");
            assert!(
                col.starts_with(&last.name),
                "new column {col:?} should be the final column def, got {:?}",
                last.name
            );
        }
    }

    #[test]
    fn splice_preserves_trailing_table_options() {
        assert_eq!(
            splice_column_into_create("CREATE TABLE t(a)", "b TEXT").unwrap(),
            "CREATE TABLE t(a, b TEXT)"
        );
    }

    #[test]
    fn splice_handles_quoted_table_name_containing_a_paren() {
        // The `(` inside a quoted identifier is part of the token, not a real LParen,
        // so the first real `(` is still the column list opener.
        assert_eq!(
            splice_column_into_create("CREATE TABLE \"t(x\"(a)", "b").unwrap(),
            "CREATE TABLE \"t(x\"(a, b)"
        );
    }

    // --- rewrite_create_table_name --------------------------------------------

    // --- rewrite_index_table_name ---------------------------------------------

    // --- rewrite_trigger_table_name -------------------------------------------

    // --- rename_column_in_create ----------------------------------------------

    #[test]
    fn rename_column_renames_the_definition_name() {
        assert_eq!(
            rename_column_in_create("CREATE TABLE t(a, b)", "b", "c").unwrap(),
            "CREATE TABLE t(a, c)"
        );
        // Case-insensitive match on `from`; the def keeps the `to` spelling verbatim.
        assert_eq!(
            rename_column_in_create("CREATE TABLE t(a, B TEXT)", "b", "c").unwrap(),
            "CREATE TABLE t(a, c TEXT)"
        );
    }

    #[test]
    fn rename_column_updates_table_constraints_and_generated_exprs() {
        // Every reference within the column-list/constraint region is renamed: the
        // column def, a table-level PRIMARY KEY / UNIQUE / CHECK / FOREIGN KEY naming
        // it, and a generated-column expression referencing it.
        assert_eq!(
            rename_column_in_create("CREATE TABLE t(a, b, PRIMARY KEY(b))", "b", "c").unwrap(),
            "CREATE TABLE t(a, c, PRIMARY KEY(c))"
        );
        assert_eq!(
            rename_column_in_create("CREATE TABLE t(a, b, UNIQUE(b))", "b", "c").unwrap(),
            "CREATE TABLE t(a, c, UNIQUE(c))"
        );
        assert_eq!(
            rename_column_in_create(
                "CREATE TABLE t(a, b, CONSTRAINT chk CHECK(b > 0))",
                "b",
                "c"
            )
            .unwrap(),
            "CREATE TABLE t(a, c, CONSTRAINT chk CHECK(c > 0))"
        );
        assert_eq!(
            rename_column_in_create(
                "CREATE TABLE t(a, b, FOREIGN KEY(b) REFERENCES u(x))",
                "b",
                "c"
            )
            .unwrap(),
            "CREATE TABLE t(a, c, FOREIGN KEY(c) REFERENCES u(x))"
        );
        assert_eq!(
            rename_column_in_create("CREATE TABLE t(a, b, g ALIAS (b + a))", "b", "c").unwrap(),
            "CREATE TABLE t(a, c, g ALIAS (c + a))"
        );
    }

    #[test]
    fn rename_column_leaves_the_table_name_and_string_literals_alone() {
        // A table named the same as the column is NOT renamed (it is before the `(`),
        // and a string literal that spells the column name is not an identifier.
        assert_eq!(
            rename_column_in_create("CREATE TABLE b(a, b)", "b", "c").unwrap(),
            "CREATE TABLE b(a, c)"
        );
        assert_eq!(
            rename_column_in_create(
                "CREATE TABLE t(a, b, CONSTRAINT chk CHECK(a <> 'b'))",
                "b",
                "c"
            )
            .unwrap(),
            "CREATE TABLE t(a, c, CONSTRAINT chk CHECK(a <> 'b'))"
        );
    }

    #[test]
    fn rename_column_quotes_when_needed_and_matches_quoted_source() {
        // A keyword / spaced target is quoted so the result re-parses.
        assert_eq!(
            rename_column_in_create("CREATE TABLE t(a, b)", "b", "select").unwrap(),
            "CREATE TABLE t(a, \"select\")"
        );
        // A quoted source column name is matched by its decoded value.
        assert_eq!(
            rename_column_in_create("CREATE TABLE t(a, \"my col\" INT)", "my col", "c").unwrap(),
            "CREATE TABLE t(a, c INT)"
        );
    }

    #[test]
    fn rename_column_result_reparses_with_the_new_name() {
        // Property: the rewrite re-parses and the renamed column is present under `to`.
        let out = rename_column_in_create(
            "CREATE TABLE t(a INT, b TEXT, CONSTRAINT chk CHECK(length(b)>0))",
            "b",
            "c",
        )
        .unwrap();
        let ast = coordinator_sql::parse(&out)
            .unwrap_or_else(|e| panic!("rewritten sql {out:?} must re-parse: {e}"));
        let ct = match ast.statements.as_slice() {
            [coordinator_sql::Statement::CreateTable(ct)] => ct,
            other => panic!("expected one CREATE TABLE, got {other:?}"),
        };
        let cols = match &ct.body {
            coordinator_sql::CreateTableBody::Columns { columns, .. } => columns,
            other => panic!("expected a column-list body, got {other:?}"),
        };
        assert_eq!(
            cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["a", "c"]
        );
    }

    #[test]
    fn rename_column_named_like_a_keyword_renames_names_but_not_syntax() {
        // `key` is a keyword token everywhere; the grammar reads it as a name in the
        // column def, the CHECK, and the key list, and as syntax after PRIMARY/FOREIGN.
        assert_eq!(
            rename_column_in_create(
                "CREATE TABLE t(a Int8, key Int8, b Int8, PRIMARY KEY(key), CONSTRAINT chk CHECK(b > key))",
                "key",
                "k"
            )
            .unwrap(),
            "CREATE TABLE t(a Int8, k Int8, b Int8, PRIMARY KEY(k), CONSTRAINT chk CHECK(b > k))"
        );
        let create = "CREATE TABLE t(key Int8, action String, FOREIGN KEY(key) REFERENCES p(id) \
                      ON DELETE NO ACTION)";
        assert_eq!(
            rename_column_in_create(create, "KEY", "k").unwrap(),
            "CREATE TABLE t(k Int8, action String, FOREIGN KEY(k) REFERENCES p(id) ON DELETE NO ACTION)"
        );
        assert_eq!(
            rename_column_in_create(create, "action", "act").unwrap(),
            "CREATE TABLE t(key Int8, act String, FOREIGN KEY(key) REFERENCES p(id) ON DELETE NO ACTION)"
        );
        // A stored statement that does not parse is a corrupt schema row.
        let corrupt = "CREATE TABLE t(key Int8, PRIMARY KEY key)";
        let error = rename_column_in_create(corrupt, "key", "k").unwrap_err();
        assert_eq!(
            error.error_code(),
            coordinator_types::ErrorCode::FormatError
        );
    }

    // --- rename_column_in_index -----------------------------------------------

    // --- remove_column_from_create --------------------------------------------

    #[test]
    fn remove_column_middle_first_and_last() {
        // Middle column: the item and its TRAILING comma go, one ", " stays.
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, b, c)", "b").unwrap(),
            "CREATE TABLE t(a, c)"
        );
        // First column: its trailing comma goes.
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, b, c)", "a").unwrap(),
            "CREATE TABLE t(b, c)"
        );
        // Last column: its LEADING comma goes.
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, b, c)", "c").unwrap(),
            "CREATE TABLE t(a, b)"
        );
    }

    #[test]
    fn remove_column_is_case_insensitive_and_keeps_types_and_defaults() {
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a INT, B TEXT DEFAULT 'x, y', c)", "b")
                .unwrap(),
            "CREATE TABLE t(a INT, c)"
        );
        // The comma inside the string literal must not be mistaken for a separator.
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a INT, b TEXT DEFAULT 'x, y')", "a").unwrap(),
            "CREATE TABLE t(b TEXT DEFAULT 'x, y')"
        );
    }

    #[test]
    fn remove_column_with_nested_parens_in_other_columns() {
        // A CHECK/type with its own parens on a NEIGHBOUR column must not confuse the
        // depth-1 item scan.
        assert_eq!(
            remove_column_from_create(
                "CREATE TABLE t(a DECIMAL(10,2), b, c INT CHECK(c > 0))",
                "b"
            )
            .unwrap(),
            "CREATE TABLE t(a DECIMAL(10,2), c INT CHECK(c > 0))"
        );
    }

    #[test]
    fn remove_column_preserves_trailing_table_constraints_and_options() {
        // Dropping the last COLUMN when a table constraint follows: the constraint is
        // the next depth-1 item, so the column takes its trailing comma and the
        // constraint stays put.
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, b, CONSTRAINT chk CHECK(a > 0))", "b")
                .unwrap(),
            "CREATE TABLE t(a, CONSTRAINT chk CHECK(a > 0))"
        );
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, b, PRIMARY KEY(a))", "b").unwrap(),
            "CREATE TABLE t(a, PRIMARY KEY(a))"
        );
        // Trailing options after the `)` are untouched.
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, b)", "b").unwrap(),
            "CREATE TABLE t(a)"
        );
    }

    #[test]
    fn remove_column_handles_quoted_name() {
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, \"my col\" INT, c)", "my col").unwrap(),
            "CREATE TABLE t(a, c)"
        );
    }

    #[test]
    fn remove_column_errors_on_missing_or_only_column() {
        assert!(remove_column_from_create("CREATE TABLE t(a, b)", "z").is_err());
        // The only column: refuse rather than produce `CREATE TABLE t()`.
        assert!(remove_column_from_create("CREATE TABLE t(a)", "a").is_err());
        // A column named like a table constraint's lead keyword is not confused: a
        // table constraint is never a column def.
        assert!(
            remove_column_from_create("CREATE TABLE t(a, CONSTRAINT chk CHECK(a > 0))", "check")
                .is_err()
        );
    }

    #[test]
    fn remove_column_named_like_a_keyword() {
        // `key` is a non-reserved keyword token, and the leading token of its column def.
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, key INT, c)", "key").unwrap(),
            "CREATE TABLE t(a, c)"
        );
        assert_eq!(
            remove_column_from_create("CREATE TABLE t(a, KEY)", "key").unwrap(),
            "CREATE TABLE t(a)"
        );
    }

    #[test]
    fn removed_column_result_reparses_with_one_fewer_column() {
        // Property: after removing a column the result re-parses and the column set is
        // exactly the original minus the dropped name, order preserved.
        for (create, drop, want) in [
            ("CREATE TABLE t(a INT, b TEXT, c REAL)", "b", vec!["a", "c"]),
            (
                "CREATE TABLE t(a Int8, b Int8, c Int8, CONSTRAINT chk CHECK(a>0))",
                "c",
                vec!["a", "b"],
            ),
            (
                "CREATE TABLE t(a Int8, b Int8, c Int8)",
                "b",
                vec!["a", "c"],
            ),
        ] {
            let out = remove_column_from_create(create, drop).unwrap();
            let ast = coordinator_sql::parse(&out)
                .unwrap_or_else(|e| panic!("rewritten sql {out:?} must re-parse: {e}"));
            let ct = match ast.statements.as_slice() {
                [coordinator_sql::Statement::CreateTable(ct)] => ct,
                other => panic!("expected one CREATE TABLE, got {other:?}"),
            };
            let cols = match &ct.body {
                coordinator_sql::CreateTableBody::Columns { columns, .. } => columns,
                other => panic!("expected a column-list body, got {other:?}"),
            };
            assert_eq!(
                cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
                want
            );
        }
    }

    // --- quote_ident_if_needed ------------------------------------------------

    #[test]
    fn quoting_rules() {
        assert_eq!(quote_ident_if_needed("plain"), "plain");
        assert_eq!(quote_ident_if_needed("_underscore1"), "_underscore1");
        assert_eq!(quote_ident_if_needed("has space"), "\"has space\"");
        assert_eq!(quote_ident_if_needed("1leadingdigit"), "\"1leadingdigit\"");
        assert_eq!(quote_ident_if_needed(""), "\"\"");
        // Embedded double quote is doubled.
        assert_eq!(quote_ident_if_needed("a\"b"), "\"a\"\"b\"");
        // Keywords are always quoted (reserved or not) so re-parsing is unambiguous.
        assert_eq!(quote_ident_if_needed("select"), "\"select\"");
        assert_eq!(quote_ident_if_needed("TABLE"), "\"TABLE\"");
    }

    // --- modify_settings_in_create ---------------------------------------------

    /** The settings of `CHANGE TABLE t MODIFY SETTING <list>`. */
    fn changes(list: &str) -> Vec<Setting> {
        let ast = parse(&format!("CHANGE TABLE t MODIFY SETTING {list}")).unwrap();
        let Statement::ChangeTable(at) = &ast.statements[0] else {
            unreachable!()
        };
        let coordinator_sql::ChangeCommand::ModifySetting(settings) = &at.commands[0] else {
            unreachable!()
        };
        settings.clone()
    }

    #[test]
    fn modify_settings_replaces_in_place_and_appends() {
        let sql = "CREATE TABLE t(a Int64) ENGINE = Memory SETTINGS max_rows = 10, min_rows=2";
        assert_eq!(
            modify_settings_in_create(sql, &changes("min_rows = 5, max_bytes = 4096")).unwrap(),
            "CREATE TABLE t(a Int64) ENGINE = Memory SETTINGS max_rows = 10, min_rows=5, max_bytes = 4096",
        );
        // A signed value is replaced with its sign; a name given twice takes its last value.
        let sql = "CREATE TABLE t(a Int64) SETTINGS x = -1, y = 'a'";
        assert_eq!(
            modify_settings_in_create(sql, &changes("x = 3, y = 'it''s', x = 4")).unwrap(),
            "CREATE TABLE t(a Int64) SETTINGS x = 4, y = 'it''s'",
        );
        // A name the list gives twice changes in both places.
        let sql = "CREATE TABLE t(a Int64) SETTINGS x = 1, x = 2";
        assert_eq!(
            modify_settings_in_create(sql, &changes("x = 9")).unwrap(),
            "CREATE TABLE t(a Int64) SETTINGS x = 9, x = 9"
        );
    }

    #[test]
    fn modify_settings_adds_the_list_and_keeps_the_rest() {
        let sql = "CREATE TABLE t(a Int64, b String) ENGINE = MergeColumns ORDER BY (a, b)";
        assert_eq!(
            modify_settings_in_create(sql, &changes("index_step = 64, \"odd name\" = true"))
                .unwrap(),
            "CREATE TABLE t(a Int64, b String) ENGINE = MergeColumns ORDER BY (a, b) SETTINGS index_step = 64, \"odd name\" = true",
        );
        assert_eq!(
            modify_settings_in_create("CREATE TABLE t(a Int64);", &changes("x = 1")).unwrap(),
            "CREATE TABLE t(a Int64) SETTINGS x = 1;",
        );
        // A key column named `settings` is not the list; a setting named so is found.
        let sql = "CREATE TABLE t(settings Int64) ORDER BY settings SETTINGS settings = 1 -- note";
        assert_eq!(
            modify_settings_in_create(sql, &changes("settings = 2")).unwrap(),
            "CREATE TABLE t(settings Int64) ORDER BY settings SETTINGS settings = 2 -- note",
        );
        let sql = "CREATE TABLE t(settings Int64) ORDER BY settings";
        assert_eq!(
            modify_settings_in_create(sql, &changes("x = 1")).unwrap(),
            "CREATE TABLE t(settings Int64) ORDER BY settings SETTINGS x = 1",
        );
    }

    #[test]
    fn modify_settings_refuses_a_corrupt_text() {
        let err =
            modify_settings_in_create("CREATE TABLE t AS SELECT 1", &changes("x = 1")).unwrap_err();
        assert_eq!(err.error_code(), coordinator_types::ErrorCode::FormatError);
        let err = modify_settings_in_create(
            "CREATE TABLE t(a Int64) SETTINGS x = 1 y = 2",
            &changes("x = 1"),
        )
        .unwrap_err();
        assert_eq!(err.error_code(), coordinator_types::ErrorCode::FormatError);
    }
}
