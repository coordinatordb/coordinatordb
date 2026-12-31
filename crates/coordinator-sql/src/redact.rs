/*!
 * Lexical SQL secret redaction for logs, `system.processes`, `system.query_log`,
 * `system.client_history`, and `system.backups`.
 */

use std::borrow::Cow;

use crate::format::quote_string;
use crate::keyword::Keyword;
use crate::token::{Token, TokenKind, tokenize_lossy};

/**
 * Redact sensitive credential values in SQL text before writing queries to logs,
 * `system.running_queries`, `system.query_log`, `system.client_history`, or `system.backups`.
 *
 * Redacts:
 * 1. `PASSWORD '...'` and `PASSWORD HASH '...'` credentials in `CREATE USER` / `ALTER USER`
 *    statements, including truncated/unterminated trailing string literals.
 * 2. Named `secret_access_key = '...'` and `session_token = '...'` assignments anywhere in SQL.
 * 3. Positional 3rd (`secret_key`) and 4th (`session_token`) string arguments of `S3(...)` and
 *    `R2(...)` destination specs inside `BACKUP` and `RESTORE` statements.
 * 4. Inline `S3(...)` / `R2(...)` credential strings nested inside `base_backup = '...'`.
 *
 * Uses the native SQL lexer so whitespace, comments, quotes, and identifier case are handled
 * accurately without false positives on ordinary queries or `s3(conn, path, format)` table
 * functions. Returns `Cow::Borrowed(sql)` with zero allocations when no secret pattern is
 * present.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::redact_sql_secrets;
 *
 * let sql = "SELECT * FROM r2('r2://b/a.parquet', SETTINGS secret_access_key = 'super-secret')";
 * assert_eq!(
 *     redact_sql_secrets(sql),
 *     "SELECT * FROM r2('r2://b/a.parquet', SETTINGS secret_access_key = '***')"
 * );
 *
 * let backup = "BACKUP ALL TO S3('s3://b/pfx', 'AKIA123', 'my-secret', 'tok-999')";
 * assert_eq!(
 *     redact_sql_secrets(backup),
 *     "BACKUP ALL TO S3('s3://b/pfx', 'AKIA123', '***', '***')"
 * );
 * ```
 */
pub fn redact_sql_secrets(sql: &str) -> Cow<'_, str> {
    // Fast pre-filters using `str::find` (backed by precompiled SWAR `memchr`/`memchr2` in
    // `core`) so multi-megabyte SQL strings without any secret keyword return in sub-millisecond
    // time even in unoptimized debug builds.
    let has_named_secret = sql.find('_').is_some()
        && (contains_ascii_icase(sql, "secret_access_key")
            || contains_ascii_icase(sql, "session_token"));
    let has_backup_dest = sql.find(['2', '3']).is_some()
        && (contains_ascii_icase(sql, "s3") || contains_ascii_icase(sql, "r2"))
        && (contains_ascii_icase(sql, "backup") || contains_ascii_icase(sql, "restore"));
    let has_password = contains_ascii_icase(sql, "password");
    if !has_named_secret && !has_backup_dest && !has_password {
        return Cow::Borrowed(sql);
    }

    let mut replacements: Vec<(usize, usize, Cow<'static, str>)> = Vec::new();
    let mut offset = 0usize;
    let mut in_backup_or_restore = false;

    while offset < sql.len() {
        let slice = &sql[offset..];
        let lossy = tokenize_lossy(slice);
        let tokens = &lossy.tokens;
        let mut i = 0;
        let mut at_stmt_start = offset == 0;

        while i < tokens.len() {
            if matches!(tokens[i].kind, TokenKind::Semicolon) {
                at_stmt_start = true;
                in_backup_or_restore = false;
                i += 1;
                continue;
            }

            if at_stmt_start {
                if matches!(tokens[i].kind, TokenKind::Keyword(Keyword::Explain)) {
                    i += 1;
                    if i < tokens.len()
                        && matches!(tokens[i].kind, TokenKind::Keyword(Keyword::Analyze))
                    {
                        i += 1;
                    }
                    if i < tokens.len() && matches!(tokens[i].kind, TokenKind::LParen) {
                        i = skip_balanced_parens(tokens, i);
                    }
                    continue;
                }
                if matches!(tokens[i].kind, TokenKind::Keyword(Keyword::Prepare)) {
                    i += 1;
                    // Skip statement name identifier.
                    if i < tokens.len()
                        && matches!(
                            tokens[i].kind,
                            TokenKind::Ident
                                | TokenKind::QuotedIdent { .. }
                                | TokenKind::Keyword(_)
                        )
                    {
                        i += 1;
                    }
                    // Skip optional `(Type1, Type2, ...)` parameter type list.
                    if i < tokens.len() && matches!(tokens[i].kind, TokenKind::LParen) {
                        i = skip_balanced_parens(tokens, i);
                    }
                    // Skip `AS`, staying at statement start so `BACKUP` / `RESTORE` is recognized.
                    if i < tokens.len() && matches!(tokens[i].kind, TokenKind::Keyword(Keyword::As))
                    {
                        i += 1;
                        continue;
                    }
                }
                if matches!(tokens[i].kind, TokenKind::Ident) {
                    let word = &slice[tokens[i].start..tokens[i].end];
                    if word.eq_ignore_ascii_case("backup") || word.eq_ignore_ascii_case("restore") {
                        in_backup_or_restore = true;
                    }
                }
                at_stmt_start = false;
            }

            // Recognize `BACKUP/RESTORE {TABLE|DATABASE|ALL}` even when preceded by log prefixes,
            // error wrappers (`(in query: BACKUP ...)`), or procedure/`DO` block wrappers.
            if !in_backup_or_restore
                && i + 1 < tokens.len()
                && is_unquoted_ident_eq_any(slice, &tokens[i], &["backup", "restore"])
                && matches!(
                    tokens[i + 1].kind,
                    TokenKind::Keyword(Keyword::Table | Keyword::Database | Keyword::All)
                )
            {
                in_backup_or_restore = true;
            }

            // 0. `PASSWORD '<pw>'` and `PASSWORD HASH '<phc>'` in CREATE USER / ALTER USER.
            if is_unquoted_ident_eq_any(slice, &tokens[i], &["password"]) {
                if i + 1 < tokens.len() && matches!(tokens[i + 1].kind, TokenKind::Str(_)) {
                    replacements.push((
                        offset + tokens[i + 1].start,
                        offset + tokens[i + 1].end,
                        Cow::Borrowed("'***'"),
                    ));
                    i += 2;
                    continue;
                }
                if i + 2 < tokens.len()
                    && is_unquoted_ident_eq_any(slice, &tokens[i + 1], &["hash"])
                    && matches!(tokens[i + 2].kind, TokenKind::Str(_))
                {
                    replacements.push((
                        offset + tokens[i + 2].start,
                        offset + tokens[i + 2].end,
                        Cow::Borrowed("'***'"),
                    ));
                    i += 3;
                    continue;
                }
            }

            // 1. Named `secret_access_key = '...'` and `session_token = '...'` assignments.
            if i + 2 < tokens.len()
                && matches!(tokens[i + 1].kind, TokenKind::Eq)
                && matches!(tokens[i + 2].kind, TokenKind::Str(_))
            {
                if is_ident_eq_any(slice, &tokens[i], &["secret_access_key", "session_token"]) {
                    replacements.push((
                        offset + tokens[i + 2].start,
                        offset + tokens[i + 2].end,
                        Cow::Borrowed("'***'"),
                    ));
                    i += 3;
                    continue;
                }
                if in_backup_or_restore
                    && is_ident_eq_any(slice, &tokens[i], &["base_backup"])
                    && let TokenKind::Str(inner) = &tokens[i + 2].kind
                    && let Cow::Owned(redacted_inner) = redact_destination_text(inner)
                {
                    replacements.push((
                        offset + tokens[i + 2].start,
                        offset + tokens[i + 2].end,
                        Cow::Owned(quote_string(redacted_inner.as_bytes())),
                    ));
                    i += 3;
                    continue;
                }
            }

            // 2. Positional `S3(url, ak, sk[, token])` / `R2(url, ak, sk[, token])` inside BACKUP / RESTORE.
            if in_backup_or_restore
                && i + 1 < tokens.len()
                && is_unquoted_ident_eq_any(slice, &tokens[i], &["s3", "r2"])
                && matches!(tokens[i + 1].kind, TokenKind::LParen)
                && let Some((close_idx, secret_spans)) =
                    collect_object_dest_secret_spans(tokens, i + 1, lossy.error_start, slice.len())
            {
                for (start, end) in secret_spans {
                    replacements.push((offset + start, offset + end, Cow::Borrowed("'***'")));
                }
                i = close_idx + 1;
                continue;
            }

            // 3. Recursively redact secrets inside dollar-quoted bodies (`DO $$ ... $$`,
            //    `CREATE PROCEDURE/FUNCTION ... AS $$ ... $$`).
            if let TokenKind::Str(inner) = &tokens[i].kind {
                let raw = &slice[tokens[i].start..tokens[i].end];
                if raw.starts_with('$')
                    && let Some(close) = raw[1..].find('$')
                {
                    let tag_len = close + 2;
                    if raw.len() >= tag_len * 2
                        && raw[..tag_len] == raw[raw.len() - tag_len..]
                        && let Cow::Owned(redacted_inner) = redact_sql_secrets(inner)
                    {
                        replacements.push((
                            offset + tokens[i].start + tag_len,
                            offset + tokens[i].end - tag_len,
                            Cow::Owned(redacted_inner),
                        ));
                        i += 1;
                        continue;
                    }
                }
            }

            i += 1;
        }

        // If lexing stopped at an error (for example an unterminated string literal that triggers
        // `INCOMPLETE_INPUT`) right after `PASSWORD`, `PASSWORD HASH`, `secret_access_key =`,
        // `session_token =`, or `base_backup =`, redact the remaining tail starting at `err_start`
        // so truncated credentials never leak into logs or query_log.
        if let Some(err_start) = lossy.error_start
            && err_start < slice.len()
        {
            if replacements
                .last()
                .is_some_and(|(_, end, _)| *end >= sql.len())
            {
                break;
            }
            let trailing_password = tokens
                .last()
                .is_some_and(|tok| is_unquoted_ident_eq_any(slice, tok, &["password"]))
                || (tokens.len() >= 2
                    && is_unquoted_ident_eq_any(slice, &tokens[tokens.len() - 2], &["password"])
                    && is_unquoted_ident_eq_any(slice, &tokens[tokens.len() - 1], &["hash"]));
            let trailing_named_secret = tokens.len() >= 2
                && matches!(tokens[tokens.len() - 1].kind, TokenKind::Eq)
                && (is_ident_eq_any(
                    slice,
                    &tokens[tokens.len() - 2],
                    &["secret_access_key", "session_token"],
                ) || (in_backup_or_restore
                    && is_ident_eq_any(slice, &tokens[tokens.len() - 2], &["base_backup"])));
            if trailing_password || trailing_named_secret {
                replacements.push((offset + err_start, sql.len(), Cow::Borrowed("'***'")));
                break;
            }
            // Non-SQL prefix or log/error wrapper (e.g. `(from 127.0.0.1:53366)` or
            // `Exception [...]: ...`): advance past the offending character and keep
            // scanning the remainder so embedded SQL is still redacted.
            let step = slice[err_start..].chars().next().map_or(1, char::len_utf8);
            offset += err_start + step;
        } else {
            break;
        }
    }

    if replacements.is_empty() {
        return Cow::Borrowed(sql);
    }

    Cow::Owned(apply_replacements(sql, replacements))
}

/**
 * Redact inline credentials inside a standalone backup destination string such as
 * `"S3('s3://b/p', 'ak', 'sk')"` or `"R2('r2://b/p', 'ak', 'sk', 'tok')"` (used for
 * `SETTINGS base_backup = '...'`, `system.backups`, manifests, and `Debug` output).
 *
 * Returns `Cow::Borrowed(dest)` with zero allocations when no credential pattern is present.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::redact_backup_destination;
 *
 * assert_eq!(
 *     redact_backup_destination("S3('s3://bucket/base', 'AKIA1', 'my-secret', 'tok-1')"),
 *     "S3('s3://bucket/base', 'AKIA1', '***', '***')"
 * );
 * ```
 */
pub fn redact_backup_destination(dest: &str) -> Cow<'_, str> {
    let inner = redact_destination_text(dest);
    match inner {
        Cow::Borrowed(s) => redact_sql_secrets(s),
        Cow::Owned(s) => match redact_sql_secrets(&s) {
            Cow::Borrowed(_) => Cow::Owned(s),
            Cow::Owned(both) => Cow::Owned(both),
        },
    }
}

/**
 * Redact inline credentials inside a standalone destination string such as
 * `"S3('s3://b/p', 'ak', 'sk')"` (used for `base_backup = '...'`).
 */
fn redact_destination_text(dest: &str) -> Cow<'_, str> {
    if dest.find(['2', '3']).is_none()
        || (!contains_ascii_icase(dest, "s3") && !contains_ascii_icase(dest, "r2"))
    {
        return Cow::Borrowed(dest);
    }
    let lossy = tokenize_lossy(dest);
    let tokens = &lossy.tokens;
    if tokens.len() >= 2
        && is_unquoted_ident_eq_any(dest, &tokens[0], &["s3", "r2"])
        && matches!(tokens[1].kind, TokenKind::LParen)
        && let Some((_, spans)) =
            collect_object_dest_secret_spans(tokens, 1, lossy.error_start, dest.len())
        && !spans.is_empty()
    {
        let replacements = spans
            .into_iter()
            .map(|(s, e)| (s, e, Cow::Borrowed("'***'")))
            .collect();
        return Cow::Owned(apply_replacements(dest, replacements));
    }
    Cow::Borrowed(dest)
}

/**
 * Given `lparen_idx` pointing at `(` of an `S3(...)` or `R2(...)` backup destination call,
 * return `(close_idx, spans_to_redact)` where 3-arg calls redact arg 2 (`secret_key`) and
 * 4-arg calls redact args 2 and 3 (`secret_key` and `session_token`).
 *
 * Also handles truncated/unterminated calls (when lexing stopped at `error_start` inside
 * the 3rd or 4th argument) so partial cloud secrets never leak into logs.
 */
fn collect_object_dest_secret_spans(
    tokens: &[Token],
    lparen_idx: usize,
    error_start: Option<usize>,
    sql_len: usize,
) -> Option<(usize, Vec<(usize, usize)>)> {
    let mut depth = 0usize;
    let mut args: Vec<Vec<usize>> = Vec::new();
    let mut current: Vec<usize> = Vec::new();
    let mut j = lparen_idx;

    while j < tokens.len() {
        match tokens[j].kind {
            TokenKind::LParen => {
                if depth > 0 {
                    current.push(j);
                }
                depth += 1;
            }
            TokenKind::RParen => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    if !current.is_empty() {
                        args.push(std::mem::take(&mut current));
                    }
                    break;
                }
                current.push(j);
            }
            TokenKind::Comma if depth == 1 => {
                args.push(std::mem::take(&mut current));
            }
            TokenKind::Eof => break,
            _ => {
                if depth >= 1 {
                    current.push(j);
                }
            }
        }
        j += 1;
    }

    let mut spans = Vec::new();
    if depth != 0 {
        // Truncated/unterminated S3(...)/R2(...) call: redact any completed 3rd/4th
        // arguments and any unterminated trailing 3rd/4th argument starting at `error_start`.
        if depth != 1 {
            return None;
        }
        if !current.is_empty() {
            args.push(std::mem::take(&mut current));
        }
        let all_str = args
            .iter()
            .all(|arg| arg.len() == 1 && matches!(tokens[arg[0]].kind, TokenKind::Str(_)));
        if !all_str {
            return None;
        }
        let err_start = error_start.filter(|&pos| pos < sql_len);
        match args.len() {
            2 => {
                // Unterminated 3rd argument (`secret_key`).
                let err_start = err_start?;
                spans.push((err_start, sql_len));
                return Some((tokens.len().saturating_sub(1), spans));
            }
            3 => {
                // Completed 3rd argument (`secret_key`) and optional unterminated 4th argument.
                let sk_tok = &tokens[args[2][0]];
                spans.push((sk_tok.start, sk_tok.end));
                if let Some(err_start) = err_start {
                    spans.push((err_start, sql_len));
                }
                return Some((tokens.len().saturating_sub(1), spans));
            }
            4 => {
                // Completed 3rd and 4th arguments before truncation of `)`.
                let sk_tok = &tokens[args[2][0]];
                let st_tok = &tokens[args[3][0]];
                spans.push((sk_tok.start, sk_tok.end));
                spans.push((st_tok.start, st_tok.end));
                return Some((tokens.len().saturating_sub(1), spans));
            }
            _ => return None,
        }
    }

    if matches!(args.len(), 3 | 4)
        && args
            .iter()
            .all(|arg| arg.len() == 1 && matches!(tokens[arg[0]].kind, TokenKind::Str(_)))
    {
        let sk_tok = &tokens[args[2][0]];
        spans.push((sk_tok.start, sk_tok.end));
        if args.len() == 4 {
            let st_tok = &tokens[args[3][0]];
            spans.push((st_tok.start, st_tok.end));
        }
    }
    Some((j, spans))
}

fn skip_balanced_parens(tokens: &[Token], start: usize) -> usize {
    let mut depth = 0usize;
    let mut i = start;
    while i < tokens.len() {
        match tokens[i].kind {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return i + 1;
                }
            }
            TokenKind::Eof => break,
            _ => {}
        }
        i += 1;
    }
    i
}

fn is_ident_eq_any(sql: &str, token: &Token, names: &[&str]) -> bool {
    match &token.kind {
        TokenKind::Ident => {
            let slice = &sql[token.start..token.end];
            names.iter().any(|n| slice.eq_ignore_ascii_case(n))
        }
        TokenKind::QuotedIdent { value, .. } => names.iter().any(|n| value.eq_ignore_ascii_case(n)),
        _ => false,
    }
}

fn is_unquoted_ident_eq_any(sql: &str, token: &Token, names: &[&str]) -> bool {
    matches!(token.kind, TokenKind::Ident)
        && names
            .iter()
            .any(|n| sql[token.start..token.end].eq_ignore_ascii_case(n))
}

fn apply_replacements(sql: &str, replacements: Vec<(usize, usize, Cow<'static, str>)>) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for (start, end, replacement) in replacements {
        if start >= cursor && end <= sql.len() {
            out.push_str(&sql[cursor..start]);
            out.push_str(&replacement);
            cursor = end;
        }
    }
    out.push_str(&sql[cursor..]);
    out
}

fn contains_ascii_icase(haystack: &str, needle_lower: &str) -> bool {
    let nlen = needle_lower.len();
    if nlen == 0 || haystack.len() < nlen {
        return false;
    }
    let first = needle_lower.as_bytes()[0];
    let first_lo = first.to_ascii_lowercase() as char;
    let first_hi = first.to_ascii_uppercase() as char;
    let mut offset = 0usize;
    let limit = haystack.len() - nlen;
    while offset <= limit {
        // Slice from `offset..` (always a char boundary since `offset` advances past ASCII)
        // rather than `..=limit` so multi-byte UTF-8 characters near `limit` never panic.
        let rel = if first_lo == first_hi {
            haystack[offset..].find(first_lo)
        } else {
            haystack[offset..].find([first_lo, first_hi])
        };
        let Some(rel) = rel else {
            return false;
        };
        let pos = offset + rel;
        if pos > limit {
            return false;
        }
        if haystack.as_bytes()[pos..pos + nlen].eq_ignore_ascii_case(needle_lower.as_bytes()) {
            return true;
        }
        offset = pos + 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_secret_access_key_and_session_token_only() {
        let sql = "SELECT * FROM r2('r2://b/f.parquet', SETTINGS access_key_id = 'AKIA123', secret_access_key = 'top''secret', session_token = 'tok-999')";
        let redacted = redact_sql_secrets(sql);
        assert_eq!(
            redacted,
            "SELECT * FROM r2('r2://b/f.parquet', SETTINGS access_key_id = 'AKIA123', secret_access_key = '***', session_token = '***')"
        );
    }

    #[test]
    fn preserves_plain_queries_without_allocation() {
        let sql = "SELECT id, name FROM orders WHERE amount > 10";
        assert!(matches!(redact_sql_secrets(sql), Cow::Borrowed(_)));
    }

    #[test]
    fn does_not_redact_s3_table_function_format_arg() {
        let sql = "SELECT * FROM s3('logs_s3', '2026/*.parquet', 'Parquet')";
        assert!(matches!(redact_sql_secrets(sql), Cow::Borrowed(_)));
    }

    #[test]
    fn redacts_backup_and_restore_inline_s3_and_r2_credentials() {
        let sql3 = "BACKUP TABLE analytics.events TO S3('https://s3.example.com/bucket/b1', 'AKIA123', 'my-secret')";
        assert_eq!(
            redact_sql_secrets(sql3),
            "BACKUP TABLE analytics.events TO S3('https://s3.example.com/bucket/b1', 'AKIA123', '***')"
        );

        let sql4 = "RESTORE DATABASE analytics FROM r2('r2://bucket/b1', 'AKIA123', 'my-secret', 'sts-token-77')";
        assert_eq!(
            redact_sql_secrets(sql4),
            "RESTORE DATABASE analytics FROM r2('r2://bucket/b1', 'AKIA123', '***', '***')"
        );

        let named = "BACKUP ALL TO S3('prod_s3', 'daily/2026-12-24')";
        assert!(matches!(redact_sql_secrets(named), Cow::Borrowed(_)));
    }

    #[test]
    fn redacts_base_backup_setting_inline_credentials_and_explain_backup() {
        let sql = "BACKUP ALL TO S3('s3://b/inc', 'AK', 'SK1') SETTINGS base_backup = 'S3(''s3://b/base'', ''AK'', ''SK0'', ''TOK0'')'";
        let redacted = redact_sql_secrets(sql);
        assert!(!redacted.contains("SK1"));
        assert!(!redacted.contains("SK0"));
        assert!(!redacted.contains("TOK0"));
        assert!(redacted.contains("'***'"));

        let explained = "EXPLAIN BACKUP ALL TO S3('s3://b/p', 'AK', 'TOPSECRET')";
        assert_eq!(
            redact_sql_secrets(explained),
            "EXPLAIN BACKUP ALL TO S3('s3://b/p', 'AK', '***')"
        );
    }

    #[test]
    fn redacts_prepare_backup_and_restore_inline_credentials() {
        let prep_bk = "PREPARE p AS BACKUP ALL TO S3('s3://b/p', 'AK', 'SK_SECRET', 'TOK_SECRET') SETTINGS base_backup = 'R2(''r2://b/base'', ''AK0'', ''SK0'', ''TOK0'')'";
        let redacted = redact_sql_secrets(prep_bk);
        assert!(!redacted.contains("SK_SECRET"));
        assert!(!redacted.contains("TOK_SECRET"));
        assert!(!redacted.contains("SK0"));
        assert!(!redacted.contains("TOK0"));

        let prep_typed =
            "PREPARE p(Int64) AS RESTORE TABLE db.t FROM R2('r2://b/p', 'AK', 'TOP_SECRET')";
        assert_eq!(
            redact_sql_secrets(prep_typed),
            "PREPARE p(Int64) AS RESTORE TABLE db.t FROM R2('r2://b/p', 'AK', '***')"
        );

        assert_eq!(
            redact_backup_destination("S3('s3://b/base', 'AK', 'SECRET', 'TOKEN')"),
            "S3('s3://b/base', 'AK', '***', '***')"
        );
    }

    #[test]
    fn redacts_user_password_and_password_hash() {
        let create =
            "CREATE USER alice WITH PASSWORD 'hunter2' VALID UNTIL '2030-01-01 00:00:00' ADMIN";
        assert_eq!(
            redact_sql_secrets(create),
            "CREATE USER alice WITH PASSWORD '***' VALID UNTIL '2030-01-01 00:00:00' ADMIN"
        );

        let alter = "ALTER USER CURRENT_USER WITH password 's''ecret'";
        assert_eq!(
            redact_sql_secrets(alter),
            "ALTER USER CURRENT_USER WITH password '***'"
        );

        let hashed =
            "CREATE USER bob WITH PASSWORD HASH '$argon2id$v=19$m=19456,t=2,p=1$salt$hash'";
        assert_eq!(
            redact_sql_secrets(hashed),
            "CREATE USER bob WITH PASSWORD HASH '***'"
        );

        let in_do = "DO $$ BEGIN CREATE USER temp WITH PASSWORD 'inline-secret'; END $$";
        let redacted = redact_sql_secrets(in_do);
        assert!(!redacted.contains("inline-secret"));
        assert!(redacted.contains("PASSWORD '***'"));

        // Column named `password` in a regular query must not be altered.
        let benign = "SELECT password FROM users WHERE password = 'x'";
        assert_eq!(redact_sql_secrets(benign), benign);

        // Multi-statement batch with comments, newlines, mixed case, and escaped quotes.
        let batch = "CREATE USER u1 WITH /* cmt */ PaSsWoRd 'p1''secret';\n\
                     ALTER USER u1 WITH PASSWORD\n  'p2-secret';\n\
                     ALTER USER CURRENT_USER WITH password hash '$argon2id$v=19$m=19456,t=2,p=1$s$h';";
        let redacted_batch = redact_sql_secrets(batch);
        assert!(!redacted_batch.contains("p1''secret"), "{redacted_batch}");
        assert!(!redacted_batch.contains("p2-secret"), "{redacted_batch}");
        assert!(!redacted_batch.contains("$argon2id$"), "{redacted_batch}");
        assert_eq!(
            redacted_batch.matches("'***'").count(),
            3,
            "{redacted_batch}"
        );
    }

    #[test]
    fn redacts_unterminated_password_and_password_hash_literals() {
        let truncated_pw = "CREATE USER alice WITH PASSWORD 'super-secret";
        assert_eq!(
            redact_sql_secrets(truncated_pw),
            "CREATE USER alice WITH PASSWORD '***'"
        );

        let truncated_with_comment = "ALTER USER alice WITH PASSWORD /* cmt */ 'super-secret";
        assert_eq!(
            redact_sql_secrets(truncated_with_comment),
            "ALTER USER alice WITH PASSWORD /* cmt */ '***'"
        );

        let truncated_hash =
            "CREATE USER bob WITH PASSWORD HASH '$argon2id$v=19$m=19456,t=2,p=1$salt$unterminated";
        assert_eq!(
            redact_sql_secrets(truncated_hash),
            "CREATE USER bob WITH PASSWORD HASH '***'"
        );

        let mixed_batch = "CREATE USER alice WITH PASSWORD 'first-pw'; CREATE USER bob WITH PASSWORD 'second-unterminated";
        let redacted_mixed = redact_sql_secrets(mixed_batch);
        assert_eq!(
            redacted_mixed,
            "CREATE USER alice WITH PASSWORD '***'; CREATE USER bob WITH PASSWORD '***'"
        );

        let bare_quote = "CREATE USER alice WITH PASSWORD '";
        assert_eq!(
            redact_sql_secrets(bare_quote),
            "CREATE USER alice WITH PASSWORD '***'"
        );
    }

    #[test]
    fn wave2_rbac_ddl_redacts_secret_settings_and_borrows_clean_statements() {
        let policy = "CREATE ROW POLICY p ON db.t USING (tenant_id = 1) TO analyst";
        assert!(matches!(redact_sql_secrets(policy), Cow::Borrowed(_)));

        let quota = "CREATE QUOTA q KEYED BY USER_NAME FOR INTERVAL 1 HOUR MAX queries = 100";
        assert!(matches!(redact_sql_secrets(quota), Cow::Borrowed(_)));

        let profile_with_secret =
            "CREATE SETTINGS PROFILE p SETTINGS secret_access_key = 'top-secret', max_workers = 4";
        assert_eq!(
            redact_sql_secrets(profile_with_secret),
            "CREATE SETTINGS PROFILE p SETTINGS secret_access_key = '***', max_workers = 4"
        );
    }

    #[test]
    fn redacts_unterminated_cloud_secrets_and_backup_destinations() {
        let trunc_sk =
            "SELECT * FROM s3('s3://b/a.parquet', SETTINGS secret_access_key = 'sk-unterminated";
        assert_eq!(
            redact_sql_secrets(trunc_sk),
            "SELECT * FROM s3('s3://b/a.parquet', SETTINGS secret_access_key = '***'"
        );

        let trunc_tok =
            "SELECT * FROM r2('r2://b/a.parquet', SETTINGS session_token = 'tok-unterminated";
        assert_eq!(
            redact_sql_secrets(trunc_tok),
            "SELECT * FROM r2('r2://b/a.parquet', SETTINGS session_token = '***'"
        );

        let trunc_backup_sk = "BACKUP ALL TO S3('s3://b/p', 'AKIA123', 'sk-unterminated";
        assert_eq!(
            redact_sql_secrets(trunc_backup_sk),
            "BACKUP ALL TO S3('s3://b/p', 'AKIA123', '***'"
        );

        let trunc_backup_tok =
            "BACKUP ALL TO R2('r2://b/p', 'AKIA123', 'sk-secret', 'tok-unterminated";
        assert_eq!(
            redact_sql_secrets(trunc_backup_tok),
            "BACKUP ALL TO R2('r2://b/p', 'AKIA123', '***', '***'"
        );

        let trunc_base_backup = "BACKUP ALL TO S3('prod', 'inc') SETTINGS base_backup = 'S3(''s3://b/base'', ''AK'', ''SK0";
        assert_eq!(
            redact_sql_secrets(trunc_base_backup),
            "BACKUP ALL TO S3('prod', 'inc') SETTINGS base_backup = '***'"
        );
    }

    #[test]
    fn redacts_secrets_after_non_sql_log_and_error_prefixes() {
        let debug_msg = "(from 127.0.0.1:53366)\nSELECT * FROM r2('r2://b/a.parquet', SETTINGS secret_access_key = 'top-secret-value')";
        assert_eq!(
            redact_sql_secrets(debug_msg),
            "(from 127.0.0.1:53366)\nSELECT * FROM r2('r2://b/a.parquet', SETTINGS secret_access_key = '***')"
        );

        let err_msg = "CoordinatorDB::Exception [code=1012 name=INVALID_ARGUMENT]: r2() with an inline r2:// URL requires SETTINGS account_id = '...' (from 127.0.0.1:53366) (in query: SELECT * FROM r2('r2://b/a.parquet', SETTINGS secret_access_key = 'top-secret-value')) (elapsed: 0.001 sec)";
        let redacted = redact_sql_secrets(err_msg);
        assert!(!redacted.contains("top-secret-value"), "{redacted}");
        assert!(redacted.contains("secret_access_key = '***'"), "{redacted}");

        let prefixed_pw = "2026.12.31 14:42:21.811698 [ 24733 ] {} <Debug> executeQuery: (from 127.0.0.1:53366)\nCREATE USER alice WITH PASSWORD 'hunter2'";
        let redacted = redact_sql_secrets(prefixed_pw);
        assert!(!redacted.contains("hunter2"), "{redacted}");
        assert!(redacted.contains("PASSWORD '***'"), "{redacted}");
    }
}
