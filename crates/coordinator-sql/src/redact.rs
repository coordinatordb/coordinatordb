/*! Lexical SQL secret redaction for logs, `system.processes`, and `system.client_history`. */

use std::borrow::Cow;

use crate::token::{TokenKind, tokenize_lossy};

/**
 * Redact sensitive credential values (`secret_access_key`, `session_token`) in SQL text
 * before writing queries to logs, `system.processes`, or `system.client_history`.
 *
 * Uses the native SQL lexer so whitespace, comments, quotes, and identifier case are handled
 * accurately without false positives on ordinary queries. Returns `Cow::Borrowed(sql)` with
 * zero allocations when no secret setting assignment is present.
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
 * ```
 */
pub fn redact_sql_secrets(sql: &str) -> Cow<'_, str> {
    let lower_hint = sql.as_bytes();
    if !contains_ascii_icase(lower_hint, b"secret_access_key")
        && !contains_ascii_icase(lower_hint, b"session_token")
    {
        return Cow::Borrowed(sql);
    }

    let lossy = tokenize_lossy(sql);
    let tokens = &lossy.tokens;
    let mut spans: Vec<(usize, usize)> = Vec::new();
    let mut i = 0;
    while i + 2 < tokens.len() {
        let is_secret_key = match &tokens[i].kind {
            TokenKind::Ident => {
                let slice = &sql[tokens[i].start..tokens[i].end];
                slice.eq_ignore_ascii_case("secret_access_key")
                    || slice.eq_ignore_ascii_case("session_token")
            }
            TokenKind::QuotedIdent { value, .. } => {
                value.eq_ignore_ascii_case("secret_access_key")
                    || value.eq_ignore_ascii_case("session_token")
            }
            _ => false,
        };
        if is_secret_key
            && matches!(tokens[i + 1].kind, TokenKind::Eq)
            && matches!(tokens[i + 2].kind, TokenKind::Str(_))
        {
            spans.push((tokens[i + 2].start, tokens[i + 2].end));
            i += 3;
            continue;
        }
        i += 1;
    }

    if spans.is_empty() {
        return Cow::Borrowed(sql);
    }

    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for (start, end) in spans {
        if start >= cursor && end <= sql.len() {
            out.push_str(&sql[cursor..start]);
            out.push_str("'***'");
            cursor = end;
        }
    }
    out.push_str(&sql[cursor..]);
    Cow::Owned(out)
}

fn contains_ascii_icase(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() || haystack.len() < needle.len() {
        return false;
    }
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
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
}
