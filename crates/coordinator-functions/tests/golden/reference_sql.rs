/*! Translate calls in recorded reference SQL and shared benchmarks. */

#[path = "reference_names.rs"]
mod reference_names;

use coordinator_sql::{Keyword, Token, TokenKind};

/** Keep identifiers, literals and layout intact outside the translated token spans. */
pub fn project_sql(sql: &str) -> String {
    let Ok(tokens) = coordinator_sql::tokenize(sql) else {
        return sql.to_owned();
    };
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0;
    for (index, call) in tokens.windows(2).enumerate() {
        if call[1].kind != TokenKind::LParen {
            continue;
        }
        let token = &call[0];
        let name = match &token.kind {
            TokenKind::Ident | TokenKind::Keyword(_) => token.text(sql),
            TokenKind::QuotedIdent { value, .. } => value,
            _ => continue,
        };
        // The SQL parser normalizes these two spellings before scalar lookup.
        let renamed = if name.eq_ignore_ascii_case("ltrim") {
            "trim_left"
        } else if name.eq_ignore_ascii_case("rtrim") {
            "trim_right"
        } else {
            reference_names::scalar_name(name)
        };
        if name == renamed {
            continue;
        }
        let (target, replacement) = if table_position(&tokens[..index], sql) {
            if name != "format" {
                continue;
            }
            let Some(arg) = tokens.get(index + 2) else {
                continue;
            };
            let value = match &arg.kind {
                TokenKind::Str(value) | TokenKind::QuotedIdent { value, .. } => value.as_str(),
                _ => arg.text(sql),
            };
            let renamed = match value {
                "JSONEachRow" => "json_lines",
                "RowBinary" => "binary_rows",
                "Values" => "sql_values",
                _ => continue,
            };
            (arg, renamed)
        } else {
            if token.kind == TokenKind::Keyword(Keyword::In) && follows_operand(&tokens[..index]) {
                continue;
            }
            if !matches!(token.kind, TokenKind::QuotedIdent { .. })
                && name.eq_ignore_ascii_case("extract")
                && tokens
                    .get(index + 3)
                    .is_some_and(|t| t.kind == TokenKind::Keyword(Keyword::From))
            {
                continue;
            }
            (token, renamed)
        };
        // SQL identifiers and format literals may be enclosed in quotes.
        let quote = usize::from(matches!(
            target.kind,
            TokenKind::QuotedIdent { .. } | TokenKind::Str(_)
        ));
        out.push_str(&sql[cursor..target.start + quote]);
        out.push_str(replacement);
        cursor = target.end - quote;
    }
    out.push_str(&sql[cursor..]);
    out
}

/** An operand before IN or NOT IN makes it a membership operator. */
fn follows_operand(prefix: &[Token]) -> bool {
    let Some(previous) = prefix
        .iter()
        .rev()
        .find(|token| token.kind != TokenKind::Keyword(Keyword::Not))
    else {
        return false;
    };
    match previous.kind {
        TokenKind::Keyword(
            Keyword::Select
            | Keyword::Where
            | Keyword::On
            | Keyword::Having
            | Keyword::By
            | Keyword::When
            | Keyword::Then
            | Keyword::Else
            | Keyword::And
            | Keyword::Or
            | Keyword::All
            | Keyword::Distinct
            | Keyword::As,
        ) => false,
        TokenKind::Keyword(kw) => {
            kw.can_be_identifier()
                || matches!(
                    kw,
                    Keyword::Null | Keyword::CurrentDate | Keyword::CurrentTimestamp | Keyword::End
                )
        }
        TokenKind::Number(_)
        | TokenKind::Str(_)
        | TokenKind::Blob(_)
        | TokenKind::Ident
        | TokenKind::QuotedIdent { .. }
        | TokenKind::RParen
        | TokenKind::RBracket => true,
        _ => false,
    }
}

/** A table source can follow FROM/JOIN, a source-list comma, or an enclosing loop source. */
fn table_position(mut prefix: &[Token], sql: &str) -> bool {
    'position: while let Some((previous, rest)) = prefix.split_last() {
        match previous.kind {
            TokenKind::Keyword(Keyword::From | Keyword::Join | Keyword::Into | Keyword::Table) => {
                return true;
            }
            TokenKind::LParen => {
                prefix = match rest.split_last() {
                    Some((name, outer)) if name.text(sql).eq_ignore_ascii_case("loop") => outer,
                    _ => rest,
                };
            }
            TokenKind::Dot => {
                let Some((_, outer)) = rest.split_last() else {
                    return false;
                };
                prefix = outer;
            }
            TokenKind::Comma => {
                let mut depth = 0;
                for (index, token) in rest.iter().enumerate().rev() {
                    match token.kind {
                        TokenKind::RParen | TokenKind::RBracket => depth += 1,
                        TokenKind::LParen if depth == 0 => {
                            prefix = &rest[..index];
                            continue 'position;
                        }
                        TokenKind::LBracket if depth == 0 => return false,
                        TokenKind::LParen | TokenKind::LBracket => depth -= 1,
                        TokenKind::Keyword(Keyword::From | Keyword::Join) if depth == 0 => {
                            return true;
                        }
                        TokenKind::Keyword(
                            Keyword::Select
                            | Keyword::Where
                            | Keyword::Group
                            | Keyword::Having
                            | Keyword::Order
                            | Keyword::Limit
                            | Keyword::Union,
                        ) if depth == 0 => return false,
                        _ => {}
                    }
                }
                return false;
            }
            _ => {
                return previous.text(sql).eq_ignore_ascii_case("describe")
                    || previous.kind == TokenKind::Keyword(Keyword::Desc)
                    || (previous.text(sql).eq_ignore_ascii_case("function")
                        && rest
                            .last()
                            .is_some_and(|t| t.kind == TokenKind::Keyword(Keyword::Into)));
            }
        }
    }
    false
}
