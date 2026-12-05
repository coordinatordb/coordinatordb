/*! Sequential execution of client scripts, with the engine's boundary and error rules. */

use crate::CliResult;
use crate::error_line::OneLine;
use coordinator::{Error, ErrorCode};
use coordinator_sql::{
    FormattedInsert, StatementPrefix, parse_statement_prefix, statement_recovery_offset,
};

/** Whether a batch stops at its first error or recovers and continues. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorPolicy {
    Stop,
    Ignore,
}

/**
 * Execute each statement separately and return whether the whole script succeeded.
 * Earlier effects and output are retained when a later statement fails. Repeated
 * semicolons after a valid statement are trivia; a leading one is `Empty query`.
 */
pub fn execute_script(
    script: &str,
    policy: ErrorPolicy,
    mut submit: impl FnMut(&str, Option<&str>, Option<&FormattedInsert>) -> CliResult<bool>,
) -> CliResult<bool> {
    let mut offset = 0usize;
    let mut after_statement = false;
    while offset < script.len() {
        let remaining = &script[offset..];
        let parsed = match parse_statement_prefix(remaining) {
            Ok(parsed) => parsed,
            Err(error) => {
                eprintln!("{}", OneLine(error));
                if policy == ErrorPolicy::Stop {
                    return Ok(false);
                }
                offset += statement_recovery_offset(remaining).max(1);
                after_statement = false;
                continue;
            }
        };
        let Some(prefix) = parsed else {
            break;
        };
        match prefix {
            StatementPrefix::Empty { consumed } if after_statement => {
                offset += consumed;
            }
            StatementPrefix::Empty { consumed } => {
                eprintln!(
                    "{}",
                    OneLine(Error::new(ErrorCode::SyntaxError, "Empty query"))
                );
                if policy == ErrorPolicy::Stop {
                    return Ok(false);
                }
                offset += consumed;
                after_statement = false;
            }
            StatementPrefix::Statement {
                source,
                consumed,
                output_format,
                formatted_insert,
                ..
            } => {
                offset += consumed;
                after_statement = true;
                if !submit(&source, output_format.as_deref(), formatted_insert.as_ref())?
                    && policy == ErrorPolicy::Stop
                {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_prefix_executes_before_a_later_syntax_error() {
        let mut statements = Vec::new();
        let success = execute_script("SELECT 1; SELECT 'bad", ErrorPolicy::Stop, |sql, _, _| {
            statements.push(sql.to_owned());
            Ok(true)
        })
        .unwrap();
        assert!(!success);
        assert_eq!(statements, ["SELECT 1"]);
    }

    #[test]
    fn ignore_error_recovers_and_trailing_semicolons_stay_empty() {
        let mut statements = Vec::new();
        let success = execute_script(
            "SELECT 1;;; SELECT FROM; SELECT 2;;",
            ErrorPolicy::Ignore,
            |sql, _, _| {
                statements.push(sql.to_owned());
                Ok(true)
            },
        )
        .unwrap();
        assert!(success);
        assert_eq!(statements, ["SELECT 1", "SELECT 2"]);
    }

    #[test]
    fn formatted_insert_reaches_the_streaming_submission() {
        let mut insert = None;
        let success = execute_script(
            "INSERT INTO t FORMAT csv 1,'a;b'\n\n",
            ErrorPolicy::Stop,
            |_, _, formatted| {
                insert = formatted.map(|insert| (insert.prefix.clone(), insert.data.clone()));
                Ok(true)
            },
        )
        .unwrap();
        assert!(success);
        let (prefix, data) = insert.unwrap();
        assert_eq!(prefix, "INSERT INTO t");
        assert!(data.contains("a;b"));
    }

    #[test]
    fn regexp_insert_reaches_the_streaming_submission() {
        let mut insert = None;
        let success = execute_script(
            "INSERT INTO t FORMAT regexp\nid: 1, text: x",
            ErrorPolicy::Stop,
            |_, _, formatted| {
                insert = formatted.map(|insert| (insert.prefix.clone(), insert.data.clone()));
                Ok(true)
            },
        )
        .unwrap();
        assert!(success);
        let (prefix, data) = insert.unwrap();
        assert_eq!(prefix, "INSERT INTO t");
        assert_eq!(data, "id: 1, text: x");
    }
}
