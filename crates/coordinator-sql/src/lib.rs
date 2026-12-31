/*!
 * SQL front end: turns SQL text into the engine's parsed statement AST.
 *
 * A separate crate so it compiles and tests independently of storage and
 * execution. This `lib.rs` is a **thin hub**: it only declares the submodules and
 * re-exports their public types plus the single [`parse`] entrypoint (the SQL
 * seam — there must be exactly one `pub fn parse` in this crate). All real code
 * lives in the submodule files so features land in their own file and parallel
 * edits don't contend on the crate root.
 *
 * Layout:
 * - [`token`] / [`keyword`] — the tokenizer and keyword table.
 * - `ast_*` — the statement and expression AST, re-exported at the crate root.
 * - `parser` — the recursive-descent / Pratt parser that builds the AST.
 * - [`format`] — the SQL text of an AST.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod ast_backup;
pub mod ast_ddl;
pub mod ast_dml;
pub mod ast_expr;
pub mod ast_proc;
pub mod ast_rbac;
pub mod ast_select;
pub mod ast_stmt;
pub mod format;
pub mod keyword;
mod normalized;
mod parser;
pub mod redact;
pub mod rewrite;
pub mod token;

pub use ast_backup::*;
pub use ast_ddl::*;
pub use ast_dml::*;
pub use ast_expr::*;
pub use ast_proc::*;
pub use ast_rbac::*;
pub use ast_select::*;
pub use ast_stmt::*;
pub use format::{
    Layout, TypedColumn, back_quote, can_format_proc_embedded_sql, format_alter_command,
    format_alter_quota, format_alter_role, format_alter_row_policy, format_alter_sequence,
    format_alter_settings_profile, format_alter_user, format_backup, format_backup_destination,
    format_call, format_column_def, format_create_dictionary, format_create_function,
    format_create_materialized_view, format_create_procedure, format_create_quota,
    format_create_role, format_create_row_policy, format_create_sequence,
    format_create_settings_profile, format_create_table, format_create_trigger, format_create_user,
    format_create_view, format_do, format_drop_quota, format_drop_role, format_drop_row_policy,
    format_drop_settings_profile, format_drop_user, format_expr, format_grant, format_number,
    format_refresh_materialized_view, format_restore, format_revoke, format_select,
    format_set_role, format_statement, format_storage_clause, quote_identifier, quote_string,
};
pub use keyword::Keyword;
pub use normalized::{
    normalized_query_hash, normalized_query_hash_with_names, query_kind, sip_hash64,
};
pub use parser::{
    highlight_keywords, parse_backup_destination_text, parse_expr, parse_qualified_name_text,
};
pub use redact::{redact_backup_destination, redact_sql_secrets};
pub use rewrite::{
    collect_select_table_refs, rewrite_expr_database, rewrite_proc_block_database,
    rewrite_qname_database, rewrite_select_database, rewrite_trigger_actions_database,
};
pub use token::{
    LossyTokens, ParamToken, QuoteKind, Token, TokenKind, is_ident_continue, is_ident_start,
    statement_recovery_offset, tokenize, tokenize_lossy,
};

use coordinator_types::Result;

/**
 * Parse a SQL program (one or more `;`-separated statements) into an [`Ast`].
 *
 * This is the SQL seam the engine's front end routes through. It tokenizes the
 * whole input and parses every statement; a trailing `;`, trailing whitespace or
 * comments, and empty statements between `;;` are all allowed. Input with no
 * statement at all (empty, or only comments and `;`) gives an empty [`Ast`].
 *
 * # Returns
 *
 * The statements in source order, each with its verbatim source text in
 * [`Ast::statement_sources`] (no surrounding whitespace, comments, or `;`).
 *
 * # Errors
 *
 * Returns the first failure:
 *
 * - a lexical error (see [`tokenize`]);
 * - `SYNTAX_ERROR` - a syntax error, or a statement not followed by `;` or end of
 *   input; the message names the offending token and its byte offset
 *   (`... near 'FROM' (byte offset 7)`);
 * - `INCOMPLETE_INPUT` - the same syntax error found at the end of input
 *   (`... near end of input`): the statement stopped too early, so an interactive
 *   client can read more lines;
 * - `SQL_LIMIT_EXCEEDED` - nesting deeper than 64 levels, a compound SELECT with more
 *   than 500 terms, a join of more than 64 tables, or more than 1000 operators folded
 *   at one expression level (past them the parser errors instead of
 *   risking a native stack overflow);
 * - `UNSUPPORTED_COLLATION_LOCALE` - an `ORDER BY ... COLLATE 'locale'` names no
 *   collation locale (`'xx'`), or gives a keyword a value it does not take
 *   (`'en-u-ks-foo'`, `'en-u-kr-hira-kana'`), reported once its statement has parsed;
 * - `UNSUPPORTED_FEATURE` - `CREATE VIRTUAL TABLE` (`unsupported: ...`);
 * - `INTERNAL_ERROR` - a statement parser returned without consuming a token (a parser
 *   bug).
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{parse, Statement};
 * use coordinator_types::ErrorCode;
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let ast = parse("CREATE TABLE t(a Int64 NULL);  SELECT a FROM t; -- done")?;
 * assert_eq!(ast.statements.len(), 2);
 * assert!(matches!(ast.statements[0], Statement::CreateTable(_)));
 * assert_eq!(ast.statement_sources[1], "SELECT a FROM t");
 *
 * let err = parse("SELECT FROM t").unwrap_err();
 * assert_eq!(err.error_code(), ErrorCode::SyntaxError);
 * assert!(err.message().contains("near 'FROM' (byte offset 7)"));
 * # Ok(())
 * # }
 * ```
 */
pub fn parse(sql: &str) -> Result<Ast> {
    parser::parse_program(sql)
}

/**
 * Parse the first statement without inspecting the rest of the script.
 * Comments-only input returns `None`; a leading or standalone semicolon is an
 * `Empty query` syntax error.
 */
pub fn parse_statement_prefix(sql: &str) -> Result<Option<StatementPrefix>> {
    parser::parse_statement_prefix(sql)
}
