/*!
 * Canonical SQL text of an AST, used by query formatting and metadata
 * (`formatQuery` and `formatQuerySingleLine`, `SHOW CREATE`, the `create_statement`
 * and `default_sql` columns of the `system` tables).
 *
 * The formatter rewrites several expression forms into functions while writing:
 *
 * - `a BETWEEN x AND y` is `(a >= x) AND (a <= y)`; `NOT BETWEEN` is
 *   `(a < x) OR (a > y)`;
 * - `CASE WHEN c THEN r ... END` is `multiIf(c, r, ..., else)` and `CASE x WHEN ...` is
 *   `caseWithExpression(x, ...)`, with `NULL` for a missing `ELSE`;
 * - `CAST(x AS T)` and `x::T` are `CAST(x, 'T')`, `T` in its canonical spelling;
 * - `a || b || c` is `concat(a, b, c)`; `INTERVAL n DAY` is `to_interval_day(n)`;
 *   `x REGEXP p` is `regex_matches(x, p)`; `EXISTS (q)` is `exists((q))`;
 * - `f(DISTINCT x)` is `fDistinct(x)` and `f(x) FILTER (WHERE c)` is `fIf(x, c)`;
 * - `IS NOT DISTINCT FROM` is `<=>`; `==` is `=` and `<>` is `!=`;
 * - `(x,)` is `tuple(x)`, `()` is `tuple()`, `x IN ()` is `x IN tuple()`;
 * - `ORDER BY x` is `ORDER BY x ASC`; `LIMIT n OFFSET m` is `LIMIT m, n`;
 * - a number is written from its value (`0x1F` is `31`, `1e3` is `1000.`).
 *
 * An operator (a binary or unary operator, `LIKE`, `IN`, `IS NULL`, an expanded
 * `BETWEEN`) that is the operand of another operator is wrapped in parentheses, as
 * required by precedence; a chain of `AND` or of `OR` written without parentheses is one
 * operator (`a AND b AND c`). Parentheses the SQL wrote around a single expression are
 * not part of this AST, so `(a + 1) AS x` is written `a + 1 AS x`; only a storage
 * key keeps them ([`StorageKey`](crate::StorageKey)).
 *
 * Canonical definitions parse back through the same native grammar, so persisted
 * Atomic metadata and SHOW CREATE share one representation.
 *
 * Two layouts: one line, or multi-line layout (clauses on their own lines,
 * lists of several items one per line indented by four spaces, subqueries in indented
 * blocks).
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_statement, parse, Layout};
 *
 * let ast = parse("select a+1 as x from t where a between 1 and 2 order by x").unwrap();
 * assert_eq!(
 *     format_statement(&ast.statements[0], Layout::OneLine).unwrap(),
 *     "SELECT a + 1 AS x FROM t WHERE (a >= 1) AND (a <= 2) ORDER BY x ASC",
 * );
 * assert_eq!(
 *     format_statement(&ast.statements[0], Layout::MultiLine).unwrap(),
 *     "SELECT a + 1 AS x\nFROM t\nWHERE (a >= 1) AND (a <= 2)\nORDER BY x ASC",
 * );
 * ```
 */

mod backup;
mod ddl;
mod expr;
mod proc;
mod query;
mod rbac;

pub use backup::{format_backup, format_backup_destination, format_restore};
pub use ddl::{
    TypedColumn, format_alter_sequence, format_create_dictionary, format_create_function,
    format_create_materialized_view, format_create_sequence, format_create_table,
    format_create_trigger, format_create_view, format_refresh_materialized_view,
    format_storage_clause,
};
pub use proc::{can_format_proc_embedded_sql, format_call, format_create_procedure, format_do};
pub use rbac::{
    format_alter_quota, format_alter_role, format_alter_row_policy, format_alter_settings_profile,
    format_alter_user, format_create_quota, format_create_role, format_create_row_policy,
    format_create_settings_profile, format_create_user, format_drop_quota, format_drop_role,
    format_drop_row_policy, format_drop_settings_profile, format_drop_user, format_grant,
    format_revoke, format_set_role,
};

use coordinator_types::{DataType, TextStyle, Value, write_quoted, write_text};

use crate::ast_ddl::{AlterCommand, ColumnDef};
use crate::ast_dml::{
    ConflictAction, Delete, Insert, InsertOverriding, InsertSource, InsertTarget, Merge,
    MergeAction, MergeMatchKind, Update,
};
use crate::ast_expr::{Expr, NumberLiteral, NumberValue};
use crate::ast_select::Select;
use crate::ast_stmt::{ExplainOptions, Statement};

/** How the text of a statement is laid out. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /** Everything on one line, as `formatQuerySingleLine` writes it. */
    OneLine,
    /** Clauses on their own lines and indented blocks, as `formatQuery` writes it. */
    MultiLine,
}

/**
 * The text of the statement `stmt`, or `None` for a statement this module does not
 * write (only `SELECT`, `CREATE TABLE`, and `CREATE VIEW` are written).
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_statement, parse, Layout};
 *
 * let ast = parse("create table t (a Int32 default -1) engine = MemoryStore").unwrap();
 * assert_eq!(
 *     format_statement(&ast.statements[0], Layout::OneLine).unwrap(),
 *     "CREATE TABLE t (`a` Int32 DEFAULT -1) ENGINE = MemoryStore",
 * );
 * let ast = parse("DROP TABLE t").unwrap();
 * assert_eq!(format_statement(&ast.statements[0], Layout::OneLine), None);
 * ```
 */
pub fn format_statement(stmt: &Statement, layout: Layout) -> Option<String> {
    let mut w = Writer::new(layout);
    match stmt {
        Statement::Select(select) => w.select(select),
        Statement::Insert(insert) => w.insert_stmt(insert),
        Statement::Update(update) => w.update_stmt(update),
        Statement::Delete(delete) => w.delete_stmt(delete),
        Statement::Merge(merge) => w.merge_stmt(merge),
        Statement::AlterTable(alter) => w.alter_table_stmt(alter),
        Statement::Optimize {
            table,
            partition,
            final_,
        } => {
            w.push("OPTIMIZE TABLE ");
            w.qualified(table.schema.as_deref(), &table.name);
            if let Some(target) = partition {
                w.push(" PARTITION ");
                w.partition_target(target);
            }
            if *final_ {
                w.push(" FINAL");
            }
        }
        Statement::System {
            action: crate::ast_stmt::SystemAction::FlushAsyncInsertQueue,
            table,
        } => {
            w.push("SYSTEM FLUSH ASYNC INSERT QUEUE");
            if let Some(table) = table {
                w.push(" ");
                w.qualified(table.schema.as_deref(), &table.name);
            }
        }
        Statement::System {
            action: crate::ast_stmt::SystemAction::ReloadConfig,
            ..
        } => {
            w.push("SYSTEM RELOAD CONFIG");
        }
        Statement::System {
            action: crate::ast_stmt::SystemAction::ReloadTls,
            ..
        } => {
            w.push("SYSTEM RELOAD TLS");
        }
        Statement::System {
            action: crate::ast_stmt::SystemAction::UpgradeClusterFinalize { target },
            ..
        } => {
            w.push("SYSTEM UPGRADE CLUSTER FINALIZE");
            if let Some(version) = target {
                w.push(" TO ");
                w.push(&quote_string(version.as_bytes()));
            }
        }
        Statement::System {
            action: crate::ast_stmt::SystemAction::Drain,
            ..
        } => {
            w.push("SYSTEM DRAIN");
        }
        Statement::Explain { options, statement } => {
            let formatted = format_statement(statement, layout)?;
            w.explain_prefix(options);
            w.push(&formatted);
        }
        Statement::CreateTable(create) => w.create_table(create),
        Statement::CreateView(view) => w.create_view(view, None),
        Statement::CreateMaterializedView(mv) => w.create_materialized_view(mv, None),
        Statement::RefreshMaterializedView(refresh) => w.refresh_materialized_view(refresh),
        Statement::CreateDictionary(create) => {
            return Some(format_create_dictionary(create, layout));
        }
        Statement::CreateFunction(create) => {
            return Some(format_create_function(create, layout));
        }
        Statement::CreateSequence(create) => {
            return Some(format_create_sequence(create, layout));
        }
        Statement::AlterSequence(alter) => {
            return Some(format_alter_sequence(alter, layout));
        }
        Statement::CreateTrigger(create) => {
            return Some(format_create_trigger(create, layout));
        }
        Statement::CreateProcedure(create) => {
            return Some(format_create_procedure(create, layout));
        }
        Statement::Call(call) => {
            return Some(format_call(call, layout));
        }
        Statement::Do(stmt) => {
            return Some(format_do(stmt, layout));
        }
        Statement::CreateDatabase(database) => {
            w.push("CREATE DATABASE ");
            if database.if_not_exists {
                w.push("IF NOT EXISTS ");
            }
            w.push(&quote_identifier(&database.name));
            if let Some(uuid) = database.uuid {
                w.push(" UUID '");
                w.push(&coordinator_types::uuid_text(uuid));
                w.push("'");
            }
            w.push(" ENGINE = Atomic");
        }
        Statement::Backup(backup) => w.backup_stmt(backup),
        Statement::Restore(restore) => w.restore_stmt(restore),
        Statement::KillBackup { id } => w.kill_backup_stmt(id),
        Statement::CreateUser(stmt) => w.create_user_stmt(stmt),
        Statement::AlterUser(stmt) => w.alter_user_stmt(stmt),
        Statement::DropUser(stmt) => w.drop_user_stmt(stmt),
        Statement::CreateRole(stmt) => w.create_role_stmt(stmt),
        Statement::AlterRole(stmt) => w.alter_role_stmt(stmt),
        Statement::DropRole(stmt) => w.drop_role_stmt(stmt),
        Statement::Grant(stmt) => w.grant_stmt(stmt),
        Statement::Revoke(stmt) => w.revoke_stmt(stmt),
        Statement::SetRole(stmt) => w.set_role_stmt(stmt),
        Statement::ShowUsers => w.push("SHOW USERS"),
        Statement::ShowRoles => w.push("SHOW ROLES"),
        Statement::ShowGrants { target } => w.show_grants_stmt(target.as_ref()),
        Statement::CreateRowPolicy(stmt) => w.create_row_policy_stmt(stmt),
        Statement::AlterRowPolicy(stmt) => w.alter_row_policy_stmt(stmt),
        Statement::DropRowPolicy(stmt) => w.drop_row_policy_stmt(stmt),
        Statement::ShowRowPolicies { target } => w.show_row_policies_stmt(target.as_ref()),
        Statement::ShowCreateRowPolicy { name, target } => {
            w.show_create_row_policy_stmt(name, target);
        }
        Statement::CreateSettingsProfile(stmt) => w.create_settings_profile_stmt(stmt),
        Statement::AlterSettingsProfile(stmt) => w.alter_settings_profile_stmt(stmt),
        Statement::DropSettingsProfile(stmt) => w.drop_settings_profile_stmt(stmt),
        Statement::ShowSettingsProfiles => w.push("SHOW SETTINGS PROFILES"),
        Statement::ShowCreateSettingsProfile { name } => w.show_create_settings_profile_stmt(name),
        Statement::CreateQuota(stmt) => w.create_quota_stmt(stmt),
        Statement::AlterQuota(stmt) => w.alter_quota_stmt(stmt),
        Statement::DropQuota(stmt) => w.drop_quota_stmt(stmt),
        Statement::ShowQuotas => w.push("SHOW QUOTAS"),
        Statement::ShowCreateQuota { name } => w.show_create_quota_stmt(name),
        Statement::ShowQuotaCurrent => w.push("SHOW QUOTA CURRENT"),
        _ => return None,
    }
    Some(w.finish())
}

/**
 * The text of the query `select`.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_select, parse, Layout, Statement};
 *
 * let ast = parse("SELECT a, b FROM t").unwrap();
 * let Statement::Select(select) = &ast.statements[0] else { unreachable!() };
 * assert_eq!(format_select(select, Layout::MultiLine), "SELECT\n    a,\n    b\nFROM t");
 * ```
 */
pub fn format_select(select: &Select, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.select(select);
    w.finish()
}

/**
 * The one-line text of the expression `expr`, as a column's `default_expression` or a
 * table's `sorting_key` shows it.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_expr, parse, ResultColumn, SelectBody, SelectCore, Statement};
 *
 * let ast = parse("SELECT CASE WHEN a THEN 1 END").unwrap();
 * let Statement::Select(select) = &ast.statements[0] else { unreachable!() };
 * let SelectBody::Select(SelectCore::Query { columns, .. }) = &select.body else { unreachable!() };
 * let ResultColumn::Expr { expr, .. } = &columns[0] else { unreachable!() };
 * assert_eq!(format_expr(expr), "multiIf(a, 1, NULL)");
 * ```
 */
pub fn format_expr(expr: &Expr) -> String {
    let mut w = Writer::new(Layout::OneLine);
    w.expr(expr, false);
    w.finish()
}

/**
 * The text of one command of `ALTER TABLE`, as `system.table_changes` and a mutation's file show it.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_alter_command, parse, Statement};
 *
 * let ast = parse("alter table t update b='k' where a=2, modify column b UInt8").unwrap();
 * let Statement::AlterTable(alter) = &ast.statements[0] else { unreachable!() };
 * assert_eq!(format_alter_command(&alter.commands[0]), "UPDATE b = 'k' WHERE a = 2");
 * assert_eq!(format_alter_command(&alter.commands[1]), "MODIFY COLUMN `b` UInt8");
 * ```
 */
pub fn format_alter_command(command: &AlterCommand) -> String {
    let mut w = Writer::new(Layout::OneLine);
    w.alter_command(command);
    w.finish()
}

/**
 * The text of the column definition `column`, as it goes into a table's stored definition.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_column_def, parse, CreateTableBody, Statement};
 *
 * let ast = parse("CREATE TABLE t (a Int32 DEFAULT 1 + 1)").unwrap();
 * let Statement::CreateTable(create) = &ast.statements[0] else { unreachable!() };
 * let CreateTableBody::Columns { columns, .. } = &create.body else { unreachable!() };
 * assert_eq!(format_column_def(&columns[0]), "`a` Int32 DEFAULT 1 + 1");
 * ```
 */
pub fn format_column_def(column: &ColumnDef) -> String {
    let mut w = Writer::new(Layout::OneLine);
    w.column_def(column);
    w.finish()
}

/**
 * Additional words the engine back-quotes alongside [`crate::keyword::Keyword::is_reserved`]
 * even though they are well-formed identifiers: literal keywords and structural words that
 * would otherwise change meaning when parsed back in expressions or select lists.
 */
const QUOTED_WORDS: [&str; 11] = [
    "all",
    "current_date",
    "current_timestamp",
    "distinct",
    "false",
    "from",
    "null",
    "select",
    "table",
    "true",
    "values",
];

/**
 * `name` as an identifier in SQL text: as it is when it is a word the engine writes
 * bare (an ASCII letter or `_`, then letters, digits, or `_`, and neither a reserved
 * keyword nor one of [`QUOTED_WORDS`]), else back-quoted with `\` and `` ` `` escaped.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::quote_identifier;
 *
 * assert_eq!(quote_identifier("a_1"), "a_1");
 * assert_eq!(quote_identifier("order"), "order");
 * assert_eq!(quote_identifier("From"), "`From`");
 * assert_eq!(quote_identifier("a b"), "`a b`");
 * assert_eq!(quote_identifier("1a"), "`1a`");
 * ```
 */
pub fn quote_identifier(name: &str) -> String {
    let bytes = name.as_bytes();
    let well_formed = !bytes.is_empty()
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_');
    let must_quote = QUOTED_WORDS.iter().any(|w| w.eq_ignore_ascii_case(name))
        || crate::keyword::Keyword::lookup(name).is_some_and(crate::keyword::Keyword::is_reserved);
    if well_formed && !must_quote {
        name.to_string()
    } else {
        back_quote(name)
    }
}

/**
 * `name` back-quoted, as the engine writes a column name in `CREATE TABLE`: `` ` ``,
 * the name with `` ` `` and `\` escaped by a backslash and the control characters
 * `\b \f \n \r \t \0` by name (the escapes of [`quote_string`]), `` ` ``. Any other
 * character is written as it is, as there.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::back_quote;
 *
 * assert_eq!(back_quote("a"), "`a`");
 * assert_eq!(back_quote("a`b"), "`a\\`b`");
 * assert_eq!(back_quote("a\tb"), "`a\\tb`");
 * ```
 */
pub fn back_quote(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('`');
    for c in name.chars() {
        let escape = match c {
            '`' => '`',
            '\\' => '\\',
            '\u{8}' => 'b',
            '\u{c}' => 'f',
            '\n' => 'n',
            '\r' => 'r',
            '\t' => 't',
            '\0' => '0',
            c => {
                out.push(c);
                continue;
            }
        };
        out.push('\\');
        out.push(escape);
    }
    out.push('`');
    out
}

/**
 * `bytes` as a single-quoted string literal, with `\b \f \n \r \t \0 \\ \'` escaped
 * and every other byte as it is. Bytes that are not UTF-8
 * become U+FFFD in the returned `String`.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::quote_string;
 *
 * assert_eq!(quote_string(b"it's"), "'it\\'s'");
 * assert_eq!(quote_string(b"a\nb"), "'a\\nb'");
 * ```
 */
pub fn quote_string(bytes: &[u8]) -> String {
    let mut out = Vec::with_capacity(bytes.len() + 2);
    write_quoted(bytes, &mut out);
    String::from_utf8_lossy(&out).into_owned()
}

/**
 * The text of a numeric literal, written from its value as the engine writes a number
 * field: an integer in decimal, a float in its shortest round-trip form (exponent form
 * below 1e-6 and from 1e21 on), with a `.` after a float that would otherwise read as
 * an integer (`1000.`, `-0.`).
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_number, NumberLiteral, NumberValue};
 *
 * let lit = |text: &str, value| NumberLiteral { text: text.into(), value };
 * assert_eq!(format_number(&lit("0x1F", NumberValue::UInt64(31))), "31");
 * assert_eq!(format_number(&lit("1e3", NumberValue::Float64(1000.0))), "1000.");
 * assert_eq!(format_number(&lit("1e-7", NumberValue::Float64(1e-7))), "1e-7");
 * assert_eq!(format_number(&lit("2.5e-3", NumberValue::Float64(0.0025))), "0.0025");
 * ```
 */
pub fn format_number(lit: &NumberLiteral) -> String {
    match lit.value {
        NumberValue::UInt64(v) => v.to_string(),
        NumberValue::Int64(v) => v.to_string(),
        NumberValue::Float64(v) => {
            let mut out = Vec::new();
            write_text(
                &DataType::Float64,
                &Value::Float64(v),
                TextStyle::Plain,
                &mut out,
            );
            let mut text = String::from_utf8_lossy(&out).into_owned();
            if text.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
                text.push('.');
            }
            text
        }
    }
}

/**
 * The type name `name` spaced as the engine writes a type it parsed: the words as
 * written (the engine does not respell `int` as `Int32` in a query's text), `, ` between
 * arguments, ` = ` in a pair, strings in single quotes with backslash escapes, and
 * quoted names as identifiers. `name` is either the parser's compact text
 * (`Decimal(10,2)`, `Enum8('a''b'=1)`) or a canonical type name, which comes back as
 * it is.
 *
 * # Examples
 *
 * ```text
 * Decimal(10,2)                ->  Decimal(10, 2)
 * Enum8('a''b'=-1)             ->  Enum8('a\'b' = -1)
 * Tuple(x Int8,`y z` String)   ->  Tuple(x Int8, `y z` String)
 * ```
 */
pub(crate) fn type_text(name: &str) -> String {
    let chars: Vec<char> = name.chars().collect();
    let mut out = String::with_capacity(name.len() + 8);
    let mut i = 0;
    // Drop spaces at the end of `out` before a separator or `)`.
    let trim = |out: &mut String| {
        while out.ends_with(' ') {
            out.pop();
        }
    };
    while i < chars.len() {
        let c = chars[i];
        match c {
            '\'' | '`' => {
                // A quoted string or name: `''` / `` `` `` and a backslash escape the
                // quote, as both the compact and the canonical spelling write it.
                let mut text = String::new();
                i += 1;
                while i < chars.len() {
                    let d = chars[i];
                    if d == '\\' && i + 1 < chars.len() {
                        text.push(match chars[i + 1] {
                            'n' => '\n',
                            't' => '\t',
                            'r' => '\r',
                            '0' => '\0',
                            'b' => '\u{8}',
                            'f' => '\u{c}',
                            other => other,
                        });
                        i += 2;
                    } else if d == c && chars.get(i + 1) == Some(&c) {
                        text.push(c);
                        i += 2;
                    } else if d == c {
                        i += 1;
                        break;
                    } else {
                        text.push(d);
                        i += 1;
                    }
                }
                if c == '\'' {
                    out.push_str(&quote_string(text.as_bytes()));
                } else {
                    out.push_str(&quote_identifier(&text));
                }
                continue;
            }
            ',' => {
                trim(&mut out);
                out.push_str(", ");
            }
            '=' => {
                trim(&mut out);
                out.push_str(" = ");
            }
            '(' => out.push('('),
            ')' => {
                trim(&mut out);
                out.push(')');
            }
            c if c.is_whitespace() => {
                if !(out.is_empty() || out.ends_with(' ') || out.ends_with('(')) {
                    out.push(' ');
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    trim(&mut out);
    out
}

/**
 * The text being written: the output, the layout, and the indentation level of the
 * current line in the multi-line layout (four spaces per level).
 */
pub(crate) struct Writer {
    out: String,
    layout: Layout,
    indent: usize,
}

impl Writer {
    /** An empty text in `layout`. */
    pub(crate) fn new(layout: Layout) -> Writer {
        Writer {
            out: String::new(),
            layout,
            indent: 0,
        }
    }

    /** The written text. */
    pub(crate) fn finish(self) -> String {
        self.out
    }

    /** Write the canonical `EXPLAIN` prefix and any non-default options followed by a space. */
    pub(super) fn explain_prefix(&mut self, options: &ExplainOptions) {
        if options.is_default() {
            self.push("EXPLAIN ");
            return;
        }
        if options.analyze && options.io && options.format.is_none() {
            self.push("EXPLAIN ANALYZE ");
            return;
        }
        self.push("EXPLAIN (");
        let mut first = true;
        if options.analyze {
            self.push("ANALYZE");
            first = false;
        }
        if options.io {
            if !first {
                self.push(", ");
            }
            self.push("IO");
            first = false;
        }
        if let Some(format) = options.format {
            if !first {
                self.push(", ");
            }
            self.push("FORMAT ");
            self.push(format.as_str());
        }
        self.push(") ");
    }

    fn insert_stmt(&mut self, insert: &Insert) {
        if let Some(with) = &insert.with {
            self.with_clause(with);
            self.clause_break();
        }
        self.push(if insert.replace {
            "REPLACE INTO "
        } else {
            "INSERT INTO "
        });
        match &insert.target {
            InsertTarget::Table(table) => {
                self.qualified(table.schema.as_deref(), &table.name);
            }
            InsertTarget::Function { name, args } => {
                self.push("FUNCTION ");
                self.qualified(name.schema.as_deref(), &name.name);
                self.push("(");
                for (i, arg) in args.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.table_function_arg(arg);
                }
                self.push(")");
            }
        }
        if let Some(columns) = &insert.columns {
            self.push(" (");
            for (i, col) in columns.iter().enumerate() {
                if i > 0 {
                    self.push(", ");
                }
                self.push(&quote_identifier(col));
            }
            self.push(")");
        }
        if let Some(overriding) = insert.overriding {
            self.push(match overriding {
                InsertOverriding::SystemValue => " OVERRIDING SYSTEM VALUE",
                InsertOverriding::UserValue => " OVERRIDING USER VALUE",
            });
        }
        let pre_source_settings = matches!(
            insert.source,
            InsertSource::Format(_) | InsertSource::SelectWithFormat(..)
        );
        if pre_source_settings && !insert.settings.is_empty() {
            self.push(" SETTINGS ");
            self.settings(&insert.settings);
        }
        match &insert.source {
            InsertSource::DefaultValues => {
                self.push(" DEFAULT VALUES");
            }
            InsertSource::Values(rows) => {
                self.push(" VALUES ");
                for (i, row) in rows.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.push("(");
                    for (j, expr) in row.iter().enumerate() {
                        if j > 0 {
                            self.push(", ");
                        }
                        self.expr(expr, false);
                    }
                    self.push(")");
                }
            }
            InsertSource::Select(select) => {
                self.clause_break();
                self.select(select);
            }
            InsertSource::SelectWithFormat(select, format) => {
                self.clause_break();
                self.select(select);
                self.push(" FORMAT ");
                self.push(format);
            }
            InsertSource::Format(format) => {
                self.push(" FORMAT ");
                self.push(format);
            }
        }
        if let Some(conflict) = &insert.on_conflict {
            self.push(" ON CONFLICT");
            if !conflict.columns.is_empty() {
                self.push(" (");
                for (i, col) in conflict.columns.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.push(&quote_identifier(col));
                }
                self.push(")");
            }
            match &conflict.action {
                ConflictAction::DoNothing => self.push(" DO NOTHING"),
                ConflictAction::DoUpdate {
                    assignments,
                    where_clause,
                } => {
                    self.push(" DO UPDATE SET ");
                    self.format_assignments(assignments);
                    if let Some(cond) = where_clause {
                        self.push(" WHERE ");
                        self.expr(cond, false);
                    }
                }
            }
        }
        if let Some(returning) = &insert.returning {
            self.push(" RETURNING");
            self.list(returning, |w, col| w.result_column(col));
        }
        if !pre_source_settings && !insert.settings.is_empty() {
            self.clause_break();
            self.push("SETTINGS ");
            self.settings(&insert.settings);
        }
    }

    fn format_assignments(&mut self, assignments: &[(String, Expr)]) {
        for (i, (col, expr)) in assignments.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.push(&quote_identifier(col));
            self.push(" = ");
            self.expr(expr, false);
        }
    }

    fn update_stmt(&mut self, update: &Update) {
        if let Some(with) = &update.with {
            self.with_clause(with);
            self.clause_break();
        }
        self.push("UPDATE ");
        self.qualified(update.table.schema.as_deref(), &update.table.name);
        if let Some(alias) = &update.alias {
            self.push(" AS ");
            self.push(&quote_identifier(alias));
        }
        self.push(" SET ");
        self.format_assignments(&update.assignments);
        if let Some(from) = &update.from {
            self.clause_break();
            self.push("FROM");
            self.join_tree(from);
        }
        if let Some(selection) = &update.selection {
            self.push(" WHERE ");
            self.expr(selection, false);
        }
        if let Some(returning) = &update.returning {
            self.push(" RETURNING");
            self.list(returning, |w, col| w.result_column(col));
        }
        if !update.settings.is_empty() {
            self.clause_break();
            self.push("SETTINGS ");
            self.settings(&update.settings);
        }
    }

    fn delete_stmt(&mut self, delete: &Delete) {
        if let Some(with) = &delete.with {
            self.with_clause(with);
            self.clause_break();
        }
        self.push("DELETE FROM ");
        self.qualified(delete.table.schema.as_deref(), &delete.table.name);
        if let Some(alias) = &delete.alias {
            self.push(" AS ");
            self.push(&quote_identifier(alias));
        }
        if let Some(using) = &delete.using {
            self.clause_break();
            self.push("USING");
            self.join_tree(using);
        }
        if let Some(where_clause) = &delete.where_clause {
            self.push(" WHERE ");
            self.expr(where_clause, false);
        }
        if let Some(returning) = &delete.returning {
            self.push(" RETURNING");
            self.list(returning, |w, col| w.result_column(col));
        }
        if !delete.settings.is_empty() {
            self.clause_break();
            self.push("SETTINGS ");
            self.settings(&delete.settings);
        }
    }

    fn merge_stmt(&mut self, merge: &Merge) {
        if let Some(with) = &merge.with {
            self.with_clause(with);
            self.clause_break();
        }
        self.push("MERGE INTO ");
        self.qualified(merge.target.schema.as_deref(), &merge.target.name);
        if let Some(alias) = &merge.target_alias {
            self.push(" AS ");
            self.push(&quote_identifier(alias));
        }
        self.clause_break();
        self.push("USING");
        self.source(&merge.source);
        self.push(" ON ");
        self.expr(&merge.on, false);
        for clause in &merge.clauses {
            self.clause_break();
            match clause.match_kind {
                MergeMatchKind::Matched => self.push("WHEN MATCHED"),
                MergeMatchKind::NotMatchedByTarget => self.push("WHEN NOT MATCHED"),
                MergeMatchKind::NotMatchedBySource => self.push("WHEN NOT MATCHED BY SOURCE"),
            }
            if let Some(cond) = &clause.condition {
                self.push(" AND ");
                self.expr(cond, false);
            }
            self.push(" THEN ");
            match &clause.action {
                MergeAction::Update(assignments) => {
                    self.push("UPDATE SET ");
                    self.format_assignments(assignments);
                }
                MergeAction::Delete => self.push("DELETE"),
                MergeAction::Insert {
                    columns,
                    overriding,
                    values,
                } => {
                    self.push("INSERT");
                    if let Some(cols) = columns {
                        self.push(" (");
                        for (i, col) in cols.iter().enumerate() {
                            if i > 0 {
                                self.push(", ");
                            }
                            self.push(&quote_identifier(col));
                        }
                        self.push(")");
                    }
                    if let Some(ov) = overriding {
                        self.push(match ov {
                            InsertOverriding::SystemValue => " OVERRIDING SYSTEM VALUE",
                            InsertOverriding::UserValue => " OVERRIDING USER VALUE",
                        });
                    }
                    match values {
                        None => self.push(" DEFAULT VALUES"),
                        Some(vals) => {
                            self.push(" VALUES (");
                            for (i, expr) in vals.iter().enumerate() {
                                if i > 0 {
                                    self.push(", ");
                                }
                                self.expr(expr, false);
                            }
                            self.push(")");
                        }
                    }
                }
                MergeAction::DoNothing => self.push("DO NOTHING"),
            }
        }
        if let Some(returning) = &merge.returning {
            self.push(" RETURNING");
            self.list(returning, |w, col| w.result_column(col));
        }
        if !merge.settings.is_empty() {
            self.clause_break();
            self.push("SETTINGS ");
            self.settings(&merge.settings);
        }
    }

    fn alter_table_stmt(&mut self, alter: &crate::ast_ddl::AlterTable) {
        self.push("ALTER TABLE ");
        self.qualified(alter.name.schema.as_deref(), &alter.name.name);
        self.push(" ");
        for (i, cmd) in alter.commands.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.alter_command(cmd);
        }
        if !alter.settings.is_empty() {
            self.clause_break();
            self.push("SETTINGS ");
            self.settings(&alter.settings);
        }
    }

    /** Whether the layout is multi-line. */
    fn multiline(&self) -> bool {
        self.layout == Layout::MultiLine
    }

    /** Append `text`. */
    fn push(&mut self, text: &str) {
        self.out.push_str(text);
    }

    /**
     * Break the line before the next clause: a newline and the current indentation in
     * the multi-line layout, a space on one line.
     */
    fn clause_break(&mut self) {
        if self.multiline() {
            self.newline();
        } else {
            self.out.push(' ');
        }
    }

    /** A newline and the current indentation (multi-line layout only). */
    fn newline(&mut self) {
        self.out.push('\n');
        for _ in 0..self.indent {
            self.out.push_str("    ");
        }
    }

    /**
     * Write `items` with `each` as a clause list after the keyword already written:
     * ` a, b` on one line or for a single item; in the multi-line layout several items
     * go one per line. The items are one level deeper either way, so a block inside a
     * single item is indented as the engine indents it (`SELECT (` ... `    )`).
     */
    fn list<T>(&mut self, items: &[T], mut each: impl FnMut(&mut Writer, &T)) {
        self.indent += 1;
        if self.multiline() && items.len() > 1 {
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    self.out.push(',');
                }
                self.newline();
                each(self, item);
            }
        } else {
            for (i, item) in items.iter().enumerate() {
                self.out.push_str(if i == 0 { " " } else { ", " });
                each(self, item);
            }
        }
        self.indent -= 1;
    }

    /**
     * Write `select` as a parenthesized block (see [`Writer::block`]).
     */
    fn subquery_block(&mut self, select: &Select) {
        self.block(|w| w.select(select));
    }

    /**
     * Write what `body` writes as a parenthesized block: `(...)` on one line; in the
     * multi-line layout `(`, the content on its own lines one level deeper, and `)` on a
     * line of its own at the current level.
     */
    fn block(&mut self, body: impl FnOnce(&mut Writer)) {
        self.out.push('(');
        if self.multiline() {
            self.indent += 1;
            self.newline();
            body(self);
            self.indent -= 1;
            self.newline();
        } else {
            body(self);
        }
        self.out.push(')');
    }
}

#[cfg(test)]
mod tests {
    use super::type_text;

    #[test]
    fn type_text_spaces_the_compact_spelling() {
        assert_eq!(type_text("Decimal(10,2)"), "Decimal(10, 2)");
        assert_eq!(type_text("int"), "int");
        assert_eq!(
            type_text("Enum8('a''b'=-1,'c'=2)"),
            "Enum8('a\\'b' = -1, 'c' = 2)"
        );
        assert_eq!(
            type_text("Tuple(x Int8,`y z` Array(String))"),
            "Tuple(x Int8, `y z` Array(String))"
        );
        assert_eq!(
            type_text("DateTime64(3,'Europe/Moscow')"),
            "DateTime64(3, 'Europe/Moscow')"
        );
        assert_eq!(type_text("Enum('a\\\\b'=1)"), "Enum('a\\\\b' = 1)");
        assert_eq!(type_text("INT(11) UNSIGNED"), "INT(11) UNSIGNED");
    }

    #[test]
    fn type_text_keeps_a_canonical_name() {
        for name in [
            "Decimal(10, 2)",
            "Enum8('a\\'b' = -1, 'c' = 2)",
            "DateTime('UTC')",
            "Map(String, Array(UInt8))",
        ] {
            assert_eq!(type_text(name), name);
        }
    }

    #[test]
    fn alter_table_with_settings_formats_and_round_trips() {
        let sql = "ALTER TABLE t DELETE WHERE a = 1 SETTINGS wait_for_mutations = 1";
        let ast = crate::parse(sql).unwrap();
        let formatted = crate::format_statement(&ast.statements[0], crate::Layout::OneLine)
            .expect("ALTER TABLE formats");
        assert_eq!(formatted, sql);
        let reparsed = crate::parse(&formatted).expect("formatted ALTER TABLE must reparse");
        assert_eq!(reparsed.statements[0], ast.statements[0]);
    }
}
