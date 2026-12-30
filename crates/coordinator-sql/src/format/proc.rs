/*!
 * Canonical SQL formatting for stored procedures (`CREATE PROCEDURE`, `CALL`),
 * anonymous `DO` blocks, and every procedural statement so persisted metadata in
 * `metadata/<db>/procedures/<name>.sql` round-trips losslessly through [`crate::parse`].
 */

use crate::ast_ddl::DropKind;
use crate::ast_proc::{
    CallStatement, CreateProcedure, DoStatement, ProcBlock, ProcStmt, ProcVarDecl, ProcedureParam,
    ProcedureParamMode,
};
use crate::ast_stmt::Statement;
use crate::format::{Layout, Writer, back_quote, format_statement, quote_identifier};
use crate::keyword::Keyword;

/**
 * Procedural contextual keywords that the parser treats specially in declaration,
 * `SELECT ... INTO`, parameter, or loop-jump positions unless quoted.
 */
const CONTEXTUAL_PROC_KEYWORDS: &[&str] = &[
    "in",
    "out",
    "inout",
    "declare",
    "begin",
    "end",
    "elsif",
    "elseif",
    "exception",
    "strict",
];

/** Format a procedural parameter, variable, or label identifier so it always round-trips through `parse_ident`. */
fn format_proc_ident(name: &str) -> String {
    let bytes = name.as_bytes();
    let well_formed = !bytes.is_empty()
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_');
    let reserved = Keyword::lookup(name).is_some_and(|kw| !kw.can_be_identifier())
        || CONTEXTUAL_PROC_KEYWORDS
            .iter()
            .any(|kw| name.eq_ignore_ascii_case(kw));
    if well_formed && !reserved {
        name.to_owned()
    } else {
        back_quote(name)
    }
}

impl Writer {
    /** Format a `CREATE [OR REPLACE] PROCEDURE` statement. */
    pub(super) fn create_procedure(&mut self, create: &CreateProcedure) {
        self.push("CREATE ");
        if create.or_replace {
            self.push("OR REPLACE ");
        }
        self.push("PROCEDURE ");
        if create.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.qualified(create.name.schema.as_deref(), &create.name.name);
        if let Some(uuid) = create.uuid {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(uuid));
            self.push("'");
        }
        self.push("(");
        for (i, param) in create.params.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.procedure_param(param);
        }
        self.push(") AS ");
        self.proc_block(&create.body);
    }

    /** Format one procedure parameter signature. */
    pub(super) fn procedure_param(&mut self, param: &ProcedureParam) {
        if param.mode != ProcedureParamMode::In {
            self.push(param.mode.as_str());
            self.push(" ");
        } else {
            self.push("IN ");
        }
        self.push(&format_proc_ident(&param.name));
        self.push(" ");
        self.push(&param.type_name);
        if let Some(default) = &param.default {
            self.push(" = ");
            self.expr(default, false);
        }
    }

    /** Format `CALL [db.]name(args...)`. */
    pub(super) fn call_stmt(&mut self, call: &CallStatement) {
        self.push("CALL ");
        self.qualified(call.name.schema.as_deref(), &call.name.name);
        self.push("(");
        for (i, arg) in call.args.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.expr(arg, false);
        }
        self.push(")");
    }

    /** Format `DO [DECLARE ...] BEGIN ... END`. */
    pub(super) fn do_stmt(&mut self, stmt: &DoStatement) {
        self.push("DO ");
        self.proc_block(&stmt.body);
    }

    /** Format one `[DECLARE ...] BEGIN ... [EXCEPTION ...] END` block. */
    pub(super) fn proc_block(&mut self, block: &ProcBlock) {
        if !block.declarations.is_empty() {
            self.push("DECLARE ");
            for decl in &block.declarations {
                self.proc_var_decl(decl);
                self.push("; ");
            }
        }
        self.push("BEGIN ");
        for stmt in &block.body {
            self.proc_stmt(stmt);
            self.push("; ");
        }
        if !block.exceptions.is_empty() {
            self.push("EXCEPTION ");
            for handler in &block.exceptions {
                self.push("WHEN ");
                for (i, cond) in handler.conditions.iter().enumerate() {
                    if i > 0 {
                        self.push(" OR ");
                    }
                    self.push(cond);
                }
                self.push(" THEN ");
                for stmt in &handler.body {
                    self.proc_stmt(stmt);
                    self.push("; ");
                }
            }
        }
        self.push("END");
    }

    fn proc_var_decl(&mut self, decl: &ProcVarDecl) {
        self.push(&format_proc_ident(&decl.name));
        self.push(" ");
        self.push(&decl.type_name);
        if let Some(default) = &decl.default {
            self.push(" = ");
            self.expr(default, false);
        }
    }

    /** Format one procedural statement. */
    fn proc_stmt(&mut self, stmt: &ProcStmt) {
        match stmt {
            ProcStmt::Declare(decl) => {
                self.push("DECLARE ");
                self.proc_var_decl(decl);
            }
            ProcStmt::Assign { name, value } => {
                self.push("SET ");
                self.push(&format_proc_ident(name));
                self.push(" = ");
                self.expr(value, false);
            }
            ProcStmt::SelectInto {
                query,
                targets,
                strict,
            } => {
                self.select(query);
                self.push(" INTO ");
                if *strict {
                    self.push("STRICT ");
                }
                for (i, target) in targets.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.push(&format_proc_ident(target));
                }
            }
            ProcStmt::If {
                branches,
                else_branch,
            } => {
                for (i, (cond, body)) in branches.iter().enumerate() {
                    if i == 0 {
                        self.push("IF ");
                    } else {
                        self.push("ELSIF ");
                    }
                    self.expr(cond, false);
                    self.push(" THEN ");
                    for s in body {
                        self.proc_stmt(s);
                        self.push("; ");
                    }
                }
                if !else_branch.is_empty() {
                    self.push("ELSE ");
                    for s in else_branch {
                        self.proc_stmt(s);
                        self.push("; ");
                    }
                }
                self.push("END IF");
            }
            ProcStmt::While {
                label,
                condition,
                body,
            } => {
                if let Some(lbl) = label {
                    self.push("<<");
                    self.push(&format_proc_ident(lbl));
                    self.push(">> ");
                }
                self.push("WHILE ");
                self.expr(condition, false);
                self.push(" LOOP ");
                for s in body {
                    self.proc_stmt(s);
                    self.push("; ");
                }
                self.push("END LOOP");
            }
            ProcStmt::Loop { label, body } => {
                if let Some(lbl) = label {
                    self.push("<<");
                    self.push(&format_proc_ident(lbl));
                    self.push(">> ");
                }
                self.push("LOOP ");
                for s in body {
                    self.proc_stmt(s);
                    self.push("; ");
                }
                self.push("END LOOP");
            }
            ProcStmt::ForRange {
                label,
                var,
                reverse,
                start,
                end,
                step,
                body,
            } => {
                if let Some(lbl) = label {
                    self.push("<<");
                    self.push(&format_proc_ident(lbl));
                    self.push(">> ");
                }
                self.push("FOR ");
                self.push(&format_proc_ident(var));
                self.push(" IN ");
                if *reverse {
                    self.push("REVERSE ");
                }
                self.expr(start, false);
                self.push("..");
                self.expr(end, false);
                if let Some(step) = step {
                    self.push(" BY ");
                    self.expr(step, false);
                }
                self.push(" LOOP ");
                for s in body {
                    self.proc_stmt(s);
                    self.push("; ");
                }
                self.push("END LOOP");
            }
            ProcStmt::ForQuery {
                label,
                var,
                query,
                body,
            } => {
                if let Some(lbl) = label {
                    self.push("<<");
                    self.push(&format_proc_ident(lbl));
                    self.push(">> ");
                }
                self.push("FOR ");
                self.push(&format_proc_ident(var));
                self.push(" IN (");
                self.select(query);
                self.push(") LOOP ");
                for s in body {
                    self.proc_stmt(s);
                    self.push("; ");
                }
                self.push("END LOOP");
            }
            ProcStmt::Exit { label, when } => {
                self.push("EXIT");
                if let Some(lbl) = label {
                    self.push(" ");
                    self.push(&format_proc_ident(lbl));
                }
                if let Some(cond) = when {
                    self.push(" WHEN ");
                    self.expr(cond, false);
                }
            }
            ProcStmt::Continue { label, when } => {
                self.push("CONTINUE");
                if let Some(lbl) = label {
                    self.push(" ");
                    self.push(&format_proc_ident(lbl));
                }
                if let Some(cond) = when {
                    self.push(" WHEN ");
                    self.expr(cond, false);
                }
            }
            ProcStmt::Return => self.push("RETURN"),
            ProcStmt::RaiseException { message, args } => {
                self.push("RAISE EXCEPTION ");
                self.expr(message, false);
                for arg in args {
                    self.push(", ");
                    self.expr(arg, false);
                }
            }
            ProcStmt::Block(block) => self.proc_block(block),
            ProcStmt::Call(call) => self.call_stmt(call),
            ProcStmt::Sql(inner) => self.embedded_sql_stmt(inner),
        }
    }

    /** Format any embedded SQL statement inside a procedure body so it round-trips losslessly. */
    fn embedded_sql_stmt(&mut self, stmt: &Statement) {
        if let Some(text) = format_statement(stmt, Layout::OneLine) {
            self.push(&text);
            return;
        }
        match stmt {
            Statement::Truncate { table, if_exists } => {
                self.push("TRUNCATE TABLE ");
                if *if_exists {
                    self.push("IF EXISTS ");
                }
                self.qualified(table.schema.as_deref(), &table.name);
            }
            Statement::Drop(drop) => {
                self.push("DROP ");
                if drop.temporary {
                    self.push("TEMPORARY ");
                }
                self.push(match drop.kind {
                    DropKind::Table => "TABLE ",
                    DropKind::Index => "INDEX ",
                    DropKind::View => "VIEW ",
                    DropKind::MaterializedView => "MATERIALIZED VIEW ",
                    DropKind::Dictionary => "DICTIONARY ",
                    DropKind::Function => "FUNCTION ",
                    DropKind::Sequence => "SEQUENCE ",
                    DropKind::Trigger => "TRIGGER ",
                    DropKind::Procedure => "PROCEDURE ",
                });
                if drop.if_exists {
                    self.push("IF EXISTS ");
                }
                self.qualified(drop.name.schema.as_deref(), &drop.name.name);
                if let Some(table) = &drop.table {
                    self.push(" ON ");
                    self.qualified(table.schema.as_deref(), &table.name);
                }
                if drop.sync {
                    self.push(" SYNC");
                }
            }
            Statement::RenameTable { from, to } => {
                self.push("RENAME TABLE ");
                self.qualified(from.schema.as_deref(), &from.name);
                self.push(" TO ");
                self.qualified(to.schema.as_deref(), &to.name);
            }
            Statement::DropDatabase(drop) => {
                self.push("DROP DATABASE ");
                if drop.if_exists {
                    self.push("IF EXISTS ");
                }
                self.push(&quote_identifier(&drop.name));
                if drop.sync {
                    self.push(" SYNC");
                }
            }
            Statement::UseDatabase(db) => {
                self.push("USE ");
                self.push(&quote_identifier(db));
            }
            Statement::Savepoint(name) => {
                self.push("SAVEPOINT ");
                self.push(&quote_identifier(name));
            }
            Statement::RollbackToSavepoint(name) => {
                self.push("ROLLBACK TO SAVEPOINT ");
                self.push(&quote_identifier(name));
            }
            Statement::ReleaseSavepoint(name) => {
                self.push("RELEASE SAVEPOINT ");
                self.push(&quote_identifier(name));
            }
            _ => {
                debug_assert!(
                    false,
                    "unformattable embedded SQL statement reached procedure formatter: {stmt:?}"
                );
            }
        }
    }
}

/**
 * Whether `stmt` can be formatted losslessly inside a persisted stored procedure body
 * without colliding with procedural syntax (such as `SET var = expr`).
 */
pub fn can_format_proc_embedded_sql(stmt: &Statement) -> bool {
    if format_statement(stmt, Layout::OneLine).is_some() {
        return true;
    }
    matches!(
        stmt,
        Statement::Truncate { .. }
            | Statement::Drop(_)
            | Statement::RenameTable { .. }
            | Statement::DropDatabase(_)
            | Statement::UseDatabase(_)
            | Statement::Savepoint(_)
            | Statement::RollbackToSavepoint(_)
            | Statement::ReleaseSavepoint(_)
    )
}

/** Format a [`CreateProcedure`] statement canonically so it round-trips through [`crate::parse`]. */
pub fn format_create_procedure(create: &CreateProcedure, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.create_procedure(create);
    w.finish()
}

/** Format a [`CallStatement`] canonically. */
pub fn format_call(call: &CallStatement, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.call_stmt(call);
    w.finish()
}

/** Format a [`DoStatement`] canonically. */
pub fn format_do(stmt: &DoStatement, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.do_stmt(stmt);
    w.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse;

    #[test]
    fn contextual_procedural_keyword_identifiers_round_trip() {
        let cases = [
            "CREATE PROCEDURE p() AS DECLARE `begin` Int64 = 1; `declare` Int64 = 2; `strict` Int64 = 0; BEGIN SELECT 1 INTO `strict`; RETURN; END",
            "CREATE PROCEDURE p_labels() AS BEGIN <<`end`>> LOOP EXIT `end`; END LOOP; <<`elsif`>> LOOP CONTINUE `elsif`; END LOOP; <<`elseif`>> LOOP EXIT `elseif`; END LOOP; <<`exception`>> LOOP EXIT `exception`; END LOOP; END",
        ];

        for sql in cases {
            let ast = parse(sql).unwrap_or_else(|e| panic!("initial parse failed for {sql}: {e}"));
            let formatted = format_statement(&ast.statements[0], Layout::OneLine)
                .expect("procedure statement formats");
            let reparsed = parse(&formatted)
                .unwrap_or_else(|e| panic!("re-parse failed for {formatted}: {e}"));
            assert_eq!(reparsed.statements[0], ast.statements[0], "{formatted}");
        }
    }
}
