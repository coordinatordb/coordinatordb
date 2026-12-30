/*!
 * Parser for stored procedures (`CREATE [OR REPLACE] PROCEDURE`, `CALL`),
 * anonymous procedural blocks (`DO`), and procedural control-flow statements
 * (`DECLARE`, `SET`, `:=`, `SELECT ... INTO`, `IF`/`ELSIF`/`ELSE`, `WHILE`,
 * `LOOP`, `FOR` range / query, `EXIT`, `CONTINUE`, `RETURN`, `RAISE EXCEPTION`,
 * nested `BEGIN ... EXCEPTION WHEN ... THEN ... END`).
 */

use crate::ast_proc::{
    CallStatement, CreateProcedure, DoStatement, ExceptionHandler, ProcBlock, ProcStmt,
    ProcVarDecl, ProcedureParam, ProcedureParamMode,
};
use crate::ast_stmt::Statement;
use crate::keyword::Keyword;
use crate::parser::Parser;
use crate::token::TokenKind;
use coordinator_types::Result;

impl<'a> Parser<'a> {
    /**
     * Parse `CREATE [OR REPLACE] PROCEDURE [IF NOT EXISTS] [db.]name [UUID '...']
     * ([IN|OUT|INOUT] p T [= default], ...) [AS] {$$ ... $$ | [DECLARE ...] BEGIN ... END}`.
     *
     * Entered with cursor positioned on `PROCEDURE` (after `CREATE [OR REPLACE]`).
     */
    pub(crate) fn parse_create_procedure(&mut self, or_replace: bool) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // PROCEDURE

        let if_not_exists = self.parse_if_not_exists()?;
        let name = self.parse_qualified_name()?;
        let uuid = self.parse_metadata_uuid()?;

        self.expect(&TokenKind::LParen, "'(' after procedure name")?;
        let mut params = Vec::new();
        if !self.check(&TokenKind::RParen) {
            loop {
                params.push(self.parse_procedure_param()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect(&TokenKind::RParen, "')' after procedure parameter list")?;

        // Optional `LANGUAGE sql` clause accepted for ergonomic compatibility.
        if self.at_ident_eq("language") {
            self.mark_keyword(self.pos);
            self.bump();
            let _lang = self.parse_ident()?;
        }

        let _ = self.eat_kw(Keyword::As);
        let body = self.parse_proc_body_source()?;

        Ok(Statement::CreateProcedure(Box::new(CreateProcedure {
            uuid,
            or_replace,
            if_not_exists,
            name,
            params,
            body,
        })))
    }

    /** Parse one `[IN | OUT | INOUT] name Type [= expr | := expr | DEFAULT expr]` parameter. */
    fn parse_procedure_param(&mut self) -> Result<ProcedureParam> {
        let mode_has_name_and_type = !matches!(
            self.kind_at(2),
            TokenKind::RParen
                | TokenKind::Comma
                | TokenKind::Eq
                | TokenKind::ColonEq
                | TokenKind::LParen
                | TokenKind::Keyword(Keyword::Default)
                | TokenKind::Eof
        );
        let mode = if self.eat_kw(Keyword::In) {
            ProcedureParamMode::In
        } else if mode_has_name_and_type && self.at_ident_eq("inout") {
            self.mark_keyword(self.pos);
            self.bump();
            ProcedureParamMode::InOut
        } else if mode_has_name_and_type && self.at_ident_eq("out") {
            self.mark_keyword(self.pos);
            self.bump();
            ProcedureParamMode::Out
        } else {
            ProcedureParamMode::In
        };

        let name = self.parse_ident()?;
        let type_name = self.parse_type_name()?;
        let default = if self.eat(&TokenKind::Eq)
            || self.eat(&TokenKind::ColonEq)
            || self.eat_kw(Keyword::Default)
        {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(ProcedureParam {
            mode,
            name,
            type_name,
            default,
        })
    }

    /** Parse `CALL [db.]name([arg1, arg2, ...])`. */
    pub(crate) fn parse_call(&mut self) -> Result<Statement> {
        let call = self.parse_call_inner()?;
        Ok(Statement::Call(Box::new(call)))
    }

    fn parse_call_inner(&mut self) -> Result<CallStatement> {
        self.mark_keyword(self.pos);
        self.bump(); // CALL
        let name = self.parse_qualified_name()?;
        let mut args = Vec::new();
        if self.eat(&TokenKind::LParen) {
            if !self.check(&TokenKind::RParen) {
                loop {
                    args.push(self.parse_expr()?);
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
            }
            self.expect(&TokenKind::RParen, "')' after CALL arguments")?;
        }
        Ok(CallStatement { name, args })
    }

    /** Parse `DO [LANGUAGE ...] {$$ ... $$ | '...' | [DECLARE ...] BEGIN ... END}`. */
    pub(crate) fn parse_do(&mut self) -> Result<Statement> {
        self.expect_kw(Keyword::Do)?;
        if self.at_ident_eq("language") {
            self.mark_keyword(self.pos);
            self.bump();
            let _lang = self.parse_ident()?;
        }
        let body = self.parse_proc_body_source()?;
        Ok(Statement::Do(Box::new(DoStatement { body })))
    }

    /** Parse a procedural body from either a string/dollar-quoted literal or an inline block. */
    fn parse_proc_body_source(&mut self) -> Result<ProcBlock> {
        if let TokenKind::Str(text) = self.kind().clone() {
            self.bump();
            let mut inner = Parser::new(&text)?;
            inner.depth = self.depth;
            let block = inner.parse_proc_block()?;
            // Optional trailing semicolon(s) inside a dollar-quoted body.
            while inner.eat(&TokenKind::Semicolon) {}
            if inner.kind() != &TokenKind::Eof {
                return inner.error("unexpected token after procedure body");
            }
            Ok(block)
        } else {
            self.parse_proc_block()
        }
    }

    /** Parse `[DECLARE decls...] BEGIN stmts... [EXCEPTION WHEN ... THEN ...] END`. */
    pub(crate) fn parse_proc_block(&mut self) -> Result<ProcBlock> {
        self.enter()?;
        let result = self.parse_proc_block_inner();
        self.leave();
        result
    }

    fn parse_proc_block_inner(&mut self) -> Result<ProcBlock> {
        let mut declarations = Vec::new();
        if self.at_ident_eq("declare") {
            self.mark_keyword(self.pos);
            self.bump();
            while !self.check_kw(Keyword::Begin) {
                if self.eat(&TokenKind::Semicolon) {
                    continue;
                }
                if self.at_eof() {
                    return self.error("expected BEGIN after DECLARE section");
                }
                // Allow optional repeated `DECLARE` keyword before each declaration.
                if self.at_ident_eq("declare") {
                    self.mark_keyword(self.pos);
                    self.bump();
                }
                declarations.push(self.parse_proc_var_decl()?);
                self.expect(&TokenKind::Semicolon, "';' after variable declaration")?;
            }
        }

        self.expect_kw(Keyword::Begin)?;
        let body =
            self.parse_proc_stmt_list(|p| p.at_ident_eq("exception") || p.check_kw(Keyword::End))?;

        let mut exceptions = Vec::new();
        if self.at_ident_eq("exception") {
            self.mark_keyword(self.pos);
            self.bump();
            while !self.check_kw(Keyword::End) {
                if self.eat(&TokenKind::Semicolon) {
                    continue;
                }
                if self.at_eof() {
                    return self.error("expected END to close EXCEPTION section");
                }
                self.expect_kw(Keyword::When)?;
                let mut conditions = vec![self.parse_exception_condition()?];
                while self.eat_kw(Keyword::Or) {
                    conditions.push(self.parse_exception_condition()?);
                }
                self.expect_kw(Keyword::Then)?;
                let handler_body = self.parse_proc_stmt_list(|p| {
                    p.check_kw(Keyword::When) || p.check_kw(Keyword::End)
                })?;
                exceptions.push(ExceptionHandler {
                    conditions,
                    body: handler_body,
                });
            }
            if exceptions.is_empty() {
                return self.error("EXCEPTION section must contain at least one WHEN handler");
            }
        }

        self.expect_kw(Keyword::End)?;
        Ok(ProcBlock {
            declarations,
            body,
            exceptions,
        })
    }

    /** Parse one exception condition name (identifier, keyword, or numeric code). */
    fn parse_exception_condition(&mut self) -> Result<String> {
        match self.kind() {
            TokenKind::Number(crate::ast_expr::NumberValue::UInt64(n)) => {
                let s = n.to_string();
                self.bump();
                Ok(s)
            }
            TokenKind::Keyword(_) => {
                let text = self.tokens[self.pos].text(self.src).to_owned();
                self.bump();
                Ok(text)
            }
            _ => self.parse_ident(),
        }
    }

    /** Parse one `name Type [= expr | := expr | DEFAULT expr]` variable declaration. */
    fn parse_proc_var_decl(&mut self) -> Result<ProcVarDecl> {
        let name = self.parse_ident()?;
        let type_name = self.parse_type_name()?;
        let default = if self.eat(&TokenKind::Eq)
            || self.eat(&TokenKind::ColonEq)
            || self.eat_kw(Keyword::Default)
        {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(ProcVarDecl {
            name,
            type_name,
            default,
        })
    }

    /** Parse zero or more `;`-separated procedural statements until `stop(self)` returns true. */
    fn parse_proc_stmt_list(&mut self, stop: impl Fn(&Self) -> bool) -> Result<Vec<ProcStmt>> {
        let mut stmts = Vec::new();
        while !stop(self) {
            if self.eat(&TokenKind::Semicolon) {
                continue;
            }
            if self.at_eof() {
                return self.error("expected END to close procedural block");
            }
            stmts.push(self.parse_proc_stmt()?);
            if !self.eat(&TokenKind::Semicolon) && !stop(self) {
                return self.error("expected ';' or END after procedural statement");
            }
        }
        Ok(stmts)
    }

    /** Parse one procedural or embedded SQL statement inside a procedure / `DO` block. */
    fn parse_proc_stmt(&mut self) -> Result<ProcStmt> {
        self.enter()?;
        let result = self.parse_proc_stmt_inner();
        self.leave();
        result
    }

    fn parse_proc_stmt_inner(&mut self) -> Result<ProcStmt> {
        // Optional loop label `<<label>>` before `LOOP`, `WHILE`, or `FOR`.
        if self.eat(&TokenKind::Shl) {
            let label = self.parse_ident()?;
            self.expect(&TokenKind::Shr, "'>>' after loop label")?;
            if self.at_ident_eq("while") {
                return self.parse_proc_while(Some(label));
            }
            if self.at_ident_eq("loop") {
                return self.parse_proc_loop(Some(label));
            }
            if self.check_kw(Keyword::For) {
                return self.parse_proc_for(Some(label));
            }
            return self.error("expected LOOP, WHILE, or FOR after loop label");
        }

        // Nested `[DECLARE ...] BEGIN ... [EXCEPTION ...] END` block vs inline `DECLARE x T = v;`.
        if self.at_ident_eq("declare") {
            if self.is_declare_block_start() {
                return Ok(ProcStmt::Block(Box::new(self.parse_proc_block()?)));
            }
            self.mark_keyword(self.pos);
            self.bump();
            return Ok(ProcStmt::Declare(self.parse_proc_var_decl()?));
        }

        if self.check_kw(Keyword::Begin) {
            return Ok(ProcStmt::Block(Box::new(self.parse_proc_block()?)));
        }

        // `SET var = expr` / `SET var := expr`
        if self.eat_kw(Keyword::Set) {
            let name = self.parse_ident()?;
            if !self.eat(&TokenKind::Eq) && !self.eat(&TokenKind::ColonEq) {
                return self.error("expected '=' or ':=' after variable name in SET");
            }
            let value = self.parse_expr()?;
            return Ok(ProcStmt::Assign { name, value });
        }

        // Bare assignment `var := expr`
        if self.at_ident() && self.kind_at(1) == &TokenKind::ColonEq {
            let name = self.parse_ident()?;
            self.bump(); // :=
            let value = self.parse_expr()?;
            return Ok(ProcStmt::Assign { name, value });
        }

        if self.eat_kw(Keyword::If) {
            return self.parse_proc_if();
        }

        if self.at_ident_eq("while") {
            return self.parse_proc_while(None);
        }

        if self.at_ident_eq("loop") {
            return self.parse_proc_loop(None);
        }

        if self.check_kw(Keyword::For) {
            return self.parse_proc_for(None);
        }

        if self.at_ident_eq("exit") {
            self.mark_keyword(self.pos);
            self.bump();
            let (label, when) = self.parse_loop_jump_tail()?;
            return Ok(ProcStmt::Exit { label, when });
        }

        if self.at_ident_eq("continue") {
            self.mark_keyword(self.pos);
            self.bump();
            let (label, when) = self.parse_loop_jump_tail()?;
            return Ok(ProcStmt::Continue { label, when });
        }

        if self.at_ident_eq("return") {
            self.mark_keyword(self.pos);
            self.bump();
            return Ok(ProcStmt::Return);
        }

        if self.at_ident_eq("raise") {
            self.mark_keyword(self.pos);
            self.bump();
            if !self.at_ident_eq("exception") {
                return self.error("expected EXCEPTION after RAISE");
            }
            self.mark_keyword(self.pos);
            self.bump();
            let message = self.parse_expr()?;
            let mut args = Vec::new();
            while self.eat(&TokenKind::Comma) {
                args.push(self.parse_expr()?);
            }
            return Ok(ProcStmt::RaiseException { message, args });
        }

        if self.at_ident_eq("call") {
            return Ok(ProcStmt::Call(Box::new(self.parse_call_inner()?)));
        }

        // `SELECT ... [INTO [STRICT] v1, v2 ...]` and `WITH ... SELECT/DML`
        if self.check_kw(Keyword::Select) || self.check_kw(Keyword::With) {
            return self.parse_proc_select_or_dml();
        }

        // Any other embedded SQL statement (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, DDL, etc.).
        let stmt = self.parse_statement()?;
        Ok(ProcStmt::Sql(Box::new(stmt)))
    }

    /**
     * Distinguish a nested `DECLARE ... BEGIN ... END` block from an inline
     * `DECLARE var Type [= default];` statement inside `BEGIN ... END`.
     *
     * Scans forward from `DECLARE` without modifying cursor state: if `BEGIN` appears
     * immediately after the first `;`-terminated declaration (and before any non-declaration
     * keyword), wait — actually in SQL/PSM inline `DECLARE x Int64 = 1; BEGIN ... END;`
     * could legitimately be followed by a nested `BEGIN ... END`! So treat `DECLARE` inside
     * `BEGIN ... END` as inline `ProcStmt::Declare` (which naturally puts the variable in the
     * current block scope), while a leading `DECLARE` before the root `BEGIN` of a procedure,
     * `DO` block, or nested `DECLARE ... BEGIN ... END` is handled via `parse_proc_block`!
     * Wait: to ALSO support nested `DECLARE x Int64; BEGIN ... EXCEPTION ... END;` where `x`
     * is scoped to the inner `BEGIN`, only treat it as a nested block if `DECLARE` is NOT
     * followed directly by a single declaration + non-BEGIN statement — specifically, treat
     * inline `DECLARE` inside `BEGIN ... END` as `ProcStmt::Declare`!
     */
    fn is_declare_block_start(&self) -> bool {
        // Inside `BEGIN ... END`, `DECLARE name Type [= expr];` is always an inline declaration
        // scoped to the enclosing block; nested blocks open with `BEGIN` and may declare
        // block-local variables immediately inside `BEGIN`.
        false
    }

    /** Parse `SELECT ... INTO [STRICT] targets` or a regular `SELECT` / `WITH ... DML` statement. */
    fn parse_proc_select_or_dml(&mut self) -> Result<ProcStmt> {
        let with = if self.check_kw(Keyword::With) {
            Some(self.parse_with()?)
        } else {
            None
        };
        match self.kw() {
            Some(Keyword::Select) | Some(Keyword::Values) => {
                let prev_allow = self.allow_select_into;
                let prev_into = self.select_into.take();
                self.allow_select_into = true;
                let parsed = self.parse_select_after_with(with);
                self.allow_select_into = prev_allow;
                let mut captured = self.select_into.take();
                self.select_into = prev_into;
                let mut select = parsed?;
                // Also accept trailing `INTO [STRICT] v1, v2` before or after `SETTINGS`.
                if captured.is_none() && self.eat_kw(Keyword::Into) {
                    captured = Some(self.parse_select_into_targets()?);
                }
                select.settings = self.parse_query_settings()?;
                if captured.is_none() && self.eat_kw(Keyword::Into) {
                    captured = Some(self.parse_select_into_targets()?);
                }
                if let Some((targets, strict)) = captured {
                    Ok(ProcStmt::SelectInto {
                        query: Box::new(select),
                        targets,
                        strict,
                    })
                } else {
                    Ok(ProcStmt::Sql(Box::new(Statement::Select(Box::new(select)))))
                }
            }
            Some(Keyword::Insert) | Some(Keyword::Replace) => {
                let ins = self.parse_insert(with)?;
                Ok(ProcStmt::Sql(Box::new(Statement::Insert(Box::new(ins)))))
            }
            Some(Keyword::Update) => {
                let upd = self.parse_update(with)?;
                Ok(ProcStmt::Sql(Box::new(Statement::Update(Box::new(upd)))))
            }
            Some(Keyword::Delete) => {
                let del = self.parse_delete(with)?;
                Ok(ProcStmt::Sql(Box::new(Statement::Delete(Box::new(del)))))
            }
            Some(Keyword::Merge) => {
                let m = self.parse_merge(with)?;
                Ok(ProcStmt::Sql(Box::new(Statement::Merge(Box::new(m)))))
            }
            _ => self.error("expected SELECT, INSERT, UPDATE, DELETE, or MERGE after WITH"),
        }
    }

    /** Parse `[STRICT] var1, var2, ...` after `INTO`. */
    pub(crate) fn parse_select_into_targets(&mut self) -> Result<(Vec<String>, bool)> {
        let next_is_settings_clause = matches!(self.kind_at(1), TokenKind::Ident)
            && self
                .tokens
                .get(self.pos + 1)
                .is_some_and(|t| t.text(self.src).eq_ignore_ascii_case("settings"))
            && matches!(self.kind_at(3), TokenKind::Eq);
        let strict = self.at_ident_eq("strict")
            && !next_is_settings_clause
            && !matches!(
                self.kind_at(1),
                TokenKind::Semicolon
                    | TokenKind::Comma
                    | TokenKind::Eof
                    | TokenKind::Keyword(
                        Keyword::From
                            | Keyword::Where
                            | Keyword::Group
                            | Keyword::Having
                            | Keyword::Order
                            | Keyword::Limit
                            | Keyword::End
                    )
            );
        if strict {
            self.mark_keyword(self.pos);
            self.bump();
        }
        let mut targets = vec![self.parse_ident()?];
        while self.eat(&TokenKind::Comma) {
            targets.push(self.parse_ident()?);
        }
        Ok((targets, strict))
    }

    /** Parse `IF cond THEN stmts [ELSIF/ELSEIF cond THEN stmts]* [ELSE stmts] END IF`. */
    fn parse_proc_if(&mut self) -> Result<ProcStmt> {
        let mut branches = Vec::new();
        let cond = self.parse_expr()?;
        self.expect_kw(Keyword::Then)?;
        let body = self.parse_proc_stmt_list(|p| {
            p.at_ident_eq("elsif")
                || p.at_ident_eq("elseif")
                || p.check_kw(Keyword::Else)
                || p.check_kw(Keyword::End)
        })?;
        branches.push((cond, body));

        while self.at_ident_eq("elsif") || self.at_ident_eq("elseif") {
            self.mark_keyword(self.pos);
            self.bump();
            let cond = self.parse_expr()?;
            self.expect_kw(Keyword::Then)?;
            let body = self.parse_proc_stmt_list(|p| {
                p.at_ident_eq("elsif")
                    || p.at_ident_eq("elseif")
                    || p.check_kw(Keyword::Else)
                    || p.check_kw(Keyword::End)
            })?;
            branches.push((cond, body));
        }

        let else_branch = if self.eat_kw(Keyword::Else) {
            self.parse_proc_stmt_list(|p| p.check_kw(Keyword::End))?
        } else {
            Vec::new()
        };

        self.expect_kw(Keyword::End)?;
        self.expect_kw(Keyword::If)?;
        Ok(ProcStmt::If {
            branches,
            else_branch,
        })
    }

    /** Parse `WHILE cond LOOP stmts END LOOP [label]` or `WHILE cond DO stmts END WHILE [label]`. */
    fn parse_proc_while(&mut self, label: Option<String>) -> Result<ProcStmt> {
        self.mark_keyword(self.pos);
        self.bump(); // WHILE
        let condition = self.parse_expr()?;
        let use_do = if self.at_ident_eq("loop") {
            self.mark_keyword(self.pos);
            self.bump();
            false
        } else if self.eat_kw(Keyword::Do) {
            true
        } else {
            return self.error("expected LOOP or DO after WHILE condition");
        };
        let body = self.parse_proc_stmt_list(|p| p.check_kw(Keyword::End))?;
        self.expect_kw(Keyword::End)?;
        if use_do {
            if !self.at_ident_eq("while") {
                return self.error("expected WHILE after END to close WHILE ... DO loop");
            }
            self.mark_keyword(self.pos);
            self.bump();
        } else {
            if !self.at_ident_eq("loop") && !self.at_ident_eq("while") {
                return self.error("expected LOOP after END to close WHILE loop");
            }
            self.mark_keyword(self.pos);
            self.bump();
        }
        self.eat_optional_end_label(&label)?;
        Ok(ProcStmt::While {
            label,
            condition,
            body,
        })
    }

    /** Parse `LOOP stmts END LOOP [label]`. */
    fn parse_proc_loop(&mut self, label: Option<String>) -> Result<ProcStmt> {
        self.mark_keyword(self.pos);
        self.bump(); // LOOP
        let body = self.parse_proc_stmt_list(|p| p.check_kw(Keyword::End))?;
        self.expect_kw(Keyword::End)?;
        if !self.at_ident_eq("loop") {
            return self.error("expected LOOP after END");
        }
        self.mark_keyword(self.pos);
        self.bump();
        self.eat_optional_end_label(&label)?;
        Ok(ProcStmt::Loop { label, body })
    }

    /** Parse `FOR var IN [REVERSE] start..end [BY step] LOOP ... END LOOP` or `FOR rec IN (SELECT ...) LOOP ... END LOOP`. */
    fn parse_proc_for(&mut self, label: Option<String>) -> Result<ProcStmt> {
        self.expect_kw(Keyword::For)?;
        let var = self.parse_ident()?;
        self.expect_kw(Keyword::In)?;

        // Query form: `FOR rec IN (SELECT ...) LOOP ... END LOOP` or `FOR rec IN SELECT ... LOOP ... END LOOP`.
        if self.paren_query_end(0).is_some()
            || self.check_kw(Keyword::Select)
            || self.check_kw(Keyword::With)
        {
            let query = if self.eat(&TokenKind::LParen) {
                let q = self.parse_select()?;
                self.expect(&TokenKind::RParen, "')' after FOR query")?;
                q
            } else {
                let prev_stop = self.stop_at_loop;
                self.stop_at_loop = true;
                let parsed = self.parse_select();
                self.stop_at_loop = prev_stop;
                parsed?
            };
            if !self.at_ident_eq("loop") {
                return self.error("expected LOOP after FOR query");
            }
            self.mark_keyword(self.pos);
            self.bump();
            let body = self.parse_proc_stmt_list(|p| p.check_kw(Keyword::End))?;
            self.expect_kw(Keyword::End)?;
            if self.at_ident_eq("loop") {
                self.mark_keyword(self.pos);
                self.bump();
            } else if !self.eat_kw(Keyword::For) {
                return self.error("expected LOOP after END to close FOR loop");
            }
            self.eat_optional_end_label(&label)?;
            return Ok(ProcStmt::ForQuery {
                label,
                var,
                query: Box::new(query),
                body,
            });
        }

        // Range form: `FOR i IN [REVERSE] start .. end [BY step] LOOP ... END LOOP`.
        // Treat `reverse` as the loop direction modifier only when the next token can start
        // the lower-bound expression (not a range separator or postfix/binary continuation).
        let reverse = self.at_ident_eq("reverse")
            && !matches!(
                self.kind_at(1),
                TokenKind::DotDot
                    | TokenKind::Dot
                    | TokenKind::LBracket
                    | TokenKind::DoubleColon
                    | TokenKind::Star
                    | TokenKind::DoubleStar
                    | TokenKind::Slash
                    | TokenKind::DoubleSlash
                    | TokenKind::Percent
                    | TokenKind::Concat
                    | TokenKind::Amp
                    | TokenKind::Pipe
                    | TokenKind::Caret
                    | TokenKind::Shl
                    | TokenKind::Shr
                    | TokenKind::Eq
                    | TokenKind::Ne
                    | TokenKind::Lt
                    | TokenKind::LtEq
                    | TokenKind::Gt
                    | TokenKind::GtEq
                    | TokenKind::NullSafeEq
                    | TokenKind::Keyword(
                        Keyword::And
                            | Keyword::Or
                            | Keyword::In
                            | Keyword::Is
                            | Keyword::Like
                            | Keyword::Between
                    )
            );
        if reverse {
            self.mark_keyword(self.pos);
            self.bump();
        }
        let start = self.parse_expr()?;
        self.expect(&TokenKind::DotDot, "'..' between FOR range bounds")?;
        let end = self.parse_expr()?;
        let step = if self.eat_kw(Keyword::By) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        if !self.at_ident_eq("loop") {
            return self.error("expected LOOP after FOR range");
        }
        self.mark_keyword(self.pos);
        self.bump();
        let body = self.parse_proc_stmt_list(|p| p.check_kw(Keyword::End))?;
        self.expect_kw(Keyword::End)?;
        if self.at_ident_eq("loop") {
            self.mark_keyword(self.pos);
            self.bump();
        } else if !self.eat_kw(Keyword::For) {
            return self.error("expected LOOP after END to close FOR loop");
        }
        self.eat_optional_end_label(&label)?;
        Ok(ProcStmt::ForRange {
            label,
            var,
            reverse,
            start,
            end,
            step,
            body,
        })
    }

    /** Parse optional `[label] [WHEN cond]` after `EXIT` or `CONTINUE`. */
    fn parse_loop_jump_tail(&mut self) -> Result<(Option<String>, Option<crate::ast_expr::Expr>)> {
        let label = if !self.check_kw(Keyword::When)
            && !self.check(&TokenKind::Semicolon)
            && !self.check_kw(Keyword::End)
            && !self.check_kw(Keyword::Else)
            && !self.at_ident_eq("elsif")
            && !self.at_ident_eq("elseif")
            && !self.at_ident_eq("exception")
            && self.at_ident()
        {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let when = if self.eat_kw(Keyword::When) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok((label, when))
    }

    /** Consume an optional trailing label after `END LOOP [label]` and validate it matches. */
    fn eat_optional_end_label(&mut self, expected: &Option<String>) -> Result<()> {
        if !self.check(&TokenKind::Semicolon)
            && !self.check_kw(Keyword::End)
            && !self.check_kw(Keyword::Else)
            && !self.at_ident_eq("elsif")
            && !self.at_ident_eq("elseif")
            && !self.at_ident_eq("exception")
            && !self.at_eof()
            && self.at_ident()
        {
            let got = self.parse_ident()?;
            match expected {
                Some(exp) if exp.eq_ignore_ascii_case(&got) => {}
                Some(exp) => {
                    return self.error(&format!(
                        "END LOOP label '{got}' does not match opening label '{exp}'"
                    ));
                }
                None => {
                    return self.error(&format!(
                        "END LOOP label '{got}' has no matching opening label"
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::{Layout, Statement, format_statement, parse, parse_statement_prefix};

    #[test]
    fn create_procedure_call_do_and_round_trip() {
        let sql = "CREATE OR REPLACE PROCEDURE IF NOT EXISTS app.calc(IN a Int64 = 1, INOUT b Int64, OUT c String) AS \
            DECLARE tmp Int64 := 0; \
            BEGIN \
                DECLARE x Int64 = a + b; \
                SELECT x INTO STRICT tmp; \
                IF tmp > 10 THEN \
                    SET b = tmp * 2; \
                ELSIF tmp = 10 THEN \
                    b := 20; \
                ELSE \
                    RAISE EXCEPTION 'too small: %', tmp; \
                END IF; \
                FOR i IN REVERSE 5..1 BY 2 LOOP \
                    CONTINUE WHEN i = 3; \
                    EXIT WHEN i = 1; \
                END LOOP; \
                FOR rec IN (SELECT id FROM t) LOOP \
                    INSERT INTO log VALUES (rec.id); \
                END LOOP; \
                BEGIN \
                    WHILE tmp > 0 LOOP \
                        SET tmp = tmp - 1; \
                    END LOOP; \
                EXCEPTION \
                    WHEN UNIQUE_VIOLATION OR OTHERS THEN \
                        RETURN; \
                END; \
                SET c = 'done'; \
            END";
        let ast = parse(sql).expect("parse CREATE PROCEDURE");
        assert_eq!(ast.statements.len(), 1);
        let formatted = format_statement(&ast.statements[0], Layout::OneLine).expect("format");
        let reparsed = parse(&formatted).expect("reparse formatted CREATE PROCEDURE");
        assert_eq!(ast.statements[0], reparsed.statements[0]);

        let call_ast = parse("CALL app.calc(1, 2)").expect("parse CALL");
        assert!(matches!(call_ast.statements[0], Statement::Call(_)));

        let do_ast = parse("DO $$ BEGIN INSERT INTO t VALUES (1); END $$").expect("parse DO");
        assert!(matches!(do_ast.statements[0], Statement::Do(_)));

        // Statement prefix splitter keeps semicolons inside CREATE PROCEDURE ... AS BEGIN ... END together.
        let script = "CREATE PROCEDURE p() AS BEGIN DECLARE x Int64 = 1; IF x > 0 THEN RETURN; END IF; END; SELECT 1;";
        let prefix = parse_statement_prefix(script)
            .expect("prefix")
            .expect("some");
        match prefix {
            crate::StatementPrefix::Statement {
                statement,
                consumed,
                ..
            } => {
                assert!(matches!(statement, Statement::CreateProcedure(_)));
                assert_eq!(script[consumed..].trim(), "SELECT 1;");
            }
            _ => panic!("expected statement"),
        }
    }

    #[test]
    fn for_range_allows_variable_named_reverse_as_lower_bound() {
        let sql = "CREATE PROCEDURE p(IN reverse Int64) AS BEGIN \
            FOR i IN reverse..10 LOOP RETURN; END LOOP; \
            FOR j IN reverse * 2..20 LOOP RETURN; END LOOP; \
            FOR k IN REVERSE 5..1 LOOP RETURN; END LOOP; \
            FOR m IN REVERSE -5..-1 LOOP RETURN; END LOOP; \
        END";
        let ast = parse(sql).expect("parse procedure with variable named reverse");
        let formatted = format_statement(&ast.statements[0], Layout::OneLine).expect("format");
        let reparsed = parse(&formatted).expect("reparse formatted procedure");
        assert_eq!(ast.statements[0], reparsed.statements[0]);
    }
}
