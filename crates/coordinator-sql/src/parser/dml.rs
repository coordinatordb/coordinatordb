/*! INSERT, REPLACE, UPDATE, DELETE, and MERGE parsing. */

use crate::ast_dml::{
    ConflictAction, Delete, Insert, InsertOverriding, InsertSource, InsertTarget, Merge,
    MergeAction, MergeClause, MergeMatchKind, OnConflict, Update,
};
use crate::ast_expr::Expr;
use crate::ast_select::ResultColumn;
use crate::ast_stmt::With;
use crate::keyword::Keyword;
use crate::parser::Parser;
use crate::token::TokenKind;
use coordinator_types::{ErrorCode, Result};

impl<'a> Parser<'a> {
    pub(crate) fn parse_insert(&mut self, with: Option<With>) -> Result<Insert> {
        let replace = if self.eat_kw(Keyword::Replace) {
            self.eat_kw(Keyword::Into);
            true
        } else {
            self.expect_kw(Keyword::Insert)?;
            if self.check_kw(Keyword::Or) {
                return self.error("unexpected OR after INSERT");
            }
            self.expect_kw(Keyword::Into)?;
            false
        };
        let target = if self.at_ident_eq("function")
            && self.tokens.get(self.pos + 1).is_some_and(|tok| {
                matches!(
                    tok.kind,
                    TokenKind::Ident | TokenKind::QuotedIdent { .. } | TokenKind::Keyword(_)
                )
            })
            && self
                .tokens
                .get(self.pos + 2)
                .is_some_and(|tok| matches!(tok.kind, TokenKind::LParen | TokenKind::Dot))
        {
            if replace {
                return self.error("REPLACE INTO FUNCTION is not supported");
            }
            self.mark_keyword(self.pos);
            self.bump();
            let name = self.parse_qualified_name()?;
            self.expect(&TokenKind::LParen, "(")?;
            let (args, _) = self.parse_table_function_args()?;
            self.expect(&TokenKind::RParen, ")")?;
            InsertTarget::Function { name, args }
        } else {
            InsertTarget::Table(self.parse_qualified_name()?)
        };
        if self.check_kw(Keyword::As) {
            return self.error("unexpected AS after the INSERT target");
        }
        let columns = if self.check(&TokenKind::LParen) && self.paren_query_end(0).is_none() {
            Some(self.parse_paren_column_list()?)
        } else {
            None
        };
        let overriding = self.parse_opt_overriding()?;
        let pre_settings = self.parse_query_settings()?;
        let source = self.parse_insert_source(columns.is_some())?;
        let on_conflict = if self.eat_kw(Keyword::On) {
            self.expect_kw(Keyword::Conflict)?;
            if replace {
                return self.error("REPLACE cannot be combined with ON CONFLICT");
            }
            Some(self.parse_on_conflict()?)
        } else {
            None
        };
        let returning = self.parse_opt_returning()?;
        let post_settings_pos = self.pos;
        let post_settings = self.parse_query_settings()?;
        if !pre_settings.is_empty() && !post_settings.is_empty() {
            return self.fail_at(
                post_settings_pos,
                ErrorCode::SyntaxError,
                "duplicate SETTINGS clause in INSERT",
            );
        }
        let settings = if !pre_settings.is_empty() {
            pre_settings
        } else {
            post_settings
        };
        if target.is_function() {
            if overriding.is_some() {
                return self.error("OVERRIDING is not supported with INSERT INTO FUNCTION");
            }
            if on_conflict.is_some() {
                return self.error("ON CONFLICT is not supported with INSERT INTO FUNCTION");
            }
            if returning.is_some() {
                return self.error("RETURNING is not supported with INSERT INTO FUNCTION");
            }
            if matches!(source, InsertSource::DefaultValues) {
                return self.error("DEFAULT VALUES is not supported with INSERT INTO FUNCTION");
            }
        }
        Ok(Insert {
            with,
            target,
            columns,
            overriding,
            source,
            on_conflict,
            replace,
            returning,
            settings,
        })
    }

    fn parse_opt_overriding(&mut self) -> Result<Option<InsertOverriding>> {
        if !self.at_ident_eq("overriding") {
            return Ok(None);
        }
        self.mark_keyword(self.pos);
        self.bump();
        let policy = if self.at_ident_eq("system") {
            self.mark_keyword(self.pos);
            self.bump();
            InsertOverriding::SystemValue
        } else if self.at_ident_eq("user") {
            self.mark_keyword(self.pos);
            self.bump();
            InsertOverriding::UserValue
        } else {
            return self.error("expected SYSTEM or USER after OVERRIDING");
        };
        if !self.at_ident_eq("value") {
            return self.error("expected VALUE after OVERRIDING SYSTEM/USER");
        }
        self.mark_keyword(self.pos);
        self.bump();
        Ok(Some(policy))
    }

    fn parse_on_conflict(&mut self) -> Result<OnConflict> {
        let columns = if self.check(&TokenKind::LParen) {
            self.parse_paren_column_list()?
        } else {
            Vec::new()
        };
        self.expect_kw(Keyword::Do)?;
        let action = if self.eat_kw(Keyword::Nothing) {
            ConflictAction::DoNothing
        } else if self.eat_kw(Keyword::Update) {
            self.expect_kw(Keyword::Set)?;
            let assignments = self.parse_assignments()?;
            let where_clause = if self.eat_kw(Keyword::Where) {
                Some(self.parse_expr()?)
            } else {
                None
            };
            ConflictAction::DoUpdate {
                assignments,
                where_clause,
            }
        } else {
            return self.error("expected NOTHING or UPDATE after ON CONFLICT ... DO");
        };
        Ok(OnConflict { columns, action })
    }

    fn parse_opt_returning(&mut self) -> Result<Option<Vec<ResultColumn>>> {
        if self.eat_kw(Keyword::Returning) {
            Ok(Some(self.parse_result_columns()?))
        } else {
            Ok(None)
        }
    }

    fn parse_insert_source(&mut self, has_columns: bool) -> Result<InsertSource> {
        if self.eat_kw(Keyword::Default) {
            self.expect_kw(Keyword::Values)?;
            if has_columns {
                return self.error("DEFAULT VALUES cannot be used with a column list");
            }
            return Ok(InsertSource::DefaultValues);
        }
        if self.eat_kw(Keyword::Values) {
            let mut rows = vec![self.parse_insert_values_row()?];
            while self.eat(&TokenKind::Comma) {
                rows.push(self.parse_insert_values_row()?);
            }
            return Ok(InsertSource::Values(rows));
        }
        if self.at_ident_eq("format") {
            self.bump();
            if !matches!(self.kind(), TokenKind::Ident | TokenKind::Keyword(_)) {
                return self.error("expected an INSERT format name");
            }
            let name = self.tokens[self.pos].text(self.src).to_owned();
            self.bump();
            return Ok(InsertSource::Format(name));
        }
        if self.check_kw(Keyword::Select)
            || self.check_kw(Keyword::With)
            || self.paren_query_end(0).is_some()
        {
            let select = self.parse_select()?;
            if self.at_ident_eq("format") {
                self.bump();
                if !matches!(self.kind(), TokenKind::Ident | TokenKind::Keyword(_)) {
                    return self.error("expected an INSERT format name");
                }
                let name = self.tokens[self.pos].text(self.src).to_owned();
                self.bump();
                return Ok(InsertSource::SelectWithFormat(Box::new(select), name));
            }
            return Ok(InsertSource::Select(Box::new(select)));
        }
        self.error("expected VALUES, DEFAULT VALUES, or SELECT after the INSERT target")
    }

    pub(crate) fn parse_column_name(&mut self) -> Result<String> {
        let mut name = self.parse_ident()?;
        while self.eat(&TokenKind::Dot) {
            name.push('.');
            name.push_str(&self.parse_dot_name()?);
        }
        Ok(name)
    }

    fn parse_paren_column_list(&mut self) -> Result<Vec<String>> {
        self.expect(&TokenKind::LParen, "'('")?;
        let mut names = vec![self.parse_column_name()?];
        while self.eat(&TokenKind::Comma) {
            names.push(self.parse_column_name()?);
        }
        self.expect(&TokenKind::RParen, "')'")?;
        Ok(names)
    }

    /** Parse `col = (DEFAULT | expr), ...` for `UPDATE`, `ON CONFLICT DO UPDATE`, and `MERGE`. */
    fn parse_assignments(&mut self) -> Result<Vec<(String, Expr)>> {
        let mut assignments = Vec::new();
        loop {
            let name = self.parse_column_name()?;
            self.expect(&TokenKind::Eq, "'=' after a column in SET")?;
            let value = if self.eat_kw(Keyword::Default) {
                Expr::Default
            } else {
                self.parse_expr()?
            };
            assignments.push((name, value));
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(assignments)
    }

    /** Parse one `(expr | DEFAULT, ...)` row in `INSERT ... VALUES`. */
    fn parse_insert_values_row(&mut self) -> Result<Vec<Expr>> {
        self.expect(&TokenKind::LParen, "'(' before VALUES row")?;
        let mut exprs = Vec::new();
        if !self.eat(&TokenKind::RParen) {
            loop {
                if self.eat_kw(Keyword::Default) {
                    exprs.push(Expr::Default);
                } else {
                    exprs.push(self.parse_expr()?);
                }
                if self.eat(&TokenKind::RParen) {
                    break;
                }
                self.expect(&TokenKind::Comma, "',' or ')' in VALUES row")?;
            }
        }
        Ok(exprs)
    }

    pub(crate) fn parse_update(&mut self, with: Option<With>) -> Result<Update> {
        self.expect_kw(Keyword::Update)?;
        if self.check_kw(Keyword::Or) {
            return self.error("unexpected UPDATE OR");
        }
        let table = self.parse_qualified_name()?;
        let alias = if self.eat_kw(Keyword::As) || (!self.check_kw(Keyword::Set) && self.at_ident())
        {
            Some(self.parse_ident()?)
        } else {
            None
        };
        self.expect_kw(Keyword::Set)?;
        let assignments = self.parse_assignments()?;
        let from = if self.eat_kw(Keyword::From) {
            Some(self.parse_from()?)
        } else {
            None
        };
        let selection = if self.eat_kw(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let returning = self.parse_opt_returning()?;
        let settings = self.parse_query_settings()?;
        Ok(Update {
            with,
            table,
            alias,
            assignments,
            from,
            selection,
            returning,
            settings,
        })
    }

    pub(crate) fn parse_delete(&mut self, with: Option<With>) -> Result<Delete> {
        self.expect_kw(Keyword::Delete)?;
        self.expect_kw(Keyword::From)?;
        let table = self.parse_qualified_name()?;
        let alias = if self.eat_kw(Keyword::As)
            || (!self.check_kw(Keyword::Using)
                && !self.check_kw(Keyword::Where)
                && !self.check_kw(Keyword::Returning)
                && !self.at_settings_clause()
                && self.at_ident())
        {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let using = if self.eat_kw(Keyword::Using) {
            Some(self.parse_from()?)
        } else {
            None
        };
        let where_clause = if self.eat_kw(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let returning = self.parse_opt_returning()?;
        let settings = self.parse_query_settings()?;
        Ok(Delete {
            with,
            table,
            alias,
            using,
            where_clause,
            returning,
            settings,
        })
    }

    pub(crate) fn parse_merge(&mut self, with: Option<With>) -> Result<Merge> {
        self.expect_kw(Keyword::Merge)?;
        self.expect_kw(Keyword::Into)?;
        let target = self.parse_qualified_name()?;
        let target_alias =
            if self.eat_kw(Keyword::As) || (!self.check_kw(Keyword::Using) && self.at_ident()) {
                Some(self.parse_ident()?)
            } else {
                None
            };
        self.expect_kw(Keyword::Using)?;
        let source = self.parse_table_or_subquery()?;
        self.expect_kw(Keyword::On)?;
        let on = self.parse_expr()?;
        let mut clauses = Vec::new();
        while self.eat_kw(Keyword::When) {
            let match_kind = if self.eat_kw(Keyword::Matched) {
                MergeMatchKind::Matched
            } else {
                self.expect_kw(Keyword::Not)?;
                self.expect_kw(Keyword::Matched)?;
                if self.eat_kw(Keyword::By) {
                    if self.at_ident_eq("source") {
                        self.bump();
                        MergeMatchKind::NotMatchedBySource
                    } else if self.at_ident_eq("target") {
                        self.bump();
                        MergeMatchKind::NotMatchedByTarget
                    } else {
                        return self.error("expected SOURCE or TARGET after WHEN NOT MATCHED BY");
                    }
                } else {
                    MergeMatchKind::NotMatchedByTarget
                }
            };
            let condition = if self.eat_kw(Keyword::And) {
                Some(self.parse_expr()?)
            } else {
                None
            };
            self.expect_kw(Keyword::Then)?;
            let action = if self.eat_kw(Keyword::Update) {
                if match_kind == MergeMatchKind::NotMatchedByTarget {
                    return self.error("WHEN NOT MATCHED BY TARGET cannot use UPDATE");
                }
                self.expect_kw(Keyword::Set)?;
                MergeAction::Update(self.parse_assignments()?)
            } else if self.eat_kw(Keyword::Delete) {
                if match_kind == MergeMatchKind::NotMatchedByTarget {
                    return self.error("WHEN NOT MATCHED BY TARGET cannot use DELETE");
                }
                MergeAction::Delete
            } else if self.eat_kw(Keyword::Insert) {
                if match_kind != MergeMatchKind::NotMatchedByTarget {
                    return self.error("INSERT is only allowed in WHEN NOT MATCHED [BY TARGET]");
                }
                let columns = if self.check(&TokenKind::LParen) {
                    Some(self.parse_paren_column_list()?)
                } else {
                    None
                };
                let overriding = self.parse_opt_overriding()?;
                let values = if self.eat_kw(Keyword::Default) {
                    self.expect_kw(Keyword::Values)?;
                    if columns.is_some() {
                        return self
                            .error("DEFAULT VALUES cannot be used with a column list in MERGE");
                    }
                    None
                } else {
                    self.expect_kw(Keyword::Values)?;
                    Some(self.parse_insert_values_row()?)
                };
                MergeAction::Insert {
                    columns,
                    overriding,
                    values,
                }
            } else if self.eat_kw(Keyword::Do) {
                self.expect_kw(Keyword::Nothing)?;
                MergeAction::DoNothing
            } else {
                return self.error("expected UPDATE, DELETE, INSERT, or DO NOTHING after THEN");
            };
            clauses.push(MergeClause {
                match_kind,
                condition,
                action,
            });
        }
        if clauses.is_empty() {
            return self.error("MERGE requires at least one WHEN clause");
        }
        let returning = self.parse_opt_returning()?;
        let settings = self.parse_query_settings()?;
        Ok(Merge {
            with,
            target,
            target_alias,
            source,
            on,
            clauses,
            returning,
            settings,
        })
    }
}
