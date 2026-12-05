/*! INSERT VALUES/SELECT and lightweight UPDATE/DELETE parsing. */

use crate::ast_dml::{Delete, Insert, InsertSource, Update};
use crate::ast_stmt::With;
use crate::keyword::Keyword;
use crate::parser::Parser;
use crate::token::TokenKind;
use coordinator_types::Result;

impl<'a> Parser<'a> {
    pub(crate) fn parse_insert(&mut self, with: Option<With>) -> Result<Insert> {
        self.expect_kw(Keyword::Insert)?;
        if self.check_kw(Keyword::Or) {
            return self.error("unexpected OR after INSERT");
        }
        self.expect_kw(Keyword::Into)?;
        let table = self.parse_qualified_name()?;
        if self.check_kw(Keyword::As) {
            return self.error("unexpected AS after the INSERT target");
        }
        let columns = if self.check(&TokenKind::LParen) {
            Some(self.parse_paren_column_list()?)
        } else {
            None
        };
        let source = self.parse_insert_source()?;
        Ok(Insert {
            with,
            table,
            columns,
            source,
        })
    }

    fn parse_insert_source(&mut self) -> Result<InsertSource> {
        if self.check_kw(Keyword::Default) {
            return self.error("expected VALUES or SELECT");
        }
        if self.eat_kw(Keyword::Values) {
            let mut rows = vec![self.parse_paren_expr_row()?];
            while self.eat(&TokenKind::Comma) {
                rows.push(self.parse_paren_expr_row()?);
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
        if self.check_kw(Keyword::Select) || self.check_kw(Keyword::With) {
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
        self.error("expected VALUES or SELECT after the INSERT target")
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

    pub(crate) fn parse_update(&mut self, with: Option<With>) -> Result<Update> {
        self.expect_kw(Keyword::Update)?;
        if self.check_kw(Keyword::Or) {
            return self.error("unexpected UPDATE OR");
        }
        let table = self.parse_qualified_name()?;
        self.expect_kw(Keyword::Set)?;
        let mut assignments = Vec::new();
        loop {
            let name = self.parse_column_name()?;
            self.expect(&TokenKind::Eq, "'=' after a column in UPDATE")?;
            assignments.push((name, self.parse_expr()?));
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect_kw(Keyword::Where)?;
        let selection = self.parse_expr()?;
        let settings = self.parse_query_settings()?;
        Ok(Update {
            with,
            table,
            assignments,
            selection,
            settings,
        })
    }

    pub(crate) fn parse_delete(&mut self, with: Option<With>) -> Result<Delete> {
        self.expect_kw(Keyword::Delete)?;
        self.expect_kw(Keyword::From)?;
        let table = self.parse_qualified_name()?;
        let alias = if self.eat_kw(Keyword::As) {
            Some(self.parse_ident()?)
        } else {
            None
        };
        let where_clause = if self.eat_kw(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let settings = self.parse_query_settings()?;
        Ok(Delete {
            with,
            table,
            alias,
            where_clause,
            settings,
        })
    }
}
