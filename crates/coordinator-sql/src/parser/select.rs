/*!
 * Query grammar: SELECT, common-table expressions, joins, compounds, sorting, and
 * limits. Expressions are delegated to the shared Pratt parser.
 */

use crate::ast_expr::{Expr, Literal, NumberLiteral, NumberValue, WindowSpec};
use crate::ast_select::{
    ArrayJoin, ArrayJoinItem, CompoundOp, Distinct, FromClause, GroupByModifiers, GroupingElement,
    InterpolateClause, InterpolateItem, InterpolateValue, JoinConstraint, JoinKind, JoinOperator,
    JoinTree, Limit, LimitBy, NullsOrder, OrderingTerm, PivotAggregate, PivotSpec, PivotValue,
    ResultColumn, SampleClause, SampleSize, Select, SelectBody, SelectCore, SortOrder,
    StarModifiers, TableFunctionArg, TableOrSubquery, UnpivotEntry, UnpivotSpec, WithFill,
};
use crate::ast_stmt::{Cte, QualifiedName, With};
use crate::keyword::Keyword;
use crate::parser::{MAX_COMPOUND_SELECT_TERMS, MAX_JOIN_TABLES, Parser};
use crate::token::TokenKind;
use coordinator_types::{ErrorCode, Result};

impl<'a> Parser<'a> {
    // --- WITH -----------------------------------------------------------------

    /**
     * `WITH [RECURSIVE] cte, cte, ...`.
     *
     * # Errors
     *
     * Returns a parse error when the current token is
     * not `WITH` or a CTE is malformed.
     */
    pub(crate) fn parse_with(&mut self) -> Result<With> {
        self.expect_kw(Keyword::With)?;
        let recursive = self.eat_kw(Keyword::Recursive);
        let mut ctes = vec![self.parse_cte()?];
        while self.eat(&TokenKind::Comma) {
            ctes.push(self.parse_cte()?);
        }
        Ok(With { recursive, ctes })
    }

    /**
     * One CTE: `name [(cols)] AS [REALIZED] (select)`.
     *
     * # Errors
     *
     * Returns a parse error for a missing `AS` or
     * parenthesis, or a malformed name, column list, or body.
     */
    fn parse_cte(&mut self) -> Result<Cte> {
        let name = self.parse_ident()?;
        let columns = if self.check(&TokenKind::LParen) {
            Some(self.parse_paren_name_list()?)
        } else {
            None
        };
        self.expect_kw(Keyword::As)?;
        let materialized = if self.eat_kw(Keyword::Realized) {
            Some(true)
        } else if self.check_kw(Keyword::Not) {
            return self.error("NOT REALIZED is not supported");
        } else {
            None
        };
        self.expect(
            &TokenKind::LParen,
            "'(' before common-table-expression query",
        )?;
        let select = self.parse_select()?;
        self.expect(
            &TokenKind::RParen,
            "')' after common-table-expression query",
        )?;
        Ok(Cte {
            name,
            columns,
            materialized,
            select: Box::new(select),
        })
    }

    // --- SELECT ---------------------------------------------------------------

    /**
     * A full SELECT statement, including its own optional leading `WITH`. Every
     * nested query (subquery, CTE body, `FROM` subquery, view/trigger body)
     * routes through here, so it guards recursion depth (see `MAX_PARSE_DEPTH`).
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` when the nesting limit is hit, and a syntax error
     * when any part of the query is malformed.
     */
    pub(crate) fn parse_select(&mut self) -> Result<Select> {
        self.enter()?;
        let r = self.parse_select_inner();
        self.leave();
        r
    }

    /**
     * The body of [`Parser::parse_select`], run inside its depth guard.
     *
     * # Errors
     *
     * Same as [`Parser::parse_select`], minus the depth check.
     */
    fn parse_select_inner(&mut self) -> Result<Select> {
        let prev_allow_into = self.allow_select_into;
        self.allow_select_into = false;
        let res = (|| {
            let with = if self.check_kw(Keyword::With) {
                Some(self.parse_with()?)
            } else {
                None
            };
            // The body is parsed here rather than through `parse_select_after_with`: each
            // nested subquery passes this way, and one frame fewer per level keeps the
            // deepest nesting the depth guard allows within a thread's stack.
            let body = self.parse_select_body()?;
            Ok(Select {
                with,
                body,
                settings: Vec::new(),
            })
        })();
        self.allow_select_into = prev_allow_into;
        res
    }

    /**
     * A SELECT whose `WITH` (if any) has already been parsed: the body, whose cores
     * carry their own `ORDER BY` and `LIMIT`.
     *
     * # Errors
     *
     * Returns a parse error when any part is malformed.
     */
    pub(crate) fn parse_select_after_with(&mut self, with: Option<With>) -> Result<Select> {
        let body = self.parse_select_body()?;
        Ok(Select {
            with,
            body,
            settings: Vec::new(),
        })
    }

    /**
     * The trailing `SETTINGS name = value[, ...]` of a `SELECT` statement, or nothing
     * when the clause does not follow (see [`Parser::at_settings_clause`]).
     *
     * # Errors
     *
     * Returns a parse error for a malformed entry (see `parse_setting`).
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::{parse, Statement};
     *
     * let ast = parse("SELECT count() FROM t SETTINGS max_workers = 4").unwrap();
     * let Statement::Select(select) = &ast.statements[0] else { unreachable!() };
     * assert_eq!(select.settings[0].name, "max_workers");
     * ```
     */
    pub(crate) fn parse_query_settings(&mut self) -> Result<Vec<crate::ast_ddl::Setting>> {
        if !self.at_settings_clause() {
            return Ok(Vec::new());
        }
        self.bump();
        self.parse_setting_list()
    }

    /**
     * Whether a `SETTINGS` clause starts here: the unquoted word `SETTINGS`, a name, and
     * `=`. `SETTINGS` is not a keyword, so the look-ahead is what keeps it from being
     * read as a bare alias (`FROM t SETTINGS max_workers = 2`), while `FROM t settings`
     * still names the table `settings`.
     */
    pub(crate) fn at_settings_clause(&self) -> bool {
        self.at_ident_eq("settings")
            && self.at_ident_offset(1)
            && matches!(self.kind_at(2), TokenKind::Eq)
    }

    /**
     * A query body: operands joined by set operators, grouped.
     * `INTERSECT` binds tighter than `UNION` and `EXCEPT`, which share one level; both
     * levels group from left to right. A bare `EXCEPT` or `INTERSECT` is `ALL`, and
     * `UNION` must be followed by `ALL` or `DISTINCT`. The term count is bounded (see
     * [`MAX_COMPOUND_SELECT_TERMS`]) so an oversized chain errors instead of building an
     * unbounded tree.
     *
     * # Errors
     *
     * * `EXPECTED_ALL_OR_DISTINCT` - a `UNION` is followed by neither `ALL` nor
     *   `DISTINCT` (`INCOMPLETE_INPUT` when the statement ends after it).
     * * `SQL_LIMIT_EXCEEDED` - more than 500 terms.
     * * A syntax error for a malformed operand.
     */
    fn parse_select_body(&mut self) -> Result<SelectBody> {
        let mut terms: u32 = 1;
        let mut left = self.parse_intersect_chain(&mut terms)?;
        loop {
            let op = if self.eat_kw(Keyword::Union) {
                if self.eat_kw(Keyword::All) {
                    CompoundOp::UnionAll
                } else if self.eat_kw(Keyword::Distinct) {
                    CompoundOp::UnionDistinct
                } else if self.at_eof() {
                    return self.error("expected ALL or DISTINCT after UNION");
                } else {
                    let msg = "expected ALL or DISTINCT after UNION";
                    return self.fail_at(self.pos, ErrorCode::ExpectedAllOrDistinct, msg);
                }
            } else if self.eat_kw(Keyword::Except) {
                if self.eat_kw(Keyword::Distinct) {
                    CompoundOp::ExceptDistinct
                } else {
                    self.eat_kw(Keyword::All);
                    CompoundOp::ExceptAll
                }
            } else {
                break;
            };
            self.count_term(&mut terms)?;
            let right = self.parse_intersect_chain(&mut terms)?;
            left = SelectBody::Compound {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    /**
     * Operands joined by `INTERSECT [ALL | DISTINCT]`, from left to right: the tighter
     * level of [`Parser::parse_select_body`].
     *
     * An operand is a select core, or a whole query in parentheses, which keeps its own
     * `WITH`, set operators, and the `ORDER BY` and `LIMIT` of its cores
     * (`(SELECT x FROM t ORDER BY x LIMIT 2) UNION ALL SELECT 9`). Nothing follows the
     * `)` but a set operator or the end of the body, so
     * `(SELECT 1) UNION ALL (SELECT 2) ORDER BY 1` is a syntax error. The operand is
     * read in this loop, not in a function of its own, to keep each nested subquery's
     * descent one frame shorter (see `parse_select_inner`).
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` when `terms` passes 500, and a syntax error for a
     * missing `)` or a malformed operand.
     */
    fn parse_intersect_chain(&mut self, terms: &mut u32) -> Result<SelectBody> {
        let mut chain: Option<(SelectBody, CompoundOp)> = None;
        loop {
            let operand = if self.eat(&TokenKind::LParen) {
                let select = self.parse_select()?;
                self.expect(&TokenKind::RParen, "')' after a parenthesized query")?;
                SelectBody::Paren(Box::new(select))
            } else {
                SelectBody::Select(self.parse_select_core()?)
            };
            let left = match chain.take() {
                None => operand,
                Some((left, op)) => SelectBody::Compound {
                    op,
                    left: Box::new(left),
                    right: Box::new(operand),
                },
            };
            if !self.eat_kw(Keyword::Intersect) {
                return Ok(left);
            }
            let op = if self.eat_kw(Keyword::Distinct) {
                CompoundOp::IntersectDistinct
            } else {
                self.eat_kw(Keyword::All);
                CompoundOp::IntersectAll
            };
            self.count_term(terms)?;
            chain = Some((left, op));
        }
    }

    /**
     * Count one more term of a compound body against [`MAX_COMPOUND_SELECT_TERMS`].
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` when the count passes 500.
     */
    fn count_term(&self, terms: &mut u32) -> Result<()> {
        *terms += 1;
        self.enforce_max(
            *terms,
            MAX_COMPOUND_SELECT_TERMS,
            "too many terms in compound SELECT",
        )
    }

    /**
     * One select core: `VALUES (row), ...` or `SELECT [DISTINCT|ALL] columns [FROM ...]
     * [WHERE ...] [GROUP BY ...] [HAVING ...] [WINDOW ...]`, then its own optional
     * `ORDER BY` and `LIMIT`. the clauses after the last core of a
     * compound are that core's: `a UNION ALL b ORDER BY x` sorts `b`.
     *
     * # Errors
     *
     * Returns a parse error when neither `VALUES` nor
     * `SELECT` starts here, or a clause is malformed.
     */
    fn parse_select_core(&mut self) -> Result<SelectCore> {
        if self.eat_kw(Keyword::Values) {
            let mut rows = vec![self.parse_paren_expr_row()?];
            while self.eat(&TokenKind::Comma) {
                rows.push(self.parse_paren_expr_row()?);
            }
            let (order_by, interpolate, limit_by, limit) = self.parse_order_by_limit(false)?;
            debug_assert!(interpolate.is_none());
            debug_assert!(limit_by.is_none());
            return Ok(SelectCore::Values {
                rows,
                order_by,
                limit,
            });
        }
        self.expect_kw(Keyword::Select)?;
        let distinct = if self.eat_kw(Keyword::Distinct) {
            if self.eat_kw(Keyword::On) {
                self.expect(&TokenKind::LParen, "'(' after DISTINCT ON")?;
                if self.check(&TokenKind::RParen) {
                    return self.error("DISTINCT ON requires at least one expression");
                }
                let mut exprs = vec![self.parse_expr()?];
                while self.eat(&TokenKind::Comma) {
                    exprs.push(self.parse_expr()?);
                }
                self.expect(&TokenKind::RParen, "')' after DISTINCT ON expressions")?;
                Distinct::On(exprs)
            } else {
                Distinct::Distinct
            }
        } else {
            self.eat_kw(Keyword::All);
            Distinct::All
        };
        let columns = self.parse_result_columns()?;
        if self.allow_select_into && self.select_into.is_none() && self.eat_kw(Keyword::Into) {
            self.select_into = Some(self.parse_select_into_targets()?);
        }
        let from = if self.eat_kw(Keyword::From) {
            Some(self.parse_from()?)
        } else {
            None
        };
        let mut array_joins = Vec::new();
        while let Some(aj) = self.try_parse_array_join()? {
            array_joins.push(aj);
        }
        let where_clause = if self.eat_kw(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let (group_by, mut group_by_modifiers) = if self.eat_kw2(Keyword::Group, Keyword::By) {
            self.parse_group_by()?
        } else {
            if self.check_kw(Keyword::With)
                && matches!(
                    self.kw_at(1),
                    Some(Keyword::Rollup | Keyword::Cube | Keyword::Totals)
                )
            {
                return self.error("WITH ROLLUP / WITH CUBE / WITH TOTALS requires GROUP BY");
            }
            (Vec::new(), GroupByModifiers::default())
        };
        let having = if self.eat_kw(Keyword::Having) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        if !group_by.is_empty()
            && self.check_kw(Keyword::With)
            && self.kw_at(1) == Some(Keyword::Totals)
        {
            if group_by_modifiers.with_totals {
                return self.error("duplicate WITH TOTALS modifier");
            }
            self.bump();
            self.bump();
            group_by_modifiers.with_totals = true;
        }
        let mut qualify = if self.eat_kw(Keyword::Qualify) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let windows = if self.eat_kw(Keyword::Window) {
            self.parse_window_defs()?
        } else {
            Vec::new()
        };
        if self.eat_kw(Keyword::Qualify) {
            if qualify.is_some() {
                return self.error("duplicate QUALIFY clause");
            }
            qualify = Some(self.parse_expr()?);
        }
        let (order_by, interpolate, limit_by, limit) = self.parse_order_by_limit(true)?;
        Ok(SelectCore::Query {
            distinct,
            columns,
            from,
            array_joins,
            where_clause,
            group_by,
            group_by_modifiers,
            having,
            windows,
            qualify,
            order_by,
            interpolate,
            limit_by,
            limit,
        })
    }

    /**
     * Parse the elements and optional `WITH ROLLUP` / `WITH CUBE` / `WITH TOTALS`
     * suffix modifiers after `GROUP BY`.
     *
     * # Errors
     *
     * Returns a parse error for an empty or malformed grouping element, conflicting
     * `WITH ROLLUP` / `WITH CUBE` modifiers, or duplicate modifiers.
     */
    fn parse_group_by(&mut self) -> Result<(Vec<GroupingElement>, GroupByModifiers)> {
        let mut elements = vec![self.parse_group_by_element(false)?];
        while self.eat(&TokenKind::Comma) {
            elements.push(self.parse_group_by_element(false)?);
        }
        let mut modifiers = GroupByModifiers::default();
        while self.check_kw(Keyword::With) {
            match self.kw_at(1) {
                Some(Keyword::Rollup) => {
                    if modifiers.with_rollup || modifiers.with_cube {
                        return self
                            .error("duplicate or conflicting WITH ROLLUP / WITH CUBE modifier");
                    }
                    self.bump();
                    self.bump();
                    modifiers.with_rollup = true;
                }
                Some(Keyword::Cube) => {
                    if modifiers.with_rollup || modifiers.with_cube {
                        return self
                            .error("duplicate or conflicting WITH ROLLUP / WITH CUBE modifier");
                    }
                    self.bump();
                    self.bump();
                    modifiers.with_cube = true;
                }
                Some(Keyword::Totals) => {
                    if modifiers.with_totals {
                        return self.error("duplicate WITH TOTALS modifier");
                    }
                    self.bump();
                    self.bump();
                    modifiers.with_totals = true;
                }
                _ => break,
            }
        }
        Ok((elements, modifiers))
    }

    /**
     * Parse one grouping element: `GROUPING SETS (...)`, `ROLLUP (...)`, `CUBE (...)`,
     * a parenthesized grouping set `(...)` / `()`, or an ordinary expression.
     */
    fn parse_group_by_element(&mut self, allow_paren_set: bool) -> Result<GroupingElement> {
        if self.check_kw(Keyword::Grouping)
            && self.kw_at(1) == Some(Keyword::Sets)
            && *self.kind_at(2) == TokenKind::LParen
        {
            self.enter()?;
            self.bump(); // GROUPING
            self.bump(); // SETS
            self.bump(); // '('
            let res = (|| {
                if self.check(&TokenKind::RParen) {
                    return self.error("GROUPING SETS requires at least one grouping set");
                }
                let mut elems = vec![self.parse_group_by_element(true)?];
                while self.eat(&TokenKind::Comma) {
                    elems.push(self.parse_group_by_element(true)?);
                }
                self.expect(&TokenKind::RParen, "')' after GROUPING SETS")?;
                Ok(GroupingElement::GroupingSets(elems))
            })();
            self.leave();
            return res;
        }
        if self.check_kw(Keyword::Rollup) && *self.kind_at(1) == TokenKind::LParen {
            self.bump(); // ROLLUP
            self.bump(); // '('
            if self.check(&TokenKind::RParen) {
                return self.error("ROLLUP requires at least one expression");
            }
            let mut items = vec![self.parse_rollup_cube_item()?];
            while self.eat(&TokenKind::Comma) {
                items.push(self.parse_rollup_cube_item()?);
            }
            self.expect(&TokenKind::RParen, "')' after ROLLUP")?;
            return Ok(GroupingElement::Rollup(items));
        }
        if self.check_kw(Keyword::Cube) && *self.kind_at(1) == TokenKind::LParen {
            self.bump(); // CUBE
            self.bump(); // '('
            if self.check(&TokenKind::RParen) {
                return self.error("CUBE requires at least one expression");
            }
            let mut items = vec![self.parse_rollup_cube_item()?];
            while self.eat(&TokenKind::Comma) {
                items.push(self.parse_rollup_cube_item()?);
            }
            self.expect(&TokenKind::RParen, "')' after CUBE")?;
            return Ok(GroupingElement::Cube(items));
        }
        if self.check(&TokenKind::LParen) {
            if *self.kind_at(1) == TokenKind::RParen {
                let cp = self.checkpoint();
                self.bump(); // '('
                self.bump(); // ')'
                if allow_paren_set || !self.continues_expr() {
                    return Ok(GroupingElement::Set(Vec::new()));
                }
                self.restore(cp);
            } else if allow_paren_set && let Some(exprs) = self.try_parse_paren_grouping_set()? {
                return Ok(GroupingElement::Set(exprs));
            }
        }
        Ok(GroupingElement::Expr(self.parse_expr()?))
    }

    /** Parse one item inside `ROLLUP(...)` or `CUBE(...)`: either `(e1, e2)` or `e`. */
    fn parse_rollup_cube_item(&mut self) -> Result<Vec<Expr>> {
        if self.check(&TokenKind::LParen)
            && let Some(exprs) = self.try_parse_paren_grouping_set()?
        {
            return Ok(exprs);
        }
        Ok(vec![self.parse_expr()?])
    }

    /**
     * Try to parse a parenthesized expression list `(e1, e2, ...)` or `()` that ends a
     * grouping-set entry (immediately followed by `,` or `)`). Backtracks when the `(`
     * actually opens a parenthesized subexpression such as `(a + b) * 2`.
     */
    fn try_parse_paren_grouping_set(&mut self) -> Result<Option<Vec<Expr>>> {
        let cp = self.checkpoint();
        self.bump(); // '('
        let mut exprs = Vec::new();
        if !self.check(&TokenKind::RParen) {
            match self.parse_expr() {
                Ok(first) => exprs.push(first),
                Err(_) => {
                    self.restore(cp);
                    return Ok(None);
                }
            }
            while self.eat(&TokenKind::Comma) {
                match self.parse_expr() {
                    Ok(next) => exprs.push(next),
                    Err(_) => {
                        self.restore(cp);
                        return Ok(None);
                    }
                }
            }
        }
        if self.eat(&TokenKind::RParen)
            && matches!(self.kind(), TokenKind::Comma | TokenKind::RParen)
        {
            return Ok(Some(exprs));
        }
        self.restore(cp);
        Ok(None)
    }

    /** Whether the current token can continue an expression after `()` (postfix or binary). */
    fn continues_expr(&self) -> bool {
        matches!(
            self.kind(),
            TokenKind::Dot
                | TokenKind::LBracket
                | TokenKind::DoubleColon
                | TokenKind::Plus
                | TokenKind::Minus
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
                        | Keyword::Is
                        | Keyword::In
                        | Keyword::Between
                        | Keyword::Like
                        | Keyword::Regexp
                        | Keyword::Not
                )
        )
    }

    /**
     * The optional `ORDER BY`, `LIMIT ... BY ...`, and `LIMIT` / `OFFSET` / `FETCH`
     * clauses that end a select core.
     *
     * # Returns
     *
     * The ordering terms (empty without `ORDER BY`), the optional `LIMIT BY` clause,
     * and the optional `LIMIT` / `OFFSET` / `FETCH` clause.
     *
     * # Errors
     *
     * Returns a parse error for a malformed ordering term, `LIMIT BY`, `LIMIT`,
     * `OFFSET`, or `FETCH` clause.
     */
    #[allow(clippy::type_complexity)]
    fn parse_order_by_limit(
        &mut self,
        allow_select_extras: bool,
    ) -> Result<(
        Vec<OrderingTerm>,
        Option<InterpolateClause>,
        Option<Box<LimitBy>>,
        Option<Box<Limit>>,
    )> {
        let order_by = if self.eat_kw2(Keyword::Order, Keyword::By) {
            self.parse_ordering_terms_inner(allow_select_extras)?
        } else {
            Vec::new()
        };
        let interpolate = if allow_select_extras && self.eat_kw(Keyword::Interpolate) {
            if order_by.iter().all(|t| t.with_fill.is_none()) {
                return self.error("INTERPOLATE requires ORDER BY ... WITH FILL");
            }
            Some(self.parse_interpolate_clause()?)
        } else {
            None
        };
        let mut limit_by = None;
        let limit = if self.eat_kw(Keyword::Limit) {
            let (lim, off) = self.parse_limit_counts()?;
            if allow_select_extras && self.eat_kw(Keyword::By) {
                let mut by = vec![self.parse_expr()?];
                while self.eat(&TokenKind::Comma) {
                    by.push(self.parse_expr()?);
                }
                limit_by = Some(Box::new(LimitBy {
                    limit: lim,
                    offset: off,
                    by,
                }));
                self.parse_opt_limit_or_fetch()?
            } else {
                let with_ties = self.eat_kw2(Keyword::With, Keyword::Ties);
                Some(Box::new(Limit {
                    limit: Some(lim),
                    offset: off,
                    with_ties,
                }))
            }
        } else {
            self.parse_opt_limit_or_fetch()?
        };
        Ok((order_by, interpolate, limit_by, limit))
    }

    /**
     * Parse the body after the `INTERPOLATE` keyword: either bare `INTERPOLATE` (carry
     * forward all non-key output columns) or `INTERPOLATE ( col [AS expr | AS LOCF], ... )`.
     *
     * # Errors
     *
     * Returns a parse error for an empty list `INTERPOLATE ()` or malformed column rule.
     */
    fn parse_interpolate_clause(&mut self) -> Result<InterpolateClause> {
        if !self.eat(&TokenKind::LParen) {
            return Ok(InterpolateClause::All);
        }
        if self.check(&TokenKind::RParen) {
            return self.error("INTERPOLATE (...) requires at least one column");
        }
        let mut items = Vec::new();
        loop {
            let column = self.parse_ident()?;
            let value = if self.eat_kw(Keyword::As) {
                if self.check_kw(Keyword::Locf)
                    && matches!(self.kind_at(1), TokenKind::Comma | TokenKind::RParen)
                {
                    self.bump();
                    Some(InterpolateValue::Locf)
                } else if self.check_kw(Keyword::Locf)
                    && self.kind_at(1) == &TokenKind::LParen
                    && self.kind_at(3) == &TokenKind::RParen
                    && matches!(self.kind_at(4), TokenKind::Comma | TokenKind::RParen)
                {
                    let inner_idx = (self.pos + 2).min(self.tokens.len() - 1);
                    let inner = match &self.tokens[inner_idx].kind {
                        TokenKind::Ident => Some(self.tokens[inner_idx].text(self.src).to_string()),
                        TokenKind::QuotedIdent { value, .. } => Some(value.clone()),
                        TokenKind::Keyword(kw) if kw.can_be_identifier() => {
                            Some(self.tokens[inner_idx].text(self.src).to_string())
                        }
                        _ => None,
                    };
                    if let Some(ref inner_name) = inner
                        && inner_name.eq_ignore_ascii_case(&column)
                    {
                        self.bump(); // LOCF
                        self.bump(); // (
                        self.bump(); // ident
                        self.bump(); // )
                        Some(InterpolateValue::Locf)
                    } else {
                        Some(InterpolateValue::Expr(self.parse_expr()?))
                    }
                } else {
                    Some(InterpolateValue::Expr(self.parse_expr()?))
                }
            } else {
                None
            };
            items.push(InterpolateItem { column, value });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen, "')' after INTERPOLATE column list")?;
        Ok(InterpolateClause::Columns(items))
    }

    /** Parse an optional trailing `LIMIT`, `OFFSET [ROW|ROWS] [FETCH ...]`, or `FETCH ...`. */
    fn parse_opt_limit_or_fetch(&mut self) -> Result<Option<Box<Limit>>> {
        if self.eat_kw(Keyword::Limit) {
            let (lim, off) = self.parse_limit_counts()?;
            let with_ties = self.eat_kw2(Keyword::With, Keyword::Ties);
            Ok(Some(Box::new(Limit {
                limit: Some(lim),
                offset: off,
                with_ties,
            })))
        } else if self.eat_kw(Keyword::Offset) {
            let offset = self.parse_expr()?;
            let _ = self.eat_kw(Keyword::Row) || self.eat_kw(Keyword::Rows);
            if self.eat_kw(Keyword::Fetch) {
                Ok(Some(Box::new(self.parse_fetch(Some(offset))?)))
            } else {
                Ok(Some(Box::new(Limit {
                    limit: None,
                    offset: Some(offset),
                    with_ties: false,
                })))
            }
        } else if self.eat_kw(Keyword::Fetch) {
            Ok(Some(Box::new(self.parse_fetch(None)?)))
        } else {
            Ok(None)
        }
    }

    /** Parse `{FIRST | NEXT} [expr] {ROW | ROWS} {ONLY | WITH TIES}` after `FETCH`. */
    fn parse_fetch(&mut self, offset: Option<Expr>) -> Result<Limit> {
        if !self.eat_kw(Keyword::First) && !self.eat_kw(Keyword::Next) {
            return self.error("expected FIRST or NEXT after FETCH");
        }
        let limit = if self.check_kw(Keyword::Row) || self.check_kw(Keyword::Rows) {
            Expr::Literal(Literal::Number(NumberLiteral {
                text: "1".to_owned(),
                value: NumberValue::UInt64(1),
            }))
        } else {
            self.parse_expr()?
        };
        if !self.eat_kw(Keyword::Row) && !self.eat_kw(Keyword::Rows) {
            return self.error("expected ROW or ROWS in FETCH clause");
        }
        let with_ties = if self.eat_kw(Keyword::Only) {
            false
        } else if self.eat_kw2(Keyword::With, Keyword::Ties) {
            true
        } else {
            return self.error("expected ONLY or WITH TIES in FETCH clause");
        };
        Ok(Limit {
            limit: Some(limit),
            offset,
            with_ties,
        })
    }

    /**
     * `( expr, expr, ... )` — one VALUES row; never empty.
     *
     * # Errors
     *
     * Returns a parse error for a missing parenthesis
     * or a malformed expression.
     */
    pub(crate) fn parse_paren_expr_row(&mut self) -> Result<Vec<Expr>> {
        self.expect(&TokenKind::LParen, "'(' before a VALUES row")?;
        let mut row = vec![self.parse_expr()?];
        while self.eat(&TokenKind::Comma) {
            row.push(self.parse_expr()?);
        }
        self.expect(&TokenKind::RParen, "')' after a VALUES row")?;
        Ok(row)
    }

    /**
     * The `name AS (window-defn), ...` list after `WINDOW`; never empty.
     *
     * # Errors
     *
     * Returns a parse error for a missing name or `AS`, or
     * a malformed definition.
     */
    fn parse_window_defs(&mut self) -> Result<Vec<(String, WindowSpec)>> {
        let mut defs = Vec::new();
        loop {
            let name = self.parse_ident()?;
            self.expect_kw(Keyword::As)?;
            let spec = self.parse_window_spec()?;
            defs.push((name, spec));
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(defs)
    }

    // --- result columns -------------------------------------------------------

    /**
     * A non-empty, comma-separated SELECT result-column list.
     *
     * # Errors
     *
     * Returns a parse error when a column is malformed.
     */
    pub(crate) fn parse_result_columns(&mut self) -> Result<Vec<ResultColumn>> {
        let mut cols = vec![self.parse_result_column()?];
        while self.eat(&TokenKind::Comma) {
            cols.push(self.parse_result_column()?);
        }
        Ok(cols)
    }

    /**
     * One result column: `* [EXCLUDE/REPLACE]`, `table.* [EXCLUDE/REPLACE]`, or
     * `expr [[AS] alias]`.
     *
     * # Errors
     *
     * Returns a parse error when the expression, star modifiers, or alias is malformed.
     */
    fn parse_result_column(&mut self) -> Result<ResultColumn> {
        if self.eat(&TokenKind::Star) {
            let modifiers = self.parse_star_modifiers()?;
            return Ok(ResultColumn::Star(modifiers));
        }
        // `table.*`
        if self.at_ident()
            && *self.kind_at(1) == TokenKind::Dot
            && *self.kind_at(2) == TokenKind::Star
        {
            let table = self.parse_ident()?;
            self.bump(); // '.'
            self.bump(); // '*'
            let modifiers = self.parse_star_modifiers()?;
            return Ok(ResultColumn::TableStar(table, modifiers));
        }
        let expr = self.parse_expr()?;
        let alias = self.parse_opt_alias(false)?;
        Ok(ResultColumn::Expr { expr, alias })
    }

    /**
     * Parse optional `EXCLUDE (...)` / `EXCLUDE col` and `REPLACE (expr AS col, ...)`
     * modifiers immediately following `*` or `table.*`.
     */
    fn parse_star_modifiers(&mut self) -> Result<StarModifiers> {
        let mut modifiers = StarModifiers::default();
        let mut saw_exclude = false;
        let mut saw_replace = false;
        loop {
            if self.eat_kw(Keyword::Exclude) {
                if saw_exclude {
                    return self.error("duplicate EXCLUDE modifier on *");
                }
                saw_exclude = true;
                if self.check(&TokenKind::LParen) {
                    modifiers.exclude = self.parse_paren_name_list()?;
                } else {
                    modifiers.exclude = vec![self.parse_ident()?];
                }
            } else if self.eat_kw(Keyword::Replace) {
                if saw_replace {
                    return self.error("duplicate REPLACE modifier on *");
                }
                saw_replace = true;
                self.expect(&TokenKind::LParen, "'(' after REPLACE")?;
                let mut entries = Vec::new();
                loop {
                    let expr = self.parse_expr()?;
                    self.expect_kw(Keyword::As)?;
                    let col = self.parse_ident()?;
                    entries.push((expr, col));
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect(&TokenKind::RParen, "')' after REPLACE list")?;
                modifiers.replace = entries;
            } else {
                break;
            }
        }
        Ok(modifiers)
    }

    /**
     * An optional `[AS] alias`. In a table source, `exclude_indexed` reserves the
     * unsupported hint introducer so it receives a syntax error.
     *
     * The `AS`-prefixed form takes any name (`nm`: identifier, string, or a
     * non-reserved keyword incl. join words — `t AS left`). The bare (no-`AS`) form is
     * narrower: it
     * refuses a join keyword (which always introduces a join here) and a
     * `WINDOW <name> AS` window-definition clause, so `FROM a LEFT JOIN b` and
     * `FROM t WINDOW w AS (…)` are never mis-read as `a`/`t` aliased.
     *
     * # Errors
     *
     * Returns a parse error when `AS` is not followed
     * by a string or an identifier.
     */
    pub(crate) fn parse_opt_alias(&mut self, exclude_indexed: bool) -> Result<Option<String>> {
        if self.eat_kw(Keyword::As) {
            if let TokenKind::Str(s) = self.kind().clone() {
                self.bump();
                return Ok(Some(s));
            }
            return Ok(Some(self.parse_ident()?));
        }
        if self.at_bare_alias(exclude_indexed) {
            return Ok(Some(self.parse_ident()?));
        }
        Ok(None)
    }

    /**
     * Whether the current token may be consumed as a bare (no-`AS`) alias. Requires an
     * identifier-position token, then rules out the context-sensitive keywords that in
     * this position belong to the enclosing grammar, not to an alias (see
     * [`Self::parse_opt_alias`]).
     */
    fn at_bare_alias(&self, exclude_indexed: bool) -> bool {
        if !self.at_ident() {
            return false;
        }
        if self.at_settings_clause()
            || self.at_ident_eq("format")
            || (self.stop_at_loop && self.at_ident_eq("loop"))
            || (exclude_indexed && self.peek_ident_eq(0, "final"))
        {
            return false;
        }
        match self.kw() {
            // A join word here starts a join (`FROM a LEFT JOIN b`), never an alias.
            Some(kw) if kw.is_join_keyword() => false,
            // INDEXED begins a table's `INDEXED BY` hint (table-source context only).
            Some(Keyword::Indexed) if exclude_indexed => false,
            // OFFSET begins the clause that may end a core without a LIMIT, as in
            // The engine (`FROM t OFFSET 2`); `AS offset` still names a column or table.
            Some(Keyword::Offset) => false,
            // ORDER is an ordinary identifier except where ORDER BY starts a clause.
            Some(Keyword::Order) if self.kw_at(1) == Some(Keyword::By) => false,
            // `QUALIFY` introduces the post-window filter clause, never a bare alias.
            Some(Keyword::Qualify) => false,
            // `FETCH FIRST` / `FETCH NEXT` begins the standard row-limit clause.
            Some(Keyword::Fetch)
                if matches!(self.kw_at(1), Some(Keyword::First | Keyword::Next)) =>
            {
                false
            }
            // `PIVOT (...)` and `UNPIVOT [INCLUDE|EXCLUDE NULLS] (...)` transform a FROM source.
            Some(Keyword::Pivot) if *self.kind_at(1) == TokenKind::LParen => false,
            Some(Keyword::Unpivot)
                if *self.kind_at(1) == TokenKind::LParen
                    || matches!(self.kw_at(1), Some(Keyword::Include | Keyword::Exclude)) =>
            {
                false
            }
            // `SAMPLE <factor>` begins a table sampling clause in FROM position; use `AS sample` for an alias.
            Some(Keyword::Sample) if exclude_indexed => false,
            // `ARRAY JOIN` begins an array-expansion clause, not a bare table alias.
            Some(Keyword::Array) if self.kw_at(1) == Some(Keyword::Join) => false,
            // `WINDOW <name> AS` is a window-definition clause, not an alias — the same
            // `<id> AS` look-ahead disambiguates it. A lone `WINDOW`
            // not so followed remains a usable alias.
            Some(Keyword::Window)
                if self.at_ident_offset(1) && self.kw_at(2) == Some(Keyword::As) =>
            {
                false
            }
            _ => true,
        }
    }

    /**
     * Whether the token `off` ahead is in identifier position (an identifier or a
     * non-reserved keyword). A small look-ahead helper for [`Self::at_bare_alias`].
     */
    fn at_ident_offset(&self, off: usize) -> bool {
        match self.kind_at(off) {
            TokenKind::Ident | TokenKind::QuotedIdent { .. } => true,
            TokenKind::Keyword(kw) => kw.can_be_identifier(),
            _ => false,
        }
    }

    // --- FROM join tree -------------------------------------------------------

    /**
     * The FROM clause: one table/subquery, then any `,`/`JOIN` operands folded
     * left-associatively. The table count is bounded (see [`MAX_JOIN_TABLES`]) so
     * an oversized join errors instead of building an unbounded tree.
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` for more than 64 tables, and a syntax error for a
     * malformed source, operator, or constraint.
     */
    pub(crate) fn parse_from(&mut self) -> Result<FromClause> {
        let mut left = JoinTree::Table(self.parse_table_or_subquery()?);
        let mut tables: u32 = 1;
        loop {
            if self.eat(&TokenKind::Comma) {
                tables += 1;
                self.enforce_max(tables, MAX_JOIN_TABLES, "at most 64 tables in a join")?;
                let right = self.parse_table_or_subquery()?;
                left = JoinTree::Join {
                    left: Box::new(left),
                    op: JoinOperator {
                        natural: false,
                        kind: JoinKind::Comma,
                    },
                    right,
                    constraint: None,
                };
                continue;
            }
            if let Some(op) = self.try_parse_join_operator()? {
                tables += 1;
                self.enforce_max(tables, MAX_JOIN_TABLES, "at most 64 tables in a join")?;
                let right = self.parse_table_or_subquery()?;
                let constraint = self.parse_opt_join_constraint()?;
                left = JoinTree::Join {
                    left: Box::new(left),
                    op,
                    right,
                    constraint,
                };
                continue;
            }
            break;
        }
        Ok(left)
    }

    /**
     * Parse an explicit join operator if one starts here. Returns `None` (consuming
     * nothing) when the next tokens are not a join operator. `NATURAL CROSS` is not a
     * join operator here.
     *
     * # Errors
     *
     * Returns a parse error when the operator words are
     * not followed by `JOIN`.
     */
    fn try_parse_join_operator(&mut self) -> Result<Option<JoinOperator>> {
        let natural = self.check_kw(Keyword::Natural);
        let base = if natural { 1 } else { 0 };
        let head = self.kw_at(base);
        let next1 = self.kw_at(base + 1);
        let next2 = self.kw_at(base + 2);
        let kind = match head {
            Some(Keyword::Join) => JoinKind::Inner,
            Some(Keyword::Inner) if next1 == Some(Keyword::Array) && !natural => return Ok(None),
            Some(Keyword::Inner) if next1 == Some(Keyword::Asof) && !natural => JoinKind::Asof,
            Some(Keyword::Inner) => JoinKind::Inner,
            Some(Keyword::Asof) if !natural => match next1 {
                Some(Keyword::Left) => JoinKind::AsofLeft,
                Some(Keyword::Inner | Keyword::Join) => JoinKind::Asof,
                _ => JoinKind::Asof,
            },
            Some(Keyword::Left) if next1 == Some(Keyword::Array) && !natural => return Ok(None),
            Some(Keyword::Left) if next1 == Some(Keyword::Semi) && !natural => JoinKind::Semi,
            Some(Keyword::Left) if next1 == Some(Keyword::Anti) && !natural => JoinKind::Anti,
            Some(Keyword::Left)
                if (next1 == Some(Keyword::Asof)
                    || (next1 == Some(Keyword::Outer) && next2 == Some(Keyword::Asof)))
                    && !natural =>
            {
                JoinKind::AsofLeft
            }
            Some(Keyword::Left) => JoinKind::Left,
            Some(Keyword::Right) if next1 == Some(Keyword::Semi) && !natural => JoinKind::RightSemi,
            Some(Keyword::Right) if next1 == Some(Keyword::Anti) && !natural => JoinKind::RightAnti,
            Some(Keyword::Right) => JoinKind::Right,
            Some(Keyword::Full) => JoinKind::Full,
            Some(Keyword::Cross) if !natural => JoinKind::Cross,
            Some(Keyword::Semi) if !natural => JoinKind::Semi,
            Some(Keyword::Anti) if !natural => JoinKind::Anti,
            _ => return Ok(None),
        };
        if natural {
            self.bump();
        }
        // Consume the operator words, then the mandatory JOIN keyword.
        match kind {
            JoinKind::Inner if self.check_kw(Keyword::Join) => {} // bare JOIN
            JoinKind::Inner => {
                self.expect_kw(Keyword::Inner)?;
            }
            JoinKind::Left | JoinKind::Right | JoinKind::Full => {
                self.bump(); // LEFT / RIGHT / FULL
                self.eat_kw(Keyword::Outer);
            }
            JoinKind::Cross => {
                self.bump(); // CROSS
            }
            JoinKind::Semi | JoinKind::Anti => {
                if self.eat_kw(Keyword::Left) {
                    self.bump(); // SEMI / ANTI
                } else {
                    self.bump(); // SEMI / ANTI without LEFT
                }
            }
            JoinKind::RightSemi | JoinKind::RightAnti => {
                self.expect_kw(Keyword::Right)?;
                self.bump(); // SEMI / ANTI
            }
            JoinKind::Asof => {
                if self.eat_kw(Keyword::Asof) {
                    self.eat_kw(Keyword::Inner);
                } else {
                    self.expect_kw(Keyword::Inner)?;
                    self.expect_kw(Keyword::Asof)?;
                }
            }
            JoinKind::AsofLeft => {
                if self.eat_kw(Keyword::Asof) {
                    self.expect_kw(Keyword::Left)?;
                    self.eat_kw(Keyword::Outer);
                } else {
                    self.expect_kw(Keyword::Left)?;
                    self.eat_kw(Keyword::Outer);
                    self.expect_kw(Keyword::Asof)?;
                }
            }
            JoinKind::Comma => unreachable!("comma joins are handled separately"),
        }
        self.expect_kw(Keyword::Join)?;
        Ok(Some(JoinOperator { natural, kind }))
    }

    /**
     * Parse one `[INNER | LEFT] ARRAY JOIN expr [[AS] alias], ...` clause if present.
     */
    fn try_parse_array_join(&mut self) -> Result<Option<ArrayJoin>> {
        let left = if self.check_kw(Keyword::Left)
            && self.kw_at(1) == Some(Keyword::Array)
            && self.kw_at(2) == Some(Keyword::Join)
        {
            self.bump(); // LEFT
            self.bump(); // ARRAY
            self.bump(); // JOIN
            true
        } else if self.check_kw(Keyword::Inner)
            && self.kw_at(1) == Some(Keyword::Array)
            && self.kw_at(2) == Some(Keyword::Join)
        {
            self.bump(); // INNER
            self.bump(); // ARRAY
            self.bump(); // JOIN
            false
        } else if self.check_kw(Keyword::Array) && self.kw_at(1) == Some(Keyword::Join) {
            self.bump(); // ARRAY
            self.bump(); // JOIN
            false
        } else {
            return Ok(None);
        };
        let mut items = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let alias = self.parse_opt_alias(false)?;
            items.push(ArrayJoinItem { expr, alias });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(Some(ArrayJoin { left, items }))
    }

    /**
     * An optional `ON expr` or `USING (col, ...)` after a joined source.
     *
     * # Errors
     *
     * Returns a parse error when the expression or the
     * column list is malformed.
     */
    fn parse_opt_join_constraint(&mut self) -> Result<Option<JoinConstraint>> {
        if self.eat_kw(Keyword::On) {
            Ok(Some(JoinConstraint::On(self.parse_expr()?)))
        } else if self.eat_kw(Keyword::Using) {
            Ok(Some(JoinConstraint::Using(self.parse_paren_name_list()?)))
        } else {
            Ok(None)
        }
    }

    /**
     * One FROM source. A parenthesized join clause recurses back into
     * `parse_from` here, so this is the join-nesting recursion head and guards
     * depth (see `MAX_PARSE_DEPTH`).
     *
     * # Errors
     *
     * Returns `SQL_LIMIT_EXCEEDED` when the nesting limit is hit, and a syntax error
     * when the source is malformed.
     */
    pub(crate) fn parse_table_or_subquery(&mut self) -> Result<TableOrSubquery> {
        self.enter()?;
        let r = self.parse_table_or_subquery_inner();
        self.leave();
        r
    }

    /**
     * The body of [`Parser::parse_table_or_subquery`], run inside its depth guard: a
     * parenthesized subquery or join, a table-valued function call, or a table.
     *
     * # Errors
     *
     * Returns a parse error for a missing `)`, a bad name,
     * or a malformed subquery, join, argument, alias, or index hint.
     */
    fn parse_table_or_subquery_inner(&mut self) -> Result<TableOrSubquery> {
        let lateral = self.check_kw(Keyword::Lateral)
            && (*self.kind_at(1) == TokenKind::LParen
                || (self.at_ident_offset(1) && *self.kind_at(2) == TokenKind::LParen)
                || (self.at_ident_offset(1)
                    && *self.kind_at(2) == TokenKind::Dot
                    && self.at_ident_offset(3)
                    && *self.kind_at(4) == TokenKind::LParen));
        if lateral {
            self.bump(); // LATERAL
        }
        let mut source = if self.eat(&TokenKind::LParen) {
            if self.eat_kw(Keyword::Explain) {
                if lateral {
                    return self.error("LATERAL cannot precede an EXPLAIN subquery");
                }
                let options = self.parse_explain_options()?;
                let select = self.parse_select()?;
                self.expect(&TokenKind::RParen, "')' after EXPLAIN subquery")?;
                let alias = self.parse_opt_alias(false)?;
                TableOrSubquery::TableFunction {
                    name: QualifiedName {
                        schema: None,
                        name: "viewExplain".to_owned(),
                    },
                    args: vec![TableFunctionArg::Explain {
                        options,
                        select: Box::new(select),
                    }],
                    alias,
                    column_aliases: Vec::new(),
                    lateral: false,
                }
            } else if self.at_select_start() || self.at_query_operand(true) {
                let sel = self.parse_select()?;
                self.expect(&TokenKind::RParen, "')' after subquery")?;
                let alias = self.parse_opt_alias(false)?;
                let column_aliases = if self.check(&TokenKind::LParen) {
                    self.parse_paren_name_list()?
                } else {
                    Vec::new()
                };
                TableOrSubquery::Subquery {
                    select: Box::new(sel),
                    alias,
                    column_aliases,
                    lateral,
                }
            } else {
                if lateral {
                    return self.error("LATERAL must be followed by a subquery or table function");
                }
                let inner = self.parse_from()?;
                self.expect(&TokenKind::RParen, "')' after parenthesized join")?;
                TableOrSubquery::Join(Box::new(inner))
            }
        } else {
            let name = if matches!(self.kind(), TokenKind::Keyword(_))
                && self
                    .tokens
                    .get(self.pos + 1)
                    .is_some_and(|token| matches!(token.kind, TokenKind::LParen))
            {
                let name = self.tokens[self.pos].text(self.src).to_owned();
                self.bump();
                QualifiedName { schema: None, name }
            } else {
                self.parse_qualified_name()?
            };
            if self.eat(&TokenKind::LParen) {
                let (args, _) = self.parse_table_function_args()?;
                self.expect(&TokenKind::RParen, "')' after table-function arguments")?;
                let alias = self.parse_opt_alias(false)?;
                let column_aliases = if alias.is_some() && self.check(&TokenKind::LParen) {
                    self.parse_paren_name_list()?
                } else {
                    Vec::new()
                };
                TableOrSubquery::TableFunction {
                    name,
                    args,
                    alias,
                    column_aliases,
                    lateral,
                }
            } else {
                let mut alias = self.parse_opt_alias(true)?;
                let mut final_ = false;
                let mut sample: Option<SampleClause> = None;
                loop {
                    if !final_ && self.eat_contextual_kw("final") {
                        final_ = true;
                        if alias.is_none() {
                            alias = self.parse_opt_alias(true)?;
                        }
                        continue;
                    }
                    if sample.is_none() && self.eat_kw(Keyword::Sample) {
                        sample = Some(self.parse_sample_clause()?);
                        if alias.is_none() {
                            alias = self.parse_opt_alias(true)?;
                        }
                        continue;
                    }
                    break;
                }
                if self.peek_ident_eq(0, "final") {
                    return self.error("duplicate FINAL modifier");
                }
                if self.check_kw(Keyword::Sample) {
                    return self.error("duplicate SAMPLE clause");
                }
                if self.check_kw(Keyword::Indexed)
                    || (self.check_kw(Keyword::Not) && self.kw_at(1) == Some(Keyword::Indexed))
                {
                    return self.error("unexpected index hint");
                }
                TableOrSubquery::Table {
                    name,
                    alias,
                    sample,
                    final_,
                }
            }
        };

        // Optional chained `PIVOT (...)` / `UNPIVOT (...)` suffixes on any FROM source.
        // Guard chain length with the parse depth counter so pathological chains cannot
        // overflow the native stack when dropped.
        let mut chain_depth = 0usize;
        let chain_res: Result<TableOrSubquery> = (|| {
            loop {
                if self.check_kw(Keyword::Pivot) && *self.kind_at(1) == TokenKind::LParen {
                    self.enter()?;
                    chain_depth += 1;
                    self.bump(); // PIVOT
                    let spec = self.parse_pivot_spec()?;
                    let alias = self.parse_opt_alias(false)?;
                    source = TableOrSubquery::Pivot {
                        source: Box::new(source),
                        spec,
                        alias,
                    };
                } else if self.check_kw(Keyword::Unpivot)
                    && (*self.kind_at(1) == TokenKind::LParen
                        || matches!(self.kw_at(1), Some(Keyword::Include | Keyword::Exclude)))
                {
                    self.enter()?;
                    chain_depth += 1;
                    self.bump(); // UNPIVOT
                    let spec = self.parse_unpivot_spec()?;
                    let alias = self.parse_opt_alias(false)?;
                    source = TableOrSubquery::Unpivot {
                        source: Box::new(source),
                        spec,
                        alias,
                    };
                } else {
                    break;
                }
            }
            Ok(source)
        })();
        for _ in 0..chain_depth {
            self.leave();
        }
        chain_res
    }

    /** Parse `factor [OFFSET offset]` after `SAMPLE`. */
    fn parse_sample_clause(&mut self) -> Result<SampleClause> {
        let factor = self.parse_sample_size()?;
        let offset = if self.eat_kw(Keyword::Offset) {
            Some(self.parse_sample_size()?)
        } else {
            None
        };
        Ok(SampleClause { factor, offset })
    }

    /** Parse one numeric sample value: `0.1`, `1/10`, or `10000`. */
    fn parse_sample_size(&mut self) -> Result<SampleSize> {
        let TokenKind::Number(num) = *self.kind() else {
            return self.error("expected a numeric literal in SAMPLE clause");
        };
        self.bump();
        if self.eat(&TokenKind::Slash) {
            let NumberValue::UInt64(numerator) = num else {
                return self.error("SAMPLE ratio numerator must be a non-negative integer");
            };
            let TokenKind::Number(den) = *self.kind() else {
                return self.error("expected integer denominator after '/' in SAMPLE ratio");
            };
            self.bump();
            let NumberValue::UInt64(denominator) = den else {
                return self.error("SAMPLE ratio denominator must be a positive integer");
            };
            if denominator == 0 {
                return self.error("SAMPLE ratio denominator must be positive");
            }
            return Ok(SampleSize::Ratio(numerator, denominator));
        }
        match num {
            NumberValue::UInt64(n) => Ok(SampleSize::Rows(n)),
            NumberValue::Float64(f) => Ok(SampleSize::Fraction(f)),
            NumberValue::Int64(_) => self.error("SAMPLE value must be a non-negative number"),
        }
    }

    /** Parse `(agg [AS alias], ... FOR col|(c1, c2) IN (v1 [AS a1], ...))` after `PIVOT`. */
    fn parse_pivot_spec(&mut self) -> Result<PivotSpec> {
        self.expect(&TokenKind::LParen, "'(' after PIVOT")?;
        let mut aggregates = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let alias = if self.check_kw(Keyword::For) {
                None
            } else {
                self.parse_opt_alias(false)?
            };
            aggregates.push(PivotAggregate { expr, alias });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect_kw(Keyword::For)?;
        let for_columns = if self.check(&TokenKind::LParen) {
            self.parse_paren_name_list()?
        } else {
            vec![self.parse_ident()?]
        };
        self.expect_kw(Keyword::In)?;
        self.expect(&TokenKind::LParen, "'(' after IN in PIVOT")?;
        let mut values = Vec::new();
        loop {
            let entry_values = if for_columns.len() > 1 {
                self.parse_paren_expr_row()?
            } else {
                vec![self.parse_expr()?]
            };
            let alias = if self.eat_kw(Keyword::As) {
                if let TokenKind::Str(s) = self.kind().clone() {
                    self.bump();
                    Some(s)
                } else {
                    Some(self.parse_ident()?)
                }
            } else if !self.check(&TokenKind::Comma) && !self.check(&TokenKind::RParen) {
                Some(self.parse_ident()?)
            } else {
                None
            };
            values.push(PivotValue {
                values: entry_values,
                alias,
            });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen, "')' after PIVOT IN list")?;
        self.expect(&TokenKind::RParen, "')' after PIVOT")?;
        Ok(PivotSpec {
            aggregates,
            for_columns,
            values,
        })
    }

    /** Parse `[INCLUDE|EXCLUDE NULLS] (val_col|(v1, v2) FOR name_col IN (c1 [AS a1], ...))`. */
    fn parse_unpivot_spec(&mut self) -> Result<UnpivotSpec> {
        let include_nulls = if self.eat_kw(Keyword::Include) {
            self.expect_kw(Keyword::Nulls)?;
            true
        } else if self.eat_kw(Keyword::Exclude) {
            self.expect_kw(Keyword::Nulls)?;
            false
        } else {
            false
        };
        self.expect(&TokenKind::LParen, "'(' after UNPIVOT")?;
        let value_columns = if self.check(&TokenKind::LParen) {
            self.parse_paren_name_list()?
        } else {
            vec![self.parse_ident()?]
        };
        self.expect_kw(Keyword::For)?;
        let name_column = self.parse_ident()?;
        self.expect_kw(Keyword::In)?;
        self.expect(&TokenKind::LParen, "'(' after IN in UNPIVOT")?;
        let mut entries = Vec::new();
        loop {
            let columns = if self.check(&TokenKind::LParen) {
                self.parse_paren_name_list()?
            } else {
                vec![self.parse_ident()?]
            };
            let alias = if self.eat_kw(Keyword::As)
                || (!self.check(&TokenKind::Comma) && !self.check(&TokenKind::RParen))
            {
                if let TokenKind::Str(s) = self.kind().clone() {
                    self.bump();
                    Some(s)
                } else {
                    Some(self.parse_ident()?)
                }
            } else {
                None
            };
            entries.push(UnpivotEntry { columns, alias });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen, "')' after UNPIVOT IN list")?;
        self.expect(&TokenKind::RParen, "')' after UNPIVOT")?;
        Ok(UnpivotSpec {
            include_nulls,
            value_columns,
            name_column,
            entries,
        })
    }

    /**
     * Parse a parenthesized table-function argument list after `(` has been consumed.
     *
     * # Returns
     *
     * The parsed arguments and whether any argument required table-function-only grammar
     * (`SELECT`, `SETTINGS`, `ELSE`, or a nested table function with such arguments).
     */
    pub(crate) fn parse_table_function_args(&mut self) -> Result<(Vec<TableFunctionArg>, bool)> {
        let mut args = Vec::new();
        let mut has_special = false;
        if !self.check(&TokenKind::RParen) {
            loop {
                let (arg, special) = self.parse_table_function_arg()?;
                has_special |= special;
                args.push(arg);
                if self.eat_kw(Keyword::Else) {
                    has_special = true;
                    let query = args.pop().expect("one argument before ELSE");
                    let (fallback, _) = self.parse_table_function_arg()?;
                    args.push(TableFunctionArg::Else {
                        query: Box::new(query),
                        fallback: Box::new(fallback),
                    });
                    break;
                }
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        Ok((args, has_special))
    }

    /**
     * Parse one table-function argument, recognizing unparenthesized queries, `SETTINGS`,
     * and nested table functions whose own arguments use table-function grammar.
     */
    fn parse_table_function_arg(&mut self) -> Result<(TableFunctionArg, bool)> {
        if self.at_select_start() && !self.check_kw(Keyword::Values) {
            return Ok((
                TableFunctionArg::Select(Box::new(self.parse_select()?)),
                true,
            ));
        }
        if self.at_settings_clause() {
            self.bump();
            return Ok((TableFunctionArg::Settings(self.parse_setting_list()?), true));
        }
        if let Some(nested) = self.try_parse_nested_table_function()? {
            return Ok((nested, true));
        }
        Ok((TableFunctionArg::Expr(self.parse_expr()?), false))
    }

    /**
     * Try to parse a nested table-function call whose arguments use table-function grammar
     * (for example `view(SELECT * FROM t)` inside `viewIfPermitted(... ELSE ...)`).
     * Expression-only calls and scalar syntax (`CAST(...)`, `abs(-1) + 2`) backtrack so
     * [`Self::parse_expr`] handles them unchanged.
     */
    fn try_parse_nested_table_function(&mut self) -> Result<Option<TableFunctionArg>> {
        let cp = self.checkpoint();
        let name = if matches!(self.kind(), TokenKind::Keyword(_) | TokenKind::Ident)
            && self
                .tokens
                .get(self.pos + 1)
                .is_some_and(|token| matches!(token.kind, TokenKind::LParen))
        {
            let name = self.tokens[self.pos].text(self.src).to_owned();
            self.bump();
            QualifiedName { schema: None, name }
        } else {
            return Ok(None);
        };
        if !self.eat(&TokenKind::LParen) {
            self.restore(cp);
            return Ok(None);
        }
        self.enter()?;
        let parsed = self.parse_table_function_args();
        self.leave();
        let (args, has_special) = match parsed {
            Ok(result) => result,
            Err(err) if err.error_code() == ErrorCode::SqlLimitExceeded => return Err(err),
            Err(_) => {
                self.restore(cp);
                return Ok(None);
            }
        };
        if !has_special
            || !self.eat(&TokenKind::RParen)
            || !(self.check(&TokenKind::Comma)
                || self.check(&TokenKind::RParen)
                || self.check_kw(Keyword::Else))
        {
            self.restore(cp);
            return Ok(None);
        }
        Ok(Some(TableFunctionArg::TableFunction { name, args }))
    }

    // --- ORDER BY / LIMIT -----------------------------------------------------

    /**
     * A non-empty, comma-separated `ORDER BY` term list.
     *
     * # Errors
     *
     * Returns a parse error when a term is malformed.
     */
    pub(crate) fn parse_ordering_terms(&mut self) -> Result<Vec<OrderingTerm>> {
        self.parse_ordering_terms_inner(false)
    }

    fn parse_ordering_terms_inner(&mut self, allow_fill: bool) -> Result<Vec<OrderingTerm>> {
        let mut terms = vec![self.parse_ordering_term(allow_fill)?];
        while self.eat(&TokenKind::Comma) {
            terms.push(self.parse_ordering_term(allow_fill)?);
        }
        Ok(terms)
    }

    /**
     * One ordering term:
     * `expr [ASC|DESC] [NULLS FIRST|LAST] [COLLATE 'locale'] [WITH FILL [FROM ...] [TO ...] [STEP ...] [STALENESS ...]]`.
     * The locale comes after direction/nulls; `WITH FILL` is accepted only on `SELECT` `ORDER BY`.
     *
     * The locale is checked here, but an unknown one is reported only once the whole
     * statement has parsed (see `Parser::collation_error`).
     *
     * # Errors
     *
     * Returns a parse error when the expression is malformed, a `COLLATE` is not
     * followed by a string, or a `WITH FILL` clause repeats a sub-clause.
     */
    fn parse_ordering_term(&mut self, allow_fill: bool) -> Result<OrderingTerm> {
        let expr = self.parse_expr()?;
        let order = if self.eat_kw(Keyword::Asc) {
            Some(SortOrder::Asc)
        } else if self.eat_kw(Keyword::Desc) {
            Some(SortOrder::Desc)
        } else {
            None
        };
        let nulls = if self.eat_kw2(Keyword::Nulls, Keyword::First) {
            Some(NullsOrder::First)
        } else if self.eat_kw2(Keyword::Nulls, Keyword::Last) {
            Some(NullsOrder::Last)
        } else {
            None
        };
        let locale = if self.eat_kw(Keyword::Collate) {
            let TokenKind::Str(name) = self.kind() else {
                return self.error("expected a collation locale string after COLLATE");
            };
            let name = name.clone();
            self.bump();
            if let Err(e) = coordinator_collation::check_name(&name) {
                self.collation_error.get_or_insert(e);
            }
            Some(name)
        } else {
            None
        };
        let with_fill = if allow_fill && self.eat_kw2(Keyword::With, Keyword::Fill) {
            let mut from = None;
            let mut to = None;
            let mut step = None;
            let mut staleness = None;
            loop {
                if self.eat_kw(Keyword::From) {
                    if from.is_some() {
                        return self.error("duplicate FROM in WITH FILL");
                    }
                    from = Some(self.parse_expr()?);
                } else if self.eat_kw(Keyword::To) {
                    if to.is_some() {
                        return self.error("duplicate TO in WITH FILL");
                    }
                    to = Some(self.parse_expr()?);
                } else if self.eat_kw(Keyword::Step) {
                    if step.is_some() {
                        return self.error("duplicate STEP in WITH FILL");
                    }
                    step = Some(self.parse_expr()?);
                } else if self.eat_kw(Keyword::Staleness) {
                    if staleness.is_some() {
                        return self.error("duplicate STALENESS in WITH FILL");
                    }
                    staleness = Some(self.parse_expr()?);
                } else {
                    break;
                }
            }
            Some(Box::new(WithFill {
                from,
                to,
                step,
                staleness,
            }))
        } else {
            None
        };
        Ok(OrderingTerm {
            expr,
            order,
            nulls,
            locale,
            with_fill,
        })
    }

    /**
     * The count operands after `LIMIT`: `n`, `n OFFSET m`, or the comma form `m, n`.
     * Returns `(limit, offset)`.
     */
    fn parse_limit_counts(&mut self) -> Result<(Expr, Option<Expr>)> {
        let first = self.parse_expr()?;
        if self.eat_kw(Keyword::Offset) {
            let offset = self.parse_expr()?;
            Ok((first, Some(offset)))
        } else if self.eat(&TokenKind::Comma) {
            // `LIMIT offset, limit` — the comma form puts the offset first.
            let limit = self.parse_expr()?;
            Ok((limit, Some(first)))
        } else {
            Ok((first, None))
        }
    }

    /**
     * `( name, name, ... )` — a non-empty, parenthesized identifier list.
     *
     * # Errors
     *
     * Returns a parse error for a missing parenthesis
     * or a non-identifier entry.
     */
    pub(crate) fn parse_paren_name_list(&mut self) -> Result<Vec<String>> {
        self.expect(&TokenKind::LParen, "'('")?;
        let mut names = vec![self.parse_ident()?];
        while self.eat(&TokenKind::Comma) {
            names.push(self.parse_ident()?);
        }
        self.expect(&TokenKind::RParen, "')'")?;
        Ok(names)
    }
}
