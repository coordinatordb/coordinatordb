/*!
 * Query grammar: SELECT, common-table expressions, joins, compounds, sorting, and
 * limits. Expressions are delegated to the shared Pratt parser.
 */

use crate::ast_expr::{Expr, WindowSpec};
use crate::ast_select::{
    CompoundOp, Distinct, FromClause, JoinConstraint, JoinKind, JoinOperator, JoinTree, Limit,
    NullsOrder, OrderingTerm, ResultColumn, Select, SelectBody, SelectCore, SortOrder,
    TableFunctionArg, TableOrSubquery,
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
            let (order_by, limit) = self.parse_order_by_limit()?;
            return Ok(SelectCore::Values {
                rows,
                order_by,
                limit,
            });
        }
        self.expect_kw(Keyword::Select)?;
        let distinct = if self.eat_kw(Keyword::Distinct) {
            Distinct::Distinct
        } else {
            self.eat_kw(Keyword::All);
            Distinct::All
        };
        let columns = self.parse_result_columns()?;
        let from = if self.eat_kw(Keyword::From) {
            Some(self.parse_from()?)
        } else {
            None
        };
        let where_clause = if self.eat_kw(Keyword::Where) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let group_by = if self.eat_kw2(Keyword::Group, Keyword::By) {
            let mut v = vec![self.parse_expr()?];
            while self.eat(&TokenKind::Comma) {
                v.push(self.parse_expr()?);
            }
            v
        } else {
            Vec::new()
        };
        let having = if self.eat_kw(Keyword::Having) {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let windows = if self.eat_kw(Keyword::Window) {
            self.parse_window_defs()?
        } else {
            Vec::new()
        };
        let (order_by, limit) = self.parse_order_by_limit()?;
        Ok(SelectCore::Query {
            distinct,
            columns,
            from,
            where_clause,
            group_by,
            having,
            windows,
            order_by,
            limit,
        })
    }

    /**
     * The optional `ORDER BY` and `LIMIT` (or a bare `OFFSET`) that end a select core.
     *
     * # Returns
     *
     * The ordering terms (empty without `ORDER BY`) and the `LIMIT` clause, if any.
     *
     * # Errors
     *
     * Returns a parse error for a malformed ordering term or `LIMIT` clause.
     */
    fn parse_order_by_limit(&mut self) -> Result<(Vec<OrderingTerm>, Option<Box<Limit>>)> {
        let order_by = if self.eat_kw2(Keyword::Order, Keyword::By) {
            self.parse_ordering_terms()?
        } else {
            Vec::new()
        };
        let limit = if self.eat_kw(Keyword::Limit) {
            Some(Box::new(self.parse_limit()?))
        } else if self.eat_kw(Keyword::Offset) {
            Some(Box::new(Limit {
                limit: None,
                offset: Some(self.parse_expr()?),
            }))
        } else {
            None
        };
        Ok((order_by, limit))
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
     * One result column: `*`, `table.*`, or `expr [[AS] alias]`.
     *
     * # Errors
     *
     * Returns a parse error when the expression or alias is
     * malformed.
     */
    fn parse_result_column(&mut self) -> Result<ResultColumn> {
        if self.eat(&TokenKind::Star) {
            return Ok(ResultColumn::Star);
        }
        // `table.*`
        if self.at_ident()
            && *self.kind_at(1) == TokenKind::Dot
            && *self.kind_at(2) == TokenKind::Star
        {
            let table = self.parse_ident()?;
            self.bump(); // '.'
            self.bump(); // '*'
            return Ok(ResultColumn::TableStar(table));
        }
        let expr = self.parse_expr()?;
        let alias = self.parse_opt_alias(false)?;
        Ok(ResultColumn::Expr { expr, alias })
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
        if self.at_settings_clause() || self.at_ident_eq("format") {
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
        let head = self.kw_at(if natural { 1 } else { 0 });
        let kind = match head {
            Some(Keyword::Join) => JoinKind::Inner,
            Some(Keyword::Inner) => JoinKind::Inner,
            Some(Keyword::Left)
                if self.kw_at(if natural { 2 } else { 1 }) == Some(Keyword::Semi) && !natural =>
            {
                JoinKind::Semi
            }
            Some(Keyword::Left)
                if self.kw_at(if natural { 2 } else { 1 }) == Some(Keyword::Anti) && !natural =>
            {
                JoinKind::Anti
            }
            Some(Keyword::Left) => JoinKind::Left,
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
            JoinKind::Comma => unreachable!("comma joins are handled separately"),
        }
        self.expect_kw(Keyword::Join)?;
        Ok(Some(JoinOperator { natural, kind }))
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
    fn parse_table_or_subquery(&mut self) -> Result<TableOrSubquery> {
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
        if self.eat(&TokenKind::LParen) {
            if self.eat_kw(Keyword::Explain) {
                let select = self.parse_select()?;
                self.expect(&TokenKind::RParen, "')' after EXPLAIN subquery")?;
                let alias = self.parse_opt_alias(false)?;
                return Ok(TableOrSubquery::TableFunction {
                    name: QualifiedName {
                        schema: None,
                        name: "viewExplain".to_owned(),
                    },
                    args: vec![TableFunctionArg::Explain(Box::new(select))],
                    alias,
                });
            }
            if self.at_select_start() || self.at_query_operand(true) {
                let sel = self.parse_select()?;
                self.expect(&TokenKind::RParen, "')' after subquery")?;
                let alias = self.parse_opt_alias(false)?;
                let column_aliases = if self.check(&TokenKind::LParen) {
                    self.parse_paren_name_list()?
                } else {
                    Vec::new()
                };
                return Ok(TableOrSubquery::Subquery {
                    select: Box::new(sel),
                    alias,
                    column_aliases,
                });
            }
            let inner = self.parse_from()?;
            self.expect(&TokenKind::RParen, "')' after parenthesized join")?;
            return Ok(TableOrSubquery::Join(Box::new(inner)));
        }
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
            return Ok(TableOrSubquery::TableFunction { name, args, alias });
        }
        let alias = self.parse_opt_alias(true)?;
        if self.check_kw(Keyword::Indexed)
            || (self.check_kw(Keyword::Not) && self.kw_at(1) == Some(Keyword::Indexed))
        {
            return self.error("unexpected index hint");
        }
        Ok(TableOrSubquery::Table { name, alias })
    }

    /**
     * Parse a parenthesized table-function argument list after `(` has been consumed.
     *
     * # Returns
     *
     * The parsed arguments and whether any argument required table-function-only grammar
     * (`SELECT`, `SETTINGS`, `ELSE`, or a nested table function with such arguments).
     */
    fn parse_table_function_args(&mut self) -> Result<(Vec<TableFunctionArg>, bool)> {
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
        let start = self.pos;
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
            self.pos = start;
            return Ok(None);
        }
        let Ok((args, has_special)) = self.parse_table_function_args() else {
            self.pos = start;
            return Ok(None);
        };
        if !has_special
            || !self.eat(&TokenKind::RParen)
            || !(self.check(&TokenKind::Comma)
                || self.check(&TokenKind::RParen)
                || self.check_kw(Keyword::Else))
        {
            self.pos = start;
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
        let mut terms = vec![self.parse_ordering_term()?];
        while self.eat(&TokenKind::Comma) {
            terms.push(self.parse_ordering_term()?);
        }
        Ok(terms)
    }

    /**
     * One ordering term: `expr [ASC|DESC] [NULLS FIRST|LAST] [COLLATE 'locale']`.
     * The locale comes last; `x COLLATE 'de' DESC` is a syntax error.
     *
     * The locale is checked here, but an unknown one is reported only once the whole
     * statement has parsed (see `Parser::collation_error`).
     *
     * # Errors
     *
     * Returns a parse error when the expression is malformed, or a `COLLATE` is not
     * followed by a string.
     */
    fn parse_ordering_term(&mut self) -> Result<OrderingTerm> {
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
        Ok(OrderingTerm {
            expr,
            order,
            nulls,
            locale,
        })
    }

    /**
     * The operands after `LIMIT`: `n`, `n OFFSET m`, or the comma form `m, n`. As in
     * The engine, `OFFSET` comes after `LIMIT` or alone (`OFFSET m`, read by
     * [`Parser::parse_order_by_limit`]), never before it.
     *
     * # Errors
     *
     * Returns a parse error when an operand is malformed.
     */
    fn parse_limit(&mut self) -> Result<Limit> {
        let first = self.parse_expr()?;
        if self.eat_kw(Keyword::Offset) {
            let offset = self.parse_expr()?;
            Ok(Limit {
                limit: Some(first),
                offset: Some(offset),
            })
        } else if self.eat(&TokenKind::Comma) {
            // `LIMIT offset, limit` — the comma form puts the offset first.
            let limit = self.parse_expr()?;
            Ok(Limit {
                limit: Some(limit),
                offset: Some(first),
            })
        } else {
            Ok(Limit {
                limit: Some(first),
                offset: None,
            })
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
