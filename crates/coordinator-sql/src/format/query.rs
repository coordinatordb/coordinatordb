/*!
 * Queries in the engine's text: `WITH`, the set operators, the clauses of a `SELECT`,
 * and the `FROM` join tree (see the module documentation of `format`).
 */

use super::{Writer, quote_identifier};
use crate::ast_ddl::Setting;
use crate::ast_expr::Expr;
use crate::ast_select::{
    CompoundOp, Distinct, JoinConstraint, JoinKind, JoinOperator, JoinTree, Limit, ResultColumn,
    Select, SelectBody, SelectCore, TableFunctionArg, TableOrSubquery,
};
use crate::ast_stmt::{Cte, With};

/** How one operand of a set operator is written. */
enum Operand<'a> {
    /** A single query, written as it is. */
    Plain(&'a Select),
    /** A core of the compound itself, written as it is. */
    Core(&'a SelectCore),
    /** A query of several operands in parentheses, always written in parentheses. */
    Compound(&'a Select),
}

/**
 * The query inside the parentheses of `select` with redundant parentheses removed:
 * `((q))` is `q`, as the engine's parser reads it.
 */
fn unwrap_parens(mut select: &Select) -> &Select {
    while select.with.is_none() && select.settings.is_empty() {
        match &select.body {
            SelectBody::Paren(inner) => select = inner,
            _ => break,
        }
    }
    select
}

/**
 * The operands and operators of the compound `body`, left to right. the engine keeps a
 * compound as one flat list (its parser applies the precedence of `INTERSECT` when the
 * query runs), and this AST's tree of the same SQL lists the same operands in order.
 */
fn flatten(body: &SelectBody) -> (Vec<Operand<'_>>, Vec<CompoundOp>) {
    let mut operands = Vec::new();
    let mut ops = Vec::new();
    // An in-order walk with an explicit stack: a long `UNION ALL` chain is as deep as it
    // is wide, and the parser allows 500 operands.
    let mut stack: Vec<(&SelectBody, Option<CompoundOp>)> = vec![(body, None)];
    while let Some((node, op_after)) = stack.pop() {
        match node {
            SelectBody::Compound { op, left, right } => {
                stack.push((right, op_after));
                stack.push((left, Some(*op)));
            }
            SelectBody::Select(core) => {
                operands.push(Operand::Core(core));
                ops.extend(op_after);
            }
            SelectBody::Paren(select) => {
                let inner = unwrap_parens(select);
                let compound = matches!(inner.body, SelectBody::Compound { .. });
                operands.push(if compound {
                    Operand::Compound(inner)
                } else {
                    Operand::Plain(inner)
                });
                ops.extend(op_after);
            }
        }
    }
    (operands, ops)
}

/** The keyword of a set operator. */
fn compound_text(op: CompoundOp) -> &'static str {
    match op {
        CompoundOp::UnionAll => "UNION ALL",
        CompoundOp::UnionDistinct => "UNION DISTINCT",
        // A bare `INTERSECT` / `EXCEPT` parses to the `ALL` operator (the engine's default
        // modes), which is written with its mode, as the engine writes a stored view's
        // query: the text means the same under any `intersect_default_mode`.
        CompoundOp::IntersectAll => "INTERSECT ALL",
        CompoundOp::IntersectDistinct => "INTERSECT DISTINCT",
        CompoundOp::ExceptAll => "EXCEPT ALL",
        CompoundOp::ExceptDistinct => "EXCEPT DISTINCT",
    }
}

/** Whether `op` is an `EXCEPT` operator. */
fn is_except(op: Option<&CompoundOp>) -> bool {
    matches!(op, Some(CompoundOp::ExceptAll | CompoundOp::ExceptDistinct))
}

impl Writer {
    /** Write a whole query: `WITH`, the body, and `SETTINGS`. */
    pub(crate) fn select(&mut self, select: &Select) {
        if let Some(with) = &select.with {
            self.with_clause(with);
            self.clause_break();
        }
        self.body(&select.body);
        if !select.settings.is_empty() {
            self.clause_break();
            self.push("SETTINGS ");
            self.settings(&select.settings);
        }
    }

    /** Write `name = value, ...` of a `SETTINGS` clause, on one line. */
    pub(super) fn settings(&mut self, settings: &[Setting]) {
        for (i, setting) in settings.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.push(&quote_identifier(&setting.name));
            self.push(" = ");
            self.literal(&setting.value);
        }
    }

    /**
     * Write `WITH [RECURSIVE]` and the common table expressions. In the multi-line layout
     * each one starts a line one level deeper, and its query is a block below its name.
     */
    fn with_clause(&mut self, with: &With) {
        self.push(if with.recursive {
            "WITH RECURSIVE"
        } else {
            "WITH"
        });
        if self.multiline() {
            self.indent += 1;
            for (i, cte) in with.ctes.iter().enumerate() {
                if i > 0 {
                    self.push(",");
                }
                self.newline();
                self.cte_head(cte);
                self.newline();
                self.subquery_block(&cte.select);
            }
            self.indent -= 1;
        } else {
            for (i, cte) in with.ctes.iter().enumerate() {
                self.push(if i == 0 { " " } else { ", " });
                self.cte_head(cte);
                self.push(" ");
                self.subquery_block(&cte.select);
            }
        }
    }

    /** Write `name[(columns)] AS [[NOT] REALIZED]` of a common table expression. */
    fn cte_head(&mut self, cte: &Cte) {
        self.push(&quote_identifier(&cte.name));
        if let Some(columns) = &cte.columns {
            self.push("(");
            self.names(columns);
            self.push(")");
        }
        self.push(" AS");
        match cte.materialized {
            Some(true) => self.push(" REALIZED"),
            Some(false) => self.push(" NOT REALIZED"),
            None => {}
        }
    }

    /** Write identifiers separated by `, `. */
    pub(super) fn names(&mut self, names: &[String]) {
        for (i, name) in names.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.push(&quote_identifier(name));
        }
    }

    /**
     * Write a query body. Each operand of a set operator starts a line in the
     * multi-line layout; an operand of several operands is in parentheses, and so is
     * every operand next to an `EXCEPT`, which the engine parenthesizes so that
     * `SELECT * EXCEPT ...` cannot read as the asterisk's column list.
     */
    fn body(&mut self, body: &SelectBody) {
        let (operands, ops) = flatten(body);
        for (i, operand) in operands.iter().enumerate() {
            if i > 0 {
                self.clause_break();
                self.push(compound_text(ops[i - 1]));
                self.clause_break();
            }
            let next_to_except =
                is_except(i.checked_sub(1).and_then(|j| ops.get(j))) || is_except(ops.get(i));
            match operand {
                Operand::Compound(select) => self.subquery_block(select),
                Operand::Plain(select) if next_to_except => self.subquery_block(select),
                Operand::Plain(select) => self.select(select),
                Operand::Core(core) if next_to_except => self.block(|w| w.core(core)),
                Operand::Core(core) => self.core(core),
            }
        }
    }

    /** Write one `SELECT` or `VALUES` core with its clauses. */
    fn core(&mut self, core: &SelectCore) {
        match core {
            SelectCore::Query {
                distinct,
                columns,
                from,
                where_clause,
                group_by,
                having,
                windows,
                order_by,
                limit,
            } => {
                self.push(if *distinct == Distinct::Distinct {
                    "SELECT DISTINCT"
                } else {
                    "SELECT"
                });
                self.list(columns, |w, column| w.result_column(column));
                if let Some(from) = from {
                    self.clause_break();
                    self.push("FROM");
                    self.join_tree(from);
                }
                if let Some(cond) = where_clause {
                    self.clause_break();
                    self.push("WHERE ");
                    self.expr(cond, false);
                }
                if !group_by.is_empty() {
                    self.clause_break();
                    self.push("GROUP BY");
                    self.list(group_by, |w, e: &Expr| w.expr(e, false));
                }
                if let Some(cond) = having {
                    self.clause_break();
                    self.push("HAVING ");
                    self.expr(cond, false);
                }
                if !windows.is_empty() {
                    self.clause_break();
                    self.push("WINDOW");
                    self.list(windows, |w, (name, spec)| {
                        w.push(&quote_identifier(name));
                        w.push(" AS ");
                        w.window_spec(spec);
                    });
                }
                self.order_and_limit(order_by, limit.as_deref());
            }
            SelectCore::Values {
                rows,
                order_by,
                limit,
            } => {
                self.push("VALUES ");
                for (i, row) in rows.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.push("(");
                    let refs: Vec<&Expr> = row.iter().collect();
                    self.args(&refs);
                    self.push(")");
                }
                self.order_and_limit(order_by, limit.as_deref());
            }
        }
    }

    /** Write `ORDER BY` and `LIMIT` of a core: `LIMIT n`, `LIMIT m, n`, or `OFFSET m`. */
    fn order_and_limit(
        &mut self,
        order_by: &[crate::ast_select::OrderingTerm],
        limit: Option<&Limit>,
    ) {
        if !order_by.is_empty() {
            self.clause_break();
            self.push("ORDER BY");
            self.list(order_by, |w, term| w.ordering_term(term));
        }
        if let Some(limit) = limit {
            self.clause_break();
            match (&limit.limit, &limit.offset) {
                (Some(n), Some(m)) => {
                    self.push("LIMIT ");
                    self.expr(m, false);
                    self.push(", ");
                    self.expr(n, false);
                }
                (Some(n), None) => {
                    self.push("LIMIT ");
                    self.expr(n, false);
                }
                (None, Some(m)) => {
                    self.push("OFFSET ");
                    self.expr(m, false);
                }
                (None, None) => {}
            }
        }
    }

    /** Write one result column: `expr [AS alias]`, `*`, or `t.*`. */
    fn result_column(&mut self, column: &ResultColumn) {
        match column {
            ResultColumn::Expr { expr, alias } => {
                self.expr(expr, false);
                self.alias(alias.as_deref());
            }
            ResultColumn::Star => self.push("*"),
            ResultColumn::TableStar(table) => {
                self.push(&quote_identifier(table));
                self.push(".*");
            }
        }
    }

    /** Write ` AS alias` when there is an alias. */
    fn alias(&mut self, alias: Option<&str>) {
        if let Some(alias) = alias {
            self.push(" AS ");
            self.push(&quote_identifier(alias));
        }
    }

    /**
     * Write the join tree of a `FROM` after the keyword: the first source, then each
     * join on a line of its own in the multi-line layout (a comma join stays on the
     * line: `t1, t2`).
     */
    fn join_tree(&mut self, tree: &JoinTree) {
        // The left spine, iteratively: a comma list of many tables is as deep as it is
        // wide.
        let mut joins: Vec<(&JoinOperator, &TableOrSubquery, Option<&JoinConstraint>)> = Vec::new();
        let mut cur = tree;
        let first = loop {
            match cur {
                JoinTree::Table(source) => break source,
                JoinTree::Join {
                    left,
                    op,
                    right,
                    constraint,
                } => {
                    joins.push((op, right, constraint.as_ref()));
                    cur = left;
                }
            }
        };
        self.source(first);
        for (op, right, constraint) in joins.into_iter().rev() {
            if op.kind == JoinKind::Comma {
                self.push(",");
            } else {
                self.clause_break();
                if op.natural {
                    self.push("NATURAL ");
                }
                self.push(match op.kind {
                    JoinKind::Inner | JoinKind::Comma => "INNER JOIN",
                    JoinKind::Left => "LEFT JOIN",
                    JoinKind::Right => "RIGHT JOIN",
                    JoinKind::Full => "FULL OUTER JOIN",
                    JoinKind::Cross => "CROSS JOIN",
                    JoinKind::Semi => "SEMI JOIN",
                    JoinKind::Anti => "ANTI JOIN",
                });
            }
            self.source(right);
            match constraint {
                Some(JoinConstraint::On(cond)) => {
                    self.push(" ON ");
                    self.expr(cond, false);
                }
                Some(JoinConstraint::Using(columns)) => {
                    self.push(" USING (");
                    self.names(columns);
                    self.push(")");
                }
                None => {}
            }
        }
    }

    /**
     * Write one source of a `FROM`, after a space, or after a line break when it is a
     * block in the multi-line layout. A parenthesized join is the query `SELECT * FROM`
     * the join, as the engine's parser reads it.
     */
    fn source(&mut self, source: &TableOrSubquery) {
        match source {
            TableOrSubquery::Table { name, alias } => {
                self.push(" ");
                self.qualified(name.schema.as_deref(), &name.name);
                self.alias(alias.as_deref());
            }
            TableOrSubquery::Subquery {
                select,
                alias,
                column_aliases,
            } => {
                self.clause_break();
                self.subquery_block(select);
                self.alias(alias.as_deref());
                if !column_aliases.is_empty() {
                    self.push("(");
                    for (index, name) in column_aliases.iter().enumerate() {
                        if index != 0 {
                            self.push(", ");
                        }
                        self.push(&quote_identifier(name));
                    }
                    self.push(")");
                }
            }
            TableOrSubquery::TableFunction { name, args, alias } => {
                self.push(" ");
                self.qualified(name.schema.as_deref(), &name.name);
                self.push("(");
                for (index, arg) in args.iter().enumerate() {
                    if index != 0 {
                        self.push(", ");
                    }
                    self.table_function_arg(arg);
                }
                self.push(")");
                self.alias(alias.as_deref());
            }
            TableOrSubquery::Join(tree) => {
                self.clause_break();
                self.block(|w| {
                    w.push("SELECT *");
                    w.clause_break();
                    w.push("FROM");
                    w.join_tree(tree);
                });
            }
        }
    }

    fn table_function_arg(&mut self, arg: &TableFunctionArg) {
        match arg {
            TableFunctionArg::Expr(expr) => self.expr(expr, false),
            TableFunctionArg::Select(select) => self.select(select),
            TableFunctionArg::Explain(select) => {
                self.push("EXPLAIN ");
                self.select(select);
            }
            TableFunctionArg::Settings(settings) => {
                self.push("SETTINGS ");
                self.settings(settings);
            }
            TableFunctionArg::TableFunction { name, args } => {
                self.qualified(name.schema.as_deref(), &name.name);
                self.push("(");
                for (index, arg) in args.iter().enumerate() {
                    if index != 0 {
                        self.push(", ");
                    }
                    self.table_function_arg(arg);
                }
                self.push(")");
            }
            TableFunctionArg::Else { query, fallback } => {
                self.table_function_arg(query);
                self.push(" ELSE ");
                self.table_function_arg(fallback);
            }
        }
    }
}
