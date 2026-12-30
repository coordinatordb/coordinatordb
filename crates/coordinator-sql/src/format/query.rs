/*!
 * Queries in the engine's text: `WITH`, the set operators, the clauses of a `SELECT`,
 * and the `FROM` join tree (see the module documentation of `format`).
 */

use super::{Writer, quote_identifier, quote_string};
use crate::ast_ddl::Setting;
use crate::ast_expr::Expr;
use crate::ast_select::{
    CompoundOp, Distinct, GroupingElement, InterpolateClause, InterpolateValue, JoinConstraint,
    JoinKind, JoinOperator, JoinTree, Limit, LimitBy, PivotSpec, ResultColumn, SampleClause,
    SampleSize, Select, SelectBody, SelectCore, StarModifiers, TableFunctionArg, TableOrSubquery,
    UnpivotSpec,
};
use crate::ast_stmt::{Cte, With};

/** How one operand of a set operator is written. */
enum Operand<'a> {
    /** A single query without scoped `WITH` or `SETTINGS`, written without outer parens. */
    Plain(&'a Select),
    /** A core of the compound itself, written as it is. */
    Core(&'a SelectCore),
    /**
     * A parenthesized query whose outer parentheses must be preserved: a nested compound,
     * a query with a scoped `WITH` clause, or a query carrying `SETTINGS`.
     */
    Parenthesized(&'a Select),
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
                let needs_parens = matches!(inner.body, SelectBody::Compound { .. })
                    || inner.with.is_some()
                    || !inner.settings.is_empty();
                operands.push(if needs_parens {
                    Operand::Parenthesized(inner)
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
    pub(super) fn with_clause(&mut self, with: &With) {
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
                Operand::Parenthesized(select) => self.subquery_block(select),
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
            } => {
                match distinct {
                    Distinct::All => self.push("SELECT"),
                    Distinct::Distinct => self.push("SELECT DISTINCT"),
                    Distinct::On(exprs) => {
                        self.push("SELECT DISTINCT ON (");
                        let refs: Vec<&Expr> = exprs.iter().collect();
                        self.args(&refs);
                        self.push(")");
                    }
                }
                self.list(columns, |w, column| w.result_column(column));
                if let Some(from) = from {
                    self.clause_break();
                    self.push("FROM");
                    self.join_tree(from);
                }
                for aj in array_joins {
                    self.clause_break();
                    if aj.left {
                        self.push("LEFT ARRAY JOIN");
                    } else {
                        self.push("ARRAY JOIN");
                    }
                    self.list(&aj.items, |w, item| {
                        w.expr(&item.expr, false);
                        if let Some(alias) = &item.alias {
                            w.push(" AS ");
                            w.push(&quote_identifier(alias));
                        }
                    });
                }
                if let Some(cond) = where_clause {
                    self.clause_break();
                    self.push("WHERE ");
                    self.expr(cond, false);
                }
                if !group_by.is_empty() {
                    self.clause_break();
                    self.push("GROUP BY");
                    self.list(group_by, |w, elem: &GroupingElement| {
                        w.grouping_element(elem)
                    });
                    if group_by_modifiers.with_rollup {
                        self.push(" WITH ROLLUP");
                    }
                    if group_by_modifiers.with_cube {
                        self.push(" WITH CUBE");
                    }
                    if group_by_modifiers.with_totals {
                        self.push(" WITH TOTALS");
                    }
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
                if let Some(cond) = qualify {
                    self.clause_break();
                    self.push("QUALIFY ");
                    self.expr(cond, false);
                }
                self.order_and_limit(
                    order_by,
                    interpolate.as_ref(),
                    limit_by.as_deref(),
                    limit.as_deref(),
                );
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
                self.order_and_limit(order_by, None, None, limit.as_deref());
            }
        }
    }

    /** Write one `GROUP BY` element (`expr`, `()`, `(a, b)`, `ROLLUP(...)`, `CUBE(...)`, `GROUPING SETS (...)`). */
    fn grouping_element(&mut self, elem: &GroupingElement) {
        match elem {
            GroupingElement::Expr(expr) => self.expr(expr, false),
            GroupingElement::Set(exprs) => {
                self.push("(");
                let refs: Vec<&Expr> = exprs.iter().collect();
                self.args(&refs);
                self.push(")");
            }
            GroupingElement::Rollup(items) => {
                self.push("ROLLUP (");
                self.rollup_cube_items(items);
                self.push(")");
            }
            GroupingElement::Cube(items) => {
                self.push("CUBE (");
                self.rollup_cube_items(items);
                self.push(")");
            }
            GroupingElement::GroupingSets(elems) => {
                self.push("GROUPING SETS (");
                for (i, inner) in elems.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.grouping_element(inner);
                }
                self.push(")");
            }
        }
    }

    /** Write comma-separated items inside `ROLLUP (...)` or `CUBE (...)`. */
    fn rollup_cube_items(&mut self, items: &[Vec<Expr>]) {
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            if let [single] = item.as_slice() {
                self.expr(single, false);
            } else {
                self.push("(");
                let refs: Vec<&Expr> = item.iter().collect();
                self.args(&refs);
                self.push(")");
            }
        }
    }

    /** Write `ORDER BY`, optional `INTERPOLATE`, optional `LIMIT BY`, and `LIMIT` / `FETCH` of a core. */
    fn order_and_limit(
        &mut self,
        order_by: &[crate::ast_select::OrderingTerm],
        interpolate: Option<&InterpolateClause>,
        limit_by: Option<&LimitBy>,
        limit: Option<&Limit>,
    ) {
        if !order_by.is_empty() {
            self.clause_break();
            self.push("ORDER BY");
            self.list(order_by, |w, term| w.ordering_term(term));
        }
        if let Some(interp) = interpolate {
            self.clause_break();
            match interp {
                InterpolateClause::All => self.push("INTERPOLATE"),
                InterpolateClause::Columns(items) => {
                    self.push("INTERPOLATE (");
                    for (i, item) in items.iter().enumerate() {
                        if i > 0 {
                            self.push(", ");
                        }
                        self.push(&quote_identifier(&item.column));
                        if let Some(val) = &item.value {
                            self.push(" AS ");
                            match val {
                                InterpolateValue::Locf => self.push("LOCF"),
                                InterpolateValue::Expr(expr) => self.expr(expr, false),
                            }
                        }
                    }
                    self.push(")");
                }
            }
        }
        if let Some(lb) = limit_by {
            self.clause_break();
            self.push("LIMIT ");
            self.expr(&lb.limit, false);
            if let Some(off) = &lb.offset {
                self.push(" OFFSET ");
                self.expr(off, false);
            }
            self.push(" BY ");
            let refs: Vec<&Expr> = lb.by.iter().collect();
            self.args(&refs);
        }
        if let Some(limit) = limit {
            self.clause_break();
            if limit.with_ties {
                if let Some(m) = &limit.offset {
                    self.push("OFFSET ");
                    self.expr(m, false);
                    self.push(" ROWS ");
                }
                if let Some(n) = &limit.limit {
                    self.push("FETCH FIRST ");
                    self.expr(n, false);
                    self.push(" ROWS WITH TIES");
                }
            } else {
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
    }

    /** Write one result column: `expr [AS alias]`, `* [EXCLUDE/REPLACE]`, or `t.* [EXCLUDE/REPLACE]`. */
    pub(super) fn result_column(&mut self, column: &ResultColumn) {
        match column {
            ResultColumn::Expr { expr, alias } => {
                self.expr(expr, false);
                self.alias(alias.as_deref());
            }
            ResultColumn::Star(modifiers) => {
                self.push("*");
                self.star_modifiers(modifiers);
            }
            ResultColumn::TableStar(table, modifiers) => {
                self.push(&quote_identifier(table));
                self.push(".*");
                self.star_modifiers(modifiers);
            }
        }
    }

    /** Write optional `EXCLUDE (...)` and `REPLACE (...)` modifiers after `*` or `t.*`. */
    fn star_modifiers(&mut self, modifiers: &StarModifiers) {
        if !modifiers.exclude.is_empty() {
            self.push(" EXCLUDE (");
            self.names(&modifiers.exclude);
            self.push(")");
        }
        if !modifiers.replace.is_empty() {
            self.push(" REPLACE (");
            for (i, (expr, col)) in modifiers.replace.iter().enumerate() {
                if i > 0 {
                    self.push(", ");
                }
                self.expr(expr, false);
                self.push(" AS ");
                self.push(&quote_identifier(col));
            }
            self.push(")");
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
    pub(super) fn join_tree(&mut self, tree: &JoinTree) {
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
                    JoinKind::RightSemi => "RIGHT SEMI JOIN",
                    JoinKind::RightAnti => "RIGHT ANTI JOIN",
                    JoinKind::Asof => "ASOF JOIN",
                    JoinKind::AsofLeft => "ASOF LEFT JOIN",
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
    pub(super) fn source(&mut self, source: &TableOrSubquery) {
        match source {
            TableOrSubquery::Table {
                name,
                alias,
                sample,
                final_,
            } => {
                self.push(" ");
                self.qualified(name.schema.as_deref(), &name.name);
                if *final_ {
                    self.push(" FINAL");
                }
                self.alias(alias.as_deref());
                if let Some(sample) = sample {
                    self.sample_clause(sample);
                }
            }
            TableOrSubquery::Pivot {
                source,
                spec,
                alias,
            } => {
                self.source(source);
                self.pivot_spec(spec);
                self.alias(alias.as_deref());
            }
            TableOrSubquery::Unpivot {
                source,
                spec,
                alias,
            } => {
                self.source(source);
                self.unpivot_spec(spec);
                self.alias(alias.as_deref());
            }
            TableOrSubquery::Subquery {
                select,
                alias,
                column_aliases,
                lateral,
            } => {
                self.clause_break();
                if *lateral {
                    self.push("LATERAL ");
                }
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
            TableOrSubquery::TableFunction {
                name,
                args,
                alias,
                column_aliases,
                lateral,
            } => {
                self.push(" ");
                if *lateral {
                    self.push("LATERAL ");
                }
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
                if !column_aliases.is_empty() {
                    self.push("(");
                    for (index, col) in column_aliases.iter().enumerate() {
                        if index != 0 {
                            self.push(", ");
                        }
                        self.push(&quote_identifier(col));
                    }
                    self.push(")");
                }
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

    /** Write ` SAMPLE k [OFFSET m]`. */
    fn sample_clause(&mut self, sample: &SampleClause) {
        self.push(" SAMPLE ");
        self.sample_size(&sample.factor);
        if let Some(offset) = &sample.offset {
            self.push(" OFFSET ");
            self.sample_size(offset);
        }
    }

    /** Write one sample size (`0.1`, `1/10`, or `10000`). */
    fn sample_size(&mut self, size: &SampleSize) {
        match size {
            SampleSize::Fraction(f) => {
                let mut s = format!("{f}");
                if !s.contains('.') && !s.contains('e') && !s.contains('E') {
                    s.push_str(".0");
                }
                self.push(&s);
            }
            SampleSize::Ratio(num, den) => {
                self.push(&format!("{num}/{den}"));
            }
            SampleSize::Rows(n) => {
                self.push(&n.to_string());
            }
        }
    }

    /** Write ` PIVOT (...)`. */
    fn pivot_spec(&mut self, spec: &PivotSpec) {
        self.push(" PIVOT (");
        for (i, agg) in spec.aggregates.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.expr(&agg.expr, false);
            self.alias(agg.alias.as_deref());
        }
        self.push(" FOR ");
        if spec.for_columns.len() == 1 {
            self.push(&quote_identifier(&spec.for_columns[0]));
        } else {
            self.push("(");
            self.names(&spec.for_columns);
            self.push(")");
        }
        self.push(" IN (");
        for (i, val) in spec.values.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            if val.values.len() == 1 {
                self.expr(&val.values[0], false);
            } else {
                self.push("(");
                let refs: Vec<&Expr> = val.values.iter().collect();
                self.args(&refs);
                self.push(")");
            }
            self.alias(val.alias.as_deref());
        }
        self.push("))");
    }

    /** Write ` UNPIVOT [INCLUDE NULLS] (...)`. */
    fn unpivot_spec(&mut self, spec: &UnpivotSpec) {
        if spec.include_nulls {
            self.push(" UNPIVOT INCLUDE NULLS (");
        } else {
            self.push(" UNPIVOT (");
        }
        if spec.value_columns.len() == 1 {
            self.push(&quote_identifier(&spec.value_columns[0]));
        } else {
            self.push("(");
            self.names(&spec.value_columns);
            self.push(")");
        }
        self.push(" FOR ");
        self.push(&quote_identifier(&spec.name_column));
        self.push(" IN (");
        for (i, entry) in spec.entries.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            if entry.columns.len() == 1 {
                self.push(&quote_identifier(&entry.columns[0]));
            } else {
                self.push("(");
                self.names(&entry.columns);
                self.push(")");
            }
            if let Some(alias) = &entry.alias {
                self.push(" AS ");
                self.push(&quote_string(alias.as_bytes()));
            }
        }
        self.push("))");
    }

    pub(super) fn table_function_arg(&mut self, arg: &TableFunctionArg) {
        match arg {
            TableFunctionArg::Expr(expr) => self.expr(expr, false),
            TableFunctionArg::Select(select) => self.select(select),
            TableFunctionArg::Explain { options, select } => {
                self.explain_prefix(options);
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

#[cfg(test)]
mod tests {
    use crate::{Layout, SelectBody, Statement, format_statement, parse};

    #[test]
    fn compound_operands_with_scoped_cte_keep_parentheses_and_round_trip() {
        for sql in [
            "SELECT 1 UNION ALL (WITH c AS (SELECT 2) SELECT * FROM c)",
            "(WITH c AS (SELECT 1) SELECT * FROM c) UNION ALL SELECT * FROM c",
            "SELECT 1 EXCEPT ALL (WITH c AS (SELECT 2) SELECT * FROM c)",
        ] {
            let ast = parse(sql).unwrap_or_else(|e| panic!("failed to parse {sql}: {e}"));
            for layout in [Layout::OneLine, Layout::MultiLine] {
                let formatted = format_statement(&ast.statements[0], layout)
                    .expect("SELECT statement must format");
                let reparsed = parse(&formatted).unwrap_or_else(|e| {
                    panic!("formatted SQL failed to reparse:\n{formatted}\n{e}")
                });
                let Statement::Select(sel) = &reparsed.statements[0] else {
                    panic!("expected SELECT after reparse");
                };
                assert!(
                    sel.with.is_none(),
                    "scoped CTE must not leak to the outer compound query:\n{formatted}"
                );
                assert!(matches!(sel.body, SelectBody::Compound { .. }));
            }
        }

        // Plain parenthesized selects without WITH/SETTINGS still drop redundant parens.
        let plain = parse("(SELECT 1) UNION ALL (SELECT 2)").unwrap();
        assert_eq!(
            format_statement(&plain.statements[0], Layout::OneLine).unwrap(),
            "SELECT 1 UNION ALL SELECT 2"
        );
    }

    #[test]
    fn compound_operand_with_settings_keeps_parentheses() {
        let mut ast = parse("(SELECT 1) UNION ALL SELECT 2").unwrap();
        let Statement::Select(select) = &mut ast.statements[0] else {
            panic!("expected SELECT");
        };
        let SelectBody::Compound { left, .. } = &mut select.body else {
            panic!("expected compound SELECT");
        };
        let SelectBody::Paren(inner) = left.as_mut() else {
            panic!("expected parenthesized left operand");
        };
        inner.settings.push(crate::Setting {
            name: "max_workers".to_owned(),
            value: crate::Literal::Number(crate::NumberLiteral {
                text: "2".to_owned(),
                value: crate::NumberValue::UInt64(2),
            }),
        });
        assert_eq!(
            format_statement(&ast.statements[0], Layout::OneLine).unwrap(),
            "(SELECT 1 SETTINGS max_workers = 2) UNION ALL SELECT 2"
        );
    }
}
