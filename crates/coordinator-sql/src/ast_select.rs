/*!
 * SELECT statement AST: the query body (single core or a compound tree), result
 * columns, the FROM join tree, ORDER BY / LIMIT, and the VALUES form.
 *
 * `ORDER BY` and `LIMIT` belong to one SELECT (or VALUES): in
 * `a UNION ALL b ORDER BY x LIMIT 2` they sort and cut `b` alone, and an earlier arm
 * may have its own (`SELECT x FROM t ORDER BY x LIMIT 1 UNION ALL ...`). A whole
 * compound is sorted from outside: `SELECT * FROM (a UNION ALL b) ORDER BY x`.
 *
 * The set operators group: `INTERSECT` binds tighter than `UNION` and
 * `EXCEPT`, which share one level and group from left to right, and a parenthesized
 * query is one operand (`(SELECT ... LIMIT 2) UNION ALL SELECT ...`).
 */

use crate::ast_ddl::Setting;
use crate::ast_expr::{Expr, WindowSpec};
use crate::ast_stmt::{ExplainOptions, QualifiedName, With};

/**
 * A complete SELECT statement: an optional `WITH`, the query body (a single core or a
 * compound-operator tree), and, for the query of a `SELECT` statement, its `SETTINGS`.
 * The `WITH` applies to every core of the body; each core has its own `ORDER BY` and
 * `LIMIT`.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct Select {
    /** The leading `WITH` clause, if any. */
    pub with: Option<With>,
    /** The query body: one core or a compound tree. */
    pub body: SelectBody,
    /**
     * The trailing `SETTINGS name = value, ...` of a `SELECT` statement, as the engine
     * writes it: query settings for this statement alone, over the connection's (`SET`).
     * Empty when none is written, and always for a nested query (a subquery, a CTE or
     * view body, the source of an `INSERT`), where the clause is not accepted.
     */
    pub settings: Vec<Setting>,
}

/**
 * The body of a SELECT: a single core, a parenthesized query, or two bodies joined by
 * a set operator. `a UNION ALL b EXCEPT c` nests as `(a UNION ALL b) EXCEPT c`, and
 * `a UNION ALL b INTERSECT c` as `a UNION ALL (b INTERSECT c)`.
 */
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum SelectBody {
    /** A single core with no set operator. */
    Select(SelectCore),
    /**
     * `( select )`: a whole query, with its own `WITH`, as one operand of a set
     * operator, or the whole body (`(SELECT 1)`).
     */
    Paren(Box<Select>),
    /** `left op right`, the operands in the order written. */
    Compound {
        op: CompoundOp,
        left: Box<SelectBody>,
        right: Box<SelectBody>,
    },
}

/**
 * A set operator joining two operands. a bare `EXCEPT` or
 * `INTERSECT` keeps duplicates (`ALL`), and `UNION` must say which it is.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompoundOp {
    /** `UNION ALL`: the left rows, then the right rows. */
    UnionAll,
    /** `UNION DISTINCT`: the first appearance of each row of both sides. */
    UnionDistinct,
    /**
     * `INTERSECT [ALL]`: each left row that matches a right row not matched yet, so a
     * row appears as many times as on the side where it appears less often.
     */
    IntersectAll,
    /** `INTERSECT DISTINCT`: the first appearance of each left row found on the right. */
    IntersectDistinct,
    /**
     * `EXCEPT [ALL]`: the left rows, each right row removing the first left row equal
     * to it that is not removed yet.
     */
    ExceptAll,
    /** `EXCEPT DISTINCT`: the first appearance of each left row not found on the right. */
    ExceptDistinct,
}

impl CompoundOp {
    /** Whether the operator removes duplicate rows (`UNION`/`INTERSECT`/`EXCEPT DISTINCT`). */
    pub fn is_distinct(self) -> bool {
        matches!(
            self,
            CompoundOp::UnionDistinct | CompoundOp::IntersectDistinct | CompoundOp::ExceptDistinct
        )
    }
}

/**
 * A single select core: a `SELECT ...` query or a `VALUES` row list, each with its own
 * `ORDER BY` and `LIMIT`. In a compound, the clauses after the last core are that
 * core's (see the module docs).
 */
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum SelectCore {
    /**
     * `SELECT [DISTINCT [ON (...)]|ALL] columns [FROM] [WHERE] [GROUP BY] [HAVING]
     * [WINDOW] [QUALIFY] [ORDER BY] [LIMIT BY] [LIMIT | FETCH]`.
     */
    Query {
        /** `DISTINCT`, `DISTINCT ON (...)`, or `ALL` (the default). */
        distinct: Distinct,
        /** The result columns; never empty. */
        columns: Vec<ResultColumn>,
        /** The `FROM` join tree; `None` for a FROM-less `SELECT`. */
        from: Option<FromClause>,
        /** Zero or more `[INNER | LEFT] ARRAY JOIN expr [AS alias], ...` clauses. */
        array_joins: Vec<ArrayJoin>,
        /** The `WHERE` filter, if any. */
        where_clause: Option<Expr>,
        /** The `GROUP BY` elements; empty when absent. */
        group_by: Vec<GroupingElement>,
        /** Optional `WITH ROLLUP` / `WITH CUBE` / `WITH TOTALS` modifiers on `GROUP BY`. */
        group_by_modifiers: GroupByModifiers,
        /** The `HAVING` filter, if any. */
        having: Option<Expr>,
        /** Named windows from a `WINDOW name AS (...)` clause. */
        windows: Vec<(String, WindowSpec)>,
        /** Post-window `QUALIFY <expr>` filter, if any. */
        qualify: Option<Expr>,
        /** The `ORDER BY` terms; empty when absent. */
        order_by: Vec<OrderingTerm>,
        /** Optional `INTERPOLATE [ ( col [AS expr | AS LOCF], ... ) ]` after `ORDER BY ... WITH FILL`. */
        interpolate: Option<InterpolateClause>,
        /** Optional `LIMIT n [OFFSET m] BY expr, ...` per-group limit clause. */
        limit_by: Option<Box<LimitBy>>,
        /**
         * The `LIMIT` / `OFFSET` / `FETCH` clause, if any; boxed, as most cores have none
         * and a nested subquery's descent holds several cores on the stack.
         */
        limit: Option<Box<Limit>>,
    },
    /** `VALUES (row), (row), ... [ORDER BY] [LIMIT]`. */
    Values {
        /** The rows, each a list of expressions. */
        rows: Vec<Vec<Expr>>,
        /** The `ORDER BY` terms; empty when absent. */
        order_by: Vec<OrderingTerm>,
        /**
         * The `LIMIT` clause, if any; boxed, as most cores have none and a nested
         * subquery's descent holds several cores on the stack.
         */
        limit: Option<Box<Limit>>,
    },
}

impl SelectCore {
    /** The core's `ORDER BY` terms; empty when it has none. */
    pub fn order_by(&self) -> &[OrderingTerm] {
        match self {
            SelectCore::Query { order_by, .. } | SelectCore::Values { order_by, .. } => order_by,
        }
    }

    /** The core's `LIMIT` clause, if any. */
    pub fn limit(&self) -> Option<&Limit> {
        match self {
            SelectCore::Query { limit, .. } | SelectCore::Values { limit, .. } => limit.as_deref(),
        }
    }
}

/** `ALL` (the default), `DISTINCT`, or `DISTINCT ON (expr, ...)` row duplicate handling. */
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Distinct {
    /** Keep duplicate rows (`ALL`, or no keyword). */
    #[default]
    All,
    /** Drop duplicate rows (`DISTINCT`). */
    Distinct,
    /** Keep the first row for each distinct tuple of expressions (`DISTINCT ON (expr, ...)`). */
    On(Vec<Expr>),
}

/**
 * One element in a `GROUP BY` clause or inside `GROUPING SETS (...)`.
 *
 * Plain `GROUP BY a, b` stores `[Expr(a), Expr(b)]`. Analytical grouping constructs
 * (`GROUPING SETS`, `ROLLUP`, `CUBE`, empty set `()`) preserve their syntax for
 * canonical formatting and expand during planning.
 */
#[derive(Debug, Clone, PartialEq)]
pub enum GroupingElement {
    /** A single grouping expression: `a`. */
    Expr(Expr),
    /** A parenthesized expression set: `()` or `(a, b)`. */
    Set(Vec<Expr>),
    /** `ROLLUP (e1, (e2, e3), ...)`: each entry is a composite list of expressions. */
    Rollup(Vec<Vec<Expr>>),
    /** `CUBE (e1, (e2, e3), ...)`: each entry is a composite list of expressions. */
    Cube(Vec<Vec<Expr>>),
    /** `GROUPING SETS (elem, ...)`: union of nested grouping elements. */
    GroupingSets(Vec<GroupingElement>),
}

impl GroupingElement {
    /** Return the inner expression when this element is a plain single-expression key. */
    pub fn as_plain_expr(&self) -> Option<&Expr> {
        match self {
            GroupingElement::Expr(expr) => Some(expr),
            _ => None,
        }
    }

    /** Visit every expression inside this grouping element in source order. */
    pub fn visit_exprs(&self, f: &mut impl FnMut(&Expr)) {
        match self {
            GroupingElement::Expr(expr) => f(expr),
            GroupingElement::Set(exprs) => {
                for expr in exprs {
                    f(expr);
                }
            }
            GroupingElement::Rollup(items) | GroupingElement::Cube(items) => {
                for item in items {
                    for expr in item {
                        f(expr);
                    }
                }
            }
            GroupingElement::GroupingSets(elems) => {
                for elem in elems {
                    elem.visit_exprs(f);
                }
            }
        }
    }

    /** Visit every expression inside this grouping element mutably in source order. */
    pub fn visit_exprs_mut(&mut self, f: &mut impl FnMut(&mut Expr)) {
        match self {
            GroupingElement::Expr(expr) => f(expr),
            GroupingElement::Set(exprs) => {
                for expr in exprs {
                    f(expr);
                }
            }
            GroupingElement::Rollup(items) | GroupingElement::Cube(items) => {
                for item in items {
                    for expr in item {
                        f(expr);
                    }
                }
            }
            GroupingElement::GroupingSets(elems) => {
                for elem in elems {
                    elem.visit_exprs_mut(f);
                }
            }
        }
    }
}

/** Optional suffix modifiers on `GROUP BY`: `WITH ROLLUP`, `WITH CUBE`, `WITH TOTALS`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GroupByModifiers {
    /** `WITH ROLLUP` suffix modifier. */
    pub with_rollup: bool,
    /** `WITH CUBE` suffix modifier. */
    pub with_cube: bool,
    /** `WITH TOTALS` suffix modifier. */
    pub with_totals: bool,
}

impl GroupByModifiers {
    /** Whether any `WITH ROLLUP` / `WITH CUBE` / `WITH TOTALS` modifier is active. */
    pub fn any(self) -> bool {
        self.with_rollup || self.with_cube || self.with_totals
    }
}

/** Modifiers on `*` or `table.*`: `EXCLUDE (...)` and `REPLACE (...)`. */
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StarModifiers {
    /** Column names removed from the star expansion (`EXCLUDE (c1, c2)` / `EXCLUDE c1`). */
    pub exclude: Vec<String>,
    /** Replacement `(expr, target_column_name)` pairs (`REPLACE (expr AS col, ...)`). */
    pub replace: Vec<(Expr, String)>,
}

impl StarModifiers {
    /** Whether neither `EXCLUDE` nor `REPLACE` was written. */
    pub fn is_empty(&self) -> bool {
        self.exclude.is_empty() && self.replace.is_empty()
    }
}

/** One entry in a SELECT result-column list. */
#[derive(Debug, Clone, PartialEq)]
pub enum ResultColumn {
    /** `expr [[AS] alias]`; an `AS` alias may also be a string literal. */
    Expr { expr: Expr, alias: Option<String> },
    /** `* [EXCLUDE (...)] [REPLACE (...)]` — all columns of all sources, optionally modified. */
    Star(StarModifiers),
    /** `table.* [EXCLUDE (...)] [REPLACE (...)]` — all columns of one source, optionally modified. */
    TableStar(String, StarModifiers),
}

/** The FROM clause is a join tree; see [`JoinTree`]. */
pub type FromClause = JoinTree;

/**
 * A FROM-clause join tree. A leaf is one table/subquery; an interior node joins a
 * subtree to another table/subquery with an operator and optional constraint.
 * Comma-separated tables use [`JoinKind::Comma`].
 */
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum JoinTree {
    /** A single source: the whole FROM clause, or the leftmost leaf of a join. */
    Table(TableOrSubquery),
    /** `left op right [constraint]`, folded left-associatively. */
    Join {
        /** Everything to the left of this operator (the left spine). */
        left: Box<JoinTree>,
        /** The join operator. */
        op: JoinOperator,
        /** The source joined in by this operator. */
        right: TableOrSubquery,
        /** The `ON` / `USING` constraint; `None` for a comma join or when omitted. */
        constraint: Option<JoinConstraint>,
    },
}

/** Numeric value in a `SAMPLE` or `SAMPLE ... OFFSET` clause. */
#[derive(Debug, Clone, PartialEq)]
pub enum SampleSize {
    /** Relative fraction in `(0, 1]` (or `[0, 1)` for `OFFSET`). */
    Fraction(f64),
    /** Exact ratio `numerator / denominator`. */
    Ratio(u64, u64),
    /** Absolute target row count (`SAMPLE 10000`). */
    Rows(u64),
}

/** `SAMPLE factor [OFFSET offset]` clause attached to a `FROM` table source. */
#[derive(Debug, Clone, PartialEq)]
pub struct SampleClause {
    /** Sampling coefficient (fraction, ratio, or target row count). */
    pub factor: SampleSize,
    /** Optional relative offset in `[0, 1)`. */
    pub offset: Option<SampleSize>,
}

/** One aggregate entry inside `PIVOT (agg1 [AS alias1], ... FOR ...)`. */
#[derive(Debug, Clone, PartialEq)]
pub struct PivotAggregate {
    /** Aggregate function expression (e.g. `sum(amount)`). */
    pub expr: Expr,
    /** Optional output suffix alias (`AS total`). */
    pub alias: Option<String>,
}

/** One value (or value tuple) entry inside `PIVOT (... FOR col IN (v1 [AS a1], ...))`. */
#[derive(Debug, Clone, PartialEq)]
pub struct PivotValue {
    /** One constant expression per `FOR` column. */
    pub values: Vec<Expr>,
    /** Optional output column name or prefix alias (`AS q1`). */
    pub alias: Option<String>,
}

/** Specification of a `PIVOT (...)` relational transformation. */
#[derive(Debug, Clone, PartialEq)]
pub struct PivotSpec {
    /** One or more aggregate expressions applied to each pivoted slice. */
    pub aggregates: Vec<PivotAggregate>,
    /** One or more pivot columns named after `FOR`. */
    pub for_columns: Vec<String>,
    /** Explicit pivot values listed in `IN (...)`. */
    pub values: Vec<PivotValue>,
}

/** One entry in `UNPIVOT (... FOR name_col IN (col1 [AS alias1], ...))`. */
#[derive(Debug, Clone, PartialEq)]
pub struct UnpivotEntry {
    /** Source columns mapped to the unpivoted value column(s). */
    pub columns: Vec<String>,
    /** Optional label written to `name_column`; defaults to the column name(s). */
    pub alias: Option<String>,
}

/** Specification of an `UNPIVOT [INCLUDE|EXCLUDE NULLS] (...)` transformation. */
#[derive(Debug, Clone, PartialEq)]
pub struct UnpivotSpec {
    /** Whether rows whose unpivoted value columns are all NULL are retained (`INCLUDE NULLS`). */
    pub include_nulls: bool,
    /** Output value column name(s) (1 for single-column, N for tuple unpivot). */
    pub value_columns: Vec<String>,
    /** Output column name receiving the entry label (`FOR name_col`). */
    pub name_column: String,
    /** Entries listed in `IN (...)`. */
    pub entries: Vec<UnpivotEntry>,
}

/** One source in a FROM clause. */
#[derive(Debug, Clone, PartialEq)]
pub enum TableOrSubquery {
    /** `[schema.]table [[AS] alias] [FINAL] [SAMPLE k [OFFSET m]]`. */
    Table {
        name: QualifiedName,
        alias: Option<String>,
        sample: Option<SampleClause>,
        final_: bool,
    },
    /** `[LATERAL] (select) [[AS] alias]`. */
    Subquery {
        select: Box<Select>,
        alias: Option<String>,
        /** Optional SQL-standard output names: `AS t(c1, c2, ...)`. */
        column_aliases: Vec<String>,
        /** Whether `LATERAL` permits referencing preceding `FROM` items. */
        lateral: bool,
    },
    /** `[LATERAL] [schema.]func(args) [[AS] alias [(c1, c2, ...)]]` — a table-valued function. */
    TableFunction {
        name: QualifiedName,
        args: Vec<TableFunctionArg>,
        alias: Option<String>,
        /** Optional SQL-standard output names: `AS t(c1, c2, ...)`. */
        column_aliases: Vec<String>,
        /** Whether `LATERAL` permits referencing preceding `FROM` items. */
        lateral: bool,
    },
    /** `source PIVOT (...) [[AS] alias]`. */
    Pivot {
        source: Box<TableOrSubquery>,
        spec: PivotSpec,
        alias: Option<String>,
    },
    /** `source UNPIVOT [INCLUDE|EXCLUDE NULLS] (...) [[AS] alias]`. */
    Unpivot {
        source: Box<TableOrSubquery>,
        spec: UnpivotSpec,
        alias: Option<String>,
    },
    /** A parenthesized join tree: `( join-clause )`. */
    Join(Box<JoinTree>),
}

/** An argument whose grammar belongs to a table function rather than a scalar call. */
#[derive(Debug, Clone, PartialEq)]
pub enum TableFunctionArg {
    /** An ordinary expression, including a nested table-function call or qualified object name. */
    Expr(Expr),
    /** An unparenthesized query, as accepted by `view(SELECT ...)`. */
    Select(Box<Select>),
    /** An `EXPLAIN [ANALYZE] [(options...)] SELECT` body used by the internal `viewExplain` source. */
    Explain {
        /** Execution and output formatting options for the nested `EXPLAIN`. */
        options: ExplainOptions,
        /** The inner `SELECT` query being explained or analyzed. */
        select: Box<Select>,
    },
    /** A trailing table-function `SETTINGS` list. */
    Settings(Vec<Setting>),
    /** A nested table-function call whose arguments use table-function grammar (e.g. `view(SELECT ...)`). */
    TableFunction {
        name: QualifiedName,
        args: Vec<TableFunctionArg>,
    },
    /** A query and its fallback source: `SELECT ... ELSE source`. */
    Else {
        query: Box<TableFunctionArg>,
        fallback: Box<TableFunctionArg>,
    },
}

/**
 * A join operator: its kind plus whether it was `NATURAL`. `OUTER` is folded into
 * `Left`/`Right`/`Full`; `LEFT` and `LEFT OUTER` denote the same join.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinOperator {
    /** Whether the operator was prefixed with `NATURAL`. */
    pub natural: bool,
    /** The join kind. */
    pub kind: JoinKind,
}

/** The kind of join. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    /** `,` — an implicit cross join. */
    Comma,
    /** `[INNER] JOIN`. */
    Inner,
    /** `LEFT [OUTER] JOIN`. */
    Left,
    /** `RIGHT [OUTER] JOIN`. */
    Right,
    /** `FULL [OUTER] JOIN`. */
    Full,
    /** `CROSS JOIN`. */
    Cross,
    /** `[LEFT] SEMI JOIN`: one output row for each matching left row. */
    Semi,
    /** `[LEFT] ANTI JOIN`: one output row for each unmatched left row. */
    Anti,
    /** `RIGHT SEMI JOIN`: one output row for each matching right row. */
    RightSemi,
    /** `RIGHT ANTI JOIN`: one output row for each unmatched right row. */
    RightAnti,
    /** `ASOF [INNER] JOIN`: match each left row to its single closest right row. */
    Asof,
    /** `ASOF LEFT [OUTER] JOIN` / `LEFT ASOF JOIN`: preserve unmatched left rows. */
    AsofLeft,
}

/** One `[INNER | LEFT] ARRAY JOIN expr [AS alias], ...` clause on a `SELECT`. */
#[derive(Debug, Clone, PartialEq)]
pub struct ArrayJoin {
    /** `true` for `LEFT ARRAY JOIN` (emits a default row for empty/NULL arrays). */
    pub left: bool,
    /** One or more array expressions zipped element-wise; never empty. */
    pub items: Vec<ArrayJoinItem>,
}

/** One item inside an `ARRAY JOIN` clause: `expr [[AS] alias]`. */
#[derive(Debug, Clone, PartialEq)]
pub struct ArrayJoinItem {
    /** The array-typed expression to expand. */
    pub expr: Expr,
    /** Optional alias for the expanded element column. */
    pub alias: Option<String>,
}

/** A join constraint: `ON expr` or `USING (col, ...)`. */
#[derive(Debug, Clone, PartialEq)]
pub enum JoinConstraint {
    /** `ON expr`. */
    On(Expr),
    /** `USING (col, ...)`; never empty. */
    Using(Vec<String>),
}

/**
 * One `ORDER BY` term: `expr [ASC|DESC] [NULLS FIRST|LAST] [COLLATE 'locale']`, the
 * order of the engine's `ORDER BY` element.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct OrderingTerm {
    /** The sort key, before optional locale transformation. */
    pub expr: Expr,
    /** `ASC` / `DESC`; `None` means unspecified (defaults to ASC). */
    pub order: Option<SortOrder>,
    /** `NULLS FIRST` / `NULLS LAST`; `None` means unspecified. */
    pub nulls: Option<NullsOrder>,
    /**
     * The locale of a trailing `COLLATE 'locale'` (`'de'`, `'en-u-kn'`): the term sorts
     * strings in that locale's order, the engine's locale collation. The parser has
     * checked that it names one (see `coordinator_collation::check_name`).
     */
    pub locale: Option<String>,
    /**
     * Optional `WITH FILL [FROM ...] [TO ...] [STEP ...] [STALENESS ...]` gap-filling
     * modifier for time-series and ordered sequence densification.
     */
    pub with_fill: Option<Box<WithFill>>,
}

/** `WITH FILL [FROM expr] [TO expr] [STEP expr] [STALENESS expr]` on an `ORDER BY` term. */
#[derive(Debug, Clone, PartialEq)]
pub struct WithFill {
    /** Optional inclusive starting bound (`FROM expr`). */
    pub from: Option<Expr>,
    /** Optional exclusive ending bound (`TO expr`). */
    pub to: Option<Expr>,
    /** Optional step increment (`STEP expr`, numeric or `INTERVAL`). */
    pub step: Option<Expr>,
    /** Optional maximum gap duration from the last real observation (`STALENESS expr`). */
    pub staleness: Option<Expr>,
}

/** `INTERPOLATE` clause following `ORDER BY ... WITH FILL`. */
#[derive(Debug, Clone, PartialEq)]
pub enum InterpolateClause {
    /** Bare `INTERPOLATE`: carry forward all non-key output columns from the previous row. */
    All,
    /** Explicit `INTERPOLATE ( col [AS expr | AS LOCF], ... )` column list. */
    Columns(Vec<InterpolateItem>),
}

/** One column rule inside `INTERPOLATE ( ... )`. */
#[derive(Debug, Clone, PartialEq)]
pub struct InterpolateItem {
    /** Output column name to populate in synthetic filled rows. */
    pub column: String,
    /** How to compute the filled value; `None` means bare `col` (carry forward previous row value). */
    pub value: Option<InterpolateValue>,
}

/** Value rule for an [`InterpolateItem`]. */
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum InterpolateValue {
    /** Explicit `AS LOCF`: Last Observation Carried Forward (last non-NULL value in partition). */
    Locf,
    /** Arbitrary `AS expr` evaluated against the previous emitted row. */
    Expr(Expr),
}

/** Sort direction. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortOrder {
    /** `ASC`. */
    Asc,
    /** `DESC`. */
    Desc,
}

/** NULL ordering within a sort. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullsOrder {
    /** `NULLS FIRST`. */
    First,
    /** `NULLS LAST`. */
    Last,
}

/** A `LIMIT expr [OFFSET expr]`, `LIMIT expr, expr`, `OFFSET expr`, or `FETCH ...` clause. */
#[derive(Debug, Clone, PartialEq)]
pub struct Limit {
    /** The row count to take; `None` for a bare `OFFSET`. */
    pub limit: Option<Expr>,
    /**
     * The rows to skip: the `OFFSET` operand, or the FIRST operand of the comma form
     * `LIMIT offset, limit`.
     */
    pub offset: Option<Expr>,
    /** Whether `WITH TIES` was written (keeps extra rows tying with the last emitted row). */
    pub with_ties: bool,
}

/** A `LIMIT expr [OFFSET expr] BY expr, ...` (or `LIMIT offset, limit BY expr, ...`) clause. */
#[derive(Debug, Clone, PartialEq)]
pub struct LimitBy {
    /** Maximum rows to emit per distinct `by` key tuple. */
    pub limit: Expr,
    /** Optional rows to skip per distinct `by` key tuple. */
    pub offset: Option<Expr>,
    /** Grouping expressions for the per-group limit; never empty. */
    pub by: Vec<Expr>,
}

// --- Iterative teardown -----------------------------------------------------
//
// `SelectBody::Compound` and `JoinTree::Join` are built by *loops* in the parser
// (`a UNION ALL b UNION ALL …`, `t1, t2, …`), so their spines grow with input width —
// taller than the parse-recursion depth guard bounds. A compiler-derived recursive
// `Drop` of a long spine would overflow the native stack, so each peels its
// recursive links iteratively onto a worklist (mirroring `Expr`'s `Drop`). Only a
// genuinely recursive link is moved; a terminal leaf (a core, or a parenthesized query
// nested no deeper than the depth guard allows) drops in place at nesting-bounded depth,
// which also keeps a re-entrant drop allocation-free.

impl Drop for SelectBody {
    /**
     * Peel the `Compound` operands iteratively (see the section comment above). Both
     * operands can be compounds: the left of every operator, the right of a looser one
     * over an `INTERSECT` chain.
     */
    fn drop(&mut self) {
        let mut stack: Vec<Box<SelectBody>> = Vec::new();
        push_compound_operands(self, &mut stack);
        while let Some(mut node) = stack.pop() {
            push_compound_operands(&mut node, &mut stack);
        }
    }
}

/**
 * Move each operand of `b` that is itself a `Compound` onto `out`, leaving an empty
 * `VALUES` core in its place. A terminal operand is left in place to drop normally.
 */
#[allow(clippy::vec_box)]
fn push_compound_operands(b: &mut SelectBody, out: &mut Vec<Box<SelectBody>>) {
    if let SelectBody::Compound { left, right, .. } = b {
        for operand in [left, right] {
            if matches!(operand.as_ref(), SelectBody::Compound { .. }) {
                let empty = SelectCore::Values {
                    rows: Vec::new(),
                    order_by: Vec::new(),
                    limit: None,
                };
                out.push(std::mem::replace(
                    operand,
                    Box::new(SelectBody::Select(empty)),
                ));
            }
        }
    }
}

impl Drop for JoinTree {
    /** Peel the `Join.left` spine iteratively (see the section comment above). */
    fn drop(&mut self) {
        let mut stack: Vec<Box<JoinTree>> = Vec::new();
        push_join_spine(self, &mut stack);
        while let Some(mut node) = stack.pop() {
            push_join_spine(&mut node, &mut stack);
        }
    }
}

/**
 * Move `t`'s `Join.left` onto `out` iff that link is itself a `Join` (the
 * recursive spine), leaving a placeholder table leaf in its place; a terminal
 * `Table`/subquery left drops in place.
 */
#[allow(clippy::vec_box)]
fn push_join_spine(t: &mut JoinTree, out: &mut Vec<Box<JoinTree>>) {
    if let JoinTree::Join { left, .. } = t
        && matches!(left.as_ref(), JoinTree::Join { .. })
    {
        out.push(std::mem::replace(
            left,
            Box::new(JoinTree::Table(TableOrSubquery::Table {
                name: QualifiedName {
                    schema: None,
                    name: String::new(),
                },
                alias: None,
                sample: None,
                final_: false,
            })),
        ));
    }
}
