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
use crate::ast_stmt::{QualifiedName, With};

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
pub enum SelectCore {
    /**
     * `SELECT [DISTINCT|ALL] columns [FROM] [WHERE] [GROUP BY] [HAVING] [WINDOW]
     * [ORDER BY] [LIMIT]`.
     */
    Query {
        /** `DISTINCT` or `ALL` (the default). */
        distinct: Distinct,
        /** The result columns; never empty. */
        columns: Vec<ResultColumn>,
        /** The `FROM` join tree; `None` for a FROM-less `SELECT`. */
        from: Option<FromClause>,
        /** The `WHERE` filter, if any. */
        where_clause: Option<Expr>,
        /** The `GROUP BY` terms; empty when absent. */
        group_by: Vec<Expr>,
        /** The `HAVING` filter, if any. */
        having: Option<Expr>,
        /** Named windows from a `WINDOW name AS (...)` clause. */
        windows: Vec<(String, WindowSpec)>,
        /** The `ORDER BY` terms; empty when absent. */
        order_by: Vec<OrderingTerm>,
        /**
         * The `LIMIT` clause, if any; boxed, as most cores have none and a nested
         * subquery's descent holds several cores on the stack.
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

/** `ALL` (the default) or `DISTINCT` row duplicate handling. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Distinct {
    /** Keep duplicate rows (`ALL`, or no keyword). */
    #[default]
    All,
    /** Drop duplicate rows (`DISTINCT`). */
    Distinct,
}

/** One entry in a SELECT result-column list. */
#[derive(Debug, Clone, PartialEq)]
pub enum ResultColumn {
    /** `expr [[AS] alias]`; an `AS` alias may also be a string literal. */
    Expr { expr: Expr, alias: Option<String> },
    /** `*` — all columns of all sources. */
    Star,
    /** `table.*` — all columns of one source. */
    TableStar(String),
}

/** The FROM clause is a join tree; see [`JoinTree`]. */
pub type FromClause = JoinTree;

/**
 * A FROM-clause join tree. A leaf is one table/subquery; an interior node joins a
 * subtree to another table/subquery with an operator and optional constraint.
 * Comma-separated tables use [`JoinKind::Comma`].
 */
#[derive(Debug, Clone, PartialEq)]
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

/** One source in a FROM clause. */
#[derive(Debug, Clone, PartialEq)]
pub enum TableOrSubquery {
    /** `[schema.]table [[AS] alias] [INDEXED BY x | NOT INDEXED]`. */
    Table {
        name: QualifiedName,
        alias: Option<String>,
    },
    /** `(select) [[AS] alias]`. */
    Subquery {
        select: Box<Select>,
        alias: Option<String>,
        /** Optional SQL-standard output names: `AS t(c1, c2, ...)`. */
        column_aliases: Vec<String>,
    },
    /** `[schema.]func(args) [[AS] alias]` — a table-valued function. */
    TableFunction {
        name: QualifiedName,
        args: Vec<TableFunctionArg>,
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
    /** An `EXPLAIN SELECT` body used by the internal `viewExplain` source. */
    Explain(Box<Select>),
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

/** A `LIMIT expr [OFFSET expr]`, `LIMIT expr, expr`, or `OFFSET expr` clause. */
#[derive(Debug, Clone, PartialEq)]
pub struct Limit {
    /** The row count to take; `None` for a bare `OFFSET`. */
    pub limit: Option<Expr>,
    /**
     * The rows to skip: the `OFFSET` operand, or the FIRST operand of the comma form
     * `LIMIT offset, limit`.
     */
    pub offset: Option<Expr>,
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
fn push_join_spine(t: &mut JoinTree, out: &mut Vec<Box<JoinTree>>) {
    if let JoinTree::Join { left, .. } = t {
        if matches!(left.as_ref(), JoinTree::Join { .. }) {
            out.push(std::mem::replace(
                left,
                Box::new(JoinTree::Table(TableOrSubquery::Table {
                    name: QualifiedName {
                        schema: None,
                        name: String::new(),
                    },
                    alias: None,
                })),
            ));
        }
    }
}
