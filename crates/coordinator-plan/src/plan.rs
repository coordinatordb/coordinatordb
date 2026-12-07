use std::sync::Arc;

use coordinator_expr::{AggregateCall, EvalExpr, SortKey};
use coordinator_types::{Caster, Collation, DataType, DatabaseId, Value};

use crate::access::{SeqScan, SortingKeyScan, SystemTableScan, TableFunctionScan};
use crate::limit::RowBound;
use crate::window::{WindowFrame, WindowFuncKind};

/**
 * A compiled statement: the operator tree plus the side tables and flags the
 * executor needs to run it. This is the whole output of the planning seam for one
 * statement.
 */
#[derive(Debug, Clone)]
pub struct Plan {
    /** The top of the operator tree; pulling rows from it produces the result. */
    pub root: PlanNode,
    /**
     * Output column names in result order for `QueryResult.columns`.
     * Empty for statements that return no rows.
     */
    pub result_columns: Vec<String>,
    /**
     * The static type of each output column, in result order (one per
     * [`Self::result_columns`] entry). Empty for statements that return no rows.
     */
    pub result_types: Vec<DataType>,
    /**
     * Named CTE subplans and compiled inline view/derived bodies. Named CTEs are
     * referenced by [`PlanNode::CteScan`]`{ id }` (`id` indexes this vector).
     */
    pub ctes: Vec<CtePlan>,
    /**
     * Expression subqueries (scalar / `EXISTS` / `IN`-select), referenced by
     * `EvalExpr` subquery ids ([`coordinator_expr::SubqueryId`], an index into this
     * vector).
     */
    pub subqueries: Vec<SubPlan>,
    /**
     * `true` for statements that change schema or data; `false` for pure reads.
     */
    pub mutates: bool,
    /**
     * Generated-column programs, one [`TableGenerated`] per base table this plan touches
     * that has any generated column, populated after compilation by
     * `compile::generated::populate_generated`. Empty for a plan over no
     * generated-column table (the common case — the read/write fast paths do nothing).
     *
     * It lives on the `Plan` so generation expressions are bound once per statement,
     * reachable by every operator through the shared [`crate::plan::Plan`] the executor's
     * `Env` holds. Scan leaves evaluate the requested ALIAS dependency closure;
     * INSERT evaluates REALIZED expressions and the ALIAS inputs needed by stored
     * values or constraints. ALIAS columns have no stored value.
     */
    pub generated: Vec<TableGenerated>,
}

impl Plan {
    pub fn generated_programs(&self, db: DatabaseId, table: &str) -> &[GeneratedProgram] {
        self.generated
            .iter()
            .find(|t| t.db == db && t.table.eq_ignore_ascii_case(table))
            .map(|t| t.programs.as_slice())
            .unwrap_or(&[])
    }

    /** The structure consumed by the statement's single `input(...)` source, when present. */
    pub fn input_columns(&self) -> Option<&[coordinator_functions::TableFunctionColumn]> {
        scan_inputs(&self.root, &self.ctes, &self.subqueries).0
    }

    /** Whether independent payload batches compose into exactly the same result as one input. */
    pub fn input_supports_batches(&self) -> bool {
        scan_inputs(&self.root, &self.ctes, &self.subqueries).1
    }
}

type InputScan<'a> = (
    Option<&'a [coordinator_functions::TableFunctionColumn]>,
    bool,
    usize,
);

fn merge_scans<'a>(left: InputScan<'a>, right: InputScan<'a>) -> InputScan<'a> {
    (left.0.or(right.0), left.1 && right.1, left.2 + right.2)
}

fn input_scan<'a>(node: &'a PlanNode, ctes: &'a [CtePlan]) -> InputScan<'a> {
    match node {
        PlanNode::Input { columns } => (Some(columns), true, 1),
        PlanNode::CteScan { id, .. } => match ctes.get(*id) {
            Some(CtePlan::Materialized { body, .. }) => input_scan(body, ctes),
            Some(CtePlan::Recursive { seed, step, .. }) => {
                let mut scan = merge_scans(input_scan(seed, ctes), input_scan(step, ctes));
                scan.1 = false;
                scan
            }
            None => (None, true, 0),
        },
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Parallel { input } => input_scan(input, ctes),
        PlanNode::Insert(insert) => input_scan(&insert.source, ctes),
        PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. } => {
            let scan = input_scan(input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::Aggregate(aggregate) => {
            let scan = input_scan(&aggregate.input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::Window(window) => {
            let scan = input_scan(&window.input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::Join(join) => {
            let mut scan = merge_scans(input_scan(&join.left, ctes), input_scan(&join.right, ctes));
            scan.1 = false;
            scan
        }
        PlanNode::SetOp(setop) => {
            let mut scan = merge_scans(
                input_scan(&setop.left, ctes),
                input_scan(&setop.right, ctes),
            );
            scan.1 = false;
            scan
        }
        _ => (None, true, 0),
    }
}

fn scan_inputs<'a>(
    root: &'a PlanNode,
    ctes: &'a [CtePlan],
    subqueries: &'a [SubPlan],
) -> InputScan<'a> {
    let mut result = input_scan(root, ctes);
    for subquery in subqueries {
        let mut scan = input_scan(&subquery.plan, ctes);
        scan.1 = false;
        result = merge_scans(result, scan);
    }
    result
}

/** Count every input source in the root and all side plans it can execute. */
pub fn count_input_scans(root: &PlanNode, ctes: &[CtePlan], subqueries: &[SubPlan]) -> usize {
    scan_inputs(root, ctes, subqueries).2
}

#[derive(Debug, Clone)]
pub struct GeneratedProgram {
    /** The generated column's index in `CREATE TABLE` order (`0..N`). */
    pub col_index: usize,

    pub expr: EvalExpr,
    /**
     * `true` for REALIZED (stored in the record), `false` for ALIAS
     * (computed when needed, never stored).
     */
    pub stored: bool,
}

impl GeneratedProgram {
    /** Append the logical columns read by this expression; duplicate indexes are allowed. */
    pub fn collect_dependencies(&self, out: &mut Vec<usize>) {
        crate::compile::generated::collect_column_refs(&self.expr, out);
    }

    /**
     * Whether this program computes an ALIAS (`stored == false`). Mirrors
     * [`coordinator_catalog::ColumnDef::is_virtual_generated`] so scans can select
     * expressions to evaluate while reading REALIZED dependencies from storage.
     */
    pub fn is_virtual(&self) -> bool {
        !self.stored
    }
}

#[derive(Debug, Clone)]
pub struct RowFill {
    /** The column's index in `CREATE TABLE` order (`0..N`). */
    pub col_index: usize,
    /** The expression of the column's value, of the column's type. */
    pub expr: EvalExpr,
    /**
     * `true` for a `DEFAULT`, computed only into a slot that holds NULL: a column the
     * `INSERT` leaves out, or a NULL written to a column that cannot hold one. `false`
     * for a generated column; `on_demand` decides whether that row needs its value.
     */
    pub if_null: bool,
    /** An ALIAS evaluated only when an active default or REALIZED expression needs it. */
    pub on_demand: bool,
}

impl RowFill {
    /** Append the logical columns this expression reads; duplicate indexes are allowed. */
    pub fn collect_dependencies(&self, out: &mut Vec<usize>) {
        crate::compile::generated::collect_column_refs(&self.expr, out);
    }
}

#[derive(Debug, Clone)]
pub struct TableGenerated {
    pub db: DatabaseId,
    /** The base table's name (matched case-insensitively). */
    pub table: String,
    /**
     * Every generated column's program, in dependency order (a program follows every
     * generated column it reads; ties keep `CREATE TABLE` column order).
     */
    pub programs: Vec<GeneratedProgram>,
}

/**
 * One operator in the plan tree. Children are boxed so the tree is a single owned
 * value. Each variant's doc states the row shape it emits, per the module's
 * ROW/REGISTER convention.
 */
#[derive(Debug, Clone)]
pub enum PlanNode {
    /** Plan text and table scans whose index selection is inspected on the reader's snapshot. */
    Explain {
        text: String,
        scans: Vec<SortingKeyScan>,
        /** Bounded sorts whose projection choices or vector candidate phases are inspected. */
        probes: Vec<PlanNode>,
    },
    SeqScan(SeqScan),

    SortingKeyScan(SortingKeyScan),
    /**
     * Scan of a table of the `system` database, narrowed by what the `WHERE` says of its
     * key columns and to the columns the statement reads. Emits the table's columns.
     */
    SystemTableScan(SystemTableScan),
    /**
     * A table-valued built-in source resolved and bound during FROM compilation. The
     * source supplies its own schema and streaming cursor; the executor is generic.
     */
    TableFunctionScan(TableFunctionScan),
    /** Repeat a finite streaming source until the downstream stops pulling. */
    Loop {
        input: Box<PlanNode>,
        column_count: usize,
    },
    /** Read the bounded payload batch supplied to the current INSERT statement. */
    Input {
        columns: Vec<coordinator_functions::TableFunctionColumn>,
    },
    /**
     * Keep rows where `predicate` is TRUE. Three-valued: a NULL or FALSE result
     * drops the row. Passes the row through unchanged (input layout).
     */
    Filter {
        input: Box<PlanNode>,
        predicate: EvalExpr,
    },
    /** Append each element of a set-returning expression's array as a new output row. */
    Expand {
        input: Box<PlanNode>,
        expr: EvalExpr,
        array_type: DataType,
    },
    /**
     * Evaluate `exprs` against the input row and emit them as the new row. Output
     * width = `exprs.len()`.
     */
    Project {
        input: Box<PlanNode>,
        exprs: Vec<EvalExpr>,
        /** Exact result type of each expression, aligned with `exprs`. */
        types: Vec<DataType>,
    },
    /**
     * Order the input by `keys` (each a bound key expr plus its sort modifiers).
     * Passes rows through unchanged (input layout). `limit`, when `Some`, is the
     * retention bound the enclosing `LIMIT`/`OFFSET` places on this sort: the operator
     * keeps only the `offset + limit` rows a full sort would place first (a bounded
     * top-k) instead of materializing the whole input. It is a pure optimization — the
     * emitted rows are byte-identical to the full stable sort, and the
     * [`Limit`](PlanNode::Limit) node above still applies the real skip/take. `None` is a
     * full stable sort (no `LIMIT`, or a bound the sort cannot safely use). See
     * [`SortLimit`].
     */
    Sort {
        input: Box<PlanNode>,
        /** Types of the payload row, used by external run encoding. */
        input_types: Vec<DataType>,
        keys: Vec<SortKey>,
        limit: Option<SortLimit>,
    },
    /**
     * `LIMIT`/`OFFSET` ([`crate::limit`]): skip the rows
     * `offset` names, then take the rows `limit` names from what remains. `None` means no
     * limit / no offset. Passes rows through unchanged (input layout).
     */
    Limit {
        input: Box<PlanNode>,
        limit: Option<RowBound>,
        offset: Option<RowBound>,
    },

    Distinct {
        input: Box<PlanNode>,
        column_types: Vec<DataType>,
        column_collations: Vec<Collation>,
    },
    /** Grouping / aggregation. Emits `[group_keys…, agg_results…]`; see [`Aggregate`]. */
    Aggregate(Aggregate),

    Join(Join),
    /**
     * A literal row set (`VALUES` / an `INSERT` source). Every inner `Vec` is one
     * row and all rows have equal width; output width = that width. Each expression
     * is evaluated with no input row.
     */
    Values {
        rows: Vec<Vec<EvalExpr>>,
    },
    /**
     * One row of zero columns — a `SELECT` with no `FROM`. The scalar projection
     * above it supplies the actual output columns.
     */
    SingleRow,
    /** A compound `UNION` / `UNION ALL` / `INTERSECT` / `EXCEPT`; see [`SetOp`]. */
    SetOp(SetOp),
    /**
     * Scan a materialized named CTE from [`Plan::ctes`]`[id]`. Emits that
     * CTE's rows; `column_count` is the CTE's output width (carried so the executor
     * need not consult the CTE plan to size the row).
     */
    CteScan {
        id: usize,
        column_count: usize,
    },
    /**
     * Read the current working table inside a recursive-CTE step (the rows produced
     * by the previous iteration). `column_count` is the recursive CTE's output
     * width. The node names no CTE: the executor streams the innermost active recursive
     * step's working table, so the width is all the step's row references need.
     */
    RecursiveScan {
        column_count: usize,
    },

    /** Window functions over the input; see [`Window`]. */
    Window(Window),
    /**
     * Run `input` on several threads when its scan splits into enough parts, with the
     * same rows out as `input` run alone. Only the parallel post-pass
     * (`compile/parallel.rs`) places it, over a chain `scan → (Filter | Project)*`
     * optionally under one `Aggregate`, `Sort`, or `Distinct`, whose expressions any thread can
     * evaluate alone.
     *
     * The executor asks the scan's table for parts
     * ([`StorageTable::parallel_scan`](coordinator_storage::StorageTable::parallel_scan),
     * each of at least the statement's `merge_min_rows_per_task` rows)
     * and takes `min(max_workers, parts)` threads; with one thread, or a table that does
     * not split, it runs `input` as it would without this node. On several threads:
     *
     * * a chain yields its rows in the order of one scan (each part's rows in turn);
     * * a `Distinct` deduplicates inside each part, then the statement thread keeps the
     *   first occurrence of every row in one scan's order;
     * * an `Aggregate` folds each thread's rows into its own groups and merges them, the
     *   groups in the order of their first rows in one scan; a float sum may differ from
     *   one thread's in its last bits, as the additions run in another order;
     * * a `Sort` sorts each thread's rows (or keeps its top rows under a `LIMIT`) and
     *   merges them, ties in the order of one scan, as a stable sort on one thread.
     */
    Parallel {
        input: Box<PlanNode>,
    },
    /** `INSERT`; see [`Insert`]. */
    Insert(Insert),
}

#[derive(Debug, Clone)]
pub struct SortLimit {
    /** How many of the first sorted rows the `Limit` above can reach. */
    pub retain: u64,
}

/**
 * The join flavor, which decides how unmatched rows are treated (per the
 * convention, the unmatched side's registers are all `Value::Null`).
 */
#[derive(Debug, Clone)]
pub enum JoinType {
    /** Only matched pairs survive. */
    Inner,
    /** Every left row survives; unmatched right side is NULL-filled. */
    Left,
    /** Every right row survives; unmatched left side is NULL-filled. */
    Right,
    /** Every row of both sides survives; the unmatched side is NULL-filled. */
    Full,
    /** Cartesian product (no `ON`); every left row paired with every right row. */
    Cross,
    /** One output row for each left row with at least one match. */
    Semi,
    /** One output row for each left row without a match. */
    Anti,
}

/**
 * How the executor should perform the join. Chosen by the planner from the
 * available access paths and key equalities; the executor runs the named strategy
 * without re-deciding.
 */
#[derive(Debug, Clone)]
pub enum JoinStrategy {
    NestedLoop,
    /**
     * Hash join on equality keys: build a hash table on one side keyed by
     * `right_keys`, probe it with `left_keys`. Each key pair's values are of the type in
     * `key_types` (or NULL, which matches nothing), and equal exactly when the
     * equality they replace is true; `key_collations` gives the collation for each key
     * pair so string keys hash/compare consistently. All four vectors are the same
     * length (one entry per equijoin key).
     */
    Hash {
        left_keys: Vec<EvalExpr>,
        right_keys: Vec<EvalExpr>,
        key_types: Vec<DataType>,
        key_collations: Vec<Collation>,
    },
}

/**
 * A join operator. `on` is the join predicate (`None` for a `CROSS`/comma join).
 * Widths are carried so the executor lays the combined row out as data.
 */
#[derive(Debug, Clone)]
pub struct Join {
    pub left: Box<PlanNode>,
    /** Width of a left row (register offset where the right row begins). */
    pub left_width: usize,

    pub right: Box<PlanNode>,
    /** Width of a right row. */
    pub right_width: usize,
    /** Inner / outer / cross flavor. */
    pub join_type: JoinType,
    /**
     * The `ON` predicate, bound against the combined `left ++ right` row. `None` for
     * a `CROSS`/comma join with no condition.
     */
    pub on: Option<EvalExpr>,
    /** The physical strategy the executor runs. */
    pub strategy: JoinStrategy,
    /**
     * The left registers of a row the join emits for an unmatched RIGHT row (`RIGHT` and
     * `FULL` joins; empty otherwise), one value per left register: NULL where the
     * register's type can hold it, the type's default where it cannot (`[]` for an
     * `Array`), as the engine fills the missing side under `join_use_nulls = 1`. The
     * binder types the same registers with `make_nullable`, so the fill always has the
     * register's reference type.
     */
    pub left_fill: Vec<Value>,
    /**
     * The right registers of a row the join emits for an unmatched LEFT row (`LEFT` and
     * `FULL` joins; empty otherwise), filled as [`Self::left_fill`].
     */
    pub right_fill: Vec<Value>,
}

/**
 * Group rows by typed keys and evaluate one result per bound aggregate call.
 *
 * The output is [group keys, aggregate results]. FILTER and DISTINCT are applied
 * before stepping each accumulator; HAVING checks the finalized result row.
 * Empty ungrouped input still emits one row.
 */
#[derive(Debug, Clone)]
pub struct Aggregate {
    /** The rows to aggregate. */
    pub input: Box<PlanNode>,
    /**
     * Grouping key expressions, evaluated against an input row. Empty = a single
     * implicit group over the whole input.
     */
    pub group_by: Vec<EvalExpr>,
    /** Number of lowest unsigned grouping keys that a bounded ascending sort can observe. */
    pub key_limit: Option<usize>,
    /** The static type of each `group_by` key (same length as `group_by`). */
    pub group_types: Vec<DataType>,
    /**
     * Collation for each `group_by` key (same length as `group_by`), so text keys
     * group under the right collating sequence.
     */
    pub group_collations: Vec<Collation>,
    /** The aggregate invocations, in output order after the group keys. */
    pub aggregates: Vec<AggregateCall>,
    /**
     * `HAVING` predicate, bound against the emitted `[group_keys…, agg_results…]`
     * row (post-aggregation). `None` = no `HAVING`.
     */
    pub having: Option<EvalExpr>,
}

/** Which compound set operator combines the two inputs. */
#[derive(Debug, Clone)]
pub enum SetOpKind {
    /** `UNION ALL` — the left rows, then the right rows. */
    UnionAll,
    /** `UNION DISTINCT` — the first appearance of each row of the concatenation. */
    UnionDistinct,
    /**
     * `INTERSECT [ALL]` — each left row that matches a right row not matched yet, so a
     * row comes as many times as on the side where it appears less often.
     */
    IntersectAll,
    /** `INTERSECT DISTINCT` — the first appearance of each left row found on the right. */
    IntersectDistinct,
    /**
     * `EXCEPT [ALL]` — the left rows, each right row removing the first left row equal
     * to it that is not removed yet.
     */
    ExceptAll,
    /** `EXCEPT DISTINCT` — the first appearance of each left row not found on the right. */
    ExceptDistinct,
}

/**
 * A compound select. Both inputs must be the same width; the output is that width,
 * and result column names come from the left input (per the convention).
 */
#[derive(Debug, Clone)]
pub struct SetOp {
    /** The set operator to apply. */
    pub op: SetOpKind,

    pub left: Box<PlanNode>,

    pub right: Box<PlanNode>,
    /** One scan for compatible distinct set operations, with the key and both predicate lists. */
    pub shared_input: Option<(Box<PlanNode>, usize)>,
    /** The output column types: both inputs' rows hold values of these types. */
    pub column_types: Vec<DataType>,
    /**
     * Per-output-column collation used for the duplicate/`INTERSECT`/`EXCEPT`
     * comparisons (same length as the output width).
     */
    pub column_collations: Vec<Collation>,
}

/**
 * A named CTE or a compiled inline view/derived body. Named CTEs are referenced from
 * [`PlanNode::CteScan`] by their index in [`Plan::ctes`].
 */
#[derive(Debug, Clone)]
pub enum CtePlan {
    /**
     * A plain (non-recursive) CTE, or a compiled inline view/derived body retained as
     * a planning artifact. A named CTE referenced repeatedly runs `body` once and scans
     * buffered rows; a single reference and inline bodies are substituted directly.
     */
    Materialized {
        name: String,
        column_count: usize,
        body: PlanNode,
    },
    /**
     * A recursive CTE (`UNION ALL` only): its rows are those of `seed`,
     * then those of each round of `step`, which reads the previous round's rows via
     * [`PlanNode::RecursiveScan`], until a round yields no rows. `column_count` is the
     * CTE's output width. The ORDER BY / LIMIT of each select live inside `seed` and
     * `step`, so a recursive select's apply to every round.
     */
    Recursive {
        /** The CTE's name, for the recursion-depth error. */
        name: String,
        /** The CTE's output width. */
        column_count: usize,
        /** The initial part, run once. */
        seed: PlanNode,
        /** The recursive part, run once a round. */
        step: PlanNode,
    },
}

/**
 * An expression subquery's plan, referenced from an `EvalExpr` subquery id (its
 * index in [`Plan::subqueries`]).
 */
#[derive(Debug, Clone)]
pub struct SubPlan {
    /** The subquery's operator tree. */
    pub plan: PlanNode,
    /**
     * `true` if the subquery references columns of the outer row (a correlated
     * subquery): its `EvalExpr::Column(i)` for `i < outer_width` reads the outer row
     * passed through the `EvalContext` callback, so the executor must re-run it per
     * outer row rather than once.
     */
    pub correlated: bool,
    /**
     * The COMPLETE, deduplicated, sorted set of OUTER registers (each `< outer_width`)
     * this subplan's result depends on, transitively including any nested subqueries
     * that reach through this one to an enclosing row. EMPTY for an uncorrelated
     * subplan (`correlated == false`).
     *
     * A memoizing evaluator builds a per-outer-row cache key from the VALUES of these
     * registers — `outer_row[r]` for each `r` in `correlated_cols` — so two outer rows
     * with equal values at exactly these registers share the subplan's result. That is
     * why completeness is a CORRECTNESS invariant, not an optimization detail: a missed
     * register would let two outer rows that actually differ (in that register) collide
     * on one cache entry and return the wrong answer. Collected at the SAME
     * successful-parent-resolve site as `correlated` (the binder's `resolve_via_parent`),
     * so it is exactly as complete and transitive as the `correlated` flag itself.
     */
    pub correlated_cols: Vec<usize>,

    pub deterministic: bool,
    /**
     * `true` when the subplan reads the working table of a recursive CTE: its tree, a
     * CTE or derived table it scans, or a subquery nested in it reaches a
     * [`PlanNode::RecursiveScan`]. The working table holds different rows in every round,
     * so an executor that caches an uncorrelated subquery's result for the statement must
     * drop such a result whenever the working table changes, and never memoizes a
     * correlated one.
     *
     * Conservative: a `RecursiveScan` inside the step of a recursive CTE nested in the
     * subplan reads that CTE's own working table, yet a subquery nested in such a step
     * still marks the enclosing subplan. That only forgoes caching, never a wrong answer.
     *
     * # Examples
     *
     * In `WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT x FROM t WHERE x - 1 IN
     * (SELECT n FROM c)) …` the `IN` subquery is uncorrelated but reads `c`, so its set is
     * built afresh in every round.
     */
    pub reads_working_table: bool,
    /**
     * The register width this subplan was compiled against — `parent.total_width()`, the
     * size of the outer row prepended to each of the subplan's own rows — so every entry
     * of `correlated_cols` is `< outer_width`. `0` for an uncorrelated subplan. Metadata
     * a memoizing evaluator can use to size / validate the outer-row slice it keys on.
     */
    pub outer_width: usize,
    /**
     * The static type of each of the subquery's result columns (its width is their
     * count). A scalar subquery's value has the first one's type made `Nullable` (NULL
     * when it returns no row).
     */
    pub result_types: Vec<DataType>,
    /**
     * For the subquery on the right of `IN`, how its rows compare with the subject: the
     * conversion of each column to the subject element's type and the collation each
     * compares under. `None` for every other subquery.
     */
    pub in_key: Option<InSetKey>,
}

/**
 * How the rows of an `IN` subquery compare with the subject `(s1, …, sn)` (one element
 * for a scalar subject): column `i` of a row is converted by `casters[i]` to the type
 * of `si` (without `Nullable`) and compared with it under `collations[i]`. A conversion
 * yields NULL for a value no value of the subject's type equals (`300` for a `UInt8`
 * subject).'s `in` (`transform_null_in = 0`), a row holding a NULL,
 * stored or from the conversion, matches no subject and is left out of the set, so it
 * never makes the result NULL; only a NULL scalar subject does.
 *
 * # Examples
 *
 * ```
 * use std::sync::Arc;
 *
 * use coordinator_plan::InSetKey;
 * use coordinator_types::{CastMode, Caster, Collation, DataType, Value};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * // `x IN (SELECT n FROM t)` for a UInt8 subject `x` and a UInt16 column `n`.
 * let caster = Caster::new(&DataType::UInt16, &DataType::UInt8, CastMode::AccurateOrNull)?;
 * let key = InSetKey { casters: vec![Arc::new(caster)], collations: vec![Collation::Binary] };
 * assert_eq!(key.casters[0].cast(Value::UInt64(300))?, Value::Null);
 * assert_eq!(key.casters[0].cast(Value::UInt64(7))?, Value::UInt64(7));
 * # Ok(())
 * # }
 * ```
 */
#[derive(Debug, Clone)]
pub struct InSetKey {
    /** The conversion of each subquery column to the subject element's type. */
    pub casters: Vec<Arc<Caster>>,
    /** The collation each element compares under. */
    pub collations: Vec<Collation>,
}

#[derive(Debug, Clone)]
pub struct CheckConstraint {
    pub expr: EvalExpr,
    /** The constraint detail appended to the violation message. */
    pub detail: String,
}

/**
 * A `Nested` structure of the table a statement writes: the `Array` columns whose names
 * begin with `name.` (`TableDef::nested_groups`). The executor refuses a written row
 * whose arrays in these columns differ in length, with `SIZES_OF_ARRAYS_DONT_MATCH`.
 */
#[derive(Debug, Clone)]
pub struct NestedSizes {
    /** The structure's name. */
    pub name: String,
    /** Its columns, in column order: the index in the row and the name. */
    pub columns: Vec<(usize, String)>,
}

/**
 * A column of a `Nested` structure that an `INSERT` leaves to its type's default while it
 * writes another column of the structure. the executor writes it as an
 * array of the element's default as long as the written column's array, so the row's
 * arrays keep one length.
 */
#[derive(Debug, Clone)]
pub struct NestedFill {
    /** The column left out. */
    pub column: usize,
    /** The column written, whose array's length it takes. */
    pub like: usize,
    /** The default of an element of the column's arrays. */
    pub element: Value,
}

#[derive(Debug, Clone)]
/** Append typed source rows after mapping columns, computing defaults and enforcing constraints. */
pub struct Insert {
    /** Target table name. */
    pub table: String,
    /**
     * The target's resolved database (see [`SeqScan::db`](crate::access::SeqScan::db)).
     * An INSERT SELECT may read other databases while streaming rows to this target.
     */
    pub db: DatabaseId,

    pub column_count: usize,

    /** Source-to-target column mapping, or declaration order when absent. */
    pub columns: Option<Vec<usize>>,
    /** The rows to insert, each value a value of its target column's type. */
    pub source: Box<PlanNode>,
    /** Width of a `source` row. */
    pub source_width: usize,

    pub checks: Vec<CheckConstraint>,
    /**
     * The table's `Nested` structures of more than one column, whose arrays every
     * inserted row holds at one length ([`NestedSizes`]); checked before `checks`.
     */
    pub nested: Vec<NestedSizes>,
    /**
     * The columns of a `Nested` structure the target list leaves out while it names
     * another of the structure's, written to that column's length ([`NestedFill`]).
     */
    pub nested_fills: Vec<NestedFill>,

    pub fills: Vec<RowFill>,
}

/**
 * Window functions over the input rows.
 *
 * Each [`WindowFunc`] appends one column to the input row, so the output is the input
 * row followed by one value per function (width = input width + `functions.len()`).
 * The per-function partition, ordering, and frame live on each [`WindowFunc`].
 */
#[derive(Debug, Clone)]
pub struct Window {
    /** The rows the window functions run over. */
    pub input: Box<PlanNode>,
    /** The window functions to evaluate; each appends one output column. */
    pub functions: Vec<WindowFunc>,
}

/**
 * One window-function invocation: which function ([`WindowFuncKind`]), the partition
 * and ordering it runs under, and the frame it evaluates over.
 *
 * `partition_by` splits the input into independent partitions; `order_by` orders rows
 * within a partition; `frame` bounds the sub-range each row's function sees
 * ([`WindowFrame::default_frame`] when the window carries no explicit `frame-spec`).
 * The ranking functions and `lag`/`lead` are defined by row position and ignore the
 * frame, but it is still carried so the shape is uniform across every kind.
 */
#[derive(Debug, Clone)]
pub struct WindowFunc {
    /** Which window function this invocation computes. */
    pub kind: WindowFuncKind,
    /** `PARTITION BY` key expressions (empty = one partition over the whole input). */
    pub partition_by: Vec<EvalExpr>,
    /**
     * Equality collation for each `PARTITION BY` key, aligned with `partition_by`.
     * Partition keys use binary string equality; locale-aware ordering applies only
     * to ORDER BY expressions and does not change partition membership.
     */
    pub partition_collations: Vec<Collation>,
    /** The type of each `PARTITION BY` key (aligned with `partition_by`). */
    pub partition_types: Vec<DataType>,
    /** `ORDER BY` within each partition. */
    pub order_by: Vec<SortKey>,
    /** The frame each row's function evaluates over. */
    pub frame: WindowFrame,
}

#[cfg(test)]
mod tests {
    use super::*;
    // `super::*` already brings the parent's `SeqScan` and `EvalExpr` into scope; only
    // `Value` is new to the test.
    use coordinator_types::Value;

    // Compile-smoke: the plan tree is constructible from the shared vocabulary and
    // its `Debug` derives work (proving `Debug, Clone` are wired end to end). This is
    // a shape check, not a behavioral one — the vocabulary itself carries no planning or
    // execution logic.
    #[test]
    fn filter_over_seqscan_is_constructible_and_debuggable() {
        let scan = PlanNode::SeqScan(SeqScan {
            columns: None,
            source: None,
            table: "t".to_string(),
            db: DatabaseId::DEFAULT,
            column_count: 2,
        });
        let root = PlanNode::Filter {
            input: Box::new(scan),
            predicate: EvalExpr::Column(0),
        };
        let plan = Plan {
            root,
            result_columns: vec!["a".to_string(), "b".to_string()],
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
        };
        let cloned = plan.clone();
        assert!(!format!("{plan:?}").is_empty());
        assert!(!format!("{cloned:?}").is_empty());
    }

    #[test]
    fn insert_over_values_is_constructible_and_debuggable() {
        let values = PlanNode::Values {
            rows: vec![vec![EvalExpr::Literal(Value::UInt64(1))]],
        };
        let root = PlanNode::Insert(Insert {
            table: "t".to_string(),
            db: DatabaseId::DEFAULT,
            column_count: 1,
            columns: None,
            source: Box::new(values),
            source_width: 1,

            checks: Vec::new(),
            nested: Vec::new(),
            nested_fills: Vec::new(),
            fills: Vec::new(),
        });
        let plan = Plan {
            root,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: true,
            generated: Vec::new(),
        };
        assert!(plan.mutates);
        assert!(!format!("{plan:?}").is_empty());
    }

    #[test]
    fn check_constraint_composes_and_rides_on_a_dml_node() {
        // A compiled CHECK is a bound predicate + a detail string; it clones and Debugs,
        // and survives on a DML node's `checks`. Scaffold check only — the executor
        // (separate owner) evaluates it; there is no evaluation logic here.
        let check = CheckConstraint {
            expr: EvalExpr::Column(0),
            detail: "t".to_string(),
        };
        let insert = Insert {
            table: "t".to_string(),
            db: DatabaseId::DEFAULT,
            column_count: 1,
            columns: None,
            source: Box::new(PlanNode::SingleRow),
            source_width: 0,

            checks: vec![check],
            nested: Vec::new(),
            nested_fills: Vec::new(),
            fills: Vec::new(),
        };
        let cloned = insert.clone();
        assert_eq!(cloned.checks.len(), 1, "the check survives the clone");
        assert_eq!(cloned.checks[0].detail, "t");
        assert!(!format!("{insert:?}").is_empty());
    }
}
