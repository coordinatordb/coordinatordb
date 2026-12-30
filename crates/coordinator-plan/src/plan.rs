use std::borrow::Cow;
use std::sync::Arc;

use coordinator_expr::{AggregateCall, EvalExpr, SortKey};
use coordinator_types::{Caster, Collation, ComparisonOp, DataType, DatabaseId, Value};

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
    /** Compiled SQL triggers referenced by index from DML plan nodes (`Insert`, `Update`, `Delete`, `Merge`). */
    pub triggers: Vec<CompiledTrigger>,
}

impl Plan {
    /** Whether this plan may invoke at least one SQL trigger during execution. */
    pub fn has_triggers(&self) -> bool {
        !self.triggers.is_empty()
    }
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
        PlanNode::Unpivot(unpivot) => input_scan(&unpivot.input, ctes),
        PlanNode::Insert(insert) => insert_input_scan(insert, ctes),
        PlanNode::InsertFunction(insert) => {
            let scan = input_scan(&insert.source, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::Update(update) => {
            let scan = input_scan(&update.input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::Delete(delete) => {
            let scan = input_scan(&delete.input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::Merge(merge) => {
            let scan = input_scan(&merge.input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. } => {
            let scan = input_scan(input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::DistinctOn(d) => {
            let scan = input_scan(&d.input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::LimitBy(lb) => {
            let scan = input_scan(&lb.input, ctes);
            (scan.0, false, scan.2)
        }
        PlanNode::Fill(fill) => {
            let scan = input_scan(&fill.input, ctes);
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
        PlanNode::LateralJoin(lj) => {
            let mut scan = match &lj.right {
                LateralRight::Subquery(sub) => {
                    merge_scans(input_scan(&lj.left, ctes), input_scan(sub, ctes))
                }
                LateralRight::TableFunction { .. } => input_scan(&lj.left, ctes),
            };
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
        PlanNode::ExplainAnalyze(ea) => {
            let scan = input_scan(&ea.inner, ctes);
            (scan.0, false, scan.2)
        }
        _ => (None, true, 0),
    }
}

/**
 * Check `input(...)` usage and batch composability for an [`Insert`] node and any
 * downstream incremental materialized views it triggers.
 *
 * Independent payload batches compose into the exact result of one input only when:
 * - the insert source itself is row-wise;
 * - there is no `ON CONFLICT` / `REPLACE INTO` clause (whose conflict state is built
 *   against the pinned pre-statement snapshot on each batch execution);
 * - there are no statement-level triggers (which would fire once per batch instead of
 *   once per statement); and
 * - every triggered incremental materialized view is itself batch-composable.
 */
fn insert_input_scan<'a>(insert: &'a Insert, ctes: &'a [CtePlan]) -> InputScan<'a> {
    let mut scan = input_scan(&insert.source, ctes);
    let has_statement_triggers = !insert.triggers.before_statement.is_empty()
        || !insert.triggers.after_statement.is_empty()
        || !insert.conflict_update_triggers.before_statement.is_empty()
        || !insert.conflict_update_triggers.after_statement.is_empty()
        || !insert.conflict_delete_triggers.before_statement.is_empty()
        || !insert.conflict_delete_triggers.after_statement.is_empty();
    if insert.on_conflict.is_some() || has_statement_triggers {
        scan.1 = false;
    }
    for mv in &insert.mv_plans {
        let mv_scan = insert_input_scan(&mv.insert, ctes);
        scan.1 &= mv_scan.1;
    }
    scan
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
#[allow(clippy::large_enum_variant)]
pub enum PlanNode {
    /** Plan text and table scans whose index selection is inspected on the reader's snapshot. */
    Explain {
        text: String,
        scans: Vec<SortingKeyScan>,
        /** Bounded sorts whose projection choices or vector candidate phases are inspected. */
        probes: Vec<PlanNode>,
        /** Output format (`None` / `Text` / `Tree` emits lines; `Json` emits one JSON row). */
        format: Option<coordinator_sql::ExplainFormat>,
    },
    /** Execution-time profiled plan (`EXPLAIN ANALYZE ...`). */
    ExplainAnalyze(Box<ExplainAnalyzePlan>),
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
     * Read the in-memory batch of rows inserted into a source table during the current
     * statement, used as the delta input leaf of an incremental materialized view.
     */
    InsertedBatch {
        /** Slot identifier in `Runtime` carrying the captured `Vec<Block>`. */
        batch_id: usize,
        /** Full logical schema of the triggering source table. */
        types: Vec<DataType>,
    },
    /**
     * Read pre-shuffled columnar blocks from an in-process exchange inbox registered for
     * the active distributed DAG stage.
     */
    ExchangeScan {
        /** Prepared inbox slot within the active distributed query's exchange. */
        input_idx: u16,
        /** Static output column types matching the upstream stage's emitted schema. */
        types: Vec<DataType>,
    },
    /**
     * Keep rows where `predicate` is TRUE. Three-valued: a NULL or FALSE result
     * drops the row. Passes the row through unchanged (input layout).
     */
    Filter {
        input: Box<PlanNode>,
        predicate: EvalExpr,
    },
    /**
     * Expand one or more array expressions into zero or more rows per input row
     * (set-returning `array_expand_rows` and `[LEFT] ARRAY JOIN`).
     *
     * Multiple expressions in one `Expand` are zipped element-wise and must have equal
     * length per row (`SIZES_OF_ARRAYS_DONT_MATCH`). When `left` is true, an empty or
     * NULL array emits one row filled with each element type's default value.
     */
    Expand {
        input: Box<PlanNode>,
        exprs: Vec<EvalExpr>,
        array_types: Vec<DataType>,
        left: bool,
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
     * `LIMIT`/`OFFSET` ([`crate::limit`]): skip the rows `offset` names, then take the
     * rows `limit` names from what remains. `None` means no limit / no offset. When
     * `tie_keys` is non-empty (`WITH TIES`), also emit all subsequent rows whose `ORDER BY`
     * keys tie with the last emitted row. Passes rows through unchanged (input layout).
     */
    Limit {
        input: Box<PlanNode>,
        limit: Option<RowBound>,
        offset: Option<RowBound>,
        /** Non-empty for `FETCH ... WITH TIES` / `LIMIT ... WITH TIES`. */
        tie_keys: Vec<SortKey>,
    },

    Distinct {
        input: Box<PlanNode>,
        column_types: Vec<DataType>,
        column_collations: Vec<Collation>,
    },
    /** `DISTINCT ON (keys...)`: keep the first row for each distinct key tuple. */
    DistinctOn(DistinctOn),
    /** `LIMIT n [OFFSET m] BY keys...`: keep up to `n` rows per distinct key tuple. */
    LimitBy(LimitBy),
    /** `ORDER BY ... WITH FILL [INTERPOLATE ...]`: densify ordered gaps and interpolate values. */
    Fill(Fill),
    /** `UNPIVOT`: expand multiple columns into rows `[pass_through..., name, value...]`. */
    Unpivot(Unpivot),
    /** Grouping / aggregation. Emits `[group_keys…, agg_results…]`; see [`Aggregate`]. */
    Aggregate(Aggregate),

    Join(Join),
    /** A `LATERAL` join evaluating a correlated subquery or table function per left row. */
    LateralJoin(Box<LateralJoin>),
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
    /** `INSERT` / `REPLACE`; see [`Insert`]. */
    Insert(Insert),
    /** `INSERT INTO FUNCTION <name>(...)`; see [`InsertFunction`]. */
    InsertFunction(InsertFunction),
    /** Row-addressed `UPDATE`; see [`UpdatePlan`]. */
    Update(Box<UpdatePlan>),
    /** Row-addressed `DELETE`; see [`DeletePlan`]. */
    Delete(Box<DeletePlan>),
    /** `MERGE INTO`; see [`MergePlan`]. */
    Merge(Box<MergePlan>),
}

#[derive(Debug, Clone)]
pub struct SortLimit {
    /** How many of the first sorted rows the `Limit` above can reach. */
    pub retain: u64,
    /** Keep all rows whose sort keys tie with the `retain`-th row (`WITH TIES`). */
    pub with_ties: bool,
}

/**
 * Execution-time profiling plan wrapper (`EXPLAIN ANALYZE ...`).
 *
 * Holds the fully compiled and optimized operator tree alongside planning time and
 * precomputed CBO cardinality estimates so the executor runs `inner` to completion
 * under a profiler and emits the formatted execution profile.
 */
#[derive(Debug, Clone)]
pub struct ExplainAnalyzePlan {
    /** The fully compiled and optimized operator tree to execute and profile. */
    pub inner: PlanNode,
    /** Parsed `EXPLAIN` options (`analyze`, `format`, `io`). */
    pub options: coordinator_sql::ExplainOptions,
    /** Output column names of `inner` (shown in profile metadata and JSON output). */
    pub output_columns: Vec<String>,
    /** Static output column types of `inner` (used when draining `inner`). */
    pub inner_types: Vec<DataType>,
    /** Wall-clock planning and optimization duration in nanoseconds. */
    pub planning_ns: u64,
    /**
     * Precomputed CBO estimated row counts in deterministic pre-order matching
     * [`walk_plan_nodes`] over `inner` (plus any side plans visited via [`walk_plan_tree`]).
     */
    pub estimated_rows: Vec<Option<u64>>,
}

/**
 * Visit every [`PlanNode`] reachable from `node` in deterministic pre-order.
 *
 * Both the planner (when precomputing CBO row estimates for [`ExplainAnalyzePlan`]) and
 * the executor (when indexing `&PlanNode` pointers before running a profiled query) share
 * this single traversal so indices always match 1-to-1.
 */
pub fn walk_plan_nodes<'a>(node: &'a PlanNode, visit: &mut impl FnMut(&'a PlanNode)) {
    visit(node);
    match node {
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => walk_plan_nodes(input, visit),
        PlanNode::DistinctOn(d) => walk_plan_nodes(&d.input, visit),
        PlanNode::LimitBy(lb) => walk_plan_nodes(&lb.input, visit),
        PlanNode::Fill(fill) => walk_plan_nodes(&fill.input, visit),
        PlanNode::Unpivot(u) => walk_plan_nodes(&u.input, visit),
        PlanNode::Aggregate(agg) => walk_plan_nodes(&agg.input, visit),
        PlanNode::Window(w) => walk_plan_nodes(&w.input, visit),
        PlanNode::Join(join) => {
            walk_plan_nodes(&join.left, visit);
            walk_plan_nodes(&join.right, visit);
        }
        PlanNode::LateralJoin(lj) => {
            walk_plan_nodes(&lj.left, visit);
            if let LateralRight::Subquery(sub) = &lj.right {
                walk_plan_nodes(sub, visit);
            }
        }
        PlanNode::SetOp(set) => {
            if let Some((shared, _)) = &set.shared_input {
                walk_plan_nodes(shared, visit);
            }
            walk_plan_nodes(&set.left, visit);
            walk_plan_nodes(&set.right, visit);
        }
        PlanNode::Insert(ins) => {
            walk_plan_nodes(&ins.source, visit);
            for mv in &ins.mv_plans {
                walk_plan_nodes(&mv.insert.source, visit);
            }
        }
        PlanNode::InsertFunction(ins) => walk_plan_nodes(&ins.source, visit),
        PlanNode::Update(upd) => walk_plan_nodes(&upd.input, visit),
        PlanNode::Delete(del) => walk_plan_nodes(&del.input, visit),
        PlanNode::Merge(m) => {
            walk_plan_nodes(&m.input, visit);
            for mv in &m.mv_plans {
                walk_plan_nodes(&mv.insert.source, visit);
            }
        }
        PlanNode::ExplainAnalyze(ea) => walk_plan_nodes(&ea.inner, visit),
        PlanNode::Explain { probes, .. } => {
            for probe in probes {
                walk_plan_nodes(probe, visit);
            }
        }
        PlanNode::SeqScan(_)
        | PlanNode::SortingKeyScan(_)
        | PlanNode::SystemTableScan(_)
        | PlanNode::TableFunctionScan(_)
        | PlanNode::Input { .. }
        | PlanNode::InsertedBatch { .. }
        | PlanNode::ExchangeScan { .. }
        | PlanNode::Values { .. }
        | PlanNode::SingleRow
        | PlanNode::CteScan { .. }
        | PlanNode::RecursiveScan { .. } => {}
    }
}

/**
 * `DISTINCT ON (keys...)`: emit the first row for each distinct tuple of `keys`,
 * preserving input order. Uses O(1) streaming when equal key tuples arrive contiguously
 * (`sorted == true` or input cursor reports matching order), else tracks seen keys under
 * a [`Reservation`].
 */
#[derive(Debug, Clone)]
pub struct DistinctOn {
    pub input: Box<PlanNode>,
    /** Types of the input row (passed through unchanged). */
    pub input_types: Vec<DataType>,
    /** Key expressions evaluated on each input row. */
    pub keys: Vec<EvalExpr>,
    /** Static types of `keys`. */
    pub key_types: Vec<DataType>,
    /** Collations used to compare `keys`. */
    pub key_collations: Vec<Collation>,
    /** True when the planner guarantees equal key tuples arrive contiguously. */
    pub sorted: bool,
}

/**
 * `LIMIT n [OFFSET m] BY keys...`: emit up to `n` rows (after skipping `m`) for each
 * distinct tuple of `keys`. Uses O(1) streaming when input is grouped/sorted by `keys`,
 * else tracks per-key counters in a hash map under a [`Reservation`].
 */
#[derive(Debug, Clone)]
pub struct LimitBy {
    pub input: Box<PlanNode>,
    /** Types of the input row (passed through unchanged). */
    pub input_types: Vec<DataType>,
    /** Maximum rows per distinct key tuple. */
    pub limit: RowBound,
    /** Optional rows to skip per distinct key tuple. */
    pub offset: Option<RowBound>,
    /** Grouping key expressions evaluated on each input row. */
    pub keys: Vec<EvalExpr>,
    /** Static types of `keys`. */
    pub key_types: Vec<DataType>,
    /** Collations used to compare `keys`. */
    pub key_collations: Vec<Collation>,
    /** True when the planner guarantees equal key tuples arrive contiguously. */
    pub sorted: bool,
}

/** One column specification inside [`Fill::keys`], aligned with the `ORDER BY` terms. */
#[derive(Debug, Clone)]
pub struct FillKey {
    /** Register index of this `ORDER BY` key in the input/output row. */
    pub column: usize,
    /** Physical type of this column (may be `Nullable(T)`). */
    pub ty: DataType,
    /** Collation used to compare string keys in partition prefixes. */
    pub collation: Collation,
    /** Sort direction (`true` for `DESC`). */
    pub desc: bool,
    /** `Some` when this term has `WITH FILL`; `None` for a non-fill partition prefix key. */
    pub fill: Option<FillSpec>,
}

/** Bound `WITH FILL [FROM ...] [TO ...] [STEP ...] [STALENESS ...]` specification for one key. */
#[derive(Debug, Clone)]
pub struct FillSpec {
    /** Optional inclusive starting bound (cast to the key's base type). */
    pub from: Option<EvalExpr>,
    /** Optional exclusive ending bound (cast to the key's base type). */
    pub to: Option<EvalExpr>,
    /** Step increment (numeric or `Interval`; positive for `ASC`, negative for `DESC`). */
    pub step: EvalExpr,
    /** Static type of `step`. */
    pub step_type: DataType,
    /** Optional maximum staleness duration from the last real row. */
    pub staleness: Option<EvalExpr>,
    /** Static type of `staleness`, when present. */
    pub staleness_type: Option<DataType>,
}

/** How a non-key output register is populated in synthetic rows emitted by [`Fill`]. */
#[derive(Debug, Clone)]
pub enum FillInterpolate {
    /** Carry forward the previous emitted row's value (or default if none yet in this partition). */
    PrevRow,
    /** Last Observation Carried Forward: last non-NULL value from a real row in this partition. */
    Locf,
    /** Evaluate `expr` against the previous emitted row (cast to target column type). */
    Expr(EvalExpr),
}

/**
 * `ORDER BY ... WITH FILL [FROM ...] [TO ...] [STEP ...] [STALENESS ...] [INTERPOLATE (...)]`:
 * densify an already-sorted input stream by inserting synthetic rows for missing key steps,
 * preserving leading partition-prefix columns and populating non-key columns via defaults,
 * `INTERPOLATE`, or `LOCF`.
 */
#[derive(Debug, Clone)]
pub struct Fill {
    pub input: Box<PlanNode>,
    /** Types of every input/output register (visible outputs + any hidden sort columns). */
    pub input_types: Vec<DataType>,
    /** Ordered key specifications (partition prefixes and `WITH FILL` columns). */
    pub keys: Vec<FillKey>,
    /** Per-register interpolation rules `(register_index, rule)`. Unlisted non-key registers use `default_value()`. */
    pub interpolations: Vec<(usize, FillInterpolate)>,
}

/** One source mapping inside [`Unpivot::entries`]. */
#[derive(Debug, Clone)]
pub struct UnpivotItem {
    /** Label emitted into the unpivoted name column (`String`). */
    pub label: String,
    /** `(input_register, optional_caster)` for each output value column. */
    pub sources: Vec<(usize, Option<Arc<Caster>>)>,
}

/**
 * Unpivot multiple input columns into rows.
 *
 * Output layout: `[pass_through..., name_col: String, value_cols...]`.
 */
#[derive(Debug, Clone)]
pub struct Unpivot {
    pub input: Box<PlanNode>,
    /** Input registers copied unchanged to every unpivoted row. */
    pub pass_through: Vec<usize>,
    /** Static types of `pass_through`. */
    pub pass_through_types: Vec<DataType>,
    /** Entries in `IN (...)`, each emitting up to one row per input row. */
    pub entries: Vec<UnpivotItem>,
    /** Output static types of the unpivoted value columns. */
    pub value_types: Vec<DataType>,
    /** When `false` (`EXCLUDE NULLS`), skip rows where all unpivoted value columns are NULL. */
    pub include_nulls: bool,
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
    /** One output row for each right row with at least one match. */
    RightSemi,
    /** One output row for each right row without a match. */
    RightAnti,
    /** Closest-match join on equality keys plus one inequality key (`ASOF [INNER] JOIN`). */
    Asof,
    /** Left-preserving closest-match join (`ASOF LEFT JOIN` / `LEFT ASOF JOIN`). */
    AsofLeft,
}

/**
 * How the executor should perform the join. Chosen by the planner from the
 * available access paths and key equalities; the executor runs the named strategy
 * without re-deciding.
 */
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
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
    /**
     * ASOF join: hash-partition the right side by `right_eq_keys`, sort each bucket by
     * `right_ineq_key`, and binary-search (`partition_point`) per left row for the single
     * closest right row satisfying `left_ineq_key <ineq_op> right_ineq_key`.
     */
    Asof {
        left_eq_keys: Vec<EvalExpr>,
        right_eq_keys: Vec<EvalExpr>,
        eq_key_types: Vec<DataType>,
        eq_key_collations: Vec<Collation>,
        left_ineq_key: EvalExpr,
        right_ineq_key: EvalExpr,
        ineq_op: ComparisonOp,
        ineq_type: DataType,
        ineq_collation: Collation,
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
    /** Runtime Bloom + Min/Max filters built from `right` and pushed into `left` scans. */
    pub runtime_filters: Vec<crate::RuntimeFilterProducer>,
}

/**
 * A `LATERAL` join: for each left row, evaluates a correlated subquery or table-valued
 * function with the left row exposed as outer columns, optionally memoizing results by
 * `correlated_cols` when `deterministic` is true.
 */
#[derive(Debug, Clone)]
pub struct LateralJoin {
    pub left: PlanNode,
    pub left_width: usize,
    pub right: LateralRight,
    pub right_width: usize,
    /** Output column types of `right` (before any LEFT NULL-extension). */
    pub right_types: Vec<DataType>,
    /** `Cross`, `Inner`, or `Left`. */
    pub join_type: JoinType,
    /** Optional `ON` filter evaluated against `[outer ++ left ++ right]`. */
    pub on: Option<EvalExpr>,
    /** Fill values for unmatched left rows when `join_type == JoinType::Left`. */
    pub right_fill: Vec<Value>,
    /** Sorted, deduplicated outer/left register indices read by `right` (memo key). */
    pub correlated_cols: Vec<usize>,
    /** Whether `right` is deterministic and safe to memoize by `correlated_cols`. */
    pub deterministic: bool,
}

/** Right-hand side of a [`LateralJoin`]. */
#[derive(Debug, Clone)]
pub enum LateralRight {
    /** Correlated subquery compiled with `outer_width = base_offset + left_width`. */
    Subquery(Box<PlanNode>),
    /** Table-valued function whose expression arguments reference left columns. */
    TableFunction {
        name: String,
        function: Arc<dyn coordinator_functions::TableFunction>,
        args: Vec<LateralTableArg>,
        resources: Arc<coordinator_functions::TableFunctionBindResources>,
        schema_seed: u64,
        insert_source: bool,
    },
}

/** One argument of a dynamic `LATERAL` table function call. */
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum LateralTableArg {
    /** Expression evaluated against the current left row to produce a constant argument. */
    Expr { expr: EvalExpr, data_type: DataType },
    /** Static non-expression argument (e.g., `SETTINGS`, nested source, identifier). */
    Static(coordinator_functions::TableFunctionArgument),
}

/**
 * One grouping set within a multi-set [`Aggregate`] (`GROUPING SETS`, `ROLLUP`, `CUBE`,
 * or `WITH TOTALS`).
 *
 * `keys` lists the distinct 0-based indices into [`Aggregate::group_by`] that are active
 * (grouped) in this set; every other index in `0..group_by.len()` is rolled up to its
 * `NULL` (or non-nullable type default) fill value.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupingSet {
    /** Sorted, deduplicated indices into [`Aggregate::group_by`] active in this set. */
    pub keys: Vec<usize>,
}

/**
 * Group rows by typed keys and evaluate one result per bound aggregate call.
 *
 * For a plain `GROUP BY` (`grouping_sets.is_empty()`), the output is
 * `[group_keys..., agg_results...]`. For multi-set grouping (`!grouping_sets.is_empty()`),
 * the output is `[group_keys..., __grouping_id: UInt64, agg_results...]`, where
 * `__grouping_id` holds the 0-based index into `grouping_sets`.
 *
 * FILTER, per-group ORDER BY, and DISTINCT are applied before stepping each accumulator;
 * HAVING checks the finalized result row (bypassed for `totals_set_id`).
 * Empty ungrouped input (or any empty grouping set `()`) emits one row.
 */
/** Execution phase of an [`Aggregate`] operator in single-node or distributed DAG plans. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum AggregatePhase {
    /** Standard single-pass aggregation: step input rows, finalize accumulators, apply HAVING. */
    #[default]
    Single,
    /**
     * Shard-local partial aggregation: step input rows and emit raw serialized accumulator
     * state bytes (`write_state`) as `DataType::String` columns; skips `HAVING` and empty
     * ungrouped synthetic rows (deferred to [`Self::Final`]).
     */
    Partial,
    /**
     * Final distributed merge aggregation: read serialized accumulator states from input
     * columns (`merge_state`), finalize accumulators, emit `WITH TOTALS`, and apply `HAVING`.
     */
    Final,
}

#[derive(Debug, Clone)]
pub struct Aggregate {
    /** The rows to aggregate. */
    pub input: Box<PlanNode>,
    /** Whether this operator performs single-pass, partial-state, or final-merge aggregation. */
    pub phase: AggregatePhase,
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
    /**
     * Grouping sets for `GROUPING SETS`, `ROLLUP`, `CUBE`, and `WITH TOTALS`.
     * Empty for ordinary single-set `GROUP BY` (including ungrouped queries).
     * When non-empty, the operator emits an internal `__grouping_id: UInt64` column at
     * register `group_by.len()`, shifting aggregate results to `group_by.len() + 1 + j`.
     */
    pub grouping_sets: Vec<GroupingSet>,
    /**
     * Set index of the `WITH TOTALS` grand-total row inside `grouping_sets`, if any.
     * That row is emitted last and bypasses `having`.
     */
    pub totals_set_id: Option<usize>,
    /** The aggregate invocations, in output order after the group keys (and optional `__grouping_id`). */
    pub aggregates: Vec<AggregateCall>,
    /**
     * `HAVING` predicate, bound against the emitted `[group_keys..., [__grouping_id,] agg_results...]`
     * row (post-aggregation). `None` = no `HAVING`.
     */
    pub having: Option<EvalExpr>,
}

impl Aggregate {
    /** Whether this aggregate emits the internal `__grouping_id: UInt64` key column. */
    pub fn has_grouping_id(&self) -> bool {
        !self.grouping_sets.is_empty()
    }

    /** Number of leading key registers before aggregate results (`group_by.len()` + optional `__grouping_id`). */
    pub fn output_key_count(&self) -> usize {
        self.group_by.len() + usize::from(self.has_grouping_id())
    }

    /** Types of all emitted key registers (including `__grouping_id: UInt64` when multi-set). */
    pub fn output_key_types(&self) -> Cow<'_, [DataType]> {
        if !self.has_grouping_id() {
            return Cow::Borrowed(&self.group_types);
        }
        let mut types = Vec::with_capacity(self.group_types.len() + 1);
        types.extend(self.group_types.iter().cloned());
        types.push(DataType::UInt64);
        Cow::Owned(types)
    }

    /** Collations of all emitted key registers (including `Binary` for `__grouping_id`). */
    pub fn output_key_collations(&self) -> Cow<'_, [Collation]> {
        if !self.has_grouping_id() {
            return Cow::Borrowed(&self.group_collations);
        }
        let mut collations = Vec::with_capacity(self.group_collations.len() + 1);
        collations.extend(self.group_collations.iter().copied());
        collations.push(Collation::Binary);
        Cow::Owned(collations)
    }

    /** Value substituted for `group_by[key_index]` when that key is omitted from a grouping set. */
    pub fn grouping_set_fill(&self, key_index: usize) -> Value {
        let ty = &self.group_types[key_index];
        if ty.holds_null() {
            Value::Null
        } else {
            ty.default_value()
        }
    }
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
#[allow(clippy::large_enum_variant)]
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
     * A recursive CTE (`UNION ALL` or `UNION DISTINCT`): its rows are those of `seed`,
     * then those of each round of `step`, which reads the previous round's rows via
     * [`PlanNode::RecursiveScan`], until a round yields no rows. When `distinct` is true
     * (`UNION DISTINCT`), previously seen rows are deduplicated before entering the next
     * working table or output. `column_count` is the CTE's output width.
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
        /** Whether `UNION DISTINCT` deduplicates across rounds (and within the seed). */
        distinct: bool,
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
 * Compiled row-level security predicate evaluated against a single logical table row
 * (`Column(0..column_count)`).
 *
 * Any row where `expr` evaluates to `false` (`0`) or `NULL` fails the write with
 * `ErrorCode::RowPolicyViolation` (`4007`).
 */
#[derive(Debug, Clone)]
pub struct RowPolicyCheck {
    /** Bound boolean predicate over logical table columns `0..column_count`. */
    pub expr: EvalExpr,
    /** Target base table name (for diagnostics). */
    pub table: String,
    /** DML operation whose policy is being enforced (`INSERT`, `UPDATE`, or `DELETE`). */
    pub operation: coordinator_types::RowPolicyOp,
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
    /** Optional compiled `ROW POLICY` `WITH CHECK` predicate enforced on each inserted row. */
    pub rls_check: Option<RowPolicyCheck>,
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
    /** Conflict handling (`ON CONFLICT` or `REPLACE INTO`). */
    pub on_conflict: Option<ConflictPlan>,
    /** Optional `RETURNING` projection over each affected logical row (`0..column_count`). */
    pub returning: Option<ReturningPlan>,
    /** Batch slot ID capturing inserted logical rows when at least one incremental
     * materialized view depends on this table.
     */
    pub capture_batch_id: Option<usize>,
    /** Incremental materialized view delta plans triggered by rows inserted into this table. */
    pub mv_plans: Vec<MaterializedViewPlan>,
    /** SQL triggers firing on `INSERT` into this table. */
    pub triggers: TriggerHooks,
    /** SQL triggers firing on `UPDATE` when `ON CONFLICT DO UPDATE` updates a conflicting row. */
    pub conflict_update_triggers: TriggerHooks,
    /** SQL triggers firing on `DELETE` when `REPLACE INTO` removes a conflicting row. */
    pub conflict_delete_triggers: TriggerHooks,
}

/** Stream source rows into a writable external table function (`INSERT INTO FUNCTION s3/r2(...)`). */
#[derive(Debug, Clone)]
pub struct InsertFunction {
    /** Bound remote sink (`s3()` / `r2()`). */
    pub sink: std::sync::Arc<dyn coordinator_functions::TableFunctionSink>,
    /** Input relation producing rows matching `sink.schema()`. */
    pub source: Box<PlanNode>,
    /** Types of `source` rows (aligned with `sink.schema()`). */
    pub source_types: Vec<DataType>,
    /** Non-secret display label shown in `EXPLAIN`. */
    pub description: String,
}

/** Compiled SQL trigger indices grouped by timing and granularity for one DML event. */
#[derive(Debug, Clone, Default)]
pub struct TriggerHooks {
    pub before_statement: Vec<usize>,
    pub before_row: Vec<usize>,
    pub after_row: Vec<usize>,
    pub after_statement: Vec<usize>,
}

impl TriggerHooks {
    /** Whether no triggers are registered for this event. */
    pub fn is_empty(&self) -> bool {
        self.before_statement.is_empty()
            && self.before_row.is_empty()
            && self.after_row.is_empty()
            && self.after_statement.is_empty()
    }
}

/** One compiled SQL trigger stored in [`Plan::triggers`], indexed to support recursive chains. */
#[derive(Debug, Clone)]
pub struct CompiledTrigger {
    pub name: String,
    pub table_name: String,
    pub timing: coordinator_sql::TriggerTiming,
    pub level: coordinator_sql::TriggerLevel,
    /** Logical column count `N` of the target table (`OLD` occupies `0..N`, `NEW` occupies `N..2N`). */
    pub column_count: usize,
    /** Optional compiled `WHEN (cond)` guard expression. */
    pub when: Option<EvalExpr>,
    /** Logical column indices assigned via `SET NEW.<col>` (pre-populated before compiling nested DML). */
    pub set_new_columns: Vec<usize>,
    /** Ordered compiled actions in the trigger body. */
    pub body: Vec<CompiledTriggerAction>,
}

/** One compiled action inside a [`CompiledTrigger`] body. */
#[derive(Debug, Clone)]
pub enum CompiledTriggerAction {
    /** `SET NEW.col = expr` (already cast to the target column type). */
    SetNew { column_index: usize, expr: EvalExpr },
    /** `RETURN NULL` — skip the current row in a `BEFORE ROW` trigger. */
    ReturnNull,
    /** `RETURN [NEW | OLD]` — exit the current trigger early and accept the row. */
    Return,
    /** `RAISE EXCEPTION expr` — abort the statement with the evaluated message. */
    RaiseException(EvalExpr),
    /** `IF cond THEN ... [ELSIF ...] [ELSE ...] END IF`. */
    If {
        branches: Vec<(EvalExpr, Vec<CompiledTriggerAction>)>,
        else_branch: Vec<CompiledTriggerAction>,
    },
    /** Nested DML statement (`Insert`, `Update`, `Delete`, `Merge`) with `[OLD..., NEW...]` as `outer`. */
    Dml(Box<PlanNode>),
}

/** Compiled incremental materialized view delta-insert plan triggered by a source write. */
#[derive(Debug, Clone)]
pub struct MaterializedViewPlan {
    /** Materialized view name (for diagnostics and EXPLAIN). */
    pub mv_name: String,
    /** Batch slot ID in `Runtime` read by this MV's `PlanNode::InsertedBatch` leaf. */
    pub input_batch_id: usize,
    /** Compiled `Insert` writing the delta query output into the MV's target table. */
    pub insert: Box<Insert>,
}

/** Bound `RETURNING` projection for `INSERT`, `UPDATE`, `DELETE`, and `MERGE`. */
#[derive(Debug, Clone)]
pub struct ReturningPlan {
    /** Expressions evaluated per affected row. */
    pub exprs: Vec<EvalExpr>,
    /** Static output types aligned with `exprs`. */
    pub types: Vec<DataType>,
}

/** How conflicting rows are located for `ON CONFLICT` / `REPLACE INTO`. */
#[derive(Debug, Clone)]
pub enum ConflictMode {
    /** Probe `MemoryStore` `UNIQUE` constraint indexes via [`StorageTable::probe_unique_key`]. */
    UniqueProbe {
        groups: Vec<Vec<usize>>,
        collations: Vec<Vec<Collation>>,
    },
    /** Build a snapshot hash index over explicit conflict columns or `PRIMARY KEY` (`ColumnStore`). */
    SnapshotHash {
        key_columns: Vec<usize>,
        key_types: Vec<DataType>,
        key_collations: Vec<Collation>,
    },
}

/** Action executed when an incoming `INSERT`/`REPLACE` row conflicts with an existing row. */
#[derive(Debug, Clone)]
pub enum ConflictActionPlan {
    /** `ON CONFLICT DO NOTHING`: discard the conflicting row. */
    DoNothing,
    /** `REPLACE INTO`: delete the conflicting row and insert the replacement row. */
    Replace,
    /** `ON CONFLICT DO UPDATE SET ... [WHERE ...]`. */
    DoUpdate {
        /** `(target_col_index, expr)` evaluated over `[existing_row (0..N), excluded_row (N..2N)]`. */
        assignments: Vec<(usize, EvalExpr)>,
        /** Sorted, unique logical column indices modified (including dependent REALIZED columns). */
        updated_columns: Vec<usize>,
        /** Generated columns (`REALIZED` and needed `ALIAS`) recomputed after assignments. */
        derived: Vec<RowFill>,
        /** Optional `WHERE` guard over `[existing_row (0..N), excluded_row (N..2N)]`. */
        where_clause: Option<EvalExpr>,
    },
}

/** Compiled conflict-resolution plan attached to [`Insert`]. */
#[derive(Debug, Clone)]
pub struct ConflictPlan {
    pub mode: ConflictMode,
    pub action: ConflictActionPlan,
    /** `ROW POLICY` `UPDATE USING` check enforced on existing conflicting rows (`DO UPDATE`). */
    pub rls_update_using: Option<RowPolicyCheck>,
    /** `ROW POLICY` `UPDATE WITH CHECK` enforced on updated conflicting rows (`DO UPDATE`). */
    pub rls_update_check: Option<RowPolicyCheck>,
    /** `ROW POLICY` `DELETE USING` check enforced on existing conflicting rows (`REPLACE INTO`). */
    pub rls_delete_using: Option<RowPolicyCheck>,
}

/** Compiled row-addressed `UPDATE` plan supporting `WITH`, `FROM`, `CHECK`, and `RETURNING`. */
#[derive(Debug, Clone)]
pub struct UpdatePlan {
    pub table: String,
    pub db: DatabaseId,
    pub column_count: usize,
    /** Register offset where target table columns start (`0` at top-level, `outer_width` inside a trigger). */
    pub target_base: usize,
    /**
     * Input pipeline emitting `[outer..., target_cols (target_base..+N), target_locator, from_cols...]`.
     */
    pub input: Box<PlanNode>,
    /** Register index holding the target row's packed `UInt128` [`RowLocator`]. */
    pub locator_col: usize,
    /** Assignments `(target_col_index, bound_expr)` evaluated against the input row. */
    pub assignments: Vec<(usize, EvalExpr)>,
    /** Sorted, unique logical column indices modified (including dependent REALIZED columns). */
    pub updated_columns: Vec<usize>,
    /** Generated columns (`REALIZED` and needed `ALIAS`) recomputed after assignments. */
    pub derived: Vec<RowFill>,
    /** Table `CHECK` constraints enforced on every updated row. */
    pub checks: Vec<CheckConstraint>,
    /** Optional compiled `ROW POLICY` `UPDATE WITH CHECK` enforced on every updated row. */
    pub rls_check: Option<RowPolicyCheck>,
    /** `Nested` array-length constraints enforced on every updated row. */
    pub nested: Vec<NestedSizes>,
    /** Optional `RETURNING` projection evaluated over `[outer..., updated_target, locator, from_cols]`. */
    pub returning: Option<ReturningPlan>,
    /** SQL triggers firing on this `UPDATE`. */
    pub triggers: TriggerHooks,
}

/** Compiled row-addressed `DELETE` plan supporting `WITH`, `USING`, and `RETURNING`. */
#[derive(Debug, Clone)]
pub struct DeletePlan {
    pub table: String,
    pub db: DatabaseId,
    pub column_count: usize,
    /** Register offset where target table columns start (`0` at top-level, `outer_width` inside a trigger). */
    pub target_base: usize,
    /**
     * Input pipeline emitting `[outer..., target_cols (target_base..+N), target_locator, using_cols...]`.
     */
    pub input: Box<PlanNode>,
    /** Register index holding the target row's packed `UInt128` [`RowLocator`]. */
    pub locator_col: usize,
    /** Optional `RETURNING` projection evaluated over `[outer..., deleted_target, locator, using_cols]`. */
    pub returning: Option<ReturningPlan>,
    /** SQL triggers firing on this `DELETE`. */
    pub triggers: TriggerHooks,
}

/** Compiled `MERGE INTO` plan over a target-source join with ordered `WHEN` clauses. */
#[derive(Debug, Clone)]
pub struct MergePlan {
    pub table: String,
    pub db: DatabaseId,
    pub column_count: usize,
    /** Register offset where target table columns start (`0` at top-level, `outer_width` inside a trigger). */
    pub target_base: usize,
    /**
     * Input join emitting `[outer..., target_cols, target_locator, source_cols, source_marker]`.
     * `target_locator` is `NULL` when unmatched by target; `source_marker` is `NULL` when unmatched by source.
     */
    pub input: Box<PlanNode>,
    /** Register index of the target row's `UInt128` [`RowLocator`] (`Nullable(UInt128)` on outer join). */
    pub locator_col: usize,
    /** Register index of the `Bool` source-presence marker (`Nullable(Bool)` on full outer join). */
    pub source_marker_col: usize,
    /** Ordered `WHEN` branches; the first matching clause wins for each joined row. */
    pub clauses: Vec<MergeClausePlan>,
    /** Table `CHECK` constraints enforced on every `UPDATE` and `INSERT` branch. */
    pub checks: Vec<CheckConstraint>,
    /** Optional `ROW POLICY` `INSERT WITH CHECK` enforced on `WHEN NOT MATCHED THEN INSERT`. */
    pub rls_insert_check: Option<RowPolicyCheck>,
    /** Optional `ROW POLICY` `UPDATE USING` enforced on existing rows in `WHEN ... THEN UPDATE`. */
    pub rls_update_using: Option<RowPolicyCheck>,
    /** Optional `ROW POLICY` `UPDATE WITH CHECK` enforced on new rows in `WHEN ... THEN UPDATE`. */
    pub rls_update_check: Option<RowPolicyCheck>,
    /** Optional `ROW POLICY` `DELETE USING` enforced on existing rows in `WHEN ... THEN DELETE`. */
    pub rls_delete_using: Option<RowPolicyCheck>,
    /** `Nested` array-length constraints enforced on every `UPDATE` and `INSERT` branch. */
    pub nested: Vec<NestedSizes>,
    /** Optional `RETURNING` projection evaluated over the post-action row `[outer..., target, locator, source, marker]`. */
    pub returning: Option<ReturningPlan>,
    /** Batch slot ID capturing rows inserted by `WHEN NOT MATCHED THEN INSERT` for incremental MVs. */
    pub capture_batch_id: Option<usize>,
    /** Incremental materialized view delta plans triggered by rows inserted by this `MERGE`. */
    pub mv_plans: Vec<MaterializedViewPlan>,
    /** SQL triggers firing on `INSERT` branches of this `MERGE`. */
    pub insert_triggers: TriggerHooks,
    /** Statement-level `UPDATE` triggers for this `MERGE` (row-level triggers live per `MergeActionPlan::Update`). */
    pub update_triggers: TriggerHooks,
    /** SQL triggers firing on `DELETE` branches of this `MERGE`. */
    pub delete_triggers: TriggerHooks,
}

/** One compiled `WHEN` branch of a [`MergePlan`]. */
#[derive(Debug, Clone)]
pub struct MergeClausePlan {
    pub match_kind: coordinator_sql::MergeMatchKind,
    pub condition: Option<EvalExpr>,
    pub action: MergeActionPlan,
}

/** Compiled action for one [`MergeClausePlan`]. */
#[derive(Debug, Clone)]
pub enum MergeActionPlan {
    Update {
        assignments: Vec<(usize, EvalExpr)>,
        updated_columns: Vec<usize>,
        derived: Vec<RowFill>,
        /** Row-level `UPDATE` triggers matching this branch's updated columns. */
        triggers: TriggerHooks,
    },
    Delete,
    Insert {
        /** Target column indices aligned with `values`; `None` means `0..column_count`. */
        columns: Option<Vec<usize>>,
        /** Expressions evaluated against the joined row to produce the source tuple. */
        values: Vec<EvalExpr>,
        /** `Nested` fills for omitted sibling array columns. */
        nested_fills: Vec<NestedFill>,
        /** Row fills (defaults, identity `nextval`, `REALIZED`/`ALIAS` generated columns). */
        fills: Vec<RowFill>,
    },
    DoNothing,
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
    /** Exact static return type of this window function. */
    pub return_type: DataType,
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
            include_row_locator: false,
            runtime_filters: Vec::new(),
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
            triggers: Vec::new(),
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
            rls_check: None,
            nested: Vec::new(),
            nested_fills: Vec::new(),
            fills: Vec::new(),
            on_conflict: None,
            returning: None,
            capture_batch_id: None,
            mv_plans: Vec::new(),
            triggers: TriggerHooks::default(),
            conflict_update_triggers: TriggerHooks::default(),
            conflict_delete_triggers: TriggerHooks::default(),
        });
        let plan = Plan {
            root,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: true,
            generated: Vec::new(),
            triggers: Vec::new(),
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
            rls_check: None,
            nested: Vec::new(),
            nested_fills: Vec::new(),
            fills: Vec::new(),
            on_conflict: None,
            returning: None,
            capture_batch_id: None,
            mv_plans: Vec::new(),
            triggers: TriggerHooks::default(),
            conflict_update_triggers: TriggerHooks::default(),
            conflict_delete_triggers: TriggerHooks::default(),
        };
        let cloned = insert.clone();
        assert_eq!(cloned.checks.len(), 1, "the check survives the clone");
        assert_eq!(cloned.checks[0].detail, "t");
        assert!(!format!("{insert:?}").is_empty());
    }

    fn sample_input_insert() -> Insert {
        let input = PlanNode::Input {
            columns: vec![coordinator_functions::TableFunctionColumn {
                name: "a".to_string(),
                data_type: DataType::Int64,
                hidden: false,
            }],
        };
        Insert {
            table: "t".to_string(),
            db: DatabaseId::DEFAULT,
            column_count: 1,
            columns: None,
            source: Box::new(input),
            source_width: 1,
            checks: Vec::new(),
            rls_check: None,
            nested: Vec::new(),
            nested_fills: Vec::new(),
            fills: Vec::new(),
            on_conflict: None,
            returning: None,
            capture_batch_id: None,
            mv_plans: Vec::new(),
            triggers: TriggerHooks::default(),
            conflict_update_triggers: TriggerHooks::default(),
            conflict_delete_triggers: TriggerHooks::default(),
        }
    }

    fn wrap_insert_plan(insert: Insert) -> Plan {
        Plan {
            root: PlanNode::Insert(insert),
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: true,
            generated: Vec::new(),
            triggers: Vec::new(),
        }
    }

    #[test]
    fn input_supports_batches_rejects_non_composable_insert_features() {
        // Plain row-wise INSERT over input(...) supports streaming batches.
        let plain = wrap_insert_plan(sample_input_insert());
        assert!(plain.input_columns().is_some());
        assert!(plain.input_supports_batches());
        assert_eq!(
            count_input_scans(&plain.root, &plain.ctes, &plain.subqueries),
            1
        );

        // Row-level triggers compose across batches; statement-level triggers do not.
        let mut row_trig = sample_input_insert();
        row_trig.triggers.before_row.push(0);
        row_trig.triggers.after_row.push(1);
        assert!(wrap_insert_plan(row_trig).input_supports_batches());

        let mut before_stmt = sample_input_insert();
        before_stmt.triggers.before_statement.push(0);
        assert!(!wrap_insert_plan(before_stmt).input_supports_batches());

        let mut after_stmt = sample_input_insert();
        after_stmt.triggers.after_statement.push(0);
        assert!(!wrap_insert_plan(after_stmt).input_supports_batches());

        // ON CONFLICT / REPLACE INTO cannot compose across independent snapshot batches.
        let mut with_conflict = sample_input_insert();
        with_conflict.on_conflict = Some(ConflictPlan {
            mode: ConflictMode::SnapshotHash {
                key_columns: vec![0],
                key_types: vec![DataType::Int64],
                key_collations: vec![Collation::Binary],
            },
            action: ConflictActionPlan::DoNothing,
            rls_update_using: None,
            rls_update_check: None,
            rls_delete_using: None,
        });
        let conflict_plan = wrap_insert_plan(with_conflict);
        assert!(conflict_plan.input_columns().is_some());
        assert!(!conflict_plan.input_supports_batches());
        assert_eq!(
            count_input_scans(
                &conflict_plan.root,
                &conflict_plan.ctes,
                &conflict_plan.subqueries
            ),
            1
        );

        // Row-wise incremental MV still composes; aggregating MV does not.
        let mv_batch = PlanNode::InsertedBatch {
            batch_id: 0,
            types: vec![DataType::Int64],
        };
        let mut row_mv = sample_input_insert();
        row_mv.mv_plans.push(MaterializedViewPlan {
            mv_name: "mv_row".to_string(),
            input_batch_id: 0,
            insert: Box::new(Insert {
                source: Box::new(PlanNode::Project {
                    input: Box::new(mv_batch.clone()),
                    exprs: vec![EvalExpr::Column(0)],
                    types: vec![DataType::Int64],
                }),
                ..sample_input_insert()
            }),
        });
        assert!(wrap_insert_plan(row_mv).input_supports_batches());

        let mut agg_mv = sample_input_insert();
        agg_mv.mv_plans.push(MaterializedViewPlan {
            mv_name: "mv_agg".to_string(),
            input_batch_id: 0,
            insert: Box::new(Insert {
                source: Box::new(PlanNode::Aggregate(Aggregate {
                    input: Box::new(mv_batch),
                    phase: AggregatePhase::Single,
                    group_by: vec![EvalExpr::Column(0)],
                    key_limit: None,
                    group_types: vec![DataType::Int64],
                    group_collations: vec![Collation::Binary],
                    grouping_sets: Vec::new(),
                    totals_set_id: None,
                    aggregates: Vec::new(),
                    having: None,
                })),
                ..sample_input_insert()
            }),
        });
        let agg_mv_plan = wrap_insert_plan(agg_mv);
        assert!(agg_mv_plan.input_columns().is_some());
        assert!(!agg_mv_plan.input_supports_batches());
        assert_eq!(
            count_input_scans(
                &agg_mv_plan.root,
                &agg_mv_plan.ctes,
                &agg_mv_plan.subqueries
            ),
            1
        );
    }
}
