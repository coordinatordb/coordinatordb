/*! Scan leaves emit declared columns in table order. Engines choose their physical traversal. */

use coordinator_expr::EvalExpr;
use coordinator_types::DatabaseId;

#[derive(Debug, Clone)]
/** Full scan of one table, emitting exactly column_count logical values per row. */
pub struct SeqScan {
    /** The table name resolved in db. */
    pub table: String,

    /** The database selected during binding. */
    pub db: DatabaseId,

    /** The number of declared columns. */
    pub column_count: usize,
    /** Requested logical columns, or all columns when absent; unread slots stay NULL. */
    pub columns: Option<Vec<usize>>,
    /** FROM source id used to finalize this leaf's requested columns after binding. */
    pub source: Option<usize>,
    /** Emit a hidden `UInt128` [`RowLocator`] column at index `column_count` for row-addressed DML. */
    pub include_row_locator: bool,
    /** Conservative runtime join filters pushed down onto this base scan. */
    pub runtime_filters: Vec<crate::RuntimeFilterConsumer>,
}

#[derive(Debug, Clone)]
pub struct VectorProbe {
    /** Catalog generation of the vector similarity index. */
    pub index: u128,
    /** Statement-constant reference vector evaluated when the scan opens. */
    pub reference: EvalExpr,
    /** Static array element type, needed to reproduce the SQL metric's arithmetic. */
    pub reference_type: coordinator_types::DataType,
    /** Candidates requested from every local HNSW block before the global top-k. */
    pub candidates: u64,
}

#[derive(Debug, Clone)]
pub struct TextProbe {
    /** Catalog generation of the full-text index. */
    pub index: u128,
    /** Statement-constant query evaluated when the scan opens. */
    pub query: EvalExpr,
    /** Matching rows retained by the global top-k. */
    pub candidates: u64,
}

#[derive(Debug, Clone)]
pub struct QBitProbe {
    pub column: usize,
    pub reference: EvalExpr,
    pub metric: coordinator_types::VectorMetric,
    pub precision: u32,
    pub used_dims: usize,
    pub candidates: u64,
}

#[derive(Debug, Clone)]
pub struct SortingKeyScan {
    /** The base table's name. */
    pub table: String,
    /** Which database namespace the table lives in (see [`SeqScan::db`]). */
    pub db: DatabaseId,

    pub column_count: usize,
    /**
     * The columns the statement reads, as indexes into the table's columns, ascending:
     * `Some(vec![])` when it reads none (`count()`, `SELECT 1`), `None` for every column.
     * Reading an ALIAS also reads its dependencies and computes its value at scan time.
     */
    pub columns: Option<Vec<usize>>,
    /** A deterministic table-local predicate consumed by the storage scan. */
    pub prewhere: Option<EvalExpr>,
    /** Columns for which the aggregate consumes only NULL flags. */
    pub null_maps: Vec<usize>,
    /** Plain strings whose consumer can reuse values across verified repeating rows. */
    pub lengths: Vec<usize>,
    /**
     * What the `WHERE` says of the leading columns of the table's primary key (the
     * prefix of the sorting key `PRIMARY KEY` names), one term per column in key order:
     * every term but the last is [`KeyTerm::Values`], and the last may be a
     * [`KeyTerm::Range`]. Empty when the `WHERE` says nothing usable of the first key
     * column.
     */
    pub key: Vec<KeyTerm>,
    /** Alternate sorted layouts and the leading key terms implied by the storage predicate. */
    pub projection_keys: Vec<(u128, Vec<KeyTerm>)>,
    /** Compatible partial groups for the immediately enclosing aggregate. */
    pub aggregate_projection: Option<Box<AggregateProjection>>,
    /** Conjunctive pruning steps, including unions over different data skipping indexes. */
    pub indexes: Vec<coordinator_storage::IndexFilter>,
    /** Conservative partition-level pruning predicates evaluated before opening part files. */
    pub partition_filter: Vec<coordinator_storage::PartitionPredicate>,
    /** Full-text candidates scored with BM25 statistics from all available snapshot blocks. */
    pub text: Option<TextProbe>,
    /** ANN candidate selection; residual projection and top-k remain ordinary plan nodes. */
    pub vector: Option<VectorProbe>,
    /** Top-k computed over selected QBit planes before full rows are read. */
    pub qbit: Option<QBitProbe>,
    /**
     * The binder's id of the FROM source this leaf reads, which the pass run after every
     * clause is bound uses to set `columns`; `None` for a leaf built without a FROM
     * source. The executor does not read this id.
     */
    pub source: Option<usize>,
    /** Emit a hidden `UInt128` [`RowLocator`] column at index `column_count` for row-addressed DML. */
    pub include_row_locator: bool,
    /** Conservative runtime join filters pushed down onto this base scan. */
    pub runtime_filters: Vec<crate::RuntimeFilterConsumer>,
    /** Perform read-time merge folding (`FINAL` / `read_merged_final`) on merge-mode storage. */
    pub final_merge: bool,
}

/** The common input layout for stored groups and ordinary rows from uncovered parts. */
#[derive(Debug, Clone)]
pub struct AggregateProjection {
    /** Projection identity and input register for every common output register. */
    pub candidates: Vec<(u128, Vec<usize>)>,
    /** How to form the common columns from a base-table block. */
    pub inputs: Vec<ProjectionInput>,
    pub types: Vec<coordinator_types::DataType>,
    /** Predicate over grouping keys in the common layout, evaluated before merging. */
    pub filter: Option<EvalExpr>,
    /** The same final grouping and HAVING, bound over the common layout. */
    pub merge: crate::Aggregate,
}

impl AggregateProjection {
    pub fn ids(&self) -> Vec<u128> {
        self.candidates.iter().map(|(id, _)| *id).collect()
    }

    pub fn base_columns(&self) -> Vec<usize> {
        let mut columns = self
            .inputs
            .iter()
            .filter_map(|input| match *input {
                ProjectionInput::Column(i) | ProjectionInput::Count(Some(i)) => Some(i),
                ProjectionInput::Count(None) => None,
            })
            .collect::<Vec<_>>();
        columns.sort_unstable();
        columns.dedup();
        columns
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ProjectionInput {
    Column(usize),
    Count(Option<usize>),
}

/** A schema-aware table-function scan with optional lazy column projection. */
#[derive(Debug, Clone)]
pub struct TableFunctionScan {
    pub function: coordinator_functions::BoundTableFunction,
    /** Requested logical columns; unrequested positions remain NULL. */
    pub columns: Option<Vec<usize>>,
    /** FROM source id used to finalize the projection after binding. */
    pub source: Option<usize>,
    /** Trivial row limit available to block-wise generated sources. */
    pub block_size: Option<usize>,
}

/**
 * Scan of a table of the `system` database (`system.table_catalog`, ...): the rows the table
 * computes from the connection when the scan opens, object by object.
 *
 * `keys` are what the `WHERE` says of the table's key columns (`database_name`, `table_name`,
 * `object_name`): the table lists only the objects whose names they allow, so a query about
 * one table does not read the others. The whole `WHERE` stays a
 * [`Filter`](crate::PlanNode::Filter) above the scan. The row is the table's columns,
 * `ALIAS` columns included (width `column_count`); a column outside `columns` is NULL,
 * never computed.
 *
 * # Examples
 *
 * `SELECT object_name FROM system.table_catalog WHERE database_name = 'main'`: the table lists the objects
 * of `main` only and computes their names.
 *
 * ```
 * use coordinator_expr::EvalExpr;
 * use coordinator_plan::{SystemKey, SystemTableScan};
 * use coordinator_types::Value;
 *
 * let scan = SystemTableScan {
 *     table: coordinator_system::lookup("table_catalog").unwrap(),
 *     column_count: 44,
 *     keys: vec![SystemKey { column: 0, values: vec![EvalExpr::Literal(Value::string("main"))] }],
 *     columns: Some(vec![1]),
 *     source: 0,
 * };
 * assert_eq!(scan.table.table().columns()[scan.keys[0].column].name, "database_name");
 * ```
 */
#[derive(Debug, Clone)]
pub struct SystemTableScan {
    /** The system table. */
    pub table: coordinator_system::SystemTableId,
    /** The emitted row width: the table's columns, `ALIAS` columns included. */
    pub column_count: usize,
    /**
     * One term per conjunct of the `WHERE` that names values of a key column
     * (`database_name = 'd'`, `object_name IN ('a', 'b')`); the table lists the objects every term
     * allows. A term on an `ALIAS` column names the column it repeats.
     */
    pub keys: Vec<SystemKey>,
    /**
     * The columns the statement reads, ascending: `Some(vec![])` when it reads none,
     * `None` for every column (until the pass run after every clause is bound sets it).
     */
    pub columns: Option<Vec<usize>>,
    /** The binder's id of the FROM source this leaf reads, which that pass looks up. */
    pub source: usize,
}

/**
 * What one conjunct of the `WHERE` says of a key column of a [`SystemTableScan`]: the
 * column equals one of `values`, each an expression of no column (a literal, a
 * parameter, a runtime value) of type `String`, evaluated once when the scan opens. A
 * value that is NULL allows no name.
 */
#[derive(Debug, Clone)]
pub struct SystemKey {
    /** The key column's position in the table. */
    pub column: usize,
    /** The names it may equal. */
    pub values: Vec<EvalExpr>,
}

/**
 * What the `WHERE` says of one primary key column, for a [`SortingKeyScan`]. The values
 * are evaluated once, when the scan opens: each is a literal of the column's type, or an
 * expression of no column (a runtime value) that gives a value of the column's type, or
 * NULL, which no row's key equals.
 */
#[derive(Debug, Clone)]
pub enum KeyTerm {
    /** Alternative literal key prefixes. This is the sole term when present. */
    Union(Vec<Vec<KeyTerm>>),
    /**
     * The column equals one of these values (`k = v`, `k IN (v1, v2)`). No value left
     * after the NULLs are dropped means no row can pass.
     */
    Values(Vec<EvalExpr>),
    /**
     * The column lies between `low` and `high` (`<`, `<=`, `>`, `>=`, `BETWEEN`); `None`
     * for an open end. A bound that evaluates to NULL means no row can pass.
     */
    Range {
        low: Option<RangeBound>,
        high: Option<RangeBound>,
    },
}

#[derive(Debug, Clone)]
pub struct RangeBound {
    /** The bound expression, evaluated once before the scan begins. */
    pub value: EvalExpr,
    /** `true` for a closed bound (`>=` / `<=`), `false` for an open one (`>` / `<`). */
    pub inclusive: bool,
}
