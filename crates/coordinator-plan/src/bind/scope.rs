/*!
 * Resolve query columns into registers of the row being evaluated. Every source
 * occupies exactly its column count, starting at its assigned base. Grouping maps
 * input columns to group-key registers; correlated subqueries retain their outer prefix.
 */

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

use coordinator_catalog::{ColumnDef, TableDef};
use coordinator_expr::{AggregateCall, EvalExpr};
use coordinator_sql::{Expr, WindowSpec};
use coordinator_types::{
    Collation, DataType, DatabaseId, Error, ErrorCode, Result, split_nested_name,
};

use crate::bind::typed::Bound;

use crate::plan::WindowFunc;

thread_local! {
    /** Type/name probes must not request values from scans, particularly unused ALIASes. */
    static PROBING_COLUMNS: Cell<bool> = const { Cell::new(false) };
}

/** Restore a nested probe's previous mode, including when binding unwinds. */
struct ColumnProbe(bool);
impl Drop for ColumnProbe {
    fn drop(&mut self) {
        PROBING_COLUMNS.set(self.0);
    }
}

/**
 * One synthetic column of a derived table (a subquery in FROM) or a CTE: the output
 * name the inner SELECT produces, the type of the inner result expression it maps to,
 * and the collation an outer comparison operand takes from it. A derived table has no
 * catalog [`TableDef`], so its columns are carried here directly rather than borrowed
 * from the schema.
 *
 * Native comparison operands use byte ordering. The FROM compiler
 * (`crate::compile::from::derived_schema`) carries it together with each type.
 */
#[derive(Debug, Clone)]
pub struct SynthCol {
    /** The output column name the inner SELECT produces. */
    pub name: String,
    /** Native comparison ordering. */
    pub collation: Collation,
    /** The column's static type: the type of the inner result expression it maps to. */
    pub data_type: DataType,
    /**
     * Whether this column is resolvable by name but excluded from `*` expansion
     * and NATURAL/USING join matching. System aliases use this flag; ordinary derived
     * and CTE columns are visible (`false`).
     */
    pub hidden: bool,
    /**
     * Optional explicit register index overriding `source.base + col_idx`.
     * Used when unaliased `ARRAY JOIN col` shadows an input column with the expanded
     * element appended at a later register while keeping its name, qualifier, and `*` order.
     */
    pub register: Option<usize>,
}

/**
 * One step's pairing of a NATURAL/USING join column coalesced into a single output
 * column. For USING/NATURAL joins, a shared USING/NATURAL column appears EXACTLY
 * ONCE in the join output: its unqualified name resolves to the value of whichever side
 * is present (the left for INNER/LEFT, the right where the left is the NULL-extended
 * outer side), and the right copy is omitted from `*` expansion. A QUALIFIED reference
 * (`right_table.col`) still reaches the right copy directly; only the unqualified name
 * and unqualified `*` are affected. `collation` is the left column's, used when the
 * coalesced column is a comparison operand (all same-name entries share `left`, so the
 * left metadata is the single anchor).
 *
 * This is ONE join step: a chain (`a JOIN b USING(x) JOIN c USING(x)`) records one entry
 * per step (`{x: a.x,b.x}`, `{x: a.x,c.x}`), so the runtime VALUE of the shared column is
 * `COALESCE` over EVERY same-name entry's registers, NOT just this one pair — see
 * [`Scope::coalesced_regs`] / [`Scope::coalesced_value`], the single home of that fold
 * that all value sites route through. (A two-table join is the single-entry case,
 * `COALESCE(left, right)`.)
 */
#[derive(Debug, Clone)]
pub struct Coalesced {
    /** The shared column name (case-insensitive). */
    pub name: String,
    /**
     * Register of this step's left side's copy (the fold's preferred operand; all
     * same-name entries in a chain share this left register).
     */
    pub left: usize,
    /** Register of this step's right side's copy (a fold fallback operand). */
    pub right: usize,
    /** The left column's collation, for when the coalesced column is a comparison operand. */
    pub collation: Collation,
    /**
     * The static type of the unqualified shared column: [`Self::key_type`], made
     * `Nullable` for a FULL join (either copy may be the NULL-extended one).
     */
    pub data_type: DataType,
    /**
     * The common type both copies are converted to (the engine's USING rule): the least
     * supertype of the left copy's type (the previous step's key type in a chain) and the
     * right copy's, as this join step sees them. A qualified reference to either copy has
     * this type, made `Nullable` when its source is NULL-extended.
     */
    pub key_type: DataType,
}

impl Coalesced {
    /** Shift register references by `delta` (for placing a `FROM`/`USING` subtree after target columns). */
    pub(crate) fn shifted(&self, delta: usize) -> Self {
        Self {
            name: self.name.clone(),
            left: self.left + delta,
            right: self.right + delta,
            collation: self.collation,
            data_type: self.data_type.clone(),
            key_type: self.key_type.clone(),
        }
    }
}

/**
 * The columns of one base-table source a statement reads, marked while the binder
 * resolves the statement: a by-name reference marks its column (`column_in_source`, the
 * one by-name path), and a `*` marks the visible columns it expands. A scan reads
 * the marked columns plus any ALIAS dependencies. Name probes suppress these marks
 * until binding selects the reading that the statement actually uses.
 *
 * A source and the local copies a parenthesized join makes of it share one `ColumnUse`
 * (see `Source::adopt_compiled`), and its `id` names the scan leaves built for it.
 *
 * [`SortingKeyScan::columns`]: crate::SortingKeyScan::columns
 */
#[derive(Debug)]
pub struct ColumnUse {
    /** Distinct for every `ColumnUse` the process makes: what a scan leaf names its source by. */
    id: usize,
    /** One flag per column of the table, in `CREATE TABLE` order. */
    marked: RefCell<Vec<bool>>,
}

impl ColumnUse {
    /** A new, unmarked `ColumnUse` for a table of `columns` columns, with an id of its own. */
    fn new(columns: usize) -> ColumnUse {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        ColumnUse {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            marked: RefCell::new(vec![false; columns]),
        }
    }

    /** The id scan leaves name this source by ([`SortingKeyScan::source`](crate::SortingKeyScan::source)). */
    pub fn id(&self) -> usize {
        self.id
    }

    /** Mark the column at `i`. */
    fn mark(&self, i: usize) {
        if PROBING_COLUMNS.get() {
            return;
        }
        if let Some(flag) = self.marked.borrow_mut().get_mut(i) {
            *flag = true;
        }
    }

    /**
     * The marked columns' indexes, ascending: what the scan of a system table computes
     * (see [`SystemSource`]).
     */
    pub fn marked(&self) -> Vec<usize> {
        let marked = self.marked.borrow();
        (0..marked.len()).filter(|&i| marked[i]).collect()
    }

    /**
     * Requested logical column indexes, ascending. Scan cursors add the dependencies
     * of requested ALIAS columns before reading storage.
     *
     * # Examples
     *
     * ```ignore
     * // SELECT b FROM t, where t(a Int64, b String, v Int64 ALIAS a + 1)
     * assert_eq!(used.columns(&t), Some(vec![1]));
     * // SELECT v FROM t
     * assert_eq!(used.columns(&t), Some(vec![2]));
     * ```
     */
    pub fn columns(&self, _table: &TableDef) -> Option<Vec<usize>> {
        Some(self.marked())
    }
}

/**
 * What a [`Source::Derived`] that reads a table of the `system` database carries beyond
 * its columns: the table, and the columns the statement reads of it, marked as for a
 * base table, so the scan computes only those.
 */
#[derive(Debug, Clone)]
pub struct SystemSource {
    /** The system table. */
    pub table: coordinator_system::SystemTableId,
    /** The columns the statement reads; its id names the scan leaf's source. */
    pub used: Rc<ColumnUse>,
}

/** Compiled right-hand plan of a `LATERAL` subquery or table function attached to a `Source::Derived`. */
#[derive(Debug, Clone)]
pub struct LateralCompiled {
    pub right: crate::LateralRight,
    pub right_types: Vec<DataType>,
    pub correlated_cols: Vec<usize>,
    pub deterministic: bool,
}

/** A base table or derived relation. Each occupies exactly its typed columns in the combined row.*/
#[allow(clippy::large_enum_variant)]
pub enum Source<'a> {
    /** A catalog relation whose columns occupy one register each, starting at base. */
    BaseTable {
        /** The name a qualified reference (`name.col`) must match (case-insensitive). */
        exposed_name: String,
        /** The table's schema (borrowed from the catalog — never copied). */
        table: &'a TableDef,
        /** The resolved Atomic database identifier; temporary sources use DatabaseId::TEMPORARY. */
        db: DatabaseId,
        /** Register offset of this source's first column in the combined row. */
        base: usize,
        /** Whether an outer join NULL-extends this source (see [`Source::mark_null_extended`]). */
        null_extended: bool,
        /** The columns the statement reads (see [`ColumnUse`]). */
        used: Rc<ColumnUse>,
    },
    /** A derived relation with one register for each synthetic column. */
    Derived {
        /**
         * The qualifier (`alias.col`) this source answers to (empty for an unaliased
         * subquery, whose columns are still visible unqualified).
         */
        exposed_name: String,
        /** The synthetic output columns, in order. */
        columns: Vec<SynthCol>,
        /** Register offset of this source's first column in the combined row. */
        base: usize,
        /** Whether an outer join NULL-extends this source (see [`Source::mark_null_extended`]). */
        null_extended: bool,
        /**
         * The `Plan::ctes` id of this source's compiled body, for a `FROM (SELECT …)` or a
         * view compiled while the FROM was resolved (its columns then carry the body's
         * types); `None` for a CTE reference, a table-valued function, and a
         * binding-only scope.
         */
        materialized: Option<usize>,
        /**
         * The table of the `system` database this source reads (`FROM system.table_catalog`),
         * whose scan leaf is a `SystemTableScan`; `None` for every other derived source.
         * Its `ALIAS` columns are the hidden columns: found by name, skipped by `*`.
         */
        system: Option<SystemSource>,
        /** The bound table function retained for the execution phase. */
        function: Option<coordinator_functions::BoundTableFunction>,
        /** Compiled lateral subquery or dynamic table function, when this leaf is `LATERAL`. */
        lateral: Option<Box<LateralCompiled>>,
        /** Columns read by a schema-aware table-function leaf. */
        used: Rc<ColumnUse>,
    },
}

impl<'a> Source<'a> {
    /** Build a typed derived relation with its first column at base.*/
    pub fn derived(exposed_name: String, columns: Vec<SynthCol>, base: usize) -> Source<'a> {
        let used = Rc::new(ColumnUse::new(columns.len()));
        Source::Derived {
            exposed_name,
            columns,
            base,
            null_extended: false,
            materialized: None,
            system: None,
            function: None,
            lateral: None,
            used,
        }
    }

    /** Build a `Derived` source backed by a compiled `LATERAL` subquery or table function. */
    pub(crate) fn lateral_source(
        exposed_name: String,
        columns: Vec<SynthCol>,
        base: usize,
        compiled: LateralCompiled,
    ) -> Source<'a> {
        let used = Rc::new(ColumnUse::new(columns.len()));
        Source::Derived {
            exposed_name,
            columns,
            base,
            null_extended: false,
            materialized: None,
            system: None,
            function: None,
            lateral: Some(Box::new(compiled)),
            used,
        }
    }

    /** Return the compiled `LATERAL` descriptor when this source is a lateral leaf. */
    pub(crate) fn lateral_compiled(&self) -> Option<&LateralCompiled> {
        match self {
            Source::Derived { lateral, .. } => lateral.as_deref(),
            Source::BaseTable { .. } => None,
        }
    }

    /**
     * Construct the `Derived` source of system table `table` (`FROM system.table_catalog`),
     * exposed as `exposed_name`, at register `base`: one column per column of the table,
     * of its type with BINARY collation, its `ALIAS` columns hidden (the engine's
     * `SELECT *` skips them).
     */
    pub fn system(
        exposed_name: String,
        table: coordinator_system::SystemTableId,
        base: usize,
    ) -> Source<'a> {
        let schema = table.table().columns();
        let columns = schema
            .iter()
            .map(|c| SynthCol {
                name: c.name.to_string(),
                collation: Collation::Binary,
                data_type: c.data_type(),
                hidden: c.alias_of.is_some(),
                register: None,
            })
            .collect();
        let used = Rc::new(ColumnUse::new(schema.len()));
        Source::Derived {
            exposed_name,
            columns,
            base,
            null_extended: false,
            materialized: None,
            system: Some(SystemSource {
                table,
                used: Rc::clone(&used),
            }),
            function: None,
            lateral: None,
            used,
        }
    }

    /**
     * Construct a `Derived` source whose body is already compiled into `Plan::ctes[id]`
     * (a `FROM (SELECT …)` subquery or a view); otherwise as [`Source::derived`].
     */
    pub fn table_function(
        exposed_name: String,
        columns: Vec<SynthCol>,
        base: usize,
        function: coordinator_functions::BoundTableFunction,
    ) -> Source<'a> {
        let used = Rc::new(ColumnUse::new(columns.len()));
        Source::Derived {
            exposed_name,
            columns,
            base,
            null_extended: false,
            materialized: None,
            system: None,
            function: Some(function),
            lateral: None,
            used,
        }
    }

    pub fn materialized(
        exposed_name: String,
        columns: Vec<SynthCol>,
        base: usize,
        id: usize,
    ) -> Source<'a> {
        let used = Rc::new(ColumnUse::new(columns.len()));
        Source::Derived {
            exposed_name,
            columns,
            base,
            null_extended: false,
            materialized: Some(id),
            system: None,
            function: None,
            lateral: None,
            used,
        }
    }

    /**
     * Take over the compiled body of `compiled` — its `Plan::ctes` id and its columns'
     * types — where `compiled` is this same FROM leaf resolved with a context (see
     * `compile::from::resolve_from`). A parenthesized sub-join re-resolves its leaves
     * catalog-only to lay them out at register 0, then adopts what the enclosing FROM
     * compiled. A base table takes over the enclosing source's [`ColumnUse`], so what the
     * sub-join's `ON` reads is marked where the scan of the source looks. A pair of
     * sources of different kinds is left unchanged.
     */
    pub(crate) fn adopt_compiled(&mut self, compiled: &Source) {
        match (self, compiled) {
            (
                Source::Derived {
                    columns,
                    materialized,
                    system,
                    function,
                    used,
                    ..
                },
                Source::Derived {
                    columns: from,
                    materialized: id,
                    system: enclosing,
                    function: enclosing_function,
                    used: enclosing_used,
                    ..
                },
            ) => {
                *materialized = *id;
                *function = enclosing_function.clone();
                *used = Rc::clone(enclosing_used);
                for (col, src) in columns.iter_mut().zip(from) {
                    col.data_type = src.data_type.clone();
                }
                if let (Some(mine), Some(enclosing)) = (system, enclosing) {
                    mine.used = Rc::clone(&enclosing.used);
                }
            }
            (
                Source::BaseTable { used, .. },
                Source::BaseTable {
                    used: enclosing, ..
                },
            ) => *used = Rc::clone(enclosing),
            _ => {}
        }
    }

    /**
     * The `Plan::ctes` id of this source's compiled body (see [`Source::materialized`]),
     * or `None` for a base table and any other derived source.
     */
    pub fn materialized_id(&self) -> Option<usize> {
        match self {
            Source::Derived { materialized, .. } => *materialized,
            Source::BaseTable { .. } => None,
        }
    }

    /**
     * Construct a `BaseTable` source over `table` in the namespace `db`, exposed as
     * `exposed_name`, with its first column at register `base` and not NULL-extended.
     * The single builder for the variant, like [`Source::derived`].
     */
    pub fn base_table(
        exposed_name: String,
        table: &'a TableDef,
        db: DatabaseId,
        base: usize,
    ) -> Source<'a> {
        let used = Rc::new(ColumnUse::new(table.columns.len()));
        Source::BaseTable {
            exposed_name,
            table,
            db,
            base,
            null_extended: false,
            used,
        }
    }

    /** Build the typed target relation used to bind a native mutation; its row width is the column count. */
    pub fn dml_target(
        exposed_name: String,
        table: &'a TableDef,
        db: DatabaseId,
        base: usize,
    ) -> Source<'a> {
        Self::base_table(exposed_name, table, db, base)
    }

    /** The system table this source reads and the columns read of it (see [`SystemSource`]). */
    pub fn system_source(&self) -> Option<&SystemSource> {
        match self {
            Source::Derived { system, .. } => system.as_ref(),
            Source::BaseTable { .. } => None,
        }
    }

    /** The columns the statement reads of a base or schema-aware derived source. */
    pub fn column_use(&self) -> Option<&ColumnUse> {
        match self {
            Source::BaseTable { used, .. } | Source::Derived { used, .. } => Some(used),
        }
    }

    /**
     * Mark this source as NULL-extended by an outer join: the right side of a LEFT
     * JOIN, the left side of a RIGHT JOIN, either side of a FULL JOIN. A reference to
     * one of its columns then has the column's type made `Nullable` (or kept, for a
     * type that cannot be inside `Nullable`), as under the engine's `join_use_nulls = 1`.
     */
    pub fn mark_null_extended(&mut self) {
        match self {
            Source::BaseTable { null_extended, .. } | Source::Derived { null_extended, .. } => {
                *null_extended = true
            }
        }
    }

    /** Whether an outer join NULL-extends this source (see [`Source::mark_null_extended`]). */
    pub fn is_null_extended(&self) -> bool {
        match self {
            Source::BaseTable { null_extended, .. } | Source::Derived { null_extended, .. } => {
                *null_extended
            }
        }
    }

    /**
     * The type a reference to a column of this source has, given the column's own type
     * `ty`: `ty` made `Nullable` when the source is NULL-extended, `ty` otherwise.
     */
    fn reference_type(&self, ty: DataType) -> DataType {
        if self.is_null_extended() {
            ty.make_nullable()
        } else {
            ty
        }
    }

    /** The qualifier a `name.col` reference must match (case-insensitive). */
    pub fn exposed_name(&self) -> &str {
        match self {
            Source::BaseTable { exposed_name, .. } | Source::Derived { exposed_name, .. } => {
                exposed_name
            }
        }
    }

    /** The register offset where this source's first column begins. */
    pub fn base(&self) -> usize {
        match self {
            Source::BaseTable { base, .. } | Source::Derived { base, .. } => *base,
        }
    }

    /**
     * The database namespace this source's rows come from. A `Derived` source has no
     * base table (its rows are materialized in-engine), so it reports `DatabaseId::DEFAULT` —
     * the value is only consumed when building a `BaseTable`'s access-path node.
     */
    pub fn db(&self) -> DatabaseId {
        match self {
            Source::BaseTable { db, .. } => *db,
            Source::Derived { .. } => DatabaseId::DEFAULT,
        }
    }

    /** The number of columns emitted by this source; every column has one register.*/
    pub fn width(&self) -> usize {
        match self {
            Source::BaseTable { table, .. } => table.columns.len(),
            Source::Derived { columns, .. } => columns.len(),
        }
    }

    /**
     * Clone this source with all register indices shifted forward by `delta`, sharing the
     * underlying [`ColumnUse`] so column marks propagate back to the scan leaves.
     */
    pub(crate) fn shifted(&self, delta: usize) -> Self {
        match self {
            Source::BaseTable {
                exposed_name,
                table,
                db,
                base,
                null_extended,
                used,
            } => Source::BaseTable {
                exposed_name: exposed_name.clone(),
                table,
                db: *db,
                base: base + delta,
                null_extended: *null_extended,
                used: Rc::clone(used),
            },
            Source::Derived {
                exposed_name,
                columns,
                base,
                null_extended,
                materialized,
                system,
                function,
                lateral,
                used,
            } => Source::Derived {
                exposed_name: exposed_name.clone(),
                columns: columns
                    .iter()
                    .map(|c| SynthCol {
                        register: c.register.map(|r| r + delta),
                        ..c.clone()
                    })
                    .collect(),
                base: base + delta,
                null_extended: *null_extended,
                materialized: *materialized,
                system: system.clone(),
                function: function.clone(),
                lateral: lateral.clone(),
                used: Rc::clone(used),
            },
        }
    }

    /** The types of all registers of this source, in column order.*/
    pub fn register_types(&self) -> Vec<DataType> {
        match self {
            Source::BaseTable { table, .. } => {
                let types: Vec<DataType> =
                    table.columns.iter().map(|c| c.data_type.clone()).collect();
                types
            }
            Source::Derived { columns, .. } => {
                columns.iter().map(|c| c.data_type.clone()).collect()
            }
        }
    }

    /** Map a source column index to its register in the combined input row.*/
    fn column_register(&self, i: usize) -> usize {
        match self {
            Source::BaseTable { base, .. } => *base + i,
            Source::Derived { base, columns, .. } => columns[i].register.unwrap_or(*base + i),
        }
    }

    /**
     * Shadow the column at register `orig_reg` with the expanded element column at
     * `new_reg` (`ARRAY JOIN col` without an alias). Preserves the source's exposed
     * qualifier, column order for `*`, and shared [`ColumnUse`] tracker.
     */
    pub(crate) fn shadow_register(
        &mut self,
        orig_reg: usize,
        new_reg: usize,
        new_type: DataType,
        new_collation: Collation,
    ) -> Result<bool> {
        match self {
            Source::BaseTable {
                exposed_name,
                table,
                base,
                null_extended,
                used,
                ..
            } => {
                if orig_reg < *base || orig_reg >= *base + table.columns.len() {
                    return Ok(false);
                }
                let target_idx = orig_reg - *base;
                let mut cols = Vec::with_capacity(table.columns.len());
                for (i, col) in table.columns.iter().enumerate() {
                    let collation = base_column_collation(table, i)?;
                    let ty = if *null_extended {
                        col.data_type.make_nullable()
                    } else {
                        col.data_type.clone()
                    };
                    cols.push(SynthCol {
                        name: col.name.clone(),
                        collation,
                        data_type: ty,
                        hidden: col.generated.is_some(),
                        register: Some(*base + i),
                    });
                }
                cols[target_idx].register = Some(new_reg);
                cols[target_idx].data_type = new_type;
                cols[target_idx].collation = new_collation;
                *self = Source::Derived {
                    exposed_name: exposed_name.clone(),
                    columns: cols,
                    base: *base,
                    null_extended: false,
                    materialized: None,
                    system: None,
                    function: None,
                    lateral: None,
                    used: Rc::clone(used),
                };
                Ok(true)
            }
            Source::Derived {
                base,
                columns,
                null_extended,
                ..
            } => {
                let mut target_idx = None;
                for (i, col) in columns.iter().enumerate() {
                    let reg = col.register.unwrap_or(*base + i);
                    if reg == orig_reg {
                        target_idx = Some(i);
                        break;
                    }
                }
                let Some(target_idx) = target_idx else {
                    return Ok(false);
                };
                if *null_extended {
                    for (i, col) in columns.iter_mut().enumerate() {
                        if i != target_idx {
                            col.data_type = col.data_type.make_nullable();
                        }
                    }
                    *null_extended = false;
                }
                columns[target_idx].register = Some(new_reg);
                columns[target_idx].data_type = new_type;
                columns[target_idx].collation = new_collation;
                Ok(true)
            }
        }
    }

    /** Visible column registers and names in schema order; ALIAS system columns are omitted.*/
    fn star_columns(&self) -> Vec<(usize, String)> {
        match self {
            Source::BaseTable { table, used, .. } => {
                for (i, column) in table.columns.iter().enumerate() {
                    if column.generated.is_none() {
                        used.mark(i);
                    }
                }
                table
                    .columns
                    .iter()
                    .enumerate()
                    .filter(|(_, col)| col.generated.is_none())
                    .map(|(i, col)| (self.column_register(i), col.name.clone()))
                    .collect()
            }
            // A hidden derived column is excluded from wildcard expansion,
            // in source order; `enumerate` before the filter keeps each surviving
            // column's original index so `column_register` still maps it to `base + i`.
            Source::Derived {
                columns,
                system,
                used,
                ..
            } => columns
                .iter()
                .enumerate()
                .filter(|(_, col)| !col.hidden)
                .map(|(i, col)| {
                    used.mark(i);
                    mark_system_column(system, i);
                    (self.column_register(i), col.name.clone())
                })
                .collect(),
        }
    }

    /**
     * Like [`Self::star_columns`] but additionally surfacing each column's collation and
     * type — what a bare reference to that column carries. A derived table's `*` columns
     * are bare column references, so they inherit these; the FROM compiler uses this to
     * give a `SELECT *` derived schema the inner columns' collations and types.
     *
     * The register + name + hidden-column set is IDENTICAL to [`Self::star_columns`] (both
     * map column `i` through [`Self::column_register`] and skip hidden columns), so a `*`
     * name list and its metadata list stay in lockstep.
     *
     * # Errors
     *
     * A malformed source definition is an internal error.
     */
    fn star_columns_full(&self) -> Result<Vec<StarColumn>> {
        match self {
            Source::BaseTable { table, used, .. } => {
                for (i, column) in table.columns.iter().enumerate() {
                    if column.generated.is_none() {
                        used.mark(i);
                    }
                }
                table
                    .columns
                    .iter()
                    .enumerate()
                    .filter(|(_, col)| col.generated.is_none())
                    .map(|(i, col)| {
                        let collation = base_column_collation(table, i)?;
                        let ty = self.reference_type(base_column_type(table, i));
                        Ok((self.column_register(i), col.name.clone(), collation, ty))
                    })
                    .collect()
            }
            Source::Derived {
                columns,
                system,
                used,
                ..
            } => Ok(columns
                .iter()
                .enumerate()
                .filter(|(_, col)| !col.hidden)
                .map(|(i, col)| {
                    used.mark(i);
                    mark_system_column(system, i);
                    let ty = self.reference_type(col.data_type.clone());
                    (self.column_register(i), col.name.clone(), col.collation, ty)
                })
                .collect()),
        }
    }

    /** Whether this source has a visible column of the supplied name.*/
    pub fn has_column(&self, name: &str) -> bool {
        match self {
            Source::BaseTable { table, .. } => table
                .columns
                .iter()
                .any(|c| c.name.eq_ignore_ascii_case(name)),
            Source::Derived { columns, .. } => columns
                .iter()
                .any(|c| !c.hidden && c.name.eq_ignore_ascii_case(name)),
        }
    }

    /** Visible names for NATURAL and USING join-key matching.*/
    pub fn column_names(&self) -> Vec<&str> {
        match self {
            Source::BaseTable { table, .. } => {
                table.columns.iter().map(|c| c.name.as_str()).collect()
            }
            Source::Derived { columns, .. } => columns
                .iter()
                .filter(|c| !c.hidden)
                .map(|c| c.name.as_str())
                .collect(),
        }
    }

    /** Resolve a named column within this source, keeping its type and register.*/
    pub fn column(&self, name: &str) -> Result<Option<ResolvedColumn>> {
        column_in_source(self, name)
    }
}

/**
 * A resolved column reference: the register to read, the collation the binder needs
 * when this column is a comparison operand, and the reference's static type.
 */
#[derive(Debug, Clone)]
pub struct ResolvedColumn {
    /** The register the column's value is read from. */
    pub reg: usize,
    /** The column's collating sequence as a comparison operand. */
    pub collation: Collation,
    /**
     * The reference's static type: the column's, made `Nullable` when an outer join
     * NULL-extends its source.
     */
    pub data_type: DataType,
    /**
     * Component registers for an unqualified NATURAL/USING coalesced column (local or
     * inherited through a parent scope), cleared when remapped to a single post-aggregate
     * group-key register.
     */
    pub(crate) coalesced_regs: Option<Vec<usize>>,
}

impl ResolvedColumn {
    /** Expression reading this column's value (`COALESCE` across USING/NATURAL copies when set). */
    fn value_expr(&self) -> EvalExpr {
        match &self.coalesced_regs {
            Some(regs) => fold_coalesce(regs.clone()),
            None => EvalExpr::Column(self.reg),
        }
    }
}

/**
 * The columns visible to an expression. `parent` links to an enclosing query's
 * scope so a subquery can reference outer columns (a correlated subquery);
 * `grouping`, when set, redirects binding to the post-aggregate
 * `[group_keys.., agg_results..]` layout.
 *
 * A scope borrows everything it sees; build one per binding context with
 * [`Scope::new`] / [`Scope::with_parent`] (or a struct literal for NATURAL/USING joins).
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::{Catalog, CatalogSnapshot, table_def_from_ast};
 * use coordinator_plan::{Scope, Source};
 * use coordinator_sql::{parse, Statement};
 * use coordinator_types::{DataType, DatabaseId};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let mut tables = Vec::new();
 * for sql in ["CREATE TABLE t(a Int64, b String)", "CREATE TABLE u(id Int64, a String)"] {
 *     let Statement::CreateTable(stmt) = &parse(sql)?.statements[0] else { unreachable!() };
 *     tables.push(table_def_from_ast(stmt, None)?);
 * }
 * let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, tables);
 * let sources = [
 *     Source::base_table("t".into(), catalog.table("t")?.unwrap(), DatabaseId::DEFAULT, 0),
 *     Source::base_table("u".into(), catalog.table("u")?.unwrap(), DatabaseId::DEFAULT, 2),
 * ];
 * let scope = Scope::new(&sources);
 * assert_eq!(scope.total_width(), 4);
 * assert_eq!(scope.resolve_column(None, "b")?.reg, 1);
 * assert_eq!(scope.resolve_column(Some("u"), "a")?.reg, 3);
 * let id = scope.resolve_column(None, "id")?;
 * assert_eq!((id.reg, id.data_type), (2, DataType::Int64));
 * assert!(scope.resolve_column(None, "a").is_err());
 * # Ok(())
 * # }
 * ```
 */
/**
 * Active parameter bindings while lowering the body of a global SQL user-defined
 * scalar function. Unqualified identifiers resolve strictly against `params` (never
 * leaking caller table columns), and `outer_row_width` preserves the caller's row width
 * so nested lambdas place their parameters above any register captured in a bound argument.
 */
pub struct UdfFrame<'a> {
    /** Declared parameter names paired with their caller-bound expressions. */
    pub params: &'a [(&'a str, Bound)],
    /** Register width of the caller's row; nested lambdas allocate parameters starting here. */
    pub outer_row_width: usize,
}

pub struct Scope<'a> {
    /** The FROM-clause sources, each at its own register `base`. */
    pub sources: &'a [Source<'a>],
    /**
     * NATURAL/USING columns coalesced into a single output column (empty for a query
     * with no such join). An unqualified reference to a name here resolves to
     * `COALESCE(left, right)` and is unambiguous despite appearing in both sides, and
     * its right copy is dropped from unqualified `*` expansion. See `Coalesced`.
     */
    pub coalesced: &'a [Coalesced],
    /**
     * The enclosing query's scope, for correlated references; `None` at the top level.
     * A name that resolves only there marks this scope correlated.
     */
    pub parent: Option<&'a Scope<'a>>,
    /** The post-aggregate binding context, when binding an aggregate query's output. */
    pub grouping: Option<&'a Grouping<'a>>,
    /**
     * When `Some`, the flag the correlated-subquery compiler watches: it is set to
     * `true` the moment THIS scope resolves a column through its `parent` chain — i.e.
     * the enclosing subquery references an outer column and is therefore correlated.
     * `None` for scopes that don't track correlation (the top-level query, DML,
     * constant contexts). The cell lives on the compiler's stack for the duration of
     * one subquery's binding; interior mutability lets the shared-`&` binder record
     * the fact without threading a return value through every resolver.
     *
     * This also marks an *intermediate* subquery when only a deeper nested subquery
     * reaches THROUGH it to a grandparent: that resolution walks this scope's
     * `resolve_via_parent`, which sets this cell too, so the intermediate is correctly
     * flagged correlated (it must carry the outer row down to the deeper subquery).
     */
    pub saw_correlated: Option<&'a Cell<bool>>,
    /**
     * The additive companion to [`saw_correlated`](Self::saw_correlated): when `Some`,
     * every outer register this scope resolves through its `parent` chain is PUSHED here
     * (at the same site the bool is set). The correlated-subquery compiler reads it back,
     * sorts + dedups, and stores it as [`SubPlan::correlated_cols`](crate::plan::SubPlan)
     * — the set of outer registers the subquery depends on. Collecting at the resolve
     * site makes it inherently as complete and transitive as the `correlated` flag: a
     * deeper subquery reaching a grandparent walks THIS scope's `resolve_via_parent` too,
     * so the intermediate's register is captured as well. Duplicates and order are handled
     * by the reader; this only appends. `None` wherever `saw_correlated` is `None`.
     */
    pub correlated_cols: Option<&'a RefCell<Vec<usize>>>,
    /**
     * When `Some`, the flag the correlated-subquery compiler watches to decide whether the
     * subquery is DETERMINISTIC. Set to `true` while binding this scope's expressions the
     * moment a non-deterministic construct is produced — an `EvalExpr::Now(_)` or an
     * `EvalExpr::Func` over a `ScalarFunction` whose `deterministic()` is `false`. Read
     * back into [`SubPlan::deterministic`](crate::plan::SubPlan) (combined with the
     * determinism of any nested subqueries). `None` for scopes that don't track it. Like
     * `saw_correlated`, interior mutability lets the shared-`&` binder record the fact
     * without threading a return value through every expression form.
     */
    pub nondeterministic: Option<&'a Cell<bool>>,
    /**
     * When `Some`, the window-collection context active while binding the SELECT list
     * and ORDER BY of a query with window functions. A window call (`agg(...) OVER (…)`)
     * binds its arguments/`PARTITION BY`/`ORDER BY` against the pre-window input row,
     * pushes a [`WindowFunc`] into this collector, and resolves to the appended output
     * column `Column(input_width + k)` — exactly how [`Grouping`] redirects an aggregate
     * to its post-aggregate result register. `None` everywhere a window function is not
     * permitted (WHERE / GROUP BY / HAVING / ON), which is what makes those a loud error.
     */
    pub windowing: Option<&'a Windowing<'a>>,
    /** Set-returning collection, also available in WHERE where window calls are forbidden. */
    pub set_returning: Option<&'a Windowing<'a>>,
    /** Active SQL user-defined function parameter bindings, when binding a UDF body. */
    pub udf_frame: Option<&'a UdfFrame<'a>>,
}

/**
 * The post-aggregate binding context, active while binding the SELECT list and
 * HAVING of an aggregate query. It matches references against the group keys and
 * collects the aggregate calls encountered so the aggregation operator can run
 * them.
 *
 * `aggregates` is a `RefCell` so binding (which holds the scope by shared
 * reference) can still append discovered calls; the sink is drained once after
 * the projection and HAVING are bound.
 */
pub struct Grouping<'a> {
    /**
     * The GROUP BY key expressions (AST), for structural matching of a projection
     * sub-expression against a whole group key.
     */
    pub key_asts: &'a [Expr],
    /** The static type of each GROUP BY key, in key order (the type its register holds). */
    pub key_types: &'a [DataType],
    /**
     * Map from an input column register to the group-key index it resolves to,
     * for the common case of a simple-column group key referenced by name.
     */
    pub col_to_group: HashMap<usize, usize>,
    /** Number of user group keys (`0..num_keys`). */
    pub num_keys: usize,
    /**
     * Register offset where aggregate results begin: `num_keys` for plain `GROUP BY`,
     * or `num_keys + 1` when multi-set grouping emits `__grouping_id: UInt64` at `num_keys`.
     */
    pub agg_base: usize,
    /** Register holding internal `__grouping_id: UInt64` for multi-set grouping, if any. */
    pub grouping_id_reg: Option<usize>,
    /** Active key indices per grouping set; empty for single-set `GROUP BY`. */
    pub grouping_sets: &'a [Vec<usize>],
    /** Output column names (for alias lookup inside `GROUPING(...)`). */
    pub out_names: &'a [String],
    /** Output column source ASTs (aligned with `out_names`). */
    pub out_asts: &'a [Option<Expr>],
    /** Aggregate calls discovered while binding, in first-seen (output) order. */
    pub aggregates: RefCell<Vec<AggregateCall>>,
    /**
     * The register width a CORRELATED subquery in this aggregate query's projection /
     * HAVING / ORDER BY must use as its `outer_width`. At runtime such a subquery is evaluated
     * over the row the executor prepends to the subplan's own rows, NOT the pre-aggregate FROM
     * row that [`Scope::total_width`] reports — so the subquery's own FROM sources are placed at
     * base `subplan_outer_width` and its outer references read `Column(< subplan_outer_width)`.
     *
     * The prepended row differs BY HOST CLAUSE, which is why this is an interior-mutable `Cell`
     * the binder re-points as it moves between clauses (like `saw_correlated_subplan`), not a
     * fixed value:
     *   * a PROJECTION / ORDER BY subquery runs over the FINAL output row — the post-WINDOW row
     *     `[keys.., aggs.., window..]` (exec `ops/project.rs`; the window stage
     *     appends its columns) — so it uses the projection width;
     *   * a HAVING subquery runs INSIDE the aggregate operator, over its emitted
     *     `[keys.., aggs..]` row (exec `ops/aggregate.rs`), BEFORE the window stage
     *     — so it uses the narrower pre-window width. The two coincide exactly when the query
     *     has no window function (the common case); they diverge by `num_window` on the window
     *     path, which is why a correlated HAVING subquery alongside a window needs its own width.
     *
     * In pass 1 it is the PROVISIONAL width `num_keys + num_aggregates` for both; a post-aggregate window function, or an ORDER BY that adds an aggregate widens
     * the real row, so `compile::aggregate` re-binds (via
     * [`saw_correlated_subplan`](Self::saw_correlated_subplan)) with the TRUE per-clause widths,
     * re-pointing this `Cell` around the HAVING bind. Read by
     * `compile::select::compile_subplan` via `Scope::outer_row_width_for_child`.
     */
    pub subplan_outer_width: Cell<usize>,
    /**
     * Set to `true` the moment `compile::select::compile_subplan` compiles a
     * CORRELATED subquery under this grouping (a post-aggregate projection / HAVING / ORDER
     * BY subquery). Read back after binding so `compile::aggregate` can re-bind with the
     * corrected [`subplan_outer_width`](Self::subplan_outer_width) when the real row is wider
     * than the provisional width. Interior-mutable because the binder holds the grouping by
     * shared reference, exactly like `aggregates`.
     */
    pub saw_correlated_subplan: Cell<bool>,
}

/**
 * The window-collection context, active while binding the projection and ORDER BY of
 * a query that may contain window functions. Mirrors [`Grouping`]: it collects each
 * window-function call as it is bound and hands back the register of the column the
 * [`crate::plan::PlanNode::Window`] operator appends for it.
 *
 * The window operator emits `input_row ++ [v_0 … v_{k-1}]` (one appended value per
 * collected [`WindowFunc`]). Calls bind a disjoint provisional result register and
 * `compile::select` relocates those references behind every expansion column after
 * projection and ORDER BY have been discovered. `functions` is drained once at the
 * same assembly point to build the operator's function list.
 */
pub struct Windowing<'a> {
    /** Width of the source row before expansion and window results are appended. */
    pub input_width: usize,
    /**
     * Named windows from a trailing `WINDOW name AS (...)` clause, resolved by
     * `OVER window-name`. Matched case-insensitively; empty when the query has none.
     */
    pub named: &'a [(String, WindowSpec)],
    /** Window-function calls discovered while binding, in first-seen (output) order. */
    pub functions: RefCell<Vec<WindowFunc>>,
    /** Their provisional result registers, moved behind expansion columns at assembly. */
    pub result_columns: RefCell<Vec<usize>>,
    /** Output-column names and source expressions, used for alias substitution inside windows. */
    pub output_names: &'a [String],
    /** Source expressions parallel to `output_names`. */
    pub output_asts: &'a [Option<Expr>],
    /** Set-returning calls and their array result types, expanded before their consumers. */
    pub expansions: RefCell<Vec<(EvalExpr, DataType)>>,
    /** Number of leading expansions that run before WHERE rather than after window functions. */
    pub where_expansions: Cell<usize>,
}

impl<'a> Windowing<'a> {
    /** Provisional window-result registers, disjoint from every source and expansion register. */
    pub(crate) const RESULT_BASE: usize = usize::MAX / 2;

    /**
     * A fresh window context over an input row of width `input_width`, with the given
     * named-window definitions, SELECT-list aliases, and an empty function collector.
     */
    pub fn new(
        input_width: usize,
        named: &'a [(String, WindowSpec)],
        output_names: &'a [String],
        output_asts: &'a [Option<Expr>],
    ) -> Windowing<'a> {
        Windowing {
            input_width,
            named,
            output_names,
            output_asts,
            functions: RefCell::new(Vec::new()),
            result_columns: RefCell::new(Vec::new()),
            expansions: RefCell::new(Vec::new()),
            where_expansions: Cell::new(0),
        }
    }

    /** Look up a named window by its `WINDOW name AS (...)` name (case-insensitive). */
    pub fn lookup(&self, name: &str) -> Option<&WindowSpec> {
        self.named
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, spec)| spec)
    }
}

impl<'a> Scope<'a> {
    /** An empty scope (a SELECT with no FROM, or a constant context such as LIMIT). */
    pub fn empty() -> Scope<'a> {
        Scope {
            sources: &[],
            coalesced: &[],
            parent: None,
            grouping: None,
            saw_correlated: None,
            correlated_cols: None,
            nondeterministic: None,
            windowing: None,
            set_returning: None,
            udf_frame: None,
        }
    }

    /**
     * A scope over the given sources, with no parent, grouping, or coalesced columns.
     * A query whose FROM has NATURAL/USING joins builds its scope with a struct literal
     * (in `compile::from`) to supply the `Coalesced` list; this constructor
     * serves the join-free callers (single-table DML, derived-schema probing).
     */
    pub fn new(sources: &'a [Source<'a>]) -> Scope<'a> {
        Scope {
            sources,
            coalesced: &[],
            parent: None,
            grouping: None,
            saw_correlated: None,
            correlated_cols: None,
            nondeterministic: None,
            windowing: None,
            set_returning: None,
            udf_frame: None,
        }
    }

    /** A scope over the given sources and coalesced USING/NATURAL join columns. */
    pub(crate) fn with_coalesced(
        sources: &'a [Source<'a>],
        coalesced: &'a [Coalesced],
    ) -> Scope<'a> {
        Scope {
            sources,
            coalesced,
            parent: None,
            grouping: None,
            saw_correlated: None,
            correlated_cols: None,
            nondeterministic: None,
            windowing: None,
            set_returning: None,
            udf_frame: None,
        }
    }

    /** A scope over the given sources with an optional enclosing (parent) scope. */
    pub fn with_parent(sources: &'a [Source<'a>], parent: Option<&'a Scope<'a>>) -> Scope<'a> {
        Self::with_parent_and_coalesced(sources, &[], parent)
    }

    /** A scope over the given sources, coalesced USING/NATURAL columns, and an optional parent scope. */
    pub(crate) fn with_parent_and_coalesced(
        sources: &'a [Source<'a>],
        coalesced: &'a [Coalesced],
        parent: Option<&'a Scope<'a>>,
    ) -> Scope<'a> {
        Scope {
            sources,
            coalesced,
            parent,
            grouping: None,
            saw_correlated: None,
            correlated_cols: None,
            nondeterministic: None,
            windowing: None,
            set_returning: None,
            udf_frame: None,
        }
    }

    /**
     * The same scope with grouping turned off — used to bind an aggregate's own
     * arguments (which see the pre-aggregate input row), never the grouped layout.
     * Preserves `saw_correlated` so a correlated outer reference inside an aggregate
     * argument (or the group-key column check) is still detected, and preserves
     * `windowing` (turning off grouping is orthogonal to window collection).
     */
    pub fn without_grouping(&self) -> Scope<'a> {
        Scope {
            sources: self.sources,
            coalesced: self.coalesced,
            parent: self.parent,
            grouping: None,
            saw_correlated: self.saw_correlated,
            correlated_cols: self.correlated_cols,
            nondeterministic: self.nondeterministic,
            windowing: self.windowing,
            set_returning: self.set_returning,
            udf_frame: self.udf_frame,
        }
    }

    /**
     * The same scope with window collection turned off — used to bind a window call's
     * own arguments / `PARTITION BY` / `ORDER BY`, which see the pre-window input row
     * and must not themselves collect a (nested) window function. Preserves
     * `saw_correlated` and `grouping` so an outer reference or group key inside a
     * window argument is still resolved correctly.
     */
    pub fn without_windowing(&self) -> Scope<'a> {
        Scope {
            sources: self.sources,
            coalesced: self.coalesced,
            parent: self.parent,
            grouping: self.grouping,
            saw_correlated: self.saw_correlated,
            correlated_cols: self.correlated_cols,
            nondeterministic: self.nondeterministic,
            windowing: None,
            set_returning: None,
            udf_frame: self.udf_frame,
        }
    }

    /** Forbid window calls in WHERE while retaining its set-returning expressions. */
    pub fn without_windows(&self) -> Scope<'a> {
        Scope {
            sources: self.sources,
            coalesced: self.coalesced,
            parent: self.parent,
            grouping: self.grouping,
            saw_correlated: self.saw_correlated,
            correlated_cols: self.correlated_cols,
            nondeterministic: self.nondeterministic,
            windowing: None,
            set_returning: self.set_returning,
            udf_frame: self.udf_frame,
        }
    }

    /**
     * Record that a non-deterministic construct was bound in this scope, so the enclosing
     * subquery is reported non-deterministic (see [`Scope::nondeterministic`]). A no-op
     * when this scope does not track determinism. Called by the binder at each
     * `EvalExpr::Now(_)` and each `EvalExpr::Func` over a non-deterministic
     * `ScalarFunction`.
     */
    pub(crate) fn note_nondeterministic(&self) {
        if let Some(cell) = self.nondeterministic {
            cell.set(true);
        }
    }

    /**
     * The type a reference to local register `reg` has: the type of the column of this
     * scope's own FROM source that occupies it, made `Nullable` when an outer join
     * NULL-extends that source. `None` when no local source occupies `reg` (an outer
     * register).
     */
    pub fn register_type(&self, reg: usize) -> Option<DataType> {
        for s in self.sources {
            if let Source::Derived { columns, .. } = s {
                for col in columns {
                    if col.register == Some(reg) {
                        return Some(s.reference_type(col.data_type.clone()));
                    }
                }
            }
        }
        let s = self
            .sources
            .iter()
            .find(|s| reg >= s.base() && reg < s.base() + s.width())?;
        let ty = s.register_types().into_iter().nth(reg - s.base())?;
        Some(s.reference_type(ty))
    }

    /** The width of the combined input row, including any outer prefix.*/
    pub fn total_width(&self) -> usize {
        let parent = self
            .parent
            .map(|p| p.outer_row_width_for_child())
            .unwrap_or(0);
        match self.max_source_end() {
            Some(w) => w.max(parent),
            None => parent,
        }
    }

    /**
     * The maximum end register (`base + width`) across this scope's OWN FROM sources, or
     * `None` when there are none (a no-FROM `SingleRow`). This is the register width of the
     * row THIS scope's own sources produce, sitting above the outer prefix (sources are placed
     * at `base_offset`, so the max end already includes it). The single source of truth for
     * two consumers that differ only in their empty-sources fallback: [`Self::total_width`]
     * maxes in the parent's outer-row width (the outer width a CHILD is placed after), while
     * the window-operator input width falls back to `base_offset` (the outer prefix the exec
     * window runs over for a no-FROM core) — see `compile::select::compile_core`.
     */
    pub(crate) fn max_source_end(&self) -> Option<usize> {
        self.sources
            .iter()
            .map(|s| {
                let mut end = s.base() + s.width();
                if let Source::Derived { columns, .. } = s {
                    for col in columns {
                        if let Some(r) = col.register {
                            end = end.max(r + 1);
                        }
                    }
                }
                end
            })
            .max()
    }

    /**
     * The register width of the row THIS scope prepends to a nested subquery — i.e. the
     * `outer_width` such a subquery is compiled against and where its own sources begin.
     * It is `total_width()` for an ordinary scope, but the grouping's
     * [`Grouping::subplan_outer_width`] (the POST-aggregate row width) when this is an
     * aggregate query's post-aggregate scope, mirroring the exact choice
     * `compile::select::compile_subplan` makes for a direct child. Keeping the two
     * in one place is what makes deep nesting under a grouping parent compose correctly.
     */
    pub(crate) fn outer_row_width_for_child(&self) -> usize {
        if let Some(frame) = self.udf_frame {
            return frame.outer_row_width;
        }
        match self.grouping {
            Some(g) => g.subplan_outer_width.get(),
            None => self.total_width(),
        }
    }

    // NOTE: the grouping scope is built with a struct literal at the (short-lived)
    // grouping's use site (see `compile::aggregate`) rather than via a method here,
    // because the grouping outlives only the projection binding, not the whole
    // catalog lifetime `'a`.

    /** Resolve a column locally or through parent scopes; ambiguous and unknown names keep their permanent error codes.*/
    pub fn resolve_column(&self, table: Option<&str>, name: &str) -> Result<ResolvedColumn> {
        match table {
            Some(t) => self.resolve_qualified(t, name),
            None => self.resolve_unqualified(name),
        }
    }

    /**
     * Resolve a (possibly qualified) column reference to the [`EvalExpr`] that reads
     * its value. Identical to [`Self::resolve_column`] except for an UNqualified
     * NATURAL/USING coalesced column, which resolves to `COALESCE(left, right)` — one
     * value, the left where present else the right — so a bare shared-column reference
     * is unambiguous and honors the outer-join rule. Every column
     * reference in an expression binds through here so the coalescing is applied
     * uniformly; a qualified reference names one side directly and is never coalesced.
     *
     * # Errors
     *
     * Same as [`Self::resolve_column`].
     */
    pub fn resolve_column_expr(&self, table: Option<&str>, name: &str) -> Result<EvalExpr> {
        match self.try_resolve_column_expr(table, name)? {
            Some(ev) => Ok(ev),
            None => Err(self.unknown_column(name)),
        }
    }

    /** The permanent UNKNOWN_COLUMN error for an unresolved expression identifier.*/
    pub fn unknown_column(&self, name: &str) -> Error {
        Error::new(
            ErrorCode::UnknownColumn,
            format!("Unknown expression identifier {name}"),
        )
    }

    /**
     * Like [`Self::resolve_column_expr`], but reports a genuine "Unknown column" as
     * `Ok(None)` instead of an error while still returning `Err` for an *ambiguous*
     * match (a name that IS a column in two+ sources) or any other hard failure.
     *
     * A caller uses it when a name that is no column may still mean something else, such
     * as the `Nested` structure `n` of the columns `n.a`. An ambiguous name IS a column,
     * so it stays an `Err`, never collapsing into the `Ok(None)` not-found case.
     *
     * # Errors
     *
     * Same as [`Self::try_resolve_column`].
     */
    pub fn try_resolve_column_expr(
        &self,
        table: Option<&str>,
        name: &str,
    ) -> Result<Option<EvalExpr>> {
        Ok(self.try_resolve_column(table, name)?.map(|rc| match table {
            None => rc.value_expr(),
            Some(_) => EvalExpr::Column(rc.reg),
        }))
    }

    /**
     * Like [`Self::try_resolve_column_expr`], with the reference's static type: the
     * column's (made `Nullable` for an outer join's NULL-extended side), or the shared
     * type of a NATURAL/USING coalesced column.
     *
     * # Errors
     *
     * Same as [`Self::try_resolve_column`].
     */
    pub fn try_resolve_column_typed(
        &self,
        table: Option<&str>,
        name: &str,
    ) -> Result<Option<Bound>> {
        if let Some(frame) = self.udf_frame {
            if table.is_some() {
                return Ok(None);
            }
            return Ok(frame
                .params
                .iter()
                .find(|(param, _)| *param == name)
                .map(|(_, bound)| bound.clone()));
        }
        if let Some(rc) = self.try_resolve_column(table, name)? {
            let expr = match table {
                None => rc.value_expr(),
                Some(_) => EvalExpr::Column(rc.reg),
            };
            return Ok(Some(Bound::new(expr, rc.data_type)));
        }
        // Nested lambdas inside a user-defined function body resolve their own parameters
        // via `sources` above and fall back here to capture enclosing UDF parameters.
        if table.is_none() {
            let mut ancestor = self.parent;
            while let Some(scope) = ancestor {
                if let Some(frame) = scope.udf_frame {
                    return Ok(frame
                        .params
                        .iter()
                        .find(|(param, _)| *param == name)
                        .map(|(_, bound)| bound.clone()));
                }
                ancestor = scope.parent;
            }
        }
        Ok(None)
    }

    /**
     * The type of the column reference `table.name`, resolved like
     * [`Self::try_resolve_column_typed`] but without leaving a trace: a column found in
     * an enclosing query marks neither this query nor the ones between correlated, and
     * records no outer register. The binder probes with it how a dotted name reads
     * (`t.x` as table `t`'s column or column `t`'s element) before it binds the reading
     * that answers.
     *
     * # Errors
     *
     * Same as [`Self::try_resolve_column`].
     */
    pub(crate) fn probe_column_type(
        &self,
        table: Option<&str>,
        name: &str,
    ) -> Result<Option<DataType>> {
        self.probe(|scope| scope.try_resolve_column_typed(table, name))
            .map(|found| found.map(|bound| bound.ty))
    }

    /**
     * The `Array` columns of the `Nested` structure `group`: the columns named
     * `group.element` ([`split_nested_name`]) of the source exposed as `table`, or of
     * every source when `None`, in `*` order — of this scope, or else of the nearest
     * enclosing scope that has any. Names compare without regard to ASCII case, as
     * column names do.
     */
    pub(crate) fn nested_members(&self, table: Option<&str>, group: &str) -> Vec<String> {
        let mut scope = Some(self);
        while let Some(s) = scope {
            let members: Vec<String> = s
                .expand_star_cols(table)
                .unwrap_or_default()
                .into_iter()
                .filter(|(name, _, ty)| {
                    matches!(ty, DataType::Array(_))
                        && split_nested_name(name)
                            .is_some_and(|(g, _)| g.eq_ignore_ascii_case(group))
                })
                .map(|(name, ..)| name)
                .collect();
            if !members.is_empty() {
                return members;
            }
            scope = s.parent;
        }
        Vec::new()
    }

    /**
     * `f` over this scope, suppressing requested-column marks. The correlation marks
     * a column of an enclosing scope sets ([`Self::resolve_via_parent`]) are put back as
     * they were.
     */
    pub(crate) fn probe<T>(&self, f: impl FnOnce(&Scope) -> T) -> T {
        let _columns = ColumnProbe(PROBING_COLUMNS.replace(true));
        let mut marks = Vec::new();
        let mut scope = Some(self);
        while let Some(s) = scope {
            marks.push((
                s.saw_correlated.map(Cell::get),
                s.correlated_cols.map(|cols| cols.borrow().len()),
            ));
            scope = s.parent;
        }
        let found = f(self);
        let mut scope = Some(self);
        for (flag, len) in marks {
            let s = scope.expect("the chain probed above");
            if let (Some(cell), Some(flag)) = (s.saw_correlated, flag) {
                cell.set(flag);
            }
            if let (Some(cols), Some(len)) = (s.correlated_cols, len) {
                cols.borrow_mut().truncate(len);
            }
            scope = s.parent;
        }
        found
    }

    /**
     * The static type and collation of the NATURAL/USING coalesced component `regs` for
     * column `name`: taken from the LAST join step whose `left` belongs to `regs`, whose
     * key type and collation already fold in every earlier step of that component.
     */
    fn coalesced_meta_for_component(
        &self,
        regs: &[usize],
        name: &str,
    ) -> Option<(DataType, Collation)> {
        self.coalesced
            .iter()
            .rev()
            .find(|c| c.name.eq_ignore_ascii_case(name) && regs.contains(&c.left))
            .map(|c| (c.data_type.clone(), c.collation))
    }

    /**
     * The USING key type of the column copy at register `reg` when it is a copy of a
     * NATURAL/USING shared column (the last step involving it), else `None`. A qualified
     * reference to such a copy has this type rather than its declared one.
     */
    fn using_key_type(&self, reg: usize) -> Option<&DataType> {
        self.coalesced
            .iter()
            .rev()
            .find(|c| c.left == reg || c.right == reg)
            .map(|c| &c.key_type)
    }

    /**
     * The component registers of the coalesced column whose SURVIVING unqualified-`*`
     * copy is `reg` (its root left copy — `expand_star` drops every `right` copy), or
     * `None` if `reg` is not a surviving coalesced root.
     *
     * Walks `left -> right` edges transitively within entries matching `reg`'s column
     * name so both left-deep chains (`a JOIN b USING(k) JOIN c USING(k)`) and balanced
     * parenthesized trees (`(a JOIN b USING(k)) JOIN (c JOIN d USING(k)) USING(k)`)
     * collect their full component while separate joins sharing a column name
     * (`(a JOIN b USING(k)) CROSS JOIN (c JOIN d USING(k))`) stay isolated.
     */
    pub(crate) fn coalesced_regs_by_left(&self, reg: usize) -> Option<Vec<usize>> {
        let first = self.coalesced.iter().find(|c| c.left == reg)?;
        if self
            .coalesced
            .iter()
            .any(|c| c.right == reg && c.name.eq_ignore_ascii_case(&first.name))
        {
            return None;
        }
        let mut regs = vec![reg];
        loop {
            let before = regs.len();
            for c in self
                .coalesced
                .iter()
                .filter(|c| c.name.eq_ignore_ascii_case(&first.name))
            {
                if regs.contains(&c.left) && !regs.contains(&c.right) {
                    regs.push(c.right);
                }
            }
            if regs.len() == before {
                break;
            }
        }
        Some(regs)
    }

    /**
     * Like [`Self::resolve_column`], but distinguishes "no column of that name"
     * (`Ok(None)`) from an *ambiguous* match or any other hard failure (`Err`) — the
     * not-found-aware entrypoint behind [`Self::try_resolve_column_expr`]. A qualified miss
     * stays the hard `Err` (`Unknown column t.name` / `Unknown table t`); only a bare
     * unqualified miss yields `Ok(None)`.
     *
     * # Errors
     *
     * Same as [`Self::resolve_column`], minus the unqualified `Unknown column`.
     */
    pub fn try_resolve_column(
        &self,
        table: Option<&str>,
        name: &str,
    ) -> Result<Option<ResolvedColumn>> {
        match table {
            None => self.try_resolve_unqualified(name),
            Some(t) => self.resolve_qualified(t, name).map(Some),
        }
    }

    /**
     * Resolve `table.name`: the first local source whose exposed name matches `table`
     * answers (a real column, then its coalesced value); with no matching local source the
     * reference goes to the parent chain.
     *
     * # Errors
     *
     * * `UNKNOWN_COLUMN` `Unknown column table.name` - the matching source lacks the
     *   column; otherwise the parent chain's verdict (see [`Self::resolve_via_parent`]).
     */
    fn resolve_qualified(&self, table: &str, name: &str) -> Result<ResolvedColumn> {
        for src in self.sources {
            if src.exposed_name().eq_ignore_ascii_case(table) {
                if let Some(mut rc) = column_in_source(src, name)? {
                    if let Some(key) = self.using_key_type(rc.reg) {
                        rc.data_type = src.reference_type(key.clone());
                    }
                    return Ok(rc);
                }

                return Err(Error::new(
                    ErrorCode::UnknownColumn,
                    format!("Unknown column {table}.{name}"),
                ));
            }
        }
        // Not a local source: it may name an enclosing query's source (correlated).
        self.resolve_via_parent(Some(table), name)
    }

    /**
     * Resolve a bare `name`, turning the not-found case of
     * [`Self::try_resolve_unqualified`] into an error.
     *
     * # Errors
     *
     * * `UNKNOWN_COLUMN` `Unknown column name`, or any error of
     *   [`Self::try_resolve_unqualified`].
     */
    fn resolve_unqualified(&self, name: &str) -> Result<ResolvedColumn> {
        // A bare name that matches no column anywhere is the loud not-found error; an
        // *ambiguous* match (or any other hard failure) propagates from the core below.
        match self.try_resolve_unqualified(name)? {
            Some(rc) => Ok(rc),
            None => Err(self.unknown_column(name)),
        }
    }

    /** Resolve an unqualified name, rejecting multiple matching local columns.*/
    fn try_resolve_unqualified(&self, name: &str) -> Result<Option<ResolvedColumn>> {
        // Each surviving NATURAL/USING coalesced component counts as one logical column
        // (its `left` and `right` copies are folded into one `COALESCE(...)`). Multiple
        // independent coalesced components of the same name — or a coalesced component
        // alongside an uncoalesced table's same-named column — remain ambiguous.
        let mut coalesced_root: Option<(&Coalesced, Vec<usize>)> = None;
        let mut coalesced_count = 0usize;
        for c in self
            .coalesced
            .iter()
            .filter(|c| c.name.eq_ignore_ascii_case(name))
        {
            if coalesced_root
                .as_ref()
                .is_some_and(|(root, _)| root.left == c.left)
            {
                continue;
            }
            if let Some(regs) = self.coalesced_regs_by_left(c.left) {
                coalesced_count += 1;
                if coalesced_count > 1 {
                    return Err(Error::new(
                        ErrorCode::AmbiguousColumn,
                        format!("ambiguous column name: {name}"),
                    ));
                }
                coalesced_root = Some((c, regs));
            }
        }
        let mut found: Option<ResolvedColumn> = None;
        let mut uncoalesced_count = 0usize;
        for src in self.sources {
            if let Some(rc) = column_in_source(src, name)? {
                let in_coalesced = self.coalesced.iter().any(|c| {
                    c.name.eq_ignore_ascii_case(name) && (c.left == rc.reg || c.right == rc.reg)
                });
                if !in_coalesced {
                    uncoalesced_count += 1;
                    found = Some(rc);
                }
            }
        }
        let total = coalesced_count + uncoalesced_count;
        if total > 1 {
            return Err(Error::new(
                ErrorCode::AmbiguousColumn,
                format!("ambiguous column name: {name}"),
            ));
        }
        if let Some((c, regs)) = coalesced_root {
            let (data_type, collation) = self
                .coalesced_meta_for_component(&regs, name)
                .unwrap_or_else(|| (c.data_type.clone(), c.collation));
            return Ok(Some(ResolvedColumn {
                reg: c.left,
                collation,
                data_type,
                coalesced_regs: Some(regs),
            }));
        }
        if uncoalesced_count == 1 {
            return Ok(Some(found.expect("uncoalesced_count==1 implies a value")));
        }
        // No schema column has this name.

        self.try_resolve_via_parent(name)
    }

    /** Translate a correlated outer reference to its group-key register; ungrouped columns are rejected.*/
    fn remap_post_aggregate(
        &self,
        table: Option<&str>,
        name: &str,
        rc: ResolvedColumn,
    ) -> Result<ResolvedColumn> {
        let g = match self.grouping {
            Some(g) => g,
            None => return Ok(rc),
        };
        // Decide locality by NAME, not by register range: the reference resolved through this
        // scope carries a register in the RESOLVING scope's space, and a query enclosing the
        // aggregate uses the same 0-based register space as this aggregate's own FROM, so the
        // two overlap and a range test would misclassify (and could silently remap) a
        // grandparent reference. A reference is local iff its qualifier/name matches one of
        // THIS scope's own sources — exactly the test resolution itself used before it walked
        // to the parent.
        if !self.names_local_column(table, name)? {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "a correlated subquery in the SELECT list or HAVING of an aggregate query may \
                 reference only that aggregate query's own GROUP BY columns, not a column of a \
                 query enclosing the aggregate",
            ));
        }
        match g.col_to_group.get(&rc.reg) {
            Some(&gk) => Ok(ResolvedColumn {
                reg: gk,
                data_type: g.key_types[gk].clone(),
                coalesced_regs: None,
                ..rc
            }),
            None => Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "a correlated subquery in the SELECT list or HAVING of an aggregate query may \
                 reference only the outer query's GROUP BY columns",
            )),
        }
    }

    /**
     * Does `(table, name)` name a column of one of THIS scope's OWN sources — never the
     * parent chain? Mirrors the local half of [`Self::resolve_qualified`] /
     * [`Self::try_resolve_unqualified`] (qualifier match, then column/coalesced
     * lookup) WITHOUT the correlated parent fallback. This is the collision-safe basis
     * [`Self::remap_post_aggregate`] needs: a grandparent register can numerically overlap
     * this scope's own FROM registers, so only a NAME match distinguishes a genuine local
     * column from a reference that merely resolved through this scope to an enclosing query.
     *
     * # Errors
     *
     * Propagates errors from local source-column resolution.
     */
    fn names_local_column(&self, table: Option<&str>, name: &str) -> Result<bool> {
        match table {
            // A qualified reference is local iff a local source carries the qualifier: if one
            // does, resolution bound the column there (or already errored) and never reached
            // the parent; if none does, resolution walked to the parent (a correlated ref).
            Some(t) => Ok(self
                .sources
                .iter()
                .any(|s| s.exposed_name().eq_ignore_ascii_case(t))),
            None => {
                if self
                    .coalesced
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(name))
                {
                    return Ok(true);
                }
                for src in self.sources {
                    if column_in_source(src, name)?.is_some() {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }

    /**
     * Fall back to an enclosing scope. A successful resolution there is a *correlated*
     * reference: the returned [`ResolvedColumn`] carries the parent's register (for a
     * top-level parent, in `[0, outer_width)`), which is exactly where the executor places
     * the outer row it prepends to a correlated subplan's rows. When that parent is an
     * aggregate query's post-aggregate scope, [`Self::remap_post_aggregate`] redirects a
     * GROUP BY column to its post-aggregate KEY register first (see there). We also mark
     * this scope's `saw_correlated` flag so the compiler registers the enclosing subquery
     * as correlated and places its own sources after the outer row.
     *
     * A failure in the parent propagates its "Unknown column" / "Unknown table" verdict
     * unchanged; with no parent (the top level) it is that verdict itself. The flag is
     * set ONLY on a successful parent resolve, so a genuinely unknown column stays a
     * loud error and never marks a query correlated.
     *
     * # Errors
     *
     * * `UNKNOWN_TABLE` `Unknown table t` / `UNKNOWN_COLUMN` `Unknown column name` at
     *   the top level, the parent's own resolution error, or a
     *   [`Self::remap_post_aggregate`] reject.
     */
    fn resolve_via_parent(&self, table: Option<&str>, name: &str) -> Result<ResolvedColumn> {
        match self.parent {
            Some(parent) => {
                // Propagates the parent's not-found error unchanged on `?`.
                let resolved = parent.resolve_column(table, name)?;
                // Remap a GROUP BY column of an aggregate parent to its post-aggregate key
                // register (no-op for a non-grouping parent); a non-group-key LOCAL ref, or a
                // ref that resolved THROUGH the aggregate to an enclosing query, is a loud
                // error here (name-based locality — see `remap_post_aggregate`).
                let resolved = parent.remap_post_aggregate(table, name, resolved)?;
                if let Some(flag) = self.saw_correlated {
                    flag.set(true);
                }
                // Collect the outer register this correlated reference reads (companion
                // to the bool above): `resolved.reg` is the (possibly remapped) register in
                // the parent chain, which — because a subquery's outer row IS its parent's
                // row as a prefix — indexes the same slot of the outer row the executor
                // prepends. See `Scope::correlated_cols`.
                if let Some(cols) = self.correlated_cols {
                    let mut cols = cols.borrow_mut();
                    if let Some(regs) = &resolved.coalesced_regs {
                        cols.extend(regs.iter().copied());
                    } else {
                        cols.push(resolved.reg);
                    }
                }
                Ok(resolved)
            }
            None => match table {
                Some(t) => Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {t}"),
                )),
                None => Err(Error::new(
                    ErrorCode::UnknownColumn,
                    format!("Unknown column {name}"),
                )),
            },
        }
    }

    /**
     * The not-found-aware sibling of [`Self::resolve_via_parent`] for the unqualified
     * path: `Ok(None)` at the top level (the name is genuinely unknown), otherwise the
     * parent chain's verdict. Sets `saw_correlated` exactly when a parent resolves the
     * name (a successful `Some`), matching `resolve_via_parent`; an ambiguity raised in a
     * parent — or a loud reject from [`Self::remap_post_aggregate`] (a non-group-key local
     * reference into an aggregate parent, or a reference resolving THROUGH it to an enclosing
     * query) — propagates as `Err` and marks nothing correlated.
     *
     * # Errors
     *
     * * `AMBIGUOUS_COLUMN` raised in a parent, or a
     *   [`Self::remap_post_aggregate`] reject.
     */
    fn try_resolve_via_parent(&self, name: &str) -> Result<Option<ResolvedColumn>> {
        match self.parent {
            Some(parent) => {
                let resolved = match parent.try_resolve_unqualified(name)? {
                    // Remap a GROUP BY column of an aggregate parent to its post-aggregate
                    // key register (no-op for a non-grouping parent), mirroring
                    // `resolve_via_parent`; a non-group-key local ref — or a ref resolving
                    // THROUGH the aggregate to an enclosing query — is a loud `Err` here.
                    Some(rc) => Some(parent.remap_post_aggregate(None, name, rc)?),
                    None => None,
                };
                if let Some(rc) = &resolved {
                    if let Some(flag) = self.saw_correlated {
                        flag.set(true);
                    }
                    // Collect the outer register, same as `resolve_via_parent`.
                    if let Some(cols) = self.correlated_cols {
                        let mut cols = cols.borrow_mut();
                        if let Some(regs) = &rc.coalesced_regs {
                            cols.extend(regs.iter().copied());
                        } else {
                            cols.push(rc.reg);
                        }
                    }
                }
                Ok(resolved)
            }
            None => Ok(None),
        }
    }

    /** Visible columns in source order, with shared USING columns emitted once.*/
    pub fn expand_star(&self, table: Option<&str>) -> Result<Vec<(usize, String)>> {
        let mut out = Vec::new();
        match table {
            Some(t) => {
                let src = self
                    .sources
                    .iter()
                    .find(|s| s.exposed_name().eq_ignore_ascii_case(t))
                    .ok_or_else(|| {
                        Error::new(ErrorCode::UnknownTable, format!("Unknown table {t}"))
                    })?;
                out.extend(src.star_columns());
            }
            None => {
                if self.sources.is_empty() {
                    return Err(Error::new(ErrorCode::SyntaxError, "no tables specified"));
                }
                for src in self.sources {
                    out.extend(src.star_columns());
                }
                // A NATURAL/USING shared column appears exactly once under an
                // unqualified `*`: drop each coalesced column's RIGHT copy (the left
                // copy stays, carrying the coalesced value's position). A qualified
                // `table.*` above is untouched — it names one table and shows all of its
                // columns, shared or not.
                if !self.coalesced.is_empty() {
                    out.retain(|(reg, _)| !self.coalesced.iter().any(|c| c.right == *reg));
                }
            }
        }
        Ok(out)
    }

    /**
     * Like [`Self::expand_star`], but each expanded column carries its collation and
     * type — `(name, collation, type)` instead of `(register, name)`. A `*` column is a
     * bare column reference, so it inherits its source column's collation and type;
     * `compile::from::derived_schema` uses this so a `SELECT *` derived table / view /
     * CTE column matches a direct reference to the inner column.
     *
     * The column SET and its order are exactly [`Self::expand_star`]'s — including
     * dropping each unqualified NATURAL/USING shared column's RIGHT copy (by register), so
     * the surviving LEFT copy's collation is the one used, consistent with the register
     * `expand_star` keeps for that shared column.
     *
     * # Errors
     *
     * The same resolution errors as [`Self::expand_star`].
     */
    pub fn expand_star_cols(
        &self,
        table: Option<&str>,
    ) -> Result<Vec<(String, Collation, DataType)>> {
        let mut out: Vec<StarColumn> = Vec::new();
        match table {
            Some(t) => {
                let src = self
                    .sources
                    .iter()
                    .find(|s| s.exposed_name().eq_ignore_ascii_case(t))
                    .ok_or_else(|| {
                        Error::new(ErrorCode::UnknownTable, format!("Unknown table {t}"))
                    })?;
                out.extend(self.star_columns_typed(src, false)?);
            }
            None => {
                if self.sources.is_empty() {
                    return Err(Error::new(ErrorCode::SyntaxError, "no tables specified"));
                }
                for src in self.sources {
                    out.extend(self.star_columns_typed(src, true)?);
                }
                if !self.coalesced.is_empty() {
                    out.retain(|(reg, ..)| !self.coalesced.iter().any(|c| c.right == *reg));
                }
            }
        }
        Ok(out
            .into_iter()
            .map(|(_reg, name, coll, ty)| (name, coll, ty))
            .collect())
    }

    /**
     * The `*` columns of `src` ([`Source::star_columns_full`]) with the type a reference
     * to each has in this scope: a NATURAL/USING shared column's copy takes the USING key
     * type, and under an unqualified `*` (`unqualified`) its surviving left copy stands
     * for the coalesced column and takes that column's type.
     *
     * # Errors
     *
     * Same as [`Source::star_columns_full`].
     */
    fn star_columns_typed(&self, src: &Source, unqualified: bool) -> Result<Vec<StarColumn>> {
        let mut cols = src.star_columns_full()?;
        if self.coalesced.is_empty() {
            return Ok(cols);
        }
        for (reg, _, coll, ty) in &mut cols {
            if unqualified
                && let Some(c) = self.coalesced.iter().find(|c| c.left == *reg)
                && let Some(regs) = self.coalesced_regs_by_left(*reg)
            {
                let (data_type, collation) = self
                    .coalesced_meta_for_component(&regs, &c.name)
                    .unwrap_or_else(|| (c.data_type.clone(), c.collation));
                *ty = data_type;
                *coll = collation;
            } else if let Some(key) = self.using_key_type(*reg) {
                *ty = src.reference_type(key.clone());
            }
        }
        Ok(cols)
    }

    /**
     * Expand `*` / `table.*` into the PROJECTED expressions (with output names) — the
     * form a `SELECT` list emits. The column SET is exactly [`Self::expand_star`]'s, but
     * each USING/NATURAL shared column projects `COALESCE(left, right)` — the SAME value
     * a bare reference to it binds to via [`Self::resolve_column_expr`] — instead of a
     * bare `Column(left)`. This keeps the two star/name resolution paths in agreement:
     * on a RIGHT/FULL outer join's unmatched-right row the left copy is NULL-extended, so
     * a plain `Column(left)` would read NULL where the coalesced value is the present
     * right side (and diverge from real SQL). Coalescing applies ONLY to an
     * unqualified `*` (mirroring `resolve_column_expr`); a qualified `table.*` names one
     * table and projects each of its columns as-is.
     *
     * # Errors
     *
     * Same as [`Self::expand_star`].
     */
    pub fn expand_star_exprs(&self, table: Option<&str>) -> Result<Vec<(EvalExpr, String)>> {
        let cols = self.expand_star(table)?;
        let coalesce = table.is_none() && !self.coalesced.is_empty();
        Ok(cols
            .into_iter()
            .map(|(reg, name)| (self.star_column_expr(reg, coalesce), name))
            .collect())
    }

    /**
     * Like [`Self::expand_star_exprs`], with each column's static type (the type a bare
     * reference to it has, see [`Self::expand_star_cols`]).
     *
     * # Errors
     *
     * Same as [`Self::expand_star_cols`].
     */
    pub fn expand_star_typed(&self, table: Option<&str>) -> Result<Vec<(Bound, String)>> {
        let exprs = self.expand_star_exprs(table)?;
        let cols = self.expand_star_cols(table)?;
        debug_assert_eq!(
            exprs.len(),
            cols.len(),
            "the two star expansions keep one column set"
        );
        Ok(exprs
            .into_iter()
            .zip(cols)
            .map(|((expr, name), (_, _, ty))| (Bound::new(expr, ty), name))
            .collect())
    }

    /**
     * The projected expression for a surviving `*` column at register `reg`: the whole-
     * chain `COALESCE(...)` when `coalesce` is set and `reg` is the LEFT copy of a
     * coalesced shared column, else a plain `Column(reg)`. `expand_star` has already
     * dropped every right copy, so `reg` is the single surviving copy of its shared name;
     * we recover that name from the matching [`Coalesced`] entry and fold ALL same-name
     * entries via [`Self::coalesced_value`] — the SAME N-ary value a bare reference binds
     * to — so `*` and a bare name stay consistent even across a three-plus-table USING
     * chain (where a 2-ary fold over the first entry alone would drop a later operand).
     */
    fn star_column_expr(&self, reg: usize, coalesce: bool) -> EvalExpr {
        if coalesce && let Some(regs) = self.coalesced_regs_by_left(reg) {
            return fold_coalesce(regs);
        }
        EvalExpr::Column(reg)
    }
}

/** Fold component column registers into one coalesced USING value.*/
pub(crate) fn fold_coalesce(regs: Vec<usize>) -> EvalExpr {
    EvalExpr::Coalesce(regs.into_iter().map(EvalExpr::Column).collect())
}

/**
 * Native byte ordering for a base column, shared by name resolution and wildcard
 * expansion so their metadata cannot diverge.
 *
 * # Panics
 *
 * Panics if `i` is not a column index of `table`.
 */
fn base_column_collation(table: &TableDef, i: usize) -> Result<Collation> {
    collation_of(&table.columns[i])
}

/**
 * One column a `*` expands to: its register, name, collation, and type as a reference
 * to it has them.
 */
type StarColumn = (usize, String, Collation, DataType);

/** The declared or inferred static type of a catalog column.*/
fn base_column_type(table: &TableDef, i: usize) -> DataType {
    table.columns[i].data_type.clone()
}

/**
 * Resolve a named schema column within one source. A base table
 * resolves against its declared columns (a computed column reads its own
 * register); a derived table resolves against its [`SynthCol`] list, carrying that
 * column's own collation and type.
 *
 */
fn column_in_source(src: &Source, name: &str) -> Result<Option<ResolvedColumn>> {
    match src {
        Source::BaseTable { table, used, .. } => {
            for (i, col) in table.columns.iter().enumerate() {
                if col.name.eq_ignore_ascii_case(name) {
                    // Every by-name reference to a base column funnels here: the scan of
                    // the source reads the column.
                    used.mark(i);
                    let collation = base_column_collation(table, i)?;
                    return Ok(Some(ResolvedColumn {
                        reg: src.column_register(i),
                        collation,
                        data_type: src.reference_type(base_column_type(table, i)),
                        coalesced_regs: None,
                    }));
                }
            }
            Ok(None)
        }
        Source::Derived {
            columns,
            system,
            used,
            ..
        } => {
            // System ALIAS columns remain addressable by name while star expansion omits them.
            for (i, col) in columns.iter().enumerate() {
                if col.name.eq_ignore_ascii_case(name) {
                    used.mark(i);
                    mark_system_column(system, i);
                    return Ok(Some(ResolvedColumn {
                        reg: src.column_register(i),
                        collation: col.collation,
                        data_type: src.reference_type(col.data_type.clone()),
                        coalesced_regs: None,
                    }));
                }
            }
            Ok(None)
        }
    }
}

/** Mark column `i` of a system table source as read; nothing for another derived source. */
fn mark_system_column(system: &Option<SystemSource>, i: usize) {
    if let Some(system) = system {
        system.used.mark(i);
    }
}

/**
 * Resolve a column's declared `COLLATE 'locale'` into an interned [`Collation`],
 * or [`Collation::Binary`] when no collation was declared.
 */
fn collation_of(col: &ColumnDef) -> Result<Collation> {
    match &col.collation {
        Some(locale) => coordinator_collation::intern(locale),
        None => Ok(Collation::Binary),
    }
}

/**
 * Derive the inherited collation of an AST expression in `scope` (without recording
 * column-use or correlation side effects). Bare or parenthesized column references
 * inherit their column's collation; other expressions default to [`Collation::Binary`].
 */
pub(crate) fn expr_collation(scope: &Scope, expr: &coordinator_sql::Expr) -> Result<Collation> {
    use coordinator_sql::Expr;
    match expr {
        Expr::Column { table, name, .. } => {
            match scope.probe(|s| s.try_resolve_column(table.as_deref(), name)) {
                Ok(Some(rc)) => Ok(rc.collation),
                _ => Ok(Collation::Binary),
            }
        }
        Expr::Parenthesized(items) if items.len() == 1 => expr_collation(scope, &items[0]),
        _ => Ok(Collation::Binary),
    }
}

/**
 * Combine two operand collations in a comparison or set operation: an explicit locale
 * collation overrides [`Collation::Binary`], identical collations stay unchanged, and
 * two distinct non-binary locales fail with `BAD_COLLATION`.
 */
pub(crate) fn combine_collations(a: Collation, b: Collation) -> Result<Collation> {
    match (a, b) {
        (Collation::Binary, other) | (other, Collation::Binary) => Ok(other),
        (x, y) if x == y => Ok(x),
        (x, y) => Err(Error::new(
            ErrorCode::BadCollation,
            format!(
                "Conflicting collations '{}' and '{}'",
                coordinator_types::collation_name(x).unwrap_or_else(|| "BINARY".into()),
                coordinator_types::collation_name(y).unwrap_or_else(|| "BINARY".into()),
            ),
        )),
    }
}

/**
 * Derive the [`coordinator_types::CompareCollation`] for comparing `left` and `right`
 * in `scope`, supporting element-wise tuple collations and conflict checking.
 */
pub(crate) fn compare_collation(
    scope: &Scope,
    left: &coordinator_sql::Expr,
    right: &coordinator_sql::Expr,
) -> Result<coordinator_types::CompareCollation> {
    use coordinator_sql::{Expr, FunctionArgs};
    fn tuple_items(e: &Expr) -> Option<&[Expr]> {
        match e {
            Expr::Parenthesized(items) if items.len() > 1 => Some(items.as_slice()),
            Expr::Function {
                name,
                args: FunctionArgs::List(items),
                over: None,
                filter: None,
                ..
            } if name.eq_ignore_ascii_case("tuple") && items.len() > 1 => Some(items.as_slice()),
            _ => None,
        }
    }
    if let (Some(ls), Some(rs)) = (tuple_items(left), tuple_items(right))
        && ls.len() == rs.len()
    {
        let mut elems = Vec::with_capacity(ls.len());
        let mut any_locale = false;
        for (l, r) in ls.iter().zip(rs) {
            let c = combine_collations(expr_collation(scope, l)?, expr_collation(scope, r)?)?;
            if !c.is_binary() {
                any_locale = true;
            }
            elems.push(c);
        }
        if any_locale {
            return Ok(coordinator_types::CompareCollation::elements(elems));
        }
        return Ok(Collation::Binary.into());
    }
    let l = expr_collation(scope, left)?;
    let r = expr_collation(scope, right)?;
    Ok(combine_collations(l, r)?.into())
}

#[cfg(test)]
mod tests {
    /*!
     * Unit tests for the `Source` register/width contract. Most exercise the
     * `Source::Derived` half (a subquery in FROM / a CTE): a synthetic-schema source with
     * the CTE support builds on. The `BaseTable` half is exercised through the
     * integration suites, which check logical column positions end to end.
     */
    use super::*;

    /**
     * A derived `Int64` column with BINARY collation (the metadata is irrelevant to the
     * register mechanics under test here). Production builds a derived column from its
     * inner expression in `compile::from`.
     */
    fn synth(name: &str) -> SynthCol {
        SynthCol {
            name: name.to_string(),
            collation: Collation::Binary,
            data_type: DataType::Int64,
            hidden: false,
            register: None,
        }
    }

    /**
     * A `Source::Derived` named `name` exposing `cols` starting at register `base`.
     * `'static` because a derived source borrows nothing (unlike `BaseTable`'s
     * `&TableDef`); it coerces to any shorter scope lifetime by covariance.
     */
    fn derived(name: &str, cols: &[&str], base: usize) -> Source<'static> {
        Source::derived(
            name.to_string(),
            cols.iter().map(|c| synth(c)).collect(),
            base,
        )
    }

    /**
     * A `Coalesced` `Int64` join column pairing left/right registers for `name`, with
     * BINARY collation (the metadata is irrelevant to these register-level coalescing
     * tests), as `compile::from` builds one.
     */
    fn coalesced(name: &str, left: usize, right: usize) -> Coalesced {
        Coalesced {
            name: name.to_string(),
            left,
            right,
            collation: Collation::Binary,
            data_type: DataType::Int64,
            key_type: DataType::Int64,
        }
    }

    /**
     * The register a `Column` expression reads (panics otherwise). `EvalExpr` carries no
     * `PartialEq`, so column-resolution tests compare the extracted register instead.
     */
    fn col_reg(e: &EvalExpr) -> usize {
        match e {
            EvalExpr::Column(reg) => *reg,
            other => panic!("expected an EvalExpr::Column, got {other:?}"),
        }
    }

    #[test]
    fn derived_column_resolves_by_name_to_base_plus_index() {
        // base 5, as if this derived table were the right side of a join: col 0 -> reg 5,
        let d = derived("x", &["a", "b"], 5);
        let a = column_in_source(&d, "a").unwrap().expect("a resolves");
        assert_eq!(a.reg, 5);
        assert_eq!(
            a.data_type,
            DataType::Int64,
            "derived column has its inner column's type"
        );
        assert_eq!(a.collation, Collation::Binary);
        let b = column_in_source(&d, "B")
            .unwrap()
            .expect("case-insensitive match");
        assert_eq!(b.reg, 6);
        assert!(
            column_in_source(&d, "z").unwrap().is_none(),
            "unknown column is None"
        );
    }

    #[test]
    fn qualified_and_unqualified_derived_columns_resolve_to_the_same_register() {
        let sources = [derived("x", &["a", "b"], 0)];
        let scope = Scope::new(&sources);
        let q = scope.resolve_column(Some("x"), "b").expect("x.b resolves");
        let u = scope.resolve_column(None, "b").expect("bare b resolves");
        assert_eq!(q.reg, 1, "b is the 2nd derived column at base 0");
        assert_eq!(u.reg, 1);
        assert_eq!(q.data_type, u.data_type);
    }

    #[test]
    fn try_resolve_column_reports_not_found_as_none_but_ambiguous_as_err() {
        // Two sources both expose `a`; `b` is unique to the first; `zzz` is in neither.
        let sources = [derived("x", &["a", "b"], 0), derived("y", &["a"], 2)];
        let scope = Scope::new(&sources);
        // A unique name resolves to `Ok(Some(..))`.
        assert!(
            matches!(scope.try_resolve_column(None, "b"), Ok(Some(_))),
            "unique name resolves"
        );
        // A name that matches NO column anywhere is the not-found outcome: `Ok(None)`, NOT
        // an error.
        assert!(
            matches!(scope.try_resolve_column(None, "zzz"), Ok(None)),
            "unknown name is Ok(None)"
        );
        // A name that IS a column in two+ sources is AMBIGUOUS: it must stay `Err`, never
        // collapse to `Ok(None)`, or a caller would read a real column as something else.
        let e = scope.try_resolve_column(None, "a").unwrap_err();
        assert_eq!(
            e.error_code(),
            ErrorCode::AmbiguousColumn,
            "ambiguous name stays an error, got {e:?}"
        );
        // `try_resolve_column_expr` mirrors the same three outcomes.
        assert!(matches!(
            scope.try_resolve_column_expr(None, "b"),
            Ok(Some(_))
        ));
        assert!(matches!(
            scope.try_resolve_column_expr(None, "zzz"),
            Ok(None)
        ));
        assert!(scope.try_resolve_column_expr(None, "a").is_err());
        // The error-producing `resolve_column` errors on BOTH not-found and ambiguous.
        assert!(
            scope.resolve_column(None, "zzz").is_err(),
            "not-found still errors via resolve_column"
        );
        assert!(
            scope.resolve_column(None, "a").is_err(),
            "ambiguous still errors via resolve_column"
        );
    }

    #[test]
    fn total_width_sums_a_derived_source_by_its_own_width() {
        // Two derived sources placed at 0 and 2 give a combined width of 4 (2 + 2), no
        let sources = [derived("x", &["a", "b"], 0), derived("y", &["c", "d"], 2)];
        let scope = Scope::new(&sources);
        assert_eq!(scope.total_width(), 4);
    }

    /**
     * A `Scope` over two sources sharing a column `k`, with `k` coalesced (left copy at
     * 0, right copy at 2) — the shape `compile::from` builds for `x JOIN y USING (k)`.
     */
    fn coalesced_join_scope<'a>(
        sources: &'a [Source<'a>],
        coalesced: &'a [Coalesced],
    ) -> Scope<'a> {
        Scope {
            sources,
            coalesced,
            parent: None,
            grouping: None,
            saw_correlated: None,
            correlated_cols: None,
            nondeterministic: None,
            windowing: None,
            set_returning: None,
            udf_frame: None,
        }
    }

    #[test]
    fn coalesced_column_resolves_unambiguously_to_a_coalesce_expr() {
        // `x(k,a) JOIN y(k,b) USING (k)`: k appears in both sides (regs 0 and 2), but a
        // bare `k` must NOT be ambiguous — it resolves to COALESCE(Col(0), Col(2)).
        let sources = [derived("x", &["k", "a"], 0), derived("y", &["k", "b"], 2)];
        let coalesced = [coalesced("k", 0, 2)];
        let scope = coalesced_join_scope(&sources, &coalesced);

        match scope
            .resolve_column_expr(None, "k")
            .expect("bare k resolves")
        {
            EvalExpr::Coalesce(items) => {
                let regs: Vec<usize> = items.iter().map(col_reg).collect();
                assert_eq!(regs, vec![0, 2]);
            }
            other => panic!("expected COALESCE(left,right), got {other:?}"),
        }
        // The single-register resolver picks the LEFT copy (for its collation).
        assert_eq!(scope.resolve_column(None, "k").unwrap().reg, 0);
        // A non-shared column is unaffected: a bare `a` is a plain Column.
        assert_eq!(col_reg(&scope.resolve_column_expr(None, "a").unwrap()), 1);
    }

    #[test]
    fn coalesced_column_qualified_reference_reaches_each_side_directly() {
        // A qualified reference is never coalesced: `x.k` -> reg 0, `y.k` -> reg 2.
        let sources = [derived("x", &["k", "a"], 0), derived("y", &["k", "b"], 2)];
        let coalesced = [coalesced("k", 0, 2)];
        let scope = coalesced_join_scope(&sources, &coalesced);
        assert_eq!(
            col_reg(&scope.resolve_column_expr(Some("x"), "k").unwrap()),
            0
        );
        assert_eq!(
            col_reg(&scope.resolve_column_expr(Some("y"), "k").unwrap()),
            2
        );
    }

    #[test]
    fn star_over_a_coalesced_join_omits_the_right_copy() {
        // `SELECT *` over `x(k,a) JOIN y(k,b) USING (k)` yields k (left), a, b — the
        // right k is dropped so the shared column appears exactly once.
        let sources = [derived("x", &["k", "a"], 0), derived("y", &["k", "b"], 2)];
        let coalesced = [coalesced("k", 0, 2)];
        let scope = coalesced_join_scope(&sources, &coalesced);
        assert_eq!(
            scope.expand_star(None).unwrap(),
            vec![
                (0, "k".to_string()),
                (1, "a".to_string()),
                (3, "b".to_string())
            ],
        );
        // A qualified `y.*` still shows ALL of y's columns, including its own k copy.
        assert_eq!(
            scope.expand_star(Some("y")).unwrap(),
            vec![(2, "k".to_string()), (3, "b".to_string())],
        );
    }

    #[test]
    fn star_exprs_coalesces_the_shared_column_only_when_unqualified() {
        // `SELECT *` over `x(k,a) JOIN y(k,b) USING (k)` projects the shared k as
        // COALESCE(Col(0), Col(2)) — the SAME value a bare `k` binds to via
        // `resolve_column_expr` — while a and b stay plain columns. This agreement is
        // what makes `*` correct on a RIGHT/FULL outer join's unmatched-right row (the
        // left copy NULL-extended, the right copy present); a plain `Column(left)` there
        // would read NULL and diverge from both the bare name and the unqualified value.
        let sources = [derived("x", &["k", "a"], 0), derived("y", &["k", "b"], 2)];
        let coalesced = [coalesced("k", 0, 2)];
        let scope = coalesced_join_scope(&sources, &coalesced);

        let exprs = scope.expand_star_exprs(None).unwrap();
        let names: Vec<&str> = exprs.iter().map(|(_, n)| n.as_str()).collect();
        assert_eq!(
            names,
            vec!["k", "a", "b"],
            "right copy of k dropped; shape unchanged"
        );
        match &exprs[0].0 {
            EvalExpr::Coalesce(items) => {
                assert_eq!(items.iter().map(col_reg).collect::<Vec<_>>(), vec![0, 2]);
            }
            other => panic!("expected COALESCE(left,right) for the shared k, got {other:?}"),
        }
        assert_eq!(col_reg(&exprs[1].0), 1, "a is a plain column");
        assert_eq!(col_reg(&exprs[2].0), 3, "b is a plain column");

        // A qualified `x.*` names one table and never coalesces: its k is a plain column.
        let qexprs = scope.expand_star_exprs(Some("x")).unwrap();
        assert_eq!(
            col_reg(&qexprs[0].0),
            0,
            "x.* projects x.k as a plain Column, not COALESCE"
        );
        assert_eq!(col_reg(&qexprs[1].0), 1);
    }

    #[test]
    fn coalesced_column_folds_n_ary_across_a_three_table_using_chain() {
        // `x(k,a) JOIN y(k,b) USING(k) JOIN z(k,c) USING(k)` is left-associative, so the
        // FROM compiler records TWO same-name coalesced entries, both sharing x.k (reg 0)
        // as the left copy: {k: x.k(0), y.k(2)} then {k: x.k(0), z.k(4)}. A bare `k` and
        // `*`'s copy of it must fold ALL THREE distinct registers into one COALESCE, not
        // just the first pair — otherwise z.k is dropped and an outer row present only in z
        // reads NULL. Order is insertion order (left once, then each right): 0, 2, 4.
        let sources = [
            derived("x", &["k", "a"], 0),
            derived("y", &["k", "b"], 2),
            derived("z", &["k", "c"], 4),
        ];
        let coalesced = [coalesced("k", 0, 2), coalesced("k", 0, 4)];
        let scope = coalesced_join_scope(&sources, &coalesced);

        // A bare `k` folds x.k, y.k, z.k (regs 0, 2, 4) — the whole-chain value.
        match scope
            .resolve_column_expr(None, "k")
            .expect("bare k resolves")
        {
            EvalExpr::Coalesce(items) => {
                assert_eq!(
                    items.iter().map(col_reg).collect::<Vec<_>>(),
                    vec![0, 2, 4],
                    "bare k must COALESCE all three copies, not drop the third table's",
                );
            }
            other => panic!("expected an N-ary COALESCE for the chained k, got {other:?}"),
        }

        // `SELECT *` drops y.k and z.k (the right copies) and projects the surviving k as
        // the SAME three-way COALESCE, keeping `*` and the bare name in agreement.
        let exprs = scope.expand_star_exprs(None).unwrap();
        let names: Vec<&str> = exprs.iter().map(|(_, n)| n.as_str()).collect();
        assert_eq!(
            names,
            vec!["k", "a", "b", "c"],
            "one shared k, then a, b, c"
        );
        match &exprs[0].0 {
            EvalExpr::Coalesce(items) => {
                assert_eq!(
                    items.iter().map(col_reg).collect::<Vec<_>>(),
                    vec![0, 2, 4],
                    "the `*` copy of k must fold the whole chain too",
                );
            }
            other => panic!("expected an N-ary COALESCE for the `*` k, got {other:?}"),
        }
        assert_eq!(col_reg(&exprs[1].0), 1, "a is a plain column");
        assert_eq!(col_reg(&exprs[2].0), 3, "b is a plain column");
        assert_eq!(col_reg(&exprs[3].0), 5, "c is a plain column");
    }

    #[test]
    fn separate_using_joins_stay_isolated_in_star_and_are_ambiguous_unqualified() {
        // `(a(k String, va) FULL JOIN b(k String, vb) USING(k))
        //   CROSS JOIN (c(k Int64, vc) JOIN d(k Int64, vd) USING(k))`
        // produces two independent coalesced components named `k` with distinct roots (0 and 4).
        let sources = [
            Source::derived(
                "a".to_string(),
                vec![
                    SynthCol {
                        name: "k".to_string(),
                        collation: Collation::Binary,
                        data_type: DataType::String,
                        hidden: false,
                        register: None,
                    },
                    synth("va"),
                ],
                0,
            ),
            Source::derived(
                "b".to_string(),
                vec![
                    SynthCol {
                        name: "k".to_string(),
                        collation: Collation::Binary,
                        data_type: DataType::String,
                        hidden: false,
                        register: None,
                    },
                    synth("vb"),
                ],
                2,
            ),
            derived("c", &["k", "vc"], 4),
            derived("d", &["k", "vd"], 6),
        ];
        let coalesced = [
            Coalesced {
                name: "k".to_string(),
                left: 0,
                right: 2,
                collation: Collation::Binary,
                data_type: DataType::String.make_nullable(),
                key_type: DataType::String,
            },
            Coalesced {
                name: "k".to_string(),
                left: 4,
                right: 6,
                collation: Collation::Binary,
                data_type: DataType::Int64,
                key_type: DataType::Int64,
            },
        ];
        let scope = coalesced_join_scope(&sources, &coalesced);

        // Bare `k` is ambiguous across the two independent USING joins.
        let err = scope.resolve_column(None, "k").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::AmbiguousColumn);

        // `SELECT *` keeps both surviving `k` columns, each coalescing ONLY its own join
        // and preserving its own static type.
        let exprs = scope.expand_star_exprs(None).unwrap();
        let cols = scope.expand_star_cols(None).unwrap();
        assert_eq!(
            exprs.iter().map(|(_, n)| n.as_str()).collect::<Vec<_>>(),
            vec!["k", "va", "vb", "k", "vc", "vd"]
        );
        match &exprs[0].0 {
            EvalExpr::Coalesce(items) => {
                assert_eq!(items.iter().map(col_reg).collect::<Vec<_>>(), vec![0, 2]);
            }
            other => panic!("expected COALESCE(0, 2), got {other:?}"),
        }
        match &exprs[3].0 {
            EvalExpr::Coalesce(items) => {
                assert_eq!(items.iter().map(col_reg).collect::<Vec<_>>(), vec![4, 6]);
            }
            other => panic!("expected COALESCE(4, 6), got {other:?}"),
        }
        assert_eq!(cols[0].2, DataType::String.make_nullable());
        assert_eq!(cols[3].2, DataType::Int64);
    }

    #[test]
    fn coalesced_using_plus_uncoalesced_table_is_ambiguous_unqualified() {
        // `(a(k, va) JOIN b(k, vb) USING(k)) CROSS JOIN c(k, vc)`: bare `k` is ambiguous
        // between the coalesced `(a.k, b.k)` and the unrelated `c.k`.
        let sources = [
            derived("a", &["k", "va"], 0),
            derived("b", &["k", "vb"], 2),
            derived("c", &["k", "vc"], 4),
        ];
        let coalesced = [coalesced("k", 0, 2)];
        let scope = coalesced_join_scope(&sources, &coalesced);

        let err = scope.resolve_column(None, "k").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::AmbiguousColumn);

        // `SELECT *` emits COALESCE(0, 2) for the USING join and plain Column(4) for c.k.
        let exprs = scope.expand_star_exprs(None).unwrap();
        match &exprs[0].0 {
            EvalExpr::Coalesce(items) => {
                assert_eq!(items.iter().map(col_reg).collect::<Vec<_>>(), vec![0, 2]);
            }
            other => panic!("expected COALESCE(0, 2), got {other:?}"),
        }
        assert_eq!(col_reg(&exprs[3].0), 4);
    }

    #[test]
    fn balanced_parenthesized_using_tree_folds_all_four_copies_into_one_column() {
        // `(a JOIN b USING(k)) JOIN (c JOIN d USING(k)) USING(k)` records
        // `{0, 2}`, `{4, 6}`, `{0, 4}`: one connected component rooted at 0.
        let sources = [
            derived("a", &["k", "va"], 0),
            derived("b", &["k", "vb"], 2),
            derived("c", &["k", "vc"], 4),
            derived("d", &["k", "vd"], 6),
        ];
        let coalesced = [
            coalesced("k", 0, 2),
            coalesced("k", 4, 6),
            Coalesced {
                name: "k".to_string(),
                left: 0,
                right: 4,
                collation: Collation::Binary,
                data_type: DataType::Int64.make_nullable(),
                key_type: DataType::Int64,
            },
        ];
        let scope = coalesced_join_scope(&sources, &coalesced);

        match scope.resolve_column_expr(None, "k").unwrap() {
            EvalExpr::Coalesce(items) => {
                assert_eq!(
                    items.iter().map(col_reg).collect::<Vec<_>>(),
                    vec![0, 2, 4, 6]
                );
            }
            other => panic!("expected 4-way COALESCE, got {other:?}"),
        }
        assert_eq!(
            scope.resolve_column(None, "k").unwrap().data_type,
            DataType::Int64.make_nullable()
        );
        let exprs = scope.expand_star_exprs(None).unwrap();
        assert_eq!(
            exprs.iter().map(|(_, n)| n.as_str()).collect::<Vec<_>>(),
            vec!["k", "va", "vb", "vc", "vd"]
        );
        match &exprs[0].0 {
            EvalExpr::Coalesce(items) => {
                assert_eq!(
                    items.iter().map(col_reg).collect::<Vec<_>>(),
                    vec![0, 2, 4, 6]
                );
            }
            other => panic!("expected 4-way COALESCE in `*`, got {other:?}"),
        }
    }
}
