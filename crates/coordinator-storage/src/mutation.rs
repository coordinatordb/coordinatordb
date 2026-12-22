/*!
 * What a statement hands a table engine to change rows it already holds, as the engine's
 * mutations do: `ALTER TABLE ... DELETE|UPDATE|DROP COLUMN|RENAME COLUMN|MODIFY COLUMN` and
 * `DELETE FROM`.
 *
 * A table engine does not evaluate SQL. A statement compiles what the mutation computes on its
 * connection, where the catalog is, into [`RowExpr`]s, which any thread evaluates over a row of
 * values. The compiled form holds no connection, so a background task applies it to a part
 * long after the statement ended.
 *
 * The same trait carries the value a part that lacks a column reads it as, when that value
 * is computed per row: `DEFAULT a + 1`, a `REALIZED` expression ([`FillCompiler`]).
 */

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_catalog::TableDef;
use coordinator_types::{DataType, Error, Result, Value};

use crate::table::KeyRange;

/**
 * An expression over a row of a table, compiled by a statement and evaluated by any thread.
 *
 * # Examples
 *
 * ```
 * use coordinator_storage::RowExpr;
 * use coordinator_types::{Result, Value};
 *
 * struct First;
 * impl RowExpr for First {
 *     fn eval(&self, row: &[Value]) -> Result<Value> {
 *         Ok(row[0].clone())
 *     }
 *     fn holds(&self, row: &[Value]) -> Result<bool> {
 *         Ok(!row[0].is_null())
 *     }
 *     fn reads(&self) -> &[usize] {
 *         &[0]
 *     }
 * }
 * assert_eq!(First.eval(&[Value::Int64(7)]).unwrap(), Value::Int64(7));
 * ```
 */
pub trait RowExpr: Send + Sync {
    /** Whether the same input row gives the same value across statements and background tasks. */
    fn is_deterministic(&self) -> bool {
        false
    }

    /**
     * The expression's value over `row`, the table's logical row: `[c0, …, c_{N-1}]` of the
     * definition it was compiled against, of which only [`reads`](RowExpr::reads) need
     * hold their values.
     *
     * # Errors
     *
     * The expression's evaluation errors (`CANNOT_PARSE_TEXT` from a cast, for example).
     */
    fn eval(&self, row: &[Value]) -> Result<Value>;

    /**
     * Whether the expression, taken as a condition over `row`, holds: a NULL or a false value
     * does not, as in a `WHERE`.
     *
     * # Errors
     *
     * As [`eval`](RowExpr::eval).
     */
    fn holds(&self, row: &[Value]) -> Result<bool>;

    /** The positions of the row's columns it reads, ascending. */
    fn reads(&self) -> &[usize];

    /**
     * Conservative ranges of the table's sorting key containing every row this predicate
     * can match. `None` means any key, including expressions that cannot provide stable
     * bounds; `Some([])` means no key. Bounds only skip work: every candidate row still
     * evaluates the complete predicate. The default gives no bounds.
     */
    fn key_ranges(&self) -> Option<Vec<KeyRange<'_>>> {
        None
    }

    /** Optional underlying bound expression for engines with inline payload-index pruning. */
    fn eval_expr(&self) -> Option<&coordinator_expr::EvalExpr> {
        None
    }
}

/** A column whose value is computed per row, for a row whose part lacks the column. */
#[derive(Clone)]
pub struct ComputedColumn {
    /** The column's position in the table's rows. */
    pub position: usize,
    /** The value, of the column's type, over the row's other columns. */
    pub expr: Arc<dyn RowExpr>,
}

/**
 * Compiles the computed columns of a table definition. It is set per database by whoever opens
 * the database ([`FillCompilerSlot`]): a table engine compiles no SQL, and a background merge
 * that materializes a column has no connection to ask.
 */
pub trait FillCompiler: Send + Sync {
    /**
     * Every column of `def` whose value is computed per row: a `DEFAULT` that is not one
     * value, and a generated column; each after the columns of those it reads, so evaluating
     * them in order over a row reads what the ones before wrote.
     *
     * # Errors
     *
     * The errors of binding the stored expressions.
     */
    fn computed_columns(&self, def: &TableDef) -> Result<Vec<ComputedColumn>>;
    /** Bind context-dependent fills to the table's database, including background work. */
    fn computed_columns_for_database(
        &self,
        def: &TableDef,
        _database: &str,
    ) -> Result<Vec<ComputedColumn>> {
        self.computed_columns(def)
    }
}

/**
 * The [`FillCompiler`] of a database, in its file store's caches
 * (`files.caches().get::<FillCompilerSlot>()`).
 */
#[derive(Default)]
pub struct FillCompilerSlot {
    compiler: Mutex<Option<Arc<dyn FillCompiler>>>,
}

impl FillCompilerSlot {
    /** The slot, locked. Setting it is one step, so a poisoned lock is taken over. */
    fn locked(&self) -> MutexGuard<'_, Option<Arc<dyn FillCompiler>>> {
        self.compiler.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /** Set the compiler, if none is set yet. */
    pub fn set(&self, compiler: Arc<dyn FillCompiler>) {
        self.locked().get_or_insert(compiler);
    }

    /**
     * The computed columns of `def`.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when no compiler is set and `def` has a column that needs one; the
     * errors of [`FillCompiler::computed_columns`].
     */
    pub fn computed_columns(&self, def: &TableDef) -> Result<Vec<ComputedColumn>> {
        let needs = def
            .columns
            .iter()
            .any(|c| c.has_computed_default() || c.generated.is_some());
        if !needs {
            return Ok(Vec::new());
        }
        let compiler = self.locked().clone();
        match compiler {
            Some(compiler) => compiler.computed_columns_for_database(
                def,
                if def.storage.database_name.is_empty() {
                    "default"
                } else {
                    &def.storage.database_name
                },
            ),
            None => Err(Error::internal(format!(
                "table {} has computed columns and nothing to compile them",
                def.name
            ))),
        }
    }
}

/** A validated lifecycle definition ready for background part maintenance. */
#[derive(Clone)]
pub struct TtlProgram {
    /** Database used when expression functions resolve their context. */
    pub current_database: Arc<str>,
    /** Ordered table rules. */
    pub rules: Vec<TtlRuleProgram>,
    /** Column rules by output position. */
    pub columns: Vec<TtlColumnProgram>,
}

impl TtlProgram {
    /** Whether this program has no work. */
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty() && self.columns.is_empty()
    }
}

/** One compiled table lifecycle rule. */
#[derive(Clone)]
pub struct TtlRuleProgram {
    /** Canonical rule identity persisted with part statistics. */
    pub id: Arc<str>,
    /** Temporal expression evaluated for each candidate row. */
    pub expr: Arc<dyn RowExpr>,
    /** Its possibly nullable temporal result type. */
    pub ty: DataType,
    /** Operation applied after expiration. */
    pub action: TtlActionProgram,
}

/** A compiled table lifecycle operation. */
#[derive(Clone)]
pub enum TtlActionProgram {
    /** Remove expired rows, optionally restricted by a predicate. */
    Delete {
        /** Additional condition evaluated only for expired rows. */
        predicate: Option<Arc<dyn RowExpr>>,
    },
    /** Fold expired rows into primary-key groups. */
    Rollup(TtlRollupProgram),
    /** Move a fully expired part to a configured disk. */
    MoveDisk(String),
    /** Move a fully expired part to a configured volume. */
    MoveVolume(String),
    /** Rewrite a fully expired part using this codec. */
    Recompress(coordinator_sql::CodecSpec),
}

/** A streaming key-prefix rollup. */
#[derive(Clone)]
pub struct TtlRollupProgram {
    /** Stored primary-key positions forming the group. */
    pub group_by: Vec<usize>,
    /** Aggregate assignments by output position. */
    pub set: Vec<TtlAssignment>,
}

/** One aggregate output assignment of a rollup. */
#[derive(Clone)]
pub struct TtlAssignment {
    /** Output column position. */
    pub position: usize,
    /** Bound aggregate and its argument expressions. */
    pub call: coordinator_expr::AggregateCall,
    /** Conversion from the aggregate result to the declared column type. */
    pub cast: coordinator_types::Caster,
}

/** One compiled column expiration rule. */
#[derive(Clone)]
pub struct TtlColumnProgram {
    /** Canonical rule identity persisted with part statistics. */
    pub id: Arc<str>,
    /** Output column replaced by its data-type default. */
    pub position: usize,
    /** Temporal expression evaluated for each candidate row. */
    pub expr: Arc<dyn RowExpr>,
    /** Its possibly nullable temporal result type. */
    pub ty: DataType,
}

/** Compiles stored lifecycle definitions without giving storage access to SQL state. */
pub trait TtlCompiler: Send + Sync {
    /** Bind `def` in `database` and return its thread-safe lifecycle program. */
    fn compile_ttl(&self, def: &TableDef, database: &str) -> Result<Arc<TtlProgram>>;
}

/** The lifecycle compiler installed when a database opens. */
#[derive(Default)]
pub struct TtlCompilerSlot {
    compiler: Mutex<Option<Arc<dyn TtlCompiler>>>,
}

impl TtlCompilerSlot {
    /** Install the first compiler; later connections of the database share it. */
    pub fn set(&self, compiler: Arc<dyn TtlCompiler>) {
        self.compiler
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(compiler);
    }

    /** Compile a table's rules, or return an empty program when it has none. */
    pub fn compile(&self, def: &TableDef) -> Result<Arc<TtlProgram>> {
        let empty = def
            .storage
            .clause
            .as_ref()
            .is_none_or(|clause| clause.ttl.is_empty())
            && def.columns.iter().all(|column| column.ttl.is_none());
        if empty {
            return Ok(Arc::new(TtlProgram {
                current_database: Arc::from("default"),
                rules: Vec::new(),
                columns: Vec::new(),
            }));
        }
        let compiler = self
            .compiler
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| {
                Error::internal(format!(
                    "table {} has TTL and nothing to compile it",
                    def.name
                ))
            })?;
        compiler.compile_ttl(
            def,
            if def.storage.database_name.is_empty() {
                "default"
            } else {
                &def.storage.database_name
            },
        )
    }
}

/** Compiled `PARTITION BY` expressions evaluated on logical table rows. */
#[derive(Clone)]
pub struct PartitionProgram {
    /** Evaluators for each expression item of `PARTITION BY` (empty for `PARTITION BY tuple()`). */
    pub exprs: Vec<Arc<dyn RowExpr>>,
    /** Declared result data type of each expression item. */
    pub data_types: Vec<DataType>,
    /** Sorted, deduplicated stored column positions referenced by `PARTITION BY`. */
    pub columns: Vec<usize>,
}

/** Compiles `PARTITION BY` expressions and evaluates constant `PARTITION <expr>` targets. */
pub trait PartitionCompiler: Send + Sync {
    /** Compile `def`'s `PARTITION BY` expressions for row-by-row partition routing. */
    fn compile_partition(&self, def: &TableDef) -> Result<Option<Arc<PartitionProgram>>>;

    /**
     * Evaluate a constant `PARTITION <expr>` clause (from `CHANGE TABLE` or `OPTIMIZE TABLE`)
     * into values cast to `def`'s partition key types.
     */
    fn eval_partition_target(
        &self,
        def: &TableDef,
        expr: &coordinator_sql::Expr,
    ) -> Result<Vec<Value>>;
}

/** Database-wide `PARTITION BY` compiler installed when a database opens. */
#[derive(Default)]
pub struct PartitionCompilerSlot {
    compiler: Mutex<Option<Arc<dyn PartitionCompiler>>>,
}

impl PartitionCompilerSlot {
    /** Install the first compiler; later connections of the database share it. */
    pub fn set(&self, compiler: Arc<dyn PartitionCompiler>) {
        self.compiler
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(compiler);
    }

    /** Compile `def`'s `PARTITION BY` clause, or return `Ok(None)` when unpartitioned. */
    pub fn compile(&self, def: &TableDef) -> Result<Option<Arc<PartitionProgram>>> {
        let Some(key) = &def.storage.partition_key else {
            return Ok(None);
        };
        if key.exprs.is_empty() {
            return Ok(None);
        }
        let compiler = self
            .compiler
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| {
                Error::internal(format!(
                    "table {} has PARTITION BY and nothing to compile it",
                    def.name
                ))
            })?;
        compiler.compile_partition(def)
    }

    /** Evaluate a constant `PARTITION <expr>` target against `def`'s partition key types. */
    pub fn eval_target(&self, def: &TableDef, expr: &coordinator_sql::Expr) -> Result<Vec<Value>> {
        let compiler = self
            .compiler
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| {
                Error::internal(format!(
                    "table {} has no partition compiler installed",
                    def.name
                ))
            })?;
        compiler.eval_partition_target(def, expr)
    }
}

/**
 * Convert a validated TTL temporal value to nanoseconds since the Unix epoch.
 *
 * # Returns
 *
 * `Ok(None)` for `NULL` (a `NULL` expiration never fires), or `Ok(Some(nanos))` in Unix
 * nanoseconds (negative before 1970).
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - `ty` is not a temporal type or `value` does not match its physical
 *   representation.
 */
pub fn ttl_expiration(ty: &DataType, value: &Value) -> Result<Option<i128>> {
    if value.is_null() {
        return Ok(None);
    }
    const DAY: i128 = 86_400_000_000_000;
    const SECOND: i128 = 1_000_000_000;
    let bad = || Error::internal(format!("TTL expression of type {ty} produced {value:?}"));
    let instant = match ty.remove_nullable() {
        DataType::Date => match value {
            Value::UInt64(days) => i128::from(*days) * DAY,
            _ => return Err(bad()),
        },
        DataType::Date32 => match value {
            Value::Int64(days) => i128::from(*days) * DAY,
            _ => return Err(bad()),
        },
        DataType::DateTime(_) => match value {
            Value::UInt64(seconds) => i128::from(*seconds) * SECOND,
            _ => return Err(bad()),
        },
        DataType::DateTime64(precision, _) => match value {
            Value::Int64(ticks) => {
                let factor = 10_i128.pow(u32::from(9 - precision));
                i128::from(*ticks) * factor
            }
            _ => return Err(bad()),
        },
        _ => {
            return Err(Error::internal(format!(
                "validated TTL expression has nontemporal type {ty}"
            )));
        }
    };
    Ok(Some(instant))
}

/**
 * Return the current Unix timestamp in nanoseconds, including dates before 1970.
 */
pub fn ttl_unix_nanos() -> i128 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i128,
        Err(error) => -(error.duration().as_nanos() as i128),
    }
}

/** One change of a table's columns a mutation brings a part in line with. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnCommand {
    /** Remove the files of the retired index identity from existing parts. */
    DropIndex(u128),
    /** Build the replacement generation over converted column values. */
    BuildIndex(u128),
    /** `DROP COLUMN name`: the part's files of the column go. */
    Drop(String),
    /** `RENAME COLUMN from TO to`: the part's files of the column change names. */
    Rename {
        /** The old name. */
        from: String,
        /** The new name. */
        to: String,
    },
    /** `MODIFY COLUMN name type`: the part's values of the column are converted. */
    Modify {
        /** The column. */
        name: String,
        /** The new type. */
        ty: DataType,
    },
}

/** One change of a table's rows, over the rows of the [`DataProgram`]'s definition. */
#[derive(Clone)]
pub enum DataCommand {
    /**
     * Remove the rows `predicate` holds for: `CHANGE TABLE ... DELETE WHERE`, or `DELETE FROM`,
     * which only marks them removed (`lightweight`).
     */
    Delete {
        /** Whether a row is removed. */
        predicate: Arc<dyn RowExpr>,
        /** A new delete mask instead of a rewrite of the part. */
        lightweight: bool,
    },
    /**
     * `CHANGE TABLE ... UPDATE`: give the columns of the rows `predicate` holds for new values,
     * which see the row as it was before this command.
     */
    Update {
        /** Whether a row is changed. */
        predicate: Arc<dyn RowExpr>,
        /** Each changed column's position and new value, of its type. */
        assignments: Vec<(usize, Arc<dyn RowExpr>)>,
        /**
         * The generated columns that read what changed, in dependency order, computed over
         * the changed row: an `UPDATE` keeps a `REALIZED` column true.
         */
        derived: Vec<(usize, Arc<dyn RowExpr>)>,
        /** Store sparse changed values instead of rewriting the part's changed columns. */
        lightweight: bool,
    },
    /** `CHANGE TABLE ... UPDATE _row_exists = 1`: nothing, as a removed row is never read again. */
    Nothing,
}

/** What a mutation that changes rows does, compiled against one definition of the table. */
#[derive(Clone)]
pub struct DataProgram {
    /** The submitting session's database, retained when a restart recompiles the SQL. */
    pub current_database: String,
    /** The definition the commands' expressions were compiled against. */
    pub def: Arc<TableDef>,
    /** The commands, in order: each sees the rows as the one before left them. */
    pub commands: Vec<DataCommand>,
}

/** A persisted row mutation awaiting compilation after a restart. */
pub struct UncompiledMutation {
    pub version: u64,
    pub commands: Vec<String>,
    /** The database used by unqualified subqueries and `current_database()`. */
    pub current_database: String,
}

impl DataProgram {
    /**
     * The positions of the columns the commands read or change, ascending: those a part must
     * supply to run the program, and those an `CHANGE TABLE ... DROP COLUMN` must wait for.
     */
    pub fn touched(&self) -> Vec<usize> {
        let mut touched: Vec<usize> = Vec::new();
        for command in &self.commands {
            match command {
                DataCommand::Delete { predicate, .. } => {
                    touched.extend_from_slice(predicate.reads())
                }
                DataCommand::Update {
                    predicate,
                    assignments,
                    derived,
                    ..
                } => {
                    touched.extend_from_slice(predicate.reads());
                    for (position, expr) in assignments.iter().chain(derived) {
                        touched.push(*position);
                        touched.extend_from_slice(expr.reads());
                    }
                }
                DataCommand::Nothing => {}
            }
        }
        for group in self.def.nested_groups() {
            let changes_member = self.commands.iter().any(|command| match command {
                DataCommand::Update {
                    assignments,
                    derived,
                    ..
                } => assignments
                    .iter()
                    .chain(derived)
                    .any(|(position, _)| group.columns.contains(position)),
                _ => false,
            });
            if changes_member {
                touched.extend(group.columns);
            }
        }
        touched.sort_unstable();
        touched.dedup();
        touched
    }
}

/** What a mutation does. */
#[derive(Clone)]
pub enum MutationBody {
    /** Publish or clear one index for each eligible existing part. */
    Index { id: u128, materialize: bool },
    /** It brings parts in line with changed columns: the names and types say everything. */
    Columns(Vec<ColumnCommand>),
    /** It changes rows. */
    Data(Arc<DataProgram>),
    /** It applies a table's lifecycle definition to existing parts. */
    Ttl(Arc<TtlProgram>),
}

/**
 * A mutation a statement hands a table ([`StorageTable::add_mutation`](crate::StorageTable::add_mutation)).
 *
 * # Examples
 *
 * ```
 * use coordinator_storage::{ColumnCommand, MutationBody, NewMutation};
 *
 * let drop = NewMutation {
 *     commands: vec!["DROP COLUMN c".to_string()],
 *     body: MutationBody::Columns(vec![ColumnCommand::Drop("c".to_string())]),
 *     catalog_version: None,
 * };
 * assert_eq!(drop.commands.len(), 1);
 * ```
 */
#[derive(Clone)]
pub struct NewMutation {
    /**
     * The text of each command, as `system.table_changes` and the mutation's file show it:
     * `DELETE WHERE a = 1`.
     */
    pub commands: Vec<String>,
    /** What it does. */
    pub body: MutationBody,
    /**
     * The exact metadata revisions before and after this column mutation's catalog change.
     * Their distinct identities also distinguish a drop-and-add with an unchanged schema.
     * Row mutations change no catalog revision and give `None`.
     */
    pub catalog_version: Option<(u128, u128)>,
}

/**
 * One command of one mutation of a table: a row of `system.table_changes`
 * ([`StorageTable::mutations`](crate::StorageTable::mutations)).
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutationInfo {
    /** The mutation's id, its file's name: `mutation_<version>.txt`. */
    pub mutation_id: String,
    /** The command's text, in parentheses: `(DELETE WHERE a = 1)`. */
    pub command: String,
    /** When it was submitted, in seconds since the Unix epoch. */
    pub create_time: u64,
    /** When it finished, in seconds since the Unix epoch; 0 when not, or after a restart. */
    pub finish_time: u64,
    /** The number it took from the table's block counter. */
    pub version: u64,
    /** The parts being mutated by it now. */
    pub parts_in_progress: Vec<String>,
    /** The parts it has yet to reach. */
    pub parts_to_do: Vec<String>,
    /** Why a part waits instead of being mutated. */
    pub postpone_reasons: Vec<(String, String)>,
    /** Every part has reached it. */
    pub is_done: bool,
    /** The part of its latest failure; empty without one. */
    pub latest_failed_part: String,
    /** When it last failed, in seconds since the Unix epoch; 0 without a failure. */
    pub latest_fail_time: u64,
    /** Why it last failed; empty without a failure. */
    pub latest_fail_reason: String,
    /** The name of the code of its latest failure; empty without one. */
    pub latest_fail_code: String,
}

/**
 * A mutation not yet finished, for a statement that may have to wait for it
 * ([`StorageTable::pending_mutations`](crate::StorageTable::pending_mutations)).
 */
/** A mutation category that changes how a part is read. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnReadKind {
    Data,
    Column,
    Metadata,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingMutation {
    /** The command category exposed by on-read counters, if it has one. */
    pub on_read: Option<OnReadKind>,
    /** The number it took from the table's block counter. */
    pub version: u64,
    /** The mutation's id, its file's name. */
    pub mutation_id: String,
    /** It renames a column: a later change of columns waits for it. */
    pub renames: bool,
    /** The names of the columns its commands read or change, for a mutation of rows. */
    pub touches: Vec<String>,
}
