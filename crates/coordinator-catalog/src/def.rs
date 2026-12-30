/*! Typed table definitions shared by the catalog, planner, and storage engines. */

use crate::storage::{Capability, StorageBinding};
use coordinator_sql::{
    AlterSequence, CodecSpec, CreateProcedure, CreateSequence, CreateTrigger, Expr, IdentityKind,
    ProcedureParam, QualifiedName, SequenceOptions, TriggerEvent, TriggerLevel, TriggerTiming,
    format_create_procedure, format_create_trigger,
};
use coordinator_types::{
    DataType, DatabaseId, Error, ErrorCode, Result, TextAnalyzer, TextIndexDef, Value,
    VectorIndexDef, VectorMetric, VectorQuantization, split_nested_name,
};

/** Identity or auto-increment metadata attached to a table column. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityColumn {
    /** Generation mode (`Always`, `ByDefault`, or `AutoIncrement`). */
    pub kind: IdentityKind,
    /** Backing sequence name in the same database (or temporary catalog). */
    pub sequence_name: String,
    /** Stable UUID of the backing sequence. */
    pub sequence_uuid: u128,
    /** User-supplied sequence options (`GENERATED ... AS IDENTITY (options)`). */
    pub options: SequenceOptions,
}

/** A declared column, including its default and computed value contract. */
#[derive(Debug, Clone)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub default: Option<String>,
    pub default_value: Option<Value>,
    pub generated: Option<GeneratedColumn>,
    /** Backing identity/auto-increment sequence contract, if declared on this column. */
    pub identity: Option<IdentityColumn>,
    /** Replace values with the data-type default after this expiration expression. */
    pub ttl: Option<Expr>,
    /** Column codec chain in write order. */
    pub codec: Vec<CodecSpec>,
    /** Optional ICU locale name (`COLLATE 'locale'`); `None` means binary byte ordering. */
    pub collation: Option<String>,
}
impl ColumnDef {
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            default: None,
            default_value: None,
            generated: None,
            identity: None,
            ttl: None,
            codec: Vec::new(),
            collation: None,
        }
    }
    pub fn missing_value(&self) -> Value {
        self.default_value
            .clone()
            .unwrap_or_else(|| self.data_type.default_value())
    }
    pub fn has_computed_default(&self) -> bool {
        self.default.is_some() && self.default_value.is_none()
    }
    pub fn is_virtual_generated(&self) -> bool {
        self.generated.as_ref().is_some_and(|column| !column.stored)
    }
}

/** An expression whose type a definition obtains from the planner. */
#[derive(Debug, Clone, Copy)]
pub enum ColumnExpression<'a> {
    Default(&'a Expr),
    Generated(&'a Expr),
    IndexKey(&'a Expr),
}

pub trait ColumnTypeInference: Send + Sync {
    /**
     * The type of `expr`, a column expression of `table`, or `None` when it reads a
     * column of `table` whose type is not known yet: one in `untyped`, typed in a later
     * round or in a dependency cycle.
     *
     * # Arguments
     *
     * * `table` - The table being built. Its columns in `untyped` hold a placeholder
     *   type; the store asks again, in rounds, once a round has typed more columns.
     * * `untyped` - The columns of `table`, by position, whose types are not known.
     * * `expr` - The expression and whether it reads the row.
     *
     * # Errors
     *
     * The binder's error for an expression that does not type: an unknown column or
     * function, an argument of a type the function does not take, ...
     */
    fn expression_type(
        &self,
        table: &TableDef,
        untyped: &[usize],
        expr: ColumnExpression<'_>,
    ) -> Result<Option<DataType>>;

    /**
     * The value of the `DEFAULT` expression `expr` of a column of `table` of type `ty`,
     * converted to it as an `INSERT` converts a value it writes into the column, when it
     * is one value for every row: an expression of constants (`1 + 2`, `[1, 2]`,
     * `to_date('2024-01-02') + 1`), computed now. `None` for one computed for each row
     * written: one that reads other columns of the row (`a + 1`, bound against `table`'s
     * columns), the clock (`CURRENT_TIMESTAMP`), or the session (`current_database()`).
     * Such a default has no value that a row written before the column
     * existed could read, so `ALTER TABLE ADD COLUMN` computes it for each existing row.
     *
     * # Errors
     *
     * The binder's error for an expression that does not bind (an unknown function, an
     * argument of a type the function does not take), the conversion's for a type that
     * has none to `ty` (`CANNOT_CONVERT_TYPE`), and the error of computing an expression
     * of constants, as the engine fails it while it folds the expression:
     * `CANNOT_PARSE_TEXT` for `to_uint8('x')`, `ILLEGAL_DIVISION` for `intDiv(1, 0)`.
     */
    fn default_value(&self, table: &TableDef, expr: &Expr, ty: &DataType) -> Result<Option<Value>>;

    /**
     * Check the aggregate functions the declared column type `ty` names, at any depth:
     * each `AggregateFunction(f, T...)` must name an aggregate `f` that takes `T...`, and
     * each `SimpleAggregateFunction(f, T)` one whose result over `T` is `T`. The store
     * calls it only for a type that names one ([`DataType::names_aggregate_function`]).
     *
     * # Errors
     *
     * `UNKNOWN_FUNCTION`, `WRONG_ARGUMENT_COUNT`, `ILLEGAL_TYPE_OF_ARGUMENT` or
     * `INVALID_TYPE_DEFINITION` for a function the type names wrongly (the planner's
     * `FunctionRegistry::check_state_type`).
     */
    fn check_aggregate_states(&self, ty: &DataType) -> Result<()>;

    /**
     * Return a binder that also resolves the supplied user-defined SQL functions.
     *
     * Catalog implementations call this when building or recovering table definitions
     * whose column expressions (`DEFAULT`, `ALIAS`, `REALIZED`, index keys) may invoke
     * user-defined functions. Test stubs that do not bind user functions may keep the
     * default `None`.
     */
    fn with_user_functions(
        &self,
        _functions: &[std::sync::Arc<UserFunctionDef>],
    ) -> Option<std::sync::Arc<dyn ColumnTypeInference>> {
        None
    }

    /** Test whether dropping a table qualifier preserves this reference's exact binding. */
    fn same_index_reference(&self, _: &TableDef, _: &Expr, _: &Expr) -> Result<bool> {
        Ok(false)
    }

    /** Resolve the expression and the physical columns required to evaluate it. */
    fn index_key(&self, table: &TableDef, expr: &Expr) -> Result<IndexKeyInputs> {
        let ty = self
            .expression_type(table, &[], ColumnExpression::IndexKey(expr))?
            .ok_or_else(|| Error::internal("Index key type is unresolved"))?;
        let dependencies = table
            .columns
            .iter()
            .enumerate()
            .filter_map(|(i, col)| crate::expr_references_column(expr, &col.name).then_some(i))
            .collect();
        Ok(IndexKeyInputs {
            data_type: ty,
            dependencies,
            aliases: Vec::new(),
        })
    }
}

/** The result type, stored columns, and expanded aliases of an index key. */
pub struct IndexKeyInputs {
    pub data_type: DataType,
    pub dependencies: Vec<usize>,
    pub aliases: Vec<usize>,
}

/** A REALIZED or ALIAS column's expression. */
#[derive(Debug, Clone)]
pub struct GeneratedColumn {
    pub expr: Expr,
    pub stored: bool,
}

/** A named CHECK constraint evaluated for each inserted row. */
#[derive(Debug, Clone, PartialEq)]
pub struct CheckDef {
    pub name: Option<String>,
    pub expr: Expr,
}

/** Relational key constraints declared on a table. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConstraintDefs {
    pub uniques: Vec<UniqueDef>,
    pub foreign_keys: Vec<ForeignKeyDef>,
}

/** A UNIQUE constraint over stored column positions. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueDef {
    pub name: Option<String>,
    pub columns: Vec<usize>,
}

/** A FOREIGN KEY whose parent identity remains stable across renames. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyDef {
    pub name: Option<String>,
    pub columns: Vec<usize>,
    pub parent: coordinator_sql::QualifiedName,
    pub parent_uuid: Option<u128>,
    pub parent_columns: Vec<String>,
    pub on_delete: coordinator_sql::ReferentialAction,
    pub on_update: coordinator_sql::ReferentialAction,
}

/** An immutable typed definition. The storage binding's UUID identifies its rows. */
#[derive(Debug, Clone)]
pub struct TableDef {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub checks: Vec<CheckDef>,
    pub constraints: ConstraintDefs,
    pub storage: StorageBinding,
}
/** Per-part ordering or aggregate data, identified independently of its SQL name. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionDef {
    pub id: u128,
    pub name: String,
    pub keys: Vec<usize>,
    pub aggregates: Vec<ProjectionAggregate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionAggregate {
    pub kind: crate::ProjectionAggregateKind,
    pub column: Option<usize>,
    pub result_type: DataType,
}

impl TableDef {
    pub fn projections(&self) -> &[ProjectionDef] {
        self.storage
            .projections
            .as_deref()
            .map_or(&[], Vec::as_slice)
    }

    /** Block summaries declared on this table, in declaration order. */
    pub fn skipping_indexes(&self) -> &[SkippingIndex] {
        &self.storage.skipping_indexes
    }

    pub fn require(&self, capability: Capability) -> Result<()> {
        self.storage.require(capability, &self.name)
    }
    pub fn stores_column(&self, column: usize) -> bool {
        !self.columns[column].is_virtual_generated()
    }
    pub fn nested_groups(&self) -> Vec<NestedGroup<'_>> {
        let mut groups: Vec<NestedGroup<'_>> = Vec::new();
        for (position, column) in self.columns.iter().enumerate() {
            if !matches!(column.data_type, DataType::Array(_)) {
                continue;
            }
            let Some((name, _)) = split_nested_name(&column.name) else {
                continue;
            };
            if let Some(group) = groups
                .iter_mut()
                .find(|group| group.name.eq_ignore_ascii_case(name))
            {
                group.columns.push(position);
            } else {
                groups.push(NestedGroup {
                    name,
                    columns: vec![position],
                });
            }
        }
        groups
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NestedGroup<'a> {
    pub name: &'a str,
    pub columns: Vec<usize>,
}
impl NestedGroup<'_> {
    /** Refuse a written row whose flattened Nested members have unequal array lengths. */
    pub fn check_row(&self, columns: &[ColumnDef], row: &[Value]) -> Result<()> {
        let mut first = None;
        for &position in &self.columns {
            let Some(Value::Array(values)) = row.get(position) else {
                continue;
            };
            match first {
                None => first = Some((position, values.len())),
                Some((first_position, size)) if values.len() != size => {
                    return Err(Error::new(
                        ErrorCode::SizesOfArraysDontMatch,
                        format!(
                            "Elements '{}' and '{}' of Nested data structure '{}' (Array columns) have different array sizes",
                            columns[first_position].name, columns[position].name, self.name,
                        ),
                    ));
                }
                Some(_) => {}
            }
        }
        Ok(())
    }
}

/** One durable index generation. Replacing its definition invalidates old summaries. */
#[derive(Debug, Clone)]
pub struct SkippingIndex {
    pub id: u128,
    pub name: String,
    pub expr: Expr,
    pub data_type: DataType,
    pub dependencies: Vec<usize>,
    pub granularity: usize,
    pub kind: SkippingIndexKind,
    pub(crate) sql_kind: coordinator_sql::IndexType,
    pub(crate) aliases: Vec<usize>,
}

/** The summary stored for one group of granules. */
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SkippingIndexKind {
    MinMax,
    Set(usize),
    BloomFilter(f64),
    FullText(TextIndexDef),
    VectorSimilarity(VectorIndexDef),
}

impl SkippingIndexKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::MinMax => "minmax",
            Self::Set(_) => "set",
            Self::BloomFilter(_) => "bloom_filter",
            Self::FullText(_) => "full_text",
            Self::VectorSimilarity(_) => "vector_similarity",
        }
    }

    pub fn from_sql(kind: &coordinator_sql::IndexType) -> Result<Self> {
        use coordinator_sql::{Literal, NumberValue};
        let argument = match kind.args.as_slice() {
            [Expr::Literal(Literal::Number(number))] => Some(number.value),
            _ => None,
        };
        match kind.name.to_ascii_lowercase().as_str() {
            "minmax" if kind.args.is_empty() => Ok(Self::MinMax),
            "minmax" => Err(Error::new(
                ErrorCode::InvalidArgument,
                "minmax takes no arguments",
            )),
            "set" => match argument {
                Some(NumberValue::UInt64(n)) if usize::try_from(n).is_ok() => {
                    Ok(Self::Set(n as usize))
                }
                _ => Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "set(N) requires a nonnegative integer limit",
                )),
            },
            "bloom_filter" if kind.args.is_empty() => Ok(Self::BloomFilter(0.025)),
            "bloom_filter" => match argument {
                Some(NumberValue::Float64(p)) if p > 0.0 && p < 1.0 => Ok(Self::BloomFilter(p)),
                _ => Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "bloom_filter(p) requires a probability between zero and one, exclusive",
                )),
            },
            "full_text" => text_index(kind).map(Self::FullText),
            "vector_similarity" => vector_index(kind).map(Self::VectorSimilarity),
            _ => Err(Error::new(
                ErrorCode::UnknownIndexType,
                format!("unknown index type: {}", kind.name),
            )),
        }
    }
}

fn text_index(kind: &coordinator_sql::IndexType) -> Result<TextIndexDef> {
    use coordinator_sql::{Expr, Literal, NumberValue};

    let invalid = || {
        Error::new(
            ErrorCode::InvalidArgument,
            "full_text takes ('simple'[, k1, b]) with k1 >= 0 and 0 <= b <= 1",
        )
    };
    let text = match kind.args.first() {
        Some(Expr::Literal(Literal::Text(text))) => text,
        _ => return Err(invalid()),
    };
    let analyzer = TextAnalyzer::from_name(text).ok_or_else(invalid)?;
    let number = |index: usize| match kind.args.get(index) {
        Some(Expr::Literal(Literal::Number(number))) => match number.value {
            NumberValue::Float64(value) if value.is_finite() => Some(value),
            NumberValue::UInt64(value) => Some(value as f64),
            NumberValue::Int64(value) if value >= 0 => Some(value as f64),
            _ => None,
        },
        _ => None,
    };
    if kind.args.len() != 1 && kind.args.len() != 3 {
        return Err(invalid());
    }
    let k1 = if kind.args.len() == 3 {
        number(1)
            .filter(|value| *value >= 0.0)
            .ok_or_else(invalid)?
    } else {
        1.2
    };
    let b = if kind.args.len() == 3 {
        number(2)
            .filter(|value| (0.0..=1.0).contains(value))
            .ok_or_else(invalid)?
    } else {
        0.75
    };
    Ok(TextIndexDef { analyzer, k1, b })
}

fn vector_index(kind: &coordinator_sql::IndexType) -> Result<VectorIndexDef> {
    use coordinator_sql::{Expr, Literal, NumberValue};

    let invalid = || {
        Error::new(
            ErrorCode::InvalidArgument,
            "vector_similarity takes ('hnsw', metric, dimensions[, quantization, connectivity, expansion_add])",
        )
    };
    let text = |index: usize| match kind.args.get(index) {
        Some(Expr::Literal(Literal::Text(text))) => Some(text.as_str()),
        _ => None,
    };
    let integer = |index: usize| match kind.args.get(index) {
        Some(Expr::Literal(Literal::Number(number))) => match number.value {
            NumberValue::UInt64(value) => u32::try_from(value).ok(),
            _ => None,
        },
        _ => None,
    };
    if !(3..=6).contains(&kind.args.len())
        || !text(0).is_some_and(|s| s.eq_ignore_ascii_case("hnsw"))
    {
        return Err(invalid());
    }
    let metric = text(1)
        .and_then(VectorMetric::from_name)
        .ok_or_else(invalid)?;
    let dimensions = integer(2)
        .filter(|dimensions| *dimensions > 0)
        .ok_or_else(invalid)?;
    let quantization = match kind.args.get(3) {
        Some(_) => text(3)
            .and_then(VectorQuantization::from_name)
            .ok_or_else(invalid)?,
        None => VectorQuantization::BF16,
    };
    let connectivity = match integer(4) {
        Some(value) if value <= 512 => {
            if value == 0 {
                32
            } else {
                value
            }
        }
        None if kind.args.len() < 5 => 32,
        _ => return Err(invalid()),
    };
    let expansion_add = match integer(5) {
        Some(value) if value <= 3200 => {
            if value == 0 {
                128
            } else {
                value
            }
        }
        None if kind.args.len() < 6 => 128,
        _ => return Err(invalid()),
    };
    Ok(VectorIndexDef {
        metric,
        dimensions,
        quantization,
        connectivity,
        expansion_add,
    })
}

/** A declared secondary index; its registered kind owns its implementation. */
#[derive(Debug, Clone)]
pub struct IndexDef {
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    pub kind: Option<String>,
    pub key_exprs: Vec<Option<Expr>>,
    pub key_types: Vec<DataType>,
}

/** A dictionary's stable identity, source, and key contract. */
#[derive(Debug, Clone)]
pub struct DictionaryDef {
    pub uuid: u128,
    pub name: String,
    pub source: coordinator_sql::QualifiedName,
    pub source_uuid: u128,
    pub key: Vec<String>,
}

/** A view's identity and stored CREATE statement. */
#[derive(Debug, Clone)]
pub struct ViewDef {
    pub uuid: u128,
    pub name: String,
    /** The header schema records the creation-session database, independent of its owner. */
    pub sql: String,
}

/** Prefix for catalog-owned hidden backing tables of materialized views without `TO`. */
pub const INNER_MV_TABLE_PREFIX: &str = ".inner_id.";

/** Return whether `name` is an internal catalog-owned materialized view backing table. */
pub fn is_inner_mv_table_name(name: &str) -> bool {
    name.starts_with(INNER_MV_TABLE_PREFIX)
}

/** Format the canonical hidden inner table name for a backing table UUID. */
pub fn inner_mv_table_name(inner_uuid: u128) -> String {
    format!(
        "{INNER_MV_TABLE_PREFIX}{}",
        coordinator_types::uuid_text(inner_uuid)
    )
}

/** Execution mode of a materialized view. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaterializedViewKind {
    /**
     * Triggered automatically on `INSERT` / `MERGE` / `ON CONFLICT` into the primary source
     * table (`source_table_uuid`, when resolved to a physical table or upstream MV target).
     */
    Incremental {
        source_db: Option<coordinator_types::DatabaseId>,
        source_table: Option<String>,
        source_table_uuid: Option<u128>,
    },
    /** Refreshed explicitly via `REFRESH MATERIALIZED VIEW` and optionally on a schedule. */
    Refreshable {
        schedule: Option<coordinator_sql::RefreshSchedule>,
    },
}

/** A materialized view's stable identity, target table binding, and stored DDL. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedViewDef {
    /** Stable identity of the materialized view itself. */
    pub uuid: u128,
    /** View name within its owning database. */
    pub name: String,
    /** Owning database ID. */
    pub db: coordinator_types::DatabaseId,
    /** Database holding the physical target table. */
    pub target_db: coordinator_types::DatabaseId,
    /** Target table name (either explicit `TO target` or `.inner_id.<uuid>`). */
    pub target_table: String,
    /** Target table UUID (stable across target renames). */
    pub target_table_uuid: u128,
    /** `true` when the catalog owns the hidden `.inner_id.<uuid>` table lifecycle. */
    pub owns_inner_table: bool,
    /**
     * Canonical single-line `CREATE MATERIALIZED VIEW ...` text. Its header schema records
     * the creation-session home database, just like `ViewDef::sql`.
     */
    pub sql: String,
    /** Execution mode: incremental on INSERT or refreshable (manual / scheduled). */
    pub kind: MaterializedViewKind,
    /** Direct source dependencies `(database_name, table_name)` for `system.table_catalog`. */
    pub dependencies: Vec<(String, String)>,
    /** Definer username recorded at creation time (empty when anonymous/embedded). */
    pub definer: String,
}

impl MaterializedViewDef {
    /** Return the triggering source table UUID when this is an incremental MV. */
    pub fn incremental_source_uuid(&self) -> Option<u128> {
        match &self.kind {
            MaterializedViewKind::Incremental {
                source_table_uuid, ..
            } => *source_table_uuid,
            MaterializedViewKind::Refreshable { .. } => None,
        }
    }

    /** Return the periodic refresh schedule when this is a scheduled refreshable MV. */
    pub fn refresh_schedule(&self) -> Option<&coordinator_sql::RefreshSchedule> {
        match &self.kind {
            MaterializedViewKind::Refreshable { schedule } => schedule.as_ref(),
            MaterializedViewKind::Incremental { .. } => None,
        }
    }
}

/** Typed parameter or output column in a SQL user-defined table or aggregate function. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserFunctionParam {
    /** Parameter or output column name. */
    pub name: String,
    /** Validated SQL data type. */
    pub data_type: DataType,
}

/** Semantic kind and pre-parsed AST body of a SQL user-defined function. */
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum UserFunctionKind {
    /** Scalar lambda UDF (`CREATE [TEMPORARY] FUNCTION name AS (p1, p2) -> expr`). */
    Scalar {
        /** Declared parameter names in positional order; unique. */
        parameters: Vec<String>,
        /** Pre-parsed scalar expression body evaluated against `parameters`. */
        body: Expr,
    },
    /** SQL table function / UDTF (`CREATE [TEMPORARY] FUNCTION name(p1 T1, ...) RETURNS TABLE (...) AS $$ SELECT ... $$`). */
    Table {
        /** Declared typed parameters in positional order; unique. */
        parameters: Vec<UserFunctionParam>,
        /** Declared output table columns `(name Type, ...)`; non-empty. */
        returns: Vec<UserFunctionParam>,
        /** Pre-parsed defining SELECT query. */
        body: coordinator_sql::Select,
    },
    /** SQL aggregate function / UDAF (`CREATE [TEMPORARY] FUNCTION name(p1 T1, ...) RETURNS R AGGREGATE (...)`). */
    Aggregate {
        /** Declared typed aggregate arguments in positional order; unique. */
        parameters: Vec<UserFunctionParam>,
        /** Declared final return data type. */
        return_type: DataType,
        /** Constant initial accumulator state expression. */
        init: Expr,
        /** Per-row state transition expression. */
        step: Expr,
        /** Partial state merge expression for parallel aggregation and spill. */
        merge: Expr,
        /** Optional finalization expression (defaults to returning state). */
        finalize: Option<Expr>,
    },
}

/** A global or session-temporary SQL user-defined function stored in the catalog. */
#[derive(Debug, Clone)]
pub struct UserFunctionDef {
    /** Exact case-sensitive function name. */
    pub name: String,
    /** Whether this function is session-local (`CREATE TEMPORARY FUNCTION`). */
    pub temporary: bool,
    /** Function kind, signature, and pre-parsed AST body. */
    pub kind: UserFunctionKind,
    /** Canonical single-line `CREATE [TEMPORARY] FUNCTION ...` text for metadata and introspection. */
    pub sql: String,
}

impl UserFunctionDef {
    /** Whether this function is a scalar lambda UDF. */
    pub fn is_scalar(&self) -> bool {
        matches!(self.kind, UserFunctionKind::Scalar { .. })
    }

    /** Whether this function is a SQL user-defined table function (UDTF). */
    pub fn is_table(&self) -> bool {
        matches!(self.kind, UserFunctionKind::Table { .. })
    }

    /** Whether this function is a SQL user-defined aggregate function (UDAF). */
    pub fn is_aggregate(&self) -> bool {
        matches!(self.kind, UserFunctionKind::Aggregate { .. })
    }

    /** Declared number of positional input parameters. */
    pub fn arity(&self) -> usize {
        match &self.kind {
            UserFunctionKind::Scalar { parameters, .. } => parameters.len(),
            UserFunctionKind::Table { parameters, .. }
            | UserFunctionKind::Aggregate { parameters, .. } => parameters.len(),
        }
    }
}

/** A persistent or temporary sequence definition stored in the catalog. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceDef {
    /** Stable identity used for state storage (`store/<3hex>/<uuid>/state.bin`) and replication. */
    pub uuid: u128,
    /** Sequence name within its database (or temporary catalog). */
    pub name: String,
    /** Declared scalar integer type: `Int16`, `Int32`, `Int64`, or `UInt64`. */
    pub data_type: DataType,
    /** Non-zero step added on each `nextval`. */
    pub increment: i128,
    /** Inclusive lower bound. */
    pub min_value: i128,
    /** Inclusive upper bound. */
    pub max_value: i128,
    /** Initial value returned before the first advance or after bare `RESTART`. */
    pub start_value: i128,
    /** Number of values reserved per durable state update (`>= 1`). */
    pub cache: u64,
    /** Whether reaching `max_value` / `min_value` wraps around instead of failing with `SEQUENCE_EXHAUSTED`. */
    pub cycle: bool,
    /** Owning table UUID when automatically created for an identity/auto-increment/serial column. */
    pub owned_by_table_uuid: Option<u128>,
    /** Owning column name within `owned_by_table_uuid`. */
    pub owned_by_column: Option<String>,
}

impl SequenceDef {
    /**
     * Resolve the inclusive `(min, max)` bounds for a supported sequence data type.
     *
     * # Errors
     *
     * `INVALID_DEFINITION` when `ty` is not `Int16`, `Int32`, `Int64`, or `UInt64`.
     */
    pub fn type_bounds(ty: &DataType) -> Result<(i128, i128)> {
        match ty {
            DataType::Int16 => Ok((i128::from(i16::MIN), i128::from(i16::MAX))),
            DataType::Int32 => Ok((i128::from(i32::MIN), i128::from(i32::MAX))),
            DataType::Int64 => Ok((i128::from(i64::MIN), i128::from(i64::MAX))),
            DataType::UInt64 => Ok((0, i128::from(u64::MAX))),
            other => Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("Sequence data type must be Int16, Int32, Int64, or UInt64, got {other}"),
            )),
        }
    }

    /**
     * Validate that a sequence step `increment` is non-zero and fits within the signed step
     * range of `data_type` (`type_min..=type_max` for signed types, `-type_max..=type_max`
     * for unsigned `UInt64` so descending unsigned sequences are supported).
     *
     * # Errors
     *
     * `INVALID_DEFINITION` when `increment` is `0` or outside the valid step bounds.
     */
    fn validate_increment(
        increment: i128,
        data_type: &DataType,
        type_min: i128,
        type_max: i128,
    ) -> Result<()> {
        if increment == 0 {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "INCREMENT must not be zero",
            ));
        }
        let min_increment = if type_min < 0 { type_min } else { -type_max };
        if increment < min_increment || increment > type_max {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("INCREMENT ({increment}) is out of range for type {data_type}"),
            ));
        }
        Ok(())
    }

    /**
     * Resolve a sequence's `AS <type>` name to a supported integer [`DataType`].
     *
     * # Errors
     *
     * `INVALID_DEFINITION` when the type name is unknown or not one of the four sequence types.
     */
    pub fn parse_data_type(name: &str) -> Result<DataType> {
        let ty = DataType::from_name(name).map_err(|_| {
            Error::new(
                ErrorCode::InvalidDefinition,
                format!("Sequence data type must be Int16, Int32, Int64, or UInt64, got {name}"),
            )
        })?;
        let _ = Self::type_bounds(&ty)?;
        Ok(ty)
    }

    /**
     * Validate and build a [`SequenceDef`] from a parsed `CREATE SEQUENCE` AST.
     *
     * # Errors
     *
     * `INVALID_DEFINITION` for unsupported data types, `INCREMENT 0`, `CACHE < 1`,
     * out-of-range bounds, `MINVALUE > MAXVALUE`, or `START` outside `[MINVALUE, MAXVALUE]`.
     */
    pub fn from_create_ast(create: &CreateSequence, uuid: u128) -> Result<Self> {
        let data_type = match create.options.data_type.as_deref() {
            Some(name) => Self::parse_data_type(name)?,
            None => DataType::Int64,
        };
        Self::from_options(
            uuid,
            create.name.name.clone(),
            data_type,
            &create.options,
            create.owned_by_table_uuid,
            create.owned_by_column.clone(),
        )
    }

    /**
     * Validate and build a [`SequenceDef`] from an explicit type and [`SequenceOptions`].
     *
     * Used by both `CREATE SEQUENCE` and column `GENERATED ... AS IDENTITY (options)`.
     *
     * # Errors
     *
     * `INVALID_DEFINITION` when any option violates sequence invariants.
     */
    pub fn from_options(
        uuid: u128,
        name: String,
        default_type: DataType,
        options: &SequenceOptions,
        owned_by_table_uuid: Option<u128>,
        owned_by_column: Option<String>,
    ) -> Result<Self> {
        let data_type = match options.data_type.as_deref() {
            Some(ty_name) => Self::parse_data_type(ty_name)?,
            None => {
                let _ = Self::type_bounds(&default_type)?;
                default_type
            }
        };
        let (type_min, type_max) = Self::type_bounds(&data_type)?;
        let increment = options.increment.unwrap_or(1);
        Self::validate_increment(increment, &data_type, type_min, type_max)?;
        let default_min = if increment > 0 { 1 } else { type_min };
        let default_max = if increment > 0 {
            type_max
        } else if type_min < 0 {
            -1
        } else {
            type_max
        };
        let min_value = match options.min_value {
            Some(Some(v)) => v,
            Some(None) | None => default_min,
        };
        let max_value = match options.max_value {
            Some(Some(v)) => v,
            Some(None) | None => default_max,
        };
        if min_value < type_min || min_value > type_max {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("MINVALUE ({min_value}) is out of range for type {data_type}"),
            ));
        }
        if max_value < type_min || max_value > type_max {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("MAXVALUE ({max_value}) is out of range for type {data_type}"),
            ));
        }
        if min_value > max_value {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("MINVALUE ({min_value}) must not be greater than MAXVALUE ({max_value})"),
            ));
        }
        let start_value =
            options
                .start
                .unwrap_or(if increment > 0 { min_value } else { max_value });
        if start_value < min_value || start_value > max_value {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!(
                    "START value ({start_value}) must be between MINVALUE ({min_value}) and MAXVALUE ({max_value})"
                ),
            ));
        }
        let cache = options.cache.unwrap_or(1);
        if cache < 1 {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("CACHE ({cache}) must be at least 1"),
            ));
        }
        let cycle = options.cycle.unwrap_or(false);
        Ok(Self {
            uuid,
            name,
            data_type,
            increment,
            min_value,
            max_value,
            start_value,
            cache,
            cycle,
            owned_by_table_uuid,
            owned_by_column,
        })
    }

    /**
     * Apply an `ALTER SEQUENCE` AST onto `self`, returning the updated definition and an
     * optional explicit restart value (`Some(v)` when `RESTART` or `RESTART WITH v` was given).
     *
     * # Errors
     *
     * `INVALID_DEFINITION` when the resulting sequence parameters violate bounds or invariants.
     */
    pub fn apply_change(&self, alter: &AlterSequence) -> Result<(Self, Option<i128>)> {
        let opts = &alter.options;
        let data_type = match opts.data_type.as_deref() {
            Some(ty_name) => Self::parse_data_type(ty_name)?,
            None => self.data_type.clone(),
        };
        let (type_min, type_max) = Self::type_bounds(&data_type)?;
        let increment = opts.increment.unwrap_or(self.increment);
        Self::validate_increment(increment, &data_type, type_min, type_max)?;
        let default_min = if increment > 0 { 1 } else { type_min };
        let default_max = if increment > 0 {
            type_max
        } else if type_min < 0 {
            -1
        } else {
            type_max
        };
        let min_value = match opts.min_value {
            Some(Some(v)) => v,
            Some(None) => default_min,
            None => self.min_value.clamp(type_min, type_max),
        };
        let max_value = match opts.max_value {
            Some(Some(v)) => v,
            Some(None) => default_max,
            None => self.max_value.clamp(type_min, type_max),
        };
        if min_value < type_min || min_value > type_max {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("MINVALUE ({min_value}) is out of range for type {data_type}"),
            ));
        }
        if max_value < type_min || max_value > type_max {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("MAXVALUE ({max_value}) is out of range for type {data_type}"),
            ));
        }
        if min_value > max_value {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("MINVALUE ({min_value}) must not be greater than MAXVALUE ({max_value})"),
            ));
        }
        let start_value = opts.start.unwrap_or(self.start_value);
        if start_value < min_value || start_value > max_value {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!(
                    "START value ({start_value}) must be between MINVALUE ({min_value}) and MAXVALUE ({max_value})"
                ),
            ));
        }
        let cache = opts.cache.unwrap_or(self.cache);
        if cache < 1 {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("CACHE ({cache}) must be at least 1"),
            ));
        }
        let cycle = opts.cycle.unwrap_or(self.cycle);
        let restart = match opts.restart {
            Some(Some(v)) => {
                if v < min_value || v > max_value {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        format!(
                            "RESTART value ({v}) must be between MINVALUE ({min_value}) and MAXVALUE ({max_value})"
                        ),
                    ));
                }
                Some(v)
            }
            Some(None) => Some(start_value),
            None => None,
        };
        Ok((
            Self {
                uuid: self.uuid,
                name: self.name.clone(),
                data_type,
                increment,
                min_value,
                max_value,
                start_value,
                cache,
                cycle,
                owned_by_table_uuid: self.owned_by_table_uuid,
                owned_by_column: self.owned_by_column.clone(),
            },
            restart,
        ))
    }

    /** Build a canonical `CREATE SEQUENCE` AST for Atomic metadata or `SHOW CREATE SEQUENCE`. */
    pub fn to_create_ast(
        &self,
        database: Option<&str>,
        temp: bool,
        include_metadata: bool,
    ) -> CreateSequence {
        CreateSequence {
            uuid: include_metadata.then_some(self.uuid),
            temp,
            if_not_exists: false,
            name: QualifiedName {
                schema: database.map(str::to_owned),
                name: self.name.clone(),
            },
            options: SequenceOptions {
                data_type: Some(self.data_type.to_string()),
                increment: Some(self.increment),
                min_value: Some(Some(self.min_value)),
                max_value: Some(Some(self.max_value)),
                start: Some(self.start_value),
                restart: None,
                cache: Some(self.cache),
                cycle: Some(self.cycle),
            },
            owned_by_table_uuid: if include_metadata {
                self.owned_by_table_uuid
            } else {
                None
            },
            owned_by_column: if include_metadata {
                self.owned_by_column.clone()
            } else {
                None
            },
        }
    }

    /** Convert a generated `i128` counter value into a typed [`Value`] matching `self.data_type`. */
    pub fn value_from_i128(&self, v: i128) -> Result<Value> {
        match self.data_type {
            DataType::Int16 => i16::try_from(v)
                .map(|n| Value::Int64(i64::from(n)))
                .map_err(|_| {
                    Error::new(
                        ErrorCode::SequenceExhausted,
                        format!("sequence \"{}\" value {v} out of Int16 range", self.name),
                    )
                }),
            DataType::Int32 => i32::try_from(v)
                .map(|n| Value::Int64(i64::from(n)))
                .map_err(|_| {
                    Error::new(
                        ErrorCode::SequenceExhausted,
                        format!("sequence \"{}\" value {v} out of Int32 range", self.name),
                    )
                }),
            DataType::Int64 => i64::try_from(v).map(Value::Int64).map_err(|_| {
                Error::new(
                    ErrorCode::SequenceExhausted,
                    format!("sequence \"{}\" value {v} out of Int64 range", self.name),
                )
            }),
            DataType::UInt64 => u64::try_from(v).map(Value::UInt64).map_err(|_| {
                Error::new(
                    ErrorCode::SequenceExhausted,
                    format!("sequence \"{}\" value {v} out of UInt64 range", self.name),
                )
            }),
            ref other => Err(Error::internal(format!(
                "unexpected sequence data type {other}"
            ))),
        }
    }
}

/**
 * One persistent or session-temporary trigger attached to a table.
 *
 * Persisted in `metadata/<db>/triggers/<name>.sql` using canonical `CREATE TRIGGER ...`
 * SQL with embedded `UUID` and target table `UUID`, so triggers survive `RENAME TABLE`,
 * `ALTER TABLE ... ENABLE/DISABLE TRIGGER`, transactional DDL, and online bootstrap.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerDef {
    /** Stable trigger identity. */
    pub uuid: u128,
    /** Owning database (`DatabaseId::TEMPORARY` for triggers on temporary tables). */
    pub db: DatabaseId,
    /** Trigger name in its declared case. */
    pub name: String,
    /** Stable UUID of the target table (survives `RENAME TABLE`). */
    pub table_uuid: u128,
    /** Display name of the target table (updated on `RENAME TABLE`). */
    pub table_name: String,
    /** `BEFORE` or `AFTER`. */
    pub timing: TriggerTiming,
    /** Non-empty list of DML events activating this trigger. */
    pub events: Vec<TriggerEvent>,
    /** `FOR EACH ROW` or `FOR EACH STATEMENT`. */
    pub level: TriggerLevel,
    /** Whether the trigger is enabled (`ALTER TABLE ... ENABLE/DISABLE TRIGGER`). */
    pub enabled: bool,
    /** Canonical user-visible `CREATE TRIGGER ...` SQL (without internal UUIDs). */
    pub sql: String,
}

impl TriggerDef {
    /** Build a [`TriggerDef`] from a parsed `CREATE TRIGGER` AST and resolved target table identity. */
    pub fn from_create_ast(
        create: &CreateTrigger,
        uuid: u128,
        db: DatabaseId,
        table_uuid: u128,
        table_name: String,
    ) -> Self {
        let mut display = create.clone();
        display.uuid = None;
        display.table_uuid = None;
        display.or_replace = false;
        display.if_not_exists = false;
        display.table = QualifiedName::bare(table_name.clone());
        let sql = format_create_trigger(&display, coordinator_sql::Layout::OneLine);
        Self {
            uuid,
            db,
            name: create.name.clone(),
            table_uuid,
            table_name,
            timing: create.timing,
            events: create.events.clone(),
            level: create.level,
            enabled: create.enabled,
            sql,
        }
    }

    /** Parse the canonical `CREATE TRIGGER` AST from `self.sql`. */
    pub fn parse_ast(&self) -> Result<CreateTrigger> {
        let ast = coordinator_sql::parse(&self.sql)?;
        match ast.statements.into_iter().next() {
            Some(coordinator_sql::Statement::CreateTrigger(ct)) => Ok(*ct),
            _ => Err(Error::format(format!(
                "Trigger {} metadata is not a CREATE TRIGGER statement",
                self.name
            ))),
        }
    }

    /** Format canonical metadata SQL including `UUID` and target table `UUID` for disk persistence. */
    pub fn metadata_sql(&self, db_name: Option<&str>) -> Result<String> {
        let mut ast = self.parse_ast()?;
        ast.uuid = Some(self.uuid);
        ast.table_uuid = Some(self.table_uuid);
        ast.or_replace = false;
        ast.if_not_exists = false;
        ast.enabled = self.enabled;
        ast.table = QualifiedName {
            schema: db_name.map(str::to_owned),
            name: self.table_name.clone(),
        };
        Ok(format_create_trigger(
            &ast,
            coordinator_sql::Layout::OneLine,
        ))
    }

    /** Format user-visible `SHOW CREATE TRIGGER` SQL (without internal UUIDs). */
    pub fn show_create_sql(&self, db_name: Option<&str>) -> Result<String> {
        let mut ast = self.parse_ast()?;
        ast.uuid = None;
        ast.table_uuid = None;
        ast.or_replace = false;
        ast.if_not_exists = false;
        ast.enabled = self.enabled;
        ast.table = QualifiedName {
            schema: db_name.map(str::to_owned),
            name: self.table_name.clone(),
        };
        Ok(format_create_trigger(
            &ast,
            coordinator_sql::Layout::OneLine,
        ))
    }

    /** Return a copy with `enabled` toggled and `sql` refreshed. */
    pub fn with_enabled(&self, enabled: bool) -> Result<Self> {
        let mut updated = self.clone();
        updated.enabled = enabled;
        let mut ast = self.parse_ast()?;
        ast.uuid = None;
        ast.table_uuid = None;
        ast.or_replace = false;
        ast.if_not_exists = false;
        ast.enabled = enabled;
        ast.table = QualifiedName::bare(self.table_name.clone());
        updated.sql = format_create_trigger(&ast, coordinator_sql::Layout::OneLine);
        Ok(updated)
    }

    /** Return a copy targeting `(new_db, new_table_name)` after `RENAME TABLE`. */
    pub fn with_renamed_table(&self, new_db: DatabaseId, new_table_name: String) -> Result<Self> {
        let mut updated = self.clone();
        updated.db = new_db;
        updated.table_name = new_table_name.clone();
        let mut ast = self.parse_ast()?;
        ast.uuid = None;
        ast.table_uuid = None;
        ast.or_replace = false;
        ast.if_not_exists = false;
        ast.enabled = self.enabled;
        ast.table = QualifiedName::bare(new_table_name);
        updated.sql = format_create_trigger(&ast, coordinator_sql::Layout::OneLine);
        Ok(updated)
    }

    /** Whether this trigger fires on `INSERT`. */
    pub fn matches_insert(&self) -> bool {
        self.events
            .iter()
            .any(|e| matches!(e, TriggerEvent::Insert))
    }

    /** Whether this trigger fires on `DELETE`. */
    pub fn matches_delete(&self) -> bool {
        self.events
            .iter()
            .any(|e| matches!(e, TriggerEvent::Delete))
    }

    /**
     * Whether this trigger fires on `UPDATE`.
     *
     * When `updated_columns` is `None`, returns `true` for any `UPDATE` trigger (used to
     * decide whether a table requires the `PlanNode::Update` path). When `Some(cols)`,
     * enforces `UPDATE OF (...)` column filtering case-insensitively.
     */
    pub fn matches_update(&self, updated_columns: Option<&[&str]>) -> bool {
        self.events.iter().any(|e| match e {
            TriggerEvent::Update { columns } => {
                if columns.is_empty() {
                    true
                } else if let Some(cols) = updated_columns {
                    cols.iter()
                        .any(|u| columns.iter().any(|c| c.eq_ignore_ascii_case(u)))
                } else {
                    true
                }
            }
            _ => false,
        })
    }

    /** `"BEFORE"` or `"AFTER"`. */
    pub fn timing_str(&self) -> &'static str {
        match self.timing {
            TriggerTiming::Before => "BEFORE",
            TriggerTiming::After => "AFTER",
        }
    }

    /** `"ROW"` or `"STATEMENT"`. */
    pub fn level_str(&self) -> &'static str {
        match self.level {
            TriggerLevel::Row => "ROW",
            TriggerLevel::Statement => "STATEMENT",
        }
    }

    /** Human-readable event description for `system.triggers`, e.g. `"INSERT OR UPDATE OF price"`. */
    pub fn event_labels(&self) -> String {
        let mut out = String::new();
        for (i, event) in self.events.iter().enumerate() {
            if i > 0 {
                out.push_str(" OR ");
            }
            match event {
                TriggerEvent::Insert => out.push_str("INSERT"),
                TriggerEvent::Delete => out.push_str("DELETE"),
                TriggerEvent::Update { columns } => {
                    out.push_str("UPDATE");
                    if !columns.is_empty() {
                        out.push_str(" OF ");
                        out.push_str(&columns.join(", "));
                    }
                }
            }
        }
        out
    }
}

/**
 * One persistent stored procedure in a database.
 *
 * Persisted in `metadata/<db>/procedures/<name>.sql` using canonical
 * `CREATE PROCEDURE ...` SQL with embedded `UUID`, supporting transactional DDL,
 * savepoints, 3PC crash recovery, and online replica bootstrap.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct ProcedureDef {
    /** Stable procedure identity. */
    pub uuid: u128,
    /** Owning database. */
    pub db: DatabaseId,
    /** Unqualified procedure name in its declared case. */
    pub name: String,
    /** Parameter signatures in declaration order. */
    pub params: Vec<ProcedureParam>,
    /** Canonical user-visible `CREATE PROCEDURE ...` SQL (without internal UUID). */
    pub sql: String,
}

impl ProcedureDef {
    /** Build a [`ProcedureDef`] from a parsed `CREATE PROCEDURE` AST. */
    pub fn from_create_ast(create: &CreateProcedure, uuid: u128, db: DatabaseId) -> Self {
        let mut display = create.clone();
        display.uuid = None;
        display.or_replace = false;
        display.if_not_exists = false;
        display.name = QualifiedName::bare(create.name.name.clone());
        let sql = format_create_procedure(&display, coordinator_sql::Layout::OneLine);
        Self {
            uuid,
            db,
            name: create.name.name.clone(),
            params: create.params.clone(),
            sql,
        }
    }

    /** Parse the canonical `CREATE PROCEDURE` AST from `self.sql`. */
    pub fn parse_ast(&self) -> Result<CreateProcedure> {
        let ast = coordinator_sql::parse(&self.sql)?;
        match ast.statements.into_iter().next() {
            Some(coordinator_sql::Statement::CreateProcedure(cp)) => Ok(*cp),
            _ => Err(Error::format(format!(
                "Procedure {} metadata is not a CREATE PROCEDURE statement",
                self.name
            ))),
        }
    }

    /** Format canonical metadata SQL including `UUID` for disk persistence. */
    pub fn metadata_sql(&self, db_name: Option<&str>) -> Result<String> {
        let mut ast = self.parse_ast()?;
        ast.uuid = Some(self.uuid);
        ast.or_replace = false;
        ast.if_not_exists = false;
        ast.name = QualifiedName {
            schema: db_name.map(str::to_owned),
            name: self.name.clone(),
        };
        Ok(format_create_procedure(
            &ast,
            coordinator_sql::Layout::OneLine,
        ))
    }

    /** Format user-visible `SHOW CREATE PROCEDURE` SQL (without internal UUID). */
    pub fn show_create_sql(&self, db_name: Option<&str>) -> Result<String> {
        let mut ast = self.parse_ast()?;
        ast.uuid = None;
        ast.or_replace = false;
        ast.if_not_exists = false;
        ast.name = QualifiedName {
            schema: db_name.map(str::to_owned),
            name: self.name.clone(),
        };
        Ok(format_create_procedure(
            &ast,
            coordinator_sql::Layout::OneLine,
        ))
    }

    /** Human-readable parameter list for `system.procedures`, e.g. `"IN a Int64, OUT b String"`. */
    pub fn parameter_summary(&self) -> String {
        let mut out = String::new();
        for (i, p) in self.params.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            out.push_str(p.mode.as_str());
            out.push(' ');
            out.push_str(&p.name);
            out.push(' ');
            out.push_str(&p.type_name);
            if let Some(default) = &p.default {
                out.push_str(" = ");
                out.push_str(&coordinator_sql::format_expr(default));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SequenceStateStore;
    use coordinator_sql::{Statement, parse};

    #[test]
    fn descending_uint64_sequence_create_alter_and_advance() {
        let ast = parse("CREATE SEQUENCE s AS UInt64 INCREMENT BY -1").unwrap();
        let [Statement::CreateSequence(create)] = ast.statements.as_slice() else {
            panic!("expected CREATE SEQUENCE");
        };
        let def = SequenceDef::from_create_ast(create, 101).unwrap();
        assert_eq!(def.data_type, DataType::UInt64);
        assert_eq!(def.increment, -1);
        assert_eq!(def.min_value, 0);
        assert_eq!(def.max_value, i128::from(u64::MAX));
        assert_eq!(def.start_value, i128::from(u64::MAX));

        let store = SequenceStateStore::new_in_memory();
        let first = store.nextval(None, None, &def).unwrap();
        assert_eq!(def.value_from_i128(first).unwrap(), Value::UInt64(u64::MAX));
        let second = store.nextval(None, None, &def).unwrap();
        assert_eq!(
            def.value_from_i128(second).unwrap(),
            Value::UInt64(u64::MAX - 1)
        );

        let bounded_ast = parse(
            "CREATE SEQUENCE s2 AS UInt64 INCREMENT BY -5 MINVALUE 0 MAXVALUE 10 START WITH 10",
        )
        .unwrap();
        let [Statement::CreateSequence(create2)] = bounded_ast.statements.as_slice() else {
            panic!("expected CREATE SEQUENCE");
        };
        let def2 = SequenceDef::from_create_ast(create2, 102).unwrap();
        assert_eq!(store.nextval(None, None, &def2).unwrap(), 10);
        assert_eq!(store.nextval(None, None, &def2).unwrap(), 5);
        assert_eq!(store.nextval(None, None, &def2).unwrap(), 0);
        assert_eq!(
            store.nextval(None, None, &def2).unwrap_err().error_code(),
            ErrorCode::SequenceExhausted
        );

        let alter_ast = parse("ALTER SEQUENCE s INCREMENT BY -10").unwrap();
        let [Statement::AlterSequence(alter)] = alter_ast.statements.as_slice() else {
            panic!("expected ALTER SEQUENCE");
        };
        let (altered, restart) = def.apply_change(alter).unwrap();
        assert_eq!(altered.increment, -10);
        assert_eq!(restart, None);

        let extreme_ok = SequenceDef::from_options(
            103,
            "s3".into(),
            DataType::UInt64,
            &SequenceOptions {
                increment: Some(-i128::from(u64::MAX)),
                ..SequenceOptions::default()
            },
            None,
            None,
        );
        assert!(extreme_ok.is_ok());

        let extreme_oob = SequenceDef::from_options(
            104,
            "s4".into(),
            DataType::UInt64,
            &SequenceOptions {
                increment: Some(-i128::from(u64::MAX) - 1),
                ..SequenceOptions::default()
            },
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(extreme_oob.error_code(), ErrorCode::InvalidDefinition);
    }
}
