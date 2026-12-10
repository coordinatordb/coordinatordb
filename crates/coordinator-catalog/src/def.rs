/*! Typed table definitions shared by the catalog, planner, and storage engines. */

use crate::storage::{Capability, StorageBinding};
use coordinator_sql::{CodecSpec, Expr};
use coordinator_types::{
    DataType, Error, ErrorCode, Result, TextAnalyzer, TextIndexDef, Value, VectorIndexDef,
    VectorMetric, VectorQuantization, split_nested_name,
};

/** A declared column, including its default and computed value contract. */
#[derive(Debug, Clone)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub default: Option<String>,
    pub default_value: Option<Value>,
    pub generated: Option<GeneratedColumn>,
    /** Replace values with the data-type default after this expiration expression. */
    pub ttl: Option<Expr>,
    /** Column codec chain in write order. */
    pub codec: Vec<CodecSpec>,
}
impl ColumnDef {
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            default: None,
            default_value: None,
            generated: None,
            ttl: None,
            codec: Vec::new(),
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
     * existed could read, so `CHANGE TABLE ADD COLUMN` computes it for each existing row.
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

/** A global SQL user-defined scalar function stored in the catalog. */
#[derive(Debug, Clone)]
pub struct UserFunctionDef {
    /** Exact case-sensitive function name. */
    pub name: String,
    /** Declared parameter names in positional order; unique. */
    pub parameters: Vec<String>,
    /** Pre-parsed scalar expression body evaluated against `parameters`. */
    pub body: Expr,
    /** Canonical single-line `CREATE FUNCTION ...` text for metadata and introspection. */
    pub sql: String,
}
