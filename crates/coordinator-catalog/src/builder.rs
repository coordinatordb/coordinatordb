/*! Build a typed definition from the same AST on CREATE and metadata reload. */
use crate::{
    CheckDef, ColumnDef, ColumnExpression, ColumnTypeInference, ForeignKeyDef, GeneratedColumn,
    IdentityColumn, SampleKey, SequenceDef, StorageBinding, TableDef, UniqueDef,
};
use coordinator_sql::{
    ColumnConstraintKind, ColumnDef as SqlColumnDef, CreateTable, CreateTableBody, DefaultValue,
    Expr, IdentityKind, Literal, SequenceOptions, TableConstraintKind, format_expr,
};
use coordinator_types::{CastMode, Caster, DataType, Error, ErrorCode, Result};

/**
 * Build and validate columns, defaults, and constraints without allocating storage.
 *
 * # Errors
 *
 * Permanent definition, type, conversion, and dependency errors detected while binding.
 */
pub fn table_def_from_ast(
    stmt: &CreateTable,
    inference: Option<&dyn ColumnTypeInference>,
) -> Result<TableDef> {
    let CreateTableBody::Columns {
        columns,
        constraints,
        ..
    } = &stmt.body
    else {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "A SELECT must be materialized before creating its table",
        ));
    };
    if columns.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "A table must have columns",
        ));
    }
    for column in columns {
        for constraint in &column.constraints {
            let expr = match &constraint.kind {
                ColumnConstraintKind::Default(DefaultValue::Expr { expr, .. }) => Some(&**expr),
                ColumnConstraintKind::Generated { expr, .. } | ColumnConstraintKind::Ttl(expr) => {
                    Some(expr)
                }
                _ => None,
            };
            if expr.is_some_and(has_subquery) {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!(
                        "Default expression for column {} cannot contain a SELECT",
                        column.name
                    ),
                ));
            }
        }
    }
    let declared = columns
        .iter()
        .map(|column| column_data_type(column, inference))
        .collect::<Result<Vec<_>>>()?;
    let mut built = Vec::with_capacity(columns.len());
    for (position, column) in columns.iter().enumerate() {
        if columns[..position]
            .iter()
            .any(|other| other.name.eq_ignore_ascii_case(&column.name))
        {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("Column {} already exists", column.name),
            ));
        }
        let mut definition = ColumnDef::new(
            &column.name,
            declared[position].clone().unwrap_or(DataType::Nothing),
        );
        let is_serial = column
            .type_name
            .as_deref()
            .and_then(serial_data_type)
            .is_some();
        let mut identity_count = 0usize;
        for constraint in &column.constraints {
            match &constraint.kind {
                ColumnConstraintKind::Default(default) => {
                    definition.default = Some(match default {
                        DefaultValue::Literal(value) => format_expr(&Expr::Literal(value.clone())),
                        DefaultValue::Expr { expr, .. } => format_expr(expr),
                    });
                }
                ColumnConstraintKind::Generated { expr, stored } => {
                    definition.generated = Some(GeneratedColumn {
                        expr: expr.clone(),
                        stored: *stored,
                    })
                }
                ColumnConstraintKind::Identity(spec) => {
                    identity_count += 1;
                    definition.identity = Some(IdentityColumn {
                        kind: spec.kind,
                        sequence_name: spec.sequence_name.clone().unwrap_or_default(),
                        sequence_uuid: spec.sequence_uuid.unwrap_or(0),
                        options: spec.options.clone(),
                    });
                }
                ColumnConstraintKind::Ttl(expr) => definition.ttl = Some(expr.clone()),
                ColumnConstraintKind::Codec(codecs) => definition.codec = codecs.clone(),
                ColumnConstraintKind::Collate(locale) => {
                    if definition.collation.is_some() {
                        return Err(Error::new(
                            ErrorCode::InvalidDefinition,
                            format!("Column {} specifies COLLATE more than once", column.name),
                        ));
                    }
                    coordinator_collation::check_name(locale)?;
                    definition.collation = Some(locale.clone());
                }
                _ => {}
            }
        }
        if is_serial {
            if identity_count > 0 {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!(
                        "Column {} cannot combine SERIAL with another identity/AUTO_INCREMENT clause",
                        column.name
                    ),
                ));
            }
            definition.identity = Some(IdentityColumn {
                kind: IdentityKind::AutoIncrement,
                sequence_name: String::new(),
                sequence_uuid: 0,
                options: SequenceOptions::default(),
            });
        } else if identity_count > 1 {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!(
                    "Column {} cannot declare multiple identity/AUTO_INCREMENT clauses",
                    column.name
                ),
            ));
        }
        if definition.default.is_some() && definition.generated.is_some() {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "A computed column cannot also have a DEFAULT",
            ));
        }
        if let Some(identity) = &definition.identity {
            if definition.default.is_some() || definition.generated.is_some() {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!(
                        "Identity/AUTO_INCREMENT column {} cannot also have a DEFAULT or generated expression",
                        column.name
                    ),
                ));
            }
            if definition.data_type.is_nullable() {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!(
                        "Identity/AUTO_INCREMENT column {} cannot be Nullable",
                        column.name
                    ),
                ));
            }
            // Validate that the column's own declared type supports identity sequences and that
            // any explicit `AS <type>` option does not override or widen the column type.
            let _ = SequenceDef::type_bounds(&definition.data_type)?;
            if let Some(option_type) = identity.options.data_type.as_deref() {
                let parsed = SequenceDef::parse_data_type(option_type)?;
                if parsed != definition.data_type {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        format!(
                            "Identity column {} sequence type {parsed} must match column type {}",
                            column.name, definition.data_type
                        ),
                    ));
                }
            }
            // Validate identity sequence bounds, increment, start, and cache immediately.
            let _ = SequenceDef::from_options(
                0,
                column.name.clone(),
                definition.data_type.clone(),
                &identity.options,
                None,
                None,
            )?;
        }
        built.push(definition);
    }
    let checks = constraints
        .iter()
        .filter_map(|constraint| match &constraint.kind {
            TableConstraintKind::Check(expr) => Some(CheckDef {
                name: constraint.name.clone(),
                expr: expr.clone(),
            }),
            _ => None,
        })
        .collect();
    let mut table = TableDef {
        name: stmt.name.name.clone(),
        columns: built,
        checks,
        constraints: crate::ConstraintDefs::default(),
        storage: StorageBinding::default(),
    };
    table.constraints = build_constraints(&table, columns, constraints)?;
    type_columns(&mut table, columns, &declared, inference)?;
    for col in &table.columns {
        if let Some(locale) = &col.collation
            && !supports_column_collation(&col.data_type)
        {
            return Err(Error::new(
                ErrorCode::BadCollation,
                format!(
                    "Collation '{locale}' is not supported for column {} of type {}",
                    col.name, col.data_type
                ),
            ));
        }
    }
    for constraint in constraints {
        if let TableConstraintKind::Index(index) = &constraint.kind {
            let definition = build_index(&table, index, inference)
                .map_err(|error| error.with_context(format_args!("index {}", index.name)))?;
            table.storage.skipping_indexes.push(definition);
        } else if let TableConstraintKind::Projection(projection) = &constraint.kind {
            let definition = build_projection(&table, projection).map_err(|error| {
                error.with_context(format_args!("projection {}", projection.name))
            })?;
            let projections = table
                .storage
                .projections
                .get_or_insert_with(Default::default);
            std::sync::Arc::make_mut(projections).push(definition);
        }
    }
    if let Some(partition_key) = stmt
        .storage
        .as_ref()
        .and_then(|storage| storage.partition_by.as_ref())
    {
        table.storage.partition_key = Some(build_partition_key(&table, partition_key, inference)?);
    }
    if let Some(sample_expr) = stmt
        .storage
        .as_ref()
        .and_then(|storage| storage.sample_by.as_ref())
    {
        table.storage.sample_key = Some(build_sample_key(&table, sample_expr, inference)?);
    }
    Ok(table)
}

/**
 * Validate and resolve `PARTITION BY key` against `table`'s columns.
 *
 * Each item of `key` must be a deterministic scalar expression referencing only stored
 * columns of `table` (no subqueries, aggregates, window functions, or `VIRTUAL` columns).
 * `PARTITION BY tuple()` resolves to an empty [`PartitionKey`].
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` - a bare column name does not exist on `table`.
 * * `INVALID_DEFINITION` - references a subquery or a `VIRTUAL` generated column.
 */
fn build_partition_key(
    table: &TableDef,
    key: &coordinator_sql::StorageKey,
    inference: Option<&dyn ColumnTypeInference>,
) -> Result<crate::PartitionKey> {
    let mut exprs = Vec::new();
    let mut data_types = Vec::new();
    let mut columns = Vec::new();

    for item in key.items() {
        if has_subquery(item) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "PARTITION BY expression cannot contain a SELECT subquery",
            ));
        }
        let (ty, deps) = match item {
            Expr::Column {
                schema: None,
                table: None,
                name,
            } => {
                let Some(pos) = table
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(name))
                else {
                    return Err(Error::new(
                        ErrorCode::UnknownColumn,
                        format!("table {} has no column named {name}", table.name),
                    ));
                };
                if !table.stores_column(pos) {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        format!(
                            "column {}.{} of PARTITION BY is not stored (a VIRTUAL generated column)",
                            table.name, table.columns[pos].name
                        ),
                    ));
                }
                (table.columns[pos].data_type.clone(), vec![pos])
            }
            _ => match inference {
                Some(inf) => {
                    let inputs = inf.index_key(table, item)?;
                    if let Some(&alias) = inputs.aliases.first() {
                        return Err(Error::new(
                            ErrorCode::InvalidDefinition,
                            format!(
                                "column {}.{} of PARTITION BY is not stored (a VIRTUAL generated column)",
                                table.name, table.columns[alias].name
                            ),
                        ));
                    }
                    for &dep in &inputs.dependencies {
                        if !table.stores_column(dep) {
                            return Err(Error::new(
                                ErrorCode::InvalidDefinition,
                                format!(
                                    "column {}.{} of PARTITION BY is not stored (a VIRTUAL generated column)",
                                    table.name, table.columns[dep].name
                                ),
                            ));
                        }
                    }
                    (inputs.data_type, inputs.dependencies)
                }
                None => {
                    let deps: Vec<usize> = table
                        .columns
                        .iter()
                        .enumerate()
                        .filter_map(|(i, col)| {
                            crate::expr_references_column(item, &col.name).then_some(i)
                        })
                        .collect();
                    (DataType::String, deps)
                }
            },
        };
        exprs.push(item.clone());
        data_types.push(ty);
        columns.extend(deps);
    }

    columns.sort_unstable();
    columns.dedup();
    Ok(crate::PartitionKey {
        exprs,
        data_types,
        columns,
    })
}

/**
 * Validate and resolve `SAMPLE BY expr` against `table`'s columns.
 *
 * The expression must evaluate to an unsigned integer (`UInt8`, `UInt16`, `UInt32`, or
 * `UInt64`) and reference at least one stored column.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` - a bare column name does not exist on `table`.
 * * `INVALID_DEFINITION` - references no table column, a virtual column directly, or a subquery.
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - expression result type is not an unsigned integer.
 */
fn build_sample_key(
    table: &TableDef,
    expr: &Expr,
    inference: Option<&dyn ColumnTypeInference>,
) -> Result<SampleKey> {
    if has_subquery(expr) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "SAMPLE BY expression cannot contain a SELECT subquery",
        ));
    }
    let (data_type, mut columns) = match expr {
        Expr::Column {
            schema: None,
            table: None,
            name,
        } => {
            let Some(pos) = table
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(name))
            else {
                return Err(Error::new(
                    ErrorCode::UnknownColumn,
                    format!("table {} has no column named {name}", table.name),
                ));
            };
            if !table.stores_column(pos) {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!(
                        "column {}.{} of SAMPLE BY is not stored (a VIRTUAL generated column)",
                        table.name, table.columns[pos].name
                    ),
                ));
            }
            (table.columns[pos].data_type.clone(), vec![pos])
        }
        _ => match inference {
            Some(inf) => {
                let inputs = inf.index_key(table, expr)?;
                (inputs.data_type, inputs.dependencies)
            }
            None => {
                let deps: Vec<usize> = table
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(i, col)| {
                        crate::expr_references_column(expr, &col.name).then_some(i)
                    })
                    .collect();
                (DataType::UInt64, deps)
            }
        },
    };
    columns.sort_unstable();
    columns.dedup();
    if columns.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "SAMPLE BY expression must reference at least one table column",
        ));
    }
    if !matches!(
        data_type,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    ) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!(
                "SAMPLE BY expression must return an unsigned integer type (UInt8, UInt16, UInt32, or UInt64), got {data_type}"
            ),
        ));
    }
    Ok(SampleKey {
        expr: expr.clone(),
        data_type,
        columns,
        primary_key_column: None,
    })
}

/** Build typed key constraints after every table column has been resolved. */
fn build_constraints(
    table: &TableDef,
    columns: &[SqlColumnDef],
    constraints: &[coordinator_sql::TableConstraint],
) -> Result<crate::ConstraintDefs> {
    let mut result = crate::ConstraintDefs::default();
    for (position, column) in columns.iter().enumerate() {
        for constraint in &column.constraints {
            if matches!(constraint.kind, ColumnConstraintKind::Unique) {
                result.uniques.push(UniqueDef {
                    name: constraint.name.clone(),
                    columns: vec![position],
                });
            }
        }
    }
    for constraint in constraints {
        match &constraint.kind {
            TableConstraintKind::Unique { columns } => result.uniques.push(UniqueDef {
                name: constraint.name.clone(),
                columns: plain_key_columns(table, columns)?,
            }),
            TableConstraintKind::ForeignKey(key) => result.foreign_keys.push(ForeignKeyDef {
                name: constraint.name.clone(),
                columns: key
                    .columns
                    .iter()
                    .map(|name| key_column(table, name))
                    .collect::<Result<Vec<_>>>()?,
                parent: key.references.clone(),
                parent_uuid: key.referenced_uuid,
                parent_columns: key.referenced_columns.clone(),
                on_delete: key.on_delete,
                on_update: key.on_update,
            }),
            _ => {}
        }
    }
    let mut names = std::collections::BTreeSet::new();
    for name in table
        .checks
        .iter()
        .map(|check| &check.name)
        .chain(result.uniques.iter().map(|key| &key.name))
        .chain(result.foreign_keys.iter().map(|key| &key.name))
        .flatten()
    {
        if !names.insert(name.to_ascii_lowercase()) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("Constraint {name} is declared more than once"),
            ));
        }
    }
    Ok(result)
}

/** Resolve plain indexed columns of a UNIQUE key, rejecting expressions and duplicates. */
fn plain_key_columns(
    table: &TableDef,
    columns: &[coordinator_sql::IndexedColumn],
) -> Result<Vec<usize>> {
    columns
        .iter()
        .map(|column| match &column.target {
            coordinator_sql::IndexedColumnTarget::Name(name) => key_column(table, name),
            coordinator_sql::IndexedColumnTarget::Expr(_) => Err(Error::new(
                ErrorCode::InvalidDefinition,
                "UNIQUE requires plain column names",
            )),
        })
        .collect()
}

/** Find one key column and reject a repeated position within the same key. */
fn key_column(table: &TableDef, name: &str) -> Result<usize> {
    table
        .columns
        .iter()
        .position(|column| column.name.eq_ignore_ascii_case(name))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownColumn,
                format!("Unknown key column {name}"),
            )
        })
}

/** Bind a projection to physical columns and the exact aggregate states stored per part. */
fn build_projection(
    table: &TableDef,
    declaration: &coordinator_sql::ProjectionDeclaration,
) -> Result<crate::ProjectionDef> {
    use crate::ProjectionAggregateKind::{Count, Max, Min, Sum};
    use DataType::*;
    if table
        .projections()
        .iter()
        .any(|other| other.name.eq_ignore_ascii_case(&declaration.name))
    {
        return Err(Error::new(
            ErrorCode::ObjectAlreadyExists,
            "Projection already exists",
        ));
    }
    if declaration.keys.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "Projection requires at least one key",
        ));
    }
    let stored_column = |name: &str| {
        let column = key_column(table, name)?;
        if !table.stores_column(column) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("Projection requires a stored column: {name}"),
            ));
        }
        Ok(column)
    };
    let ordered = |ty: &DataType| {
        let base = match ty {
            DataType::LowCardinality(inner) => inner.as_ref(),
            other => other,
        };
        matches!(
            base,
            Int8 | Int16
                | Int32
                | Int64
                | UInt8
                | UInt16
                | UInt32
                | UInt64
                | Date
                | Date32
                | DateTime(_)
                | DateTime64(..)
                | String
                | FixedString(_)
        )
    };
    let keys = declaration
        .keys
        .iter()
        .map(|name| stored_column(name))
        .collect::<Result<Vec<_>>>()?;
    for (i, &key) in keys.iter().enumerate() {
        if keys[..i].contains(&key) || !ordered(&table.columns[key].data_type) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("Invalid projection key {}", table.columns[key].name),
            ));
        }
    }
    let mut aggregates = Vec::with_capacity(declaration.aggregates.len());
    for (kind, name) in &declaration.aggregates {
        let column = name.as_deref().map(stored_column).transpose()?;
        let input = column.map(|i| &table.columns[i].data_type);
        let result_type = match (kind, input) {
            (Count, _) => UInt64,
            (Sum, Some(Int8 | Int16 | Int32 | Int64)) => Int64,
            (Sum, Some(UInt8 | UInt16 | UInt32 | UInt64)) => UInt64,
            (Sum, Some(Float32 | Float64)) => Float64,
            (Min | Max, Some(ty)) if ordered(ty) => ty.clone(),
            _ => {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!("Unsupported projection input for {}", kind.name()),
                ));
            }
        };
        aggregates.push(crate::ProjectionAggregate {
            kind: *kind,
            column,
            result_type,
        });
    }
    Ok(crate::ProjectionDef {
        id: declaration
            .id
            .map_or_else(coordinator_types::new_uuid, Ok)?,
        name: declaration.name.clone(),
        keys,
        aggregates,
    })
}

/** Validate the index against the finished column schema before catalog publication. */
fn build_index(
    table: &TableDef,
    index: &coordinator_sql::IndexDeclaration,
    inference: Option<&dyn ColumnTypeInference>,
) -> Result<crate::SkippingIndex> {
    if table
        .skipping_indexes()
        .iter()
        .any(|other| other.name.eq_ignore_ascii_case(&index.name))
    {
        return Err(Error::new(
            ErrorCode::ObjectAlreadyExists,
            "Index already exists",
        ));
    }
    if has_subquery(&index.expr) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "Index expression cannot contain a SELECT",
        ));
    }
    let kind = crate::SkippingIndexKind::from_sql(&index.kind)?;
    let inference =
        inference.ok_or_else(|| Error::internal("Index keys require expression type inference"))?;
    let mut expr = index.expr.clone();
    crate::drop_checks::unqualify_index(&mut expr, table, inference)?;
    let inputs = inference.index_key(table, &expr)?;
    if matches!(kind, crate::SkippingIndexKind::VectorSimilarity(_)) {
        let valid_column = matches!(
            &expr,
            coordinator_sql::Expr::Column {
                schema: None,
                table: None,
                ..
            }
        ) && inputs.dependencies.len() == 1
            && table.stores_column(inputs.dependencies[0]);
        let valid_type = matches!(
            &inputs.data_type,
            coordinator_types::DataType::Array(element)
                if matches!(
                    element.as_ref(),
                    coordinator_types::DataType::Float16
                        | coordinator_types::DataType::Float32
                        | coordinator_types::DataType::Float64
                        | coordinator_types::DataType::BFloat16
                )
        );
        if !valid_column || !valid_type {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "vector_similarity requires one stored Array(Float16), Array(Float32), Array(Float64), or Array(BFloat16) column of a ColumnStore table",
            ));
        }
    }
    if matches!(kind, crate::SkippingIndexKind::FullText(_)) {
        let valid_column = matches!(
            &expr,
            coordinator_sql::Expr::Column {
                schema: None,
                table: None,
                ..
            }
        ) && inputs.dependencies.len() == 1
            && table.stores_column(inputs.dependencies[0]);
        if !valid_column || inputs.data_type != coordinator_types::DataType::String {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "full_text requires one stored String column of a ColumnStore table",
            ));
        }
    }
    inputs.data_type.validate_key()?;
    Ok(crate::SkippingIndex {
        id: index.id.map_or_else(coordinator_types::new_uuid, Ok)?,
        name: index.name.clone(),
        expr,
        data_type: inputs.data_type,
        dependencies: inputs.dependencies,
        aliases: inputs.aliases,
        granularity: index.granularity,
        kind,
        sql_kind: index.kind.clone(),
    })
}

/** Map `SMALLSERIAL` / `SERIAL` / `BIGSERIAL` column type aliases to their underlying integer types. */
pub(crate) fn serial_data_type(name: &str) -> Option<DataType> {
    match name.trim().to_ascii_lowercase().as_str() {
        "smallserial" => Some(DataType::Int16),
        "serial" => Some(DataType::Int32),
        "bigserial" => Some(DataType::Int64),
        _ => None,
    }
}

fn column_data_type(
    c: &SqlColumnDef,
    inference: Option<&dyn ColumnTypeInference>,
) -> Result<Option<DataType>> {
    let Some(name) = c.type_name.as_deref() else {
        return Ok(None);
    };
    let in_column = |e: Error| e.with_context(format_args!("column {}", c.name));
    // A user's `Nested` column reaches here flattened into its `Array` columns
    // (`flatten_nested_columns`); one that does not, from `CREATE TABLE ... AS SELECT`,
    // is a column of the `Nested` type.
    let declared = match serial_data_type(name) {
        Some(serial_ty) => serial_ty,
        None => DataType::from_name(name).map_err(in_column)?,
    };
    // The parser accepts at most one nullability modifier per column.
    let modifier = c.constraints.iter().find_map(|k| match k.kind {
        ColumnConstraintKind::Null => Some(true),
        ColumnConstraintKind::NotNull => Some(false),
        _ => None,
    });
    let t = match modifier {
        Some(_) if declared.is_nullable() => {
            return Err(in_column(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!("cannot use a NULL or NOT NULL modifier with the Nullable type {declared}"),
            )));
        }
        Some(true) => DataType::nullable(declared).map_err(in_column)?,
        Some(false) => declared,
        None if has_null_default(c) && !declared.holds_null() => match declared.make_nullable() {
            t if t.is_nullable_or_lc_nullable() => t,
            // `make_nullable` leaves a type that cannot be inside `Nullable` as it is;
            // `nullable` gives its error.
            _ => DataType::nullable(declared).map_err(in_column)?,
        },
        None => declared,
    };
    t.validate_column().map_err(in_column)?;
    if t.names_aggregate_function() {
        // The aggregate functions are the planner's registry's, so a store without the
        // planner's part fails closed rather than accept a function it cannot check.
        let Some(inference) = inference else {
            return Err(in_column(Error::internal(
                "an aggregate function type needs the planner's column type inference",
            )));
        };
        inference.check_aggregate_states(&t).map_err(in_column)?;
    }
    Ok(Some(t))
}

/** True when column `c`'s `DEFAULT` is the `NULL` literal, parenthesized or not. */
fn has_null_default(c: &SqlColumnDef) -> bool {
    c.constraints.iter().any(|k| match &k.kind {
        // The parser reads a parenthesized `DEFAULT (NULL)` as the literal too.
        ColumnConstraintKind::Default(DefaultValue::Literal(Literal::Null)) => true,
        _ => false,
    })
}

/**
 * Type the columns of `def` declared without a type (`declared[i]` is `None`), check
 * the expressions of the others against their types, and fold every `DEFAULT` that has
 * one value to that value of its column's type ([`ColumnDef::default_value`]): a
 * literal itself, any other expression through `inference`
 * ([`ColumnTypeInference::default_value`]), which computes it when it is a constant. `columns` are the
 * statement's column definitions, parallel to `def.columns`, which still hold each
 * column's modifiers and its `DEFAULT` as written.
 *
 * A column declared without a type takes the type of its generation expression or
 * `DEFAULT`, made `Nullable` by a `NULL` modifier: a literal's own type
 * ([`Literal::data_type`]), any other expression's from `inference` (see
 * [`ColumnTypeInference`]). A generation expression may read a column that is itself
 * typed so, declared before or after it, so the columns are typed in rounds: each round
 * types every column whose expression now has a type, and the rounds stop when one types
 * none. A column still without a type then reads itself through its expression.
 *
 * A column declared with a type checks that the type of its expression converts to it,
 * (`a Array(UInt8) DEFAULT (1)` is refused); without an `inference`
 * only a literal is checked.
 *
 * # Errors
 *
 * Each error names the column (`column a: ...`) and keeps the code of its cause:
 *
 * * `CIRCULAR_REFERENCE` - a column declared without a type whose expression depends
 *   on itself (`a AS (a + 1)`).
 * * `INTERNAL_ERROR` - a column declared without a type whose expression is not a
 *   literal, and no `inference` to type it.
 * * The checks of [`DataType::validate_column`] for an inferred type: `a DEFAULT NULL`
 *   is a `Nullable(Nothing)`, which a column cannot be
 *   (`DATA_TYPE_CANNOT_BE_USED_IN_TABLES`).
 * * The binder's error for an expression that does not type.
 * * The conversion's error for an expression whose type does not convert to its
 *   column's, or a literal `DEFAULT` that is no value of it: `CANNOT_PARSE_TEXT` for `a
 *   UInt8 DEFAULT 'x'`, `CANNOT_CONVERT_TYPE` for `a Int32 NOT NULL DEFAULT NULL`.
 * * The error of computing a `DEFAULT` of constants
 *   ([`ColumnTypeInference::default_value`]): `ILLEGAL_DIVISION` for `a Int64 DEFAULT
 *   intDiv(1, 0)`.
 */
fn type_columns(
    def: &mut TableDef,
    columns: &[SqlColumnDef],
    declared: &[Option<DataType>],
    inference: Option<&dyn ColumnTypeInference>,
) -> Result<()> {
    let mut pending: Vec<usize> = (0..columns.len())
        .filter(|&i| declared[i].is_none())
        .collect();
    while !pending.is_empty() {
        let before = pending.len();
        let mut i = 0;
        while i < pending.len() {
            let column = pending[i];
            let in_column =
                |e: Error| e.with_context(format_args!("column {}", columns[column].name));
            match column_expression_type(def, &columns[column], column, &pending, inference)
                .map_err(in_column)?
            {
                Some(t) => {
                    def.columns[column].data_type =
                        inferred_column_type(&columns[column], t).map_err(in_column)?;
                    pending.remove(i);
                }
                None => i += 1,
            }
        }
        if pending.len() == before {
            let name = &columns[pending[0]].name;
            return Err(Error::new(
                ErrorCode::CircularReference,
                format!("cannot infer the type of column {name}: its expression depends on itself"),
            ));
        }
    }
    for (i, c) in columns.iter().enumerate() {
        let in_column = |e: Error| e.with_context(format_args!("column {}", c.name));
        let ty = def.columns[i].data_type.clone();
        if let Some(lit) = literal_default(c) {
            let caster = Caster::new(&lit.data_type(), &ty, CastMode::Cast).map_err(in_column)?;
            if let Some(v) = lit.constant_value() {
                def.columns[i].default_value = Some(caster.cast(v).map_err(in_column)?);
            }
        } else if let Some(inference) = inference
            && let Some(expr) = column_expression(&def.columns[i], c)
        {
            if declared[i].is_some()
                && let Some(t) = inference
                    .expression_type(def, &[], expr)
                    .map_err(in_column)?
            {
                Caster::new(&t, &ty, CastMode::Cast).map_err(in_column)?;
            }
            if let Some(default) = default_expression(c) {
                def.columns[i].default_value = inference
                    .default_value(def, default, &ty)
                    .map_err(in_column)?;
            }
        }
    }
    Ok(())
}

/**
 * The expression column `c` (defined as `column`) takes its value from, when it is not a
 * literal `DEFAULT`: its generation expression or its `DEFAULT` expression.
 */
fn column_expression<'a>(
    column: &'a ColumnDef,
    c: &'a SqlColumnDef,
) -> Option<ColumnExpression<'a>> {
    if let Some(g) = &column.generated {
        return Some(ColumnExpression::Generated(&g.expr));
    }
    default_expression(c).map(ColumnExpression::Default)
}

/**
 * Column `c`'s `DEFAULT` when it is an expression other than a literal (`1 + 2`,
 * `abs(-1)`); `None` without a `DEFAULT` and for a literal one (see [`literal_default`]).
 */
fn default_expression(c: &SqlColumnDef) -> Option<&Expr> {
    c.constraints.iter().find_map(|k| match &k.kind {
        ColumnConstraintKind::Default(DefaultValue::Expr { expr, .. }) => Some(&**expr),
        _ => None,
    })
}

/**
 * The type of the expression of `def`'s column `column`, declared without a type as
 * `ast`: a literal `DEFAULT`'s own type, or the type `inference` gives its generation
 * expression or `DEFAULT (expr)`; `None` while the expression reads a column in
 * `pending`, not typed yet.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` for an expression that is not a literal without an `inference`, and
 * the binder's error for one that does not type.
 */
fn column_expression_type(
    def: &TableDef,
    ast: &SqlColumnDef,
    column: usize,
    pending: &[usize],
    inference: Option<&dyn ColumnTypeInference>,
) -> Result<Option<DataType>> {
    if let Some(lit) = literal_default(ast) {
        return Ok(Some(lit.data_type()));
    }
    // The parser refuses a column with neither a type nor an expression.
    let Some(expr) = column_expression(&def.columns[column], ast) else {
        return Err(Error::internal(
            "a column without a type has no expression to take its type from",
        ));
    };
    let Some(inference) = inference else {
        return Err(Error::internal(
            "the type of a column expression needs the planner's column type inference",
        ));
    };
    inference.expression_type(def, pending, expr)
}

/**
 * The type of a column declared without a type, as `ast`, whose expression is of type
 * `t`: `t` made `Nullable` by a `NULL` modifier, checked as a column type.
 *
 * # Errors
 *
 * `INVALID_TYPE_DEFINITION` for a `NULL` modifier on a type that cannot be inside
 * `Nullable`, and the errors of [`DataType::validate_column`].
 */
fn inferred_column_type(ast: &SqlColumnDef, t: DataType) -> Result<DataType> {
    let null_modifier = ast
        .constraints
        .iter()
        .any(|k| matches!(k.kind, ColumnConstraintKind::Null));
    let t = if null_modifier && !t.is_nullable() {
        DataType::nullable(t)?
    } else {
        t
    };
    t.validate_column()?;
    Ok(t)
}

fn literal_default(c: &SqlColumnDef) -> Option<Literal> {
    c.constraints.iter().find_map(|k| match &k.kind {
        ColumnConstraintKind::Default(DefaultValue::Literal(lit)) => Some(lit.clone()),
        _ => None,
    })
}

fn has_subquery(expr: &Expr) -> bool {
    use coordinator_sql::{FunctionArgs, InRhs};
    match expr {
        Expr::Subquery(_) | Expr::Exists { .. } => true,
        Expr::Literal(_) | Expr::Param(_) | Expr::Default | Expr::Column { .. } => false,
        Expr::Unary { expr, .. }
        | Expr::Lambda { body: expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. } => has_subquery(expr),
        Expr::Binary { left, right, .. } => has_subquery(left) || has_subquery(right),
        Expr::Subscript { expr, index } => has_subquery(expr) || has_subquery(index),
        Expr::Like {
            lhs, rhs, escape, ..
        } => has_subquery(lhs) || has_subquery(rhs) || escape.as_deref().is_some_and(has_subquery),
        Expr::Between {
            expr, low, high, ..
        } => has_subquery(expr) || has_subquery(low) || has_subquery(high),
        Expr::In { expr, rhs, .. } => {
            has_subquery(expr)
                || match rhs {
                    InRhs::Select(_) => true,
                    InRhs::List(exprs) => exprs.iter().any(has_subquery),
                    InRhs::Table { args, .. } => args.iter().any(has_subquery),
                }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(has_subquery)
                || whens
                    .iter()
                    .any(|(a, b)| has_subquery(a) || has_subquery(b))
                || else_expr.as_deref().is_some_and(has_subquery)
        }
        Expr::Parenthesized(exprs) | Expr::Array(exprs) => exprs.iter().any(has_subquery),
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            matches!(args, FunctionArgs::List(exprs) if exprs.iter().any(has_subquery))
                || order_by.iter().any(|t| has_subquery(&t.expr))
                || filter.as_deref().is_some_and(has_subquery)
        }
    }
}

/** Whether a column of type `ty` supports a column-level `COLLATE 'locale'` clause. */
fn supports_column_collation(ty: &DataType) -> bool {
    match ty {
        DataType::String => true,
        DataType::Nullable(inner) | DataType::LowCardinality(inner) | DataType::Array(inner) => {
            supports_column_collation(inner)
        }
        DataType::Tuple(tuple) => tuple.elements.iter().any(supports_column_collation),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_sql::{Statement, parse};

    fn build_table(sql: &str) -> Result<TableDef> {
        let ast = parse(sql)?;
        let [Statement::CreateTable(create)] = ast.statements.as_slice() else {
            panic!("expected single CREATE TABLE");
        };
        table_def_from_ast(create, None)
    }

    #[test]
    fn identity_column_rejects_mismatched_sequence_type_and_non_integer_column() {
        let err = build_table("CREATE TABLE t (id String GENERATED ALWAYS AS IDENTITY (AS Int64))")
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidDefinition);

        let err = build_table(
            "CREATE TABLE t (id Int16 GENERATED ALWAYS AS IDENTITY (AS Int64 START WITH 100000))",
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidDefinition);

        let matching = build_table(
            "CREATE TABLE t (id Int64 GENERATED ALWAYS AS IDENTITY (AS Int64 START WITH 10))",
        )
        .unwrap();
        assert_eq!(matching.columns[0].data_type, DataType::Int64);
        assert!(matching.columns[0].identity.is_some());

        let descending_u64 = build_table(
            "CREATE TABLE t (id UInt64 GENERATED ALWAYS AS IDENTITY (INCREMENT BY -1 MAXVALUE 100))",
        )
        .unwrap();
        assert_eq!(descending_u64.columns[0].data_type, DataType::UInt64);
        assert_eq!(
            descending_u64.columns[0]
                .identity
                .as_ref()
                .unwrap()
                .options
                .increment,
            Some(-1)
        );
    }
}
