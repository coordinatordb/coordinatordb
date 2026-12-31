/*!
 * Built-in table function binding, sink binding, object-storage listing, dictionaries,
 * and `merge(...)` source compilation.
 */

use std::sync::Arc;

use coordinator_catalog::{Catalog, DictionaryDef, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_functions::{
    BoundTableFunction, TableFunctionArgument, TableFunctionArgumentKind, TableFunctionColumn,
    TableFunctionSourceSpec,
};
use coordinator_sql::{Expr, FunctionArgs, QualifiedName, TableFunctionArg};
use coordinator_types::{
    CastMode, Caster, Collation, DataType, DatabaseId, Error, ErrorCode, Regex, Result,
    SupertypeMode, Value, least_supertype,
};

use crate::access::{SeqScan, TableFunctionScan};
use crate::bind::scope::SynthCol;
use crate::bind::{Scope, bind_typed};
use crate::plan::{PlanNode, SetOp, SetOpKind};
use crate::plan_ctx::PlanCtx;

use super::schema::{qualified_table_name, resolve_ref_db};

/** Bind a FROM function's arguments and schema without involving its execution operator. */
pub(super) fn bind_table_function(
    ctx: &mut PlanCtx,
    name: &QualifiedName,
    args: &[TableFunctionArg],
) -> Result<BoundTableFunction> {
    if name.schema.is_some() {
        return Err(Error::new(
            ErrorCode::UnknownFunction,
            format!("Unknown table function {}", qualified_table_name(name)),
        ));
    }
    let arguments = bind_table_function_arguments(ctx, args)?;
    let function = ctx.registry.resolve_table(&name.name, args.len())?;
    let host = PlanTableFunctionBindContext {
        catalog: ctx.catalog,
        insert_source: ctx.insert_source,
        schema_seed: ctx.schema_seed,
        resources: Arc::clone(&ctx.input_resources),
        access: ctx.access,
    };
    let mut bound = function.bind(&name.name, &arguments, &host)?;
    resolve_source_schema(ctx, &mut bound)?;
    Ok(bound)
}

/** Bind a writable table function sink for `INSERT INTO FUNCTION <name>(...)`. */
pub(crate) fn bind_table_function_sink(
    ctx: &mut PlanCtx,
    name: &QualifiedName,
    args: &[TableFunctionArg],
    input_schema: &coordinator_fileformat::input::InputSchema,
) -> Result<Arc<dyn coordinator_functions::TableFunctionSink>> {
    if name.schema.is_some() {
        return Err(Error::new(
            ErrorCode::UnknownFunction,
            format!("Unknown table function {}", qualified_table_name(name)),
        ));
    }
    let arguments = bind_table_function_arguments(ctx, args)?;
    let function = ctx.registry.resolve_table(&name.name, args.len())?;
    let host = PlanTableFunctionBindContext {
        catalog: ctx.catalog,
        insert_source: true,
        schema_seed: ctx.schema_seed,
        resources: Arc::clone(&ctx.input_resources),
        access: ctx.access,
    };
    function.bind_sink(&name.name, &arguments, input_schema, &host)
}

/**
 * Bind `s3Cluster` / `r2Cluster` SQL arguments (after the cluster name) and list matched
 * `(key, size)` pairs on the coordinator for size-balanced shard distribution.
 */
pub fn list_cluster_object_keys(
    registry: &coordinator_functions::FunctionRegistry,
    catalog: &dyn Catalog,
    resources: Arc<coordinator_functions::TableFunctionBindResources>,
    access: crate::StatementAccess<'_>,
    kind: coordinator_functions::ObjectStorageKind,
    args: &[TableFunctionArg],
) -> Result<Vec<(String, u64)>> {
    let mut ctx = PlanCtx::with_access(registry, catalog, Arc::clone(&resources), access);
    let arguments = bind_table_function_arguments(&mut ctx, args)?;
    let host = PlanTableFunctionBindContext {
        catalog,
        insert_source: false,
        schema_seed: 0,
        resources,
        access,
    };
    coordinator_functions::list_objects_for_cluster(kind, &arguments, &host)
}

fn bind_table_function_arguments(
    ctx: &mut PlanCtx,
    args: &[TableFunctionArg],
) -> Result<Vec<TableFunctionArgument>> {
    let scope = Scope::empty();
    let mut arguments = Vec::with_capacity(args.len());
    for arg in args {
        let (kind, data_type, constant, value) = match arg {
            TableFunctionArg::Else { query, fallback } => {
                let TableFunctionArg::Select(select) = query.as_ref() else {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "Expected SELECT before ELSE",
                    ));
                };
                (
                    TableFunctionArgumentKind::PermittedQuery {
                        select: (**select).clone(),
                        fallback: (**fallback).clone(),
                    },
                    DataType::Nothing,
                    false,
                    None,
                )
            }
            TableFunctionArg::Explain { options, select } => (
                TableFunctionArgumentKind::ExplainQuery {
                    options: *options,
                    select: (**select).clone(),
                },
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Select(select) => (
                TableFunctionArgumentKind::Query((**select).clone()),
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Settings(settings) => (
                TableFunctionArgumentKind::Settings(settings.clone()),
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::TableFunction { name, args } => (
                TableFunctionArgumentKind::Source {
                    name: name.clone(),
                    args: args.clone(),
                },
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Expr(Expr::Subquery(select)) => (
                TableFunctionArgumentKind::Query((**select).clone()),
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Expr(Expr::Column {
                schema,
                table,
                name,
            }) => {
                if schema.is_none()
                    && let Some(bound) = ctx
                        .resolve_udtf_param(table.as_deref(), name)
                        .or_else(|| ctx.resolve_bare_param(table.as_deref(), name))
                {
                    (
                        TableFunctionArgumentKind::Expression,
                        bound.ty,
                        bound.constant,
                        bound.value,
                    )
                } else {
                    let qualified = QualifiedName {
                        schema: schema.clone().or_else(|| table.clone()),
                        name: name.clone(),
                    };
                    (
                        TableFunctionArgumentKind::Identifier(qualified),
                        DataType::Nothing,
                        false,
                        None,
                    )
                }
            }
            TableFunctionArg::Expr(Expr::Function {
                name,
                args: FunctionArgs::List(nested),
                params,
                filter: None,
                over: None,
                ..
            }) if params.is_empty() && ctx.registry.resolve_table(name, nested.len()).is_ok() => (
                TableFunctionArgumentKind::Source {
                    name: QualifiedName {
                        schema: None,
                        name: name.clone(),
                    },
                    args: nested.iter().cloned().map(TableFunctionArg::Expr).collect(),
                },
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Expr(expr) => {
                let bound = bind_typed(&scope, ctx, expr)?;
                (
                    TableFunctionArgumentKind::Expression,
                    bound.ty,
                    bound.constant,
                    bound.value,
                )
            }
        };
        arguments.push(TableFunctionArgument {
            data_type,
            constant,
            value,
            kind,
        });
    }
    Ok(arguments)
}

/** Sample non-zero constant of `ty` for probing a dynamic `LATERAL` table function's schema. */
pub(super) fn sample_value_for_type(ty: &DataType) -> Value {
    match ty.base() {
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Value::UInt64(1),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => Value::Int64(1),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            Value::Float64(1.0)
        }
        DataType::String => Value::string(""),
        _ => ty.default_value(),
    }
}

/**
 * Rename visible output columns of a table-valued function according to explicit
 * `AS alias(c1, c2, ...)` column aliases.
 *
 * # Errors
 *
 * Returns `COLUMN_COUNT_MISMATCH` when `column_aliases` is non-empty and its length
 * differs from the number of visible (non-hidden) output columns.
 */
pub(super) fn apply_table_function_column_aliases(
    columns: &mut [SynthCol],
    column_aliases: &[String],
) -> Result<()> {
    if column_aliases.is_empty() {
        return Ok(());
    }
    let visible_count = columns.iter().filter(|c| !c.hidden).count();
    if column_aliases.len() != visible_count {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "Table-function column alias count differs from its result width",
        ));
    }
    for (column, name) in columns.iter_mut().filter(|c| !c.hidden).zip(column_aliases) {
        column.name.clone_from(name);
    }
    Ok(())
}

pub(super) struct PlanTableFunctionBindContext<'a> {
    pub(super) catalog: &'a dyn Catalog,
    pub(super) insert_source: bool,
    pub(super) schema_seed: u64,
    pub(super) resources: Arc<coordinator_functions::TableFunctionBindResources>,
    pub(super) access: crate::StatementAccess<'a>,
}

impl coordinator_functions::TableFunctionBindContext for PlanTableFunctionBindContext<'_> {
    fn schema_seed(&self) -> u64 {
        self.schema_seed
    }

    fn user_files_root(&self) -> Option<std::path::PathBuf> {
        self.catalog.data_path().map(|path| path.join("user_files"))
    }

    fn playground_files_root(&self) -> Option<std::path::PathBuf> {
        self.catalog
            .data_path()
            .map(|path| coordinator_types::database_temp_dir(path, "playground-files"))
    }

    fn playground_files_namespace(&self) -> Option<String> {
        Some(coordinator_types::playground_user_directory(
            self.access.user,
        ))
    }

    fn insert_source(&self) -> bool {
        self.insert_source
    }

    fn resources(&self) -> Arc<coordinator_functions::TableFunctionBindResources> {
        Arc::clone(&self.resources)
    }

    fn check_external_source(&self, kind: &str) -> Result<()> {
        self.access
            .check_statement(crate::Privilege::System, "external", kind)
    }
}

/** Resolve schemas that belong to a query or catalog source without executing its rows. */
pub(super) fn resolve_source_schema(
    ctx: &mut PlanCtx,
    bound: &mut BoundTableFunction,
) -> Result<()> {
    let columns = match &bound.source {
        TableFunctionSourceSpec::Query {
            select,
            explain: Some(_),
            ..
        } => {
            let mut local = PlanCtx::with_access(
                ctx.registry,
                ctx.catalog,
                Arc::clone(&ctx.input_resources),
                ctx.access,
            );
            local.schema_seed = ctx.schema_seed;
            crate::compile::select::compile_select(&mut local, select)?;
            vec![TableFunctionColumn::new("explain", DataType::String)]
        }
        TableFunctionSourceSpec::Query {
            select,
            explain: None,
            fallback,
        } => {
            let mut local = PlanCtx::with_access(
                ctx.registry,
                ctx.catalog,
                Arc::clone(&ctx.input_resources),
                ctx.access,
            );
            local.schema_seed = ctx.schema_seed;
            match crate::compile::select::compile_select(&mut local, select) {
                Ok(relation) => relation
                    .names
                    .into_iter()
                    .zip(relation.types)
                    .map(|(name, data_type)| TableFunctionColumn::new(name, data_type))
                    .collect(),
                Err(error)
                    if fallback.is_some() && error.error_code() == ErrorCode::AccessDenied =>
                {
                    bind_fallback_source(ctx, fallback.as_ref().expect("fallback present"))?.columns
                }
                Err(error) => return Err(error),
            }
        }
        TableFunctionSourceSpec::Table { name, .. } => {
            let db = resolve_ref_db(ctx.catalog, name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(name)),
                )
            })?;
            let table = ctx.catalog.table_in(db, &name.name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(name)),
                )
            })?;
            check_table(ctx, db, table)?;
            table
                .columns
                .iter()
                .map(|column| TableFunctionColumn::new(&column.name, column.data_type.clone()))
                .collect()
        }
        TableFunctionSourceSpec::Nested { name, args, .. } => {
            bind_table_function(ctx, name, args)?.columns
        }
        TableFunctionSourceSpec::Merge { database, pattern } => {
            merge_columns(ctx, database.as_deref(), pattern)?
        }
        TableFunctionSourceSpec::Dictionary { name } => {
            let (_, table, _) = dictionary_source(ctx, name)?;
            table
                .columns
                .iter()
                .map(|column| TableFunctionColumn::new(&column.name, column.data_type.clone()))
                .collect()
        }
        _ => return Ok(()),
    };
    bound.columns = columns;
    Ok(())
}

/** Check SELECT permission after resolving an object's existence. */
pub(super) fn check_table(ctx: &PlanCtx, db: DatabaseId, table: &TableDef) -> Result<()> {
    let database = ctx.catalog.database_name(db).unwrap_or("");
    ctx.access.check_table(database, &table.name)
}

/** Resolve a dictionary and the current table definition of its persistent source. */
pub(super) fn dictionary_source<'a>(
    ctx: &PlanCtx<'a>,
    name: &QualifiedName,
) -> Result<(DatabaseId, &'a TableDef, &'a DictionaryDef)> {
    let catalog = ctx.catalog;
    let db = match name.schema.as_deref() {
        Some(schema) => catalog.db_of_schema(schema)?.ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!("Database {schema} does not exist"),
            )
        })?,
        None => catalog.current_database(),
    };
    let dictionary = catalog.dictionary_in(db, &name.name)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownDictionary,
            format!("Dictionary {} not found", qualified_table_name(name)),
        )
    })?;
    let database_name = catalog.database_name(db).unwrap_or("");
    ctx.access
        .check_dictionary(database_name, &dictionary.name)?;
    let source = catalog
        .table_by_uuid(dictionary.source_uuid)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!(
                    "Source table of dictionary {} is unavailable",
                    dictionary.name
                ),
            )
        })?;
    let source_db = catalog
        .db_of_schema(&source.storage.database_name)?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!(
                    "Source database of dictionary {} is unavailable",
                    dictionary.name
                ),
            )
        })?;
    check_table(ctx, source_db, source)?;
    Ok((source_db, source, dictionary))
}

fn merge_columns(
    ctx: &PlanCtx,
    database: Option<&str>,
    pattern: &str,
) -> Result<Vec<TableFunctionColumn>> {
    let tables = matching_merge_tables(ctx, database, pattern)?;
    let mut columns: Vec<TableFunctionColumn> = Vec::new();
    for (_, table) in tables {
        for column in &table.columns {
            if let Some(existing) = columns
                .iter_mut()
                .find(|existing| existing.name.eq_ignore_ascii_case(&column.name))
            {
                existing.data_type = least_supertype(
                    &[existing.data_type.clone(), column.data_type.clone()],
                    SupertypeMode::Strict,
                )?;
            } else {
                columns.push(TableFunctionColumn::new(
                    &column.name,
                    column.data_type.clone(),
                ));
            }
        }
    }
    columns.push(TableFunctionColumn::new("_table", DataType::String));
    Ok(columns)
}

fn matching_merge_tables<'a>(
    ctx: &PlanCtx<'a>,
    database: Option<&str>,
    pattern: &str,
) -> Result<Vec<(DatabaseId, &'a TableDef)>> {
    let catalog = ctx.catalog;
    let expression = Regex::new(&format!("^(?:{pattern})$"))
        .map_err(|message| Error::new(ErrorCode::InvalidArgument, message))?;
    let db = match database {
        Some(name) => catalog.db_of_schema(name)?.ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!("Database {name} does not exist"),
            )
        })?,
        None => catalog.current_database(),
    };
    let tables: Vec<_> = catalog
        .tables_in(db)?
        .into_iter()
        .filter(|table| expression.is_match(&table.name))
        .map(|table| {
            check_table(ctx, db, table)?;
            Ok((db, table))
        })
        .collect::<Result<_>>()?;
    if tables.is_empty() {
        return Err(Error::new(
            ErrorCode::CannotExtractTableStructure,
            "There are no tables satisfied provided regexp; specify table structure manually",
        ));
    }
    Ok(tables)
}

fn bind_fallback_source(ctx: &mut PlanCtx, arg: &TableFunctionArg) -> Result<BoundTableFunction> {
    match arg {
        TableFunctionArg::TableFunction { name, args } => bind_table_function(ctx, name, args),
        TableFunctionArg::Expr(Expr::Function {
            name,
            args: FunctionArgs::List(args),
            params,
            filter: None,
            over: None,
            ..
        }) if params.is_empty() => {
            let name = QualifiedName {
                schema: None,
                name: name.clone(),
            };
            let args: Vec<TableFunctionArg> =
                args.iter().cloned().map(TableFunctionArg::Expr).collect();
            bind_table_function(ctx, &name, &args)
        }
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a table function after ELSE",
        )),
    }
}

/** Lower a bound source description to the generic executable plan for its capability. */
pub(super) fn compile_table_source(
    ctx: &mut PlanCtx,
    bound: BoundTableFunction,
    source_id: Option<usize>,
) -> Result<PlanNode> {
    match bound.source.clone() {
        TableFunctionSourceSpec::Stream(_) => Ok(PlanNode::TableFunctionScan(TableFunctionScan {
            function: bound,
            columns: None,
            source: None,
            block_size: None,
        })),
        TableFunctionSourceSpec::Query {
            select,
            explain: Some(options),
            ..
        } => crate::compile::explain::compile_explain_with_options(ctx, &select, options),
        TableFunctionSourceSpec::Query {
            select,
            explain: None,
            fallback,
        } => match crate::compile::select::compile_select(ctx, &select) {
            Ok(relation) => Ok(relation.node),
            Err(error) if fallback.is_some() && error.error_code() == ErrorCode::AccessDenied => {
                let fallback =
                    bind_fallback_source(ctx, fallback.as_ref().expect("fallback present"))?;
                compile_table_source(ctx, fallback, source_id)
            }
            Err(error) => Err(error),
        },
        TableFunctionSourceSpec::Table { name, repeat } => {
            let db = resolve_ref_db(ctx.catalog, &name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(&name)),
                )
            })?;
            let table = ctx.catalog.table_in(db, &name.name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(&name)),
                )
            })?;
            check_table(ctx, db, table)?;
            let mut scan = PlanNode::SeqScan(SeqScan {
                columns: None,
                source: source_id,
                table: table.name.clone(),
                db,
                column_count: table.columns.len(),
                include_row_locator: false,
                runtime_filters: Vec::new(),
            });
            if let Some(predicate) = crate::compile::rls::compile_rls_predicate(
                ctx,
                table,
                db,
                0,
                None,
                coordinator_types::RowPolicyOp::Select,
                coordinator_types::RowPolicyPhase::Using,
            )? {
                scan = PlanNode::Filter {
                    input: Box::new(scan),
                    predicate,
                };
            }
            Ok(if repeat {
                PlanNode::Loop {
                    input: Box::new(scan),
                    column_count: bound.columns.len(),
                }
            } else {
                scan
            })
        }
        TableFunctionSourceSpec::Nested { name, args, repeat } => {
            let nested = bind_table_function(ctx, &name, &args)?;
            let input = compile_table_source(ctx, nested.clone(), source_id)?;
            Ok(if repeat {
                PlanNode::Loop {
                    input: Box::new(input),
                    column_count: nested.columns.len(),
                }
            } else {
                input
            })
        }
        TableFunctionSourceSpec::Merge { database, pattern } => {
            compile_merge(ctx, database.as_deref(), &pattern, &bound.columns)
        }
        TableFunctionSourceSpec::Dictionary { name } => {
            let (db, table, _) = dictionary_source(ctx, &name)?;
            let mut scan = PlanNode::SeqScan(SeqScan {
                columns: None,
                source: source_id,
                table: table.name.clone(),
                db,
                column_count: table.columns.len(),
                include_row_locator: false,
                runtime_filters: Vec::new(),
            });
            if let Some(predicate) = crate::compile::rls::compile_rls_predicate(
                ctx,
                table,
                db,
                0,
                None,
                coordinator_types::RowPolicyOp::Select,
                coordinator_types::RowPolicyPhase::Using,
            )? {
                scan = PlanNode::Filter {
                    input: Box::new(scan),
                    predicate,
                };
            }
            Ok(scan)
        }
        TableFunctionSourceSpec::Input => Ok(PlanNode::Input {
            columns: bound.columns,
        }),
    }
}

fn compile_merge(
    ctx: &mut PlanCtx,
    database: Option<&str>,
    pattern: &str,
    columns: &[TableFunctionColumn],
) -> Result<PlanNode> {
    let tables = matching_merge_tables(ctx, database, pattern)?;
    let column_types: Vec<DataType> = columns
        .iter()
        .map(|column| column.data_type.clone())
        .collect();
    let column_collations = vec![Collation::Binary; columns.len()];
    let mut branches = Vec::with_capacity(tables.len());
    for (db, table) in tables {
        let mut scan = PlanNode::SeqScan(SeqScan {
            columns: None,
            source: None,
            table: table.name.clone(),
            db,
            column_count: table.columns.len(),
            include_row_locator: false,
            runtime_filters: Vec::new(),
        });
        if let Some(predicate) = crate::compile::rls::compile_rls_predicate(
            ctx,
            table,
            db,
            0,
            None,
            coordinator_types::RowPolicyOp::Select,
            coordinator_types::RowPolicyPhase::Using,
        )? {
            scan = PlanNode::Filter {
                input: Box::new(scan),
                predicate,
            };
        }
        let mut expressions = Vec::with_capacity(columns.len());
        for column in columns {
            if column.name == "_table" {
                expressions.push(EvalExpr::Literal(Value::string(&table.name)));
                continue;
            }
            if let Some((index, source)) = table
                .columns
                .iter()
                .enumerate()
                .find(|(_, source)| source.name.eq_ignore_ascii_case(&column.name))
            {
                let value = EvalExpr::Column(index);
                if source.data_type == column.data_type {
                    expressions.push(value);
                } else {
                    expressions.push(EvalExpr::Cast {
                        caster: Arc::new(Caster::new(
                            &source.data_type,
                            &column.data_type,
                            CastMode::Cast,
                        )?),
                        operand: Box::new(value),
                    });
                }
            } else {
                expressions.push(EvalExpr::Literal(column.data_type.default_value()));
            }
        }
        branches.push(PlanNode::Project {
            input: Box::new(scan),
            exprs: expressions,
            types: columns
                .iter()
                .map(|column| column.data_type.clone())
                .collect(),
        });
    }
    let mut branches = branches.into_iter();
    let mut node = branches.next().ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            "There are no tables satisfied provided regexp",
        )
    })?;
    for right in branches {
        node = PlanNode::SetOp(SetOp {
            op: SetOpKind::UnionAll,
            left: Box::new(node),
            right: Box::new(right),
            shared_input: None,
            column_types: column_types.clone(),
            column_collations: column_collations.clone(),
        });
    }
    Ok(node)
}
