use coordinator_catalog::TableDef;
use coordinator_expr::EvalExpr;
use coordinator_fileformat::input::{InputColumn, InputSchema};
use coordinator_functions::FunctionRegistry;
use coordinator_sql::{Expr, IdentityKind, InsertOverriding, InsertSource, InsertTarget};
use coordinator_types::{
    CastMode, DataType, DatabaseId, Error, ErrorCode, Result, TextStyle, Value, read_text,
    write_text,
};

use crate::bind::operators::{cast_with, check_states};
use crate::bind::{Bound, Scope};
use crate::compile::check::{compile_checks, compile_nested_fills, compile_nested_sizes};
use crate::compile::cte::register_with;
use crate::compile::default::{BoundDefault, bind_column_default};
use crate::compile::generated::{
    bind_generated_programs, collect_column_refs, dependency_order, permute,
};
use crate::compile::select::compile_select_with_parent;
use crate::compile::values::bind_values_rows;
use crate::plan::{Insert, InsertFunction, MaterializedViewPlan, PlanNode, RowFill};
use crate::plan_ctx::{InsertedBatchOverride, MAX_MV_DEPTH, PlanCtx};

/**
 * Plan an INSERT, converting each source cell to its destination type.
 *
 * # Errors
 *
 * Name, arity, type-conversion, default-expression and constraint-binding errors retain
 * their original permanent codes.
 */
pub fn compile_insert(
    ctx: &mut PlanCtx,
    stmt: &coordinator_sql::Insert,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    compile_insert_with_parent(ctx, stmt, None)
}

/** Compile an INSERT with an optional enclosing expression scope. */
pub fn compile_insert_with_parent(
    ctx: &mut PlanCtx,
    stmt: &coordinator_sql::Insert,
    parent: Option<&Scope>,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    let target_table = match &stmt.target {
        InsertTarget::Function { name, args } => {
            return compile_insert_function(ctx, stmt, name, args, parent);
        }
        InsertTarget::Table(table) => table,
    };
    let catalog = ctx.catalog;
    crate::compile::from::refuse_system_write(
        ctx.catalog,
        target_table,
        coordinator_system::SystemWrite::Insert,
    )?;
    let db = crate::compile::from::resolve_ref_db(catalog, target_table)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {}", target_table.name),
        )
    })?;
    if db != coordinator_types::DatabaseId::TEMPORARY {
        let db_name = target_table
            .schema
            .as_deref()
            .or_else(|| catalog.database_name(db))
            .unwrap_or("default");
        ctx.access
            .check_statement(crate::Privilege::Insert, db_name, &target_table.name)?;
        if stmt.replace {
            ctx.access
                .check_statement(crate::Privilege::Delete, db_name, &target_table.name)?;
        }
        if matches!(
            stmt.on_conflict,
            Some(coordinator_sql::OnConflict {
                action: coordinator_sql::ConflictAction::DoUpdate { .. },
                ..
            })
        ) {
            ctx.access
                .check_statement(crate::Privilege::Update, db_name, &target_table.name)?;
        }
        if stmt.returning.is_some() {
            ctx.access.check_table(db_name, &target_table.name)?;
        }
    }
    if catalog.view_in(db, &target_table.name)?.is_some() {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("Cannot insert into view {}", target_table.name),
        ));
    }
    if catalog
        .materialized_view_in(db, &target_table.name)?
        .is_some()
    {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "Cannot insert directly into materialized view {}",
                target_table.name
            ),
        ));
    }
    let td = catalog.table_in(db, &target_table.name)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {}", target_table.name),
        )
    })?;
    let n = td.columns.len();
    let table = td.name.clone();
    let has_generated = td.columns.iter().any(|column| column.generated.is_some());
    let arity_n = td
        .columns
        .iter()
        .filter(|column| column.generated.is_none())
        .count();
    let _cte_guard = stmt
        .with
        .as_ref()
        .map(|with| register_with(ctx, with))
        .transpose()?;
    let mut nested_fills = Vec::new();
    let defaults = bind_defaults(ctx, db, td)?;
    let mut missing_nulls = matches!(
        &stmt.source,
        InsertSource::SelectWithFormat(_, format) if format.eq_ignore_ascii_case("protobuf")
    );
    let mut missing = vec![false; n];
    let mut override_user_cols = vec![false; n];
    let (source, source_width, columns) = match &stmt.source {
        InsertSource::DefaultValues => {
            if stmt.columns.is_some() {
                return Err(Error::new(
                    ErrorCode::SyntaxError,
                    "DEFAULT VALUES cannot be used with a column list",
                ));
            }
            let mut cols = Vec::new();
            let mut node = PlanNode::Values {
                rows: vec![Vec::new()],
            };
            nested_fills = compile_nested_fills(td, &cols);
            let (idxs, exprs) = default_injections(td, &defaults, &cols);
            let mut width = 0usize;
            if !idxs.is_empty() {
                append_values_row_defaults(&mut node, &exprs)?;
                width += idxs.len();
                cols.extend(idxs);
            }
            (node, width, Some(cols))
        }
        InsertSource::Values(rows) => {
            let mut columns = resolve_target_columns(&stmt.columns, td, &table)?;
            let mut width = values_width(rows)?;
            check_arity(&columns, arity_n, width, &table)?;
            // A positional INSERT on a table WITH generated columns targets the insertable
            // (non-generated) columns only, so materialize that explicit list — the executor
            // then maps each value to the right column and computes the generated ones. Done
            // AFTER the arity check (which used the positional "table T has N columns …" form).
            if columns.is_none() && has_generated {
                columns = Some(positional_insertable_columns(td));
            }
            check_identity_values_override(
                td,
                columns.as_deref(),
                width,
                rows,
                stmt.overriding,
                &mut override_user_cols,
            )?;
            let targets = write_targets(td, &defaults, columns.as_deref(), width, &[]);
            let registry = ctx.registry;
            let has_default_cell = rows
                .iter()
                .any(|row| row.iter().any(|cell| matches!(cell, Expr::Default)));
            let eval_rows = if !has_default_cell {
                let (bound, _) = bind_values_rows(ctx, rows, parent)?;
                bound
                    .into_iter()
                    .map(|row| {
                        row.into_iter()
                            .zip(&targets)
                            .map(|(cell, t)| write_values_cell(registry, cell, t))
                            .collect()
                    })
                    .collect::<Result<Vec<Vec<EvalExpr>>>>()?
            } else {
                let mut eval_rows = Vec::with_capacity(rows.len());
                if !rows.is_empty() {
                    for k in 0..width {
                        let target_col = columns.as_ref().map_or(k, |c| c[k]);
                        if matches!(&defaults[target_col], Some(BoundDefault::Row(_)))
                            && td.columns[target_col].identity.is_none()
                            && rows.iter().all(|r| matches!(r[k], Expr::Default))
                        {
                            override_user_cols[target_col] = true;
                        }
                    }
                }
                for row in rows {
                    // Bind non-DEFAULT cells first so mixed-row Nullable columns with
                    // row-dependent DEFAULT expressions can inline sibling column values
                    // without disturbing explicit NULLs in other rows of the same batch.
                    let mut explicit_cells: Vec<Option<EvalExpr>> = vec![None; width];
                    for (k, cell_expr) in row.iter().enumerate() {
                        if !matches!(cell_expr, Expr::Default) {
                            let one = [vec![cell_expr.clone()]];
                            let (mut single, _) = bind_values_rows(ctx, &one, parent)?;
                            let bound = single.remove(0).remove(0);
                            explicit_cells[k] =
                                Some(write_values_cell(registry, bound, &targets[k])?);
                        }
                    }
                    let mut row_by_col: Vec<Option<EvalExpr>> = vec![None; n];
                    for (k, cell) in explicit_cells.iter().enumerate() {
                        let target_col = columns.as_ref().map_or(k, |c| c[k]);
                        row_by_col[target_col] = cell.clone();
                    }
                    let mut eval_row = Vec::with_capacity(width);
                    for (k, cell_expr) in row.iter().enumerate() {
                        let target_col = columns.as_ref().map_or(k, |c| c[k]);
                        if matches!(cell_expr, Expr::Default) {
                            if !override_user_cols[target_col]
                                && td.columns[target_col].identity.is_none()
                                && td.columns[target_col]
                                    .data_type
                                    .is_nullable_or_lc_nullable()
                                && matches!(&defaults[target_col], Some(BoundDefault::Row(_)))
                            {
                                let mut visiting = vec![false; n];
                                eval_row.push(resolve_values_row_default(
                                    td,
                                    &defaults,
                                    &row_by_col,
                                    target_col,
                                    &mut visiting,
                                ));
                            } else {
                                eval_row.push(bind_values_default_cell(
                                    td,
                                    &defaults,
                                    target_col,
                                    override_user_cols[target_col],
                                ));
                            }
                        } else {
                            eval_row
                                .push(explicit_cells[k].take().expect("bound non-DEFAULT cell"));
                        }
                    }
                    eval_rows.push(eval_row);
                }
                eval_rows
            };
            let mut node = PlanNode::Values { rows: eval_rows };
            // A positional insert (`columns == None`) supplies every column, so nothing
            // is omitted; only an explicit list can leave a column to its default.
            if let Some(cols) = columns.as_mut() {
                nested_fills = compile_nested_fills(td, cols);
                let (idxs, exprs) = default_injections(td, &defaults, cols);
                if !idxs.is_empty() {
                    append_values_row_defaults(&mut node, &exprs)?;
                    width += idxs.len();
                    cols.extend(idxs);
                }
            }
            (node, width, columns)
        }
        InsertSource::Select(sel) | InsertSource::SelectWithFormat(sel, _) => {
            let mut columns = resolve_target_columns(&stmt.columns, td, &table)?;
            let previous = std::mem::replace(&mut ctx.insert_source, true);
            let compiled = compile_select_with_parent(ctx, sel, parent);
            ctx.insert_source = previous;
            let rel = compiled?;
            missing_nulls |= source_missing_nulls(&rel.node);
            let input_scans = crate::plan::count_input_scans(&rel.node, &ctx.ctes, &ctx.subqueries);
            if input_scans > 1
                || (matches!(&stmt.source, InsertSource::SelectWithFormat(_, _))
                    && input_scans != 1)
            {
                return Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    "Table function input can be used only once in INSERT SELECT",
                ));
            }
            let mut width = rel.names.len();
            check_arity(&columns, arity_n, width, &table)?;
            // Positional INSERT … SELECT into a table with generated columns targets the
            // insertable columns only (see the VALUES arm).
            if columns.is_none() && has_generated {
                columns = Some(positional_insertable_columns(td));
            }
            check_identity_select_override(
                td,
                columns.as_deref(),
                width,
                stmt.overriding,
                &mut override_user_cols,
            )?;
            // The source is a SELECT tree: a Project over it converts each output column
            // to its target column's type, then appends the defaults of the omitted
            // columns (see the VALUES arm). With nothing to convert or append, the SELECT
            // is the source as it is.
            for k in 0..width {
                let target = columns.as_ref().map_or(k, |columns| columns[k]);
                missing[target] = missing_nulls && source_column(&rel.node, k);
            }
            let targets = write_targets(td, &defaults, columns.as_deref(), width, &missing);
            let proj = rel
                .types
                .into_iter()
                .zip(&targets)
                .enumerate()
                .map(|(k, (ty, t))| {
                    let target = columns.as_ref().map_or(k, |columns| columns[k]);
                    let ty = if missing[target] {
                        ty.make_nullable()
                    } else {
                        ty
                    };
                    write_value(ctx.registry, Bound::new(EvalExpr::Column(k), ty), t)
                        .map(|expr| (expr, t.ty.clone()))
                })
                .collect::<Result<Vec<_>>>()?;
            let mut project_types = proj.iter().map(|(_, ty)| ty.clone()).collect::<Vec<_>>();
            let mut proj = proj.into_iter().map(|(expr, _)| expr).collect::<Vec<_>>();
            if let Some(cols) = columns.as_mut() {
                nested_fills = compile_nested_fills(td, cols);
                let (idxs, exprs) = default_injections(td, &defaults, cols);
                width += idxs.len();
                project_types.extend(
                    idxs.iter()
                        .map(|&index| td.columns[index].data_type.clone()),
                );
                cols.extend(idxs);
                proj.extend(exprs);
            }
            let identity = proj.len() == rel.names.len()
                && proj
                    .iter()
                    .enumerate()
                    .all(|(k, e)| matches!(e, EvalExpr::Column(i) if *i == k));
            let node = if identity {
                rel.node
            } else {
                PlanNode::Project {
                    input: Box::new(rel.node),
                    exprs: proj,
                    types: project_types,
                }
            };
            (node, width, columns)
        }
        InsertSource::Format(name) => {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("INSERT FORMAT {name} requires the streaming client protocol"),
            ));
        }
    };

    let checks = compile_checks(ctx, td)?;
    let rls_check = crate::compile::rls::compile_rls_check(
        ctx,
        td,
        db,
        coordinator_types::RowPolicyOp::Insert,
        coordinator_types::RowPolicyPhase::WithCheck,
    )?;
    let nested = compile_nested_sizes(td, None);
    let (returning, result_columns, result_types) = if let Some(ret_cols) = &stmt.returning {
        let target_src = [crate::bind::Source::base_table(table.clone(), td, db, 0)];
        let ret_scope = Scope::new(&target_src);
        let (plan, names, types) =
            crate::compile::dml::compile_returning(ctx, &ret_scope, ret_cols)?;
        (Some(plan), names, types)
    } else {
        (None, Vec::new(), Vec::new())
    };
    let ret_exprs = returning.as_ref().map_or(&[][..], |r| r.exprs.as_slice());
    let mut on_conflict = crate::compile::dml::compile_conflict(
        ctx,
        db,
        td,
        &defaults,
        &checks,
        &stmt.on_conflict,
        stmt.replace,
        ret_exprs,
    )?;
    if db != coordinator_types::DatabaseId::TEMPORARY
        && let Some(conflict) = &on_conflict
        && let crate::plan::ConflictActionPlan::DoUpdate {
            assignments,
            where_clause,
            ..
        } = &conflict.action
    {
        let reads_existing = where_clause.as_ref().is_some_and(|e| {
            crate::compile::dml::expr_reads_column_range(e, &ctx.subqueries, 0, n)
        }) || assignments
            .iter()
            .any(|(_, e)| crate::compile::dml::expr_reads_column_range(e, &ctx.subqueries, 0, n));
        if reads_existing {
            let db_name = target_table
                .schema
                .as_deref()
                .or_else(|| catalog.database_name(db))
                .unwrap_or("default");
            ctx.access.check_table(db_name, &target_table.name)?;
        }
    }
    let (capture_batch_id, mv_plans) = compile_incremental_mvs(ctx, td)?;
    let triggers = crate::compile::trigger::compile_table_triggers(
        ctx,
        td,
        crate::compile::trigger::TriggerEventKind::Insert,
    )?;
    let mut conflict_update_triggers = crate::plan::TriggerHooks::default();
    let mut conflict_delete_triggers = crate::plan::TriggerHooks::default();
    if let Some(conflict) = &mut on_conflict {
        match &mut conflict.action {
            crate::plan::ConflictActionPlan::DoUpdate {
                updated_columns,
                derived,
                assignments,
                ..
            } => {
                let col_names: Vec<&str> = updated_columns
                    .iter()
                    .map(|&i| td.columns[i].name.as_str())
                    .collect();
                conflict_update_triggers = crate::compile::trigger::compile_table_triggers(
                    ctx,
                    td,
                    crate::compile::trigger::TriggerEventKind::Update(&col_names),
                )?;
                let extra_cols = crate::compile::trigger::collect_set_new_columns(
                    &ctx.triggers,
                    &conflict_update_triggers.before_row,
                );
                if !conflict_update_triggers.is_empty() {
                    let (new_derived, new_updated) =
                        crate::compile::dml::compile_update_derived_with_extra(
                            ctx,
                            td,
                            assignments,
                            &extra_cols,
                            &checks,
                            ret_exprs,
                            true,
                        )?;
                    *derived = new_derived;
                    *updated_columns = new_updated;
                }
            }
            crate::plan::ConflictActionPlan::Replace => {
                conflict_delete_triggers = crate::compile::trigger::compile_table_triggers(
                    ctx,
                    td,
                    crate::compile::trigger::TriggerEventKind::Delete,
                )?;
            }
            crate::plan::ConflictActionPlan::DoNothing => {}
        }
    }
    // When incremental MVs or triggers read from this table, ensure ALIAS columns are also
    // materialized in the logical row so MV queries and NEW.* expressions see valid values.
    let mv_or_trigger_alias_refs: Vec<EvalExpr> =
        if capture_batch_id.is_some() || !triggers.is_empty() {
            (0..n).map(EvalExpr::Column).collect()
        } else {
            Vec::new()
        };
    let mut fill_extra_exprs = ret_exprs.to_vec();
    if let Some(check) = &rls_check {
        fill_extra_exprs.push(check.expr.clone());
    }
    fill_extra_exprs.extend(mv_or_trigger_alias_refs);
    let fills = row_fills(
        ctx,
        td,
        &defaults,
        columns.as_deref(),
        &checks,
        &missing,
        &override_user_cols,
        &fill_extra_exprs,
    )?;
    Ok((
        PlanNode::Insert(Insert {
            table,
            db,
            column_count: n,
            columns,
            source: Box::new(source),
            source_width,

            checks,
            rls_check,
            nested,
            nested_fills,
            fills,
            on_conflict,
            returning,
            capture_batch_id,
            mv_plans,
            triggers,
            conflict_update_triggers,
            conflict_delete_triggers,
        }),
        result_columns,
        result_types,
    ))
}

/**
 * Compile `INSERT INTO FUNCTION <name>(...) { SELECT ... | VALUES ... | SELECT ... FORMAT ... }`
 * into [`PlanNode::InsertFunction`], casting incoming columns when the sink specifies an explicit
 * structure and deriving column names/types from the source otherwise.
 */
fn compile_insert_function(
    ctx: &mut PlanCtx,
    stmt: &coordinator_sql::Insert,
    name: &coordinator_sql::QualifiedName,
    args: &[coordinator_sql::TableFunctionArg],
    parent: Option<&Scope>,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    let _cte_guard = stmt
        .with
        .as_ref()
        .map(|with| register_with(ctx, with))
        .transpose()?;

    let (mut source, mut source_names, mut source_types) = match &stmt.source {
        InsertSource::Select(sel) | InsertSource::SelectWithFormat(sel, _) => {
            let prev = ctx.insert_source;
            ctx.insert_source = true;
            let compiled = compile_select_with_parent(ctx, sel, parent);
            ctx.insert_source = prev;
            let rel = compiled?;
            (rel.node, rel.names, rel.types)
        }
        InsertSource::Values(rows) => {
            let rel = crate::compile::values::compile_values(ctx, rows, parent, None, None, None)?;
            (rel.node, rel.names, rel.types)
        }
        InsertSource::Format(_) => {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "INSERT INTO FUNCTION with bare FORMAT requires SELECT ... FROM input('...') FORMAT ...",
            ));
        }
        InsertSource::DefaultValues => {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "DEFAULT VALUES is not supported with INSERT INTO FUNCTION",
            ));
        }
    };

    if let Some(explicit_cols) = &stmt.columns {
        if explicit_cols.len() != source_types.len() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "INSERT INTO FUNCTION column list has {} columns, but source produces {}",
                    explicit_cols.len(),
                    source_types.len()
                ),
            ));
        }
        source_names = explicit_cols.clone();
    }

    let derived_schema: InputSchema = source_names
        .iter()
        .zip(source_types.iter())
        .map(|(col_name, ty)| InputColumn::new(col_name.clone(), ty.clone()))
        .collect();

    let sink = crate::compile::from::bind_table_function_sink(ctx, name, args, &derived_schema)?;
    let sink_schema = sink.schema();
    if sink_schema.len() != source_types.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            format!(
                "INSERT INTO FUNCTION target structure expects {} columns, but source produces {}",
                sink_schema.len(),
                source_types.len()
            ),
        ));
    }

    let needs_cast = sink_schema
        .iter()
        .zip(source_types.iter())
        .any(|(dst, src)| dst.data_type != *src);
    if needs_cast {
        let mut exprs = Vec::with_capacity(sink_schema.len());
        let mut cast_types = Vec::with_capacity(sink_schema.len());
        for (idx, (dst, src)) in sink_schema.iter().zip(source_types.iter()).enumerate() {
            let bound = Bound::new(EvalExpr::Column(idx), src.clone());
            let cast = cast_with(bound, &dst.data_type, CastMode::Cast)?;
            exprs.push(cast.expr);
            cast_types.push(dst.data_type.clone());
        }
        source = PlanNode::Project {
            input: Box::new(source),
            exprs,
            types: cast_types.clone(),
        };
        source_types = cast_types;
    }

    let description = sink.description();
    Ok((
        PlanNode::InsertFunction(InsertFunction {
            sink,
            source: Box::new(source),
            source_types,
            description,
        }),
        Vec::new(),
        Vec::new(),
    ))
}

/**
 * Compile delta-insert plans for every incremental materialized view triggered by writes
 * to `source_table`, recursively chaining downstream incremental MVs with cycle detection
 * and depth limit [`MAX_MV_DEPTH`].
 *
 * # Errors
 *
 * `MATERIALIZED_VIEW_CYCLE` (`1120`) on direct/transitive cycle or nesting past `MAX_MV_DEPTH`.
 */
pub(crate) fn compile_incremental_mvs(
    ctx: &mut PlanCtx,
    source_table: &TableDef,
) -> Result<(Option<usize>, Vec<MaterializedViewPlan>)> {
    let source_uuid = source_table.storage.table_id;
    let mvs: Vec<coordinator_catalog::MaterializedViewDef> = ctx
        .catalog
        .incremental_mvs_for_source(source_uuid)
        .into_iter()
        .cloned()
        .collect();
    if mvs.is_empty() {
        return Ok((None, Vec::new()));
    }
    if ctx.mv_stack.contains(&source_uuid) {
        return Err(Error::new(
            ErrorCode::MaterializedViewCycle,
            format!(
                "Materialized view trigger cycle detected involving table {}",
                source_table.name
            ),
        ));
    }
    if ctx.mv_stack.len() >= MAX_MV_DEPTH {
        return Err(Error::new(
            ErrorCode::MaterializedViewCycle,
            format!("Materialized view trigger chain exceeded maximum depth of {MAX_MV_DEPTH}"),
        ));
    }
    let batch_id = ctx.alloc_mv_batch_id();
    let source_types: Vec<DataType> = source_table
        .columns
        .iter()
        .map(|c| c.data_type.clone())
        .collect();
    ctx.mv_stack.push(source_uuid);
    let mut compiled = Vec::with_capacity(mvs.len());
    let result: Result<()> = (|| {
        for mv in &mvs {
            if mv.target_table_uuid == source_uuid || ctx.mv_stack.contains(&mv.target_table_uuid) {
                return Err(Error::new(
                    ErrorCode::MaterializedViewCycle,
                    format!(
                        "Materialized view {} forms a circular trigger dependency",
                        mv.name
                    ),
                ));
            }
            let mv_ast = coordinator_catalog::parse_mv(mv)?;
            let target_db_name = ctx.catalog.database_name(mv.target_db).map(str::to_string);
            let synthetic = coordinator_sql::Insert {
                with: None,
                replace: false,
                target: InsertTarget::Table(coordinator_sql::QualifiedName {
                    schema: target_db_name,
                    name: mv.target_table.clone(),
                }),
                columns: None,
                overriding: None,
                source: InsertSource::Select(mv_ast.select),
                on_conflict: None,
                returning: None,
                settings: Vec::new(),
            };
            let saved_view_db = std::mem::replace(&mut ctx.view_database, mv_ast.name.schema);
            let saved_access =
                std::mem::replace(&mut ctx.access, crate::StatementAccess::allow_all());
            let saved_override = ctx.inserted_batch_override.replace(InsertedBatchOverride {
                table_uuid: source_uuid,
                batch_id,
                types: source_types.clone(),
                consumed: false,
            });
            let _cte_isolation = crate::compile::cte::IsolatedCteScope::enter();
            let mv_compile = compile_insert_with_parent(ctx, &synthetic, None);
            ctx.inserted_batch_override = saved_override;
            ctx.access = saved_access;
            ctx.view_database = saved_view_db;
            let (node, _, _) = mv_compile?;
            let PlanNode::Insert(mv_insert) = node else {
                return Err(Error::internal(
                    "Incremental materialized view did not compile to an INSERT plan",
                ));
            };
            compiled.push(MaterializedViewPlan {
                mv_name: mv.name.clone(),
                input_batch_id: batch_id,
                insert: Box::new(mv_insert),
            });
        }
        Ok(())
    })();
    ctx.mv_stack.pop();
    result?;
    Ok((Some(batch_id), compiled))
}

/**
 * Validate at `CREATE MATERIALIZED VIEW` time that adding an incremental edge
 * `new_source_uuid -> new_target_uuid` does not introduce a cycle or exceed [`MAX_MV_DEPTH`].
 *
 * # Errors
 *
 * `MATERIALIZED_VIEW_CYCLE` (`1120`) when a direct/transitive cycle or excessive chain depth exists.
 */
pub fn validate_materialized_view_cycle(
    catalog: &dyn coordinator_catalog::Catalog,
    new_source_uuid: Option<u128>,
    new_target_uuid: u128,
    mv_name: &str,
) -> Result<()> {
    let Some(source_uuid) = new_source_uuid else {
        return Ok(());
    };
    if source_uuid == new_target_uuid {
        return Err(Error::new(
            ErrorCode::MaterializedViewCycle,
            format!("Materialized view {mv_name} cannot write back into its own source table"),
        ));
    }
    fn max_upstream_depth(
        catalog: &dyn coordinator_catalog::Catalog,
        target: u128,
        visited: &mut Vec<u128>,
    ) -> usize {
        let Ok(all_mvs) = catalog.materialized_views() else {
            return 0;
        };
        let mut best = 0usize;
        for mv in all_mvs {
            if mv.target_table_uuid == target
                && let Some(src) = mv.incremental_source_uuid()
                && !visited.contains(&src)
            {
                visited.push(src);
                let d = 1 + max_upstream_depth(catalog, src, visited);
                visited.pop();
                best = best.max(d);
                if best >= MAX_MV_DEPTH {
                    return best;
                }
            }
        }
        best
    }
    fn dfs(
        catalog: &dyn coordinator_catalog::Catalog,
        current: u128,
        forbidden_source: u128,
        mv_name: &str,
        depth: usize,
        path: &mut Vec<u128>,
    ) -> Result<()> {
        if depth > MAX_MV_DEPTH {
            return Err(Error::new(
                ErrorCode::MaterializedViewCycle,
                format!(
                    "Materialized view {mv_name} trigger chain exceeds maximum depth of {MAX_MV_DEPTH}"
                ),
            ));
        }
        for downstream in catalog.incremental_mvs_for_source(current) {
            let next = downstream.target_table_uuid;
            if next == forbidden_source || path.contains(&next) {
                return Err(Error::new(
                    ErrorCode::MaterializedViewCycle,
                    format!(
                        "Materialized view {mv_name} creates a circular trigger dependency via {}",
                        downstream.name
                    ),
                ));
            }
            path.push(next);
            dfs(catalog, next, forbidden_source, mv_name, depth + 1, path)?;
            path.pop();
        }
        Ok(())
    }
    let mut up_visited = vec![new_target_uuid, source_uuid];
    let upstream = max_upstream_depth(catalog, source_uuid, &mut up_visited);
    let mut path = vec![source_uuid, new_target_uuid];
    dfs(
        catalog,
        new_target_uuid,
        source_uuid,
        mv_name,
        upstream + 1,
        &mut path,
    )
}

/** Resolve INSERT column names in source order and reject duplicates or computed targets. */
pub(crate) fn resolve_target_columns(
    stmt_columns: &Option<Vec<String>>,
    td: &TableDef,
    table: &str,
) -> Result<Option<Vec<usize>>> {
    let names = match stmt_columns {
        None => return Ok(None),
        Some(names) => names,
    };
    let mut indices = Vec::with_capacity(names.len());
    for name in names {
        let idx = match td
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
        {
            Some(i) => i,
            None => {
                return Err(Error::new(
                    ErrorCode::UnknownColumn,
                    format!("table {table} has no column named {name}"),
                ));
            }
        };
        // ALIAS is absent from the writable schema; REALIZED is read-only.
        if idx < td.columns.len() && td.columns[idx].generated.is_some() {
            return Err(Error::new(
                if td.columns[idx].is_virtual_generated() {
                    ErrorCode::UnknownColumn
                } else {
                    ErrorCode::ReadOnly
                },
                format!(
                    "cannot INSERT into generated column \"{}\"",
                    td.columns[idx].name
                ),
            ));
        }
        // Reject repeated targets before mapping source values into the logical row.
        if indices.contains(&idx) {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("duplicate column name: {name}"),
            ));
        }
        indices.push(idx);
    }
    Ok(Some(indices))
}

fn source_missing_nulls(node: &PlanNode) -> bool {
    match node {
        PlanNode::TableFunctionScan(scan) => scan
            .function
            .native_source()
            .is_ok_and(|source| source.missing_nulls()),
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Parallel { input } => source_missing_nulls(input),
        PlanNode::DistinctOn(d) => source_missing_nulls(&d.input),
        PlanNode::LimitBy(lb) => source_missing_nulls(&lb.input),
        PlanNode::Fill(fill) => source_missing_nulls(&fill.input),
        PlanNode::Unpivot(u) => source_missing_nulls(&u.input),
        PlanNode::Insert(insert) => source_missing_nulls(&insert.source),
        PlanNode::InsertFunction(insert) => source_missing_nulls(&insert.source),
        PlanNode::Update(_) | PlanNode::Delete(_) | PlanNode::Merge(_) => false,
        _ => false,
    }
}

fn source_column(node: &PlanNode, column: usize) -> bool {
    match node {
        PlanNode::TableFunctionScan(_) | PlanNode::Input { .. } => true,
        PlanNode::Project { input, exprs, .. } => match exprs.get(column) {
            Some(coordinator_expr::EvalExpr::Column(index)) => source_column(input, *index),
            _ => false,
        },
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Parallel { input } => source_column(input, column),
        PlanNode::DistinctOn(d) => source_column(&d.input, column),
        PlanNode::LimitBy(lb) => source_column(&lb.input, column),
        PlanNode::Fill(fill) => source_column(&fill.input, column),
        _ => false,
    }
}

/**
 * The writable column indices in declaration order. Positional INSERT omits ALIAS
 * and REALIZED columns. Called only when generated columns require an explicit
 * source-to-target mapping, avoiding an allocation for the common identity mapping.
 */
pub(crate) fn positional_insertable_columns(td: &TableDef) -> Vec<usize> {
    td.columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.generated.is_none())
        .map(|(i, _)| i)
        .collect()
}

pub(crate) fn bind_defaults(
    ctx: &mut PlanCtx,
    db: DatabaseId,
    td: &TableDef,
) -> Result<Vec<Option<BoundDefault>>> {
    (0..td.columns.len())
        .map(|i| {
            let col = &td.columns[i];
            if col.generated.is_some() {
                return Ok(None);
            }
            if let Some(identity) = &col.identity {
                return Ok(Some(BoundDefault::Row(bind_identity_nextval(
                    ctx, db, col, identity,
                )?)));
            }
            if col.default.is_none() {
                return Ok(None);
            }
            bind_column_default(ctx, td, i)
        })
        .collect()
}

/** Build the bound `nextval('<seq>')` expression cast to `col.data_type` for an identity column. */
fn bind_identity_nextval(
    ctx: &PlanCtx,
    db: DatabaseId,
    col: &coordinator_catalog::ColumnDef,
    identity: &coordinator_catalog::IdentityColumn,
) -> Result<EvalExpr> {
    let seq_db = if identity.sequence_uuid != 0 {
        ctx.catalog
            .database_of_sequence(identity.sequence_uuid)
            .unwrap_or(db)
    } else {
        db
    };
    let seq_ref = if seq_db == DatabaseId::TEMPORARY {
        coordinator_sql::quote_identifier(&identity.sequence_name)
    } else if let Some(db_name) = ctx.catalog.database_name(seq_db) {
        format!(
            "{}.{}",
            coordinator_sql::quote_identifier(db_name),
            coordinator_sql::quote_identifier(&identity.sequence_name)
        )
    } else {
        coordinator_sql::quote_identifier(&identity.sequence_name)
    };
    let name_arg = Bound::known(Value::string(&seq_ref), DataType::String);
    let scope = Scope::new(&[]);
    let bound = crate::bind::expr::call_function(
        &scope,
        ctx,
        "nextval",
        vec![name_arg],
        coordinator_types::Collation::Binary,
    )?;
    convert_in(
        ctx.registry,
        bound,
        &col.data_type,
        CastMode::InsertNullAsDefault,
    )
}

/**
 * Enforce `GENERATED ALWAYS AS IDENTITY` vs `OVERRIDING {SYSTEM | USER} VALUE` for `INSERT ... VALUES`.
 *
 * # Errors
 *
 * `GENERATED_ALWAYS_COLUMN` when a non-`DEFAULT` value targets a `GENERATED ALWAYS AS IDENTITY`
 * column without `OVERRIDING SYSTEM VALUE` or `OVERRIDING USER VALUE`.
 */
fn check_identity_values_override(
    td: &TableDef,
    columns: Option<&[usize]>,
    width: usize,
    rows: &[Vec<Expr>],
    overriding: Option<InsertOverriding>,
    override_user_cols: &mut [bool],
) -> Result<()> {
    for k in 0..width {
        let target = columns.map_or(k, |c| c[k]);
        let Some(identity) = &td.columns[target].identity else {
            continue;
        };
        if overriding == Some(InsertOverriding::UserValue) {
            override_user_cols[target] = true;
            continue;
        }
        if identity.kind == IdentityKind::Always
            && overriding != Some(InsertOverriding::SystemValue)
        {
            let has_explicit = rows.iter().any(|row| !matches!(row[k], Expr::Default));
            if has_explicit {
                return Err(Error::new(
                    ErrorCode::GeneratedAlwaysColumn,
                    format!(
                        "cannot insert a non-DEFAULT value into GENERATED ALWAYS AS IDENTITY column \"{}\"; specify OVERRIDING SYSTEM VALUE to override",
                        td.columns[target].name
                    ),
                ));
            }
        }
    }
    Ok(())
}

/**
 * Enforce `GENERATED ALWAYS AS IDENTITY` vs `OVERRIDING {SYSTEM | USER} VALUE` for `INSERT ... SELECT`.
 *
 * # Errors
 *
 * `GENERATED_ALWAYS_COLUMN` when a `GENERATED ALWAYS AS IDENTITY` column is targeted by `SELECT`
 * without `OVERRIDING SYSTEM VALUE` or `OVERRIDING USER VALUE`.
 */
fn check_identity_select_override(
    td: &TableDef,
    columns: Option<&[usize]>,
    width: usize,
    overriding: Option<InsertOverriding>,
    override_user_cols: &mut [bool],
) -> Result<()> {
    for k in 0..width {
        let target = columns.map_or(k, |c| c[k]);
        let Some(identity) = &td.columns[target].identity else {
            continue;
        };
        if overriding == Some(InsertOverriding::UserValue) {
            override_user_cols[target] = true;
            continue;
        }
        if identity.kind == IdentityKind::Always
            && overriding != Some(InsertOverriding::SystemValue)
        {
            return Err(Error::new(
                ErrorCode::GeneratedAlwaysColumn,
                format!(
                    "cannot insert a non-DEFAULT value into GENERATED ALWAYS AS IDENTITY column \"{}\"; specify OVERRIDING SYSTEM VALUE to override",
                    td.columns[target].name
                ),
            ));
        }
    }
    Ok(())
}

/** Bind a bare `DEFAULT` cell inside `INSERT ... VALUES` for `target_col`. */
pub(crate) fn bind_values_default_cell(
    td: &TableDef,
    defaults: &[Option<BoundDefault>],
    target_col: usize,
    overridden_by_row_fill: bool,
) -> EvalExpr {
    if overridden_by_row_fill {
        return EvalExpr::Literal(Value::Null);
    }
    match &defaults[target_col] {
        Some(BoundDefault::Value(expr)) => expr.clone(),
        Some(BoundDefault::Row(expr)) => {
            if td.columns[target_col].identity.is_some() {
                // Identity `nextval` reads no other columns: evaluate directly per row.
                expr.clone()
            } else {
                // Row-dependent default: leave NULL so `RowFill` computes it after mapping all columns.
                EvalExpr::Literal(Value::Null)
            }
        }
        None => EvalExpr::Literal(td.columns[target_col].data_type.default_value()),
    }
}

/**
 * Inline a row-dependent `DEFAULT` expression for a single `VALUES` row when `target_col`
 * is `Nullable` and only some rows in the batch pass `DEFAULT` (so a batch-wide `RowFill`
 * cannot run without clobbering explicit `NULL`s in sibling rows).
 */
fn resolve_values_row_default(
    td: &TableDef,
    defaults: &[Option<BoundDefault>],
    row_by_col: &[Option<EvalExpr>],
    target_col: usize,
    visiting: &mut [bool],
) -> EvalExpr {
    fn try_resolve(
        td: &TableDef,
        defaults: &[Option<BoundDefault>],
        row_by_col: &[Option<EvalExpr>],
        target_col: usize,
        visiting: &mut [bool],
    ) -> Option<EvalExpr> {
        if visiting[target_col] {
            return None;
        }
        let Some(BoundDefault::Row(base)) = &defaults[target_col] else {
            return Some(EvalExpr::Literal(
                td.columns[target_col].data_type.default_value(),
            ));
        };
        visiting[target_col] = true;
        let mut expr = base.clone();
        let mut ok = true;
        coordinator_expr::replace_columns(&mut expr, &mut |col_idx| {
            // Registers past the table width belong to inner lambda parameters.
            if col_idx >= td.columns.len() {
                return None;
            }
            if let Some(bound) = &row_by_col[col_idx] {
                return Some(bound.clone());
            }
            if td.columns[col_idx].generated.is_some() {
                ok = false;
                return None;
            }
            match &defaults[col_idx] {
                Some(BoundDefault::Value(e)) => Some(e.clone()),
                Some(BoundDefault::Row(e)) if td.columns[col_idx].identity.is_some() => {
                    Some(e.clone())
                }
                Some(BoundDefault::Row(_)) => {
                    if let Some(resolved) = try_resolve(td, defaults, row_by_col, col_idx, visiting)
                    {
                        Some(resolved)
                    } else {
                        ok = false;
                        None
                    }
                }
                None => Some(EvalExpr::Literal(
                    td.columns[col_idx].data_type.default_value(),
                )),
            }
        });
        visiting[target_col] = false;
        ok.then_some(expr)
    }

    try_resolve(td, defaults, row_by_col, target_col, visiting)
        .unwrap_or(EvalExpr::Literal(Value::Null))
}

pub(crate) fn default_injections(
    td: &TableDef,
    defaults: &[Option<BoundDefault>],
    supplied: &[usize],
) -> (Vec<usize>, Vec<EvalExpr>) {
    let is_supplied = supplied_columns(td, supplied);
    let mut indices = Vec::new();
    let mut exprs = Vec::new();
    for (i, col) in td.columns.iter().enumerate() {
        if is_supplied[i] || col.generated.is_some() {
            continue;
        }
        let value = match &defaults[i] {
            Some(BoundDefault::Value(d)) => d.clone(),
            Some(BoundDefault::Row(_)) => continue,
            None => match col.data_type.default_value() {
                Value::Null => continue,
                default => EvalExpr::Literal(default),
            },
        };
        exprs.push(value);
        indices.push(i);
    }
    (indices, exprs)
}

fn supplied_columns(td: &TableDef, supplied: &[usize]) -> Vec<bool> {
    // Build the set of explicitly supplied table columns.
    let mut is_supplied = vec![false; td.columns.len()];
    for &c in supplied {
        is_supplied[c] = true;
    }
    is_supplied
}

/**
 * The values the executor computes into each inserted row, in dependency order
 * ([`RowFill`]): REALIZED columns, ALIAS dependencies of stored values or CHECKs,
 * and the `DEFAULT` of each column whose
 * default reads the row ([`BoundDefault::Row`]) where the row can leave it NULL — a
 * column the final target list `columns` omits, or one it names that cannot hold NULL,
 * whose written NULL takes the default. A `Nullable` column keeps an explicitly written
 * NULL; only a source marked by `missing` treats NULL as an absent field instead.
 * `columns` is `None` for a positional
 * insert, which names every column that is not generated.
 *
 * # Errors
 *
 * * `CIRCULAR_REFERENCE` `column dependency cycle in table "<t>"` - the computed values
 *   read each other in a cycle. The catalog refuses such a table when it builds the
 *   definition, so only a `td` built otherwise reaches this.
 * * The errors of [`bind_generated_programs`].
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn row_fills(
    ctx: &mut PlanCtx,
    td: &TableDef,
    defaults: &[Option<BoundDefault>],
    columns: Option<&[usize]>,
    checks: &[crate::plan::CheckConstraint],
    missing: &[bool],
    override_user_cols: &[bool],
    extra_exprs: &[EvalExpr],
) -> Result<Vec<RowFill>> {
    let mut check_columns = Vec::new();
    for check in checks {
        collect_column_refs(&check.expr, &mut check_columns);
    }
    for expr in extra_exprs {
        collect_column_refs(expr, &mut check_columns);
    }
    let mut fills: Vec<RowFill> = bind_generated_programs(ctx, td)?
        .into_iter()
        .map(|p| RowFill {
            col_index: p.col_index,
            expr: p.expr,
            if_null: false,
            on_demand: !p.stored && !check_columns.contains(&p.col_index),
        })
        .collect();
    let is_supplied = columns.map(|c| supplied_columns(td, c));
    for (i, default) in defaults.iter().enumerate() {
        let Some(BoundDefault::Row(expr)) = default else {
            continue;
        };
        if override_user_cols.get(i).copied().unwrap_or(false) {
            fills.push(RowFill {
                col_index: i,
                expr: expr.clone(),
                if_null: false,
                on_demand: false,
            });
            continue;
        }
        let supplied = is_supplied.as_ref().is_none_or(|s| s[i]);
        if supplied
            && !missing.get(i).copied().unwrap_or(false)
            && td.columns[i].data_type.is_nullable_or_lc_nullable()
        {
            continue;
        }
        fills.push(RowFill {
            col_index: i,
            expr: expr.clone(),
            if_null: true,
            on_demand: false,
        });
    }
    let order = dependency_order(
        fills.iter().map(|f| (f.col_index, &f.expr)),
        td.columns.len(),
    )
    .ok_or_else(|| {
        Error::new(
            ErrorCode::CircularReference,
            format!("column dependency cycle in table \"{}\"", td.name),
        )
    })?;
    let fills = permute(fills, &order);
    // Discard ALIAS expressions unreachable from stored values or constraints.
    let mut needed = vec![false; td.columns.len()];
    let mut dependencies = Vec::new();
    for fill in fills.iter().rev() {
        if !fill.on_demand || needed[fill.col_index] {
            needed[fill.col_index] = true;
            dependencies.clear();
            fill.collect_dependencies(&mut dependencies);
            for &column in &dependencies {
                needed[column] = true;
            }
        }
    }
    Ok(fills
        .into_iter()
        .filter(|fill| needed[fill.col_index])
        .collect())
}

/**
 * Where an INSERT writes one source value: the type the value is converted to, how, and
 * what a NULL value becomes (see [`write_value`]).
 */
struct WriteTarget {
    /** The type the value is converted to. */
    ty: DataType,

    mode: CastMode,
    /** What a NULL written to a column that cannot hold one becomes. */
    null: NullWrite,
}

/** What a NULL written to a column that cannot hold one becomes. */
enum NullWrite {
    Convert,
    /** The column's `DEFAULT`, of the column's type, which reads no column of the row. */
    Default(EvalExpr),
    /**
     * NULL, for the executor to replace with the column's `DEFAULT` computed from the row
     * ([`RowFill`]).
     */
    Fill,
}

fn write_targets(
    td: &TableDef,
    defaults: &[Option<BoundDefault>],
    columns: Option<&[usize]>,
    width: usize,
    missing: &[bool],
) -> Vec<WriteTarget> {
    (0..width)
        .map(|k| {
            let target = columns.map_or(k, |c| c[k]);
            let col = &td.columns[target];
            let null = match &defaults[target] {
                _ if !missing.get(target).copied().unwrap_or(false)
                    && col.data_type.is_nullable_or_lc_nullable() =>
                {
                    NullWrite::Convert
                }
                Some(BoundDefault::Value(d)) => NullWrite::Default(d.clone()),
                Some(BoundDefault::Row(_)) => NullWrite::Fill,
                None => NullWrite::Convert,
            };
            WriteTarget {
                ty: col.data_type.clone(),
                mode: coordinator_types::INSERT_NULL_DEFAULT,
                null,
            }
        })
        .collect()
}

/**
 * The source value `value` converted to its [`WriteTarget`], as the engine converts a
 * value written to a column (`insert_null_as_default`): as `CAST` converts (`300` into a
 * `UInt8` column wraps to `44`), with a NULL into a column that cannot hold one replaced
 * by the column's `DEFAULT` (evaluated per row), or without one by the type's default.
 * A `DEFAULT` that reads the row leaves the NULL for the executor, which computes it.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` when the value's type has no conversion to the target's.
 */
fn write_value(
    registry: &FunctionRegistry,
    value: Bound,
    target: &WriteTarget,
) -> Result<EvalExpr> {
    if !matches!(target.null, NullWrite::Convert)
        && (value.ty.is_nullable_or_lc_nullable() || value.ty.is_only_null())
    {
        let default = match &target.null {
            NullWrite::Default(d) => Some(d),
            _ => None,
        };
        if value.ty.is_only_null() {
            return Ok(default.cloned().unwrap_or(EvalExpr::Literal(Value::Null)));
        }
        let kept = convert_in(registry, value, &target.ty.make_nullable(), CastMode::Cast)?;
        return Ok(match default {
            Some(d) => EvalExpr::Coalesce(vec![kept, d.clone()]),
            None => kept,
        });
    }
    convert_in(registry, value, &target.ty, target.mode)
}

/**
 * A cell of an `INSERT ... VALUES` row written to its [`WriteTarget`]: as
 * [`write_value`] writes it, except that a cell whose value is known and whose type has
 * no conversion to the target's is read from its text. the engine's `Values` format reads
 * a cell's text as a value of its column's type, and evaluates the cell as an expression
 * only when that fails, so a cell such as `(1, 2)` goes into a `Geometry` column (a
 * `Point`) and `1` into a `Variant(Int64, String)` (an `Int64`), though `CAST` converts
 * neither. The text is the value written in the `Quoted` style, the cell's own syntax.
 *
 * # Errors
 *
 * The errors of [`write_value`]; its `CANNOT_CONVERT_TYPE` when the text is no value of
 * the target's type either.
 *
 * # Examples
 *
 * ```text
 * (1, 2)  into Geometry                   (1,2), a Point
 * [(0, 0), (1, 0)]  into Geometry         a LineString, its first array member
 * 1  into Variant(Int64, String)          1, an Int64
 * 1  into Variant(String, Array(UInt8))   CANNOT_CONVERT_TYPE
 * ```
 */
fn write_values_cell(
    registry: &FunctionRegistry,
    cell: Bound,
    target: &WriteTarget,
) -> Result<EvalExpr> {
    let known = cell.value.clone().map(|value| (value, cell.ty.clone()));
    match write_value(registry, cell, target) {
        Err(e) if e.error_code() == ErrorCode::CannotConvertType => {
            let Some((value, ty)) = known else {
                return Err(e);
            };
            let mut text = Vec::new();
            write_text(&ty, &value, TextStyle::Quoted, &mut text);
            read_text(&target.ty, &text)
                .map(EvalExpr::Literal)
                .map_err(|_| e)
        }
        written => written,
    }
}

/**
 * `value` converted to `ty` in `mode` (folded when its value is known and converts), or
 * its expression unchanged when it is of `ty` already. The aggregate states the
 * conversion reads from bytes are checked by `registry`'s aggregates
 * ([`check_states`]).
 *
 * # Errors
 *
 * The errors of [`coordinator_types::Caster::new`]; `FORMAT_ERROR` for a known value
 * that is not a state of its aggregate.
 */
pub(crate) fn convert_in(
    registry: &FunctionRegistry,
    value: Bound,
    ty: &DataType,
    mode: CastMode,
) -> Result<EvalExpr> {
    if value.ty == *ty {
        return Ok(value.expr);
    }
    let from = value.ty.clone();
    Ok(check_states(registry, &from, cast_with(value, ty, mode)?)?.expr)
}

/**
 * Append the bound default expressions (one per omitted defaulted column) to every
 * row of a `VALUES` source. `compile_values` always yields a `PlanNode::Values`, so
 * anything else is a malformed plan and fails closed rather than silently dropping
 * the defaults.
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - `node` is not a [`PlanNode::Values`].
 */
fn append_values_row_defaults(node: &mut PlanNode, defaults: &[EvalExpr]) -> Result<()> {
    match node {
        PlanNode::Values { rows } => {
            for row in rows.iter_mut() {
                row.extend(defaults.iter().cloned());
            }
            Ok(())
        }
        _ => Err(Error::internal(
            "INSERT VALUES source did not compile to a Values node",
        )),
    }
}

fn values_width(rows: &[Vec<Expr>]) -> Result<usize> {
    // The parser guarantees at least one row; stay defensive rather than indexing.
    let width = rows.first().map_or(0, Vec::len);
    for row in rows {
        if row.len() != width {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                "all VALUES must have the same number of terms",
            ));
        }
    }
    Ok(width)
}

fn check_arity(
    columns: &Option<Vec<usize>>,
    n: usize,
    source_width: usize,
    table: &str,
) -> Result<()> {
    match columns {
        None => {
            if source_width != n {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!(
                        "table {table} has {n} columns but {source_width} values were supplied"
                    ),
                ));
            }
        }
        Some(cols) => {
            if source_width != cols.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!("{source_width} values for {} columns", cols.len()),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::default::parse_default_expr;
    use crate::plan::{CtePlan, Plan};
    use crate::{Planner, QueryPlanner};
    use coordinator_catalog::{Capabilities, ColumnDef, StorageBinding};
    use coordinator_sql::parse;

    use coordinator_catalog::CatalogSnapshot as TestCatalog;

    const INT: &str = "Nullable(Int64)";
    const TEXT: &str = "Nullable(String)";
    fn col(name: &str, ty: &str) -> ColumnDef {
        ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
    }
    fn col_def(name: &str, ty: &str, default: &str) -> ColumnDef {
        ColumnDef {
            default: Some(default.to_string()),
            ..col(name, ty)
        }
    }
    fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
        TableDef {
            name: name.to_string(),
            columns,

            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding {
                engine: "MemoryStore".into(),
                capabilities: Capabilities::EMPTY,
                ..StorageBinding::default()
            },
        }
    }
    fn plan_ins(sql: &str) -> Result<Plan> {
        let c = cat();
        let ast = parse(sql)?;
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new().plan(stmt, &c)
    }
    fn expect_insert(node: &PlanNode) -> &Insert {
        match node {
            PlanNode::Insert(i) => i,
            other => panic!("expected PlanNode::Insert, got {other:?}"),
        }
    }
    fn values_rows(ins: &Insert) -> &[Vec<EvalExpr>] {
        match ins.source.as_ref() {
            PlanNode::Values { rows } => rows,
            other => panic!("expected Values source, got {other:?}"),
        }
    }
    fn tdef_ck(name: &str, columns: Vec<ColumnDef>, check_texts: &[&str]) -> TableDef {
        let checks = check_texts
            .iter()
            .map(|t| coordinator_catalog::CheckDef {
                name: None,
                expr: parse_default_expr(t).expect("check predicate parses"),
            })
            .collect();
        TableDef {
            name: name.to_string(),
            columns,

            checks,
            constraints: Default::default(),
            storage: StorageBinding {
                engine: "MemoryStore".into(),
                capabilities: Capabilities::EMPTY,
                ..StorageBinding::default()
            },
        }
    }
    fn plan_against(sql: &str, table: TableDef) -> Result<Plan> {
        let c = TestCatalog::single(coordinator_types::DatabaseId::DEFAULT, vec![table]);
        let ast = parse(sql)?;
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new().plan(stmt, &c)
    }
    fn cat() -> TestCatalog {
        TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![
                tdef("t", vec![col("a", INT), col("b", TEXT)]),
                tdef("s", vec![col("x", INT), col("y", TEXT)]),
                tdef("d", vec![col("a", INT), col_def("b", TEXT, "'zz'")]),
                tdef(
                    "dd",
                    vec![col_def("a", INT, "5"), col_def("b", TEXT, "'z'")],
                ),
                tdef(
                    "d3",
                    vec![col("a", INT), col_def("b", TEXT, "'zz'"), col("c", TEXT)],
                ),
                tdef(
                    "dt",
                    vec![col("a", INT), col_def("b", "DateTime", "CURRENT_TIMESTAMP")],
                ),
                tdef("dbad", vec![col("a", INT), col_def("b", TEXT, "a")]),
                tdef(
                    "dr",
                    vec![col("a", INT), col_def("b", "Nullable(Float64)", "3.25")],
                ),
            ],
        )
    }
    #[test]
    fn values_no_column_list_positional() {
        let plan = plan_ins("INSERT INTO t VALUES (1, 'x')").unwrap();
        assert!(plan.mutates);
        assert!(
            plan.result_columns.is_empty(),
            "INSERT produces no output columns"
        );
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.table, "t");
        assert_eq!(ins.column_count, 2);
        assert_eq!(ins.columns, None, "no explicit column list");
        assert_eq!(ins.source_width, 2);
        match ins.source.as_ref() {
            PlanNode::Values { rows } => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].len(), 2);
                // Each cell is converted to its column's type at plan time.
                assert!(
                    matches!(rows[0][0], EvalExpr::Literal(Value::Int64(1))),
                    "got {:?}",
                    rows[0][0]
                );
                assert!(
                    matches!(&rows[0][1], EvalExpr::Literal(Value::String(s)) if &**s == b"x"),
                    "got {:?}",
                    rows[0][1]
                );
            }
            other => panic!("expected Values source, got {other:?}"),
        }
    }
    #[test]
    fn values_reordered_column_list_maps_indices() {
        // `(b, a)` → source value 0 targets column b (index 1), value 1 targets a (0).
        let plan = plan_ins("INSERT INTO t(b, a) VALUES ('x', 1)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.columns, Some(vec![1, 0]));
        assert_eq!(ins.source_width, 2);
        // Each value is converted to the type of the column it targets, not of the
        // column at its position.
        match ins.source.as_ref() {
            PlanNode::Values { rows } => {
                assert!(matches!(&rows[0][0], EvalExpr::Literal(Value::String(s)) if &**s == b"x"));
                assert!(matches!(rows[0][1], EvalExpr::Literal(Value::Int64(1))));
            }
            other => panic!("expected Values source, got {other:?}"),
        }
    }
    #[test]
    fn values_single_column_list() {
        let plan = plan_ins("INSERT INTO t(a) VALUES (1)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.columns, Some(vec![0]));
        assert_eq!(ins.source_width, 1);
    }
    #[test]
    fn values_multi_row_builds_all_rows() {
        // Two rows of two terms each → a Values source carrying both bound rows.
        let plan = plan_ins("INSERT INTO t VALUES (1, 'x'), (2, 'y')").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.columns, None);
        assert_eq!(ins.source_width, 2);
        match ins.source.as_ref() {
            PlanNode::Values { rows } => {
                assert_eq!(rows.len(), 2, "both rows are built");
                assert!(rows.iter().all(|r| r.len() == 2), "each row has 2 terms");
            }
            other => panic!("expected Values source, got {other:?}"),
        }
    }
    #[test]
    fn arity_error_no_column_list() {
        // t has 2 columns; only 1 value supplied.
        let err = plan_ins("INSERT INTO t VALUES (1)").unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::ColumnCountMismatch,
            "got {err:?}"
        );
        let m = err.message();
        assert!(
            m.contains("table t has 2 columns but 1 values were supplied"),
            "got {m:?}"
        );
    }
    #[test]
    fn arity_error_with_column_list() {
        let err = plan_ins("INSERT INTO t(a) VALUES (1, 2)").unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::ColumnCountMismatch,
            "got {err:?}"
        );
        let m = err.message();
        assert!(m.contains("2 values for 1 columns"), "got {m:?}");
    }
    #[test]
    fn values_unequal_widths_is_an_error() {
        let err = plan_ins("INSERT INTO t VALUES (1, 'x'), (2)").unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::ColumnCountMismatch,
            "got {err:?}"
        );
        let m = err.message();
        assert!(
            m.contains("all VALUES must have the same number of terms"),
            "got {m:?}"
        );
    }
    #[test]
    fn insert_from_select() {
        let plan = plan_ins("INSERT INTO t SELECT x, y FROM s").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.column_count, 2);
        assert_eq!(ins.columns, None);
        assert_eq!(ins.source_width, 2, "SELECT projects 2 columns");
        // The source is the compiled SELECT tree, not a literal Values node.
        assert!(
            !matches!(ins.source.as_ref(), PlanNode::Values { .. }),
            "SELECT source"
        );
    }
    #[test]
    fn insert_from_select_arity_error() {
        // SELECT projects 1 column into a 2-column table (no column list).
        let err = plan_ins("INSERT INTO t SELECT x FROM s").unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::ColumnCountMismatch,
            "got {err:?}"
        );
        let m = err.message();
        assert!(
            m.contains("table t has 2 columns but 1 values were supplied"),
            "got {m:?}"
        );
    }
    #[test]
    fn unknown_table_is_a_loud_error() {
        let err = plan_ins("INSERT INTO nope VALUES (1)").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownTable, "got {err:?}");
        let m = err.message();
        assert!(m.contains("nope"), "got {m:?}");
    }
    #[test]
    fn unknown_column_is_a_loud_error() {
        let err = plan_ins("INSERT INTO t(z) VALUES (1)").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownColumn, "got {err:?}");
        let m = err.message();
        assert!(m.contains("table t has no column named z"), "got {m:?}");
    }
    #[test]
    fn duplicate_column_in_list_is_a_loud_error() {
        // may instead keep the last value. This test pins the current loud-error
        // behavior.
        let err = plan_ins("INSERT INTO t(a, a) VALUES (1, 2)").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::DuplicateColumn, "got {err:?}");
        let m = err.message();
        assert!(m.contains("duplicate column name: a"), "got {m:?}");
    }
    #[test]
    fn with_on_insert_registers_cte_and_compiles() {
        // A leading `WITH` on INSERT is supported: the CTE compiles into `plan.ctes` and the
        // source `SELECT * FROM c` resolves `c` through the shared FROM/`lookup_cte` path, so
        // the whole statement compiles to an INSERT over that CTE-backed source. The executor

        // node is unchanged). Was previously a loud "not yet supported" gap.
        let plan = plan_ins("WITH c AS (SELECT 1, 2) INSERT INTO t SELECT * FROM c").unwrap();
        assert_eq!(
            plan.ctes.len(),
            1,
            "the CTE `c` is registered on the plan, got {:?}",
            plan.ctes
        );
        assert!(
            matches!(&plan.ctes[0], CtePlan::Materialized { name, .. } if name == "c"),
            "ctes[0] is the materialized CTE `c`, got {:?}",
            plan.ctes[0]
        );
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.table, "t");
        assert_eq!(ins.column_count, 2);
    }
    #[test]
    fn partial_column_list_injects_omitted_default() {
        // d(a INTEGER, b TEXT DEFAULT 'zz'): omitting b appends its bound default and
        // extends the target list, so the executor stores b='zz' rather than NULL.
        let plan = plan_ins("INSERT INTO d(a) VALUES (1)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(
            ins.columns,
            Some(vec![0, 1]),
            "b (index 1) appended after a"
        );
        assert_eq!(ins.source_width, 2, "width grew by the injected default");
        let rows = values_rows(ins);
        assert_eq!(rows.len(), 1);
        assert!(
            matches!(rows[0][0], EvalExpr::Literal(Value::Int64(1))),
            "a = 1"
        );
        assert!(
            matches!(&rows[0][1], EvalExpr::Literal(Value::String(s)) if &**s == b"zz"),
            "b = its DEFAULT 'zz', got {:?}",
            rows[0][1]
        );
    }
    #[test]
    fn partial_column_list_without_default_stays_unset() {
        // t(a INTEGER, b TEXT): b has no default, so it is left OUT of the target list
        // (unset → executor NULLs it), exactly as before this feature.
        let plan = plan_ins("INSERT INTO t(a) VALUES (1)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.columns, Some(vec![0]), "b not injected (no default)");
        assert_eq!(ins.source_width, 1);
        assert_eq!(values_rows(ins)[0].len(), 1, "no default appended");
    }
    #[test]
    fn multi_row_values_inject_default_into_every_row() {
        // The default is appended to EACH compiled Values row.
        let plan = plan_ins("INSERT INTO d(a) VALUES (1), (2)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.columns, Some(vec![0, 1]));
        assert_eq!(ins.source_width, 2);
        let rows = values_rows(ins);
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert_eq!(row.len(), 2, "each row carries a and the injected default");
            assert!(matches!(&row[1], EvalExpr::Literal(Value::String(s)) if &**s == b"zz"));
        }
    }
    #[test]
    fn partial_list_mixes_injected_default_and_unset_no_default() {
        // d3(a, b DEFAULT 'zz', c): omitting BOTH b (has a default) and c (none) in one
        // statement injects ONLY b; c stays out of `columns` so the executor NULLs it.
        // This pins the per-column decision inside the injection loop (inject vs leave
        // unset), which the single-omitted-column tests can't distinguish.
        let plan = plan_ins("INSERT INTO d3(a) VALUES (1)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(
            ins.columns,
            Some(vec![0, 1]),
            "b (default) injected; c (no default) left unset"
        );
        assert_eq!(ins.source_width, 2);
        let rows = values_rows(ins);
        assert_eq!(rows.len(), 1);
        assert!(
            matches!(rows[0][0], EvalExpr::Literal(Value::Int64(1))),
            "a = 1"
        );
        assert!(
            matches!(&rows[0][1], EvalExpr::Literal(Value::String(s)) if &**s == b"zz"),
            "b default"
        );
    }
    #[test]
    fn keyword_literal_default_binds_to_a_constant_node() {
        // A keyword-literal default (`CURRENT_TIMESTAMP`) is stored as bare text and must
        // parse+bind (against the empty scope) to a constant Now node — not error at plan
        // time and not resolve as a column reference. Exercises the literal path the
        // number/string default tests skip.
        let plan = plan_ins("INSERT INTO dt(a) VALUES (1)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(
            ins.columns,
            Some(vec![0, 1]),
            "the omitted CURRENT_TIMESTAMP default is injected"
        );
        let rows = values_rows(ins);
        assert!(
            matches!(rows[0][1], EvalExpr::Now(_)),
            "b default binds to a constant Now node, got {:?}",
            rows[0][1]
        );
    }
    #[test]
    fn real_literal_default_binds_to_a_real_literal() {
        // dr(a INTEGER, b REAL DEFAULT 3.25): a REAL literal default must parse+bind to a
        // Real constant — the float path the INTEGER / TEXT / CURRENT_TIMESTAMP default
        // tests don't exercise.
        let plan = plan_ins("INSERT INTO dr(a) VALUES (1)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(
            ins.columns,
            Some(vec![0, 1]),
            "the omitted REAL default is injected"
        );
        let rows = values_rows(ins);
        assert!(
            matches!(&rows[0][1], EvalExpr::Literal(Value::Float64(r)) if (*r - 3.25).abs() < 1e-9),
            "b default binds to Real(3.25), got {:?}",
            rows[0][1]
        );
    }
    #[test]
    fn insert_select_wraps_source_in_project_with_default() {
        // INSERT INTO d(a) SELECT x FROM s: the SELECT (width 1) is wrapped in a Project
        // that passes its column through then appends b's default constant.
        let plan = plan_ins("INSERT INTO d(a) SELECT x FROM s").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.columns, Some(vec![0, 1]));
        assert_eq!(ins.source_width, 2);
        match ins.source.as_ref() {
            PlanNode::Project { exprs, .. } => {
                assert_eq!(exprs.len(), 2);
                assert!(
                    matches!(exprs[0], EvalExpr::Column(0)),
                    "pass SELECT col 0 through"
                );
                assert!(
                    matches!(&exprs[1], EvalExpr::Literal(Value::String(s)) if &**s == b"zz"),
                    "append b's default"
                );
            }
            other => panic!("expected Project source, got {other:?}"),
        }
    }
    #[test]
    fn insert_select_all_columns_supplied_injects_nothing() {
        // Both columns supplied → nothing omitted → no default appended. The SELECT body
        // itself compiles to a Project of its two columns, so the distinguishing fact is
        // that no THIRD (default) expr was appended and the width stayed 2.
        let plan = plan_ins("INSERT INTO d(a, b) SELECT x, y FROM s").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(
            ins.columns,
            Some(vec![0, 1]),
            "both columns supplied, none appended"
        );
        assert_eq!(ins.source_width, 2, "width unchanged (no default injected)");
        // Hard-match the source shape: a `SELECT a, b` compiles to a two-expr Project, and
        // with nothing omitted NO third default const is appended. A `match … else panic`
        // (not an `if let`) so a shape regression fails loudly instead of skipping the check.
        match ins.source.as_ref() {
            PlanNode::Project { exprs, .. } => {
                assert_eq!(
                    exprs.len(),
                    2,
                    "no injected default constant appended to the projection"
                );
            }
            other => panic!("expected a Project source for INSERT...SELECT, got {other:?}"),
        }
    }
    #[test]
    fn positional_insert_never_injects_defaults() {
        // A positional insert (no column list) supplies every column, so d's default is
        // not consulted and the source stays exactly the user's VALUES row.
        let plan = plan_ins("INSERT INTO d VALUES (1, 'x')").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.columns, None);
        assert_eq!(ins.source_width, 2);
        assert_eq!(values_rows(ins)[0].len(), 2);
    }
    #[test]
    fn a_default_that_reads_the_row_is_a_row_fill() {
        // dbad(a INTEGER, b TEXT DEFAULT a): b's default reads column `a`, so it is not
        // appended to the source like a default of constants: the executor computes it
        // from the row, into the NULL slot of the omitted `b`.
        let plan = plan_ins("INSERT INTO dbad(a) VALUES (1)").unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(ins.columns, Some(vec![0]), "only a; b is computed");
        assert_eq!(values_rows(ins)[0].len(), 1, "no default appended for b");
        assert_eq!(ins.fills.len(), 1);
        assert_eq!((ins.fills[0].col_index, ins.fills[0].if_null), (1, true));
        // A Nullable `b` the row supplies keeps the value it is given, NULL included.
        let plan = plan_ins("INSERT INTO dbad(a, b) VALUES (1, NULL)").unwrap();
        assert!(expect_insert(&plan.root).fills.is_empty());
    }
    #[test]
    fn insert_compiles_check_constraint_onto_the_node() {
        // tc(x INTEGER CHECK(x > 0)): the planner binds the predicate against the inserted

        // register 0 and the detail is the table name.
        let tc = tdef_ck("tc", vec![col("x", INT)], &["x > 0"]);
        let plan = plan_against("INSERT INTO tc VALUES (5)", tc).unwrap();
        let ins = expect_insert(&plan.root);
        assert_eq!(
            ins.checks.len(),
            1,
            "the one CHECK is compiled onto the node"
        );
        assert_eq!(ins.checks[0].detail, "tc", "detail is the table name");
        match &ins.checks[0].expr {
            EvalExpr::Compare { left, .. } => {
                assert!(
                    matches!(left.as_ref(), EvalExpr::Column(0)),
                    "x -> reg 0, got {left:?}"
                );
            }
            other => panic!("expected a Compare node for `x > 0`, got {other:?}"),
        }
    }
    #[test]
    fn insert_compiles_multiple_checks_in_stored_order() {
        // Two checks over DISTINCT columns ride onto the node in the catalog's STORED order:
        // check[0] is the `x` predicate (binds `Column(0)`), check[1] the `y` predicate
        // (`Column(1)`). Column-level then table-level checks are collected in declaration
        // order and `compile_checks` preserves that `Vec` order — deterministic and stable.

        // still be a regression against that stated intent, so this pins it via the operands.)
        let tc = tdef_ck(
            "tc",
            vec![col("x", INT), col("y", INT)],
            &["x > 0", "y > 0"],
        );
        let plan = plan_against("INSERT INTO tc VALUES (5, 6)", tc).unwrap();
        let checks = &expect_insert(&plan.root).checks;
        assert_eq!(checks.len(), 2);
        match (&checks[0].expr, &checks[1].expr) {
            (EvalExpr::Compare { left: l0, .. }, EvalExpr::Compare { left: l1, .. }) => {
                assert!(
                    matches!(l0.as_ref(), EvalExpr::Column(0)),
                    "check[0] is the `x` predicate"
                );
                assert!(
                    matches!(l1.as_ref(), EvalExpr::Column(1)),
                    "check[1] is the `y` predicate"
                );
            }
            other => panic!("expected two Compare nodes, got {other:?}"),
        }
    }
    #[test]
    fn insert_into_table_without_checks_carries_no_checks() {
        // A table with no CHECK carries an empty `checks` vec on its INSERT node — the
        // common case must not fabricate a predicate.
        let plan = plan_ins("INSERT INTO t VALUES (1, 'x')").unwrap();
        assert!(expect_insert(&plan.root).checks.is_empty());
    }
    #[test]
    fn insert_check_referencing_unknown_column_is_a_bind_error() {
        // A stored CHECK that names a column the table lacks fails to BIND at plan time —

        // TABLE (our architecture binds the predicate at plan time). Never silently dropped.
        let tc = tdef_ck("tc", vec![col("x", INT)], &["y > 0"]);
        let err = plan_against("INSERT INTO tc VALUES (5)", tc).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownColumn, "got {err:?}");
        let m = err.message();
        assert!(m.contains("y"), "got {m:?}");
    }
}
