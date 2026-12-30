/*!
 * Compilation of modern row-addressed DML statements: `UPDATE ... [FROM] [RETURNING]`,
 * `DELETE ... [USING] [RETURNING]`, `MERGE INTO ... [RETURNING]`, `INSERT ... ON CONFLICT`,
 * `REPLACE INTO`, and `RETURNING` projections.
 */

use coordinator_catalog::{Capability, TableDef};
use coordinator_expr::EvalExpr;
use coordinator_sql::{
    ConflictAction, Delete, Expr, FromClause, IdentityKind, InsertOverriding, JoinTree, Merge,
    MergeAction, MergeMatchKind, OnConflict, ResultColumn, Update,
};
use coordinator_types::{Collation, DataType, DatabaseId, Error, ErrorCode, Result, Value};

use crate::access::{SeqScan, SortingKeyScan};
use crate::access_path::plan_table_access;
use crate::bind::operators::convert_written;
use crate::bind::{Coalesced, Scope, Source, bind_condition, bind_typed};
use crate::colname::result_column_name;
use crate::compile::aggregate::validate_star_modifiers;
use crate::compile::check::{compile_checks, compile_nested_fills, compile_nested_sizes};
use crate::compile::cte::register_with;
use crate::compile::default::BoundDefault;
use crate::compile::from::{
    build_from, choose_join_strategy, refuse_system_write, resolve_from_scoped, resolve_ref_db,
};
use crate::compile::generated::{
    bind_generated_programs, collect_column_refs, dependency_order, permute,
};
use crate::compile::insert::{
    bind_defaults, bind_values_default_cell, default_injections, positional_insertable_columns,
    resolve_target_columns, row_fills,
};
use crate::compile::select::finalize_scan_columns;
use crate::plan::{
    CheckConstraint, ConflictActionPlan, ConflictMode, ConflictPlan, DeletePlan, Join, JoinType,
    MergeActionPlan, MergeClausePlan, MergePlan, PlanNode, ReturningPlan, RowFill, UpdatePlan,
};
use crate::plan_ctx::PlanCtx;

/**
 * Compile a `RETURNING` projection against `scope`, returning the bound [`ReturningPlan`]
 * together with the output column names and types.
 *
 * # Errors
 *
 * * `FUNCTION_MISUSE` - an aggregate or window function appears inside `RETURNING`.
 * * Any column/expression binding error from [`bind_typed`] or `*` expansion.
 */
pub(crate) fn compile_returning(
    ctx: &mut PlanCtx,
    scope: &Scope,
    cols: &[ResultColumn],
) -> Result<(ReturningPlan, Vec<String>, Vec<DataType>)> {
    let mut exprs = Vec::new();
    let mut names = Vec::new();
    let mut types = Vec::new();

    for col in cols {
        match col {
            ResultColumn::Star(mods) => {
                expand_returning_star(ctx, scope, None, mods, &mut exprs, &mut names, &mut types)?;
            }
            ResultColumn::TableStar(table, mods) => {
                expand_returning_star(
                    ctx,
                    scope,
                    Some(table.as_str()),
                    mods,
                    &mut exprs,
                    &mut names,
                    &mut types,
                )?;
            }
            ResultColumn::Expr { expr, alias } => {
                refuse_agg_or_window_in_dml(ctx, expr, "RETURNING")?;
                let bound = bind_typed(scope, ctx, expr)?;
                let name = alias.clone().unwrap_or_else(|| result_column_name(expr));
                exprs.push(bound.expr);
                types.push(bound.ty);
                names.push(name);
            }
        }
    }

    Ok((
        ReturningPlan {
            exprs,
            types: types.clone(),
        },
        names,
        types,
    ))
}

fn expand_returning_star(
    ctx: &mut PlanCtx,
    scope: &Scope,
    table: Option<&str>,
    mods: &coordinator_sql::StarModifiers,
    exprs: &mut Vec<EvalExpr>,
    names: &mut Vec<String>,
    types: &mut Vec<DataType>,
) -> Result<()> {
    let expanded = scope.expand_star_typed(table)?;
    let col_names: Vec<String> = expanded.iter().map(|(_, n)| n.clone()).collect();
    validate_star_modifiers(&col_names, mods)?;
    for (bound, name) in expanded {
        if mods.exclude.iter().any(|ex| ex.eq_ignore_ascii_case(&name)) {
            continue;
        }
        if let Some((rep_expr, _)) = mods
            .replace
            .iter()
            .find(|(_, target)| target.eq_ignore_ascii_case(&name))
        {
            refuse_agg_or_window_in_dml(ctx, rep_expr, "RETURNING")?;
            let rep = bind_typed(scope, ctx, rep_expr)?;
            exprs.push(rep.expr);
            types.push(rep.ty);
            names.push(name);
        } else {
            exprs.push(bound.expr);
            types.push(bound.ty);
            names.push(name);
        }
    }
    Ok(())
}

/** Reject aggregate or window function calls in DML clauses (`RETURNING`, `SET`, `ON`). */
pub(crate) fn refuse_agg_or_window_in_dml(ctx: &PlanCtx, expr: &Expr, clause: &str) -> Result<()> {
    if expr_has_agg_or_window(ctx, expr) {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!("aggregate and window functions are not allowed in {clause}"),
        ));
    }
    Ok(())
}

fn expr_has_agg_or_window(ctx: &PlanCtx, expr: &Expr) -> bool {
    match expr {
        Expr::Function {
            name,
            args,
            over,
            filter,
            order_by,
            ..
        } => {
            if over.is_some()
                || filter.is_some()
                || !order_by.is_empty()
                || crate::bind::function_is_aggregate_in_catalog(
                    ctx.registry,
                    ctx.catalog,
                    name,
                    args,
                    over.is_some(),
                )
            {
                return true;
            }
            match args {
                coordinator_sql::FunctionArgs::Star | coordinator_sql::FunctionArgs::Empty => false,
                coordinator_sql::FunctionArgs::List(exprs) => {
                    exprs.iter().any(|e| expr_has_agg_or_window(ctx, e))
                }
            }
        }
        Expr::Binary { left, right, .. } => {
            expr_has_agg_or_window(ctx, left) || expr_has_agg_or_window(ctx, right)
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => expr_has_agg_or_window(ctx, expr),
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_has_agg_or_window(ctx, expr)
                || expr_has_agg_or_window(ctx, low)
                || expr_has_agg_or_window(ctx, high)
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_has_agg_or_window(ctx, lhs)
                || expr_has_agg_or_window(ctx, rhs)
                || escape
                    .as_deref()
                    .is_some_and(|e| expr_has_agg_or_window(ctx, e))
        }
        Expr::In { expr, rhs, .. } => {
            expr_has_agg_or_window(ctx, expr)
                || match rhs {
                    coordinator_sql::InRhs::List(list)
                    | coordinator_sql::InRhs::Table { args: list, .. } => {
                        list.iter().any(|e| expr_has_agg_or_window(ctx, e))
                    }
                    coordinator_sql::InRhs::Select(_) => false,
                }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_has_agg_or_window(ctx, e))
                || whens
                    .iter()
                    .any(|(w, t)| expr_has_agg_or_window(ctx, w) || expr_has_agg_or_window(ctx, t))
                || else_expr
                    .as_deref()
                    .is_some_and(|e| expr_has_agg_or_window(ctx, e))
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            items.iter().any(|e| expr_has_agg_or_window(ctx, e))
        }
        Expr::Subscript { expr, index } => {
            expr_has_agg_or_window(ctx, expr) || expr_has_agg_or_window(ctx, index)
        }
        Expr::Lambda { body, .. } => expr_has_agg_or_window(ctx, body),
        Expr::Subquery(_) | Expr::Exists { .. } => false,
        _ => false,
    }
}

/**
 * Compile `ON CONFLICT` or `REPLACE INTO` metadata for an `INSERT` target table `td`.
 *
 * # Errors
 *
 * * `CONFLICT_TARGET_REQUIRED` (`1119`) - no usable `UNIQUE` constraint (on `MemoryStore`),
 *   no explicit target for `DO UPDATE`, or empty `PRIMARY KEY` (on `ColumnStore`).
 * * `UNKNOWN_COLUMN` / `DUPLICATE_COLUMN` / `MULTIPLE_ASSIGNMENTS_TO_COLUMN` / `READ_ONLY`.
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn compile_conflict(
    ctx: &mut PlanCtx,
    db: DatabaseId,
    td: &TableDef,
    defaults: &[Option<BoundDefault>],
    checks: &[CheckConstraint],
    on_conflict: &Option<OnConflict>,
    replace: bool,
    returning_exprs: &[EvalExpr],
) -> Result<Option<ConflictPlan>> {
    if on_conflict.is_none() && !replace {
        return Ok(None);
    }

    let uses_unique_probe = td.storage.relational_constraints;
    let explicit_cols: Option<Vec<usize>> = match on_conflict {
        Some(oc) if !oc.columns.is_empty() => {
            let mut resolved = Vec::with_capacity(oc.columns.len());
            for name in &oc.columns {
                let idx = td
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnknownColumn,
                            format!("table {} has no column named {name}", td.name),
                        )
                    })?;
                if td.columns[idx].is_virtual_generated() {
                    return Err(Error::new(
                        ErrorCode::UnknownColumn,
                        format!(
                            "cannot use ALIAS column \"{}\" as ON CONFLICT target",
                            td.columns[idx].name
                        ),
                    ));
                }
                if resolved.contains(&idx) {
                    return Err(Error::new(
                        ErrorCode::DuplicateColumn,
                        format!("duplicate conflict target column: {name}"),
                    ));
                }
                resolved.push(idx);
            }
            Some(resolved)
        }
        _ => None,
    };

    if matches!(
        on_conflict,
        Some(OnConflict {
            columns,
            action: ConflictAction::DoUpdate { .. },
        }) if columns.is_empty()
    ) {
        return Err(Error::new(
            ErrorCode::ConflictTargetRequired,
            "ON CONFLICT DO UPDATE requires conflict target columns",
        ));
    }

    // Enforce RBAC privileges and engine capabilities for mutating conflict actions.
    if replace {
        if db != DatabaseId::TEMPORARY {
            let db_name = ctx.catalog.database_name(db).unwrap_or("default");
            ctx.access
                .check_statement(crate::Privilege::Delete, db_name, &td.name)?;
        }
        if !td
            .storage
            .capabilities
            .contains(Capability::LightweightDelete)
        {
            return Err(td.storage.refusal(Capability::LightweightDelete, &td.name));
        }
    } else if matches!(
        on_conflict,
        Some(OnConflict {
            action: ConflictAction::DoUpdate { .. },
            ..
        })
    ) {
        if db != DatabaseId::TEMPORARY {
            let db_name = ctx.catalog.database_name(db).unwrap_or("default");
            ctx.access
                .check_statement(crate::Privilege::Update, db_name, &td.name)?;
        }
        if !td
            .storage
            .capabilities
            .contains(Capability::LightweightUpdate)
        {
            return Err(td.storage.refusal(Capability::LightweightUpdate, &td.name));
        }
    }

    let mode = if uses_unique_probe {
        if td.constraints.uniques.is_empty() {
            return Err(Error::new(
                ErrorCode::ConflictTargetRequired,
                format!(
                    "{} table {} has no UNIQUE constraint for ON CONFLICT / REPLACE",
                    td.storage.engine, td.name
                ),
            ));
        }
        let groups = match explicit_cols {
            Some(cols) => {
                let matched = td.constraints.uniques.iter().any(|u| {
                    u.columns.len() == cols.len() && u.columns.iter().all(|c| cols.contains(c))
                });
                if !matched {
                    return Err(Error::new(
                        ErrorCode::ConflictTargetRequired,
                        format!(
                            "ON CONFLICT target columns do not match any UNIQUE constraint on {} table {}",
                            td.storage.engine, td.name
                        ),
                    ));
                }
                vec![cols]
            }
            None => td
                .constraints
                .uniques
                .iter()
                .map(|u| u.columns.clone())
                .collect(),
        };
        let collations = groups
            .iter()
            .map(|g| {
                g.iter()
                    .map(|&i| match &td.columns[i].collation {
                        Some(name) => coordinator_collation::intern(name),
                        None => Ok(Collation::Binary),
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        ConflictMode::UniqueProbe { groups, collations }
    } else {
        let key_columns = match explicit_cols {
            Some(cols) => cols,
            None => {
                let pk: Vec<usize> = td
                    .storage
                    .sorting_key
                    .as_ref()
                    .map(|sk| sk.columns[..sk.primary_len].to_vec())
                    .unwrap_or_default();
                if pk.is_empty() {
                    return Err(Error::new(
                        ErrorCode::ConflictTargetRequired,
                        format!(
                            "table {} has no PRIMARY KEY; specify explicit ON CONFLICT (columns)",
                            td.name
                        ),
                    ));
                }
                pk
            }
        };
        let key_types = key_columns
            .iter()
            .map(|&i| td.columns[i].data_type.clone())
            .collect();
        let key_collations = key_columns
            .iter()
            .map(|&i| match &td.columns[i].collation {
                Some(name) => coordinator_collation::intern(name),
                None => Ok(Collation::Binary),
            })
            .collect::<Result<Vec<_>>>()?;
        ConflictMode::SnapshotHash {
            key_columns,
            key_types,
            key_collations,
        }
    };

    let mut rls_update_using = None;
    let mut rls_update_check = None;
    let mut rls_delete_using = None;

    let action = if replace {
        let del_pred = crate::compile::rls::compile_rls_predicate(
            ctx,
            td,
            db,
            0,
            None,
            coordinator_types::RowPolicyOp::Delete,
            coordinator_types::RowPolicyPhase::Using,
        )?;
        // REPLACE matches existing rows by key (and may emit RETURNING), so SELECT USING
        // policies apply alongside DELETE USING to prevent overwriting/probing hidden rows.
        let sel_pred = crate::compile::rls::compile_rls_predicate(
            ctx,
            td,
            db,
            0,
            None,
            coordinator_types::RowPolicyOp::Select,
            coordinator_types::RowPolicyPhase::Using,
        )?;
        rls_delete_using = crate::compile::rls::and_opt(del_pred, sel_pred).map(|expr| {
            crate::plan::RowPolicyCheck {
                expr,
                table: td.name.clone(),
                operation: coordinator_types::RowPolicyOp::Delete,
            }
        });
        ConflictActionPlan::Replace
    } else {
        match &on_conflict.as_ref().expect("checked above").action {
            ConflictAction::DoNothing => ConflictActionPlan::DoNothing,
            ConflictAction::DoUpdate {
                assignments,
                where_clause,
            } => {
                let n = td.columns.len();
                let sources = [
                    Source::base_table(td.name.clone(), td, db, 0),
                    Source::base_table("excluded".to_owned(), td, db, n),
                ];
                let scope = Scope::new(&sources);
                let bound_assignments =
                    bind_update_assignments(ctx, td, defaults, &scope, 0, assignments)?;
                let where_bound = where_clause
                    .as_ref()
                    .map(|cond| {
                        refuse_agg_or_window_in_dml(ctx, cond, "ON CONFLICT WHERE")?;
                        bind_condition(&scope, ctx, cond, "ON CONFLICT WHERE")
                    })
                    .transpose()?;
                let upd_pred = crate::compile::rls::compile_rls_predicate(
                    ctx,
                    td,
                    db,
                    0,
                    None,
                    coordinator_types::RowPolicyOp::Update,
                    coordinator_types::RowPolicyPhase::Using,
                )?;
                let sel_pred = crate::compile::rls::compile_rls_predicate(
                    ctx,
                    td,
                    db,
                    0,
                    None,
                    coordinator_types::RowPolicyOp::Select,
                    coordinator_types::RowPolicyPhase::Using,
                )?;
                rls_update_using = crate::compile::rls::and_opt(upd_pred, sel_pred).map(|expr| {
                    crate::plan::RowPolicyCheck {
                        expr,
                        table: td.name.clone(),
                        operation: coordinator_types::RowPolicyOp::Update,
                    }
                });
                rls_update_check = crate::compile::rls::compile_rls_check(
                    ctx,
                    td,
                    db,
                    coordinator_types::RowPolicyOp::Update,
                    coordinator_types::RowPolicyPhase::WithCheck,
                )?;
                let mut extra_ret_exprs = returning_exprs.to_vec();
                if let Some(check) = &rls_update_check {
                    extra_ret_exprs.push(check.expr.clone());
                }
                let (derived, updated_columns) =
                    compile_update_derived(ctx, td, &bound_assignments, checks, &extra_ret_exprs)?;
                ConflictActionPlan::DoUpdate {
                    assignments: bound_assignments,
                    updated_columns,
                    derived,
                    where_clause: where_bound,
                }
            }
        }
    };

    Ok(Some(ConflictPlan {
        mode,
        action,
        rls_update_using,
        rls_update_check,
        rls_delete_using,
    }))
}

/**
 * Compile `UPDATE target [[AS] alias] SET ... [FROM ...] [WHERE ...] [RETURNING ...]`.
 */
pub fn compile_update(
    ctx: &mut PlanCtx,
    stmt: &Update,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    compile_update_with_parent(ctx, stmt, None)
}

/** Compile `UPDATE` with an optional enclosing scope (used inside SQL trigger bodies). */
pub(crate) fn compile_update_with_parent(
    ctx: &mut PlanCtx,
    stmt: &Update,
    parent: Option<&Scope>,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    let catalog = ctx.catalog;
    refuse_system_write(
        catalog,
        &stmt.table,
        coordinator_system::SystemWrite::Update,
    )?;
    let db = resolve_ref_db(catalog, &stmt.table)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {}", stmt.table.name),
        )
    })?;
    if db != DatabaseId::TEMPORARY {
        let db_name = stmt
            .table
            .schema
            .as_deref()
            .or_else(|| catalog.database_name(db))
            .unwrap_or("default");
        ctx.access
            .check_statement(crate::Privilege::Update, db_name, &stmt.table.name)?;
    }
    if catalog.view_in(db, &stmt.table.name)?.is_some()
        || catalog
            .materialized_view_in(db, &stmt.table.name)?
            .is_some()
    {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("Cannot UPDATE view {}", stmt.table.name),
        ));
    }
    let td = catalog.table_in(db, &stmt.table.name)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {}", stmt.table.name),
        )
    })?;
    if !td
        .storage
        .capabilities
        .contains(Capability::LightweightUpdate)
    {
        return Err(td.storage.refusal(Capability::LightweightUpdate, &td.name));
    }

    let _cte_guard = stmt
        .with
        .as_ref()
        .map(|with| register_with(ctx, with))
        .transpose()?;

    let n = td.columns.len();
    let target_base = parent.map_or(0, Scope::total_width);
    let locator_col = target_base + n;
    let target_exposed = stmt.alias.clone().unwrap_or_else(|| td.name.clone());
    let target_src = Source::base_table(target_exposed, td, db, target_base);

    let (from_built, combined_sources, shifted_coalesced) =
        resolve_and_build_extra_from(ctx, target_src, &stmt.from, target_base + n + 1)?;
    let scope = Scope::with_parent_and_coalesced(&combined_sources, &shifted_coalesced, parent);

    let bound_where = stmt
        .selection
        .as_ref()
        .map(|sel| {
            refuse_agg_or_window_in_dml(ctx, sel, "UPDATE WHERE")?;
            bind_condition(&scope, ctx, sel, "WHERE")
        })
        .transpose()?;
    let defaults = bind_defaults(ctx, db, td)?;
    let assignments =
        bind_update_assignments(ctx, td, &defaults, &scope, target_base, &stmt.assignments)?;

    // Standard SQL RLS: when UPDATE reads target rows/columns (via WHERE, SET expressions,
    // or RETURNING), SELECT USING policies apply alongside UPDATE USING policies so
    // RESTRICTIVE FOR SELECT policies cannot be bypassed or probed.
    let reads_target = stmt.returning.is_some()
        || bound_where.as_ref().is_some_and(|e| {
            expr_reads_column_range(e, &ctx.subqueries, target_base, target_base + n)
        })
        || assignments.iter().any(|(_, e)| {
            expr_reads_column_range(e, &ctx.subqueries, target_base, target_base + n)
        });
    if reads_target && db != DatabaseId::TEMPORARY {
        let db_name = stmt
            .table
            .schema
            .as_deref()
            .or_else(|| catalog.database_name(db))
            .unwrap_or("default");
        ctx.access.check_table(db_name, &stmt.table.name)?;
    }
    let rls_select = if reads_target {
        crate::compile::rls::compile_rls_predicate(
            ctx,
            td,
            db,
            target_base,
            None,
            coordinator_types::RowPolicyOp::Select,
            coordinator_types::RowPolicyPhase::Using,
        )?
    } else {
        None
    };
    let rls_using = crate::compile::rls::compile_rls_predicate(
        ctx,
        td,
        db,
        target_base,
        None,
        coordinator_types::RowPolicyOp::Update,
        coordinator_types::RowPolicyPhase::Using,
    )?;
    let rls_where = crate::compile::rls::and_opt(rls_select, rls_using);

    let checks = compile_checks(ctx, td)?;
    let rls_check = crate::compile::rls::compile_rls_check(
        ctx,
        td,
        db,
        coordinator_types::RowPolicyOp::Update,
        coordinator_types::RowPolicyPhase::WithCheck,
    )?;
    let nested = compile_nested_sizes(td, None);

    let (returning, result_columns, result_types) = if let Some(ret_cols) = &stmt.returning {
        let (plan, names, types) = compile_returning(ctx, &scope, ret_cols)?;
        (Some(plan), names, types)
    } else {
        (None, Vec::new(), Vec::new())
    };
    let ret_exprs = returning.as_ref().map_or(&[][..], |r| r.exprs.as_slice());
    let mut derived_extra = ret_exprs.to_vec();
    if let Some(check) = &rls_check {
        derived_extra.push(check.expr.clone());
    }
    let (mut derived, mut updated_columns) =
        compile_update_derived(ctx, td, &assignments, &checks, &derived_extra)?;

    let updated_col_names: Vec<&str> = updated_columns
        .iter()
        .map(|&i| td.columns[i].name.as_str())
        .collect();
    let triggers = crate::compile::trigger::compile_table_triggers(
        ctx,
        td,
        crate::compile::trigger::TriggerEventKind::Update(&updated_col_names),
    )?;
    if !triggers.is_empty() {
        let extra_cols =
            crate::compile::trigger::collect_set_new_columns(&ctx.triggers, &triggers.before_row);
        let (new_derived, new_updated) = compile_update_derived_with_extra(
            ctx,
            td,
            &assignments,
            &extra_cols,
            &checks,
            &derived_extra,
            true,
        )?;
        derived = new_derived;
        updated_columns = new_updated;
    }

    let input = build_dml_input(
        ctx,
        td,
        db,
        target_base,
        from_built,
        bound_where,
        rls_where,
        &combined_sources[1..],
    )?;

    Ok((
        PlanNode::Update(Box::new(UpdatePlan {
            table: td.name.clone(),
            db,
            column_count: n,
            target_base,
            input: Box::new(input),
            locator_col,
            assignments,
            updated_columns,
            derived,
            checks,
            rls_check,
            nested,
            returning,
            triggers,
        })),
        result_columns,
        result_types,
    ))
}

/**
 * Compile `DELETE FROM target [[AS] alias] [USING ...] [WHERE ...] [RETURNING ...]`.
 */
pub fn compile_delete(
    ctx: &mut PlanCtx,
    stmt: &Delete,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    compile_delete_with_parent(ctx, stmt, None)
}

/** Compile `DELETE` with an optional enclosing scope (used inside SQL trigger bodies). */
pub(crate) fn compile_delete_with_parent(
    ctx: &mut PlanCtx,
    stmt: &Delete,
    parent: Option<&Scope>,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    let catalog = ctx.catalog;
    refuse_system_write(
        catalog,
        &stmt.table,
        coordinator_system::SystemWrite::Delete,
    )?;
    let db = resolve_ref_db(catalog, &stmt.table)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {}", stmt.table.name),
        )
    })?;
    if db != DatabaseId::TEMPORARY {
        let db_name = stmt
            .table
            .schema
            .as_deref()
            .or_else(|| catalog.database_name(db))
            .unwrap_or("default");
        ctx.access
            .check_statement(crate::Privilege::Delete, db_name, &stmt.table.name)?;
    }
    if catalog.view_in(db, &stmt.table.name)?.is_some()
        || catalog
            .materialized_view_in(db, &stmt.table.name)?
            .is_some()
    {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("Cannot DELETE from view {}", stmt.table.name),
        ));
    }
    let td = catalog.table_in(db, &stmt.table.name)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {}", stmt.table.name),
        )
    })?;
    if !td
        .storage
        .capabilities
        .contains(Capability::LightweightDelete)
    {
        return Err(td.storage.refusal(Capability::LightweightDelete, &td.name));
    }

    let _cte_guard = stmt
        .with
        .as_ref()
        .map(|with| register_with(ctx, with))
        .transpose()?;

    let n = td.columns.len();
    let target_base = parent.map_or(0, Scope::total_width);
    let locator_col = target_base + n;
    let target_exposed = stmt.alias.clone().unwrap_or_else(|| td.name.clone());
    let target_src = Source::base_table(target_exposed, td, db, target_base);

    let (using_built, combined_sources, shifted_coalesced) =
        resolve_and_build_extra_from(ctx, target_src, &stmt.using, target_base + n + 1)?;
    let scope = Scope::with_parent_and_coalesced(&combined_sources, &shifted_coalesced, parent);

    let bound_where = stmt
        .where_clause
        .as_ref()
        .map(|sel| {
            refuse_agg_or_window_in_dml(ctx, sel, "DELETE WHERE")?;
            bind_condition(&scope, ctx, sel, "WHERE")
        })
        .transpose()?;
    // Standard SQL RLS: when DELETE reads target rows/columns (via WHERE or RETURNING),
    // SELECT USING policies apply alongside DELETE USING policies so RESTRICTIVE FOR SELECT
    // policies cannot be bypassed or probed.
    let reads_target = stmt.returning.is_some()
        || bound_where.as_ref().is_some_and(|e| {
            expr_reads_column_range(e, &ctx.subqueries, target_base, target_base + n)
        });
    if reads_target && db != DatabaseId::TEMPORARY {
        let db_name = stmt
            .table
            .schema
            .as_deref()
            .or_else(|| catalog.database_name(db))
            .unwrap_or("default");
        ctx.access.check_table(db_name, &stmt.table.name)?;
    }
    let rls_select = if reads_target {
        crate::compile::rls::compile_rls_predicate(
            ctx,
            td,
            db,
            target_base,
            None,
            coordinator_types::RowPolicyOp::Select,
            coordinator_types::RowPolicyPhase::Using,
        )?
    } else {
        None
    };
    let rls_using = crate::compile::rls::compile_rls_predicate(
        ctx,
        td,
        db,
        target_base,
        None,
        coordinator_types::RowPolicyOp::Delete,
        coordinator_types::RowPolicyPhase::Using,
    )?;
    let rls_where = crate::compile::rls::and_opt(rls_select, rls_using);

    let (returning, result_columns, result_types) = if let Some(ret_cols) = &stmt.returning {
        let (plan, names, types) = compile_returning(ctx, &scope, ret_cols)?;
        (Some(plan), names, types)
    } else {
        (None, Vec::new(), Vec::new())
    };

    let triggers = crate::compile::trigger::compile_table_triggers(
        ctx,
        td,
        crate::compile::trigger::TriggerEventKind::Delete,
    )?;

    let input = build_dml_input(
        ctx,
        td,
        db,
        target_base,
        using_built,
        bound_where,
        rls_where,
        &combined_sources[1..],
    )?;

    Ok((
        PlanNode::Delete(Box::new(DeletePlan {
            table: td.name.clone(),
            db,
            column_count: n,
            target_base,
            input: Box::new(input),
            locator_col,
            returning,
            triggers,
        })),
        result_columns,
        result_types,
    ))
}

/**
 * Compile `MERGE INTO target [[AS] alias] USING source ON cond WHEN ... [RETURNING ...]`.
 */
pub fn compile_merge(
    ctx: &mut PlanCtx,
    stmt: &Merge,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    compile_merge_with_parent(ctx, stmt, None)
}

/** Compile `MERGE INTO` with an optional enclosing scope (used inside SQL trigger bodies). */
pub(crate) fn compile_merge_with_parent(
    ctx: &mut PlanCtx,
    stmt: &Merge,
    parent: Option<&Scope>,
) -> Result<(PlanNode, Vec<String>, Vec<DataType>)> {
    let catalog = ctx.catalog;
    refuse_system_write(
        catalog,
        &stmt.target,
        coordinator_system::SystemWrite::Update,
    )?;
    let db = resolve_ref_db(catalog, &stmt.target)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {}", stmt.target.name),
        )
    })?;
    if catalog.view_in(db, &stmt.target.name)?.is_some()
        || catalog
            .materialized_view_in(db, &stmt.target.name)?
            .is_some()
    {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("Cannot MERGE into view {}", stmt.target.name),
        ));
    }
    let td = catalog.table_in(db, &stmt.target.name)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {}", stmt.target.name),
        )
    })?;

    let needs_update = stmt
        .clauses
        .iter()
        .any(|c| matches!(c.action, MergeAction::Update(_)));
    let needs_delete = stmt
        .clauses
        .iter()
        .any(|c| matches!(c.action, MergeAction::Delete));
    let needs_insert = stmt
        .clauses
        .iter()
        .any(|c| matches!(c.action, MergeAction::Insert { .. }));

    if db != DatabaseId::TEMPORARY {
        let db_name = stmt
            .target
            .schema
            .as_deref()
            .or_else(|| catalog.database_name(db))
            .unwrap_or("default");
        if needs_update {
            ctx.access
                .check_statement(crate::Privilege::Update, db_name, &stmt.target.name)?;
        }
        if needs_delete {
            ctx.access
                .check_statement(crate::Privilege::Delete, db_name, &stmt.target.name)?;
        }
        if needs_insert {
            ctx.access
                .check_statement(crate::Privilege::Insert, db_name, &stmt.target.name)?;
        }
    }
    if needs_update
        && !td
            .storage
            .capabilities
            .contains(Capability::LightweightUpdate)
    {
        return Err(td.storage.refusal(Capability::LightweightUpdate, &td.name));
    }
    if needs_delete
        && !td
            .storage
            .capabilities
            .contains(Capability::LightweightDelete)
    {
        return Err(td.storage.refusal(Capability::LightweightDelete, &td.name));
    }

    let _cte_guard = stmt
        .with
        .as_ref()
        .map(|with| register_with(ctx, with))
        .transpose()?;

    let n = td.columns.len();
    let target_base = parent.map_or(0, Scope::total_width);
    let locator_col = target_base + n;
    let target_exposed = stmt.target_alias.clone().unwrap_or_else(|| td.name.clone());
    let target_src = Source::base_table(target_exposed, td, db, target_base);

    let source_tree = Some(JoinTree::Table(stmt.source.clone()));
    let (source_built, combined_sources, shifted_coalesced) =
        resolve_and_build_extra_from(ctx, target_src, &source_tree, target_base + n + 1)?;
    let (mut source_node, source_width, source_types) =
        source_built.expect("MERGE always has a USING source");
    let source_marker_col = target_base + n + 1 + source_width;

    let has_by_source = stmt
        .clauses
        .iter()
        .any(|c| c.match_kind == MergeMatchKind::NotMatchedBySource);
    let has_by_target = stmt
        .clauses
        .iter()
        .any(|c| c.match_kind == MergeMatchKind::NotMatchedByTarget);

    // Bind ON condition over the non-null-extended [outer..., target, source] scope.
    let scope = Scope::with_parent_and_coalesced(&combined_sources, &shifted_coalesced, parent);
    refuse_agg_or_window_in_dml(ctx, &stmt.on, "MERGE ON")?;
    let bound_on = bind_condition(&scope, ctx, &stmt.on, "MERGE ON")?;

    // For NOT MATCHED BY SOURCE (and RETURNING when such a clause exists), the FULL JOIN
    // pads the source side with NULLs, so source columns must bind as Nullable.
    let by_source_sources: Vec<Source<'_>> = if has_by_source {
        combined_sources
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let mut s = s.shifted(0);
                if i > 0 {
                    s.mark_null_extended();
                }
                s
            })
            .collect()
    } else {
        Vec::new()
    };
    let by_source_coalesced: Vec<Coalesced> = if has_by_source {
        shifted_coalesced
            .iter()
            .map(|c| Coalesced {
                data_type: c.data_type.make_nullable(),
                ..c.clone()
            })
            .collect()
    } else {
        Vec::new()
    };
    let by_source_scope = has_by_source.then(|| {
        Scope::with_parent_and_coalesced(&by_source_sources, &by_source_coalesced, parent)
    });

    // For NOT MATCHED [BY TARGET], the RIGHT/FULL JOIN pads the target side with NULLs,
    // so target columns must bind as Nullable inside those clauses.
    let by_target_sources: Vec<Source<'_>> = if has_by_target {
        combined_sources
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let mut s = s.shifted(0);
                if i == 0 {
                    s.mark_null_extended();
                }
                s
            })
            .collect()
    } else {
        Vec::new()
    };
    let by_target_scope = has_by_target
        .then(|| Scope::with_parent_and_coalesced(&by_target_sources, &shifted_coalesced, parent));

    let defaults = bind_defaults(ctx, db, td)?;
    let checks = compile_checks(ctx, td)?;
    let rls_insert_check = if needs_insert {
        crate::compile::rls::compile_rls_check(
            ctx,
            td,
            db,
            coordinator_types::RowPolicyOp::Insert,
            coordinator_types::RowPolicyPhase::WithCheck,
        )?
    } else {
        None
    };
    let rls_update_using = if needs_update {
        crate::compile::rls::compile_rls_check(
            ctx,
            td,
            db,
            coordinator_types::RowPolicyOp::Update,
            coordinator_types::RowPolicyPhase::Using,
        )?
    } else {
        None
    };
    let rls_update_check = if needs_update {
        crate::compile::rls::compile_rls_check(
            ctx,
            td,
            db,
            coordinator_types::RowPolicyOp::Update,
            coordinator_types::RowPolicyPhase::WithCheck,
        )?
    } else {
        None
    };
    let rls_delete_using = if needs_delete {
        crate::compile::rls::compile_rls_check(
            ctx,
            td,
            db,
            coordinator_types::RowPolicyOp::Delete,
            coordinator_types::RowPolicyPhase::Using,
        )?
    } else {
        None
    };
    let nested = compile_nested_sizes(td, None);

    // Target columns are always populated before RETURNING runs (INSERT fills `row[base..base+n]`
    // with the new row), whereas source columns are NULL-padded whenever a NOT MATCHED BY SOURCE
    // clause is present.
    let returning_scope = by_source_scope.as_ref().unwrap_or(&scope);
    let (returning, result_columns, result_types) = if let Some(ret_cols) = &stmt.returning {
        let (plan, names, types) = compile_returning(ctx, returning_scope, ret_cols)?;
        (Some(plan), names, types)
    } else {
        (None, Vec::new(), Vec::new())
    };
    let ret_exprs = returning.as_ref().map_or(&[][..], |r| r.exprs.as_slice());

    let insert_triggers = if needs_insert {
        crate::compile::trigger::compile_table_triggers(
            ctx,
            td,
            crate::compile::trigger::TriggerEventKind::Insert,
        )?
    } else {
        crate::plan::TriggerHooks::default()
    };
    let delete_triggers = if needs_delete {
        crate::compile::trigger::compile_table_triggers(
            ctx,
            td,
            crate::compile::trigger::TriggerEventKind::Delete,
        )?
    } else {
        crate::plan::TriggerHooks::default()
    };
    let mut all_update_col_indices: Vec<usize> = Vec::new();
    let mut compiled_clauses = Vec::with_capacity(stmt.clauses.len());
    for clause in &stmt.clauses {
        let clause_scope = match clause.match_kind {
            MergeMatchKind::Matched => &scope,
            MergeMatchKind::NotMatchedBySource => by_source_scope.as_ref().unwrap_or(&scope),
            MergeMatchKind::NotMatchedByTarget => by_target_scope.as_ref().unwrap_or(&scope),
        };
        let condition = clause
            .condition
            .as_ref()
            .map(|cond| {
                refuse_agg_or_window_in_dml(ctx, cond, "MERGE WHEN")?;
                bind_condition(clause_scope, ctx, cond, "MERGE WHEN")
            })
            .transpose()?;

        let action = match &clause.action {
            MergeAction::Update(assignments) => {
                let bound = bind_update_assignments(
                    ctx,
                    td,
                    &defaults,
                    clause_scope,
                    target_base,
                    assignments,
                )?;
                let mut update_extra = ret_exprs.to_vec();
                if let Some(check) = &rls_update_check {
                    update_extra.push(check.expr.clone());
                }
                let (mut derived, mut updated_columns) =
                    compile_update_derived(ctx, td, &bound, &checks, &update_extra)?;
                let col_names: Vec<&str> = updated_columns
                    .iter()
                    .map(|&i| td.columns[i].name.as_str())
                    .collect();
                let branch_triggers = crate::compile::trigger::compile_table_triggers(
                    ctx,
                    td,
                    crate::compile::trigger::TriggerEventKind::Update(&col_names),
                )?;
                if !branch_triggers.is_empty() {
                    let extra_cols = crate::compile::trigger::collect_set_new_columns(
                        &ctx.triggers,
                        &branch_triggers.before_row,
                    );
                    let (new_derived, new_updated) = compile_update_derived_with_extra(
                        ctx,
                        td,
                        &bound,
                        &extra_cols,
                        &checks,
                        &update_extra,
                        true,
                    )?;
                    derived = new_derived;
                    updated_columns = new_updated;
                }
                for &c in &updated_columns {
                    if !all_update_col_indices.contains(&c) {
                        all_update_col_indices.push(c);
                    }
                }
                MergeActionPlan::Update {
                    assignments: bound,
                    updated_columns,
                    derived,
                    triggers: branch_triggers,
                }
            }
            MergeAction::Delete => MergeActionPlan::Delete,
            MergeAction::DoNothing => MergeActionPlan::DoNothing,
            MergeAction::Insert {
                columns,
                overriding,
                values,
            } => {
                let has_incremental_mvs = !ctx
                    .catalog
                    .incremental_mvs_for_source(td.storage.table_id)
                    .is_empty()
                    || !insert_triggers.is_empty();
                let mut insert_extra = ret_exprs.to_vec();
                if let Some(check) = &rls_insert_check {
                    insert_extra.push(check.expr.clone());
                }
                compile_merge_insert(
                    ctx,
                    td,
                    &defaults,
                    &checks,
                    clause_scope,
                    columns,
                    *overriding,
                    values,
                    &insert_extra,
                    has_incremental_mvs,
                )?
            }
        };

        compiled_clauses.push(MergeClausePlan {
            match_kind: clause.match_kind,
            condition,
            action,
        });
    }
    if db != DatabaseId::TEMPORARY {
        let has_write_action = needs_update || needs_delete || needs_insert;
        let reads_target = !has_write_action
            || stmt.returning.is_some()
            || expr_reads_column_range(&bound_on, &ctx.subqueries, target_base, target_base + n)
            || compiled_clauses.iter().any(|c| {
                c.condition.as_ref().is_some_and(|e| {
                    expr_reads_column_range(e, &ctx.subqueries, target_base, target_base + n)
                }) || match &c.action {
                    MergeActionPlan::Update { assignments, .. } => {
                        assignments.iter().any(|(_, e)| {
                            expr_reads_column_range(
                                e,
                                &ctx.subqueries,
                                target_base,
                                target_base + n,
                            )
                        })
                    }
                    MergeActionPlan::Insert { values, .. } => values.iter().any(|e| {
                        expr_reads_column_range(e, &ctx.subqueries, target_base, target_base + n)
                    }),
                    MergeActionPlan::Delete | MergeActionPlan::DoNothing => false,
                }
            });
        if reads_target {
            let db_name = stmt
                .target
                .schema
                .as_deref()
                .or_else(|| catalog.database_name(db))
                .unwrap_or("default");
            ctx.access.check_table(db_name, &stmt.target.name)?;
        }
    }
    let update_triggers = if needs_update {
        let col_names: Vec<&str> = all_update_col_indices
            .iter()
            .map(|&i| td.columns[i].name.as_str())
            .collect();
        crate::compile::trigger::compile_table_triggers(
            ctx,
            td,
            crate::compile::trigger::TriggerEventKind::Update(&col_names),
        )?
    } else {
        crate::plan::TriggerHooks::default()
    };

    // Finalize column pruning on the source subtree before wrapping with the presence marker.
    finalize_scan_columns(&mut source_node, &combined_sources[1..]);

    // Append hidden `source_marker: Bool = true` to the source side so outer joins distinguish
    // `NOT MATCHED BY SOURCE` (marker is NULL) even if every user source column is NULL.
    let mut marker_exprs: Vec<EvalExpr> = (0..source_width).map(EvalExpr::Column).collect();
    marker_exprs.push(EvalExpr::Literal(Value::UInt64(1)));
    let mut marker_types = source_types.clone();
    marker_types.push(DataType::Bool);
    let marked_source = PlanNode::Project {
        input: Box::new(source_node),
        exprs: marker_exprs,
        types: marker_types,
    };

    let join_type = if has_by_source {
        JoinType::Full
    } else if has_by_target {
        JoinType::Right
    } else {
        JoinType::Inner
    };

    let rls_select_using = crate::compile::rls::compile_rls_predicate(
        ctx,
        td,
        db,
        target_base,
        None,
        coordinator_types::RowPolicyOp::Select,
        coordinator_types::RowPolicyPhase::Using,
    )?;
    let target_scan = build_target_locator_scan(ctx, td, db, target_base, rls_select_using)?;
    let left_width = n + 1;
    let right_width = source_width + 1;
    let (strategy, residual_on) =
        choose_join_strategy(Some(bound_on), target_base, left_width, right_width);

    let left_fill = if matches!(join_type, JoinType::Right | JoinType::Full) {
        let mut fill: Vec<Value> = td
            .columns
            .iter()
            .map(|c| c.data_type.make_nullable().default_value())
            .collect();
        fill.push(Value::Null); // hidden locator becomes NULL when target is unmatched
        fill
    } else {
        Vec::new()
    };
    let right_fill = if matches!(join_type, JoinType::Left | JoinType::Full) {
        let mut fill: Vec<Value> = source_types
            .iter()
            .map(|ty| ty.make_nullable().default_value())
            .collect();
        fill.push(Value::Null); // hidden source_marker becomes NULL when source is unmatched
        fill
    } else {
        Vec::new()
    };

    let join = PlanNode::Join(Join {
        left: Box::new(target_scan),
        left_width,
        right: Box::new(marked_source),
        right_width,
        join_type,
        on: residual_on,
        strategy,
        left_fill,
        right_fill,
        runtime_filters: Vec::new(),
    });

    let (capture_batch_id, mv_plans) = if needs_insert {
        crate::compile::insert::compile_incremental_mvs(ctx, td)?
    } else {
        (None, Vec::new())
    };

    Ok((
        PlanNode::Merge(Box::new(MergePlan {
            table: td.name.clone(),
            db,
            column_count: n,
            target_base,
            input: Box::new(join),
            locator_col,
            source_marker_col,
            clauses: compiled_clauses,
            checks,
            rls_insert_check,
            rls_update_using,
            rls_update_check,
            rls_delete_using,
            nested,
            returning,
            capture_batch_id,
            mv_plans,
            insert_triggers,
            update_triggers,
            delete_triggers,
        })),
        result_columns,
        result_types,
    ))
}

/**
 * Compile one `WHEN NOT MATCHED THEN INSERT` action inside `MERGE`.
 */
#[allow(clippy::too_many_arguments)]
fn compile_merge_insert(
    ctx: &mut PlanCtx,
    td: &TableDef,
    defaults: &[Option<BoundDefault>],
    checks: &[CheckConstraint],
    scope: &Scope,
    stmt_columns: &Option<Vec<String>>,
    overriding: Option<InsertOverriding>,
    values: &Option<Vec<Expr>>,
    returning_exprs: &[EvalExpr],
    has_incremental_mvs: bool,
) -> Result<MergeActionPlan> {
    let n = td.columns.len();
    let has_generated = td.columns.iter().any(|c| c.generated.is_some());
    let arity_n = td.columns.iter().filter(|c| c.generated.is_none()).count();
    let missing = vec![false; n];
    let mut override_user_cols = vec![false; n];

    let (mut columns, mut eval_values) = match values {
        None => {
            if stmt_columns.is_some() {
                return Err(Error::new(
                    ErrorCode::SyntaxError,
                    "DEFAULT VALUES cannot be used with a column list in MERGE",
                ));
            }
            (Some(Vec::new()), Vec::new())
        }
        Some(row_exprs) => {
            let mut cols = resolve_target_columns(stmt_columns, td, &td.name)?;
            let width = row_exprs.len();
            let expected = cols.as_ref().map_or(arity_n, Vec::len);
            if width != expected {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!(
                        "MERGE INSERT specifies {expected} column(s), but VALUES provides {width}"
                    ),
                ));
            }
            if cols.is_none() && has_generated {
                cols = Some(positional_insertable_columns(td));
            }
            // Enforce GENERATED ALWAYS / OVERRIDING rules per value expression.
            for (k, expr) in row_exprs.iter().enumerate() {
                let target = cols.as_ref().map_or(k, |c| c[k]);
                let Some(identity) = &td.columns[target].identity else {
                    continue;
                };
                if overriding == Some(InsertOverriding::UserValue) {
                    override_user_cols[target] = true;
                    continue;
                }
                if identity.kind == IdentityKind::Always
                    && overriding != Some(InsertOverriding::SystemValue)
                    && !matches!(expr, Expr::Default)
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
            let mut bound_vals = Vec::with_capacity(width);
            for (k, expr) in row_exprs.iter().enumerate() {
                let target = cols.as_ref().map_or(k, |c| c[k]);
                if matches!(expr, Expr::Default) {
                    if matches!(&defaults[target], Some(BoundDefault::Row(_)))
                        && td.columns[target].identity.is_none()
                    {
                        override_user_cols[target] = true;
                    }
                    bound_vals.push(bind_values_default_cell(
                        td,
                        defaults,
                        target,
                        override_user_cols[target],
                    ));
                } else {
                    refuse_agg_or_window_in_dml(ctx, expr, "MERGE INSERT")?;
                    let bound = bind_typed(scope, ctx, expr)?;
                    let converted =
                        convert_written(ctx.registry, bound, &td.columns[target].data_type)?;
                    bound_vals.push(converted.expr);
                }
            }
            (cols, bound_vals)
        }
    };

    let mut nested_fills = Vec::new();
    if let Some(cols) = columns.as_mut() {
        nested_fills = compile_nested_fills(td, cols);
        let (idxs, exprs) = default_injections(td, defaults, cols);
        if !idxs.is_empty() {
            cols.extend(idxs);
            eval_values.extend(exprs);
        }
    }

    let mut fill_extra_exprs = returning_exprs.to_vec();
    if has_incremental_mvs {
        fill_extra_exprs.extend((0..n).map(EvalExpr::Column));
    }
    let fills = row_fills(
        ctx,
        td,
        defaults,
        columns.as_deref(),
        checks,
        &missing,
        &override_user_cols,
        &fill_extra_exprs,
    )?;

    Ok(MergeActionPlan::Insert {
        columns,
        values: eval_values,
        nested_fills,
        fills,
    })
}

/**
 * Resolve and build an optional `FROM` / `USING` tree starting at local base 0, returning the
 * built subtree and the combined `[target, shifted_extra...]` sources for DML binding.
 */
#[allow(clippy::type_complexity)]
fn resolve_and_build_extra_from<'a>(
    ctx: &mut PlanCtx<'a>,
    target_src: Source<'a>,
    extra: &Option<FromClause>,
    shift: usize,
) -> Result<(
    Option<(PlanNode, usize, Vec<DataType>)>,
    Vec<Source<'a>>,
    Vec<Coalesced>,
)> {
    let mut combined = vec![target_src];
    let Some(tree) = extra else {
        return Ok((None, combined, Vec::new()));
    };
    let catalog = ctx.catalog;
    let (extra_sources_0, extra_coalesced_0) = resolve_from_scoped(
        catalog,
        &Some(tree.clone()),
        0,
        Some(ctx),
        None,
        super::from::CorrelationOut::default(),
    )?;
    let extra_scope_0 = Scope::with_coalesced(&extra_sources_0, &extra_coalesced_0);
    let (extra_node, residual) = build_from(ctx, &extra_scope_0, &Some(tree.clone()), 0, None)?;
    let extra_node = match residual {
        Some(predicate) => PlanNode::Filter {
            input: Box::new(extra_node),
            predicate,
        },
        None => extra_node,
    };
    let extra_types: Vec<DataType> = extra_sources_0
        .iter()
        .flat_map(Source::register_types)
        .collect();
    let extra_width = extra_types.len();

    let target_name = combined[0].exposed_name().to_owned();
    for src in &extra_sources_0 {
        if !target_name.is_empty() && src.exposed_name().eq_ignore_ascii_case(&target_name) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!(
                    "table name \"{}\" specified more than once; use an alias",
                    src.exposed_name()
                ),
            ));
        }
        combined.push(src.shifted(shift));
    }
    let shifted_coalesced = extra_coalesced_0.iter().map(|c| c.shifted(shift)).collect();

    Ok((
        Some((extra_node, extra_width, extra_types)),
        combined,
        shifted_coalesced,
    ))
}

/**
 * Build the DML input pipeline: target locator scan (with key/index pushdown when single-table),
 * optionally joined with `extra` (`FROM` / `USING`) using `HashJoin` when equi-predicates exist.
 *
 * Any `rls_where` predicate is enforced directly on the target scan as a security barrier
 * strictly below `bound_where` and any `FROM`/`USING` join so hidden rows never reach user
 * expressions.
 */
#[allow(clippy::too_many_arguments)]
fn build_dml_input(
    ctx: &mut PlanCtx,
    td: &TableDef,
    db: DatabaseId,
    target_base: usize,
    extra: Option<(PlanNode, usize, Vec<DataType>)>,
    bound_where: Option<EvalExpr>,
    rls_where: Option<EvalExpr>,
    extra_sources: &[Source],
) -> Result<PlanNode> {
    let left_width = td.columns.len() + 1;
    match extra {
        None => {
            if let Some(rls) = rls_where {
                let target_scan = build_target_locator_scan_with_key_hint(
                    ctx,
                    td,
                    db,
                    target_base,
                    Some(rls),
                    bound_where.as_ref(),
                )?;
                return Ok(match bound_where {
                    Some(predicate) => PlanNode::Filter {
                        input: Box::new(target_scan),
                        predicate,
                    },
                    None => target_scan,
                });
            }
            build_target_locator_scan(ctx, td, db, target_base, bound_where)
        }
        Some((mut extra_node, right_width, _)) => {
            finalize_scan_columns(&mut extra_node, extra_sources);
            let target_scan = build_target_locator_scan(ctx, td, db, target_base, rls_where)?;
            let (strategy, residual_on) =
                choose_join_strategy(bound_where, target_base, left_width, right_width);
            let join_type =
                if matches!(strategy, crate::JoinStrategy::NestedLoop) && residual_on.is_none() {
                    JoinType::Cross
                } else {
                    JoinType::Inner
                };
            Ok(PlanNode::Join(Join {
                left: Box::new(target_scan),
                left_width,
                right: Box::new(extra_node),
                right_width,
                join_type,
                on: residual_on,
                strategy,
                left_fill: Vec::new(),
                right_fill: Vec::new(),
                runtime_filters: Vec::new(),
            }))
        }
    }
}

fn build_target_locator_scan(
    ctx: &PlanCtx,
    td: &TableDef,
    db: DatabaseId,
    target_base: usize,
    pred: Option<EvalExpr>,
) -> Result<PlanNode> {
    build_target_locator_scan_with_key_hint(ctx, td, db, target_base, pred, None)
}

fn build_target_locator_scan_with_key_hint(
    ctx: &PlanCtx,
    td: &TableDef,
    db: DatabaseId,
    target_base: usize,
    pred: Option<EvalExpr>,
    key_hint: Option<&EvalExpr>,
) -> Result<PlanNode> {
    if target_base > 0 {
        let mut access = plan_table_access(ctx.catalog, td, db, None)?;
        enable_locator_on_scan(&mut access.node);
        return Ok(match pred {
            Some(predicate) => PlanNode::Filter {
                input: Box::new(access.node),
                predicate,
            },
            None => access.node,
        });
    }
    let bounds_pred = match (&pred, key_hint) {
        (Some(p), Some(hint)) => Some(EvalExpr::And(Box::new(p.clone()), Box::new(hint.clone()))),
        _ => None,
    };
    let mut access = plan_table_access(ctx.catalog, td, db, pred)?;
    if let Some(bp) = &bounds_pred
        && let PlanNode::SortingKeyScan(scan) = &mut access.node
    {
        scan.key = crate::access_path::sorting_key_bounds(td, bp, 0, false);
    }
    enable_locator_on_scan(&mut access.node);
    Ok(match access.residual {
        Some(predicate) => PlanNode::Filter {
            input: Box::new(access.node),
            predicate,
        },
        None => access.node,
    })
}

fn enable_locator_on_scan(node: &mut PlanNode) {
    match node {
        PlanNode::SeqScan(SeqScan {
            columns,
            include_row_locator,
            ..
        }) => {
            *columns = None;
            *include_row_locator = true;
        }
        PlanNode::SortingKeyScan(SortingKeyScan {
            columns,
            include_row_locator,
            final_merge,
            ..
        }) => {
            *columns = None;
            *include_row_locator = true;
            *final_merge = false;
        }
        _ => {}
    }
}

/**
 * Bind `SET col = (DEFAULT | expr), ...` assignments against `scope` for `UPDATE`,
 * `ON CONFLICT DO UPDATE`, or `MERGE ... UPDATE`.
 */
fn bind_update_assignments(
    ctx: &mut PlanCtx,
    td: &TableDef,
    defaults: &[Option<BoundDefault>],
    scope: &Scope,
    target_base: usize,
    assignments: &[(String, Expr)],
) -> Result<Vec<(usize, EvalExpr)>> {
    let mut out = Vec::with_capacity(assignments.len());
    let mut seen = Vec::with_capacity(assignments.len());
    for (name, expr) in assignments {
        let idx = td
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownColumn,
                    format!("table {} has no column named {name}", td.name),
                )
            })?;
        if td.columns[idx].generated.is_some() {
            return Err(Error::new(
                if td.columns[idx].is_virtual_generated() {
                    ErrorCode::UnknownColumn
                } else {
                    ErrorCode::CannotUpdateColumn
                },
                format!(
                    "cannot UPDATE generated column \"{}\"",
                    td.columns[idx].name
                ),
            ));
        }
        if seen.contains(&idx) {
            return Err(Error::new(
                ErrorCode::MultipleAssignmentsToColumn,
                format!("Multiple assignments to column {}", td.columns[idx].name),
            ));
        }
        seen.push(idx);
        let bound_expr = if matches!(expr, Expr::Default) {
            match &defaults[idx] {
                Some(BoundDefault::Value(e)) => e.clone(),
                Some(BoundDefault::Row(e)) => {
                    let mut cloned = e.clone();
                    if target_base > 0 {
                        let cols: Vec<usize> = (0..td.columns.len()).collect();
                        coordinator_expr::shift_columns(&mut cloned, &cols, target_base);
                    }
                    cloned
                }
                None => EvalExpr::Literal(td.columns[idx].data_type.default_value()),
            }
        } else {
            refuse_agg_or_window_in_dml(ctx, expr, "SET")?;
            let bound = bind_typed(scope, ctx, expr)?;
            convert_written(ctx.registry, bound, &td.columns[idx].data_type)?.expr
        };
        out.push((idx, bound_expr));
    }
    Ok(out)
}

/**
 * Compute derived generated-column [`RowFill`]s and the complete sorted list of updated
 * stored column indices (directly assigned columns plus transitively dependent `REALIZED`
 * generated columns) for an `UPDATE` / `ON CONFLICT DO UPDATE` / `MERGE UPDATE`.
 */
fn compile_update_derived(
    ctx: &mut PlanCtx,
    td: &TableDef,
    assignments: &[(usize, EvalExpr)],
    checks: &[CheckConstraint],
    returning_exprs: &[EvalExpr],
) -> Result<(Vec<RowFill>, Vec<usize>)> {
    compile_update_derived_with_extra(ctx, td, assignments, &[], checks, returning_exprs, false)
}

/**
 * Compute derived generated-column [`RowFill`]s and the complete sorted list of updated
 * stored column indices, including any extra columns assigned by `BEFORE UPDATE ROW` triggers.
 */
pub(crate) fn compile_update_derived_with_extra(
    ctx: &mut PlanCtx,
    td: &TableDef,
    assignments: &[(usize, EvalExpr)],
    extra_assigned: &[usize],
    checks: &[CheckConstraint],
    returning_exprs: &[EvalExpr],
    keep_all_aliases: bool,
) -> Result<(Vec<RowFill>, Vec<usize>)> {
    let mut updated: Vec<usize> = assignments.iter().map(|&(i, _)| i).collect();
    for &c in extra_assigned {
        if !updated.contains(&c) {
            updated.push(c);
        }
    }
    let programs = bind_generated_programs(ctx, td)?;
    if programs.is_empty() {
        updated.sort_unstable();
        updated.dedup();
        return Ok((Vec::new(), updated));
    }

    let mut needed_for_checks_or_ret = Vec::new();
    for check in checks {
        collect_column_refs(&check.expr, &mut needed_for_checks_or_ret);
    }
    for expr in returning_exprs {
        collect_column_refs(expr, &mut needed_for_checks_or_ret);
    }
    if keep_all_aliases {
        needed_for_checks_or_ret.extend(0..td.columns.len());
    }

    let mut fills: Vec<RowFill> = programs
        .into_iter()
        .map(|p| RowFill {
            col_index: p.col_index,
            expr: p.expr,
            if_null: false,
            on_demand: !p.stored && !needed_for_checks_or_ret.contains(&p.col_index),
        })
        .collect();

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
    fills = permute(fills, &order);

    // Propagate dirty flags forward through generated columns in dependency order.
    let mut dirty = vec![false; td.columns.len()];
    for &col in &updated {
        dirty[col] = true;
    }
    let mut refs = Vec::new();
    for fill in &fills {
        refs.clear();
        fill.collect_dependencies(&mut refs);
        if refs.iter().any(|&c| c < dirty.len() && dirty[c]) {
            dirty[fill.col_index] = true;
            if td.stores_column(fill.col_index) {
                updated.push(fill.col_index);
            }
        }
    }

    // Keep only fills that are either dirty or needed by checks/returning or by another kept fill.
    let mut needed = vec![false; td.columns.len()];
    for fill in fills.iter().rev() {
        if !fill.on_demand || dirty[fill.col_index] || needed[fill.col_index] {
            needed[fill.col_index] = true;
            refs.clear();
            fill.collect_dependencies(&mut refs);
            for &c in &refs {
                if c < needed.len() {
                    needed[c] = true;
                }
            }
        }
    }
    let derived = fills.into_iter().filter(|f| needed[f.col_index]).collect();
    updated.sort_unstable();
    updated.dedup();
    Ok((derived, updated))
}

/**
 * Whether `expr` references any column slot in `[start, end)`, including through correlated
 * subqueries bound against the same outer DML row layout.
 */
pub(crate) fn expr_reads_column_range(
    expr: &EvalExpr,
    subqueries: &[crate::SubPlan],
    start: usize,
    end: usize,
) -> bool {
    let mut visited_subs = Vec::new();
    expr_reads_column_range_inner(expr, subqueries, start, end, &mut visited_subs)
}

fn expr_reads_column_range_inner(
    expr: &EvalExpr,
    subqueries: &[crate::SubPlan],
    start: usize,
    end: usize,
    visited_subs: &mut Vec<usize>,
) -> bool {
    let mut cols = Vec::new();
    collect_column_refs(expr, &mut cols);
    if cols.into_iter().any(|col| col >= start && col < end) {
        return true;
    }
    let mut sub_ids = Vec::new();
    collect_expr_subquery_ids(expr, &mut sub_ids);
    for id in sub_ids {
        if visited_subs.contains(&id) {
            continue;
        }
        visited_subs.push(id);
        let Some(sub) = subqueries.get(id) else {
            continue;
        };
        if sub.correlated
            && plan_node_reads_column_range(&sub.plan, subqueries, start, end, visited_subs)
        {
            return true;
        }
    }
    false
}

fn collect_expr_subquery_ids(expr: &EvalExpr, out: &mut Vec<usize>) {
    match expr {
        EvalExpr::ScalarSubquery(id) | EvalExpr::Exists { id, .. } => out.push(*id),
        EvalExpr::InSubquery { subject, id, .. } => {
            out.push(*id);
            collect_expr_subquery_ids(subject, out);
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            out.push(*id);
            for s in subjects {
                collect_expr_subquery_ids(s, out);
            }
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand) => collect_expr_subquery_ids(operand, out),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right)
        | EvalExpr::NullIf { left, right, .. } => {
            collect_expr_subquery_ids(left, out);
            collect_expr_subquery_ids(right, out);
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Func { args, .. }
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => {
            for arg in args {
                collect_expr_subquery_ids(arg, out);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                collect_expr_subquery_ids(arg, out);
            }
            for lambda in lambdas {
                collect_expr_subquery_ids(&lambda.body, out);
            }
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            collect_expr_subquery_ids(subject, out);
            collect_expr_subquery_ids(low, out);
            collect_expr_subquery_ids(high, out);
        }
        EvalExpr::InList { subject, items, .. } => {
            collect_expr_subquery_ids(subject, out);
            for item in items {
                collect_expr_subquery_ids(item, out);
            }
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            collect_expr_subquery_ids(subject, out);
            collect_expr_subquery_ids(pattern, out);
            if let Some(esc) = escape {
                collect_expr_subquery_ids(esc, out);
            }
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(op) = operand {
                collect_expr_subquery_ids(op, out);
            }
            for w in whens {
                collect_expr_subquery_ids(&w.when, out);
                collect_expr_subquery_ids(&w.then, out);
            }
            if let Some(el) = else_expr {
                collect_expr_subquery_ids(el, out);
            }
        }
        EvalExpr::Map(entries) => {
            for (k, v) in entries {
                collect_expr_subquery_ids(k, out);
                collect_expr_subquery_ids(v, out);
            }
        }
        EvalExpr::Literal(_) | EvalExpr::Column(_) | EvalExpr::Now(_) => {}
    }
}

fn plan_node_reads_column_range(
    node: &PlanNode,
    subqueries: &[crate::SubPlan],
    start: usize,
    end: usize,
    visited_subs: &mut Vec<usize>,
) -> bool {
    let check_expr = |e: &EvalExpr, vis: &mut Vec<usize>| {
        expr_reads_column_range_inner(e, subqueries, start, end, vis)
    };
    match node {
        PlanNode::SortingKeyScan(scan) => {
            scan.prewhere
                .as_ref()
                .is_some_and(|e| check_expr(e, visited_subs))
                || scan.key.iter().any(|term| {
                    key_term_reads_column_range(term, subqueries, start, end, visited_subs)
                })
        }
        PlanNode::Filter { input, predicate } => {
            check_expr(predicate, visited_subs)
                || plan_node_reads_column_range(input, subqueries, start, end, visited_subs)
        }
        PlanNode::Project { input, exprs, .. } | PlanNode::Expand { input, exprs, .. } => {
            exprs.iter().any(|e| check_expr(e, visited_subs))
                || plan_node_reads_column_range(input, subqueries, start, end, visited_subs)
        }
        PlanNode::Sort { input, keys, .. } => {
            keys.iter().any(|k| check_expr(&k.expr, visited_subs))
                || plan_node_reads_column_range(input, subqueries, start, end, visited_subs)
        }
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => {
            matches!(limit, Some(crate::RowBound::Deferred(e)) if check_expr(e, visited_subs))
                || matches!(offset, Some(crate::RowBound::Deferred(e)) if check_expr(e, visited_subs))
                || tie_keys.iter().any(|k| check_expr(&k.expr, visited_subs))
                || plan_node_reads_column_range(input, subqueries, start, end, visited_subs)
        }
        PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => {
            plan_node_reads_column_range(input, subqueries, start, end, visited_subs)
        }
        PlanNode::DistinctOn(d) => {
            d.keys.iter().any(|k| check_expr(k, visited_subs))
                || plan_node_reads_column_range(&d.input, subqueries, start, end, visited_subs)
        }
        PlanNode::LimitBy(lb) => {
            lb.keys.iter().any(|k| check_expr(k, visited_subs))
                || plan_node_reads_column_range(&lb.input, subqueries, start, end, visited_subs)
        }
        PlanNode::Fill(f) => {
            plan_node_reads_column_range(&f.input, subqueries, start, end, visited_subs)
        }
        PlanNode::Unpivot(u) => {
            plan_node_reads_column_range(&u.input, subqueries, start, end, visited_subs)
        }
        PlanNode::Aggregate(a) => {
            a.group_by.iter().any(|e| check_expr(e, visited_subs))
                || a.aggregates.iter().any(|c| {
                    c.args.iter().any(|e| check_expr(e, visited_subs))
                        || c.filter
                            .as_ref()
                            .is_some_and(|e| check_expr(e, visited_subs))
                        || c.order_by.iter().any(|k| check_expr(&k.expr, visited_subs))
                })
                || a.having
                    .as_ref()
                    .is_some_and(|e| check_expr(e, visited_subs))
                || plan_node_reads_column_range(&a.input, subqueries, start, end, visited_subs)
        }
        PlanNode::Window(w) => {
            w.functions.iter().any(|wf| {
                wf.partition_by.iter().any(|e| check_expr(e, visited_subs))
                    || wf
                        .order_by
                        .iter()
                        .any(|k| check_expr(&k.expr, visited_subs))
            }) || plan_node_reads_column_range(&w.input, subqueries, start, end, visited_subs)
        }
        PlanNode::Join(j) => {
            j.on.as_ref().is_some_and(|e| check_expr(e, visited_subs))
                || match &j.strategy {
                    crate::JoinStrategy::NestedLoop => false,
                    crate::JoinStrategy::Hash {
                        left_keys,
                        right_keys,
                        ..
                    } => left_keys
                        .iter()
                        .chain(right_keys.iter())
                        .any(|e| check_expr(e, visited_subs)),
                    crate::JoinStrategy::Asof {
                        left_eq_keys,
                        right_eq_keys,
                        left_ineq_key,
                        right_ineq_key,
                        ..
                    } => {
                        left_eq_keys
                            .iter()
                            .chain(right_eq_keys.iter())
                            .any(|e| check_expr(e, visited_subs))
                            || check_expr(left_ineq_key, visited_subs)
                            || check_expr(right_ineq_key, visited_subs)
                    }
                }
                || plan_node_reads_column_range(&j.left, subqueries, start, end, visited_subs)
                || plan_node_reads_column_range(&j.right, subqueries, start, end, visited_subs)
        }
        PlanNode::LateralJoin(lj) => {
            lj.on.as_ref().is_some_and(|e| check_expr(e, visited_subs))
                || plan_node_reads_column_range(&lj.left, subqueries, start, end, visited_subs)
                || match &lj.right {
                    crate::LateralRight::Subquery(sub) => {
                        plan_node_reads_column_range(sub, subqueries, start, end, visited_subs)
                    }
                    crate::LateralRight::TableFunction { .. } => false,
                }
        }
        PlanNode::SetOp(s) => {
            plan_node_reads_column_range(&s.left, subqueries, start, end, visited_subs)
                || plan_node_reads_column_range(&s.right, subqueries, start, end, visited_subs)
        }
        PlanNode::Values { rows } => rows
            .iter()
            .any(|row| row.iter().any(|e| check_expr(e, visited_subs))),
        _ => false,
    }
}

fn key_term_reads_column_range(
    term: &crate::KeyTerm,
    subqueries: &[crate::SubPlan],
    start: usize,
    end: usize,
    visited_subs: &mut Vec<usize>,
) -> bool {
    match term {
        crate::KeyTerm::Union(branches) => branches.iter().any(|terms| {
            terms
                .iter()
                .any(|t| key_term_reads_column_range(t, subqueries, start, end, visited_subs))
        }),
        crate::KeyTerm::Values(vals) => vals
            .iter()
            .any(|e| expr_reads_column_range_inner(e, subqueries, start, end, visited_subs)),
        crate::KeyTerm::Range { low, high } => {
            low.as_ref().is_some_and(|b| {
                expr_reads_column_range_inner(&b.value, subqueries, start, end, visited_subs)
            }) || high.as_ref().is_some_and(|b| {
                expr_reads_column_range_inner(&b.value, subqueries, start, end, visited_subs)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::{
        Capability, CatalogSnapshot, SortingKey, TableDef, table_def_from_ast,
    };
    use coordinator_sql::parse;
    use coordinator_types::{
        ActiveRoleSet, DatabaseId, ErrorCode, Privilege, RowPolicyDecision, RowPolicyOp,
        RowPolicyPhase,
    };

    use crate::access_control::{SelectAccess, StatementAccess};
    use crate::{PlanNode, QueryPlanner};

    fn target_table() -> TableDef {
        let mut ast = parse(
            "CREATE TABLE t (id UInt64, tenant String, secret String) ENGINE = ColumnStore ORDER BY id",
        )
        .unwrap();
        let coordinator_sql::Statement::CreateTable(create) = ast.statements.remove(0) else {
            panic!("expected CREATE TABLE");
        };
        let mut def = table_def_from_ast(&create, None).unwrap();
        def.storage.capabilities =
            Capability::SortingKey | Capability::LightweightUpdate | Capability::LightweightDelete;
        def.storage.sorting_key = Some(SortingKey {
            columns: vec![0],
            primary_len: 1,
        });
        def
    }

    struct InsertOnlyAccess {
        restrict_select: bool,
        allow_update: bool,
        allow_delete: bool,
        allow_select: bool,
    }

    impl SelectAccess for InsertOnlyAccess {
        fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            self.allow_select
        }
        fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
            true
        }
        fn statement_allowed(
            &self,
            _user: &str,
            privilege: Privilege,
            _database: &str,
            _object: &str,
        ) -> bool {
            match privilege {
                Privilege::Insert => true,
                Privilege::Update => self.allow_update,
                Privilege::Delete => self.allow_delete,
                Privilege::Select => self.allow_select,
                _ => false,
            }
        }
        fn row_policy_decision(
            &self,
            _user: &str,
            _roles: &ActiveRoleSet,
            _database: &str,
            _table: &str,
            op: RowPolicyOp,
            _phase: RowPolicyPhase,
        ) -> RowPolicyDecision {
            if !self.restrict_select {
                return RowPolicyDecision::Bypass;
            }
            match op {
                RowPolicyOp::Select => RowPolicyDecision::Filter {
                    permissive: vec!["1".to_owned()],
                    restrictive: vec!["tenant = 'alice'".to_owned()],
                },
                _ => RowPolicyDecision::Filter {
                    permissive: vec!["1".to_owned()],
                    restrictive: vec![],
                },
            }
        }
    }

    #[test]
    fn conflict_insert_replace_and_merge_enforce_required_privileges_and_select_rls() {
        let planner = QueryPlanner::new();
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![target_table()]);

        let insert_only = InsertOnlyAccess {
            restrict_select: false,
            allow_update: false,
            allow_delete: false,
            allow_select: false,
        };
        for sql in [
            "INSERT INTO t VALUES (1, 'a', 'x') ON CONFLICT (id) DO UPDATE SET secret = excluded.secret",
            "REPLACE INTO t VALUES (1, 'a', 'x')",
            "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN DO NOTHING",
        ] {
            let ast = parse(sql).unwrap();
            let err = planner
                .plan_for_snapshot(
                    &ast.statements[0],
                    &catalog,
                    Arc::default(),
                    StatementAccess::new("alice", &insert_only),
                    None,
                )
                .expect_err(&format!("expected `{sql}` to be denied"));
            assert_eq!(err.error_code(), ErrorCode::AccessDenied, "`{sql}`");
        }

        let with_rls = InsertOnlyAccess {
            restrict_select: true,
            allow_update: true,
            allow_delete: true,
            allow_select: true,
        };
        for (sql, expect_update) in [
            (
                "INSERT INTO t VALUES (1, 'b', 'x') ON CONFLICT (id) DO UPDATE SET secret = t.secret RETURNING secret",
                true,
            ),
            ("REPLACE INTO t VALUES (1, 'b', 'x')", false),
        ] {
            let ast = parse(sql).unwrap();
            let plan = planner
                .plan_for_snapshot(
                    &ast.statements[0],
                    &catalog,
                    Arc::default(),
                    StatementAccess::new("alice", &with_rls),
                    None,
                )
                .unwrap_or_else(|e| panic!("expected `{sql}` to plan, got: {e}"));
            let PlanNode::Insert(ins) = plan.root else {
                panic!("expected Insert plan for `{sql}`");
            };
            let conflict = ins.on_conflict.expect("conflict plan");
            let check = if expect_update {
                conflict.rls_update_using.expect("rls_update_using")
            } else {
                conflict.rls_delete_using.expect("rls_delete_using")
            };
            let mut refs = Vec::new();
            super::collect_column_refs(&check.expr, &mut refs);
            assert!(
                refs.contains(&1),
                "`{sql}` must enforce SELECT USING predicate on `tenant` (col 1), got refs {refs:?}"
            );
        }
    }
}
