/*!
 * Compilation and validation of SQL triggers (`CREATE TRIGGER`) for `INSERT`, `UPDATE`,
 * `DELETE`, and `MERGE`.
 *
 * Compiled triggers live in `Plan::triggers` and are referenced by index from DML plan
 * nodes (`TriggerHooks`). Reserving a trigger's slot before compiling its body breaks
 * compile-time cycles cleanly so self-recursive and mutually recursive triggers compile
 * once and enforce `MAX_TRIGGER_DEPTH = 16` (`ErrorCode::TriggerRecursionLimit`) at runtime.
 */

use coordinator_catalog::TableDef;
use coordinator_expr::EvalExpr;
use coordinator_sql::{CreateTrigger, TriggerAction, TriggerEvent, TriggerLevel, TriggerTiming};
use coordinator_types::{Collation, DataType, DatabaseId, Error, ErrorCode, Result};

use crate::bind::operators::convert_written;
use crate::bind::scope::SynthCol;
use crate::bind::{Scope, Source, bind_condition, bind_typed};
use crate::compile::dml::{
    compile_delete_with_parent, compile_merge_with_parent, compile_update_with_parent,
    refuse_agg_or_window_in_dml,
};
use crate::compile::insert::compile_insert_with_parent;
use crate::plan::{CompiledTrigger, CompiledTriggerAction, TriggerHooks};
use crate::plan_ctx::PlanCtx;

/** One DML event kind used to filter matching triggers on a table. */
#[derive(Debug, Clone)]
pub(crate) enum TriggerEventKind<'a> {
    Insert,
    Update(&'a [&'a str]),
    Delete,
}

/**
 * Validate a `CREATE TRIGGER` definition against `td` before persisting it to the catalog.
 *
 * # Errors
 *
 * * `INVALID_DEFINITION` - duplicate events, unknown/duplicate `UPDATE OF` column,
 *   `SET NEW` or `RETURN NULL` outside `BEFORE ROW`, or referencing unavailable `OLD`/`NEW`.
 * * Any expression or nested-DML binding error (`UNKNOWN_COLUMN`, `UNKNOWN_TABLE`, `TYPE_MISMATCH`, ...).
 */
pub fn validate_trigger(
    ctx: &mut PlanCtx,
    _db: DatabaseId,
    td: &TableDef,
    create: &CreateTrigger,
) -> Result<()> {
    validate_trigger_events(td, &create.events)?;
    let _ = compile_trigger_ast(ctx, td, create)?;
    Ok(())
}

/**
 * Compile all enabled triggers on `td` that match `kind`, inserting each newly compiled
 * trigger into `ctx.triggers` (deduplicated by trigger UUID) and returning the resulting
 * [`TriggerHooks`].
 */
pub(crate) fn compile_table_triggers(
    ctx: &mut PlanCtx,
    td: &TableDef,
    kind: TriggerEventKind<'_>,
) -> Result<TriggerHooks> {
    let mut hooks = TriggerHooks::default();
    let matching: Vec<_> = ctx
        .catalog
        .triggers_on_table(td.storage.table_id)
        .into_iter()
        .filter(|trig| {
            trig.enabled
                && match &kind {
                    TriggerEventKind::Insert => trig.matches_insert(),
                    TriggerEventKind::Update(cols) => trig.matches_update(Some(cols)),
                    TriggerEventKind::Delete => trig.matches_delete(),
                }
        })
        .cloned()
        .collect();

    if matching.is_empty() {
        return Ok(hooks);
    }

    for trig in matching {
        let slot = if let Some(&existing_slot) = ctx.trigger_slots.get(&trig.uuid) {
            existing_slot
        } else {
            let ast = trig.parse_ast()?;
            let set_new_columns = collect_ast_set_new_columns(td, &ast.body);
            let slot = ctx.triggers.len();
            ctx.triggers.push(CompiledTrigger {
                name: trig.name.clone(),
                table_name: trig.table_name.clone(),
                timing: trig.timing,
                level: trig.level,
                column_count: td.columns.len(),
                when: None,
                set_new_columns,
                body: Vec::new(),
            });
            ctx.trigger_slots.insert(trig.uuid, slot);
            let compiled = compile_trigger_ast(ctx, td, &ast)?;
            ctx.triggers[slot] = compiled;
            slot
        };

        match (trig.timing, trig.level) {
            (TriggerTiming::Before, TriggerLevel::Statement) => hooks.before_statement.push(slot),
            (TriggerTiming::Before, TriggerLevel::Row) => hooks.before_row.push(slot),
            (TriggerTiming::After, TriggerLevel::Row) => hooks.after_row.push(slot),
            (TriggerTiming::After, TriggerLevel::Statement) => hooks.after_statement.push(slot),
        }
    }

    Ok(hooks)
}

/** Validate `events` (non-empty, no duplicate event kinds, valid `UPDATE OF` column names). */
fn validate_trigger_events(td: &TableDef, events: &[TriggerEvent]) -> Result<()> {
    if events.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "CREATE TRIGGER requires at least one event (INSERT, UPDATE, or DELETE)",
        ));
    }
    let mut saw_insert = false;
    let mut saw_update = false;
    let mut saw_delete = false;
    for ev in events {
        match ev {
            TriggerEvent::Insert => {
                if saw_insert {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "Duplicate INSERT event in CREATE TRIGGER",
                    ));
                }
                saw_insert = true;
            }
            TriggerEvent::Delete => {
                if saw_delete {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "Duplicate DELETE event in CREATE TRIGGER",
                    ));
                }
                saw_delete = true;
            }
            TriggerEvent::Update { columns } => {
                if saw_update {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "Duplicate UPDATE event in CREATE TRIGGER",
                    ));
                }
                saw_update = true;
                let mut seen_cols: Vec<usize> = Vec::with_capacity(columns.len());
                for col in columns {
                    let idx = td
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(col))
                        .ok_or_else(|| {
                            Error::new(
                                ErrorCode::UnknownColumn,
                                format!("table {} has no column named {col}", td.name),
                            )
                        })?;
                    if seen_cols.contains(&idx) {
                        return Err(Error::new(
                            ErrorCode::DuplicateColumn,
                            format!("Duplicate column `{col}` in UPDATE OF trigger clause"),
                        ));
                    }
                    seen_cols.push(idx);
                }
            }
        }
    }
    Ok(())
}

/** Build the register layout `[OLD (0..n), NEW (n..2n)]` for a `FOR EACH ROW` trigger. */
fn build_row_trigger_sources<'a>(
    td: &TableDef,
    allow_old: bool,
    old_nullable: bool,
    allow_new: bool,
    new_nullable: bool,
) -> Result<Vec<Source<'a>>> {
    let n = td.columns.len();
    let make_cols = |available: bool, nullable: bool, prefix: &str| -> Result<Vec<SynthCol>> {
        td.columns
            .iter()
            .enumerate()
            .map(|(idx, col)| {
                let collation = match &col.collation {
                    Some(name) => coordinator_collation::intern(name)?,
                    None => Collation::Binary,
                };
                let data_type = if nullable {
                    col.data_type.make_nullable()
                } else {
                    col.data_type.clone()
                };
                Ok(SynthCol {
                    name: if available {
                        col.name.clone()
                    } else {
                        format!("\0__{prefix}_{idx}")
                    },
                    collation,
                    data_type,
                    hidden: !available,
                    register: None,
                })
            })
            .collect()
    };

    // Keep source names `OLD`/`NEW` even when unavailable so qualified references like
    // `OLD.id` in an INSERT trigger report `UNKNOWN_COLUMN` rather than `UNKNOWN_TABLE`.
    let old_src = Source::derived(
        "OLD".to_owned(),
        make_cols(allow_old, old_nullable, "old")?,
        0,
    );
    let new_src = Source::derived(
        "NEW".to_owned(),
        make_cols(allow_new, new_nullable, "new")?,
        n,
    );
    Ok(vec![old_src, new_src])
}

/** Compile one parsed `CreateTrigger` AST into a [`CompiledTrigger`]. */
fn compile_trigger_ast(
    ctx: &mut PlanCtx,
    td: &TableDef,
    create: &CreateTrigger,
) -> Result<CompiledTrigger> {
    let _cte_isolation = crate::compile::cte::IsolatedCteScope::enter();
    let has_insert = create
        .events
        .iter()
        .any(|e| matches!(e, TriggerEvent::Insert));
    let has_update = create
        .events
        .iter()
        .any(|e| matches!(e, TriggerEvent::Update { .. }));
    let has_delete = create
        .events
        .iter()
        .any(|e| matches!(e, TriggerEvent::Delete));

    let allow_old = create.level == TriggerLevel::Row && (has_update || has_delete);
    let allow_new = create.level == TriggerLevel::Row && (has_insert || has_update);
    let old_nullable = has_insert;
    let new_nullable = has_delete;

    let row_sources = if create.level == TriggerLevel::Row {
        build_row_trigger_sources(td, allow_old, old_nullable, allow_new, new_nullable)?
    } else {
        Vec::new()
    };
    let scope = if create.level == TriggerLevel::Row {
        Scope::new(&row_sources)
    } else {
        Scope::empty()
    };
    let parent = (create.level == TriggerLevel::Row).then_some(&scope);

    let when = create
        .when
        .as_ref()
        .map(|expr| {
            refuse_agg_or_window_in_dml(ctx, expr, "TRIGGER WHEN")?;
            bind_condition(&scope, ctx, expr, "TRIGGER WHEN")
        })
        .transpose()?;

    let body = compile_trigger_actions(
        ctx,
        td,
        create.timing,
        create.level,
        allow_new,
        &scope,
        parent,
        &create.body,
    )?;

    let set_new_columns = collect_ast_set_new_columns(td, &create.body);
    Ok(CompiledTrigger {
        name: create.name.clone(),
        table_name: td.name.clone(),
        timing: create.timing,
        level: create.level,
        column_count: td.columns.len(),
        when,
        set_new_columns,
        body,
    })
}

#[allow(clippy::too_many_arguments)]
fn compile_trigger_actions(
    ctx: &mut PlanCtx,
    td: &TableDef,
    timing: TriggerTiming,
    level: TriggerLevel,
    allow_new: bool,
    scope: &Scope<'_>,
    parent: Option<&Scope<'_>>,
    actions: &[TriggerAction],
) -> Result<Vec<CompiledTriggerAction>> {
    let mut compiled = Vec::with_capacity(actions.len());
    for action in actions {
        match action {
            TriggerAction::SetNew { column, value } => {
                if timing != TriggerTiming::Before || level != TriggerLevel::Row {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "SET NEW.<column> is only allowed in BEFORE ... FOR EACH ROW triggers",
                    ));
                }
                if !allow_new {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "SET NEW.<column> cannot be used in a DELETE-only trigger",
                    ));
                }
                let col_idx = td
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(column))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnknownColumn,
                            format!("table {} has no column named {column}", td.name),
                        )
                    })?;
                if td.columns[col_idx].generated.is_some() {
                    return Err(Error::new(
                        ErrorCode::CannotUpdateColumn,
                        format!(
                            "cannot assign generated column \"{}\" in trigger SET NEW",
                            td.columns[col_idx].name
                        ),
                    ));
                }
                refuse_agg_or_window_in_dml(ctx, value, "TRIGGER SET NEW")?;
                let bound = bind_typed(scope, ctx, value)?;
                let converted =
                    convert_written(ctx.registry, bound, &td.columns[col_idx].data_type)?;
                compiled.push(CompiledTriggerAction::SetNew {
                    column_index: col_idx,
                    expr: converted.expr,
                });
            }
            TriggerAction::ReturnNull => {
                if timing != TriggerTiming::Before || level != TriggerLevel::Row {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "RETURN NULL is only allowed in BEFORE ... FOR EACH ROW triggers",
                    ));
                }
                compiled.push(CompiledTriggerAction::ReturnNull);
            }
            TriggerAction::Return => {
                compiled.push(CompiledTriggerAction::Return);
            }
            TriggerAction::RaiseException(expr) => {
                refuse_agg_or_window_in_dml(ctx, expr, "TRIGGER RAISE EXCEPTION")?;
                let bound = bind_typed(scope, ctx, expr)?;
                let target_ty = if bound.ty.is_nullable() {
                    DataType::Nullable(std::sync::Arc::new(DataType::String))
                } else {
                    DataType::String
                };
                let msg_expr: EvalExpr = if bound.ty == target_ty {
                    bound.expr
                } else {
                    convert_written(ctx.registry, bound, &target_ty)?.expr
                };
                compiled.push(CompiledTriggerAction::RaiseException(msg_expr));
            }
            TriggerAction::If {
                branches,
                else_branch,
            } => {
                let mut compiled_branches = Vec::with_capacity(branches.len());
                for (cond, stmts) in branches {
                    refuse_agg_or_window_in_dml(ctx, cond, "TRIGGER IF")?;
                    let bound_cond = bind_condition(scope, ctx, cond, "TRIGGER IF")?;
                    let bound_stmts = compile_trigger_actions(
                        ctx, td, timing, level, allow_new, scope, parent, stmts,
                    )?;
                    compiled_branches.push((bound_cond, bound_stmts));
                }
                let bound_else = compile_trigger_actions(
                    ctx,
                    td,
                    timing,
                    level,
                    allow_new,
                    scope,
                    parent,
                    else_branch,
                )?;
                compiled.push(CompiledTriggerAction::If {
                    branches: compiled_branches,
                    else_branch: bound_else,
                });
            }
            TriggerAction::Insert(ins) => {
                let (node, _, _) = compile_insert_with_parent(ctx, ins, parent)?;
                compiled.push(CompiledTriggerAction::Dml(Box::new(node)));
            }
            TriggerAction::Update(upd) => {
                let (node, _, _) = compile_update_with_parent(ctx, upd, parent)?;
                compiled.push(CompiledTriggerAction::Dml(Box::new(node)));
            }
            TriggerAction::Delete(del) => {
                let (node, _, _) = compile_delete_with_parent(ctx, del, parent)?;
                compiled.push(CompiledTriggerAction::Dml(Box::new(node)));
            }
            TriggerAction::Merge(merge) => {
                let (node, _, _) = compile_merge_with_parent(ctx, merge, parent)?;
                compiled.push(CompiledTriggerAction::Dml(Box::new(node)));
            }
        }
    }
    Ok(compiled)
}

/** Collect logical column indices targeted by `SET NEW.<col>` in a trigger's AST body. */
fn collect_ast_set_new_columns(td: &TableDef, actions: &[TriggerAction]) -> Vec<usize> {
    fn walk(td: &TableDef, actions: &[TriggerAction], out: &mut Vec<usize>) {
        for action in actions {
            match action {
                TriggerAction::SetNew { column, .. } => {
                    if let Some(idx) = td
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(column))
                        && !out.contains(&idx)
                    {
                        out.push(idx);
                    }
                }
                TriggerAction::If {
                    branches,
                    else_branch,
                } => {
                    for (_, stmts) in branches {
                        walk(td, stmts, out);
                    }
                    walk(td, else_branch, out);
                }
                TriggerAction::ReturnNull
                | TriggerAction::Return
                | TriggerAction::RaiseException(_)
                | TriggerAction::Insert(_)
                | TriggerAction::Update(_)
                | TriggerAction::Delete(_)
                | TriggerAction::Merge(_) => {}
            }
        }
    }
    let mut out = Vec::new();
    walk(td, actions, &mut out);
    out
}

/** Collect all logical column indices assigned via `SET NEW.<col> = ...` by `indices`. */
pub(crate) fn collect_set_new_columns(
    triggers: &[CompiledTrigger],
    indices: &[usize],
) -> Vec<usize> {
    let mut out = Vec::new();
    for &idx in indices {
        if let Some(trig) = triggers.get(idx) {
            for &col in &trig.set_new_columns {
                if !out.contains(&col) {
                    out.push(col);
                }
            }
        }
    }
    out
}

/** Visit every nested DML [`crate::PlanNode`] inside a slice of trigger actions. */
pub(crate) fn visit_trigger_actions(
    actions: &[CompiledTriggerAction],
    f: &mut impl FnMut(&crate::PlanNode),
) {
    for action in actions {
        match action {
            CompiledTriggerAction::Dml(node) => f(node),
            CompiledTriggerAction::If {
                branches,
                else_branch,
            } => {
                for (_, stmts) in branches {
                    visit_trigger_actions(stmts, f);
                }
                visit_trigger_actions(else_branch, f);
            }
            CompiledTriggerAction::SetNew { .. }
            | CompiledTriggerAction::ReturnNull
            | CompiledTriggerAction::Return
            | CompiledTriggerAction::RaiseException(_) => {}
        }
    }
}
