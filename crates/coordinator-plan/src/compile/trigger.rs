/*!
 * Compilation and validation of SQL triggers (`CREATE TRIGGER`) for `INSERT`, `UPDATE`,
 * `DELETE`, and `MERGE`.
 *
 * Compiled triggers live in `Plan::triggers` and are referenced by index from DML plan
 * nodes (`TriggerHooks`). Reserving a trigger's slot before compiling its body breaks
 * compile-time cycles cleanly so self-recursive and mutually recursive triggers compile
 * once and enforce `MAX_TRIGGER_DEPTH = 16` (`ErrorCode::TriggerRecursionLimit`) at runtime.
 */

use std::path::Path;
use std::sync::Arc;

use coordinator_catalog::{
    Catalog, DictionaryDef, IndexDef, MaterializedViewDef, ProcedureDef, SequenceDef, TableDef,
    TriggerDef, UserFunctionDef, ViewDef,
};
use coordinator_expr::EvalExpr;
use coordinator_sql::{CreateTrigger, TriggerAction, TriggerEvent, TriggerLevel, TriggerTiming};
use coordinator_types::{
    Collation, DataType, DatabaseId, DatabaseInfo, Error, ErrorCode, QueryParams, Result,
};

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
    db: DatabaseId,
    td: &TableDef,
    create: &CreateTrigger,
) -> Result<()> {
    validate_trigger_events(td, &create.events)?;
    let _ = compile_trigger_ast_in_db(ctx, db, td, create)?;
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
            let compiled = compile_trigger_ast_in_db(ctx, trig.db, td, &ast)?;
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

/**
 * Catalog view scoped to a persistent trigger's owning database.
 *
 * Unqualified tables, views, materialized views, sequences, dictionaries, and indexes inside
 * a persistent trigger resolve in `db` rather than the caller's session database or session
 * temporary catalog, preventing cross-database resolution failures and temporary-table hijacking.
 */
struct TriggerDbCatalog<'a> {
    inner: &'a dyn Catalog,
    db: DatabaseId,
}

impl Catalog for TriggerDbCatalog<'_> {
    fn table(&self, name: &str) -> Result<Option<&TableDef>> {
        self.inner.table_in(self.db, name)
    }

    fn table_in(&self, database: DatabaseId, name: &str) -> Result<Option<&TableDef>> {
        self.inner.table_in(database, name)
    }

    fn view(&self, name: &str) -> Result<Option<&ViewDef>> {
        self.inner.view_in(self.db, name)
    }

    fn view_in(&self, database: DatabaseId, name: &str) -> Result<Option<&ViewDef>> {
        self.inner.view_in(database, name)
    }

    fn tables(&self) -> Result<Vec<&TableDef>> {
        self.inner.tables_in(self.db)
    }

    fn tables_in(&self, database: DatabaseId) -> Result<Vec<&TableDef>> {
        self.inner.tables_in(database)
    }

    fn views(&self) -> Result<Vec<&ViewDef>> {
        self.inner.views_in(self.db)
    }

    fn views_in(&self, database: DatabaseId) -> Result<Vec<&ViewDef>> {
        self.inner.views_in(database)
    }

    fn dictionary(&self, name: &str) -> Result<Option<&DictionaryDef>> {
        self.inner.dictionary_in(self.db, name)
    }

    fn dictionary_in(&self, database: DatabaseId, name: &str) -> Result<Option<&DictionaryDef>> {
        self.inner.dictionary_in(database, name)
    }

    fn dictionaries(&self) -> Result<Vec<&DictionaryDef>> {
        self.inner.dictionaries()
    }

    fn dictionaries_in(&self, database: DatabaseId) -> Result<Vec<&DictionaryDef>> {
        self.inner.dictionaries_in(database)
    }

    fn dictionary_by_uuid(&self, uuid: u128) -> Option<&DictionaryDef> {
        self.inner.dictionary_by_uuid(uuid)
    }

    fn owner_db(&self, name: &str) -> Result<Option<DatabaseId>> {
        let present = self.inner.table_in(self.db, name)?.is_some()
            || self.inner.view_in(self.db, name)?.is_some()
            || self.inner.materialized_view_in(self.db, name)?.is_some();
        Ok(present.then_some(self.db))
    }

    fn db_of_schema(&self, name: &str) -> Result<Option<DatabaseId>> {
        self.inner.db_of_schema(name)
    }

    fn databases(&self) -> &[DatabaseInfo] {
        self.inner.databases()
    }

    fn current_database(&self) -> DatabaseId {
        self.db
    }

    fn database_name(&self, database: DatabaseId) -> Option<&str> {
        self.inner.database_name(database)
    }

    fn data_path(&self) -> Option<&Path> {
        self.inner.data_path()
    }

    fn table_by_uuid(&self, uuid: u128) -> Option<&TableDef> {
        self.inner.table_by_uuid(uuid)
    }

    fn index(&self, name: &str) -> Result<Option<&IndexDef>> {
        self.inner.index_in(self.db, name)
    }

    fn index_in(&self, database: DatabaseId, name: &str) -> Result<Option<&IndexDef>> {
        self.inner.index_in(database, name)
    }

    fn indexes_on(&self, table: &str) -> Result<Vec<&IndexDef>> {
        self.inner.indexes_on_in(self.db, table)
    }

    fn indexes_on_in(&self, database: DatabaseId, table: &str) -> Result<Vec<&IndexDef>> {
        self.inner.indexes_on_in(database, table)
    }

    fn user_function(&self, name: &str) -> Result<Option<&UserFunctionDef>> {
        self.inner.user_function(name)
    }

    fn user_functions(&self) -> Result<Vec<&UserFunctionDef>> {
        self.inner.user_functions()
    }

    fn sequence(&self, name: &str) -> Result<Option<&SequenceDef>> {
        self.inner.sequence_in(self.db, name)
    }

    fn sequence_in(&self, database: DatabaseId, name: &str) -> Result<Option<&SequenceDef>> {
        self.inner.sequence_in(database, name)
    }

    fn sequences(&self) -> Result<Vec<&SequenceDef>> {
        self.inner.sequences()
    }

    fn sequences_in(&self, database: DatabaseId) -> Result<Vec<&SequenceDef>> {
        self.inner.sequences_in(database)
    }

    fn sequence_by_uuid(&self, uuid: u128) -> Option<&SequenceDef> {
        self.inner.sequence_by_uuid(uuid)
    }

    fn database_of_sequence(&self, uuid: u128) -> Option<DatabaseId> {
        self.inner.database_of_sequence(uuid)
    }

    fn materialized_view(&self, name: &str) -> Result<Option<&MaterializedViewDef>> {
        self.inner.materialized_view_in(self.db, name)
    }

    fn materialized_view_in(
        &self,
        database: DatabaseId,
        name: &str,
    ) -> Result<Option<&MaterializedViewDef>> {
        self.inner.materialized_view_in(database, name)
    }

    fn materialized_view_by_uuid(&self, uuid: u128) -> Option<&MaterializedViewDef> {
        self.inner.materialized_view_by_uuid(uuid)
    }

    fn materialized_views(&self) -> Result<Vec<&MaterializedViewDef>> {
        self.inner.materialized_views()
    }

    fn materialized_views_in(&self, database: DatabaseId) -> Result<Vec<&MaterializedViewDef>> {
        self.inner.materialized_views_in(database)
    }

    fn incremental_mvs_for_source(&self, source_table_uuid: u128) -> Vec<&MaterializedViewDef> {
        self.inner.incremental_mvs_for_source(source_table_uuid)
    }

    fn trigger_in(&self, database: DatabaseId, name: &str) -> Result<Option<&TriggerDef>> {
        self.inner.trigger_in(database, name)
    }

    fn triggers(&self) -> Result<Vec<&TriggerDef>> {
        self.inner.triggers()
    }

    fn triggers_in(&self, database: DatabaseId) -> Result<Vec<&TriggerDef>> {
        self.inner.triggers_in(database)
    }

    fn triggers_on_table(&self, table_uuid: u128) -> Vec<&TriggerDef> {
        self.inner.triggers_on_table(table_uuid)
    }

    fn procedure_in(&self, database: DatabaseId, name: &str) -> Result<Option<&ProcedureDef>> {
        self.inner.procedure_in(database, name)
    }

    fn procedures(&self) -> Result<Vec<&ProcedureDef>> {
        self.inner.procedures()
    }

    fn procedures_in(&self, database: DatabaseId) -> Result<Vec<&ProcedureDef>> {
        self.inner.procedures_in(database)
    }
}

/**
 * Compile `create` with unqualified object references scoped to `db` for persistent triggers.
 * Temporary triggers (`DatabaseId::TEMPORARY`) keep the caller's session catalog intact.
 */
fn compile_trigger_ast_in_db(
    ctx: &mut PlanCtx,
    db: DatabaseId,
    td: &TableDef,
    create: &CreateTrigger,
) -> Result<CompiledTrigger> {
    if db == DatabaseId::TEMPORARY {
        return compile_trigger_ast(ctx, td, create);
    }
    let scoped_catalog = TriggerDbCatalog {
        inner: ctx.catalog,
        db,
    };
    let view_database = ctx.catalog.database_name(db).map(str::to_owned);
    let mut scoped = PlanCtx {
        registry: ctx.registry,
        catalog: &scoped_catalog,
        storage: ctx.storage,
        cluster_stats: ctx.cluster_stats,
        stats_provider: ctx.stats_provider,
        settings: ctx.settings,
        access: ctx.access,
        view_database,
        insert_source: ctx.insert_source,
        schema_only: ctx.schema_only,
        schema_seed: ctx.schema_seed,
        input_resources: Arc::clone(&ctx.input_resources),
        subqueries: std::mem::take(&mut ctx.subqueries),
        ctes: std::mem::take(&mut ctx.ctes),
        udf_stack: std::mem::take(&mut ctx.udf_stack),
        udtf_params: std::mem::take(&mut ctx.udtf_params),
        params: std::mem::replace(&mut ctx.params, QueryParams::empty()),
        mv_stack: std::mem::take(&mut ctx.mv_stack),
        next_mv_batch_id: ctx.next_mv_batch_id,
        inserted_batch_override: ctx.inserted_batch_override.take(),
        triggers: std::mem::take(&mut ctx.triggers),
        trigger_slots: std::mem::take(&mut ctx.trigger_slots),
    };
    let result = compile_trigger_ast(&mut scoped, td, create);
    ctx.subqueries = scoped.subqueries;
    ctx.ctes = scoped.ctes;
    ctx.udf_stack = scoped.udf_stack;
    ctx.udtf_params = scoped.udtf_params;
    ctx.params = scoped.params;
    ctx.mv_stack = scoped.mv_stack;
    ctx.next_mv_batch_id = scoped.next_mv_batch_id;
    ctx.inserted_batch_override = scoped.inserted_batch_override;
    ctx.triggers = scoped.triggers;
    ctx.trigger_slots = scoped.trigger_slots;
    result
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

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{ColumnDef, StorageBinding};
    use coordinator_functions::FunctionRegistry;
    use coordinator_sql::{Statement, parse};
    use coordinator_types::DatabaseInfo;

    use crate::plan::PlanNode;
    use crate::{Planner, QueryPlanner};

    struct MultiDbCatalog {
        current: DatabaseId,
        databases: Vec<DatabaseInfo>,
        tables: Vec<(DatabaseId, TableDef)>,
        triggers: Vec<TriggerDef>,
    }

    impl Catalog for MultiDbCatalog {
        fn table(&self, name: &str) -> Result<Option<&TableDef>> {
            if let Some(t) = self.table_in(DatabaseId::TEMPORARY, name)? {
                return Ok(Some(t));
            }
            self.table_in(self.current, name)
        }

        fn table_in(&self, database: DatabaseId, name: &str) -> Result<Option<&TableDef>> {
            Ok(self
                .tables
                .iter()
                .find(|(db, t)| *db == database && t.name.eq_ignore_ascii_case(name))
                .map(|(_, t)| t))
        }

        fn view(&self, _name: &str) -> Result<Option<&ViewDef>> {
            Ok(None)
        }

        fn view_in(&self, _database: DatabaseId, _name: &str) -> Result<Option<&ViewDef>> {
            Ok(None)
        }

        fn tables(&self) -> Result<Vec<&TableDef>> {
            self.tables_in(self.current)
        }

        fn tables_in(&self, database: DatabaseId) -> Result<Vec<&TableDef>> {
            Ok(self
                .tables
                .iter()
                .filter(|(db, _)| *db == database)
                .map(|(_, t)| t)
                .collect())
        }

        fn views(&self) -> Result<Vec<&ViewDef>> {
            Ok(Vec::new())
        }

        fn views_in(&self, _database: DatabaseId) -> Result<Vec<&ViewDef>> {
            Ok(Vec::new())
        }

        fn owner_db(&self, name: &str) -> Result<Option<DatabaseId>> {
            if self.table_in(DatabaseId::TEMPORARY, name)?.is_some() {
                return Ok(Some(DatabaseId::TEMPORARY));
            }
            if self.table_in(self.current, name)?.is_some() {
                return Ok(Some(self.current));
            }
            Ok(None)
        }

        fn db_of_schema(&self, name: &str) -> Result<Option<DatabaseId>> {
            Ok(self
                .databases
                .iter()
                .find(|d| d.name.eq_ignore_ascii_case(name))
                .map(|d| d.id))
        }

        fn databases(&self) -> &[DatabaseInfo] {
            &self.databases
        }

        fn current_database(&self) -> DatabaseId {
            self.current
        }

        fn database_name(&self, database: DatabaseId) -> Option<&str> {
            self.databases
                .iter()
                .find(|d| d.id == database)
                .map(|d| d.name.as_str())
        }

        fn triggers_on_table(&self, table_uuid: u128) -> Vec<&TriggerDef> {
            self.triggers
                .iter()
                .filter(|t| t.table_uuid == table_uuid)
                .collect()
        }
    }

    fn db_info(id: DatabaseId, name: &str) -> DatabaseInfo {
        DatabaseInfo {
            id,
            uuid: id.0,
            name: name.to_string(),
            metadata_path: String::new(),
            data_path: String::new(),
            temporary: false,
        }
    }

    fn int_table(name: &str, table_id: u128) -> TableDef {
        let storage = StorageBinding {
            table_id,
            ..Default::default()
        };
        TableDef {
            name: name.to_string(),
            columns: vec![ColumnDef::new("id", DataType::Int64)],
            checks: Vec::new(),
            constraints: Default::default(),
            storage,
        }
    }

    fn parse_trigger(sql: &str) -> CreateTrigger {
        let ast = parse(sql).expect("trigger SQL parses");
        let Statement::CreateTrigger(ct) = ast.statements.into_iter().next().unwrap() else {
            panic!("expected CreateTrigger");
        };
        *ct
    }

    #[test]
    fn persistent_trigger_resolves_unqualified_tables_in_owning_database() {
        let app_db = DatabaseId(2);
        let create = parse_trigger(
            "CREATE TRIGGER tr_audit AFTER INSERT ON orders FOR EACH ROW \
             BEGIN INSERT INTO audit VALUES (NEW.id); END",
        );
        let trig = TriggerDef::from_create_ast(&create, 100, app_db, 10, "orders".to_string());
        let catalog = MultiDbCatalog {
            current: DatabaseId::DEFAULT,
            databases: vec![
                db_info(DatabaseId::DEFAULT, "default"),
                db_info(app_db, "app"),
            ],
            tables: vec![
                (DatabaseId::DEFAULT, int_table("audit", 1)),
                (app_db, int_table("orders", 10)),
                (app_db, int_table("audit", 11)),
            ],
            triggers: vec![trig],
        };

        let ast = parse("INSERT INTO app.orders VALUES (42)").unwrap();
        let plan = QueryPlanner::new()
            .plan(&ast.statements[0], &catalog)
            .expect("cross-database insert with trigger must plan");
        assert_eq!(plan.triggers.len(), 1);
        match &plan.triggers[0].body[0] {
            CompiledTriggerAction::Dml(node) => match node.as_ref() {
                PlanNode::Insert(ins) => {
                    assert_eq!(
                        ins.db, app_db,
                        "trigger must write to app.audit, not default.audit"
                    );
                    assert_eq!(ins.table, "audit");
                }
                other => panic!("expected Insert node, got {other:?}"),
            },
            other => panic!("expected DML action, got {other:?}"),
        }
    }

    #[test]
    fn persistent_trigger_ignores_session_temporary_table_shadowing() {
        let create = parse_trigger(
            "CREATE TRIGGER tr_audit AFTER INSERT ON orders FOR EACH ROW \
             BEGIN INSERT INTO audit VALUES (NEW.id); END",
        );
        let trig = TriggerDef::from_create_ast(
            &create,
            101,
            DatabaseId::DEFAULT,
            10,
            "orders".to_string(),
        );
        let catalog = MultiDbCatalog {
            current: DatabaseId::DEFAULT,
            databases: vec![db_info(DatabaseId::DEFAULT, "default")],
            tables: vec![
                (DatabaseId::DEFAULT, int_table("orders", 10)),
                (DatabaseId::DEFAULT, int_table("audit", 11)),
                (DatabaseId::TEMPORARY, int_table("audit", 99)),
            ],
            triggers: vec![trig],
        };

        let ast = parse("INSERT INTO orders VALUES (42)").unwrap();
        let plan = QueryPlanner::new()
            .plan(&ast.statements[0], &catalog)
            .expect("insert with persistent trigger must plan");
        assert_eq!(plan.triggers.len(), 1);
        match &plan.triggers[0].body[0] {
            CompiledTriggerAction::Dml(node) => match node.as_ref() {
                PlanNode::Insert(ins) => {
                    assert_eq!(
                        ins.db,
                        DatabaseId::DEFAULT,
                        "persistent trigger must not be hijacked by TEMPORARY table `audit`"
                    );
                }
                other => panic!("expected Insert node, got {other:?}"),
            },
            other => panic!("expected DML action, got {other:?}"),
        }
    }

    #[test]
    fn validate_trigger_resolves_unqualified_tables_in_target_database() {
        let app_db = DatabaseId(2);
        let orders = int_table("orders", 10);
        let catalog = MultiDbCatalog {
            current: DatabaseId::DEFAULT,
            databases: vec![
                db_info(DatabaseId::DEFAULT, "default"),
                db_info(app_db, "app"),
            ],
            tables: vec![(app_db, orders.clone()), (app_db, int_table("audit", 11))],
            triggers: Vec::new(),
        };
        let create = parse_trigger(
            "CREATE TRIGGER tr_audit AFTER INSERT ON app.orders FOR EACH ROW \
             BEGIN INSERT INTO audit VALUES (NEW.id); END",
        );
        let registry = FunctionRegistry::builtins();
        let mut ctx = PlanCtx::new(&registry, &catalog);
        validate_trigger(&mut ctx, app_db, &orders, &create)
            .expect("trigger validation must resolve unqualified tables in target database");
    }
}
