/*!
 * Row-addressed DML execution cursors: `UPDATE`, `DELETE`, and `MERGE`, supporting
 * `WITH`, `FROM`/`USING`, `CHECK` enforcement, generated-column recomputation,
 * memory-bounded deduplication, and `RETURNING` result streaming.
 */

use std::collections::{HashSet, VecDeque};

use coordinator_catalog::Catalog;
use coordinator_expr::eval;
use coordinator_plan::{DeletePlan, MergeActionPlan, MergePlan, Plan, ReturningPlan, UpdatePlan};
use coordinator_sql::MergeMatchKind;
use coordinator_storage::{RowLocator, RowUpdate, StorageSet};
use coordinator_types::{Error, ErrorCode, Result, Row, Value, truth, value_bytes};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{Reservation, row_bytes};
use crate::ops::constraints::{check_nested_sizes, enforce_checks, enforce_rls_check};
use crate::ops::generated::RowFills;
use crate::ops::insert::recompute_generated_fills;
use crate::ops::trigger::{
    BeforeRowOutcome, run_after_row_triggers, run_before_row_triggers, run_statement_triggers,
};
use crate::row::resolve_base_table;
use crate::runner::build_cursor;
use crate::runtime::Runtime;

/**
 * Unpack a packed `UInt128` [`RowLocator`] from an execution row cell.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` if the cell is not a `Value::UInt128`.
 */
pub(crate) fn unpack_locator(val: &Value) -> Result<RowLocator> {
    match val.as_u128() {
        Some(packed) => Ok(RowLocator::from_u128(packed)),
        None => Err(Error::internal(format!(
            "expected UInt128 row locator, got {val:?}"
        ))),
    }
}

/**
 * Evaluate a `RETURNING` projection against `row`.
 */
pub(crate) fn eval_returning(
    returning: &ReturningPlan,
    row: &[Value],
    env: Env<'_>,
    rt: &mut Runtime,
) -> Result<Row> {
    let mut ctx = EvalCtx {
        rt,
        env,
        outer: row,
    };
    let mut out = Vec::with_capacity(returning.exprs.len());
    for expr in &returning.exprs {
        out.push(eval(expr, row, &mut ctx)?);
    }
    Ok(out)
}

/** Build a row-addressed `UPDATE` cursor. */
pub(crate) fn update<'e>(
    node: &'e UpdatePlan,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(UpdateCursor {
        node,
        catalog,
        storage,
        plan,
        outer,
        executed: false,
        returning: VecDeque::new(),
        _held: None,
    }))
}

/** Build a row-addressed `DELETE` cursor. */
pub(crate) fn delete<'e>(
    node: &'e DeletePlan,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(DeleteCursor {
        node,
        catalog,
        storage,
        plan,
        outer,
        executed: false,
        returning: VecDeque::new(),
        _held: None,
    }))
}

/** Build a `MERGE INTO` cursor. */
pub(crate) fn merge<'e>(
    node: &'e MergePlan,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(MergeCursor {
        node,
        catalog,
        storage,
        plan,
        outer,
        executed: false,
        returning: VecDeque::new(),
        _held: None,
    }))
}

struct UpdateCursor<'e> {
    node: &'e UpdatePlan,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
    executed: bool,
    returning: VecDeque<Row>,
    _held: Option<Reservation>,
}

impl RowCursor for UpdateCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.executed {
            self.executed = true;
            self.run(rt)?;
        }
        Ok(self.returning.pop_front())
    }
}

impl UpdateCursor<'_> {
    fn run(&mut self, rt: &mut Runtime) -> Result<()> {
        let node = self.node;
        let def = resolve_base_table(self.catalog, node.db, &node.table)?;
        if node.column_count != def.columns.len() {
            return Err(Error::internal(
                "UPDATE column count differs from its table",
            ));
        }
        let n = node.column_count;
        let base = node.target_base;
        if !node.triggers.before_statement.is_empty() {
            run_statement_triggers(
                &node.triggers.before_statement,
                self.catalog,
                self.storage.reborrow(),
                self.plan,
                rt,
            )?;
            self.storage.stage_substatement()?;
            rt.invalidate_read_caches();
        }
        // Open target as writable FIRST so the scan reuses the exact same handle and snapshot.
        let _ = self.storage.writable(self.catalog, node.db, def)?;
        let view = self.storage.view();
        let own = view.one(node.db)?;
        let profiler = rt.profiler().cloned();
        let env = Env::new(self.catalog, own, self.plan).with_profiler(profiler.as_ref());
        let read_env = Env {
            storage: view,
            ..env
        };
        let mut input = build_cursor(&node.input, read_env, self.outer)?;
        let mut derived = RowFills::new(&node.derived, n);
        let mut seen: HashSet<RowLocator> = HashSet::new();
        let mut updates: Vec<RowUpdate> = Vec::new();
        let mut after_rows: Vec<(Row, Row)> = Vec::new();
        let has_before_row = !node.triggers.before_row.is_empty();
        let has_after_row = !node.triggers.after_row.is_empty();
        let has_after_stmt = !node.triggers.after_statement.is_empty();
        let mut held = Reservation::batched(rt.memory());

        while let Some(mut row) = input.next_row(rt)? {
            rt.check_deadline()?;
            let loc = unpack_locator(&row[node.locator_col])?;
            if !seen.insert(loc) {
                continue;
            }
            held.grow(std::mem::size_of::<RowLocator>() as u64)?;

            // Evaluate all SET expressions against the pre-update row (supports column swaps).
            let mut new_vals = Vec::with_capacity(node.assignments.len());
            {
                let mut ctx = EvalCtx {
                    rt,
                    env: read_env,
                    outer: &row,
                };
                for &(col_idx, ref expr) in &node.assignments {
                    let val = eval(expr, &row, &mut ctx)?;
                    new_vals.push((col_idx, val));
                }
            }

            let old_row: Row = row[base..base + n].to_vec();
            let mut target_row: Row = old_row.clone();
            for (col_idx, val) in new_vals {
                target_row[col_idx] = val;
            }
            if !node.derived.is_empty() {
                derived.compute(&mut target_row, env, rt)?;
            }
            if has_before_row {
                match run_before_row_triggers(
                    &node.triggers.before_row,
                    Some(&old_row),
                    Some(&mut target_row),
                    n,
                    self.catalog,
                    self.storage.reborrow(),
                    self.plan,
                    rt,
                )? {
                    BeforeRowOutcome::Skip => continue,
                    BeforeRowOutcome::Proceed { modified } => {
                        if modified && !node.derived.is_empty() {
                            derived.compute(&mut target_row, env, rt)?;
                        }
                    }
                }
            }
            check_nested_sizes(&node.nested, &target_row)?;
            if !node.checks.is_empty() || node.rls_check.is_some() {
                let mut ctx = EvalCtx {
                    rt,
                    env,
                    outer: &target_row,
                };
                enforce_checks(&node.checks, &target_row, &mut ctx)?;
                enforce_rls_check(node.rls_check.as_ref(), &target_row, &mut ctx)?;
            }

            let written_bytes = target_row.iter().map(value_bytes).sum::<usize>() as u64;
            if let Some(process) = rt.query_status() {
                process.add_written(1, written_bytes);
            }

            if let Some(ret) = &node.returning {
                row[base..base + n].clone_from_slice(&target_row);
                let out_row = eval_returning(ret, &row, read_env, rt)?;
                held.grow(row_bytes(&out_row))?;
                self.returning.push_back(out_row);
            }
            if has_after_row {
                held.grow(row_bytes(&old_row) + row_bytes(&target_row))?;
                after_rows.push((old_row, target_row.clone()));
            }

            held.grow(row_bytes(&target_row))?;
            updates.push(RowUpdate {
                locator: loc,
                updated_columns: node.updated_columns.clone(),
                new_row: target_row,
            });
        }

        if !updates.is_empty() {
            let table = self.storage.writable(self.catalog, node.db, def)?;
            table.stage_row_updates(self.storage.view().read(node.db)?, &updates)?;
        }
        if has_after_row || has_after_stmt {
            self.storage.stage_substatement()?;
            rt.invalidate_read_caches();
            for (old_row, new_row) in &after_rows {
                run_after_row_triggers(
                    &node.triggers.after_row,
                    Some(old_row),
                    Some(new_row),
                    n,
                    self.catalog,
                    self.storage.reborrow(),
                    self.plan,
                    rt,
                )?;
            }
            run_statement_triggers(
                &node.triggers.after_statement,
                self.catalog,
                self.storage.reborrow(),
                self.plan,
                rt,
            )?;
        }
        self._held = Some(held);
        Ok(())
    }
}

struct DeleteCursor<'e> {
    node: &'e DeletePlan,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
    executed: bool,
    returning: VecDeque<Row>,
    _held: Option<Reservation>,
}

impl RowCursor for DeleteCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.executed {
            self.executed = true;
            self.run(rt)?;
        }
        Ok(self.returning.pop_front())
    }
}

impl DeleteCursor<'_> {
    fn run(&mut self, rt: &mut Runtime) -> Result<()> {
        let node = self.node;
        let def = resolve_base_table(self.catalog, node.db, &node.table)?;
        let n = node.column_count;
        let base = node.target_base;
        if !node.triggers.before_statement.is_empty() {
            run_statement_triggers(
                &node.triggers.before_statement,
                self.catalog,
                self.storage.reborrow(),
                self.plan,
                rt,
            )?;
            self.storage.stage_substatement()?;
            rt.invalidate_read_caches();
        }
        let _ = self.storage.writable(self.catalog, node.db, def)?;
        let view = self.storage.view();
        let own = view.one(node.db)?;
        let profiler = rt.profiler().cloned();
        let env = Env::new(self.catalog, own, self.plan).with_profiler(profiler.as_ref());
        let read_env = Env {
            storage: view,
            ..env
        };
        let mut input = build_cursor(&node.input, read_env, self.outer)?;
        let mut seen: HashSet<RowLocator> = HashSet::new();
        let mut deletes: Vec<RowLocator> = Vec::new();
        let mut after_rows: Vec<Row> = Vec::new();
        let has_before_row = !node.triggers.before_row.is_empty();
        let has_after_row = !node.triggers.after_row.is_empty();
        let has_after_stmt = !node.triggers.after_statement.is_empty();
        let mut held = Reservation::batched(rt.memory());

        while let Some(row) = input.next_row(rt)? {
            rt.check_deadline()?;
            let loc = unpack_locator(&row[node.locator_col])?;
            if !seen.insert(loc) {
                continue;
            }
            held.grow((std::mem::size_of::<RowLocator>() * 2) as u64)?;
            let old_row = &row[base..base + n];
            if has_before_row
                && matches!(
                    run_before_row_triggers(
                        &node.triggers.before_row,
                        Some(old_row),
                        None,
                        n,
                        self.catalog,
                        self.storage.reborrow(),
                        self.plan,
                        rt,
                    )?,
                    BeforeRowOutcome::Skip
                )
            {
                continue;
            }
            deletes.push(loc);
            if has_after_row {
                let cloned = old_row.to_vec();
                held.grow(row_bytes(&cloned))?;
                after_rows.push(cloned);
            }

            if let Some(ret) = &node.returning {
                let out_row = eval_returning(ret, &row, read_env, rt)?;
                held.grow(row_bytes(&out_row))?;
                self.returning.push_back(out_row);
            }
        }

        if !deletes.is_empty() {
            let table = self.storage.writable(self.catalog, node.db, def)?;
            table.stage_row_deletes(self.storage.view().read(node.db)?, &deletes)?;
        }
        if has_after_row || has_after_stmt {
            self.storage.stage_substatement()?;
            rt.invalidate_read_caches();
            for old_row in &after_rows {
                run_after_row_triggers(
                    &node.triggers.after_row,
                    Some(old_row),
                    None,
                    n,
                    self.catalog,
                    self.storage.reborrow(),
                    self.plan,
                    rt,
                )?;
            }
            run_statement_triggers(
                &node.triggers.after_statement,
                self.catalog,
                self.storage.reborrow(),
                self.plan,
                rt,
            )?;
        }
        self._held = Some(held);
        Ok(())
    }
}

struct MergeCursor<'e> {
    node: &'e MergePlan,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
    executed: bool,
    returning: VecDeque<Row>,
    _held: Option<Reservation>,
}

impl RowCursor for MergeCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.executed {
            self.executed = true;
            self.run(rt)?;
        }
        Ok(self.returning.pop_front())
    }
}

impl MergeCursor<'_> {
    fn run(&mut self, rt: &mut Runtime) -> Result<()> {
        let node = self.node;
        let def = resolve_base_table(self.catalog, node.db, &node.table)?;
        if node.column_count != def.columns.len() {
            return Err(Error::internal("MERGE column count differs from its table"));
        }
        let n = node.column_count;
        let base = node.target_base;
        let has_before_stmt = !node.insert_triggers.before_statement.is_empty()
            || !node.update_triggers.before_statement.is_empty()
            || !node.delete_triggers.before_statement.is_empty();
        if has_before_stmt {
            let before_stmt = crate::ops::trigger::merge_statement_triggers(
                self.plan,
                &[
                    &node.insert_triggers.before_statement,
                    &node.update_triggers.before_statement,
                    &node.delete_triggers.before_statement,
                ],
            );
            run_statement_triggers(
                &before_stmt,
                self.catalog,
                self.storage.reborrow(),
                self.plan,
                rt,
            )?;
            self.storage.stage_substatement()?;
            rt.invalidate_read_caches();
        }
        // Open target as writable FIRST so the join's target scan shares the same snapshot.
        let _ = self.storage.writable(self.catalog, node.db, def)?;
        let view = self.storage.view();
        let own = view.one(node.db)?;
        let profiler = rt.profiler().cloned();
        let env = Env::new(self.catalog, own, self.plan).with_profiler(profiler.as_ref());
        let read_env = Env {
            storage: view,
            ..env
        };
        let mut input = build_cursor(&node.input, read_env, self.outer)?;

        enum AfterMergeEvent<'a> {
            Delete(Row),
            Update {
                old: Row,
                new: Row,
                triggers: &'a [usize],
            },
            Insert(Row),
        }
        let mut after_events: Vec<AfterMergeEvent<'_>> = Vec::new();
        let mut touched_locators: HashSet<RowLocator> = HashSet::new();
        let mut deletes: Vec<RowLocator> = Vec::new();
        let mut updates: Vec<RowUpdate> = Vec::new();
        let mut inserts: Vec<Row> = Vec::new();
        let mut held = Reservation::batched(rt.memory());

        while let Some(mut row) = input.next_row(rt)? {
            rt.check_deadline()?;
            let has_target = !row[node.locator_col].is_null();
            let has_source = !row[node.source_marker_col].is_null();
            let match_kind = match (has_target, has_source) {
                (true, true) => MergeMatchKind::Matched,
                (false, true) => MergeMatchKind::NotMatchedByTarget,
                (true, false) => MergeMatchKind::NotMatchedBySource,
                (false, false) => continue,
            };

            let mut selected_clause = None;
            for clause in &node.clauses {
                if clause.match_kind != match_kind {
                    continue;
                }
                if let Some(cond) = &clause.condition {
                    let mut ctx = EvalCtx {
                        rt,
                        env: read_env,
                        outer: &row,
                    };
                    let val = eval(cond, &row, &mut ctx)?;
                    if truth(&val) != Some(true) {
                        continue;
                    }
                }
                selected_clause = Some(clause);
                break;
            }

            let Some(clause) = selected_clause else {
                continue;
            };

            match &clause.action {
                MergeActionPlan::DoNothing => {}
                MergeActionPlan::Delete => {
                    let loc = unpack_locator(&row[node.locator_col])?;
                    if !touched_locators.insert(loc) {
                        return Err(Error::new(
                            ErrorCode::IncorrectData,
                            "MERGE command cannot affect the same target row a second time",
                        ));
                    }
                    let old_row = &row[base..base + n];
                    if node.rls_delete_using.is_some() {
                        let mut ctx = EvalCtx {
                            rt,
                            env,
                            outer: old_row,
                        };
                        enforce_rls_check(node.rls_delete_using.as_ref(), old_row, &mut ctx)?;
                    }
                    if !node.delete_triggers.before_row.is_empty()
                        && matches!(
                            run_before_row_triggers(
                                &node.delete_triggers.before_row,
                                Some(old_row),
                                None,
                                n,
                                self.catalog,
                                self.storage.reborrow(),
                                self.plan,
                                rt,
                            )?,
                            BeforeRowOutcome::Skip
                        )
                    {
                        continue;
                    }
                    held.grow((std::mem::size_of::<RowLocator>() * 2) as u64)?;
                    deletes.push(loc);
                    if !node.delete_triggers.after_row.is_empty() {
                        let cloned = old_row.to_vec();
                        held.grow(row_bytes(&cloned))?;
                        after_events.push(AfterMergeEvent::Delete(cloned));
                    }

                    if let Some(ret) = &node.returning {
                        let out_row = eval_returning(ret, &row, read_env, rt)?;
                        held.grow(row_bytes(&out_row))?;
                        self.returning.push_back(out_row);
                    }
                }
                MergeActionPlan::Update {
                    assignments,
                    updated_columns,
                    derived,
                    triggers,
                } => {
                    let loc = unpack_locator(&row[node.locator_col])?;
                    if !touched_locators.insert(loc) {
                        return Err(Error::new(
                            ErrorCode::IncorrectData,
                            "MERGE command cannot affect the same target row a second time",
                        ));
                    }
                    let mut new_vals = Vec::with_capacity(assignments.len());
                    {
                        let mut ctx = EvalCtx {
                            rt,
                            env: read_env,
                            outer: &row,
                        };
                        for &(col_idx, ref expr) in assignments {
                            new_vals.push((col_idx, eval(expr, &row, &mut ctx)?));
                        }
                    }
                    let old_row: Row = row[base..base + n].to_vec();
                    if node.rls_update_using.is_some() {
                        let mut ctx = EvalCtx {
                            rt,
                            env,
                            outer: &old_row,
                        };
                        enforce_rls_check(node.rls_update_using.as_ref(), &old_row, &mut ctx)?;
                    }
                    let mut target_row: Row = old_row.clone();
                    for (col_idx, val) in new_vals {
                        target_row[col_idx] = val;
                    }
                    if !derived.is_empty() {
                        let mut fills = RowFills::new(derived, n);
                        fills.compute(&mut target_row, env, rt)?;
                    }
                    if !triggers.before_row.is_empty() {
                        match run_before_row_triggers(
                            &triggers.before_row,
                            Some(&old_row),
                            Some(&mut target_row),
                            n,
                            self.catalog,
                            self.storage.reborrow(),
                            self.plan,
                            rt,
                        )? {
                            BeforeRowOutcome::Skip => continue,
                            BeforeRowOutcome::Proceed { modified } => {
                                if modified && !derived.is_empty() {
                                    let mut fills = RowFills::new(derived, n);
                                    fills.compute(&mut target_row, env, rt)?;
                                }
                            }
                        }
                    }
                    check_nested_sizes(&node.nested, &target_row)?;
                    if !node.checks.is_empty() || node.rls_update_check.is_some() {
                        let mut ctx = EvalCtx {
                            rt,
                            env,
                            outer: &target_row,
                        };
                        enforce_checks(&node.checks, &target_row, &mut ctx)?;
                        enforce_rls_check(node.rls_update_check.as_ref(), &target_row, &mut ctx)?;
                    }
                    let written_bytes = target_row.iter().map(value_bytes).sum::<usize>() as u64;
                    if let Some(process) = rt.query_status() {
                        process.add_written(1, written_bytes);
                    }
                    if let Some(ret) = &node.returning {
                        row[base..base + n].clone_from_slice(&target_row);
                        let out_row = eval_returning(ret, &row, read_env, rt)?;
                        held.grow(row_bytes(&out_row))?;
                        self.returning.push_back(out_row);
                    }
                    if !triggers.after_row.is_empty() {
                        held.grow(row_bytes(&old_row) + row_bytes(&target_row))?;
                        after_events.push(AfterMergeEvent::Update {
                            old: old_row,
                            new: target_row.clone(),
                            triggers: &triggers.after_row,
                        });
                    }
                    held.grow(row_bytes(&target_row) + std::mem::size_of::<RowLocator>() as u64)?;
                    updates.push(RowUpdate {
                        locator: loc,
                        updated_columns: updated_columns.clone(),
                        new_row: target_row,
                    });
                }
                MergeActionPlan::Insert {
                    columns,
                    values,
                    nested_fills,
                    fills,
                } => {
                    let mut eval_vals = Vec::with_capacity(values.len());
                    {
                        let mut ctx = EvalCtx {
                            rt,
                            env: read_env,
                            outer: &row,
                        };
                        for expr in values {
                            eval_vals.push(eval(expr, &row, &mut ctx)?);
                        }
                    }
                    let mut logical = vec![Value::Null; n];
                    match columns {
                        Some(map) => {
                            for (k, &target_col) in map.iter().enumerate() {
                                logical[target_col] = eval_vals[k].clone();
                            }
                        }
                        None => {
                            for (k, slot) in logical.iter_mut().enumerate() {
                                *slot = eval_vals[k].clone();
                            }
                        }
                    }
                    for fill in nested_fills {
                        let len = match logical.get(fill.like) {
                            Some(Value::Array(items)) => items.len(),
                            _ => 0,
                        };
                        logical[fill.column] =
                            Value::Array(vec![fill.element.clone(); len].into_boxed_slice());
                    }
                    if !fills.is_empty() {
                        let mut row_fills = RowFills::new(fills, n);
                        row_fills.compute(&mut logical, env, rt)?;
                    }
                    if !node.insert_triggers.before_row.is_empty() {
                        match run_before_row_triggers(
                            &node.insert_triggers.before_row,
                            None,
                            Some(&mut logical),
                            n,
                            self.catalog,
                            self.storage.reborrow(),
                            self.plan,
                            rt,
                        )? {
                            BeforeRowOutcome::Skip => continue,
                            BeforeRowOutcome::Proceed { modified } => {
                                if modified {
                                    recompute_generated_fills(def, fills, &mut logical, env, rt)?;
                                }
                            }
                        }
                    }
                    check_nested_sizes(&node.nested, &logical)?;
                    if !node.checks.is_empty() || node.rls_insert_check.is_some() {
                        let mut ctx = EvalCtx {
                            rt,
                            env,
                            outer: &logical,
                        };
                        enforce_checks(&node.checks, &logical, &mut ctx)?;
                        enforce_rls_check(node.rls_insert_check.as_ref(), &logical, &mut ctx)?;
                    }
                    let written_bytes = logical.iter().map(value_bytes).sum::<usize>() as u64;
                    if let Some(process) = rt.query_status() {
                        process.add_written(1, written_bytes);
                    }
                    if let Some(ret) = &node.returning {
                        row[base..base + n].clone_from_slice(&logical);
                        let out_row = eval_returning(ret, &row, read_env, rt)?;
                        held.grow(row_bytes(&out_row))?;
                        self.returning.push_back(out_row);
                    }
                    if !node.insert_triggers.after_row.is_empty() {
                        held.grow(row_bytes(&logical))?;
                        after_events.push(AfterMergeEvent::Insert(logical.clone()));
                    }
                    held.grow(row_bytes(&logical))?;
                    inserts.push(logical);
                }
            }
        }

        let table = self.storage.writable(self.catalog, node.db, def)?;
        let read_ctx = self.storage.view().read(node.db)?;
        if !deletes.is_empty() {
            table.stage_row_deletes(read_ctx, &deletes)?;
        }
        if !updates.is_empty() {
            table.stage_row_updates(read_ctx, &updates)?;
        }
        let capture_mvs = node.capture_batch_id.is_some() && !node.mv_plans.is_empty();
        let mut captured_rows: Vec<Row> = Vec::new();
        for row in inserts {
            if capture_mvs {
                held.grow(row_bytes(&row))?;
                captured_rows.push(row.clone());
            }
            table.append(read_ctx, row)?;
        }
        if let Some(batch_id) = node.capture_batch_id
            && !node.mv_plans.is_empty()
            && !captured_rows.is_empty()
        {
            let types: Vec<coordinator_types::DataType> =
                def.columns.iter().map(|c| c.data_type.clone()).collect();
            super::insert::run_mv_plans(
                &node.mv_plans,
                batch_id,
                captured_rows,
                &types,
                self.catalog,
                self.storage,
                self.plan,
                rt,
            )?;
        }
        let has_after_stmt = !node.insert_triggers.after_statement.is_empty()
            || !node.update_triggers.after_statement.is_empty()
            || !node.delete_triggers.after_statement.is_empty();
        if !after_events.is_empty() || has_after_stmt {
            self.storage.stage_substatement()?;
            rt.invalidate_read_caches();
            for event in &after_events {
                match event {
                    AfterMergeEvent::Delete(old) => run_after_row_triggers(
                        &node.delete_triggers.after_row,
                        Some(old),
                        None,
                        n,
                        self.catalog,
                        self.storage.reborrow(),
                        self.plan,
                        rt,
                    )?,
                    AfterMergeEvent::Update { old, new, triggers } => run_after_row_triggers(
                        triggers,
                        Some(old),
                        Some(new),
                        n,
                        self.catalog,
                        self.storage.reborrow(),
                        self.plan,
                        rt,
                    )?,
                    AfterMergeEvent::Insert(row) => run_after_row_triggers(
                        &node.insert_triggers.after_row,
                        None,
                        Some(row),
                        n,
                        self.catalog,
                        self.storage.reborrow(),
                        self.plan,
                        rt,
                    )?,
                }
            }
            let after_stmt = crate::ops::trigger::merge_statement_triggers(
                self.plan,
                &[
                    &node.insert_triggers.after_statement,
                    &node.update_triggers.after_statement,
                    &node.delete_triggers.after_statement,
                ],
            );
            run_statement_triggers(
                &after_stmt,
                self.catalog,
                self.storage.reborrow(),
                self.plan,
                rt,
            )?;
        }
        self._held = Some(held);
        Ok(())
    }
}
