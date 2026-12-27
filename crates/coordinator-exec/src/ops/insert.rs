/*!
 * Streaming INSERT and upsert (`ON CONFLICT` / `REPLACE INTO` / `RETURNING`) over
 * append-only and row-addressed table engines.
 */

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::eval;
use coordinator_plan::{
    ConflictActionPlan, ConflictMode, ConflictPlan, Insert, MaterializedViewPlan, Plan, PlanNode,
};
use coordinator_storage::{
    RowLocator, RowUpdate, ScanRequest, StorageSet, StorageTable, StorageView,
};
use coordinator_types::{
    Collation, DataType, DatabaseId, Error, ErrorCode, Result, Row, Value, truth, value_bytes,
};

use crate::RowCursor;
use crate::context::EvalCtx;
use crate::env::Env;
use crate::keys::{CellKey, join_key};
use crate::memory::{Reservation, row_bytes};
use crate::ops::constraints::{check_nested_sizes, enforce_checks, enforce_rls_check};
use crate::ops::dml::{eval_returning, unpack_locator};
use crate::ops::generated::{GeneratedRead, RowFills};
use crate::ops::trigger::{
    BeforeRowOutcome, run_after_row_triggers, run_before_row_triggers, run_statement_triggers,
};
use crate::row::resolve_base_table;
use crate::runner::build_cursor;
use crate::runtime::Runtime;

/**
 * Build an INSERT cursor.
 *
 * Without `ON CONFLICT`/`REPLACE`, rows stream directly into `StorageTable::append` and
 * optional `RETURNING` rows emit one-by-one. With `ON CONFLICT` or `REPLACE`, conflicts
 * are resolved against both the pinned snapshot and earlier rows in the same batch before
 * staging deletes, updates, and inserts atomically.
 *
 * # Errors
 *
 * Errors from resolving, evaluating, checking, conflict resolution, or writing rows occur
 * during cursor pulls.
 */
pub(crate) fn insert<'e>(
    node: &'e Insert,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(InsertCursor {
        node,
        catalog,
        storage,
        plan,
        outer,
        built: false,
        returning: VecDeque::new(),
        _held: None,
    }))
}

/** An INSERT keeps its source snapshot until the engine finishes its current statement. */
struct InsertCursor<'e> {
    node: &'e Insert,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
    built: bool,
    returning: VecDeque<Row>,
    _held: Option<Reservation>,
}

impl RowCursor for InsertCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.built {
            self.built = true;
            if let Some(conflict) = &self.node.on_conflict {
                self.run_with_conflict(conflict, rt)?;
            } else {
                self.run_plain(rt)?;
            }
        }
        Ok(self.returning.pop_front())
    }
}

/** Where a pending conflict match lives: an existing snapshot row or an earlier batch row. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ConflictHit {
    Snapshot(RowLocator),
    Batch(usize),
}

impl InsertCursor<'_> {
    fn run_plain(&mut self, rt: &mut Runtime) -> Result<()> {
        let node = self.node;
        let def = resolve_base_table(self.catalog, node.db, &node.table)?;
        if node.column_count != def.columns.len() {
            return Err(Error::internal(
                "INSERT column count differs from its table",
            ));
        }
        let n = node.column_count;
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
        let table = self.storage.writable(self.catalog, node.db, def)?;
        let view = self.storage.view();
        let own = view.one(node.db)?;
        let profiler = rt.profiler().cloned();
        let env = Env::new(self.catalog, own, self.plan).with_profiler(profiler.as_ref());
        let read_env = Env {
            storage: view,
            ..env
        };
        let mut source = build_cursor(&node.source, read_env, self.outer)?;
        let mut fills = RowFills::new(&node.fills, n);
        let has_before_row = !node.triggers.before_row.is_empty();
        let has_after_row = !node.triggers.after_row.is_empty();
        let has_after_stmt = !node.triggers.after_statement.is_empty();
        let capture_mvs = node.capture_batch_id.is_some() && !node.mv_plans.is_empty();
        let mut held = (node.returning.is_some() || capture_mvs || has_before_row || has_after_row)
            .then(|| Reservation::batched(rt.memory()));
        let mut captured_rows: Vec<Row> = Vec::new();
        let mut after_rows: Vec<Row> = Vec::new();
        let mut buffered_appends: Vec<Row> = Vec::new();

        while let Some(row) = source.next_row(rt)? {
            rt.check_deadline()?;
            let mut logical = prepare_insert_row(node, &row, n, &mut fills, env, rt)?;
            if has_before_row {
                match run_before_row_triggers(
                    &node.triggers.before_row,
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
                            recompute_generated_fills(def, &node.fills, &mut logical, env, rt)?;
                        }
                    }
                }
            }
            validate_insert_constraints(node, &logical, env, rt)?;
            let bytes = logical.iter().map(value_bytes).sum::<usize>() as u64;
            if let Some(ret) = &node.returning {
                let out_row = eval_returning(ret, &logical, read_env, rt)?;
                if let Some(res) = held.as_mut() {
                    res.grow(row_bytes(&out_row))?;
                }
                self.returning.push_back(out_row);
            }
            if capture_mvs {
                if let Some(res) = held.as_mut() {
                    res.grow(row_bytes(&logical))?;
                }
                captured_rows.push(logical.clone());
            }
            if has_after_row {
                if let Some(res) = held.as_mut() {
                    res.grow(row_bytes(&logical))?;
                }
                after_rows.push(logical.clone());
            }
            if has_before_row {
                if let Some(res) = held.as_mut() {
                    res.grow(row_bytes(&logical))?;
                }
                buffered_appends.push(logical);
            } else {
                table.append(view.read(node.db)?, logical)?;
            }
            if let Some(process) = rt.query_status() {
                process.add_written(1, bytes);
            }
        }
        if !buffered_appends.is_empty() {
            let table = self.storage.writable(self.catalog, node.db, def)?;
            let read_ctx = self.storage.view().read(node.db)?;
            for logical in buffered_appends {
                table.append(read_ctx, logical)?;
            }
        }
        if let Some(batch_id) = node.capture_batch_id
            && !node.mv_plans.is_empty()
            && !captured_rows.is_empty()
        {
            let types: Vec<DataType> = def.columns.iter().map(|c| c.data_type.clone()).collect();
            run_mv_plans(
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
        if has_after_row || has_after_stmt {
            self.storage.stage_substatement()?;
            rt.invalidate_read_caches();
            for row in &after_rows {
                run_after_row_triggers(
                    &node.triggers.after_row,
                    None,
                    Some(row),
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
        self._held = held;
        Ok(())
    }

    fn run_with_conflict(&mut self, conflict: &ConflictPlan, rt: &mut Runtime) -> Result<()> {
        let node = self.node;
        let def = resolve_base_table(self.catalog, node.db, &node.table)?;
        if node.column_count != def.columns.len() {
            return Err(Error::internal(
                "INSERT column count differs from its table",
            ));
        }
        let n = node.column_count;
        let has_before_stmt = !node.triggers.before_statement.is_empty()
            || !node.conflict_update_triggers.before_statement.is_empty()
            || !node.conflict_delete_triggers.before_statement.is_empty();
        if has_before_stmt {
            let before_stmt = crate::ops::trigger::merge_statement_triggers(
                self.plan,
                &[
                    &node.triggers.before_statement,
                    &node.conflict_update_triggers.before_statement,
                    &node.conflict_delete_triggers.before_statement,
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
        let table = self.storage.writable(self.catalog, node.db, def)?;
        let view = self.storage.view();
        let own = view.one(node.db)?;
        let profiler = rt.profiler().cloned();
        let env = Env::new(self.catalog, own, self.plan).with_profiler(profiler.as_ref());
        let read_env = Env {
            storage: view,
            ..env
        };
        let read_ctx = view.read(node.db)?;

        let mut held = Reservation::batched(rt.memory());

        // Prepare key groups (one per UNIQUE constraint for MemoryStore, or single group for SnapshotHash).
        let (key_groups, key_collations_groups): (Vec<&[usize]>, Vec<&[Collation]>) =
            match &conflict.mode {
                ConflictMode::UniqueProbe { groups, collations } => (
                    groups.iter().map(Vec::as_slice).collect(),
                    collations.iter().map(Vec::as_slice).collect(),
                ),
                ConflictMode::SnapshotHash {
                    key_columns,
                    key_collations,
                    ..
                } => (
                    vec![key_columns.as_slice()],
                    vec![key_collations.as_slice()],
                ),
            };

        // For SnapshotHash (`ColumnStore`), build an in-memory key -> [(RowLocator, Row)] map
        // over the pinned snapshot once.
        let mut snapshot_hash: HashMap<Vec<CellKey>, Vec<(RowLocator, Row)>> = HashMap::new();
        if let ConflictMode::SnapshotHash {
            key_columns,
            key_collations,
            ..
        } = &conflict.mode
        {
            let generated =
                GeneratedRead::new(self.plan.generated_programs(node.db, &node.table), None, n);
            let req = ScanRequest {
                columns: None,
                include_row_locator: true,
                ..ScanRequest::default()
            };
            let mut scan = table.scan(read_ctx, &req)?;
            while let Some(mut raw_row) = scan.next_row()? {
                rt.check_deadline()?;
                let loc = unpack_locator(&raw_row[n])?;
                raw_row.truncate(n);
                if !generated.is_empty() {
                    generated.compute(&mut raw_row, env, rt)?;
                }
                if let Some(key) = extract_key(&raw_row, key_columns, key_collations) {
                    held.grow(row_bytes(&raw_row) + 64)?;
                    snapshot_hash.entry(key).or_default().push((loc, raw_row));
                }
            }
        }

        // Intra-batch state so duplicates within one statement resolve deterministically.
        let mut pending_inserts: Vec<Option<Row>> = Vec::new();
        let mut batch_keys: Vec<HashMap<Vec<CellKey>, usize>> =
            vec![HashMap::new(); key_groups.len()];
        let mut updated_keys: Vec<HashMap<Vec<CellKey>, RowLocator>> =
            vec![HashMap::new(); key_groups.len()];
        let mut pending_deletes: HashSet<RowLocator> = HashSet::new();
        let mut pending_updates: HashMap<RowLocator, RowUpdate> = HashMap::new();
        let mut return_targets: Vec<ConflictHit> = Vec::new();

        enum AfterConflictEvent {
            Insert(Row),
            Update { old: Row, new: Row },
            Delete(Row),
        }
        let mut after_events: Vec<AfterConflictEvent> = Vec::new();
        let has_after_insert = !node.triggers.after_row.is_empty();
        let has_after_update = !node.conflict_update_triggers.after_row.is_empty();
        let has_after_delete = !node.conflict_delete_triggers.after_row.is_empty();
        let has_after_stmt = !node.triggers.after_statement.is_empty()
            || !node.conflict_update_triggers.after_statement.is_empty()
            || !node.conflict_delete_triggers.after_statement.is_empty();

        let mut source = build_cursor(&node.source, read_env, self.outer)?;
        let mut fills = RowFills::new(&node.fills, n);

        while let Some(row) = source.next_row(rt)? {
            rt.check_deadline()?;
            let clean = clean_source_row(&row, node.source_width)?;
            let mut excluded = map_row(node, clean, n)?;
            if !node.fills.is_empty() {
                fills.compute(&mut excluded, env, rt)?;
            }
            if !node.triggers.before_row.is_empty() {
                match run_before_row_triggers(
                    &node.triggers.before_row,
                    None,
                    Some(&mut excluded),
                    n,
                    self.catalog,
                    self.storage.reborrow(),
                    self.plan,
                    rt,
                )? {
                    BeforeRowOutcome::Skip => continue,
                    BeforeRowOutcome::Proceed { modified } => {
                        if modified {
                            recompute_generated_fills(def, &node.fills, &mut excluded, env, rt)?;
                        }
                    }
                }
            }

            // Enforce INSERT WITH CHECK before probing unique/primary keys so
            // `ON CONFLICT DO NOTHING` cannot be used as a hidden-row existence oracle.
            if node.rls_check.is_some() {
                let mut ctx = EvalCtx {
                    rt,
                    env,
                    outer: &excluded,
                };
                enforce_rls_check(node.rls_check.as_ref(), &excluded, &mut ctx)?;
            }

            // Locate all conflicting existing rows (intra-batch and snapshot) across key groups.
            let hits = find_conflicts(
                table,
                read_ctx,
                &conflict.mode,
                &key_groups,
                &key_collations_groups,
                &snapshot_hash,
                &batch_keys,
                &updated_keys,
                &pending_inserts,
                &pending_deletes,
                &pending_updates,
                &excluded,
            )?;

            if hits.is_empty() {
                check_nested_sizes(&node.nested, &excluded)?;
                if !node.checks.is_empty() {
                    let mut ctx = EvalCtx {
                        rt,
                        env,
                        outer: &excluded,
                    };
                    enforce_checks(&node.checks, &excluded, &mut ctx)?;
                }
                if has_after_insert {
                    held.grow(row_bytes(&excluded))?;
                    after_events.push(AfterConflictEvent::Insert(excluded.clone()));
                }
                let slot = pending_inserts.len();
                held.grow(row_bytes(&excluded) + 32)?;
                index_batch_row(
                    &mut batch_keys,
                    &key_groups,
                    &key_collations_groups,
                    &excluded,
                    slot,
                );
                pending_inserts.push(Some(excluded));
                if node.returning.is_some() {
                    return_targets.push(ConflictHit::Batch(slot));
                }
                continue;
            }

            match &conflict.action {
                ConflictActionPlan::DoNothing => {
                    // Discard conflicting incoming row; nothing emitted to RETURNING.
                }
                ConflictActionPlan::Replace => {
                    check_nested_sizes(&node.nested, &excluded)?;
                    if !node.checks.is_empty() {
                        let mut ctx = EvalCtx {
                            rt,
                            env,
                            outer: &excluded,
                        };
                        enforce_checks(&node.checks, &excluded, &mut ctx)?;
                    }
                    // Delete every conflicting snapshot row and drop every conflicting batch row.
                    for (hit, existing_row) in hits {
                        if conflict.rls_delete_using.is_some() {
                            let mut ctx = EvalCtx {
                                rt,
                                env,
                                outer: &existing_row,
                            };
                            enforce_rls_check(
                                conflict.rls_delete_using.as_ref(),
                                &existing_row,
                                &mut ctx,
                            )?;
                        }
                        if !node.conflict_delete_triggers.before_row.is_empty()
                            && matches!(
                                run_before_row_triggers(
                                    &node.conflict_delete_triggers.before_row,
                                    Some(&existing_row),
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
                            return Err(Error::new(
                                ErrorCode::UniqueViolation,
                                "REPLACE cannot insert conflicting row because a BEFORE DELETE trigger skipped deleting the existing row",
                            ));
                        }
                        if has_after_delete {
                            held.grow(row_bytes(&existing_row))?;
                            after_events.push(AfterConflictEvent::Delete(existing_row));
                        }
                        match hit {
                            ConflictHit::Snapshot(loc) => {
                                if let Some(prev) = pending_updates.remove(&loc) {
                                    unindex_locator_row(
                                        &mut updated_keys,
                                        &key_groups,
                                        &key_collations_groups,
                                        &prev.new_row,
                                        loc,
                                    );
                                }
                                pending_deletes.insert(loc);
                            }
                            ConflictHit::Batch(old_slot) => {
                                if let Some(old_row) = pending_inserts[old_slot].take() {
                                    unindex_batch_row(
                                        &mut batch_keys,
                                        &key_groups,
                                        &key_collations_groups,
                                        &old_row,
                                        old_slot,
                                    );
                                }
                            }
                        }
                    }
                    if has_after_insert {
                        held.grow(row_bytes(&excluded))?;
                        after_events.push(AfterConflictEvent::Insert(excluded.clone()));
                    }
                    let slot = pending_inserts.len();
                    held.grow(row_bytes(&excluded) + 32)?;
                    index_batch_row(
                        &mut batch_keys,
                        &key_groups,
                        &key_collations_groups,
                        &excluded,
                        slot,
                    );
                    pending_inserts.push(Some(excluded));
                    if node.returning.is_some() {
                        return_targets.push(ConflictHit::Batch(slot));
                    }
                }
                ConflictActionPlan::DoUpdate {
                    assignments,
                    updated_columns,
                    derived,
                    where_clause,
                } => {
                    for (hit, existing_row) in hits {
                        if conflict.rls_update_using.is_some() {
                            let mut ctx = EvalCtx {
                                rt,
                                env,
                                outer: &existing_row,
                            };
                            enforce_rls_check(
                                conflict.rls_update_using.as_ref(),
                                &existing_row,
                                &mut ctx,
                            )?;
                        }
                        let mut combined = Vec::with_capacity(n * 2);
                        combined.extend(existing_row.iter().cloned());
                        combined.extend(excluded.iter().cloned());

                        if let Some(cond) = where_clause {
                            let mut ctx = EvalCtx {
                                rt,
                                env: read_env,
                                outer: &combined,
                            };
                            if truth(&eval(cond, &combined, &mut ctx)?) != Some(true) {
                                continue;
                            }
                        }

                        let mut new_vals = Vec::with_capacity(assignments.len());
                        {
                            let mut ctx = EvalCtx {
                                rt,
                                env: read_env,
                                outer: &combined,
                            };
                            for &(col_idx, ref expr) in assignments {
                                new_vals.push((col_idx, eval(expr, &combined, &mut ctx)?));
                            }
                        }

                        let mut updated_row = existing_row.clone();
                        for (col_idx, val) in new_vals {
                            updated_row[col_idx] = val;
                        }
                        if !derived.is_empty() {
                            let mut derived_fills = RowFills::new(derived, n);
                            derived_fills.compute(&mut updated_row, env, rt)?;
                        }
                        if !node.conflict_update_triggers.before_row.is_empty() {
                            match run_before_row_triggers(
                                &node.conflict_update_triggers.before_row,
                                Some(&existing_row),
                                Some(&mut updated_row),
                                n,
                                self.catalog,
                                self.storage.reborrow(),
                                self.plan,
                                rt,
                            )? {
                                BeforeRowOutcome::Skip => continue,
                                BeforeRowOutcome::Proceed { modified } => {
                                    if modified && !derived.is_empty() {
                                        let mut derived_fills = RowFills::new(derived, n);
                                        derived_fills.compute(&mut updated_row, env, rt)?;
                                    }
                                }
                            }
                        }
                        check_nested_sizes(&node.nested, &updated_row)?;
                        if !node.checks.is_empty() || conflict.rls_update_check.is_some() {
                            let mut ctx = EvalCtx {
                                rt,
                                env,
                                outer: &updated_row,
                            };
                            enforce_checks(&node.checks, &updated_row, &mut ctx)?;
                            enforce_rls_check(
                                conflict.rls_update_check.as_ref(),
                                &updated_row,
                                &mut ctx,
                            )?;
                        }
                        if has_after_update {
                            held.grow(row_bytes(&existing_row) + row_bytes(&updated_row))?;
                            after_events.push(AfterConflictEvent::Update {
                                old: existing_row.clone(),
                                new: updated_row.clone(),
                            });
                        }

                        match hit {
                            ConflictHit::Snapshot(loc) => {
                                // Keep `snapshot_hash` / `updated_keys` coherent if the conflict key changed in-batch.
                                match &conflict.mode {
                                    ConflictMode::SnapshotHash {
                                        key_columns,
                                        key_collations,
                                        ..
                                    } => {
                                        let old_key =
                                            extract_key(&existing_row, key_columns, key_collations);
                                        let new_key =
                                            extract_key(&updated_row, key_columns, key_collations);
                                        if old_key != new_key
                                            && let Some(nk) = new_key
                                        {
                                            snapshot_hash
                                                .entry(nk)
                                                .or_default()
                                                .push((loc, updated_row.clone()));
                                        }
                                    }
                                    ConflictMode::UniqueProbe { .. } => {
                                        if let Some(prev) = pending_updates.get(&loc) {
                                            unindex_locator_row(
                                                &mut updated_keys,
                                                &key_groups,
                                                &key_collations_groups,
                                                &prev.new_row,
                                                loc,
                                            );
                                        }
                                        index_locator_row(
                                            &mut updated_keys,
                                            &key_groups,
                                            &key_collations_groups,
                                            &updated_row,
                                            loc,
                                        );
                                    }
                                }
                                held.grow(row_bytes(&updated_row) + 64)?;
                                pending_updates.insert(
                                    loc,
                                    RowUpdate {
                                        locator: loc,
                                        updated_columns: updated_columns.clone(),
                                        new_row: updated_row,
                                    },
                                );
                                if node.returning.is_some() {
                                    return_targets.push(ConflictHit::Snapshot(loc));
                                }
                            }
                            ConflictHit::Batch(slot) => {
                                if let Some(old_row) = pending_inserts[slot].take() {
                                    unindex_batch_row(
                                        &mut batch_keys,
                                        &key_groups,
                                        &key_collations_groups,
                                        &old_row,
                                        slot,
                                    );
                                }
                                held.grow(row_bytes(&updated_row))?;
                                index_batch_row(
                                    &mut batch_keys,
                                    &key_groups,
                                    &key_collations_groups,
                                    &updated_row,
                                    slot,
                                );
                                pending_inserts[slot] = Some(updated_row);
                                if node.returning.is_some() {
                                    return_targets.push(ConflictHit::Batch(slot));
                                }
                            }
                        }
                    }
                }
            }
        }

        // Materialize RETURNING rows in final state (deduplicating repeated intra-batch hits).
        if let Some(ret) = &node.returning {
            let mut emitted: HashSet<ConflictHit> = HashSet::new();
            for hit in return_targets {
                if !emitted.insert(hit) {
                    continue;
                }
                let final_row = match hit {
                    ConflictHit::Batch(slot) => pending_inserts[slot].as_ref(),
                    ConflictHit::Snapshot(loc) => {
                        if pending_deletes.contains(&loc) {
                            None
                        } else {
                            pending_updates.get(&loc).map(|u| &u.new_row)
                        }
                    }
                };
                if let Some(final_row) = final_row {
                    let out_row = eval_returning(ret, final_row, read_env, rt)?;
                    held.grow(row_bytes(&out_row))?;
                    self.returning.push_back(out_row);
                }
            }
        }

        // Stage all mutations atomically on the StorageTable handle. Re-acquire `writable`
        // so `table` is registered as an active participant even if a `BEFORE ROW` trigger
        // flushed earlier sub-statements via `stage_substatement()`.
        let table = self.storage.writable(self.catalog, node.db, def)?;
        let read_ctx = self.storage.view().read(node.db)?;
        if !pending_deletes.is_empty() {
            let dels: Vec<RowLocator> = pending_deletes.into_iter().collect();
            table.stage_row_deletes(read_ctx, &dels)?;
        }
        if !pending_updates.is_empty() {
            let upds: Vec<RowUpdate> = pending_updates.into_values().collect();
            for u in &upds {
                if let Some(process) = rt.query_status() {
                    let bytes = u.new_row.iter().map(value_bytes).sum::<usize>() as u64;
                    process.add_written(1, bytes);
                }
            }
            table.stage_row_updates(read_ctx, &upds)?;
        }
        let capture_mvs = node.capture_batch_id.is_some() && !node.mv_plans.is_empty();
        let mut captured_rows: Vec<Row> = Vec::new();
        for row in pending_inserts.into_iter().flatten() {
            let bytes = row.iter().map(value_bytes).sum::<usize>() as u64;
            if capture_mvs {
                held.grow(row_bytes(&row))?;
                captured_rows.push(row.clone());
            }
            table.append(read_ctx, row)?;
            if let Some(process) = rt.query_status() {
                process.add_written(1, bytes);
            }
        }
        if let Some(batch_id) = node.capture_batch_id
            && !node.mv_plans.is_empty()
            && !captured_rows.is_empty()
        {
            let types: Vec<DataType> = def.columns.iter().map(|c| c.data_type.clone()).collect();
            run_mv_plans(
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
        if !after_events.is_empty() || has_after_stmt {
            self.storage.stage_substatement()?;
            rt.invalidate_read_caches();
            for event in &after_events {
                match event {
                    AfterConflictEvent::Insert(row) => run_after_row_triggers(
                        &node.triggers.after_row,
                        None,
                        Some(row),
                        n,
                        self.catalog,
                        self.storage.reborrow(),
                        self.plan,
                        rt,
                    )?,
                    AfterConflictEvent::Update { old, new } => run_after_row_triggers(
                        &node.conflict_update_triggers.after_row,
                        Some(old),
                        Some(new),
                        n,
                        self.catalog,
                        self.storage.reborrow(),
                        self.plan,
                        rt,
                    )?,
                    AfterConflictEvent::Delete(old) => run_after_row_triggers(
                        &node.conflict_delete_triggers.after_row,
                        Some(old),
                        None,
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
                    &node.triggers.after_statement,
                    &node.conflict_update_triggers.after_statement,
                    &node.conflict_delete_triggers.after_statement,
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

/**
 * Recompute only generated (`REALIZED` / `ALIAS`) fills after a `BEFORE INSERT ROW` trigger
 * mutates `NEW`, preserving `DEFAULT`/`IDENTITY`/`nextval` columns without re-evaluating them.
 */
pub(crate) fn recompute_generated_fills(
    def: &coordinator_catalog::TableDef,
    fills: &[coordinator_plan::RowFill],
    row: &mut Row,
    env: Env<'_>,
    rt: &mut Runtime,
) -> Result<()> {
    for fill in fills {
        if def
            .columns
            .get(fill.col_index)
            .is_some_and(|c| c.generated.is_some())
        {
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: row,
            };
            row[fill.col_index] = eval(&fill.expr, row, &mut ctx)?;
        }
    }
    Ok(())
}

const MV_BATCH_BLOCK_ROWS: usize = 8_192;

/**
 * Execute all incremental materialized view delta plans attached to a source table write
 * within the caller's active `StorageSet` / transaction.
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_mv_plans<'e>(
    mv_plans: &'e [MaterializedViewPlan],
    batch_id: usize,
    rows: Vec<Row>,
    types: &[DataType],
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    rt: &mut Runtime,
) -> Result<()> {
    if mv_plans.is_empty() || rows.is_empty() {
        return Ok(());
    }
    let schema = Arc::new(BlockSchema::new(types.to_vec()));
    let mut blocks = Vec::with_capacity(rows.len().div_ceil(MV_BATCH_BLOCK_ROWS));
    let mut held = Reservation::batched(rt.memory());
    let mut iter = rows.into_iter();
    loop {
        let chunk: Vec<Row> = iter.by_ref().take(MV_BATCH_BLOCK_ROWS).collect();
        if chunk.is_empty() {
            break;
        }
        rt.check_deadline()?;
        let block = Block::from_rows(Arc::clone(&schema), chunk)?;
        let bytes: u64 = block
            .columns()
            .iter()
            .flatten()
            .map(Column::allocated_bytes)
            .sum();
        held.grow(bytes)?;
        blocks.push(block);
    }
    let outcome = run_mv_plans_blocks(
        mv_plans,
        batch_id,
        Arc::new(blocks),
        catalog,
        storage,
        plan,
        rt,
    );
    drop(held);
    outcome
}

/**
 * Execute all incremental materialized view delta plans over pre-built canonical
 * table-schema [`Block`]s inside the caller's active [`StorageSet`] statement.
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_mv_plans_blocks<'e>(
    mv_plans: &'e [MaterializedViewPlan],
    batch_id: usize,
    blocks: Arc<Vec<Block>>,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    rt: &mut Runtime,
) -> Result<()> {
    if mv_plans.is_empty() || blocks.is_empty() {
        return Ok(());
    }
    let prev_batch = rt.set_inserted_batch(batch_id, blocks);
    let outcome: Result<()> = (|| {
        for mv in mv_plans {
            rt.check_deadline()?;
            let mut cursor = InsertCursor {
                node: &mv.insert,
                catalog,
                storage: storage.reborrow(),
                plan,
                outer: &[],
                built: false,
                returning: VecDeque::new(),
                _held: None,
            };
            while cursor.next_row(rt)?.is_some() {
                rt.check_deadline()?;
            }
        }
        Ok(())
    })();
    rt.restore_inserted_batch(batch_id, prev_batch);
    outcome
}

/**
 * Evaluate, fill defaults/generated columns, and validate `Nested`/`CHECK` constraints for
 * an eligible [`Insert`] plan, packing the validated rows directly into a canonical
 * table-schema [`Block`].
 *
 * Shares the exact row mapping, default/identity/generated evaluation, and constraint
 * enforcement helpers used by [`InsertCursor::run_plain`]. Returns `Ok(None)` when the
 * source produces zero rows.
 *
 * # Errors
 *
 * Propagates source evaluation, default/sequence, `Nested` size, `CHECK` constraint,
 * deadline/cancellation, or query memory-limit errors synchronously before returning.
 */
pub fn materialize_insert_block<'e>(
    node: &'e Insert,
    catalog: &'e dyn Catalog,
    storage_view: StorageView<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
    rt: &mut Runtime,
) -> Result<Option<Block>> {
    let def = resolve_base_table(catalog, node.db, &node.table)?;
    if node.column_count != def.columns.len() {
        return Err(Error::internal(
            "INSERT column count differs from its table",
        ));
    }
    let n = node.column_count;
    let own = storage_view.one(node.db)?;
    let env = Env::new(catalog, own, plan);
    let read_env = Env {
        storage: storage_view,
        ..env
    };
    let mut source = build_cursor(&node.source, read_env, outer)?;
    let mut fills = RowFills::new(&node.fills, n);

    let types: Vec<DataType> = def.columns.iter().map(|c| c.data_type.clone()).collect();
    let has_partition_key = def
        .storage
        .partition_key
        .as_ref()
        .is_some_and(|pk| !pk.exprs.is_empty());
    let materialize_all = node.capture_batch_id.is_some() || has_partition_key;
    let mut buffers: Vec<Option<ColumnBuffer>> = def
        .columns
        .iter()
        .enumerate()
        .map(|(pos, col)| {
            (def.stores_column(pos) || materialize_all).then(|| ColumnBuffer::new(&col.data_type))
        })
        .collect();
    let mut row_count = 0usize;
    let mut held = Reservation::batched(rt.memory());

    while let Some(row) = source.next_row(rt)? {
        rt.check_deadline()?;
        let logical = prepare_insert_row(node, &row, n, &mut fills, env, rt)?;
        validate_insert_constraints(node, &logical, env, rt)?;
        let bytes = logical.iter().map(value_bytes).sum::<usize>() as u64;
        held.grow(bytes)?;
        for (slot, val) in buffers.iter_mut().zip(logical) {
            if let Some(buf) = slot {
                buf.push(val)?;
            }
        }
        row_count += 1;
        if let Some(process) = rt.query_status() {
            process.add_written(1, bytes);
        }
    }
    drop(held);

    if row_count == 0 {
        return Ok(None);
    }

    let columns: Vec<Option<Column>> = buffers
        .into_iter()
        .zip(types.iter())
        .map(|(buf, ty)| match buf {
            Some(b) => Some(Column::new(Arc::new(b))),
            None => Some(Column::constant(ty.clone(), Value::Null, row_count)),
        })
        .collect();
    let schema = Arc::new(BlockSchema::new(types));
    Ok(Some(Block::new(schema, columns, row_count)?))
}

/**
 * Append pre-validated canonical table-schema [`Block`]s directly into `table_id` via
 * [`StorageTable::append_block`] and execute any attached incremental materialized views
 * inside the same [`StorageSet`] statement.
 *
 * Iterates `blocks` directly without concatenating or copying buffers, keeping peak RAM
 * flat while coalescing multiple callers into a single storage batch.
 *
 * # Errors
 *
 * * `UNKNOWN_TABLE` if `table_id` no longer exists in `catalog`.
 * * `CONCURRENT_DDL` if the table's `metadata_revision` differs from
 *   `expected_metadata_revision`.
 * * Any storage append or downstream incremental materialized view error.
 */
#[allow(clippy::too_many_arguments)]
pub fn execute_async_insert_blocks<'e>(
    db: DatabaseId,
    table_id: u128,
    expected_metadata_revision: u128,
    blocks: &[Block],
    catalog: &'e dyn Catalog,
    mut storage: StorageSet<'e>,
    mv_plan: Option<&'e Plan>,
    rt: &mut Runtime,
) -> Result<()> {
    let def = catalog.table_by_uuid(table_id).ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownTable,
            format!("Table {table_id} no longer exists"),
        )
    })?;
    if def.storage.metadata_revision != expected_metadata_revision {
        return Err(Error::new(
            ErrorCode::ConcurrentDdl,
            format!(
                "Table {} schema changed while async insert was queued",
                def.name
            ),
        ));
    }
    let table = storage.writable(catalog, db, def)?;
    let mut write_ctx = storage.session.write();
    for block in blocks {
        if !block.is_empty() {
            table.append_block(&mut write_ctx, block)?;
        }
    }
    if let Some(plan) = mv_plan
        && let PlanNode::Insert(ins) = &plan.root
        && let Some(batch_id) = ins.capture_batch_id
        && !ins.mv_plans.is_empty()
    {
        let non_empty: Vec<Block> = blocks
            .iter()
            .filter(|block| !block.is_empty())
            .cloned()
            .collect();
        if !non_empty.is_empty() {
            run_mv_plans_blocks(
                &ins.mv_plans,
                batch_id,
                Arc::new(non_empty),
                catalog,
                storage,
                plan,
                rt,
            )?;
        }
    }
    Ok(())
}

/** Map a source row into canonical table column order and compute default/generated fills. */
fn prepare_insert_row(
    node: &Insert,
    raw_row: &[Value],
    n: usize,
    fills: &mut RowFills<'_>,
    env: Env<'_>,
    rt: &mut Runtime,
) -> Result<Row> {
    let clean = clean_source_row(raw_row, node.source_width)?;
    let mut logical = map_row(node, clean, n)?;
    if !node.fills.is_empty() {
        fills.compute(&mut logical, env, rt)?;
    }
    Ok(logical)
}

/** Enforce `Nested` array-length invariants, `CHECK` constraints, and `ROW POLICY` checks on a prepared logical row. */
fn validate_insert_constraints(
    node: &Insert,
    logical: &Row,
    env: Env<'_>,
    rt: &mut Runtime,
) -> Result<()> {
    check_nested_sizes(&node.nested, logical)?;
    if !node.checks.is_empty() || node.rls_check.is_some() {
        let mut ctx = EvalCtx {
            rt,
            env,
            outer: logical,
        };
        enforce_checks(&node.checks, logical, &mut ctx)?;
        enforce_rls_check(node.rls_check.as_ref(), logical, &mut ctx)?;
    }
    Ok(())
}

/** Row-cursor fallback for `PlanNode::InsertedBatch` (used when correlated `outer` is non-empty). */
pub(crate) fn inserted_batch_rows<'e>(
    batch_id: usize,
    width: usize,
    outer: &'e [Value],
) -> Box<dyn RowCursor + 'e> {
    struct InsertedBatchRowCursor<'e> {
        batch_id: usize,
        width: usize,
        outer: &'e [Value],
        blocks: Option<Arc<Vec<Block>>>,
        block_idx: usize,
        row_idx: usize,
        scratch: Row,
    }
    impl RowCursor for InsertedBatchRowCursor<'_> {
        fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
            rt.check_deadline()?;
            if self.blocks.is_none() {
                self.blocks = Some(
                    rt.inserted_batch(self.batch_id)
                        .unwrap_or_else(|| Arc::new(Vec::new())),
                );
            }
            let blocks = self.blocks.as_ref().expect("initialized above");
            while self.block_idx < blocks.len() {
                let block = &blocks[self.block_idx];
                if self.row_idx < block.rows() {
                    block.fill_row(self.row_idx, &mut self.scratch)?;
                    self.row_idx += 1;
                    let mut out = Vec::with_capacity(self.outer.len() + self.width);
                    out.extend_from_slice(self.outer);
                    out.extend(self.scratch.iter().cloned());
                    return Ok(Some(out));
                }
                self.block_idx += 1;
                self.row_idx = 0;
            }
            Ok(None)
        }
    }
    Box::new(InsertedBatchRowCursor {
        batch_id,
        width,
        outer,
        blocks: None,
        block_idx: 0,
        row_idx: 0,
        scratch: Vec::with_capacity(width),
    })
}

/** Extract a conflict key tuple; returns `None` if any key cell is `NULL`. */
fn extract_key(row: &[Value], cols: &[usize], collations: &[Collation]) -> Option<Vec<CellKey>> {
    let mut key = Vec::with_capacity(cols.len());
    for (i, &col_idx) in cols.iter().enumerate() {
        let coll = collations.get(i).copied().unwrap_or(Collation::Binary);
        key.push(join_key(&row[col_idx], coll)?);
    }
    Some(key)
}

fn index_batch_row(
    batch_keys: &mut [HashMap<Vec<CellKey>, usize>],
    key_groups: &[&[usize]],
    collations_groups: &[&[Collation]],
    row: &[Value],
    slot: usize,
) {
    for ((map, cols), colls) in batch_keys.iter_mut().zip(key_groups).zip(collations_groups) {
        if let Some(key) = extract_key(row, cols, colls) {
            map.insert(key, slot);
        }
    }
}

fn unindex_batch_row(
    batch_keys: &mut [HashMap<Vec<CellKey>, usize>],
    key_groups: &[&[usize]],
    collations_groups: &[&[Collation]],
    row: &[Value],
    slot: usize,
) {
    for ((map, cols), colls) in batch_keys.iter_mut().zip(key_groups).zip(collations_groups) {
        if let Some(key) = extract_key(row, cols, colls)
            && map.get(&key) == Some(&slot)
        {
            map.remove(&key);
        }
    }
}

fn index_locator_row(
    updated_keys: &mut [HashMap<Vec<CellKey>, RowLocator>],
    key_groups: &[&[usize]],
    collations_groups: &[&[Collation]],
    row: &[Value],
    loc: RowLocator,
) {
    for ((map, cols), colls) in updated_keys
        .iter_mut()
        .zip(key_groups)
        .zip(collations_groups)
    {
        if let Some(key) = extract_key(row, cols, colls) {
            map.insert(key, loc);
        }
    }
}

fn unindex_locator_row(
    updated_keys: &mut [HashMap<Vec<CellKey>, RowLocator>],
    key_groups: &[&[usize]],
    collations_groups: &[&[Collation]],
    row: &[Value],
    loc: RowLocator,
) {
    for ((map, cols), colls) in updated_keys
        .iter_mut()
        .zip(key_groups)
        .zip(collations_groups)
    {
        if let Some(key) = extract_key(row, cols, colls)
            && map.get(&key) == Some(&loc)
        {
            map.remove(&key);
        }
    }
}

/** Probe both intra-batch rows and snapshot rows for any conflict on `incoming`. */
#[allow(clippy::too_many_arguments)]
fn find_conflicts(
    table: &dyn StorageTable,
    read_ctx: coordinator_storage::ReadCtx<'_>,
    mode: &ConflictMode,
    key_groups: &[&[usize]],
    collations_groups: &[&[Collation]],
    snapshot_hash: &HashMap<Vec<CellKey>, Vec<(RowLocator, Row)>>,
    batch_keys: &[HashMap<Vec<CellKey>, usize>],
    updated_keys: &[HashMap<Vec<CellKey>, RowLocator>],
    pending_inserts: &[Option<Row>],
    pending_deletes: &HashSet<RowLocator>,
    pending_updates: &HashMap<RowLocator, RowUpdate>,
    incoming: &[Value],
) -> Result<Vec<(ConflictHit, Row)>> {
    let mut seen: HashSet<ConflictHit> = HashSet::new();
    let mut hits: Vec<(ConflictHit, Row)> = Vec::new();

    // 1. Check intra-batch inserted rows.
    for ((map, cols), colls) in batch_keys.iter().zip(key_groups).zip(collations_groups) {
        if let Some(key) = extract_key(incoming, cols, colls)
            && let Some(&slot) = map.get(&key)
            && let Some(row) = pending_inserts.get(slot).and_then(Option::as_ref)
            && seen.insert(ConflictHit::Batch(slot))
        {
            hits.push((ConflictHit::Batch(slot), row.clone()));
        }
    }

    // 2. Check snapshot rows (including in-batch updated keys for `UniqueProbe`).
    match mode {
        ConflictMode::UniqueProbe { groups, .. } => {
            for ((map, cols), colls) in updated_keys.iter().zip(key_groups).zip(collations_groups) {
                if let Some(key) = extract_key(incoming, cols, colls)
                    && let Some(&loc) = map.get(&key)
                    && !pending_deletes.contains(&loc)
                    && let Some(upd) = pending_updates.get(&loc)
                    && seen.insert(ConflictHit::Snapshot(loc))
                {
                    hits.push((ConflictHit::Snapshot(loc), upd.new_row.clone()));
                }
            }
            for (cols, colls) in groups.iter().zip(collations_groups) {
                let mut raw_key = Vec::with_capacity(cols.len());
                let mut has_null = false;
                for &col_idx in cols {
                    if incoming[col_idx].is_null() {
                        has_null = true;
                        break;
                    }
                    raw_key.push(incoming[col_idx].clone());
                }
                if has_null {
                    continue;
                }
                if let Some((loc, snap_row)) = table.probe_unique_key(read_ctx, cols, &raw_key)? {
                    if pending_deletes.contains(&loc) {
                        continue;
                    }
                    let cur_row = pending_updates
                        .get(&loc)
                        .map_or(snap_row, |u| u.new_row.clone());
                    // Re-verify key matches in case an earlier intra-batch update changed it.
                    if pending_updates.contains_key(&loc)
                        && extract_key(&cur_row, cols, colls) != extract_key(incoming, cols, colls)
                    {
                        continue;
                    }
                    if seen.insert(ConflictHit::Snapshot(loc)) {
                        hits.push((ConflictHit::Snapshot(loc), cur_row));
                    }
                }
            }
        }
        ConflictMode::SnapshotHash {
            key_columns,
            key_collations,
            ..
        } => {
            if let Some(key) = extract_key(incoming, key_columns, key_collations)
                && let Some(entries) = snapshot_hash.get(&key)
            {
                for (loc, snap_row) in entries {
                    if pending_deletes.contains(loc) {
                        continue;
                    }
                    let cur_row = pending_updates.get(loc).map_or(snap_row, |u| &u.new_row);
                    // Re-verify key matches in case an earlier intra-batch update changed it.
                    if extract_key(cur_row, key_columns, key_collations).as_ref() != Some(&key) {
                        continue;
                    }
                    if seen.insert(ConflictHit::Snapshot(*loc)) {
                        hits.push((ConflictHit::Snapshot(*loc), cur_row.clone()));
                    }
                }
            }
        }
    }

    Ok(hits)
}

/** Return the source values after any correlated prefix, failing on a malformed plan. */
fn clean_source_row(src_row: &[Value], source_width: usize) -> Result<&[Value]> {
    src_row
        .len()
        .checked_sub(source_width)
        .map(|start| &src_row[start..])
        .ok_or_else(|| Error::internal("INSERT source row narrower than source_width"))
}

/** Map source columns and Nested defaults into one complete logical row. */
fn map_row(node: &Insert, src_row: &[Value], n: usize) -> Result<Vec<Value>> {
    let mut vals = Vec::with_capacity(n);
    vals.resize(n, Value::Null);
    match &node.columns {
        Some(map) => {
            for (k, &target) in map.iter().enumerate() {
                let v = src_row.get(k).ok_or_else(|| {
                    Error::internal(
                        "INSERT source row has fewer values than the target column list",
                    )
                })?;
                if target >= n {
                    return Err(Error::internal("INSERT target column index out of range"));
                }
                vals[target] = v.clone();
            }
        }
        None => {
            for (k, slot) in vals.iter_mut().enumerate() {
                let v = src_row.get(k).ok_or_else(|| {
                    Error::internal("INSERT source row has fewer values than the table columns")
                })?;
                *slot = v.clone();
            }
        }
    }
    for fill in &node.nested_fills {
        let len = match vals.get(fill.like) {
            Some(Value::Array(items)) => items.len(),
            _ => 0,
        };
        let slot = vals
            .get_mut(fill.column)
            .ok_or_else(|| Error::internal("INSERT Nested fill column out of range"))?;
        *slot = Value::Array(vec![fill.element.clone(); len].into_boxed_slice());
    }
    Ok(vals)
}
