/*!
 * Runtime execution of compiled SQL triggers (`BEFORE`/`AFTER`, `FOR EACH ROW`/`STATEMENT`).
 *
 * Triggers execute only on primary/local user writes (never when replication replay suppresses
 * replication via `QueryIo::suppress_replication`). Nested DML inside a trigger runs inside
 * the caller's active `StorageSet` and transaction, staging writes after each sub-statement so
 * subsequent triggers immediately observe prior modifications, and enforcing `MAX_TRIGGER_DEPTH`
 * (`ErrorCode::TriggerRecursionLimit = 1121`).
 */

use coordinator_catalog::Catalog;
use coordinator_expr::eval;
use coordinator_plan::{CompiledTriggerAction, Plan};
use coordinator_storage::StorageSet;
use coordinator_types::{Error, ErrorCode, Result, Row, Value, truth};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::runner::build_dml;
use crate::runtime::Runtime;

/** Result of running a chain of `BEFORE ... FOR EACH ROW` triggers on one row. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BeforeRowOutcome {
    /** Proceed with writing the row (`modified` indicates whether any `SET NEW.<col>` ran). */
    Proceed { modified: bool },
    /** Skip the current row (`RETURN NULL`). */
    Skip,
}

/** Control flow signal returned by one trigger action list. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActionFlow {
    Continue,
    Return,
    ReturnNull,
}

/** Whether triggers should be suppressed (replica replay / internal bootstrap). */
fn triggers_suppressed() -> bool {
    coordinator_files::QueryIo::current().is_some_and(|io| io.suppress_replication())
}

/**
 * Combine multiple `FOR EACH STATEMENT` trigger slot slices (e.g. INSERT + UPDATE + DELETE
 * for `MERGE` or `ON CONFLICT`), deduplicating multi-event triggers and sorting alphabetically.
 */
pub(crate) fn merge_statement_triggers(plan: &Plan, groups: &[&[usize]]) -> Vec<usize> {
    let mut merged: Vec<usize> = Vec::new();
    for group in groups {
        for &idx in *group {
            if !merged.contains(&idx) {
                merged.push(idx);
            }
        }
    }
    merged.sort_by(|&a, &b| plan.triggers[a].name.cmp(&plan.triggers[b].name));
    merged
}

/**
 * Execute all `FOR EACH STATEMENT` triggers in `indices` in alphabetical order.
 *
 * # Errors
 *
 * * `TRIGGER_RECURSION_LIMIT` (`1121`) - trigger nesting depth exceeded `MAX_TRIGGER_DEPTH`.
 * * Any expression, `RAISE EXCEPTION`, or nested DML error (which rolls back the statement).
 */
pub(crate) fn run_statement_triggers<'e>(
    indices: &[usize],
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    rt: &mut Runtime,
) -> Result<()> {
    if indices.is_empty() || triggers_suppressed() {
        return Ok(());
    }
    let env = Env::new(catalog, storage.view(), plan);
    let mut empty_row: Row = Vec::new();
    let mut modified = false;

    for &idx in indices {
        rt.check_deadline()?;
        let trig = &plan.triggers[idx];
        if let Some(when) = &trig.when {
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: &[],
            };
            if truth(&eval(when, &[], &mut ctx)?) != Some(true) {
                continue;
            }
        }
        rt.enter_trigger(&trig.name)?;
        let res = exec_actions(
            &trig.body,
            &mut empty_row,
            0,
            &mut modified,
            catalog,
            storage,
            plan,
            rt,
        );
        rt.exit_trigger();
        res?;
    }
    Ok(())
}

/**
 * Execute all `BEFORE ... FOR EACH ROW` triggers in `indices` for one row.
 *
 * `old_row` occupies registers `0..n` (filled with `NULL` on `INSERT`), and `new_row`
 * occupies registers `n..2*n` (filled with `NULL` on `DELETE`). Any `SET NEW.<col> = expr`
 * writes directly into `trigger_row[n + col]` so subsequent actions and subsequent
 * `BEFORE ROW` triggers immediately observe the modified values; on `Proceed { modified: true }`,
 * the modified `NEW` values are copied back into `new_row`.
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_before_row_triggers<'e>(
    indices: &[usize],
    old_row: Option<&[Value]>,
    new_row: Option<&mut Row>,
    n: usize,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    rt: &mut Runtime,
) -> Result<BeforeRowOutcome> {
    if indices.is_empty() || triggers_suppressed() {
        return Ok(BeforeRowOutcome::Proceed { modified: false });
    }
    let env = Env::new(catalog, storage.view(), plan);
    let mut trigger_row = build_trigger_row(old_row, new_row.as_deref().map(Vec::as_slice), n);
    let mut modified = false;

    for &idx in indices {
        rt.check_deadline()?;
        let trig = &plan.triggers[idx];
        if let Some(when) = &trig.when {
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: &trigger_row,
            };
            if truth(&eval(when, &trigger_row, &mut ctx)?) != Some(true) {
                continue;
            }
        }
        rt.enter_trigger(&trig.name)?;
        let flow = exec_actions(
            &trig.body,
            &mut trigger_row,
            n,
            &mut modified,
            catalog,
            storage,
            plan,
            rt,
        );
        rt.exit_trigger();
        match flow? {
            ActionFlow::ReturnNull => return Ok(BeforeRowOutcome::Skip),
            ActionFlow::Continue | ActionFlow::Return => {}
        }
    }

    if modified && let Some(nr) = new_row {
        nr.clone_from_slice(&trigger_row[n..2 * n]);
    }
    Ok(BeforeRowOutcome::Proceed { modified })
}

/**
 * Execute all `AFTER ... FOR EACH ROW` triggers in `indices` for one committed/staged row.
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_after_row_triggers<'e>(
    indices: &[usize],
    old_row: Option<&[Value]>,
    new_row: Option<&[Value]>,
    n: usize,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    rt: &mut Runtime,
) -> Result<()> {
    if indices.is_empty() || triggers_suppressed() {
        return Ok(());
    }
    let env = Env::new(catalog, storage.view(), plan);
    let mut trigger_row = build_trigger_row(old_row, new_row, n);
    let mut modified = false;

    for &idx in indices {
        rt.check_deadline()?;
        let trig = &plan.triggers[idx];
        if let Some(when) = &trig.when {
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: &trigger_row,
            };
            if truth(&eval(when, &trigger_row, &mut ctx)?) != Some(true) {
                continue;
            }
        }
        rt.enter_trigger(&trig.name)?;
        let flow = exec_actions(
            &trig.body,
            &mut trigger_row,
            n,
            &mut modified,
            catalog,
            storage,
            plan,
            rt,
        );
        rt.exit_trigger();
        let _ = flow?;
    }
    Ok(())
}

/** Assemble `[OLD (0..n), NEW (n..2*n)]` with `Value::Null` for absent halves. */
fn build_trigger_row(old_row: Option<&[Value]>, new_row: Option<&[Value]>, n: usize) -> Row {
    let mut row = Vec::with_capacity(n * 2);
    match old_row {
        Some(old) => row.extend(old.iter().take(n).cloned()),
        None => row.resize(n, Value::Null),
    }
    if row.len() < n {
        row.resize(n, Value::Null);
    }
    match new_row {
        Some(new) => row.extend(new.iter().take(n).cloned()),
        None => row.resize(n * 2, Value::Null),
    }
    if row.len() < n * 2 {
        row.resize(n * 2, Value::Null);
    }
    row
}

#[allow(clippy::too_many_arguments)]
fn exec_actions<'e>(
    actions: &'e [CompiledTriggerAction],
    trigger_row: &mut Row,
    n: usize,
    modified: &mut bool,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    rt: &mut Runtime,
) -> Result<ActionFlow> {
    let env = Env::new(catalog, storage.view(), plan);
    for action in actions {
        rt.check_deadline()?;
        match action {
            CompiledTriggerAction::SetNew { column_index, expr } => {
                let val = {
                    let mut ctx = EvalCtx {
                        rt,
                        env,
                        outer: trigger_row,
                    };
                    eval(expr, trigger_row, &mut ctx)?
                };
                if let Some(slot) = trigger_row.get_mut(n + *column_index) {
                    *slot = val;
                    *modified = true;
                }
            }
            CompiledTriggerAction::ReturnNull => return Ok(ActionFlow::ReturnNull),
            CompiledTriggerAction::Return => return Ok(ActionFlow::Return),
            CompiledTriggerAction::RaiseException(expr) => {
                let val = {
                    let mut ctx = EvalCtx {
                        rt,
                        env,
                        outer: trigger_row,
                    };
                    eval(expr, trigger_row, &mut ctx)?
                };
                let msg = match val {
                    Value::String(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
                    Value::Null => "Trigger raised exception".to_owned(),
                    other => format!("{other:?}"),
                };
                return Err(Error::new(ErrorCode::FunctionThrowIfValueIsNonZero, msg));
            }
            CompiledTriggerAction::If {
                branches,
                else_branch,
            } => {
                let mut matched = false;
                for (cond, stmts) in branches {
                    let cond_val = {
                        let mut ctx = EvalCtx {
                            rt,
                            env,
                            outer: trigger_row,
                        };
                        eval(cond, trigger_row, &mut ctx)?
                    };
                    if truth(&cond_val) == Some(true) {
                        matched = true;
                        let flow = exec_actions(
                            stmts,
                            trigger_row,
                            n,
                            modified,
                            catalog,
                            storage,
                            plan,
                            rt,
                        )?;
                        if flow != ActionFlow::Continue {
                            return Ok(flow);
                        }
                        break;
                    }
                }
                if !matched && !else_branch.is_empty() {
                    let flow = exec_actions(
                        else_branch,
                        trigger_row,
                        n,
                        modified,
                        catalog,
                        storage,
                        plan,
                        rt,
                    )?;
                    if flow != ActionFlow::Continue {
                        return Ok(flow);
                    }
                }
            }
            CompiledTriggerAction::Dml(sub_node) => {
                let mut cursor =
                    build_dml(sub_node, catalog, storage.reborrow(), plan, trigger_row)?;
                while cursor.next_row(rt)?.is_some() {
                    rt.check_deadline()?;
                }
                storage.stage_substatement()?;
                rt.invalidate_read_caches();
            }
        }
    }
    Ok(ActionFlow::Continue)
}
