/*! Direct morsel-driven worker fan-out for splittable scan chains. */

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as Atomic};

use coordinator_columns::Block;
use coordinator_plan::PlanNode;
use coordinator_system::QueryStatus;
use coordinator_types::{Error, Result};

use crate::env::Env;
use crate::runtime::Runtime;

use super::ctx::WorkerCtx;
use super::cursor::{ParallelCursor, State};
use super::morsels::ParallelScan;
use super::segment::{Segment, Step, Top, inline_prepared_scalars};

/**
 * Drive a splittable row-producing scan chain directly into persistent per-worker
 * consumers without routing blocks through an ordered exchange or wave barrier.
 *
 * Returns `Ok(None)` when `plan` cannot run on multiple morsel workers (for example
 * when `max_workers = 1`, the table does not split, or the chain holds scalar
 * subqueries); callers then fall back to pulling blocks normally.
 */
pub(crate) fn run_scan_workers<S, Init, StepFn>(
    plan: &PlanNode,
    env: Env<'_>,
    rt: &mut Runtime,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn:
        for<'a> Fn(&mut S, Block, u128, &mut WorkerCtx<'a>) -> Result<()> + Send + Sync + 'static,
{
    run_scan_workers_mode(plan, env, rt, false, init, step)
}

/**
 * Contiguous-range variant of [`run_scan_workers`] that assigns each worker a disjoint
 * ascending slice of morsels (`0..threads`) so callers can merge associative,
 * order-sensitive states (`argMin`/`argMax`) left-to-right with exact scan tie-breaking.
 */
pub(in crate::ops) fn run_scan_workers_ordered<S, Init, StepFn>(
    plan: &PlanNode,
    env: Env<'_>,
    rt: &mut Runtime,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn:
        for<'a> Fn(&mut S, Block, u128, &mut WorkerCtx<'a>) -> Result<()> + Send + Sync + 'static,
{
    run_scan_workers_mode(plan, env, rt, true, init, step)
}

fn run_scan_workers_mode<S, Init, StepFn>(
    plan: &PlanNode,
    env: Env<'_>,
    rt: &mut Runtime,
    ordered: bool,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn:
        for<'a> Fn(&mut S, Block, u128, &mut WorkerCtx<'a>) -> Result<()> + Send + Sync + 'static,
{
    let inner = match plan {
        PlanNode::Parallel { input } => input.as_ref(),
        node => node,
    };
    let requested = rt.query_settings().workers();
    let threads = if requested > 1 {
        requested.min(crate::worker::WorkerPool::capacity().max(1))
    } else {
        requested
    };
    if threads <= 1 {
        return Ok(None);
    }
    // Unordered `UNION ALL` over same-table scans shares a single parallel table scan across
    // all arms so callers like `DirectJoinAggregate` stream every arm on all worker threads.
    if !ordered
        && let PlanNode::SetOp(set) = inner
        && matches!(set.op, coordinator_plan::SetOpKind::UnionAll)
        && set.shared_input.is_none()
    {
        let mut arms = Vec::new();
        crate::ops::setop::collect_union_all_arms(inner, &mut arms);
        if arms.len() >= 2
            && let Some((scan_node, specs)) =
                crate::ops::setop::try_build_shared_union_scan(&arms, true)
        {
            let specs = Arc::new(specs);
            let step = Arc::new(step);
            let shared_step = move |state: &mut S,
                                    block: Block,
                                    base_first: u128,
                                    ctx: &mut WorkerCtx<'_>|
                  -> Result<()> {
                if block.rows() == 0 {
                    return Ok(());
                }
                let mut scratch = Vec::new();
                for (arm_idx, arm) in specs.iter().enumerate() {
                    let filtered_block = if let Some(pred) = &arm.predicate {
                        let fb = crate::ops::block::filtered(&block, pred, ctx)?;
                        if fb.is_empty() {
                            continue;
                        }
                        fb
                    } else {
                        block.clone()
                    };
                    let mut cols = Vec::with_capacity(arm.exprs.len());
                    for (expr, ty) in arm.exprs.iter().zip(&arm.types) {
                        cols.push(Some(crate::ops::block::eval_typed_with(
                            expr,
                            ty,
                            &filtered_block,
                            ctx,
                            &mut scratch,
                        )?));
                    }
                    let arm_block =
                        Block::new(Arc::clone(&arm.schema), cols, filtered_block.rows())?;
                    let arm_first = ((arm_idx as u128) << 96) | base_first;
                    step(state, arm_block, arm_first, ctx)?;
                }
                Ok(())
            };
            return run_scan_workers_core(&scan_node, env, rt, false, init, shared_step);
        }
    }
    run_scan_workers_core(inner, env, rt, ordered, init, step)
}

fn run_scan_workers_core<S, Init, StepFn>(
    inner: &PlanNode,
    env: Env<'_>,
    rt: &mut Runtime,
    ordered: bool,
    init: Init,
    step: StepFn,
) -> Result<Option<Vec<S>>>
where
    S: Send + 'static,
    Init: Fn() -> Result<S> + Send + Sync + 'static,
    StepFn:
        for<'a> Fn(&mut S, Block, u128, &mut WorkerCtx<'a>) -> Result<()> + Send + Sync + 'static,
{
    let requested = rt.query_settings().workers();
    let threads = if requested > 1 {
        requested.min(crate::worker::WorkerPool::capacity().max(1))
    } else {
        requested
    };
    if threads <= 1 {
        return Ok(None);
    }
    if !coordinator_plan::is_parallel_scan_chain(inner, env.catalog, &env.plan.subqueries) {
        return Ok(None);
    }
    let Some((mut segment, leaf)) = Segment::split(inner) else {
        return Ok(None);
    };
    if !matches!(segment.top, Top::Rows) {
        return Ok(None);
    }
    let subquery_ids = segment.scalar_subqueries();
    if subquery_ids.iter().any(|&id| {
        env.plan
            .subqueries
            .get(id)
            .is_none_or(|sub| sub.correlated || sub.reads_working_table)
    }) {
        return Ok(None);
    }
    let helper = ParallelCursor {
        input: inner,
        env,
        outer: &[],
        state: State::Pending,
        held: Vec::new(),
    };
    let scalar_subqueries = helper.prepare_scalar_subqueries(&segment, rt)?;
    if let Some(prepared) = &scalar_subqueries {
        inline_prepared_scalars(&mut segment, prepared);
    }
    let inlined_prewhere = if scalar_subqueries.is_some()
        && !matches!(leaf, PlanNode::SortingKeyScan(s) if s.final_merge)
    {
        helper.extract_inlined_prewhere(&segment, leaf)?
    } else {
        None
    };
    let target = rt.query_settings().merge_min_rows_per_task;
    let Some(ParallelScan {
        morsels,
        total_rows,
        scan_metrics,
    }) = helper.morsels(
        leaf,
        rt,
        target,
        None,
        inlined_prewhere.as_ref().map(|(expr, _)| expr),
    )?
    else {
        return Ok(None);
    };
    if let Some((_, residual)) = inlined_prewhere {
        match residual {
            Some(expr) => segment.steps[0] = Step::Filter(expr),
            None => {
                segment.steps.remove(0);
            }
        }
    }
    if morsels.len() <= 1 {
        return Ok(None);
    }
    let Some(schema) = morsels.schema().cloned() else {
        return Ok(None);
    };
    let threads = threads.min(morsels.len());
    let profile_node = rt.profiler().and_then(|p| p.current_node());
    if let Some(node) = &profile_node {
        if let Some(metrics) = scan_metrics {
            node.attach_scan_metrics_if_empty(metrics);
        }
        if threads > 1 {
            node.worker_count.fetch_max(threads as u64, Atomic::Relaxed);
        }
    }
    let segment = Arc::new(segment);
    let session = rt.worker_session();
    let process = rt.query_status();
    let now_ns = rt.now_ns();
    let deadline = rt.deadline();
    let memory = rt.memory().clone();
    let next = Arc::new(AtomicUsize::new(0));
    let cancel = Arc::new(AtomicBool::new(false));
    let failed_at = Arc::new(AtomicUsize::new(usize::MAX));
    let init = Arc::new(init);
    let step = Arc::new(step);
    rt.process_total_rows(total_rows);
    let total_morsels = morsels.len();
    let jobs = (0..threads)
        .map(|worker_id| {
            let morsels = Arc::clone(&morsels);
            let schema = Arc::clone(&schema);
            let segment = Arc::clone(&segment);
            let scalar_subqueries = scalar_subqueries.clone();
            let session = session.clone();
            let process = process.clone();
            let memory = memory.clone();
            let next = Arc::clone(&next);
            let cancel = Arc::clone(&cancel);
            let failed_at = Arc::clone(&failed_at);
            let init = Arc::clone(&init);
            let step = Arc::clone(&step);
            let profile_node = (threads > 1).then(|| profile_node.clone()).flatten();
            let range_start = worker_id * total_morsels / threads;
            let range_end = (worker_id + 1) * total_morsels / threads;
            crate::pipeline::Processor::new(Vec::new(), move || {
                struct CancelOnAbort<'a> {
                    cancel: &'a AtomicBool,
                    armed: bool,
                }
                impl Drop for CancelOnAbort<'_> {
                    fn drop(&mut self) {
                        if self.armed {
                            self.cancel.store(true, Atomic::Relaxed);
                        }
                    }
                }
                let mut abort_guard = CancelOnAbort {
                    cancel: &cancel,
                    armed: true,
                };
                let _cpu = crate::profile::WorkerCpuGuard::start(profile_node.as_ref());
                let _thread = process.as_ref().map(QueryStatus::enter_thread);
                let mut ctx = WorkerCtx::new(worker_id)
                    .with_session(&session)
                    .with_now_ns(now_ns)
                    .with_resources(memory, deadline, process.clone())
                    .with_scalar_subqueries(scalar_subqueries);
                let mut state = init()?;
                let mut first_err: Option<(usize, Error)> = None;
                let mut range_cur = range_start;
                loop {
                    if cancel.load(Atomic::Relaxed) {
                        break;
                    }
                    let morsel = if ordered {
                        if range_cur >= range_end {
                            break;
                        }
                        let m = range_cur;
                        range_cur += 1;
                        m
                    } else {
                        next.fetch_add(1, Atomic::Relaxed)
                    };
                    if morsel >= total_morsels || morsel >= failed_at.load(Atomic::Acquire) {
                        break;
                    }
                    let run_morsel = (|| -> Result<()> {
                        let mut cursor = morsels.open(morsel)?;
                        let mut block_in_morsel = 0u64;
                        while let Some(block) = cursor.next_block(&schema, &mut ctx)? {
                            if cancel.load(Atomic::Relaxed) {
                                break;
                            }
                            coordinator_functions::TableFunctionContext::check_deadline(&ctx)?;
                            if let Some(process) = &process {
                                process.add_read(block.rows() as u64, block.estimated_bytes());
                            }
                            Segment::apply_block(
                                &segment.steps,
                                block,
                                &mut ctx,
                                &mut |ctx, block| {
                                    let base = ((morsel as u128) << 80)
                                        | ((block_in_morsel as u128) << 48);
                                    block_in_morsel += 1;
                                    step(&mut state, block, base, ctx)?;
                                    Ok(!cancel.load(Atomic::Relaxed))
                                },
                            )?;
                        }
                        Ok(())
                    })();
                    if let Err(err) = run_morsel {
                        failed_at.fetch_min(morsel, Atomic::AcqRel);
                        cancel.store(true, Atomic::Relaxed);
                        first_err = Some((morsel, err));
                        break;
                    }
                }
                abort_guard.armed = false;
                Ok((state, first_err))
            })
        })
        .collect();
    let outcomes = crate::pipeline::run(threads, jobs)?;
    let mut earliest_err: Option<(usize, Error)> = None;
    let mut states = Vec::with_capacity(outcomes.len());
    for (state, err) in outcomes {
        if let Some((morsel, error)) = err
            && earliest_err.as_ref().is_none_or(|(best, _)| morsel < *best)
        {
            earliest_err = Some((morsel, error));
        }
        states.push(state);
    }
    if let Some((_, error)) = earliest_err {
        return Err(error);
    }
    Ok(Some(states))
}
