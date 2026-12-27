/*! Candidate-phase execution and EXPLAIN diagnostics for parallel vector and full-text top-k scans. */

use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as Atomic};
use std::sync::{Arc, Condvar, Mutex};

use coordinator_expr::{EvalExpr, column_refs, eval};
use coordinator_plan::{PlanNode, SortingKeyScan};
use coordinator_storage::{RowLocator, ScanRequest, VectorAddress};
use coordinator_types::{Error, NullOrder, Result, Row, SortOrder, Value, truth, value_bytes};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::{Reservation, row_bytes};
use crate::ops::scan::prepare_scan;
use crate::row::resolve_base_table;
use crate::runtime::Runtime;

use super::ctx::WorkerCtx;
use super::cursor::{ParallelCursor, State};
use super::morsels::{Exchange, Finished, MorselSource, Outcome, Shared, Workers, guarded};
use super::place;
use super::segment::{Segment, Step, Top};

pub(crate) fn candidate_explain<'a>(
    input: &'a PlanNode,
    env: Env<'a>,
    outer: &'a [Value],
    rt: &mut Runtime,
) -> Result<Option<(String, VectorStats)>> {
    if !outer.is_empty() {
        return Ok(None);
    }
    let Some((segment, leaf)) = Segment::split(input) else {
        return Ok(None);
    };
    let Some((scan, _)) = CandidatePlan::new(&segment, leaf) else {
        return Ok(None);
    };
    let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
    let (probe, kind) = if let Some(probe) = &scan.text {
        (probe.index, "Full-text index")
    } else {
        (
            scan.vector
                .as_ref()
                .expect("candidate scan has a probe")
                .index,
            "Vector index",
        )
    };
    let name = def
        .skipping_indexes()
        .iter()
        .find(|index| index.id == probe)
        .map(|index| format!("{kind} {}.{}", scan.table, index.name))
        .unwrap_or_else(|| format!("{kind} {}.unknown", scan.table));
    let mut cursor = ParallelCursor {
        input,
        env,
        outer,
        state: State::Pending,
        held: Vec::new(),
    };
    let Some(state) = cursor.start_candidates(&segment, leaf, rt)? else {
        return Ok(None);
    };
    let State::Candidates { stats, .. } = state else {
        return Ok(None);
    };
    let name = if stats.exact {
        name.replacen("Vector index", "Exact vector scan", 1)
    } else {
        name
    };
    Ok(Some((name, stats)))
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct VectorStats {
    pub candidates: u64,
    pub rescored: u64,
    pub after_filter: u64,
    pub materialized_granules: u64,
    pub search_rounds: u64,
    pub exact: bool,
    pub selectivity: Option<f64>,
}

const AUTO_PREFILTER_SELECTIVITY: f64 = 0.01;

fn automatic_candidates(base: u64, retain: usize, selectivity: f64, rows: Option<u64>) -> u64 {
    let needed = (retain as f64 * 1.5 / selectivity).ceil();
    let estimated = if needed.is_finite() && needed < u64::MAX as f64 {
        needed as u64
    } else {
        u64::MAX
    };
    let limit = base.max(estimated);
    rows.map_or(limit, |rows| limit.min(rows.max(base)))
}

fn candidate_filter(plan: &CandidatePlan) -> Option<EvalExpr> {
    let mut filters = plan.filters.iter().cloned();
    let mut predicate = filters.next()?;
    for next in filters {
        predicate = EvalExpr::And(Box::new(predicate), Box::new(next));
    }
    Some(predicate)
}

#[derive(Clone)]
pub(super) struct CandidatePlan {
    filters: Vec<EvalExpr>,
    project: Vec<EvalExpr>,
    filter_columns: Vec<usize>,
    output_columns: Vec<usize>,
    score_output: Option<usize>,
    score_column: Option<usize>,
    /** Hidden register index (`def.columns.len()`) receiving packed `RowLocator` when enabled. */
    locator_slot: Option<usize>,
    retain: usize,
    order: SortOrder,
}

impl CandidatePlan {
    fn new<'a>(segment: &Segment, leaf: &'a PlanNode) -> Option<(&'a SortingKeyScan, Self)> {
        let PlanNode::SortingKeyScan(scan) = leaf else {
            return None;
        };
        if scan.vector.is_none() && scan.text.is_none() {
            return None;
        }
        let Top::Sort {
            keys,
            retain: Some(retain),
            ..
        } = &segment.top
        else {
            return None;
        };
        let [key] = keys.as_slice() else {
            return None;
        };
        let Some((Step::Project { exprs: project, .. }, filters)) = segment.steps.split_last()
        else {
            return None;
        };
        let EvalExpr::Column(output) = &key.expr else {
            return None;
        };
        project.get(*output)?;
        let mut predicates =
            Vec::with_capacity(filters.len() + usize::from(scan.prewhere.is_some()));
        let mut filter_columns = Vec::new();
        if let Some(prewhere) = &scan.prewhere {
            filter_columns.extend(column_refs(prewhere));
            predicates.push(prewhere.clone());
        }
        for step in filters {
            let Step::Filter(predicate) = step else {
                return None;
            };
            filter_columns.extend(column_refs(predicate));
            predicates.push(predicate.clone());
        }
        let locator_slot = scan.include_row_locator.then_some(scan.column_count);
        filter_columns.sort_unstable();
        filter_columns.dedup();
        if let Some(slot) = locator_slot {
            filter_columns.retain(|&col| col != slot);
        }
        let score_output = (scan.text.is_some() || scan.vector.is_some()).then_some(*output);
        let mut output_columns = Vec::new();
        for (pos, expression) in project.iter().enumerate() {
            if score_output == Some(pos) {
                continue;
            }
            output_columns.extend(column_refs(expression));
        }
        output_columns.sort_unstable();
        output_columns.dedup();
        if let Some(slot) = locator_slot {
            output_columns.retain(|&col| col != slot);
        }
        let score_column = if scan.text.is_some() {
            match project.get(*output) {
                Some(EvalExpr::Func { args, .. }) => match args.first() {
                    Some(EvalExpr::Column(col)) => Some(*col),
                    _ => None,
                },
                _ => None,
            }
        } else {
            None
        };
        Some((
            scan,
            Self {
                filters: predicates,
                project: project.clone(),
                filter_columns,
                output_columns,
                score_output,
                score_column,
                locator_slot,
                retain: *retain,
                order: SortOrder {
                    descending: key.desc,
                    nulls_first: key.nulls_sort_first(),
                    collation: key.collation,
                },
            },
        ))
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct CandidateScore {
    address: VectorAddress,
    distance: f64,
    sequence: u128,
    order: SortOrder,
}

impl CandidateScore {
    fn output_cmp(&self, other: &Self) -> std::cmp::Ordering {
        let nan = match self.order.null_order() {
            NullOrder::Greatest => std::cmp::Ordering::Greater,
            NullOrder::Least => std::cmp::Ordering::Less,
        };
        let order = match (self.distance.is_nan(), other.distance.is_nan()) {
            (false, false) => self
                .distance
                .partial_cmp(&other.distance)
                .unwrap_or(std::cmp::Ordering::Equal),
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => nan,
            (false, true) => nan.reverse(),
        };
        let order = if self.order.descending {
            order.reverse()
        } else {
            order
        };
        order.then(self.sequence.cmp(&other.sequence))
    }
}

impl PartialEq for CandidateScore {
    fn eq(&self, other: &Self) -> bool {
        self.output_cmp(other).is_eq()
    }
}
impl Eq for CandidateScore {}
impl PartialOrd for CandidateScore {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for CandidateScore {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.output_cmp(other)
    }
}

struct CandidateTopK {
    heap: BinaryHeap<CandidateScore>,
    retain: usize,
}

impl CandidateTopK {
    fn new(retain: usize) -> Self {
        Self {
            heap: BinaryHeap::new(),
            retain,
        }
    }

    fn offer(&mut self, candidate: CandidateScore) -> Option<CandidateScore> {
        if self.retain == 0 {
            return Some(candidate);
        }
        if self.heap.len() < self.retain {
            self.heap.push(candidate);
            return None;
        }
        if self.heap.peek().is_some_and(|last| candidate < *last) {
            let last = self.heap.pop().expect("full top-k heap is not empty");
            self.heap.push(candidate);
            return Some(last);
        }
        Some(candidate)
    }

    fn into_sorted(mut self) -> Vec<CandidateScore> {
        let mut items: Vec<_> = self.heap.drain().collect();
        items.sort_unstable_by(CandidateScore::output_cmp);
        items
    }
}

impl<'e> ParallelCursor<'e> {
    pub(super) fn start_candidates(
        &mut self,
        segment: &Segment,
        leaf: &PlanNode,
        rt: &mut Runtime,
    ) -> Result<Option<State<'e>>> {
        let Some((scan, plan)) = CandidatePlan::new(segment, leaf) else {
            return Ok(None);
        };
        let env = self.env;
        let def = resolve_base_table(env.catalog, scan.db, &scan.table)?;
        let settings = rt.query_settings().clone();
        let bm25_global_stats = rt.bm25_global_stats().cloned();
        let prepared = {
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: self.outer,
            };
            prepare_scan(
                scan,
                &mut ctx,
                self.outer,
                &settings,
                Some(def),
                bm25_global_stats.as_deref(),
            )?
        };
        let Some(mut prepared) =
            prepared.filter(|prepared| prepared.vector.is_some() || prepared.text.is_some())
        else {
            return Ok(None);
        };
        let table = env.storage.table(env.catalog, scan.db, def)?;
        let total_rows = table.total_rows(env.storage.read(scan.db)?)?;
        let predicate = candidate_filter(&plan);
        let inline_filter = table.supports_inline_candidate_filter();
        let automatic = scan.vector.is_some()
            && settings.vector_search_filter_strategy == crate::VectorFilterStrategy::Auto;
        let mut selectivity = None;
        let runtime_filters = rt.resolve_runtime_filters(&scan.runtime_filters);
        if automatic && !inline_filter && !plan.filters.is_empty() {
            let ranges = prepared.ranges();
            let request = ScanRequest {
                columns: scan.columns.as_deref(),
                prewhere: predicate.as_ref(),
                key_ranges: &ranges,
                projection_ranges: &prepared.projection_ranges(),
                indexes: &scan.indexes,
                partition_filter: &scan.partition_filter,
                vector: None,
                text: None,
                qbit: None,
                null_maps: &scan.null_maps,
                lengths: &scan.lengths,
                probe_read_ahead: false,
                include_row_locator: false,
                runtime_filters: &runtime_filters,
                metrics: None,
                final_merge: scan.final_merge,
            };
            selectivity = table.sample_filter(env.storage.read(scan.db)?, &request)?;
            if let Some(fraction) = selectivity {
                let vector = prepared.vector.as_mut().expect("automatic vector scan");
                if fraction <= AUTO_PREFILTER_SELECTIVITY {
                    vector.exact = true;
                } else {
                    vector.candidates =
                        automatic_candidates(vector.candidates, plan.retain, fraction, total_rows);
                }
            }
        }
        let profile_node = rt.profiler().and_then(|p| p.current_node());
        let scan_metrics = rt.profiler().map(|_| {
            profile_node
                .as_ref()
                .and_then(|node| node.scan_metrics())
                .unwrap_or_else(|| Arc::new(coordinator_storage::ScanMetrics::new()))
        });
        let mut search_rounds = 0;
        let (shared, winners, mut stats) = loop {
            search_rounds += 1;
            let ranges = prepared.ranges();
            let request = ScanRequest {
                columns: scan.columns.as_deref(),
                prewhere: if inline_filter
                    || prepared.vector.as_ref().is_some_and(|probe| probe.exact)
                {
                    predicate.as_ref().or(scan.prewhere.as_ref())
                } else {
                    scan.prewhere.as_ref()
                },
                key_ranges: &ranges,
                projection_ranges: &prepared.projection_ranges(),
                indexes: &scan.indexes,
                partition_filter: &scan.partition_filter,
                vector: prepared.vector(),
                text: prepared.text(),
                qbit: None,
                null_maps: &scan.null_maps,
                lengths: &scan.lengths,
                probe_read_ahead: false,
                include_row_locator: scan.include_row_locator,
                runtime_filters: &runtime_filters,
                metrics: scan_metrics.as_ref(),
                final_merge: scan.final_merge,
            };
            let Some(morsels) = table.parallel_vector_scan(
                env.storage.read(scan.db)?,
                &request,
                settings.merge_min_rows_per_task,
            )?
            else {
                return Ok(None);
            };
            if let Some(m) = &scan_metrics {
                if let Some(node) = &profile_node {
                    node.attach_scan_metrics_if_empty(Arc::clone(m));
                }
                m.add_search_rounds(1);
            }
            if morsels.len() == 0 {
                rt.process_total_rows(total_rows);
                return Ok(Some(State::Candidates {
                    rows: Vec::new().into_iter(),
                    stats: VectorStats {
                        search_rounds,
                        exact: prepared.vector.as_ref().is_some_and(|probe| probe.exact),
                        selectivity,
                        ..VectorStats::default()
                    },
                }));
            }
            let requested = settings.workers();
            let threads = if requested > 1 {
                requested.min(crate::worker::WorkerPool::capacity().max(1))
            } else {
                requested
            }
            .min(morsels.len());
            let (max_read_rows, read_rows_baseline, statement_read_rows, quota_budget) =
                rt.parallel_read_limits();
            let shared = Arc::new(Shared {
                session: rt.worker_session(),
                now_ns: rt.now_ns(),
                strings: None,
                segment: segment.clone(),
                scalar_subqueries: None,
                window: 0,
                morsels: MorselSource::Vector(morsels),
                candidate: Some(plan.clone()),
                next: AtomicUsize::new(0),
                cancel: AtomicBool::new(false),
                failed_at: AtomicUsize::new(usize::MAX),
                memory: rt.memory().clone(),
                process: rt.query_status(),
                profile_node: rt.profiler().and_then(|p| p.current_node()),
                total_rows,
                deadline: rt.deadline(),
                max_read_rows,
                read_rows_baseline,
                statement_read_rows,
                quota_budget,
                spill: None,
                ordered: false,
                ordered_morsels: false,
                routing: Default::default(),
                worker_budget: 0,
                exchange: Mutex::new(Exchange {
                    base: 0,
                    slots: VecDeque::new(),
                    fatal_error: None,
                }),
                space: Condvar::new(),
                ready: Condvar::new(),
            });
            let finished = if threads <= 1 {
                let mut ctx = WorkerCtx::new(0)
                    .with_session(&shared.session)
                    .with_now_ns(shared.now_ns)
                    .with_resources(
                        shared.memory.clone(),
                        shared.deadline,
                        shared.process.clone(),
                    );
                let (outcome, error) = candidate_worker(&shared, &mut ctx);
                if let Some((_, error)) = error {
                    return Err(error);
                }
                vec![outcome]
            } else if let Some(workers) = Workers::spawn(&shared, threads, None) {
                workers.finish()?
            } else {
                let mut ctx = WorkerCtx::new(0)
                    .with_session(&shared.session)
                    .with_now_ns(shared.now_ns)
                    .with_resources(
                        shared.memory.clone(),
                        shared.deadline,
                        shared.process.clone(),
                    );
                let (outcome, error) = candidate_worker(&shared, &mut ctx);
                if let Some((_, error)) = error {
                    return Err(error);
                }
                vec![outcome]
            };
            let plan = shared
                .candidate
                .as_ref()
                .expect("candidate plan is present");
            let mut global = CandidateTopK::new(plan.retain);
            let mut global_held = Reservation::batched(rt.memory());
            let mut stats = VectorStats::default();
            for finished in finished {
                let Outcome::Candidates {
                    items,
                    stats: worker,
                    mut held,
                } = finished
                else {
                    continue;
                };
                stats.candidates += worker.candidates;
                stats.rescored += worker.rescored;
                stats.after_filter += worker.after_filter;
                for candidate in items {
                    global_held.grow(size_of::<CandidateScore>() as u64)?;
                    if global.offer(candidate).is_some() {
                        global_held.shrink(size_of::<CandidateScore>() as u64);
                    }
                    held.shrink(size_of::<CandidateScore>() as u64);
                }
            }
            let winners = global.into_sorted();
            global_held.settle();
            let MorselSource::Vector(morsels) = &shared.morsels else {
                unreachable!("candidate source is vector")
            };
            let expand = !morsels.inline_filter_applied()
                && automatic
                && prepared.vector.as_ref().is_some_and(|probe| !probe.exact)
                && winners.len() < plan.retain;
            if expand {
                if let Some(next) = morsels.next_candidate_limit() {
                    prepared.vector.as_mut().expect("vector probe").candidates = next;
                    continue;
                }
                prepared.vector.as_mut().expect("vector probe").exact = true;
                continue;
            }
            stats.search_rounds = search_rounds;
            stats.exact = prepared.vector.as_ref().is_some_and(|probe| probe.exact);
            stats.selectivity = selectivity;
            rt.process_total_rows(shared.total_rows);
            break (shared, winners, stats);
        };
        let plan = shared
            .candidate
            .as_ref()
            .expect("candidate plan is present");
        let MorselSource::Vector(morsels) = &shared.morsels else {
            unreachable!("candidate source is vector")
        };
        let locators = if plan.locator_slot.is_some() {
            let mut locs = Vec::with_capacity(winners.len());
            for winner in &winners {
                let Some(locator) = morsels.row_locator(winner.address) else {
                    return Ok(None);
                };
                locs.push(locator);
            }
            Some(locs)
        } else {
            None
        };
        let addresses: Vec<_> = winners.iter().map(|winner| winner.address).collect();
        let address_count = addresses.len();
        stats.materialized_granules = morsels.materialization_granules(&addresses);
        let mut materialization =
            morsels.materialize(&addresses, &plan.output_columns, rt.memory())?;
        let mut final_held = Reservation::batched(rt.memory());
        let locator_bytes = locators
            .as_ref()
            .map_or(0, |locs| locs.len() * size_of::<RowLocator>());
        final_held.grow(
            (address_count * (size_of::<VectorAddress>() + size_of::<(VectorAddress, usize)>())
                + locator_bytes) as u64,
        )?;
        let mut positions = HashMap::with_capacity(address_count);
        for (position, address) in addresses.into_iter().enumerate() {
            if positions.insert(address, position).is_some() {
                return Err(Error::internal("duplicate vector candidate address"));
            }
        }
        let mut rows = HashMap::with_capacity(positions.len());
        while let Some((address, row)) = materialization.next_addressed_row()? {
            rt.check_deadline()?;
            let position = positions.remove(&address).ok_or_else(|| {
                Error::internal("materialized a row outside the vector global top-k")
            })?;
            let bytes = row_bytes(&row);
            if let Some(process) = &shared.process {
                process.add_read(1, bytes);
            }
            final_held.grow(bytes + size_of::<(usize, Row)>() as u64)?;
            rows.insert(position, row);
        }
        if !positions.is_empty() {
            return Err(Error::internal(
                "vector materialization omitted a global top-k row",
            ));
        }
        final_held.shrink(
            (address_count * (size_of::<VectorAddress>() + size_of::<(VectorAddress, usize)>()))
                as u64,
        );
        let bm25_target =
            if let (Some(col), Some(text_probe)) = (plan.score_column, prepared.text()) {
                Some((col, text_probe.query.as_bytes().to_vec()))
            } else {
                None
            };
        let score_slot = match plan.locator_slot {
            Some(loc_slot) => loc_slot + 1,
            None => rows.values().next().map_or(def.columns.len(), Vec::len),
        };
        let mut rewritten_project = plan.project.clone();
        if let Some((bm25_col, ref query_bytes)) = bm25_target {
            let mut probe_ctx = EvalCtx {
                rt,
                env,
                outer: self.outer,
            };
            for expression in &mut rewritten_project {
                coordinator_expr::replace_expr(expression, &mut |node| {
                    let EvalExpr::Func { kernel, args, .. } = node else {
                        return None;
                    };
                    let (name, _, _) = kernel.signature()?;
                    if name != "bm25" || args.len() != 2 {
                        return None;
                    }
                    if !matches!(args[0], EvalExpr::Column(c) if c == bm25_col) {
                        return None;
                    }
                    if let Ok(Value::String(bytes)) = eval(&args[1], &[], &mut probe_ctx)
                        && bytes.as_ref() == query_bytes.as_slice()
                    {
                        return Some(EvalExpr::Column(score_slot));
                    }
                    None
                });
            }
        }
        let mut output = Vec::with_capacity(winners.len());
        for (position, winner) in winners.iter().enumerate() {
            let mut row = rows
                .remove(&position)
                .expect("every winner was materialized");
            final_held.shrink(row_bytes(&row) + size_of::<(usize, Row)>() as u64);
            if let (Some(loc_slot), Some(locs)) = (plan.locator_slot, locators.as_ref()) {
                if row.len() < loc_slot {
                    row.resize(loc_slot, Value::Null);
                }
                let packed = Value::from_u128(locs[position].to_u128());
                if row.len() == loc_slot {
                    row.push(packed);
                } else {
                    row[loc_slot] = packed;
                }
            }
            if bm25_target.is_some() {
                if row.len() < score_slot {
                    row.resize(score_slot, Value::Null);
                }
                if row.len() == score_slot {
                    row.push(Value::Float64(winner.distance));
                } else {
                    row[score_slot] = Value::Float64(winner.distance);
                }
            }
            let mut projected = Vec::with_capacity(rewritten_project.len());
            let mut ctx = EvalCtx {
                rt,
                env,
                outer: &row,
            };
            for (position, expression) in rewritten_project.iter().enumerate() {
                if plan.score_output == Some(position) {
                    projected.push(Value::Float64(winner.distance));
                } else {
                    projected.push(eval(expression, &row, &mut ctx)?);
                }
            }
            final_held.grow(row_bytes(&projected))?;
            output.push(projected);
        }
        if locator_bytes > 0 {
            final_held.shrink(locator_bytes as u64);
        }
        final_held.settle();
        self.held.push(final_held);
        Ok(Some(State::Candidates {
            rows: output.into_iter(),
            stats,
        }))
    }
}

pub(super) fn candidate_worker(shared: &Shared, ctx: &mut WorkerCtx) -> Finished {
    let plan = shared
        .candidate
        .as_ref()
        .expect("candidate worker has a candidate plan");
    let MorselSource::Vector(morsels) = &shared.morsels else {
        return (
            Outcome::Rows,
            Some((
                u128::MAX,
                Error::internal("candidate worker has row morsels"),
            )),
        );
    };
    let mut held = Reservation::batched(&shared.memory);
    let mut top = CandidateTopK::new(plan.retain);
    let mut stats = VectorStats::default();
    let mut error = None;
    while let Some(m) = shared.claim() {
        let failed = guarded(|| {
            let skip_filters = morsels.inline_filter_applied();
            let filter_cols: &[usize] = if skip_filters {
                &[]
            } else {
                &plan.filter_columns
            };
            let mut cursor = morsels
                .open_candidates(m, filter_cols, &shared.memory)
                .map_err(|error| (0, error))?;
            let mut position = 0u64;
            loop {
                shared.check_deadline().map_err(|error| (position, error))?;
                if shared.abandons(m) {
                    return Ok(());
                }
                let Some(candidate) = cursor.next_candidate().map_err(|error| (position, error))?
                else {
                    return Ok(());
                };
                stats.candidates += 1;
                stats.rescored += 1;
                if let Some(process) = &shared.process {
                    process.add_read(
                        1,
                        candidate.row.iter().map(value_bytes).sum::<usize>() as u64,
                    );
                }
                let mut keep = true;
                if !skip_filters {
                    for predicate in &plan.filters {
                        if truth(
                            &eval(predicate, &candidate.row, ctx)
                                .map_err(|error| (position, error))?,
                        ) != Some(true)
                        {
                            keep = false;
                            break;
                        }
                    }
                }
                if keep {
                    stats.after_filter += 1;
                    let score = CandidateScore {
                        address: candidate.address,
                        distance: candidate.distance,
                        sequence: place(m, position),
                        order: plan.order,
                    };
                    held.grow(size_of::<CandidateScore>() as u64)
                        .map_err(|error| (position, error))?;
                    if top.offer(score).is_some() {
                        held.shrink(size_of::<CandidateScore>() as u64);
                    }
                }
                position += 1;
            }
        });
        if let Some((position, failure)) = failed {
            shared.failed_at.fetch_min(m, Atomic::Relaxed);
            error = Some((place(m, position), failure));
            break;
        }
    }
    morsels.rows_after_filter(stats.after_filter);
    held.settle();
    (
        Outcome::Candidates {
            items: top.into_sorted(),
            stats,
            held,
        },
        error,
    )
}
