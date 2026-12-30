/*!
 * Unified multi-stage distributed DAG planner over compiled [`Plan`] trees.
 *
 * Transforms any single-node [`Plan`] (after view expansion, type/expression binding, and
 * single-use CTE inlining) into a deterministic [`DistributedDag`] of parallel execution
 * stages connected by typed [`PlanNode::ExchangeScan`] boundaries:
 * - Bottom-up [`Distribution`] propagation (`Single`, `Replicated`, `Arbitrary`,
 *   `HashPartitioned`) eliminates redundant shuffles on co-located chains (e.g. star joins
 *   and `JOIN -> GROUP BY` / `GROUP BY -> WINDOW` sharing partition keys).
 * - Universal two-phase aggregation (`AggregatePhase::Partial -> Exchange -> AggregatePhase::Final`)
 *   reuses every accumulator's `write_state`/`merge_state` contract so billions of rows
 *   collapse locally on each shard before crossing the network.
 * - Multi-reference materialized CTEs and uncorrelated expression subqueries become shared
 *   upstream DAG stages with multi-target fan-out ([`StageOutput::Distribute`]).
 * - Non-parallelizable operators (recursive CTEs, global unpartitioned windows, correlated
 *   sharded subqueries) cut cleanly to [`StagePlacement::CoordinatorOnly`] only at that
 *   operator while preserving full cluster parallelism for every upstream subtree.
 */

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_columns::{Block, BlockSchema, NullKeyPolicy};
use coordinator_expr::{EvalExpr, SortKey, expression_type};
use coordinator_storage::TableStatsSnapshot;
use coordinator_types::{
    Collation, DataType, DatabaseId, Error, ErrorCode, Result, SortOrder, SupertypeMode,
    least_supertype,
};

use crate::limit::{RowBound, RowCount};
use crate::plan::{
    Aggregate, AggregatePhase, CtePlan, Join, JoinStrategy, JoinType, LateralRight, Plan, PlanNode,
    SetOpKind, SortLimit,
};

/** Default estimated byte size for a table missing from [`ClusterStats`] (forces Hash Shuffle). */
const UNKNOWN_TABLE_EST_BYTES: u64 = u64::MAX / 4;

/** Default broadcast threshold (16 MiB) when no cluster override is supplied. */
pub const DEFAULT_DAG_BROADCAST_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;

/**
 * Cluster-wide row and byte totals per lowercase `(database_name, table_name)` collected
 * once by the coordinator and passed identically to every worker for deterministic planning.
 */
pub type ClusterStats = BTreeMap<(String, String), TableStatsSnapshot>;

/** Execution mode policy controlling distributed `JOIN` strategy inside [`DagPlanConfig`]. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum DagJoinMode {
    /** Choose Broadcast Join below `broadcast_threshold_bytes`, Hash-Partitioned Shuffle above. */
    #[default]
    Auto,
    /** Always use Hash-Partitioned Shuffle for eligible equi-joins (never Broadcast). */
    Shuffle,
    /** Prefer Broadcast Join whenever the join flavor permits replicating one side. */
    Broadcast,
}

/** Execution mode policy controlling distributed `GROUP BY` strategy inside [`DagPlanConfig`]. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum DagGroupByMode {
    /** Use two-phase Partial->Final when decomposable, else Hash-Partitioned Shuffle. */
    #[default]
    Auto,
    /** Always Hash-Partition before aggregation (skipping Partial pre-aggregation). */
    Shuffle,
}

/** Deterministic planning knobs shared between coordinator and every worker shard. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DagPlanConfig {
    /** Total number of live shards participating in `AllShards` stages (`>= 1`). */
    pub shard_count: usize,
    /** Maximum estimated bytes of a join build side eligible for Broadcast Join. */
    pub broadcast_threshold_bytes: u64,
    /** Policy for distributed `JOIN` planning. */
    pub join_mode: DagJoinMode,
    /** Policy for distributed `GROUP BY` planning. */
    pub group_by_mode: DagGroupByMode,
    /** Deterministic CBO and runtime-filter planning knobs shared by all shards. */
    pub optimizer: crate::PlannerSettings,
}

impl Default for DagPlanConfig {
    fn default() -> Self {
        Self {
            shard_count: 1,
            broadcast_threshold_bytes: DEFAULT_DAG_BROADCAST_THRESHOLD_BYTES,
            join_mode: DagJoinMode::Auto,
            group_by_mode: DagGroupByMode::Auto,
            optimizer: crate::PlannerSettings::default(),
        }
    }
}

/** One key column specification inside [`Distribution::HashPartitioned`]. */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PartitionKeySpec {
    /** Zero-based column index in the current node's output row. */
    pub column: usize,
    /** Static column type used for hash encoding alignment. */
    pub data_type: DataType,
    /** Collation used when hashing string keys. */
    pub collation: Collation,
}

/** Physical data distribution property of an operator's output stream across the cluster. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Distribution {
    /** Exists only on the coordinator node (`system.*`, global operators). */
    Single,
    /** Identical full copy available on every shard (`Values`, `SingleRow`, Broadcast). */
    Replicated,
    /** Horizontally sharded across all shards with unknown key affinity. */
    Arbitrary,
    /** Co-located across all shards by deterministic `SipHasher13` on `keys`. */
    HashPartitioned {
        keys: Vec<PartitionKeySpec>,
        null_policy: NullKeyPolicy,
    },
}

impl Distribution {
    /** Whether every row lives on `AllShards` (rather than solely on the coordinator). */
    pub fn is_distributed(&self) -> bool {
        matches!(self, Self::Arbitrary | Self::HashPartitioned { .. })
    }
}

/** Where a [`DagStage`] executes across the cluster. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StagePlacement {
    /** Runs in parallel on every live shard (local + remote shards). */
    AllShards,
    /** Runs solely on the coordinator node. */
    CoordinatorOnly,
}

impl StagePlacement {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AllShards => "AllShards",
            Self::CoordinatorOnly => "CoordinatorOnly",
        }
    }
}

/** Routing strategy for one downstream exchange channel produced by a [`DagStage`]. */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ExchangeRouting {
    /** Replicate every produced block to every target node of `target_placement`. */
    Broadcast,
    /** Hash-partition each produced block across target shards by `key_columns`. */
    HashPartition {
        key_columns: Vec<usize>,
        key_collations: Vec<Collation>,
        null_policy: NullKeyPolicy,
        /** Optional leading column count to emit (drops trailing computed key columns zero-copy). */
        emit_columns: Option<usize>,
    },
}

/** One downstream exchange inbox fed by a [`DagStage`]. */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OutputChannel {
    /** Target inbox slot prepared on destination node(s). */
    pub input_idx: u16,
    /** Whether the receiver lives on every shard or solely on the coordinator. */
    pub target_placement: StagePlacement,
    /** Routing mode (`Broadcast` or `HashPartition`). */
    pub routing: ExchangeRouting,
    /** Static column types written into `input_idx` (after any `emit_columns` truncation). */
    pub schema: Vec<DataType>,
}

/** Sort key descriptor for final coordinator streaming k-way merge (`Gather`). */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GatherSortKey {
    pub column: usize,
    pub order: SortOrder,
    pub collation: Collation,
}

/** How a [`DagStage`] delivers its output blocks. */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StageOutput {
    /** Push blocks p2p into one or more downstream `ExchangeHub` inboxes. */
    Distribute(Vec<OutputChannel>),
    /** Final root stage: stream blocks to the coordinator's `GatherStream`. */
    Gather {
        order_by: Vec<GatherSortKey>,
        limit: Option<u64>,
        offset: u64,
        with_ties: bool,
        /** Number of leading user-visible columns (trailing hidden sort keys are sliced off). */
        visible_columns: usize,
    },
}

/** Metadata of one prepared `ExchangeHub` inbox consumed by a [`DagStage`]. */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StageInput {
    pub input_idx: u16,
    pub upstream_stage: u16,
    pub upstream_placement: StagePlacement,
    pub types: Vec<DataType>,
}

/** One executable stage fragment inside a [`DistributedDag`]. */
#[derive(Debug, Clone)]
pub struct DagStage {
    /** Zero-based monotonic stage identifier. */
    pub id: u16,
    /** Topological wave depth (`0` = leaves, `max(upstream.wave) + 1` for consumers). */
    pub wave: u16,
    /** Whether this stage executes on all shards or only on the coordinator. */
    pub placement: StagePlacement,
    /** Executable operator tree for this stage (with [`PlanNode::ExchangeScan`] leaves). */
    pub root: PlanNode,
    /** Upstream exchange inboxes consumed by this stage's [`PlanNode::ExchangeScan`] leaves. */
    pub inputs: Vec<StageInput>,
    /** Downstream exchange distribution or final coordinator gather. */
    pub output: StageOutput,
    /** Static output column types emitted by `root`. */
    pub output_types: Vec<DataType>,
    /** Output column names (populated for the root stage; synthetic `c0..` for intermediates). */
    pub output_columns: Vec<String>,
}

/** Complete multi-stage distributed execution plan sliced from one compiled [`Plan`]. */
#[derive(Debug, Clone)]
pub struct DistributedDag {
    /** All stages ordered deterministically by `(wave, id)`. */
    pub stages: Vec<DagStage>,
    /** Identifier of the final root stage producing the query answer. */
    pub root_stage: u16,
    /** Total number of topological waves (`max_wave + 1`). */
    pub total_waves: u16,
    /** User-visible result column names of the top-level query. */
    pub result_columns: Vec<String>,
    /** User-visible result column types of the top-level query. */
    pub result_types: Vec<DataType>,
    /** Shared compiled CTE side-table (retained only for any recursive CTEs on CoordinatorOnly). */
    pub ctes: Vec<CtePlan>,
    /** Shared expression subqueries (with distributed uncorrelated subplans rewritten to `ExchangeScan`). */
    pub subqueries: Vec<crate::plan::SubPlan>,
    /** Shared generated-column programs from the base plan. */
    pub generated: Vec<crate::plan::TableGenerated>,
    /** Deterministic 64-bit structural fingerprint verified by every worker before execution. */
    pub plan_fingerprint: u64,
}

impl DistributedDag {
    /** Look up stage metadata and operator tree by `stage_id`. */
    pub fn stage(&self, stage_id: u16) -> Option<&DagStage> {
        self.stages.iter().find(|s| s.id == stage_id)
    }

    /**
     * Extract a standalone executable [`Plan`] for `stage_id`, ready to pass directly into
     * `StreamingExecutor::execute_blocks` with the stage's `ExchangeSource` attached.
     */
    pub fn stage_plan(&self, stage_id: u16) -> Result<Plan> {
        let stage = self.stage(stage_id).ok_or_else(|| {
            Error::internal(format!(
                "distributed DAG does not contain stage_id {stage_id}"
            ))
        })?;
        Ok(Plan {
            root: stage.root.clone(),
            result_columns: stage.output_columns.clone(),
            result_types: stage.output_types.clone(),
            ctes: self.ctes.clone(),
            subqueries: self.subqueries.clone(),
            mutates: false,
            generated: self.generated.clone(),
            triggers: Vec::new(),
        })
    }

    /** Whether the query has a single `AllShards` stage with no intermediate exchanges. */
    pub fn is_single_stage_gather(&self) -> bool {
        self.stages.len() == 1
            && self.stages[0].inputs.is_empty()
            && self.stages[0].placement == StagePlacement::AllShards
            && matches!(self.stages[0].output, StageOutput::Gather { .. })
    }

    /** Whether the entire query collapsed to a single `CoordinatorOnly` stage. */
    pub fn is_coordinator_only(&self) -> bool {
        self.stages.len() == 1 && self.stages[0].placement == StagePlacement::CoordinatorOnly
    }
}

/** Internal annotated subtree returned by bottom-up distribution planning. */
struct PlannedSubtree {
    node: PlanNode,
    types: Vec<DataType>,
    dist: Distribution,
    est_bytes: u64,
    /** Exchange inputs referenced directly inside `node` (not yet wrapped into a finished stage). */
    inputs: Vec<StageInput>,
    /** Uncorrelated subquery IDs referenced by `EvalExpr` inside `node`. */
    referenced_subqueries: BTreeSet<usize>,
}

/** Mutable builder state accumulating stages, inbox IDs, and shared CTE/subquery cuts. */
struct DagBuilder<'a> {
    catalog: &'a dyn Catalog,
    stats: &'a ClusterStats,
    config: DagPlanConfig,
    ctes: Vec<CtePlan>,
    subqueries: Vec<crate::plan::SubPlan>,
    stages: Vec<DagStage>,
    next_stage_id: u16,
    next_input_idx: u16,
    /** Planned shared stage for each materialized CTE `cte_id` (`(stage_id, types, dist, est_bytes)`). */
    planned_ctes: HashMap<usize, (u16, Vec<DataType>, Distribution, u64)>,
    /** Planned shared stage for each distributed uncorrelated `SubPlan` (`(stage_id, types)`). */
    planned_subqueries: HashMap<usize, (u16, Vec<DataType>)>,
    /** Subquery IDs whose `self.subqueries[id].plan` has already been bound to an `ExchangeScan`. */
    bound_subqueries: BTreeSet<usize>,
}

/**
 * Compile a single-node [`Plan`] into a multi-stage [`DistributedDag`].
 *
 * # Errors
 *
 * Returns an error if a referenced base table cannot be resolved in `catalog` or if a
 * join/set-op key supertype conversion fails.
 */
pub fn build_distributed_dag(
    plan: Plan,
    catalog: &dyn Catalog,
    stats: &ClusterStats,
    config: DagPlanConfig,
) -> Result<DistributedDag> {
    let result_columns = plan.result_columns;
    let result_types = plan.result_types;
    let generated = plan.generated;

    let mut builder = DagBuilder {
        catalog,
        stats,
        config,
        ctes: plan.ctes,
        subqueries: plan.subqueries,
        stages: Vec::new(),
        next_stage_id: 0,
        next_input_idx: 0,
        planned_ctes: HashMap::new(),
        planned_subqueries: HashMap::new(),
        bound_subqueries: BTreeSet::new(),
    };

    // Strip any single-node Parallel wrappers before slicing; we re-apply the local
    // Parallel post-pass cleanly inside every generated stage afterwards.
    let clean_root = strip_parallel(plan.root);
    for cte in &mut builder.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => {
                let taken = std::mem::replace(body, PlanNode::SingleRow);
                *body = strip_parallel(taken);
            }
            CtePlan::Recursive { seed, step, .. } => {
                let s = std::mem::replace(seed, PlanNode::SingleRow);
                *seed = strip_parallel(s);
                let st = std::mem::replace(step, PlanNode::SingleRow);
                *step = strip_parallel(st);
            }
        }
    }
    for sub in &mut builder.subqueries {
        let taken = std::mem::replace(&mut sub.plan, PlanNode::SingleRow);
        sub.plan = strip_parallel(taken);
    }

    // Extract root Gather modifiers (ORDER BY / LIMIT / OFFSET / WITH TIES + trailing column trim)
    // so shards execute local Top-N and stream directly into Coordinator's O(K) GatherStream.
    let (body_node, root_gather) = extract_root_gather(clean_root, result_types.len());

    // Plan the main body bottom-up (uncorrelated subqueries are pre-planned lazily on first
    // reachable reference so dead subqueries never spawn orphan stages).
    let mut planned = builder.plan_node(body_node)?;

    // Attach any uncorrelated subquery broadcasts referenced directly by the root stage.
    builder.attach_subquery_broadcasts(&mut planned)?;

    let root_placement = match planned.dist {
        Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
        Distribution::Arbitrary | Distribution::HashPartitioned { .. } => {
            if builder.config.shard_count <= 1 {
                StagePlacement::CoordinatorOnly
            } else {
                StagePlacement::AllShards
            }
        }
    };

    // Apply local Top-N / Sort / Limit to the root stage and configure GatherStream output.
    let (final_root_node, final_types, final_columns, final_output) = builder.apply_root_gather(
        planned.node,
        planned.types,
        root_placement,
        root_gather,
        &result_columns,
        &result_types,
    )?;

    let root_id = builder.alloc_stage_id();
    let root_stage = DagStage {
        id: root_id,
        wave: 0,
        placement: root_placement,
        root: final_root_node,
        inputs: planned.inputs,
        output: final_output,
        output_types: final_types,
        output_columns: final_columns,
    };
    builder.stages.push(root_stage);

    // Ensure every upstream channel's `target_placement` matches the actual placement of its
    // consuming stage (e.g. when a `Replicated` CTE broadcast collapses to `CoordinatorOnly`
    // via `ensure_single`, `plan_aggregate`, or the root stage) so remote shards never receive
    // unconsumed broadcast frames that would stall backpressure.
    reconcile_channel_placements(&mut builder.stages);

    // Assign topological waves (`wave = 0` for leaves, `max(upstream.wave) + 1` for consumers)
    // and sort stages deterministically by `(wave, id)`.
    let total_waves = assign_waves(&mut builder.stages);

    // Plan intra-stage runtime filters deterministically before intra-shard parallelization
    // so every producer (`Join`) and consumer (`Scan`) strictly live in the same `DagStage`.
    let cluster_provider = crate::ClusterStatsProvider::new(catalog, stats);
    for stage in &mut builder.stages {
        let mut stage_plan = Plan {
            root: std::mem::replace(&mut stage.root, PlanNode::SingleRow),
            result_columns: stage.output_columns.clone(),
            result_types: stage.output_types.clone(),
            ctes: builder.ctes.clone(),
            subqueries: builder.subqueries.clone(),
            mutates: false,
            generated: generated.clone(),
            triggers: Vec::new(),
        };
        let mut next_rf_id = 0u32;
        crate::cbo::plan_runtime_filters_in_node(
            &mut stage_plan.root,
            catalog,
            &cluster_provider,
            config.optimizer,
            &mut next_rf_id,
        );
        crate::compile::parallel::mark_parallel(catalog, &mut stage_plan);
        stage.root = stage_plan.root;
    }

    let plan_fingerprint = compute_dag_fingerprint(
        &builder.stages,
        root_id,
        total_waves,
        &builder.subqueries,
        &builder.ctes,
    );

    Ok(DistributedDag {
        stages: builder.stages,
        root_stage: root_id,
        total_waves,
        result_columns,
        result_types,
        ctes: builder.ctes,
        subqueries: builder.subqueries,
        generated,
        plan_fingerprint,
    })
}

/** Constant root-level `LIMIT` / `OFFSET` and optional `WITH TIES` bounds. */
type RootLimitPlan = (
    Option<u64>,
    u64,
    Vec<SortKey>,
    Option<RowBound>,
    Option<RowBound>,
);

/** Parsed root-level `ORDER BY` + `LIMIT`/`OFFSET`/`WITH TIES` + hidden-sort projection. */
struct RootGatherPlan {
    /** Optional final projection that only drops trailing hidden sort columns (`0..V`). */
    trim_project: Option<(Vec<EvalExpr>, Vec<DataType>)>,
    /** Optional constant `LIMIT` / `OFFSET` + `WITH TIES`. */
    limit: Option<RootLimitPlan>,
    /** Optional root `Sort` node keys & input types. */
    sort: Option<(Vec<DataType>, Vec<SortKey>, Option<SortLimit>)>,
}

/** Peel off root `Project` (pure prefix trim), `Limit` (constant bounds), and `Sort`. */
fn extract_root_gather(mut node: PlanNode, visible_columns: usize) -> (PlanNode, RootGatherPlan) {
    let mut gather = RootGatherPlan {
        trim_project: None,
        limit: None,
        sort: None,
    };

    // Only peel a trailing `Project` when it is a pure prefix slice `[Column(0), ..., Column(V-1)]`
    // dropping hidden ORDER BY keys emitted by an inner Sort/Limit.
    let is_prefix_trim = matches!(
        &node,
        PlanNode::Project { exprs, input, .. }
            if exprs.len() == visible_columns
                && exprs.iter().enumerate().all(|(i, e)| matches!(e, EvalExpr::Column(c) if *c == i))
                && matches!(input.as_ref(), PlanNode::Sort { .. } | PlanNode::Limit { .. })
    );
    if is_prefix_trim
        && let PlanNode::Project {
            input,
            exprs,
            types,
        } = node
    {
        gather.trim_project = Some((exprs, types));
        node = *input;
    }

    // Peel constant `Limit` if both limit and offset are simple non-negative integer head counts
    // and there is no `WITH TIES` (GatherStream stops at exact `limit` without tie lookahead).
    let can_peel_limit = match &node {
        PlanNode::Limit {
            limit,
            offset,
            tie_keys,
            ..
        } => {
            let lim_ok = matches!(limit, None | Some(RowBound::Known(RowCount::Head(_))));
            let off_ok = matches!(offset, None | Some(RowBound::Known(RowCount::Head(_))));
            lim_ok && off_ok && tie_keys.is_empty()
        }
        _ => false,
    };
    if can_peel_limit
        && let PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } = node
    {
        let lim_val = match &limit {
            Some(RowBound::Known(RowCount::Head(n))) => Some(*n),
            _ => None,
        };
        let off_val = match &offset {
            Some(RowBound::Known(RowCount::Head(n))) => *n,
            _ => 0,
        };
        gather.limit = Some((lim_val, off_val, tie_keys, limit, offset));
        node = *input;
    }

    // `assemble_output` places `Limit -> Project(0..V) -> Sort` when hidden ORDER BY columns
    // are combined with a plain `LIMIT` (no `WITH TIES`). Peel that prefix-trim Project here.
    if gather.trim_project.is_none()
        && matches!(
            &node,
            PlanNode::Project { exprs, input, .. }
                if exprs.len() == visible_columns
                    && exprs
                        .iter()
                        .enumerate()
                        .all(|(i, e)| matches!(e, EvalExpr::Column(c) if *c == i))
                    && matches!(input.as_ref(), PlanNode::Sort { .. })
        )
        && let PlanNode::Project {
            input,
            exprs,
            types,
        } = node
    {
        gather.trim_project = Some((exprs, types));
        node = *input;
    }

    // Peel root `Sort` only when every sort key is a bare `Column(i)` so GatherStream can
    // k-way merge directly on output block columns without re-evaluating expressions.
    let can_peel_sort = match &node {
        PlanNode::Sort { keys, .. } => keys.iter().all(|k| matches!(k.expr, EvalExpr::Column(_))),
        _ => false,
    };
    if can_peel_sort
        && let PlanNode::Sort {
            input,
            input_types,
            keys,
            limit,
        } = node
    {
        gather.sort = Some((input_types, keys, limit));
        node = *input;
    }

    // If we peeled a trim_project without finding a peelable Sort underneath (or without either
    // Sort or Limit), restore the Project around `node` so hidden-key trimming is preserved.
    if gather.sort.is_none()
        && let Some((exprs, types)) = gather.trim_project.take()
    {
        node = PlanNode::Project {
            input: Box::new(node),
            exprs,
            types,
        };
    }

    (node, gather)
}

/**
 * Recognize a non-root search top-K chain
 * `Limit(known head limit, optional head offset, no ties) -> [Project]? -> Sort(1 bare key,
 * retain > 0, no ties) -> Project -> Filter* -> SortingKeyScan(vector|text|qbit)`.
 *
 * # Returns
 *
 * `Some(retain)` when the chain should keep a local bounded `Limit -> Sort` on `AllShards`
 * before gathering and globally merging on `CoordinatorOnly`, or `None` otherwise.
 */
fn detect_search_topk_limit(
    input: &PlanNode,
    limit: &Option<RowBound>,
    offset: &Option<RowBound>,
    tie_keys: &[SortKey],
) -> Option<u64> {
    if !tie_keys.is_empty() {
        return None;
    }
    let Some(RowBound::Known(RowCount::Head(lim))) = limit else {
        return None;
    };
    let off = match offset {
        None => 0,
        Some(RowBound::Known(RowCount::Head(off))) => *off,
        _ => return None,
    };
    let local_retain = lim.saturating_add(off);
    if local_retain == 0 {
        return None;
    }
    let maybe_sort = match input {
        PlanNode::Project { input, .. } => input.as_ref(),
        other => other,
    };
    let PlanNode::Sort {
        input: sort_in,
        keys,
        limit: Some(sort_limit),
        ..
    } = maybe_sort
    else {
        return None;
    };
    let [key] = keys.as_slice() else {
        return None;
    };
    if sort_limit.retain == 0 || sort_limit.with_ties || !matches!(key.expr, EvalExpr::Column(_)) {
        return None;
    }
    let PlanNode::Project { input: proj_in, .. } = sort_in.as_ref() else {
        return None;
    };
    let mut leaf = proj_in.as_ref();
    while let PlanNode::Filter { input, .. } = leaf {
        leaf = input.as_ref();
    }
    let PlanNode::SortingKeyScan(scan) = leaf else {
        return None;
    };
    (scan.vector.is_some() || scan.text.is_some() || scan.qbit.is_some()).then_some(local_retain)
}

impl<'a> DagBuilder<'a> {
    fn alloc_stage_id(&mut self) -> u16 {
        let id = self.next_stage_id;
        self.next_stage_id = self
            .next_stage_id
            .checked_add(1)
            .expect("DAG stage_id overflow");
        id
    }

    fn alloc_input_idx(&mut self) -> u16 {
        let idx = self.next_input_idx;
        self.next_input_idx = self
            .next_input_idx
            .checked_add(1)
            .expect("DAG input_idx overflow");
        idx
    }

    fn apply_root_gather(
        &self,
        mut node: PlanNode,
        mut types: Vec<DataType>,
        placement: StagePlacement,
        gather: RootGatherPlan,
        result_columns: &[String],
        result_types: &[DataType],
    ) -> Result<(PlanNode, Vec<DataType>, Vec<String>, StageOutput)> {
        if placement == StagePlacement::CoordinatorOnly {
            // Single coordinator executes Sort/Limit/Project locally without any k-way merge.
            if let Some((input_types, keys, limit)) = gather.sort {
                node = PlanNode::Sort {
                    input: Box::new(node),
                    input_types,
                    keys,
                    limit,
                };
            }
            if let Some((_, _, tie_keys, limit_bound, offset_bound)) = gather.limit {
                node = PlanNode::Limit {
                    input: Box::new(node),
                    limit: limit_bound,
                    offset: offset_bound,
                    tie_keys,
                };
            }
            if let Some((exprs, proj_types)) = gather.trim_project {
                node = PlanNode::Project {
                    input: Box::new(node),
                    exprs,
                    types: proj_types,
                };
            }
            let visible = result_columns.len();
            return Ok((
                node,
                result_types.to_vec(),
                result_columns.to_vec(),
                StageOutput::Gather {
                    order_by: Vec::new(),
                    limit: None,
                    offset: 0,
                    with_ties: false,
                    visible_columns: visible,
                },
            ));
        }

        // AllShards root stage: push bounded local Sort + Limit into each shard so the
        // coordinator's GatherStream only merges at most `(offset + limit)` rows per shard.
        let mut gather_order = Vec::new();
        let mut with_ties = false;
        let (limit_opt, offset) = match &gather.limit {
            Some((lim, off, tie_keys, _, _)) => {
                with_ties = !tie_keys.is_empty();
                (*lim, *off)
            }
            None => (None, 0),
        };
        let shard_retain = limit_opt.map(|l| l.saturating_add(offset));

        if let Some((input_types, keys, orig_sort_limit)) = gather.sort {
            for key in &keys {
                if let EvalExpr::Column(col) = key.expr {
                    let order = SortOrder {
                        descending: key.desc,
                        nulls_first: key.nulls_first.unwrap_or(false),
                        collation: key.collation,
                    };
                    gather_order.push(GatherSortKey {
                        column: col,
                        order,
                        collation: key.collation,
                    });
                }
            }
            let effective_sort_limit = shard_retain
                .map(|retain| SortLimit { retain, with_ties })
                .or(orig_sort_limit);
            types = input_types.clone();
            node = PlanNode::Sort {
                input: Box::new(node),
                input_types,
                keys: keys.clone(),
                limit: effective_sort_limit,
            };
            if let Some(retain) = shard_retain {
                node = PlanNode::Limit {
                    input: Box::new(node),
                    limit: Some(RowBound::Known(RowCount::Head(retain))),
                    offset: None,
                    tie_keys: if with_ties { keys } else { Vec::new() },
                };
            }
        } else if let Some(retain) = shard_retain {
            node = PlanNode::Limit {
                input: Box::new(node),
                limit: Some(RowBound::Known(RowCount::Head(retain))),
                offset: None,
                tie_keys: Vec::new(),
            };
        }

        // Keep any trailing hidden sort columns on the wire until GatherStream finishes k-way merge.
        let visible_columns = result_columns.len();
        let stage_columns: Vec<String> = (0..types.len())
            .map(|i| {
                result_columns
                    .get(i)
                    .cloned()
                    .unwrap_or_else(|| format!("__cdb_dag_sort_{i}"))
            })
            .collect();

        Ok((
            node,
            types,
            stage_columns,
            StageOutput::Gather {
                order_by: gather_order,
                limit: limit_opt,
                offset,
                with_ties,
                visible_columns,
            },
        ))
    }

    /**
     * Lazily pre-plan an uncorrelated `SubPlan` that reads distributed user tables into an
     * upstream stage, so outer stages receive its result via `Broadcast` exchange.
     */
    fn ensure_subquery_preplanned(
        &mut self,
        sub_id: usize,
    ) -> Result<Option<(u16, Vec<DataType>)>> {
        if let Some(existing) = self.planned_subqueries.get(&sub_id) {
            return Ok(Some(existing.clone()));
        }
        let eligible = self.subqueries.get(sub_id).is_some_and(|sub| {
            !sub.correlated
                && !sub.reads_working_table
                && node_touches_user_table(&sub.plan, &self.ctes, &self.subqueries)
        });
        if !eligible {
            return Ok(None);
        }
        let sub_plan = std::mem::replace(&mut self.subqueries[sub_id].plan, PlanNode::SingleRow);
        let sub_types = self.subqueries[sub_id].result_types.clone();
        let mut planned = self.plan_node(sub_plan)?;
        self.attach_subquery_broadcasts(&mut planned)?;
        let placement = match planned.dist {
            Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
            _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
            _ => StagePlacement::AllShards,
        };
        let stage_id = self.finish_stage(planned, placement, Vec::new());
        let entry = (stage_id, sub_types);
        self.planned_subqueries.insert(sub_id, entry.clone());
        Ok(Some(entry))
    }

    /**
     * Attach broadcast exchange channels for any uncorrelated distributed subqueries
     * referenced by `planned`, rewriting those subplans to read their dedicated inbox.
     *
     * When the same `sub_id` is referenced by multiple stages, each subsequent consumer gets
     * a dedicated cloned `SubPlan` entry with its own `input_idx` and rewritten expressions so
     * destructive inbox reads never collide across stages.
     */
    fn attach_subquery_broadcasts(&mut self, planned: &mut PlannedSubtree) -> Result<()> {
        if planned.referenced_subqueries.is_empty() {
            return Ok(());
        }
        let target_placement = match planned.dist {
            Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
            _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
            _ => StagePlacement::AllShards,
        };
        let sub_ids: Vec<usize> = planned.referenced_subqueries.iter().copied().collect();
        for sub_id in sub_ids {
            let Some((upstream_stage, sub_types)) = self.ensure_subquery_preplanned(sub_id)? else {
                continue;
            };
            let input_idx = self.alloc_input_idx();
            let upstream_placement = self.stage_placement(upstream_stage);
            self.add_stage_channel(
                upstream_stage,
                OutputChannel {
                    input_idx,
                    target_placement,
                    routing: ExchangeRouting::Broadcast,
                    schema: sub_types.clone(),
                },
            );
            planned.inputs.push(StageInput {
                input_idx,
                upstream_stage,
                upstream_placement,
                types: sub_types.clone(),
            });
            let scan_node = PlanNode::ExchangeScan {
                input_idx,
                types: sub_types,
            };
            if self.bound_subqueries.insert(sub_id) {
                self.subqueries[sub_id].plan = scan_node;
            } else {
                let mut cloned = self.subqueries[sub_id].clone();
                cloned.plan = scan_node;
                let new_id = self.subqueries.len();
                self.subqueries.push(cloned);
                self.bound_subqueries.insert(new_id);
                rewrite_node_subquery_id(&mut planned.node, sub_id, new_id);
            }
        }
        planned.referenced_subqueries.clear();
        Ok(())
    }

    fn stage_placement(&self, stage_id: u16) -> StagePlacement {
        self.stages
            .iter()
            .find(|s| s.id == stage_id)
            .map(|s| s.placement)
            .unwrap_or(StagePlacement::AllShards)
    }

    fn add_stage_channel(&mut self, stage_id: u16, channel: OutputChannel) {
        if let Some(stage) = self.stages.iter_mut().find(|s| s.id == stage_id) {
            match &mut stage.output {
                StageOutput::Distribute(channels) => channels.push(channel),
                StageOutput::Gather { .. } => {
                    stage.output = StageOutput::Distribute(vec![channel]);
                }
            }
        }
    }

    fn finish_stage(
        &mut self,
        planned: PlannedSubtree,
        placement: StagePlacement,
        channels: Vec<OutputChannel>,
    ) -> u16 {
        let id = self.alloc_stage_id();
        let output_columns = (0..planned.types.len()).map(|i| format!("c{i}")).collect();
        self.stages.push(DagStage {
            id,
            wave: 0,
            placement,
            root: planned.node,
            inputs: planned.inputs,
            output: StageOutput::Distribute(channels),
            output_types: planned.types,
            output_columns,
        });
        id
    }

    /**
     * Cut `subtree` into an upstream stage and return a fresh [`PlanNode::ExchangeScan`]
     * distributed by `routing` for a downstream consumer at `target_placement`.
     */
    fn insert_exchange(
        &mut self,
        mut subtree: PlannedSubtree,
        target_placement: StagePlacement,
        routing: ExchangeRouting,
        resulting_dist: Distribution,
    ) -> Result<PlannedSubtree> {
        self.attach_subquery_broadcasts(&mut subtree)?;
        let upstream_placement = match subtree.dist {
            Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
            _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
            _ => StagePlacement::AllShards,
        };
        let emit_types = match &routing {
            ExchangeRouting::HashPartition {
                emit_columns: Some(n),
                ..
            } => subtree.types[..(*n).min(subtree.types.len())].to_vec(),
            _ => subtree.types.clone(),
        };
        let input_idx = self.alloc_input_idx();
        let est_bytes = subtree.est_bytes;
        let channel = OutputChannel {
            input_idx,
            target_placement,
            routing,
            schema: emit_types.clone(),
        };
        let upstream_stage = self.finish_stage(subtree, upstream_placement, vec![channel]);
        Ok(PlannedSubtree {
            node: PlanNode::ExchangeScan {
                input_idx,
                types: emit_types.clone(),
            },
            types: emit_types,
            dist: resulting_dist,
            est_bytes,
            inputs: vec![StageInput {
                input_idx,
                upstream_stage,
                upstream_placement,
                types: self
                    .stages
                    .last()
                    .map(|s| match &s.output {
                        StageOutput::Distribute(ch) => ch[0].schema.clone(),
                        _ => s.output_types.clone(),
                    })
                    .unwrap_or_default(),
            }],
            referenced_subqueries: BTreeSet::new(),
        })
    }

    /** Gather any distributed subtree onto `CoordinatorOnly` via a single-target exchange. */
    fn ensure_single(&mut self, subtree: PlannedSubtree) -> Result<PlannedSubtree> {
        if subtree.dist == Distribution::Single || subtree.dist == Distribution::Replicated {
            return Ok(PlannedSubtree {
                dist: Distribution::Single,
                ..subtree
            });
        }
        self.insert_exchange(
            subtree,
            StagePlacement::CoordinatorOnly,
            ExchangeRouting::Broadcast,
            Distribution::Single,
        )
    }

    /** Replicate `subtree` onto every shard (`AllShards`) via Broadcast exchange. */
    fn ensure_broadcast(&mut self, subtree: PlannedSubtree) -> Result<PlannedSubtree> {
        if subtree.dist == Distribution::Replicated {
            return Ok(subtree);
        }
        self.insert_exchange(
            subtree,
            StagePlacement::AllShards,
            ExchangeRouting::Broadcast,
            Distribution::Replicated,
        )
    }

    /**
     * Ensure `subtree` is `HashPartitioned` on `key_exprs` (cast to `key_types` under
     * `key_collations` and `null_policy`). Reuses existing co-location with zero shuffle
     * whenever `subtree.dist` already matches a prefix/exact key set!
     */
    fn ensure_hash_partitioned(
        &mut self,
        mut subtree: PlannedSubtree,
        key_exprs: &[EvalExpr],
        key_types: &[DataType],
        key_collations: &[Collation],
        null_policy: NullKeyPolicy,
    ) -> Result<PlannedSubtree> {
        debug_assert_eq!(key_exprs.len(), key_types.len());
        debug_assert_eq!(key_exprs.len(), key_collations.len());

        // Check if every key is a bare column with matching base type (Nullable/LowCardinality
        // hashes identically to its base type in `partition_block_by_hash`) and already co-located.
        let bare_specs: Option<Vec<PartitionKeySpec>> = key_exprs
            .iter()
            .zip(key_types)
            .zip(key_collations)
            .map(|((expr, ty), &coll)| match expr {
                EvalExpr::Column(col)
                    if subtree.types.get(*col).map(DataType::base) == Some(ty.base()) =>
                {
                    Some(PartitionKeySpec {
                        column: *col,
                        data_type: ty.base().clone(),
                        collation: coll,
                    })
                }
                _ => None,
            })
            .collect();

        if let Some(ref specs) = bare_specs
            && let Distribution::HashPartitioned {
                keys: existing_keys,
                null_policy: existing_null,
            } = &subtree.dist
            && *existing_null == null_policy
            && existing_keys == specs
        {
            return Ok(subtree);
        }

        // If any key expression is computed or needs type alignment, append trailing computed
        // key columns and set `emit_columns = Some(orig_width)` so they drop zero-copy on wire.
        let orig_width = subtree.types.len();
        let (key_columns, emit_columns, result_specs) = if let Some(specs) = bare_specs {
            let cols: Vec<usize> = specs.iter().map(|s| s.column).collect();
            (cols, None, specs)
        } else {
            let mut key_subs = BTreeSet::new();
            for expr in key_exprs {
                collect_expr_subqueries(expr, &mut key_subs);
            }
            self.require_no_correlated_user_subqueries(&key_subs)?;
            subtree.referenced_subqueries.extend(key_subs);
            let materialized = materialized_register_mask(&subtree.node, orig_width);
            let mut proj_exprs: Vec<EvalExpr> = (0..orig_width)
                .map(|col| {
                    if materialized[col] {
                        EvalExpr::Column(col)
                    } else {
                        EvalExpr::Literal(subtree.types[col].default_value())
                    }
                })
                .collect();
            let mut proj_types = subtree.types.clone();
            let mut key_cols = Vec::with_capacity(key_exprs.len());
            let mut specs = Vec::new();
            for ((expr, ty), &coll) in key_exprs.iter().zip(key_types).zip(key_collations) {
                if let EvalExpr::Column(col) = expr
                    && subtree.types.get(*col).map(DataType::base) == Some(ty.base())
                {
                    key_cols.push(*col);
                    specs.push(PartitionKeySpec {
                        column: *col,
                        data_type: ty.base().clone(),
                        collation: coll,
                    });
                } else {
                    let idx = proj_exprs.len();
                    proj_exprs.push(expr.clone());
                    // Computed keys may include `AccurateOrNull` casts that emit NULL on overflow.
                    let col_ty = ty.make_nullable();
                    proj_types.push(col_ty);
                    key_cols.push(idx);
                }
            }
            let keep_specs = if specs.len() == key_exprs.len() {
                specs
            } else {
                Vec::new()
            };
            subtree.node = PlanNode::Project {
                input: Box::new(subtree.node),
                exprs: proj_exprs,
                types: proj_types.clone(),
            };
            subtree.types = proj_types;
            (key_cols, Some(orig_width), keep_specs)
        };

        let resulting_dist = if result_specs.is_empty() {
            Distribution::Arbitrary
        } else {
            Distribution::HashPartitioned {
                keys: result_specs,
                null_policy,
            }
        };

        self.insert_exchange(
            subtree,
            StagePlacement::AllShards,
            ExchangeRouting::HashPartition {
                key_columns,
                key_collations: key_collations.to_vec(),
                null_policy,
                emit_columns,
            },
            resulting_dist,
        )
    }

    /** Estimate table bytes from `ClusterStats` (or fall back to unknown-large so Hash Shuffle is safe). */
    fn table_est_bytes(&self, db: DatabaseId, table: &str) -> u64 {
        let Some(db_name) = self.catalog.database_name(db) else {
            return UNKNOWN_TABLE_EST_BYTES;
        };
        let key = (db_name.to_ascii_lowercase(), table.to_ascii_lowercase());
        self.stats
            .get(&key)
            .map(|s| s.bytes)
            .unwrap_or(UNKNOWN_TABLE_EST_BYTES)
    }

    fn base_table_types(
        &self,
        db: DatabaseId,
        table: &str,
        include_row_locator: bool,
    ) -> Result<Vec<DataType>> {
        let def = self.catalog.table_in(db, table)?.ok_or_else(|| {
            Error::internal(format!("unknown table '{table}' during DAG planning"))
        })?;
        let mut types: Vec<DataType> = def.columns.iter().map(|c| c.data_type.clone()).collect();
        if include_row_locator {
            types.push(DataType::UInt128);
        }
        Ok(types)
    }

    /** Bottom-up distributed planning of one [`PlanNode`]. */
    fn plan_node(&mut self, node: PlanNode) -> Result<PlannedSubtree> {
        match node {
            PlanNode::SeqScan(scan) => {
                let types =
                    self.base_table_types(scan.db, &scan.table, scan.include_row_locator)?;
                let is_local = scan.db == DatabaseId::SYSTEM || scan.db == DatabaseId::TEMPORARY;
                let dist = if is_local || self.config.shard_count <= 1 {
                    Distribution::Single
                } else {
                    Distribution::Arbitrary
                };
                let est_bytes = if is_local {
                    0
                } else {
                    self.table_est_bytes(scan.db, &scan.table)
                };
                Ok(PlannedSubtree {
                    node: PlanNode::SeqScan(scan),
                    types,
                    dist,
                    est_bytes,
                    inputs: Vec::new(),
                    referenced_subqueries: BTreeSet::new(),
                })
            }

            PlanNode::SortingKeyScan(scan) => {
                let types =
                    self.base_table_types(scan.db, &scan.table, scan.include_row_locator)?;
                let is_local = scan.db == DatabaseId::SYSTEM || scan.db == DatabaseId::TEMPORARY;
                let dist = if is_local || self.config.shard_count <= 1 {
                    Distribution::Single
                } else {
                    Distribution::Arbitrary
                };
                let mut referenced = BTreeSet::new();
                if let Some(ref prewhere) = scan.prewhere {
                    collect_expr_subqueries(prewhere, &mut referenced);
                }
                let est_bytes = if is_local {
                    0
                } else {
                    self.table_est_bytes(scan.db, &scan.table)
                };
                Ok(PlannedSubtree {
                    node: PlanNode::SortingKeyScan(scan),
                    types,
                    dist,
                    est_bytes,
                    inputs: Vec::new(),
                    referenced_subqueries: referenced,
                })
            }

            PlanNode::SystemTableScan(scan) => {
                let types = scan
                    .table
                    .table()
                    .columns()
                    .iter()
                    .map(|c| DataType::from_name(c.type_name).unwrap_or(DataType::String))
                    .collect();
                Ok(PlannedSubtree {
                    node: PlanNode::SystemTableScan(scan),
                    types,
                    dist: Distribution::Single,
                    est_bytes: 64 * 1024,
                    inputs: Vec::new(),
                    referenced_subqueries: BTreeSet::new(),
                })
            }

            PlanNode::TableFunctionScan(scan) => {
                let types = scan
                    .function
                    .columns
                    .iter()
                    .map(|c| c.data_type.clone())
                    .collect();
                Ok(PlannedSubtree {
                    node: PlanNode::TableFunctionScan(scan),
                    types,
                    dist: Distribution::Single,
                    est_bytes: 64 * 1024,
                    inputs: Vec::new(),
                    referenced_subqueries: BTreeSet::new(),
                })
            }

            PlanNode::Values { rows } => {
                let width = rows.first().map_or(0, Vec::len);
                let mut referenced = BTreeSet::new();
                for row in &rows {
                    for expr in row {
                        collect_expr_subqueries(expr, &mut referenced);
                    }
                }
                self.require_no_correlated_user_subqueries(&referenced)?;
                let empty_block = Block::new(Arc::new(BlockSchema::new(Vec::new())), Vec::new(), 0)
                    .expect("empty block schema");
                let mut types = Vec::with_capacity(width);
                for col_idx in 0..width {
                    let mut col_types = Vec::new();
                    for row in &rows {
                        if let Some(expr) = row.get(col_idx)
                            && let Ok(ty) = expression_type(expr, &empty_block)
                        {
                            col_types.push(ty);
                        }
                    }
                    let ty = if col_types.is_empty() {
                        DataType::String
                    } else {
                        least_supertype(&col_types, SupertypeMode::Variant)
                            .unwrap_or(DataType::String)
                    };
                    types.push(ty);
                }
                Ok(PlannedSubtree {
                    node: PlanNode::Values { rows },
                    types,
                    dist: Distribution::Replicated,
                    est_bytes: 1024,
                    inputs: Vec::new(),
                    referenced_subqueries: referenced,
                })
            }

            PlanNode::SingleRow => Ok(PlannedSubtree {
                node: PlanNode::SingleRow,
                types: Vec::new(),
                dist: Distribution::Replicated,
                est_bytes: 64,
                inputs: Vec::new(),
                referenced_subqueries: BTreeSet::new(),
            }),

            PlanNode::ExchangeScan { input_idx, types } => Ok(PlannedSubtree {
                node: PlanNode::ExchangeScan {
                    input_idx,
                    types: types.clone(),
                },
                types,
                dist: Distribution::Arbitrary,
                est_bytes: UNKNOWN_TABLE_EST_BYTES,
                inputs: Vec::new(),
                referenced_subqueries: BTreeSet::new(),
            }),

            PlanNode::Filter { input, predicate } => {
                let mut child = self.plan_node(*input)?;
                let mut pred_subs = BTreeSet::new();
                collect_expr_subqueries(&predicate, &mut pred_subs);
                self.require_no_correlated_user_subqueries(&pred_subs)?;
                if self.expr_needs_coordinator(&pred_subs) {
                    child = self.ensure_single(child)?;
                }
                child.referenced_subqueries.extend(pred_subs);
                Ok(PlannedSubtree {
                    node: PlanNode::Filter {
                        input: Box::new(child.node),
                        predicate,
                    },
                    ..child
                })
            }

            PlanNode::Project {
                input,
                exprs,
                types,
            } => {
                let mut child = self.plan_node(*input)?;
                let mut proj_subs = BTreeSet::new();
                for expr in &exprs {
                    collect_expr_subqueries(expr, &mut proj_subs);
                }
                self.require_no_correlated_user_subqueries(&proj_subs)?;
                if self.expr_needs_coordinator(&proj_subs) {
                    child = self.ensure_single(child)?;
                }
                let remapped_dist = remap_distribution_through_project(&child.dist, &exprs);
                child.referenced_subqueries.extend(proj_subs);
                Ok(PlannedSubtree {
                    node: PlanNode::Project {
                        input: Box::new(child.node),
                        exprs,
                        types: types.clone(),
                    },
                    types,
                    dist: remapped_dist,
                    est_bytes: child.est_bytes,
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Expand {
                input,
                exprs,
                array_types,
                left,
            } => {
                let mut child = self.plan_node(*input)?;
                let mut sub_refs = BTreeSet::new();
                for expr in &exprs {
                    collect_expr_subqueries(expr, &mut sub_refs);
                }
                self.require_no_correlated_user_subqueries(&sub_refs)?;
                if self.expr_needs_coordinator(&sub_refs) {
                    child = self.ensure_single(child)?;
                }
                let mut out_types = child.types.clone();
                for arr_ty in &array_types {
                    match arr_ty.base() {
                        DataType::Array(elem) => out_types.push(elem.as_ref().clone()),
                        other => {
                            return Err(Error::internal(format!(
                                "PlanNode::Expand expected Array type, got {other}"
                            )));
                        }
                    }
                }
                child.referenced_subqueries.extend(sub_refs);
                Ok(PlannedSubtree {
                    node: PlanNode::Expand {
                        input: Box::new(child.node),
                        exprs,
                        array_types,
                        left,
                    },
                    types: out_types,
                    dist: child.dist,
                    est_bytes: child.est_bytes.saturating_mul(2),
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Unpivot(u) => {
                let child = self.plan_node(*u.input)?;
                let mut out_types: Vec<DataType> = u
                    .pass_through
                    .iter()
                    .filter_map(|&idx| child.types.get(idx).cloned())
                    .collect();
                out_types.push(DataType::String);
                out_types.extend(u.value_types.iter().cloned());
                let out_dist = match child.dist {
                    Distribution::Single => Distribution::Single,
                    Distribution::Replicated => Distribution::Replicated,
                    Distribution::Arbitrary | Distribution::HashPartitioned { .. } => {
                        Distribution::Arbitrary
                    }
                };
                Ok(PlannedSubtree {
                    node: PlanNode::Unpivot(crate::plan::Unpivot {
                        input: Box::new(child.node),
                        ..u
                    }),
                    types: out_types,
                    dist: out_dist,
                    est_bytes: child.est_bytes,
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Join(join) => self.plan_join(join),

            PlanNode::Aggregate(agg) => self.plan_aggregate(agg),

            PlanNode::Distinct {
                input,
                column_types,
                column_collations,
            } => self.plan_distinct(*input, column_types, column_collations),

            PlanNode::DistinctOn(d) => self.plan_distinct_on(d),

            PlanNode::LimitBy(lb) => self.plan_limit_by(lb),

            PlanNode::Window(w) => self.plan_window(w),

            PlanNode::SetOp(setop) => self.plan_setop(setop),

            PlanNode::Sort {
                input,
                input_types,
                keys,
                limit,
            } => {
                // Non-root Sort (e.g. inside a subquery or derived table with ORDER BY + LIMIT).
                let mut sort_subs = BTreeSet::new();
                for key in &keys {
                    collect_expr_subqueries(&key.expr, &mut sort_subs);
                }
                self.require_no_correlated_user_subqueries(&sort_subs)?;
                let child = self.plan_node(*input)?;
                let mut child = self.ensure_single(child)?;
                child.referenced_subqueries.extend(sort_subs);
                Ok(PlannedSubtree {
                    node: PlanNode::Sort {
                        input: Box::new(child.node),
                        input_types: input_types.clone(),
                        keys,
                        limit,
                    },
                    types: input_types,
                    dist: Distribution::Single,
                    est_bytes: child.est_bytes,
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Limit {
                input,
                limit,
                offset,
                tie_keys,
            } => {
                // Non-root Limit (inside derived table / CTE / subquery, or deferred/WITH TIES).
                if let Some(local_retain) =
                    detect_search_topk_limit(&input, &limit, &offset, &tie_keys)
                {
                    return self.plan_search_topk_limit(*input, limit, offset, local_retain);
                }
                let mut lim_subs = BTreeSet::new();
                if let Some(RowBound::Deferred(ref expr)) = limit {
                    collect_expr_subqueries(expr, &mut lim_subs);
                }
                if let Some(RowBound::Deferred(ref expr)) = offset {
                    collect_expr_subqueries(expr, &mut lim_subs);
                }
                for key in &tie_keys {
                    collect_expr_subqueries(&key.expr, &mut lim_subs);
                }
                self.require_no_correlated_user_subqueries(&lim_subs)?;
                let child = self.plan_node(*input)?;
                let mut child = self.ensure_single(child)?;
                child.referenced_subqueries.extend(lim_subs);
                Ok(PlannedSubtree {
                    node: PlanNode::Limit {
                        input: Box::new(child.node),
                        limit,
                        offset,
                        tie_keys,
                    },
                    types: child.types,
                    dist: Distribution::Single,
                    est_bytes: child.est_bytes,
                    inputs: child.inputs,
                    referenced_subqueries: child.referenced_subqueries,
                })
            }

            PlanNode::Fill(fill) => {
                // `Fill` requires a globally sorted input stream; an exchange would break sort
                // order across senders, so run `Fill` on `CoordinatorOnly` (while upstream
                // scans/joins/aggregations remain distributed).
                let mut fill_subs = BTreeSet::new();
                collect_fill_subqueries(&fill, &mut fill_subs);
                self.require_no_correlated_user_subqueries(&fill_subs)?;
                let child = self.plan_node(*fill.input)?;
                let mut single = self.ensure_single(child)?;
                single.referenced_subqueries.extend(fill_subs);
                let out_types = fill.input_types.clone();
                Ok(PlannedSubtree {
                    node: PlanNode::Fill(crate::plan::Fill {
                        input: Box::new(single.node),
                        ..fill
                    }),
                    types: out_types,
                    dist: Distribution::Single,
                    est_bytes: single.est_bytes,
                    inputs: single.inputs,
                    referenced_subqueries: single.referenced_subqueries,
                })
            }

            PlanNode::CteScan { id, column_count } => self.plan_cte_scan(id, column_count),

            PlanNode::LateralJoin(mut lj) => {
                let mut lat_subs = BTreeSet::new();
                if let Some(ref on) = lj.on {
                    collect_expr_subqueries(on, &mut lat_subs);
                }
                self.require_no_correlated_user_subqueries(&lat_subs)?;
                let left = self.plan_node(lj.left)?;
                let right_touches_user_table = match &lj.right {
                    LateralRight::Subquery(sub) => {
                        node_touches_user_table(sub, &self.ctes, &self.subqueries)
                    }
                    LateralRight::TableFunction { .. } => false,
                };
                if right_touches_user_table && self.config.shard_count > 1 {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "LATERAL subqueries over sharded tables require Level-2 coordinator execution",
                    ));
                }
                let right_touches_local = match &lj.right {
                    LateralRight::Subquery(sub) => node_touches_local_table(sub, &self.ctes),
                    LateralRight::TableFunction { .. } => false,
                };
                let mut out_types = left.types.clone();
                for (i, ty) in lj.right_types.iter().enumerate() {
                    let ty = if matches!(lj.join_type, JoinType::Left)
                        && lj.right_fill.get(i).is_some_and(|v| v.is_null())
                    {
                        ty.make_nullable()
                    } else {
                        ty.clone()
                    };
                    out_types.push(ty);
                }
                if !right_touches_user_table
                    && !right_touches_local
                    && !self.expr_needs_coordinator(&lat_subs)
                {
                    let mut refs = left.referenced_subqueries;
                    refs.extend(lat_subs);
                    lj.left = left.node;
                    return Ok(PlannedSubtree {
                        node: PlanNode::LateralJoin(lj),
                        types: out_types,
                        dist: left.dist,
                        est_bytes: left.est_bytes,
                        inputs: left.inputs,
                        referenced_subqueries: refs,
                    });
                }
                let mut left_single = self.ensure_single(left)?;
                left_single.referenced_subqueries.extend(lat_subs);
                lj.left = left_single.node;
                Ok(PlannedSubtree {
                    node: PlanNode::LateralJoin(lj),
                    types: out_types,
                    dist: Distribution::Single,
                    est_bytes: left_single.est_bytes,
                    inputs: left_single.inputs,
                    referenced_subqueries: left_single.referenced_subqueries,
                })
            }

            PlanNode::Loop {
                input,
                column_count,
            } => {
                let child = self.plan_node(*input)?;
                let single = self.ensure_single(child)?;
                Ok(PlannedSubtree {
                    node: PlanNode::Loop {
                        input: Box::new(single.node),
                        column_count,
                    },
                    ..single
                })
            }

            PlanNode::Parallel { input } => self.plan_node(*input),

            other => Err(Error::internal(format!(
                "unsupported PlanNode in distributed DAG planner: {other:?}"
            ))),
        }
    }

    /**
     * Plan a non-root search top-K chain (`Limit -> [Project]? -> Sort(limit) -> Project ->
     * Filter* -> SortingKeyScan(vector|text|qbit)`) by keeping the bounded `Limit -> Sort`
     * local on `AllShards` so per-shard HNSW, QBit, and BM25 candidate scans remain intact
     * before gathering and globally merging on `CoordinatorOnly`.
     */
    fn plan_search_topk_limit(
        &mut self,
        input: PlanNode,
        limit: Option<RowBound>,
        offset: Option<RowBound>,
        local_retain: u64,
    ) -> Result<PlannedSubtree> {
        let (outer_proj, sort_node) = match input {
            PlanNode::Project {
                input,
                exprs,
                types,
            } => (Some((exprs, types)), *input),
            other => (None, other),
        };
        let PlanNode::Sort {
            input: sort_in,
            input_types,
            keys,
            limit: sort_limit,
        } = sort_node
        else {
            unreachable!("pre-checked by detect_search_topk_limit")
        };

        let mut outer_subs = BTreeSet::new();
        if let Some((ref exprs, _)) = outer_proj {
            for expr in exprs {
                collect_expr_subqueries(expr, &mut outer_subs);
            }
        }
        self.require_no_correlated_user_subqueries(&outer_subs)?;

        let inner = self.plan_node(*sort_in)?;
        let shard_retain = sort_limit.as_ref().map_or(local_retain, |l| l.retain);

        if !inner.dist.is_distributed() {
            let mut node = PlanNode::Sort {
                input: Box::new(inner.node),
                input_types: input_types.clone(),
                keys,
                limit: sort_limit,
            };
            let out_types = if let Some((exprs, proj_types)) = outer_proj {
                node = PlanNode::Project {
                    input: Box::new(node),
                    exprs,
                    types: proj_types.clone(),
                };
                proj_types
            } else {
                input_types
            };
            let mut refs = inner.referenced_subqueries;
            refs.extend(outer_subs);
            return Ok(PlannedSubtree {
                node: PlanNode::Limit {
                    input: Box::new(node),
                    limit,
                    offset,
                    tie_keys: Vec::new(),
                },
                types: out_types,
                dist: Distribution::Single,
                est_bytes: inner.est_bytes,
                inputs: inner.inputs,
                referenced_subqueries: refs,
            });
        }

        // Keep local `Limit(retain) -> Sort(retain)` on `AllShards` (retaining the sort key
        // column across the exchange) so `mark_parallel` and `CandidatePlan` execute locally
        // on every shard.
        let shard_sort = PlanNode::Sort {
            input: Box::new(inner.node),
            input_types: input_types.clone(),
            keys: keys.clone(),
            limit: Some(SortLimit {
                retain: shard_retain,
                with_ties: false,
            }),
        };
        let shard_limit = PlanNode::Limit {
            input: Box::new(shard_sort),
            limit: Some(RowBound::Known(RowCount::Head(shard_retain))),
            offset: None,
            tie_keys: Vec::new(),
        };
        let shard_subtree = PlannedSubtree {
            node: shard_limit,
            types: input_types.clone(),
            dist: inner.dist,
            est_bytes: inner.est_bytes,
            inputs: inner.inputs,
            referenced_subqueries: inner.referenced_subqueries,
        };

        let mut gathered = self.ensure_single(shard_subtree)?;
        gathered.referenced_subqueries.extend(outer_subs);

        let mut coord_node = PlanNode::Sort {
            input: Box::new(gathered.node),
            input_types: input_types.clone(),
            keys,
            limit: Some(SortLimit {
                retain: shard_retain,
                with_ties: false,
            }),
        };
        let out_types = if let Some((exprs, proj_types)) = outer_proj {
            coord_node = PlanNode::Project {
                input: Box::new(coord_node),
                exprs,
                types: proj_types.clone(),
            };
            proj_types
        } else {
            input_types
        };
        Ok(PlannedSubtree {
            node: PlanNode::Limit {
                input: Box::new(coord_node),
                limit,
                offset,
                tie_keys: Vec::new(),
            },
            types: out_types,
            dist: Distribution::Single,
            est_bytes: gathered.est_bytes,
            inputs: gathered.inputs,
            referenced_subqueries: gathered.referenced_subqueries,
        })
    }

    /** Plan a materialized or recursive `CteScan` reference. */
    fn plan_cte_scan(&mut self, id: usize, column_count: usize) -> Result<PlannedSubtree> {
        if let Some(&(upstream_stage, ref types, ref dist, est_bytes)) = self.planned_ctes.get(&id)
        {
            let types = types.clone();
            let dist = dist.clone();
            let input_idx = self.alloc_input_idx();
            let upstream_placement = self.stage_placement(upstream_stage);
            let target_placement = match dist {
                Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
                _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
                _ => StagePlacement::AllShards,
            };
            // Fan out the shared CTE stage into a dedicated inbox for this consumer reference.
            let routing = if target_placement == StagePlacement::CoordinatorOnly
                || est_bytes <= self.config.broadcast_threshold_bytes
            {
                ExchangeRouting::Broadcast
            } else {
                // Keep hash-partitioned or round-robin-like hash on col 0 for parallel fan-out.
                if !types.is_empty() {
                    ExchangeRouting::HashPartition {
                        key_columns: vec![0],
                        key_collations: vec![Collation::Binary],
                        null_policy: NullKeyPolicy::HashNull,
                        emit_columns: None,
                    }
                } else {
                    ExchangeRouting::Broadcast
                }
            };
            let resulting_dist = match (&routing, target_placement) {
                (_, StagePlacement::CoordinatorOnly) => Distribution::Single,
                (ExchangeRouting::Broadcast, _) => Distribution::Replicated,
                (ExchangeRouting::HashPartition { .. }, _) => Distribution::HashPartitioned {
                    keys: vec![PartitionKeySpec {
                        column: 0,
                        data_type: types[0].base().clone(),
                        collation: Collation::Binary,
                    }],
                    null_policy: NullKeyPolicy::HashNull,
                },
            };
            self.add_stage_channel(
                upstream_stage,
                OutputChannel {
                    input_idx,
                    target_placement,
                    routing,
                    schema: types.clone(),
                },
            );
            return Ok(PlannedSubtree {
                node: PlanNode::ExchangeScan {
                    input_idx,
                    types: types.clone(),
                },
                types: types.clone(),
                dist: resulting_dist,
                est_bytes,
                inputs: vec![StageInput {
                    input_idx,
                    upstream_stage,
                    upstream_placement,
                    types,
                }],
                referenced_subqueries: BTreeSet::new(),
            });
        }

        let is_materialized = matches!(self.ctes.get(id), Some(CtePlan::Materialized { .. }));
        if is_materialized {
            let body = match &mut self.ctes[id] {
                CtePlan::Materialized { body, .. } => std::mem::replace(body, PlanNode::SingleRow),
                _ => unreachable!(),
            };
            let mut planned = self.plan_node(body)?;
            self.attach_subquery_broadcasts(&mut planned)?;
            let placement = match planned.dist {
                Distribution::Single | Distribution::Replicated => StagePlacement::CoordinatorOnly,
                _ if self.config.shard_count <= 1 => StagePlacement::CoordinatorOnly,
                _ => StagePlacement::AllShards,
            };
            let types = planned.types.clone();
            let dist = planned.dist.clone();
            let est_bytes = planned.est_bytes;
            let stage_id = self.finish_stage(planned, placement, Vec::new());
            self.planned_ctes
                .insert(id, (stage_id, types, dist, est_bytes));
            return self.plan_cte_scan(id, column_count);
        }

        // Recursive CTE touching sharded user tables cannot execute locally on CoordinatorOnly
        // without `DistributedTableProvider`, so signal fallback to Level-2 streaming.
        if self.config.shard_count > 1
            && let Some(CtePlan::Recursive { seed, step, .. }) = self.ctes.get(id)
            && (node_touches_user_table(seed, &self.ctes, &self.subqueries)
                || node_touches_user_table(step, &self.ctes, &self.subqueries))
        {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "WITH RECURSIVE over sharded tables requires Level-2 coordinator execution",
            ));
        }

        // Local-only recursive CTE (single shard or system/generated data only).
        let types = vec![DataType::String; column_count];
        Ok(PlannedSubtree {
            node: PlanNode::CteScan { id, column_count },
            types,
            dist: Distribution::Single,
            est_bytes: UNKNOWN_TABLE_EST_BYTES,
            inputs: Vec::new(),
            referenced_subqueries: BTreeSet::new(),
        })
    }

    /** Plan a distributed `Join` (Broadcast Join, Hash-Partitioned Shuffle Join, or ASOF Shuffle). */
    fn plan_join(&mut self, mut join: Join) -> Result<PlannedSubtree> {
        let orig_left = std::mem::replace(&mut *join.left, PlanNode::SingleRow);
        let orig_right = std::mem::replace(&mut *join.right, PlanNode::SingleRow);
        let mut left = self.plan_node(orig_left)?;
        let mut right = self.plan_node(orig_right)?;

        let mut on_subs = BTreeSet::new();
        if let Some(ref on) = join.on {
            collect_expr_subqueries(on, &mut on_subs);
        }
        collect_join_strategy_subqueries(&join.strategy, &mut on_subs);
        self.require_no_correlated_user_subqueries(&on_subs)?;

        let out_types = join_output_types(&left.types, &right.types, &join);

        // If the ON clause has a correlated sharded subquery, or both sides are already Single,
        // execute on CoordinatorOnly.
        if self.expr_needs_coordinator(&on_subs)
            || (!left.dist.is_distributed()
                && !right.dist.is_distributed()
                && (left.dist == Distribution::Single || right.dist == Distribution::Single))
        {
            left = self.ensure_single(left)?;
            right = self.ensure_single(right)?;
            let mut inputs = left.inputs;
            inputs.extend(right.inputs);
            let mut refs = left.referenced_subqueries;
            refs.extend(right.referenced_subqueries);
            refs.extend(on_subs);
            join.left = Box::new(left.node);
            join.right = Box::new(right.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Join(join),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: left.est_bytes.saturating_add(right.est_bytes),
                inputs,
                referenced_subqueries: refs,
            });
        }

        // Both sides Replicated: execute locally on every shard with zero network traffic.
        if left.dist == Distribution::Replicated && right.dist == Distribution::Replicated {
            let mut inputs = left.inputs;
            inputs.extend(right.inputs);
            let mut refs = left.referenced_subqueries;
            refs.extend(right.referenced_subqueries);
            refs.extend(on_subs);
            join.left = Box::new(left.node);
            join.right = Box::new(right.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Join(join),
                types: out_types,
                dist: Distribution::Replicated,
                est_bytes: left.est_bytes.saturating_add(right.est_bytes),
                inputs,
                referenced_subqueries: refs,
            });
        }

        // Check whether Broadcast Join is legal and beneficial for either side.
        let can_broadcast_right = matches!(
            join.join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Cross
                | JoinType::Semi
                | JoinType::Anti
                | JoinType::Asof
                | JoinType::AsofLeft
        );
        let can_broadcast_left = matches!(
            join.join_type,
            JoinType::Inner
                | JoinType::Right
                | JoinType::Cross
                | JoinType::RightSemi
                | JoinType::RightAnti
        );

        let threshold = match self.config.join_mode {
            DagJoinMode::Auto => self.config.broadcast_threshold_bytes,
            DagJoinMode::Broadcast => u64::MAX / 2,
            DagJoinMode::Shuffle => 0,
        };

        let right_small_enough = can_broadcast_right
            && (right.dist == Distribution::Replicated
                || right.dist == Distribution::Single
                || right.est_bytes <= threshold);
        let left_small_enough = can_broadcast_left
            && (left.dist == Distribution::Replicated
                || left.dist == Distribution::Single
                || left.est_bytes <= threshold);

        let broadcast_side = match (left_small_enough, right_small_enough) {
            (true, true) => {
                if right.est_bytes <= left.est_bytes {
                    Some(BroadcastSide::Right)
                } else {
                    Some(BroadcastSide::Left)
                }
            }
            (false, true) => Some(BroadcastSide::Right),
            (true, false) => Some(BroadcastSide::Left),
            (false, false) => None,
        };

        if let Some(side) = broadcast_side {
            match side {
                BroadcastSide::Right => {
                    // If `left` is already `CoordinatorOnly` (`Single`), gather `right` to
                    // `CoordinatorOnly` instead of broadcasting into unconsumed remote inboxes.
                    let right_bcast = if left.dist == Distribution::Single {
                        self.ensure_single(right)?
                    } else {
                        self.ensure_broadcast(right)?
                    };
                    let dist = match join.join_type {
                        JoinType::RightSemi | JoinType::RightAnti => Distribution::Arbitrary,
                        _ => left.dist.clone(),
                    };
                    let mut inputs = left.inputs;
                    inputs.extend(right_bcast.inputs);
                    let mut refs = left.referenced_subqueries;
                    refs.extend(right_bcast.referenced_subqueries);
                    refs.extend(on_subs);
                    let est = left.est_bytes;
                    join.left = Box::new(left.node);
                    join.right = Box::new(right_bcast.node);
                    return Ok(PlannedSubtree {
                        node: PlanNode::Join(join),
                        types: out_types,
                        dist,
                        est_bytes: est,
                        inputs,
                        referenced_subqueries: refs,
                    });
                }
                BroadcastSide::Left => {
                    let left_bcast = if right.dist == Distribution::Single {
                        self.ensure_single(left)?
                    } else {
                        self.ensure_broadcast(left)?
                    };
                    let dist = match join.join_type {
                        JoinType::Semi | JoinType::Anti => Distribution::Arbitrary,
                        _ => shift_distribution(&right.dist, join.left_width),
                    };
                    let mut inputs = left_bcast.inputs;
                    inputs.extend(right.inputs);
                    let mut refs = left_bcast.referenced_subqueries;
                    refs.extend(right.referenced_subqueries);
                    refs.extend(on_subs);
                    let est = right.est_bytes;
                    join.left = Box::new(left_bcast.node);
                    join.right = Box::new(right.node);
                    return Ok(PlannedSubtree {
                        node: PlanNode::Join(join),
                        types: out_types,
                        dist,
                        est_bytes: est,
                        inputs,
                        referenced_subqueries: refs,
                    });
                }
            }
        }

        // Hash-Partitioned Shuffle Join for Hash and ASOF (with non-empty equality keys).
        let equi_keys = match &join.strategy {
            JoinStrategy::Hash {
                left_keys,
                right_keys,
                key_types,
                key_collations,
            } if !left_keys.is_empty() => Some((
                left_keys.clone(),
                right_keys.clone(),
                key_types.clone(),
                key_collations.clone(),
            )),
            JoinStrategy::Asof {
                left_eq_keys,
                right_eq_keys,
                eq_key_types,
                eq_key_collations,
                ..
            } if !left_eq_keys.is_empty() => Some((
                left_eq_keys.clone(),
                right_eq_keys.clone(),
                eq_key_types.clone(),
                eq_key_collations.clone(),
            )),
            _ => None,
        };

        if let Some((left_keys, right_keys, key_types, key_collations)) = equi_keys {
            let (left_null, right_null) = join_null_policies(&join.join_type);
            let left_part = self.ensure_hash_partitioned(
                left,
                &left_keys,
                &key_types,
                &key_collations,
                left_null,
            )?;
            let right_part = self.ensure_hash_partitioned(
                right,
                &right_keys,
                &key_types,
                &key_collations,
                right_null,
            )?;
            let out_dist = match join.join_type {
                JoinType::Right | JoinType::RightSemi | JoinType::RightAnti => {
                    shift_distribution(&right_part.dist, join.left_width)
                }
                JoinType::Full => Distribution::Arbitrary,
                _ => left_part.dist.clone(),
            };
            let mut inputs = left_part.inputs;
            inputs.extend(right_part.inputs);
            let mut refs = left_part.referenced_subqueries;
            refs.extend(right_part.referenced_subqueries);
            refs.extend(on_subs);
            let est = left_part.est_bytes.saturating_add(right_part.est_bytes);
            join.left = Box::new(left_part.node);
            join.right = Box::new(right_part.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Join(join),
                types: out_types,
                dist: out_dist,
                est_bytes: est,
                inputs,
                referenced_subqueries: refs,
            });
        }

        // Large non-equi NestedLoop / Cross / keyless ASOF: fall back cleanly to CoordinatorOnly
        // at this join node while keeping all upstream scans/filters/joins distributed.
        let left_single = self.ensure_single(left)?;
        let right_single = self.ensure_single(right)?;
        let mut inputs = left_single.inputs;
        inputs.extend(right_single.inputs);
        let mut refs = left_single.referenced_subqueries;
        refs.extend(right_single.referenced_subqueries);
        refs.extend(on_subs);
        let est = left_single.est_bytes.saturating_add(right_single.est_bytes);
        join.left = Box::new(left_single.node);
        join.right = Box::new(right_single.node);
        Ok(PlannedSubtree {
            node: PlanNode::Join(join),
            types: out_types,
            dist: Distribution::Single,
            est_bytes: est,
            inputs,
            referenced_subqueries: refs,
        })
    }

    /**
     * Plan distributed [`Aggregate`]:
     * - Two-phase `Partial -> Exchange -> Final` whenever all calls support state merging.
     * - Single-phase co-located or Hash-Partitioned Shuffle for `COUNT(DISTINCT)` / ordered aggs.
     */
    fn plan_aggregate(&mut self, mut agg: Aggregate) -> Result<PlannedSubtree> {
        let orig_input = std::mem::replace(&mut *agg.input, PlanNode::SingleRow);
        let child = self.plan_node(orig_input)?;
        let mut partial_subs = BTreeSet::new();
        for g in &agg.group_by {
            collect_expr_subqueries(g, &mut partial_subs);
        }
        for call in &agg.aggregates {
            for arg in &call.args {
                collect_expr_subqueries(arg, &mut partial_subs);
            }
            if let Some(ref flt) = call.filter {
                collect_expr_subqueries(flt, &mut partial_subs);
            }
            for ob in &call.order_by {
                collect_expr_subqueries(&ob.expr, &mut partial_subs);
            }
        }
        let mut having_subs = BTreeSet::new();
        if let Some(ref having) = agg.having {
            collect_expr_subqueries(having, &mut having_subs);
        }
        self.require_no_correlated_user_subqueries(&partial_subs)?;
        self.require_no_correlated_user_subqueries(&having_subs)?;
        let mut all_subs = partial_subs.clone();
        all_subs.extend(&having_subs);

        let out_types = aggregate_output_types(&agg, AggregatePhase::Single);

        if !child.dist.is_distributed() || self.expr_needs_coordinator(&all_subs) {
            let child_single = if child.dist == Distribution::Replicated
                && !self.expr_needs_coordinator(&all_subs)
            {
                // Replicated input can aggregate identically or on coordinator; run on CoordinatorOnly
                // so ungrouped aggregates emit exactly one row rather than N copies.
                PlannedSubtree {
                    dist: Distribution::Single,
                    ..child
                }
            } else {
                self.ensure_single(child)?
            };
            let mut refs = child_single.referenced_subqueries;
            refs.extend(all_subs);
            agg.input = Box::new(child_single.node);
            agg.phase = AggregatePhase::Single;
            return Ok(PlannedSubtree {
                node: PlanNode::Aggregate(agg),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: child_single.est_bytes / 4,
                inputs: child_single.inputs,
                referenced_subqueries: refs,
            });
        }

        let common_prefix = common_grouping_prefix(&agg);

        // If input is ALREADY hash-partitioned on a subset of the common grouping prefix
        // (e.g. `GROUP BY user_id, day` right after `JOIN ON user_id`), execute in-place with ZERO shuffle!
        // Preserve the EXACT input partition keys (remapped to output group positions) rather than
        // claiming the output is hash-partitioned on the wider `common_prefix`.
        if !common_prefix.is_empty()
            && agg.totals_set_id.is_none()
            && is_colocated_for_grouping(&child.dist, &agg, &common_prefix)
        {
            let mut refs = child.referenced_subqueries;
            refs.extend(all_subs);
            let out_dist = remap_colocated_grouping_dist(&child.dist, &agg);
            agg.input = Box::new(child.node);
            agg.phase = AggregatePhase::Single;
            return Ok(PlannedSubtree {
                node: PlanNode::Aggregate(agg),
                types: out_types,
                dist: out_dist,
                est_bytes: (child.est_bytes / 4).max(1024),
                inputs: child.inputs,
                referenced_subqueries: refs,
            });
        }

        let decomposable = self.config.group_by_mode != DagGroupByMode::Shuffle
            && agg.aggregates.iter().all(|call| {
                !call.distinct
                    && call.order_by.is_empty()
                    && call.func.merges_in_any_order_with_params(
                        &call.params,
                        &call.arg_types,
                        call.arg_collations
                            .first()
                            .copied()
                            .unwrap_or(Collation::Binary),
                    )
            });

        // Two-phase Partial -> Exchange -> Final aggregation (universal via write_state / merge_state).
        if decomposable {
            let partial_types = aggregate_output_types(&agg, AggregatePhase::Partial);
            let partial_agg = Aggregate {
                input: Box::new(child.node),
                phase: AggregatePhase::Partial,
                key_limit: None,
                group_by: agg.group_by.clone(),
                group_types: agg.group_types.clone(),
                group_collations: agg.group_collations.clone(),
                grouping_sets: agg.grouping_sets.clone(),
                totals_set_id: None,
                aggregates: agg.aggregates.clone(),
                having: None,
            };
            let partial_subtree = PlannedSubtree {
                node: PlanNode::Aggregate(partial_agg),
                types: partial_types.clone(),
                dist: Distribution::Arbitrary,
                est_bytes: (child.est_bytes / 8).max(1024),
                inputs: child.inputs,
                referenced_subqueries: {
                    let mut r = child.referenced_subqueries;
                    r.extend(partial_subs);
                    r
                },
            };

            let key_count = agg.output_key_count();
            let out_key_types = agg.output_key_types().into_owned();
            let out_key_colls = agg.output_key_collations().into_owned();
            let final_group_by: Vec<EvalExpr> =
                (0..agg.group_by.len()).map(EvalExpr::Column).collect();
            let final_aggs: Vec<coordinator_expr::AggregateCall> = agg
                .aggregates
                .into_iter()
                .enumerate()
                .map(|(j, mut call)| {
                    call.args = vec![EvalExpr::Column(key_count + j)];
                    call.filter = None;
                    call.distinct = false;
                    call.order_by.clear();
                    call
                })
                .collect();

            // Ungrouped or WITH TOTALS -> send compact partial states to CoordinatorOnly for Final merge.
            if agg.group_by.is_empty() || agg.totals_set_id.is_some() {
                let gathered = self.ensure_single(partial_subtree)?;
                let final_agg = Aggregate {
                    input: Box::new(gathered.node),
                    phase: AggregatePhase::Final,
                    key_limit: agg.key_limit,
                    group_by: final_group_by,
                    group_types: agg.group_types,
                    group_collations: agg.group_collations,
                    grouping_sets: agg.grouping_sets,
                    totals_set_id: agg.totals_set_id,
                    aggregates: final_aggs,
                    having: agg.having,
                };
                return Ok(PlannedSubtree {
                    node: PlanNode::Aggregate(final_agg),
                    types: out_types,
                    dist: Distribution::Single,
                    est_bytes: gathered.est_bytes,
                    inputs: gathered.inputs,
                    referenced_subqueries: having_subs,
                });
            }

            // Grouped (including multi-set ROLLUP/CUBE without WITH TOTALS):
            // hash-partition partial states across AllShards by all output key columns
            // (`[group_keys..., (__grouping_id?)]`) so every shard merges its 1/N slice!
            let part_exprs: Vec<EvalExpr> = (0..key_count).map(EvalExpr::Column).collect();
            let shuffled = self.ensure_hash_partitioned(
                partial_subtree,
                &part_exprs,
                &out_key_types,
                &out_key_colls,
                NullKeyPolicy::HashNull,
            )?;
            let out_dist = shuffled.dist.clone();
            let final_agg = Aggregate {
                input: Box::new(shuffled.node),
                phase: AggregatePhase::Final,
                key_limit: agg.key_limit,
                group_by: final_group_by,
                group_types: agg.group_types,
                group_collations: agg.group_collations,
                grouping_sets: agg.grouping_sets,
                totals_set_id: None,
                aggregates: final_aggs,
                having: agg.having,
            };
            return Ok(PlannedSubtree {
                node: PlanNode::Aggregate(final_agg),
                types: out_types,
                dist: out_dist,
                est_bytes: shuffled.est_bytes,
                inputs: shuffled.inputs,
                referenced_subqueries: having_subs,
            });
        }

        // Single-phase Hash-Partitioned Shuffle for non-decomposable aggregates
        // (`COUNT(DISTINCT)`, `percentile_cont`, ordered aggregates, etc.) when a common prefix exists.
        if !common_prefix.is_empty() && agg.totals_set_id.is_none() {
            let key_exprs: Vec<EvalExpr> = common_prefix
                .iter()
                .map(|&idx| agg.group_by[idx].clone())
                .collect();
            let key_types: Vec<DataType> = common_prefix
                .iter()
                .map(|&idx| agg.group_types[idx].clone())
                .collect();
            let key_colls: Vec<Collation> = common_prefix
                .iter()
                .map(|&idx| agg.group_collations[idx])
                .collect();
            let shuffled = self.ensure_hash_partitioned(
                child,
                &key_exprs,
                &key_types,
                &key_colls,
                NullKeyPolicy::HashNull,
            )?;
            let out_dist = grouping_output_distribution(&agg, &common_prefix);
            agg.input = Box::new(shuffled.node);
            agg.phase = AggregatePhase::Single;
            return Ok(PlannedSubtree {
                node: PlanNode::Aggregate(agg),
                types: out_types,
                dist: out_dist,
                est_bytes: (shuffled.est_bytes / 4).max(1024),
                inputs: shuffled.inputs,
                referenced_subqueries: all_subs,
            });
        }

        // Non-decomposable ungrouped / global ROLLUP without common prefix -> CoordinatorOnly.
        let gathered = self.ensure_single(child)?;
        agg.input = Box::new(gathered.node);
        agg.phase = AggregatePhase::Single;
        Ok(PlannedSubtree {
            node: PlanNode::Aggregate(agg),
            types: out_types,
            dist: Distribution::Single,
            est_bytes: (gathered.est_bytes / 4).max(1024),
            inputs: gathered.inputs,
            referenced_subqueries: all_subs,
        })
    }

    /** Plan distributed `DISTINCT`: shard-local pre-distinct -> HashPartition(all) -> final Distinct. */
    fn plan_distinct(
        &mut self,
        input: PlanNode,
        column_types: Vec<DataType>,
        column_collations: Vec<Collation>,
    ) -> Result<PlannedSubtree> {
        let child = self.plan_node(input)?;
        if !child.dist.is_distributed() {
            let dist = if child.dist == Distribution::Replicated {
                Distribution::Replicated
            } else {
                Distribution::Single
            };
            return Ok(PlannedSubtree {
                node: PlanNode::Distinct {
                    input: Box::new(child.node),
                    column_types: column_types.clone(),
                    column_collations,
                },
                types: column_types,
                dist,
                est_bytes: child.est_bytes,
                inputs: child.inputs,
                referenced_subqueries: child.referenced_subqueries,
            });
        }

        // Local pre-distinct shrinks duplicates on each shard before network shuffle.
        let local_distinct = PlannedSubtree {
            node: PlanNode::Distinct {
                input: Box::new(child.node),
                column_types: column_types.clone(),
                column_collations: column_collations.clone(),
            },
            types: column_types.clone(),
            dist: child.dist,
            est_bytes: (child.est_bytes / 2).max(1024),
            inputs: child.inputs,
            referenced_subqueries: child.referenced_subqueries,
        };
        let key_exprs: Vec<EvalExpr> = (0..column_types.len()).map(EvalExpr::Column).collect();
        let shuffled = self.ensure_hash_partitioned(
            local_distinct,
            &key_exprs,
            &column_types,
            &column_collations,
            NullKeyPolicy::HashNull,
        )?;
        let out_dist = shuffled.dist.clone();
        Ok(PlannedSubtree {
            node: PlanNode::Distinct {
                input: Box::new(shuffled.node),
                column_types: column_types.clone(),
                column_collations,
            },
            types: column_types,
            dist: out_dist,
            est_bytes: shuffled.est_bytes,
            inputs: shuffled.inputs,
            referenced_subqueries: shuffled.referenced_subqueries,
        })
    }

    /** Plan distributed `DISTINCT ON (keys...)`. */
    fn plan_distinct_on(&mut self, mut d: crate::plan::DistinctOn) -> Result<PlannedSubtree> {
        let mut d_subs = BTreeSet::new();
        for k in &d.keys {
            collect_expr_subqueries(k, &mut d_subs);
        }
        self.require_no_correlated_user_subqueries(&d_subs)?;
        let child = self.plan_node(*d.input)?;
        if !child.dist.is_distributed() || d.keys.is_empty() || self.expr_needs_coordinator(&d_subs)
        {
            let mut single = self.ensure_single(child)?;
            single.referenced_subqueries.extend(d_subs);
            let types = d.input_types.clone();
            d.input = Box::new(single.node);
            return Ok(PlannedSubtree {
                node: PlanNode::DistinctOn(d),
                types,
                dist: Distribution::Single,
                est_bytes: single.est_bytes,
                inputs: single.inputs,
                referenced_subqueries: single.referenced_subqueries,
            });
        }
        let mut shuffled = self.ensure_hash_partitioned(
            child,
            &d.keys,
            &d.key_types,
            &d.key_collations,
            NullKeyPolicy::HashNull,
        )?;
        shuffled.referenced_subqueries.extend(d_subs);
        // After exchange, rows arrive unordered across senders so streaming sorted mode must reset.
        d.sorted = false;
        let out_dist = shuffled.dist.clone();
        let types = d.input_types.clone();
        d.input = Box::new(shuffled.node);
        Ok(PlannedSubtree {
            node: PlanNode::DistinctOn(d),
            types,
            dist: out_dist,
            est_bytes: shuffled.est_bytes,
            inputs: shuffled.inputs,
            referenced_subqueries: shuffled.referenced_subqueries,
        })
    }

    /** Plan distributed `LIMIT n [OFFSET m] BY keys...`. */
    fn plan_limit_by(&mut self, mut lb: crate::plan::LimitBy) -> Result<PlannedSubtree> {
        let mut lb_subs = BTreeSet::new();
        if let RowBound::Deferred(ref e) = lb.limit {
            collect_expr_subqueries(e, &mut lb_subs);
        }
        if let Some(RowBound::Deferred(ref e)) = lb.offset {
            collect_expr_subqueries(e, &mut lb_subs);
        }
        for k in &lb.keys {
            collect_expr_subqueries(k, &mut lb_subs);
        }
        self.require_no_correlated_user_subqueries(&lb_subs)?;
        let child = self.plan_node(*lb.input)?;
        if !child.dist.is_distributed()
            || lb.keys.is_empty()
            || self.expr_needs_coordinator(&lb_subs)
        {
            let mut single = self.ensure_single(child)?;
            single.referenced_subqueries.extend(lb_subs);
            let types = lb.input_types.clone();
            lb.input = Box::new(single.node);
            return Ok(PlannedSubtree {
                node: PlanNode::LimitBy(lb),
                types,
                dist: Distribution::Single,
                est_bytes: single.est_bytes,
                inputs: single.inputs,
                referenced_subqueries: single.referenced_subqueries,
            });
        }
        let mut shuffled = self.ensure_hash_partitioned(
            child,
            &lb.keys,
            &lb.key_types,
            &lb.key_collations,
            NullKeyPolicy::HashNull,
        )?;
        shuffled.referenced_subqueries.extend(lb_subs);
        lb.sorted = false;
        let out_dist = shuffled.dist.clone();
        let types = lb.input_types.clone();
        lb.input = Box::new(shuffled.node);
        Ok(PlannedSubtree {
            node: PlanNode::LimitBy(lb),
            types,
            dist: out_dist,
            est_bytes: shuffled.est_bytes,
            inputs: shuffled.inputs,
            referenced_subqueries: shuffled.referenced_subqueries,
        })
    }

    /**
     * Plan distributed `Window` functions:
     * - When all functions share a non-empty `PARTITION BY` prefix, hash-partition once.
     * - When consecutive functions have different non-empty `PARTITION BY` keys, split into
     *   sequential hash-partitioned stages so each window runs in parallel!
     * - Any window with empty `PARTITION BY` (global window) executes on `CoordinatorOnly`.
     */
    fn plan_window(&mut self, mut w: crate::plan::Window) -> Result<PlannedSubtree> {
        let mut all_win_subs = BTreeSet::new();
        for f in &w.functions {
            collect_window_func_subqueries(f, &mut all_win_subs);
        }
        self.require_no_correlated_user_subqueries(&all_win_subs)?;
        let child = self.plan_node(*w.input)?;
        let wf_types: Vec<DataType> = w.functions.iter().map(|f| f.return_type.clone()).collect();

        if !child.dist.is_distributed() || self.expr_needs_coordinator(&all_win_subs) {
            let mut out_types = child.types.clone();
            out_types.extend(wf_types);
            let mut single = self.ensure_single(child)?;
            single.referenced_subqueries.extend(all_win_subs);
            w.input = Box::new(single.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Window(w),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: single.est_bytes,
                inputs: single.inputs,
                referenced_subqueries: single.referenced_subqueries,
            });
        }

        // If every window function has a non-empty PARTITION BY, group compatible ones in order
        // so differing PARTITION BY specs become sequential parallel stages instead of falling back!
        let all_partitioned = w.functions.iter().all(|f| !f.partition_by.is_empty());
        if !all_partitioned {
            let mut out_types = child.types.clone();
            out_types.extend(wf_types);
            let mut single = self.ensure_single(child)?;
            single.referenced_subqueries.extend(all_win_subs);
            w.input = Box::new(single.node);
            return Ok(PlannedSubtree {
                node: PlanNode::Window(w),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: single.est_bytes,
                inputs: single.inputs,
                referenced_subqueries: single.referenced_subqueries,
            });
        }

        let mut current = child;
        let mut idx = 0usize;
        while idx < w.functions.len() {
            // Find the maximal contiguous batch sharing a non-empty common PARTITION BY prefix.
            let mut batch_end = idx + 1;
            let mut prefix_len = w.functions[idx].partition_by.len();
            while batch_end < w.functions.len() {
                let common = shared_expr_prefix(
                    &w.functions[idx].partition_by[..prefix_len],
                    &w.functions[idx].partition_types[..prefix_len],
                    &w.functions[idx].partition_collations[..prefix_len],
                    &w.functions[batch_end].partition_by,
                    &w.functions[batch_end].partition_types,
                    &w.functions[batch_end].partition_collations,
                );
                if common == 0 {
                    break;
                }
                prefix_len = common;
                batch_end += 1;
            }

            let part_exprs = w.functions[idx].partition_by[..prefix_len].to_vec();
            let part_types = w.functions[idx].partition_types[..prefix_len].to_vec();
            let part_colls = w.functions[idx].partition_collations[..prefix_len].to_vec();
            current = self.ensure_hash_partitioned(
                current,
                &part_exprs,
                &part_types,
                &part_colls,
                NullKeyPolicy::HashNull,
            )?;

            let batch_funcs = w.functions[idx..batch_end].to_vec();
            let mut batch_subs = BTreeSet::new();
            let mut next_types = current.types.clone();
            for f in &batch_funcs {
                collect_window_func_subqueries(f, &mut batch_subs);
                next_types.push(f.return_type.clone());
            }
            let mut refs = current.referenced_subqueries;
            refs.extend(batch_subs);
            current = PlannedSubtree {
                node: PlanNode::Window(crate::plan::Window {
                    input: Box::new(current.node),
                    functions: batch_funcs,
                }),
                types: next_types,
                dist: current.dist,
                est_bytes: current.est_bytes,
                inputs: current.inputs,
                referenced_subqueries: refs,
            };
            idx = batch_end;
        }

        Ok(current)
    }

    /** Plan distributed `SetOp` (`UNION ALL` zero-shuffle; `UNION DISTINCT`/`INTERSECT`/`EXCEPT` hash-shuffle). */
    fn plan_setop(&mut self, mut setop: crate::plan::SetOp) -> Result<PlannedSubtree> {
        // Clear any single-node shared_input optimization before slicing arms independently.
        setop.shared_input = None;
        let left = self.plan_node(*setop.left)?;
        let right = self.plan_node(*setop.right)?;
        let out_types = setop.column_types.clone();

        if matches!(setop.op, SetOpKind::UnionAll) {
            if left.dist.is_distributed() && right.dist.is_distributed() {
                let mut inputs = left.inputs;
                inputs.extend(right.inputs);
                let mut refs = left.referenced_subqueries;
                refs.extend(right.referenced_subqueries);
                let est = left.est_bytes.saturating_add(right.est_bytes);
                setop.left = Box::new(left.node);
                setop.right = Box::new(right.node);
                return Ok(PlannedSubtree {
                    node: PlanNode::SetOp(setop),
                    types: out_types,
                    dist: Distribution::Arbitrary,
                    est_bytes: est,
                    inputs,
                    referenced_subqueries: refs,
                });
            }
            if !left.dist.is_distributed() && !right.dist.is_distributed() {
                let left_s = self.ensure_single(left)?;
                let right_s = self.ensure_single(right)?;
                let mut inputs = left_s.inputs;
                inputs.extend(right_s.inputs);
                let mut refs = left_s.referenced_subqueries;
                refs.extend(right_s.referenced_subqueries);
                let est = left_s.est_bytes.saturating_add(right_s.est_bytes);
                setop.left = Box::new(left_s.node);
                setop.right = Box::new(right_s.node);
                return Ok(PlannedSubtree {
                    node: PlanNode::SetOp(setop),
                    types: out_types,
                    dist: Distribution::Single,
                    est_bytes: est,
                    inputs,
                    referenced_subqueries: refs,
                });
            }
            // Mixed distributed + Single/Replicated UNION ALL: gather to CoordinatorOnly
            // so the single arm is not duplicated N times across shards.
            let left_s = self.ensure_single(left)?;
            let right_s = self.ensure_single(right)?;
            let mut inputs = left_s.inputs;
            inputs.extend(right_s.inputs);
            let mut refs = left_s.referenced_subqueries;
            refs.extend(right_s.referenced_subqueries);
            let est = left_s.est_bytes.saturating_add(right_s.est_bytes);
            setop.left = Box::new(left_s.node);
            setop.right = Box::new(right_s.node);
            return Ok(PlannedSubtree {
                node: PlanNode::SetOp(setop),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: est,
                inputs,
                referenced_subqueries: refs,
            });
        }

        // UNION DISTINCT / INTERSECT [ALL|DISTINCT] / EXCEPT [ALL|DISTINCT]:
        // hash-partition both sides across AllShards on all supertype-aligned output columns!
        if !left.dist.is_distributed() && !right.dist.is_distributed() {
            let left_s = self.ensure_single(left)?;
            let right_s = self.ensure_single(right)?;
            let mut inputs = left_s.inputs;
            inputs.extend(right_s.inputs);
            let mut refs = left_s.referenced_subqueries;
            refs.extend(right_s.referenced_subqueries);
            let est = left_s.est_bytes.saturating_add(right_s.est_bytes);
            setop.left = Box::new(left_s.node);
            setop.right = Box::new(right_s.node);
            return Ok(PlannedSubtree {
                node: PlanNode::SetOp(setop),
                types: out_types,
                dist: Distribution::Single,
                est_bytes: est,
                inputs,
                referenced_subqueries: refs,
            });
        }

        let key_exprs: Vec<EvalExpr> = (0..out_types.len()).map(EvalExpr::Column).collect();
        let left_part = self.ensure_hash_partitioned(
            left,
            &key_exprs,
            &out_types,
            &setop.column_collations,
            NullKeyPolicy::HashNull,
        )?;
        let right_part = self.ensure_hash_partitioned(
            right,
            &key_exprs,
            &out_types,
            &setop.column_collations,
            NullKeyPolicy::HashNull,
        )?;
        let out_dist = left_part.dist.clone();
        let mut inputs = left_part.inputs;
        inputs.extend(right_part.inputs);
        let mut refs = left_part.referenced_subqueries;
        refs.extend(right_part.referenced_subqueries);
        let est = left_part.est_bytes.saturating_add(right_part.est_bytes);
        setop.left = Box::new(left_part.node);
        setop.right = Box::new(right_part.node);
        Ok(PlannedSubtree {
            node: PlanNode::SetOp(setop),
            types: out_types,
            dist: out_dist,
            est_bytes: est,
            inputs,
            referenced_subqueries: refs,
        })
    }

    /** Whether any referenced subquery is correlated or recursive and touches a user table. */
    fn expr_needs_coordinator(&self, sub_ids: &BTreeSet<usize>) -> bool {
        sub_ids.iter().any(|&id| {
            self.subqueries.get(id).is_some_and(|sub| {
                (sub.correlated || sub.reads_working_table)
                    && node_touches_user_table(&sub.plan, &self.ctes, &self.subqueries)
            })
        })
    }

    /**
     * On a multi-shard cluster, correlated or working-table subqueries that scan sharded user
     * tables cannot evaluate locally on `CoordinatorOnly` without `DistributedTableProvider`,
     * so return `UnsupportedFeature` to trigger a clean Level-2 streaming fallback.
     */
    fn require_no_correlated_user_subqueries(&self, sub_ids: &BTreeSet<usize>) -> Result<()> {
        if self.config.shard_count > 1 && self.expr_needs_coordinator(sub_ids) {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "correlated subqueries over sharded tables require Level-2 coordinator execution",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum BroadcastSide {
    Left,
    Right,
}

fn join_null_policies(kind: &JoinType) -> (NullKeyPolicy, NullKeyPolicy) {
    match kind {
        JoinType::Inner | JoinType::Semi | JoinType::RightSemi | JoinType::Asof => {
            (NullKeyPolicy::DropNull, NullKeyPolicy::DropNull)
        }
        JoinType::Left | JoinType::Anti | JoinType::AsofLeft => {
            (NullKeyPolicy::KeepLocal(0), NullKeyPolicy::DropNull)
        }
        JoinType::Right | JoinType::RightAnti => {
            (NullKeyPolicy::DropNull, NullKeyPolicy::KeepLocal(0))
        }
        JoinType::Full | JoinType::Cross => {
            (NullKeyPolicy::KeepLocal(0), NullKeyPolicy::KeepLocal(0))
        }
    }
}

fn join_output_types(left: &[DataType], right: &[DataType], join: &Join) -> Vec<DataType> {
    // Every `PlanNode::Join` — including `Semi`, `Anti`, `RightSemi`, and `RightAnti` —
    // emits the full `left ++ right` register layout (`left_width + right_width`).
    let mut out = Vec::with_capacity(left.len() + right.len());
    for (i, ty) in left.iter().enumerate() {
        if matches!(
            join.join_type,
            JoinType::Right | JoinType::Full | JoinType::RightAnti
        ) && join.left_fill.get(i).is_some_and(|v| v.is_null())
        {
            out.push(ty.make_nullable());
        } else {
            out.push(ty.clone());
        }
    }
    for (i, ty) in right.iter().enumerate() {
        if matches!(
            join.join_type,
            JoinType::Left | JoinType::Full | JoinType::AsofLeft | JoinType::Anti
        ) && join.right_fill.get(i).is_some_and(|v| v.is_null())
        {
            out.push(ty.make_nullable());
        } else {
            out.push(ty.clone());
        }
    }
    out
}

fn aggregate_output_types(agg: &Aggregate, phase: AggregatePhase) -> Vec<DataType> {
    let mut out = agg.output_key_types().into_owned();
    match phase {
        AggregatePhase::Partial => {
            for _ in &agg.aggregates {
                out.push(DataType::String);
            }
        }
        AggregatePhase::Single | AggregatePhase::Final => {
            for call in &agg.aggregates {
                out.push(call.bound.return_type.clone());
            }
        }
    }
    out
}

fn common_grouping_prefix(agg: &Aggregate) -> Vec<usize> {
    if agg.group_by.is_empty() {
        return Vec::new();
    }
    if agg.grouping_sets.is_empty() {
        return (0..agg.group_by.len()).collect();
    }
    // Intersection of key indices active in EVERY grouping set.
    let mut common: Vec<usize> = agg.grouping_sets[0].keys.clone();
    for set in &agg.grouping_sets[1..] {
        common.retain(|k| set.keys.contains(k));
    }
    common
}

fn is_colocated_for_grouping(
    dist: &Distribution,
    agg: &Aggregate,
    common_prefix: &[usize],
) -> bool {
    let Distribution::HashPartitioned {
        keys,
        null_policy: NullKeyPolicy::HashNull,
    } = dist
    else {
        return false;
    };
    if keys.is_empty() {
        return false;
    }
    // Co-located if EVERY existing partition key is present in `common_prefix` with matching base type/collation.
    keys.iter().all(|pk| {
        common_prefix.iter().any(|&g_idx| {
            matches!(agg.group_by.get(g_idx), Some(EvalExpr::Column(c)) if *c == pk.column)
                && agg.group_types.get(g_idx).map(DataType::base) == Some(pk.data_type.base())
                && agg.group_collations.get(g_idx) == Some(&pk.collation)
        })
    })
}

/**
 * Remap an input's existing `HashPartitioned` keys to their output register indices in `agg`
 * without widening or reordering the partition key list.
 */
fn remap_colocated_grouping_dist(dist: &Distribution, agg: &Aggregate) -> Distribution {
    let Distribution::HashPartitioned { keys, null_policy } = dist else {
        return Distribution::Arbitrary;
    };
    let mut remapped = Vec::with_capacity(keys.len());
    for pk in keys {
        let Some(g_idx) = agg.group_by.iter().enumerate().find_map(|(i, expr)| {
            (matches!(expr, EvalExpr::Column(c) if *c == pk.column)
                && agg.group_types.get(i).map(DataType::base) == Some(pk.data_type.base())
                && agg.group_collations.get(i) == Some(&pk.collation))
            .then_some(i)
        }) else {
            return Distribution::Arbitrary;
        };
        remapped.push(PartitionKeySpec {
            column: g_idx,
            data_type: pk.data_type.base().clone(),
            collation: pk.collation,
        });
    }
    Distribution::HashPartitioned {
        keys: remapped,
        null_policy: *null_policy,
    }
}

fn grouping_output_distribution(agg: &Aggregate, common_prefix: &[usize]) -> Distribution {
    if common_prefix.is_empty() {
        return Distribution::Arbitrary;
    }
    let keys = common_prefix
        .iter()
        .map(|&idx| PartitionKeySpec {
            column: idx,
            data_type: agg.group_types[idx].base().clone(),
            collation: agg.group_collations[idx],
        })
        .collect();
    Distribution::HashPartitioned {
        keys,
        null_policy: NullKeyPolicy::HashNull,
    }
}

fn remap_distribution_through_project(dist: &Distribution, exprs: &[EvalExpr]) -> Distribution {
    match dist {
        Distribution::Single | Distribution::Replicated | Distribution::Arbitrary => dist.clone(),
        Distribution::HashPartitioned { keys, null_policy } => {
            let mut remapped = Vec::with_capacity(keys.len());
            for key in keys {
                let Some(new_col) = exprs
                    .iter()
                    .position(|e| matches!(e, EvalExpr::Column(c) if *c == key.column))
                else {
                    return Distribution::Arbitrary;
                };
                remapped.push(PartitionKeySpec {
                    column: new_col,
                    data_type: key.data_type.clone(),
                    collation: key.collation,
                });
            }
            Distribution::HashPartitioned {
                keys: remapped,
                null_policy: *null_policy,
            }
        }
    }
}

/**
 * Determine which output registers `0..width` are actually materialized by `node`.
 *
 * Pruned scans (`SeqScan::columns`, `SortingKeyScan::columns`) omit unread registers from
 * emitted blocks; when `ensure_hash_partitioned` inserts a synthetic key-alignment
 * `Project`, unmaterialized registers must emit constant default placeholders rather than
 * `EvalExpr::Column(i)` so block evaluation never reads a pruned slot.
 */
fn materialized_register_mask(node: &PlanNode, width: usize) -> Vec<bool> {
    match node {
        PlanNode::SeqScan(scan) => match &scan.columns {
            Some(cols) => {
                let mut mask = vec![false; width];
                for &col in cols {
                    if col < width {
                        mask[col] = true;
                    }
                }
                if scan.include_row_locator && scan.column_count < width {
                    mask[scan.column_count] = true;
                }
                mask
            }
            None => vec![true; width],
        },
        PlanNode::SortingKeyScan(scan) => match &scan.columns {
            Some(cols) => {
                let mut mask = vec![false; width];
                for &col in cols {
                    if col < width {
                        mask[col] = true;
                    }
                }
                if scan.include_row_locator && scan.column_count < width {
                    mask[scan.column_count] = true;
                }
                mask
            }
            None => vec![true; width],
        },
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Parallel { input } => materialized_register_mask(input, width),
        PlanNode::DistinctOn(d) => materialized_register_mask(&d.input, width),
        PlanNode::LimitBy(lb) => materialized_register_mask(&lb.input, width),
        PlanNode::Fill(fill) => materialized_register_mask(&fill.input, width),
        PlanNode::Join(join) => {
            let mut mask = materialized_register_mask(&join.left, join.left_width);
            mask.extend(materialized_register_mask(&join.right, join.right_width));
            mask.resize(width, true);
            mask
        }
        _ => vec![true; width],
    }
}

fn shift_distribution(dist: &Distribution, offset: usize) -> Distribution {
    match dist {
        Distribution::HashPartitioned { keys, null_policy } => Distribution::HashPartitioned {
            keys: keys
                .iter()
                .map(|k| PartitionKeySpec {
                    column: k.column + offset,
                    data_type: k.data_type.clone(),
                    collation: k.collation,
                })
                .collect(),
            null_policy: *null_policy,
        },
        other => other.clone(),
    }
}

fn shared_expr_prefix(
    a_exprs: &[EvalExpr],
    a_types: &[DataType],
    a_colls: &[Collation],
    b_exprs: &[EvalExpr],
    b_types: &[DataType],
    b_colls: &[Collation],
) -> usize {
    let limit = a_exprs.len().min(b_exprs.len());
    let mut matched = 0;
    for i in 0..limit {
        if coordinator_expr::same_expression(&a_exprs[i], &b_exprs[i])
            && a_types[i] == b_types[i]
            && a_colls[i] == b_colls[i]
        {
            matched += 1;
        } else {
            break;
        }
    }
    matched
}

/** Collect all expression subquery IDs referenced anywhere inside `expr`. */
fn collect_expr_subqueries(expr: &EvalExpr, out: &mut BTreeSet<usize>) {
    match expr {
        EvalExpr::InSubquery { subject, id, .. } => {
            out.insert(*id);
            collect_expr_subqueries(subject, out);
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            out.insert(*id);
            for s in subjects {
                collect_expr_subqueries(s, out);
            }
        }
        EvalExpr::Exists { id, .. } | EvalExpr::ScalarSubquery(id) => {
            out.insert(*id);
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => collect_expr_subqueries(operand, out),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right)
        | EvalExpr::NullIf { left, right, .. } => {
            collect_expr_subqueries(left, out);
            collect_expr_subqueries(right, out);
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Func { args, .. }
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => {
            for a in args {
                collect_expr_subqueries(a, out);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for a in args {
                collect_expr_subqueries(a, out);
            }
            for l in lambdas {
                collect_expr_subqueries(&l.body, out);
            }
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            collect_expr_subqueries(subject, out);
            collect_expr_subqueries(low, out);
            collect_expr_subqueries(high, out);
        }
        EvalExpr::InList { subject, items, .. } => {
            collect_expr_subqueries(subject, out);
            for item in items {
                collect_expr_subqueries(item, out);
            }
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(op) = operand {
                collect_expr_subqueries(op, out);
            }
            for w in whens {
                collect_expr_subqueries(&w.when, out);
                collect_expr_subqueries(&w.then, out);
            }
            if let Some(el) = else_expr {
                collect_expr_subqueries(el, out);
            }
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            collect_expr_subqueries(subject, out);
            collect_expr_subqueries(pattern, out);
            if let Some(esc) = escape {
                collect_expr_subqueries(esc, out);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                collect_expr_subqueries(k, out);
                collect_expr_subqueries(v, out);
            }
        }
        EvalExpr::Literal(_) | EvalExpr::Column(_) | EvalExpr::Now(_) => {}
    }
}

/** Collect subquery IDs from a `Fill` operator's bounds, steps, staleness, and interpolations. */
fn collect_fill_subqueries(fill: &crate::plan::Fill, out: &mut BTreeSet<usize>) {
    for key in &fill.keys {
        if let Some(ref spec) = key.fill {
            if let Some(ref e) = spec.from {
                collect_expr_subqueries(e, out);
            }
            if let Some(ref e) = spec.to {
                collect_expr_subqueries(e, out);
            }
            collect_expr_subqueries(&spec.step, out);
            if let Some(ref e) = spec.staleness {
                collect_expr_subqueries(e, out);
            }
        }
    }
    for (_, interp) in &fill.interpolations {
        if let crate::plan::FillInterpolate::Expr(e) = interp {
            collect_expr_subqueries(e, out);
        }
    }
}

/** Collect subquery IDs from one `WindowFunc` (`partition_by`, `order_by`, kind args/filter). */
fn collect_window_func_subqueries(wf: &crate::plan::WindowFunc, out: &mut BTreeSet<usize>) {
    for e in &wf.partition_by {
        collect_expr_subqueries(e, out);
    }
    for k in &wf.order_by {
        collect_expr_subqueries(&k.expr, out);
    }
    match &wf.kind {
        crate::window::WindowFuncKind::Aggregate(call) => {
            for a in &call.args {
                collect_expr_subqueries(a, out);
            }
            if let Some(ref f) = call.filter {
                collect_expr_subqueries(f, out);
            }
            for ob in &call.order_by {
                collect_expr_subqueries(&ob.expr, out);
            }
        }
        crate::window::WindowFuncKind::Ntile(e) => collect_expr_subqueries(e, out),
        crate::window::WindowFuncKind::NonNegativeDerivative {
            metric,
            timestamp,
            interval,
            ..
        } => {
            collect_expr_subqueries(metric, out);
            collect_expr_subqueries(timestamp, out);
            if let Some(iv) = interval {
                collect_expr_subqueries(iv, out);
            }
        }
        crate::window::WindowFuncKind::Lag {
            expr,
            offset,
            default,
            ..
        }
        | crate::window::WindowFuncKind::Lead {
            expr,
            offset,
            default,
            ..
        } => {
            collect_expr_subqueries(expr, out);
            collect_expr_subqueries(offset, out);
            collect_expr_subqueries(default, out);
        }
        crate::window::WindowFuncKind::NthValue { expr, n, .. } => {
            collect_expr_subqueries(expr, out);
            collect_expr_subqueries(n, out);
        }
        crate::window::WindowFuncKind::FirstValue { expr, .. }
        | crate::window::WindowFuncKind::LastValue { expr, .. } => {
            collect_expr_subqueries(expr, out);
        }
        crate::window::WindowFuncKind::RowNumber
        | crate::window::WindowFuncKind::Rank
        | crate::window::WindowFuncKind::DenseRank
        | crate::window::WindowFuncKind::PercentRank
        | crate::window::WindowFuncKind::CumeDist => {}
    }
}

/** Rewrite every reference to subquery `old_id` inside `expr` to `new_id`. */
fn rewrite_expr_subquery_id(expr: &mut EvalExpr, old_id: usize, new_id: usize) {
    match expr {
        EvalExpr::InSubquery { subject, id, .. } => {
            if *id == old_id {
                *id = new_id;
            }
            rewrite_expr_subquery_id(subject, old_id, new_id);
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            if *id == old_id {
                *id = new_id;
            }
            for s in subjects {
                rewrite_expr_subquery_id(s, old_id, new_id);
            }
        }
        EvalExpr::Exists { id, .. } | EvalExpr::ScalarSubquery(id) => {
            if *id == old_id {
                *id = new_id;
            }
        }
        EvalExpr::Unary { operand, .. }
        | EvalExpr::IsNull(operand)
        | EvalExpr::NotNull(operand)
        | EvalExpr::Cast { operand, .. }
        | EvalExpr::Subcolumn { operand, .. } => rewrite_expr_subquery_id(operand, old_id, new_id),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. }
        | EvalExpr::And(left, right)
        | EvalExpr::Or(left, right)
        | EvalExpr::NullIf { left, right, .. } => {
            rewrite_expr_subquery_id(left, old_id, new_id);
            rewrite_expr_subquery_id(right, old_id, new_id);
        }
        EvalExpr::Logic { args, .. }
        | EvalExpr::Coalesce(args)
        | EvalExpr::Func { args, .. }
        | EvalExpr::Array(args)
        | EvalExpr::Tuple(args) => {
            for a in args {
                rewrite_expr_subquery_id(a, old_id, new_id);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for a in args {
                rewrite_expr_subquery_id(a, old_id, new_id);
            }
            for l in lambdas {
                rewrite_expr_subquery_id(&mut l.body, old_id, new_id);
            }
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            rewrite_expr_subquery_id(subject, old_id, new_id);
            rewrite_expr_subquery_id(low, old_id, new_id);
            rewrite_expr_subquery_id(high, old_id, new_id);
        }
        EvalExpr::InList { subject, items, .. } => {
            rewrite_expr_subquery_id(subject, old_id, new_id);
            for item in items {
                rewrite_expr_subquery_id(item, old_id, new_id);
            }
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(op) = operand {
                rewrite_expr_subquery_id(op, old_id, new_id);
            }
            for w in whens {
                rewrite_expr_subquery_id(&mut w.when, old_id, new_id);
                rewrite_expr_subquery_id(&mut w.then, old_id, new_id);
            }
            if let Some(el) = else_expr {
                rewrite_expr_subquery_id(el, old_id, new_id);
            }
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            rewrite_expr_subquery_id(subject, old_id, new_id);
            rewrite_expr_subquery_id(pattern, old_id, new_id);
            if let Some(esc) = escape {
                rewrite_expr_subquery_id(esc, old_id, new_id);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                rewrite_expr_subquery_id(k, old_id, new_id);
                rewrite_expr_subquery_id(v, old_id, new_id);
            }
        }
        EvalExpr::Literal(_) | EvalExpr::Column(_) | EvalExpr::Now(_) => {}
    }
}

/** Rewrite every reference to subquery `old_id` to `new_id` inside one stage's operator tree. */
fn rewrite_node_subquery_id(node: &mut PlanNode, old_id: usize, new_id: usize) {
    match node {
        PlanNode::SortingKeyScan(s) => {
            if let Some(ref mut pw) = s.prewhere {
                rewrite_expr_subquery_id(pw, old_id, new_id);
            }
        }
        PlanNode::Filter { input, predicate } => {
            rewrite_expr_subquery_id(predicate, old_id, new_id);
            rewrite_node_subquery_id(input, old_id, new_id);
        }
        PlanNode::Project { input, exprs, .. } | PlanNode::Expand { input, exprs, .. } => {
            for e in exprs {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            rewrite_node_subquery_id(input, old_id, new_id);
        }
        PlanNode::Sort { input, keys, .. } => {
            for k in keys {
                rewrite_expr_subquery_id(&mut k.expr, old_id, new_id);
            }
            rewrite_node_subquery_id(input, old_id, new_id);
        }
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => {
            if let Some(RowBound::Deferred(e)) = limit {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            if let Some(RowBound::Deferred(e)) = offset {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            for k in tie_keys {
                rewrite_expr_subquery_id(&mut k.expr, old_id, new_id);
            }
            rewrite_node_subquery_id(input, old_id, new_id);
        }
        PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => rewrite_node_subquery_id(input, old_id, new_id),
        PlanNode::DistinctOn(d) => {
            for k in &mut d.keys {
                rewrite_expr_subquery_id(k, old_id, new_id);
            }
            rewrite_node_subquery_id(&mut d.input, old_id, new_id);
        }
        PlanNode::LimitBy(lb) => {
            if let RowBound::Deferred(ref mut e) = lb.limit {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            if let Some(RowBound::Deferred(ref mut e)) = lb.offset {
                rewrite_expr_subquery_id(e, old_id, new_id);
            }
            for k in &mut lb.keys {
                rewrite_expr_subquery_id(k, old_id, new_id);
            }
            rewrite_node_subquery_id(&mut lb.input, old_id, new_id);
        }
        PlanNode::Fill(f) => {
            for key in &mut f.keys {
                if let Some(ref mut spec) = key.fill {
                    if let Some(ref mut e) = spec.from {
                        rewrite_expr_subquery_id(e, old_id, new_id);
                    }
                    if let Some(ref mut e) = spec.to {
                        rewrite_expr_subquery_id(e, old_id, new_id);
                    }
                    rewrite_expr_subquery_id(&mut spec.step, old_id, new_id);
                    if let Some(ref mut e) = spec.staleness {
                        rewrite_expr_subquery_id(e, old_id, new_id);
                    }
                }
            }
            for (_, interp) in &mut f.interpolations {
                if let crate::plan::FillInterpolate::Expr(e) = interp {
                    rewrite_expr_subquery_id(e, old_id, new_id);
                }
            }
            rewrite_node_subquery_id(&mut f.input, old_id, new_id);
        }
        PlanNode::Unpivot(u) => rewrite_node_subquery_id(&mut u.input, old_id, new_id),
        PlanNode::Aggregate(a) => {
            for g in &mut a.group_by {
                rewrite_expr_subquery_id(g, old_id, new_id);
            }
            for call in &mut a.aggregates {
                for arg in &mut call.args {
                    rewrite_expr_subquery_id(arg, old_id, new_id);
                }
                if let Some(ref mut flt) = call.filter {
                    rewrite_expr_subquery_id(flt, old_id, new_id);
                }
                for ob in &mut call.order_by {
                    rewrite_expr_subquery_id(&mut ob.expr, old_id, new_id);
                }
            }
            if let Some(ref mut h) = a.having {
                rewrite_expr_subquery_id(h, old_id, new_id);
            }
            rewrite_node_subquery_id(&mut a.input, old_id, new_id);
        }
        PlanNode::Window(w) => {
            for wf in &mut w.functions {
                for e in &mut wf.partition_by {
                    rewrite_expr_subquery_id(e, old_id, new_id);
                }
                for k in &mut wf.order_by {
                    rewrite_expr_subquery_id(&mut k.expr, old_id, new_id);
                }
                match &mut wf.kind {
                    crate::window::WindowFuncKind::Aggregate(call) => {
                        for a in &mut call.args {
                            rewrite_expr_subquery_id(a, old_id, new_id);
                        }
                        if let Some(ref mut f) = call.filter {
                            rewrite_expr_subquery_id(f, old_id, new_id);
                        }
                        for ob in &mut call.order_by {
                            rewrite_expr_subquery_id(&mut ob.expr, old_id, new_id);
                        }
                    }
                    crate::window::WindowFuncKind::Ntile(e) => {
                        rewrite_expr_subquery_id(e, old_id, new_id);
                    }
                    crate::window::WindowFuncKind::NonNegativeDerivative {
                        metric,
                        timestamp,
                        interval,
                        ..
                    } => {
                        rewrite_expr_subquery_id(metric, old_id, new_id);
                        rewrite_expr_subquery_id(timestamp, old_id, new_id);
                        if let Some(iv) = interval {
                            rewrite_expr_subquery_id(iv, old_id, new_id);
                        }
                    }
                    crate::window::WindowFuncKind::Lag {
                        expr,
                        offset,
                        default,
                        ..
                    }
                    | crate::window::WindowFuncKind::Lead {
                        expr,
                        offset,
                        default,
                        ..
                    } => {
                        rewrite_expr_subquery_id(expr, old_id, new_id);
                        rewrite_expr_subquery_id(offset, old_id, new_id);
                        rewrite_expr_subquery_id(default, old_id, new_id);
                    }
                    crate::window::WindowFuncKind::NthValue { expr, n, .. } => {
                        rewrite_expr_subquery_id(expr, old_id, new_id);
                        rewrite_expr_subquery_id(n, old_id, new_id);
                    }
                    crate::window::WindowFuncKind::FirstValue { expr, .. }
                    | crate::window::WindowFuncKind::LastValue { expr, .. } => {
                        rewrite_expr_subquery_id(expr, old_id, new_id);
                    }
                    _ => {}
                }
            }
            rewrite_node_subquery_id(&mut w.input, old_id, new_id);
        }
        PlanNode::Join(j) => {
            if let Some(ref mut on) = j.on {
                rewrite_expr_subquery_id(on, old_id, new_id);
            }
            rewrite_join_strategy_subquery_id(&mut j.strategy, old_id, new_id);
            rewrite_node_subquery_id(&mut j.left, old_id, new_id);
            rewrite_node_subquery_id(&mut j.right, old_id, new_id);
        }
        PlanNode::LateralJoin(lj) => {
            if let Some(ref mut on) = lj.on {
                rewrite_expr_subquery_id(on, old_id, new_id);
            }
            rewrite_node_subquery_id(&mut lj.left, old_id, new_id);
            if let LateralRight::Subquery(sub) = &mut lj.right {
                rewrite_node_subquery_id(sub, old_id, new_id);
            }
        }
        PlanNode::SetOp(s) => {
            rewrite_node_subquery_id(&mut s.left, old_id, new_id);
            rewrite_node_subquery_id(&mut s.right, old_id, new_id);
        }
        PlanNode::Values { rows } => {
            for row in rows {
                for e in row {
                    rewrite_expr_subquery_id(e, old_id, new_id);
                }
            }
        }
        _ => {}
    }
}

/** Whether `node` scans any `SYSTEM` or `TEMPORARY` table (directly or via CTEs). */
fn node_touches_local_table(node: &PlanNode, ctes: &[CtePlan]) -> bool {
    match node {
        PlanNode::SeqScan(s) => s.db == DatabaseId::SYSTEM || s.db == DatabaseId::TEMPORARY,
        PlanNode::SortingKeyScan(s) => s.db == DatabaseId::SYSTEM || s.db == DatabaseId::TEMPORARY,
        PlanNode::SystemTableScan(_) => true,
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => node_touches_local_table(input, ctes),
        PlanNode::DistinctOn(d) => node_touches_local_table(&d.input, ctes),
        PlanNode::LimitBy(lb) => node_touches_local_table(&lb.input, ctes),
        PlanNode::Fill(f) => node_touches_local_table(&f.input, ctes),
        PlanNode::Unpivot(u) => node_touches_local_table(&u.input, ctes),
        PlanNode::Aggregate(a) => node_touches_local_table(&a.input, ctes),
        PlanNode::Window(w) => node_touches_local_table(&w.input, ctes),
        PlanNode::Join(j) => {
            node_touches_local_table(&j.left, ctes) || node_touches_local_table(&j.right, ctes)
        }
        PlanNode::LateralJoin(lj) => {
            node_touches_local_table(&lj.left, ctes)
                || match &lj.right {
                    LateralRight::Subquery(sub) => node_touches_local_table(sub, ctes),
                    LateralRight::TableFunction { .. } => false,
                }
        }
        PlanNode::SetOp(s) => {
            node_touches_local_table(&s.left, ctes) || node_touches_local_table(&s.right, ctes)
        }
        PlanNode::CteScan { id, .. } => match ctes.get(*id) {
            Some(CtePlan::Materialized { body, .. }) => node_touches_local_table(body, ctes),
            Some(CtePlan::Recursive { seed, step, .. }) => {
                node_touches_local_table(seed, ctes) || node_touches_local_table(step, ctes)
            }
            None => false,
        },
        _ => false,
    }
}

/** Whether any subquery ID in `ids` transitively scans a user database table. */
fn subqueries_touch_user_table(
    ids: &BTreeSet<usize>,
    ctes: &[CtePlan],
    subqueries: &[crate::plan::SubPlan],
) -> bool {
    ids.iter().any(|&id| {
        subqueries
            .get(id)
            .is_some_and(|s| node_touches_user_table(&s.plan, ctes, subqueries))
    })
}

/** Whether `node` (transitively through CTEs and subqueries) scans any user database table. */
fn node_touches_user_table(
    node: &PlanNode,
    ctes: &[CtePlan],
    subqueries: &[crate::plan::SubPlan],
) -> bool {
    match node {
        PlanNode::SeqScan(s) => s.db != DatabaseId::SYSTEM && s.db != DatabaseId::TEMPORARY,
        PlanNode::SortingKeyScan(s) => {
            if s.db != DatabaseId::SYSTEM && s.db != DatabaseId::TEMPORARY {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let Some(ref pw) = s.prewhere {
                collect_expr_subqueries(pw, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Values { rows } => {
            let mut ids = BTreeSet::new();
            for row in rows {
                for e in row {
                    collect_expr_subqueries(e, &mut ids);
                }
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Filter { input, predicate } => {
            if node_touches_user_table(input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            collect_expr_subqueries(predicate, &mut ids);
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Project { input, exprs, .. } | PlanNode::Expand { input, exprs, .. } => {
            if node_touches_user_table(input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for e in exprs {
                collect_expr_subqueries(e, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Sort { input, keys, .. } => {
            if node_touches_user_table(input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for k in keys {
                collect_expr_subqueries(&k.expr, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => {
            if node_touches_user_table(input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let Some(RowBound::Deferred(e)) = limit {
                collect_expr_subqueries(e, &mut ids);
            }
            if let Some(RowBound::Deferred(e)) = offset {
                collect_expr_subqueries(e, &mut ids);
            }
            for k in tie_keys {
                collect_expr_subqueries(&k.expr, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => node_touches_user_table(input, ctes, subqueries),
        PlanNode::DistinctOn(d) => {
            if node_touches_user_table(&d.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for k in &d.keys {
                collect_expr_subqueries(k, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::LimitBy(lb) => {
            if node_touches_user_table(&lb.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let RowBound::Deferred(ref e) = lb.limit {
                collect_expr_subqueries(e, &mut ids);
            }
            if let Some(RowBound::Deferred(ref e)) = lb.offset {
                collect_expr_subqueries(e, &mut ids);
            }
            for k in &lb.keys {
                collect_expr_subqueries(k, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Fill(f) => {
            if node_touches_user_table(&f.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            collect_fill_subqueries(f, &mut ids);
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Unpivot(u) => node_touches_user_table(&u.input, ctes, subqueries),
        PlanNode::Aggregate(a) => {
            if node_touches_user_table(&a.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for g in &a.group_by {
                collect_expr_subqueries(g, &mut ids);
            }
            for call in &a.aggregates {
                for arg in &call.args {
                    collect_expr_subqueries(arg, &mut ids);
                }
                if let Some(ref f) = call.filter {
                    collect_expr_subqueries(f, &mut ids);
                }
                for ob in &call.order_by {
                    collect_expr_subqueries(&ob.expr, &mut ids);
                }
            }
            if let Some(ref h) = a.having {
                collect_expr_subqueries(h, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Window(w) => {
            if node_touches_user_table(&w.input, ctes, subqueries) {
                return true;
            }
            let mut ids = BTreeSet::new();
            for wf in &w.functions {
                collect_window_func_subqueries(wf, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::Join(j) => {
            if node_touches_user_table(&j.left, ctes, subqueries)
                || node_touches_user_table(&j.right, ctes, subqueries)
            {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let Some(ref on) = j.on {
                collect_expr_subqueries(on, &mut ids);
            }
            collect_join_strategy_subqueries(&j.strategy, &mut ids);
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::LateralJoin(lj) => {
            if node_touches_user_table(&lj.left, ctes, subqueries)
                || match &lj.right {
                    LateralRight::Subquery(sub) => node_touches_user_table(sub, ctes, subqueries),
                    LateralRight::TableFunction { .. } => false,
                }
            {
                return true;
            }
            let mut ids = BTreeSet::new();
            if let Some(ref on) = lj.on {
                collect_expr_subqueries(on, &mut ids);
            }
            subqueries_touch_user_table(&ids, ctes, subqueries)
        }
        PlanNode::SetOp(s) => {
            node_touches_user_table(&s.left, ctes, subqueries)
                || node_touches_user_table(&s.right, ctes, subqueries)
        }
        PlanNode::CteScan { id, .. } => match ctes.get(*id) {
            Some(CtePlan::Materialized { body, .. }) => {
                node_touches_user_table(body, ctes, subqueries)
            }
            Some(CtePlan::Recursive { seed, step, .. }) => {
                node_touches_user_table(seed, ctes, subqueries)
                    || node_touches_user_table(step, ctes, subqueries)
            }
            None => false,
        },
        _ => false,
    }
}

/**
 * Collect every table (`"db.table"`, sorted and deduplicated) accessed by `plan`, including
 * user tables, system tables, temporary tables, DML targets, CTEs, subqueries, and
 * materialized view delta plans.
 *
 * # Returns
 *
 * Sorted unique `"database.table"` strings referenced anywhere in `plan`.
 */
pub fn collect_plan_tables(plan: &Plan, catalog: &dyn Catalog) -> Vec<String> {
    let mut set = BTreeSet::new();
    collect_node_all_tables(&plan.root, catalog, &mut set);
    for cte in &plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => collect_node_all_tables(body, catalog, &mut set),
            CtePlan::Recursive { seed, step, .. } => {
                collect_node_all_tables(seed, catalog, &mut set);
                collect_node_all_tables(step, catalog, &mut set);
            }
        }
    }
    for sub in &plan.subqueries {
        collect_node_all_tables(&sub.plan, catalog, &mut set);
    }
    set.into_iter().collect()
}

fn format_plan_table(db: DatabaseId, table: &str, catalog: &dyn Catalog) -> String {
    let db_name = if db == DatabaseId::SYSTEM {
        "system"
    } else if db == DatabaseId::TEMPORARY {
        "_temporary_and_external_tables"
    } else {
        catalog.database_name(db).unwrap_or("default")
    };
    format!("{db_name}.{table}")
}

fn collect_insert_tables(ins: &crate::Insert, catalog: &dyn Catalog, out: &mut BTreeSet<String>) {
    out.insert(format_plan_table(ins.db, &ins.table, catalog));
    collect_node_all_tables(&ins.source, catalog, out);
    for mv in &ins.mv_plans {
        collect_insert_tables(&mv.insert, catalog, out);
    }
}

fn collect_node_all_tables(node: &PlanNode, catalog: &dyn Catalog, out: &mut BTreeSet<String>) {
    match node {
        PlanNode::SeqScan(s) => {
            out.insert(format_plan_table(s.db, &s.table, catalog));
        }
        PlanNode::SortingKeyScan(s) => {
            out.insert(format_plan_table(s.db, &s.table, catalog));
        }
        PlanNode::SystemTableScan(s) => {
            out.insert(format!("system.{}", s.table.table().name()));
        }
        PlanNode::Insert(ins) => {
            collect_insert_tables(ins, catalog, out);
        }
        PlanNode::InsertFunction(ins) => {
            collect_node_all_tables(&ins.source, catalog, out);
        }
        PlanNode::Update(upd) => {
            out.insert(format_plan_table(upd.db, &upd.table, catalog));
            collect_node_all_tables(&upd.input, catalog, out);
        }
        PlanNode::Delete(del) => {
            out.insert(format_plan_table(del.db, &del.table, catalog));
            collect_node_all_tables(&del.input, catalog, out);
        }
        PlanNode::Merge(m) => {
            out.insert(format_plan_table(m.db, &m.table, catalog));
            collect_node_all_tables(&m.input, catalog, out);
            for mv in &m.mv_plans {
                collect_insert_tables(&mv.insert, catalog, out);
            }
        }
        PlanNode::Explain { scans, probes, .. } => {
            for scan in scans {
                out.insert(format_plan_table(scan.db, &scan.table, catalog));
            }
            for probe in probes {
                collect_node_all_tables(probe, catalog, out);
            }
        }
        PlanNode::ExplainAnalyze(ea) => collect_node_all_tables(&ea.inner, catalog, out),
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => collect_node_all_tables(input, catalog, out),
        PlanNode::DistinctOn(d) => collect_node_all_tables(&d.input, catalog, out),
        PlanNode::LimitBy(lb) => collect_node_all_tables(&lb.input, catalog, out),
        PlanNode::Fill(f) => collect_node_all_tables(&f.input, catalog, out),
        PlanNode::Unpivot(u) => collect_node_all_tables(&u.input, catalog, out),
        PlanNode::Aggregate(a) => collect_node_all_tables(&a.input, catalog, out),
        PlanNode::Window(w) => collect_node_all_tables(&w.input, catalog, out),
        PlanNode::Join(j) => {
            collect_node_all_tables(&j.left, catalog, out);
            collect_node_all_tables(&j.right, catalog, out);
        }
        PlanNode::LateralJoin(lj) => {
            collect_node_all_tables(&lj.left, catalog, out);
            if let LateralRight::Subquery(sub) = &lj.right {
                collect_node_all_tables(sub, catalog, out);
            }
        }
        PlanNode::SetOp(s) => {
            collect_node_all_tables(&s.left, catalog, out);
            collect_node_all_tables(&s.right, catalog, out);
        }
        _ => {}
    }
}

/** Collect every user base table `(db_name, table_name)` referenced in `plan` (lowercase, sorted). */
pub fn collect_plan_user_tables(plan: &Plan, catalog: &dyn Catalog) -> Vec<(String, String)> {
    let mut set = BTreeSet::new();
    collect_node_user_tables(&plan.root, catalog, &mut set);
    for cte in &plan.ctes {
        match cte {
            CtePlan::Materialized { body, .. } => collect_node_user_tables(body, catalog, &mut set),
            CtePlan::Recursive { seed, step, .. } => {
                collect_node_user_tables(seed, catalog, &mut set);
                collect_node_user_tables(step, catalog, &mut set);
            }
        }
    }
    for sub in &plan.subqueries {
        collect_node_user_tables(&sub.plan, catalog, &mut set);
    }
    set.into_iter().collect()
}

fn collect_node_user_tables(
    node: &PlanNode,
    catalog: &dyn Catalog,
    out: &mut BTreeSet<(String, String)>,
) {
    match node {
        PlanNode::SeqScan(s) if s.db != DatabaseId::SYSTEM && s.db != DatabaseId::TEMPORARY => {
            if let Some(db_name) = catalog.database_name(s.db) {
                out.insert((db_name.to_ascii_lowercase(), s.table.to_ascii_lowercase()));
            }
        }
        PlanNode::SortingKeyScan(s)
            if s.db != DatabaseId::SYSTEM && s.db != DatabaseId::TEMPORARY =>
        {
            if let Some(db_name) = catalog.database_name(s.db) {
                out.insert((db_name.to_ascii_lowercase(), s.table.to_ascii_lowercase()));
            }
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Expand { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Loop { input, .. }
        | PlanNode::Parallel { input } => collect_node_user_tables(input, catalog, out),
        PlanNode::DistinctOn(d) => collect_node_user_tables(&d.input, catalog, out),
        PlanNode::LimitBy(lb) => collect_node_user_tables(&lb.input, catalog, out),
        PlanNode::Fill(f) => collect_node_user_tables(&f.input, catalog, out),
        PlanNode::Unpivot(u) => collect_node_user_tables(&u.input, catalog, out),
        PlanNode::Aggregate(a) => collect_node_user_tables(&a.input, catalog, out),
        PlanNode::Window(w) => collect_node_user_tables(&w.input, catalog, out),
        PlanNode::Join(j) => {
            collect_node_user_tables(&j.left, catalog, out);
            collect_node_user_tables(&j.right, catalog, out);
        }
        PlanNode::LateralJoin(lj) => {
            collect_node_user_tables(&lj.left, catalog, out);
            if let LateralRight::Subquery(sub) = &lj.right {
                collect_node_user_tables(sub, catalog, out);
            }
        }
        PlanNode::SetOp(s) => {
            collect_node_user_tables(&s.left, catalog, out);
            collect_node_user_tables(&s.right, catalog, out);
        }
        _ => {}
    }
}

/** Remove any single-node `PlanNode::Parallel` wrappers before distributed stage slicing. */
fn strip_parallel(node: PlanNode) -> PlanNode {
    match node {
        PlanNode::Parallel { input } => strip_parallel(*input),
        PlanNode::Filter { input, predicate } => PlanNode::Filter {
            input: Box::new(strip_parallel(*input)),
            predicate,
        },
        PlanNode::Expand {
            input,
            exprs,
            array_types,
            left,
        } => PlanNode::Expand {
            input: Box::new(strip_parallel(*input)),
            exprs,
            array_types,
            left,
        },
        PlanNode::Project {
            input,
            exprs,
            types,
        } => PlanNode::Project {
            input: Box::new(strip_parallel(*input)),
            exprs,
            types,
        },
        PlanNode::Sort {
            input,
            input_types,
            keys,
            limit,
        } => PlanNode::Sort {
            input: Box::new(strip_parallel(*input)),
            input_types,
            keys,
            limit,
        },
        PlanNode::Limit {
            input,
            limit,
            offset,
            tie_keys,
        } => PlanNode::Limit {
            input: Box::new(strip_parallel(*input)),
            limit,
            offset,
            tie_keys,
        },
        PlanNode::Distinct {
            input,
            column_types,
            column_collations,
        } => PlanNode::Distinct {
            input: Box::new(strip_parallel(*input)),
            column_types,
            column_collations,
        },
        PlanNode::DistinctOn(mut d) => {
            d.input = Box::new(strip_parallel(*d.input));
            PlanNode::DistinctOn(d)
        }
        PlanNode::LimitBy(mut lb) => {
            lb.input = Box::new(strip_parallel(*lb.input));
            PlanNode::LimitBy(lb)
        }
        PlanNode::Fill(mut f) => {
            f.input = Box::new(strip_parallel(*f.input));
            PlanNode::Fill(f)
        }
        PlanNode::Unpivot(mut u) => {
            u.input = Box::new(strip_parallel(*u.input));
            PlanNode::Unpivot(u)
        }
        PlanNode::Aggregate(mut a) => {
            a.input = Box::new(strip_parallel(*a.input));
            PlanNode::Aggregate(a)
        }
        PlanNode::Window(mut w) => {
            w.input = Box::new(strip_parallel(*w.input));
            PlanNode::Window(w)
        }
        PlanNode::Join(mut j) => {
            j.left = Box::new(strip_parallel(*j.left));
            j.right = Box::new(strip_parallel(*j.right));
            PlanNode::Join(j)
        }
        PlanNode::LateralJoin(mut lj) => {
            lj.left = strip_parallel(lj.left);
            if let LateralRight::Subquery(sub) = lj.right {
                lj.right = LateralRight::Subquery(Box::new(strip_parallel(*sub)));
            }
            PlanNode::LateralJoin(lj)
        }
        PlanNode::SetOp(mut s) => {
            s.left = Box::new(strip_parallel(*s.left));
            s.right = Box::new(strip_parallel(*s.right));
            PlanNode::SetOp(s)
        }
        PlanNode::Loop {
            input,
            column_count,
        } => PlanNode::Loop {
            input: Box::new(strip_parallel(*input)),
            column_count,
        },
        other => other,
    }
}

/** Collect subquery IDs from `JoinStrategy` key expressions (`Hash` and `Asof`). */
fn collect_join_strategy_subqueries(strategy: &JoinStrategy, out: &mut BTreeSet<usize>) {
    match strategy {
        JoinStrategy::NestedLoop => {}
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            ..
        } => {
            for expr in left_keys.iter().chain(right_keys.iter()) {
                collect_expr_subqueries(expr, out);
            }
        }
        JoinStrategy::Asof {
            left_eq_keys,
            right_eq_keys,
            left_ineq_key,
            right_ineq_key,
            ..
        } => {
            for expr in left_eq_keys.iter().chain(right_eq_keys.iter()) {
                collect_expr_subqueries(expr, out);
            }
            collect_expr_subqueries(left_ineq_key, out);
            collect_expr_subqueries(right_ineq_key, out);
        }
    }
}

/** Rewrite subquery ID `old_id` to `new_id` inside `JoinStrategy` key expressions. */
fn rewrite_join_strategy_subquery_id(strategy: &mut JoinStrategy, old_id: usize, new_id: usize) {
    match strategy {
        JoinStrategy::NestedLoop => {}
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            ..
        } => {
            for expr in left_keys.iter_mut().chain(right_keys.iter_mut()) {
                rewrite_expr_subquery_id(expr, old_id, new_id);
            }
        }
        JoinStrategy::Asof {
            left_eq_keys,
            right_eq_keys,
            left_ineq_key,
            right_ineq_key,
            ..
        } => {
            for expr in left_eq_keys.iter_mut().chain(right_eq_keys.iter_mut()) {
                rewrite_expr_subquery_id(expr, old_id, new_id);
            }
            rewrite_expr_subquery_id(left_ineq_key, old_id, new_id);
            rewrite_expr_subquery_id(right_ineq_key, old_id, new_id);
        }
    }
}

/**
 * Synchronize every `OutputChannel::target_placement` to the actual `placement` of the stage
 * consuming `channel.input_idx`.
 */
fn reconcile_channel_placements(stages: &mut [DagStage]) {
    let mut consumer_placement: HashMap<u16, StagePlacement> = HashMap::new();
    for stage in stages.iter() {
        for inp in &stage.inputs {
            consumer_placement.insert(inp.input_idx, stage.placement);
        }
    }
    for stage in stages.iter_mut() {
        if let StageOutput::Distribute(channels) = &mut stage.output {
            for ch in channels {
                if let Some(&placement) = consumer_placement.get(&ch.input_idx) {
                    ch.target_placement = placement;
                }
            }
        }
    }
}

/** Assign topological wave depths so every stage's wave strictly exceeds all its upstream inputs. */
fn assign_waves(stages: &mut [DagStage]) -> u16 {
    let mut wave_by_id: HashMap<u16, u16> = HashMap::new();
    let mut changed = true;
    while changed {
        changed = false;
        for stage in stages.iter() {
            let desired = stage
                .inputs
                .iter()
                .map(|inp| wave_by_id.get(&inp.upstream_stage).copied().unwrap_or(0) + 1)
                .max()
                .unwrap_or(0);
            let entry = wave_by_id.entry(stage.id).or_insert(0);
            if desired > *entry {
                *entry = desired;
                changed = true;
            }
        }
    }
    let mut max_wave = 0u16;
    for stage in stages.iter_mut() {
        stage.wave = wave_by_id.get(&stage.id).copied().unwrap_or(0);
        max_wave = max_wave.max(stage.wave);
    }
    stages.sort_by_key(|s| (s.wave, s.id));
    max_wave.saturating_add(1)
}

/** Mix raw bytes into an FNV-1a 64-bit accumulator. */
fn fnv_mix(h: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *h ^= u64::from(b);
        *h = h.wrapping_mul(0x00000100000001B3);
    }
}

/** Mix a length-prefixed byte slice into an FNV-1a accumulator so boundaries cannot collide. */
fn fnv_mix_str(h: &mut u64, s: &str) {
    fnv_mix(h, &(s.len() as u64).to_le_bytes());
    fnv_mix(h, s.as_bytes());
}

/** Mix a `Collation` into an FNV-1a accumulator by its canonical locale name. */
fn fnv_mix_collation(h: &mut u64, c: Collation) {
    match coordinator_types::collation_name(c) {
        None => fnv_mix_str(h, "binary"),
        Some(name) => fnv_mix_str(h, &name),
    }
}

/** Deterministic FNV-1a 64-bit structural fingerprint of a [`DistributedDag`]. */
fn compute_dag_fingerprint(
    stages: &[DagStage],
    root_stage: u16,
    total_waves: u16,
    subqueries: &[crate::plan::SubPlan],
    ctes: &[CtePlan],
) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    fnv_mix(&mut h, &(stages.len() as u64).to_le_bytes());
    fnv_mix(&mut h, &root_stage.to_le_bytes());
    fnv_mix(&mut h, &total_waves.to_le_bytes());
    for stage in stages {
        fnv_mix(&mut h, &stage.id.to_le_bytes());
        fnv_mix(&mut h, &stage.wave.to_le_bytes());
        fnv_mix_str(&mut h, stage.placement.as_str());
        fnv_mix(&mut h, &(stage.inputs.len() as u64).to_le_bytes());
        for inp in &stage.inputs {
            fnv_mix(&mut h, &inp.input_idx.to_le_bytes());
            fnv_mix(&mut h, &inp.upstream_stage.to_le_bytes());
            fnv_mix_str(&mut h, inp.upstream_placement.as_str());
            fnv_mix(&mut h, &(inp.types.len() as u64).to_le_bytes());
            for ty in &inp.types {
                fnv_mix_str(&mut h, &ty.to_string());
            }
        }
        fnv_mix(&mut h, &(stage.output_types.len() as u64).to_le_bytes());
        for ty in &stage.output_types {
            fnv_mix_str(&mut h, &ty.to_string());
        }
        match &stage.output {
            StageOutput::Distribute(channels) => {
                fnv_mix(&mut h, b"D");
                fnv_mix(&mut h, &(channels.len() as u64).to_le_bytes());
                for ch in channels {
                    fnv_mix(&mut h, &ch.input_idx.to_le_bytes());
                    fnv_mix_str(&mut h, ch.target_placement.as_str());
                    fnv_mix(&mut h, &(ch.schema.len() as u64).to_le_bytes());
                    for ty in &ch.schema {
                        fnv_mix_str(&mut h, &ty.to_string());
                    }
                    match &ch.routing {
                        ExchangeRouting::Broadcast => fnv_mix(&mut h, b"B"),
                        ExchangeRouting::HashPartition {
                            key_columns,
                            key_collations,
                            null_policy,
                            emit_columns,
                        } => {
                            fnv_mix(&mut h, b"H");
                            fnv_mix(&mut h, &(key_columns.len() as u64).to_le_bytes());
                            for &c in key_columns {
                                fnv_mix(&mut h, &(c as u64).to_le_bytes());
                            }
                            fnv_mix(&mut h, &(key_collations.len() as u64).to_le_bytes());
                            for &coll in key_collations {
                                fnv_mix_collation(&mut h, coll);
                            }
                            match null_policy {
                                NullKeyPolicy::HashNull => fnv_mix(&mut h, &[0]),
                                NullKeyPolicy::DropNull => fnv_mix(&mut h, &[1]),
                                NullKeyPolicy::KeepLocal(idx) => {
                                    fnv_mix(&mut h, &[2]);
                                    fnv_mix(&mut h, &(*idx as u64).to_le_bytes());
                                }
                            }
                            match emit_columns {
                                None => fnv_mix(&mut h, &[0]),
                                Some(ec) => {
                                    fnv_mix(&mut h, &[1]);
                                    fnv_mix(&mut h, &(*ec as u64).to_le_bytes());
                                }
                            }
                        }
                    }
                }
            }
            StageOutput::Gather {
                order_by,
                limit,
                offset,
                with_ties,
                visible_columns,
            } => {
                fnv_mix(&mut h, b"G");
                fnv_mix(&mut h, &(order_by.len() as u64).to_le_bytes());
                for k in order_by {
                    fnv_mix(&mut h, &(k.column as u64).to_le_bytes());
                    fnv_mix(
                        &mut h,
                        &[u8::from(k.order.descending), u8::from(k.order.nulls_first)],
                    );
                    fnv_mix_collation(&mut h, k.collation);
                }
                match limit {
                    None => fnv_mix(&mut h, &[0]),
                    Some(l) => {
                        fnv_mix(&mut h, &[1]);
                        fnv_mix(&mut h, &l.to_le_bytes());
                    }
                }
                fnv_mix(&mut h, &offset.to_le_bytes());
                fnv_mix(&mut h, &[u8::from(*with_ties)]);
                fnv_mix(&mut h, &(*visible_columns as u64).to_le_bytes());
            }
        }
        hash_node_structure(&stage.root, &mut h);
    }
    fnv_mix(&mut h, &(subqueries.len() as u64).to_le_bytes());
    for sub in subqueries {
        fnv_mix(
            &mut h,
            &[u8::from(sub.correlated), u8::from(sub.reads_working_table)],
        );
        hash_node_structure(&sub.plan, &mut h);
    }
    fnv_mix(&mut h, &(ctes.len() as u64).to_le_bytes());
    for cte in ctes {
        match cte {
            CtePlan::Materialized { body, .. } => {
                fnv_mix(&mut h, &[0]);
                hash_node_structure(body, &mut h);
            }
            CtePlan::Recursive {
                seed,
                step,
                distinct,
                ..
            } => {
                fnv_mix(&mut h, &[1, u8::from(*distinct)]);
                hash_node_structure(seed, &mut h);
                hash_node_structure(step, &mut h);
            }
        }
    }
    h
}

fn hash_node_structure(node: &PlanNode, h: &mut u64) {
    match node {
        PlanNode::SeqScan(s) => {
            fnv_mix_str(h, "SeqScan");
            fnv_mix(h, &s.db.0.to_le_bytes());
            fnv_mix_str(h, &s.table);
            fnv_mix(h, &(s.runtime_filters.len() as u64).to_le_bytes());
            for rf in &s.runtime_filters {
                fnv_mix(h, &rf.id.0.to_le_bytes());
                fnv_mix(h, &(rf.column as u64).to_le_bytes());
            }
        }
        PlanNode::SortingKeyScan(s) => {
            fnv_mix_str(h, "KeyScan");
            fnv_mix(h, &s.db.0.to_le_bytes());
            fnv_mix_str(h, &s.table);
            fnv_mix(h, &[u8::from(s.final_merge)]);
            fnv_mix(h, &(s.runtime_filters.len() as u64).to_le_bytes());
            for rf in &s.runtime_filters {
                fnv_mix(h, &rf.id.0.to_le_bytes());
                fnv_mix(h, &(rf.column as u64).to_le_bytes());
            }
        }
        PlanNode::ExchangeScan { input_idx, types } => {
            fnv_mix_str(h, "ExScan");
            fnv_mix(h, &input_idx.to_le_bytes());
            fnv_mix(h, &(types.len() as u64).to_le_bytes());
            for ty in types {
                fnv_mix_str(h, &ty.to_string());
            }
        }
        PlanNode::SystemTableScan(s) => {
            fnv_mix_str(h, "SysScan");
            fnv_mix_str(h, s.table.table().name());
        }
        PlanNode::TableFunctionScan(_) => fnv_mix_str(h, "TblFn"),
        PlanNode::Filter { input, .. } => {
            fnv_mix_str(h, "Filter");
            hash_node_structure(input, h);
        }
        PlanNode::Project { input, types, .. } => {
            fnv_mix_str(h, "Proj");
            fnv_mix(h, &(types.len() as u64).to_le_bytes());
            for ty in types {
                fnv_mix_str(h, &ty.to_string());
            }
            hash_node_structure(input, h);
        }
        PlanNode::Expand { input, left, .. } => {
            fnv_mix_str(h, "Expand");
            fnv_mix(h, &[u8::from(*left)]);
            hash_node_structure(input, h);
        }
        PlanNode::Sort { input, keys, .. } => {
            fnv_mix_str(h, "Sort");
            fnv_mix(h, &(keys.len() as u64).to_le_bytes());
            for k in keys {
                fnv_mix(
                    h,
                    &[u8::from(k.desc), u8::from(k.nulls_first.unwrap_or(false))],
                );
                fnv_mix_collation(h, k.collation);
            }
            hash_node_structure(input, h);
        }
        PlanNode::Limit {
            input, tie_keys, ..
        } => {
            fnv_mix_str(h, "Limit");
            fnv_mix(h, &(tie_keys.len() as u64).to_le_bytes());
            hash_node_structure(input, h);
        }
        PlanNode::Distinct { input, .. } => {
            fnv_mix_str(h, "Distinct");
            hash_node_structure(input, h);
        }
        PlanNode::DistinctOn(d) => {
            fnv_mix_str(h, "DistinctOn");
            fnv_mix(h, &[u8::from(d.sorted)]);
            hash_node_structure(&d.input, h);
        }
        PlanNode::LimitBy(lb) => {
            fnv_mix_str(h, "LimitBy");
            fnv_mix(h, &[u8::from(lb.sorted)]);
            hash_node_structure(&lb.input, h);
        }
        PlanNode::Fill(f) => {
            fnv_mix_str(h, "Fill");
            fnv_mix(h, &(f.keys.len() as u64).to_le_bytes());
            hash_node_structure(&f.input, h);
        }
        PlanNode::Unpivot(u) => {
            fnv_mix_str(h, "Unpivot");
            fnv_mix(h, &(u.entries.len() as u64).to_le_bytes());
            hash_node_structure(&u.input, h);
        }
        PlanNode::Aggregate(a) => {
            fnv_mix_str(h, "Agg");
            fnv_mix(
                h,
                &[
                    match a.phase {
                        AggregatePhase::Single => 0,
                        AggregatePhase::Partial => 1,
                        AggregatePhase::Final => 2,
                    },
                    u8::from(a.totals_set_id.is_some()),
                ],
            );
            fnv_mix(h, &(a.group_by.len() as u64).to_le_bytes());
            fnv_mix(h, &(a.aggregates.len() as u64).to_le_bytes());
            fnv_mix(h, &(a.grouping_sets.len() as u64).to_le_bytes());
            hash_node_structure(&a.input, h);
        }
        PlanNode::Window(w) => {
            fnv_mix_str(h, "Window");
            fnv_mix(h, &(w.functions.len() as u64).to_le_bytes());
            hash_node_structure(&w.input, h);
        }
        PlanNode::Join(j) => {
            fnv_mix_str(h, "Join");
            fnv_mix(
                h,
                &[
                    match j.join_type {
                        JoinType::Inner => 0,
                        JoinType::Left => 1,
                        JoinType::Right => 2,
                        JoinType::Full => 3,
                        JoinType::Cross => 4,
                        JoinType::Semi => 5,
                        JoinType::Anti => 6,
                        JoinType::RightSemi => 7,
                        JoinType::RightAnti => 8,
                        JoinType::Asof => 9,
                        JoinType::AsofLeft => 10,
                    },
                    match &j.strategy {
                        JoinStrategy::NestedLoop => 0,
                        JoinStrategy::Hash { .. } => 1,
                        JoinStrategy::Asof { .. } => 2,
                    },
                ],
            );
            fnv_mix(h, &(j.runtime_filters.len() as u64).to_le_bytes());
            for rf in &j.runtime_filters {
                fnv_mix(h, &rf.id.0.to_le_bytes());
                fnv_mix(h, &(rf.build_key_index as u64).to_le_bytes());
            }
            hash_node_structure(&j.left, h);
            hash_node_structure(&j.right, h);
        }
        PlanNode::LateralJoin(lj) => {
            fnv_mix_str(h, "Lateral");
            fnv_mix(
                h,
                &[match lj.join_type {
                    JoinType::Inner => 0,
                    JoinType::Left => 1,
                    JoinType::Cross => 4,
                    _ => 9,
                }],
            );
            hash_node_structure(&lj.left, h);
            match &lj.right {
                LateralRight::Subquery(sub) => {
                    fnv_mix(h, &[0]);
                    hash_node_structure(sub, h);
                }
                LateralRight::TableFunction { .. } => fnv_mix(h, &[1]),
            }
        }
        PlanNode::SetOp(s) => {
            fnv_mix_str(h, "SetOp");
            fnv_mix(
                h,
                &[match s.op {
                    SetOpKind::UnionAll => 0,
                    SetOpKind::UnionDistinct => 1,
                    SetOpKind::IntersectAll => 2,
                    SetOpKind::IntersectDistinct => 3,
                    SetOpKind::ExceptAll => 4,
                    SetOpKind::ExceptDistinct => 5,
                }],
            );
            hash_node_structure(&s.left, h);
            hash_node_structure(&s.right, h);
        }
        PlanNode::Parallel { input } => hash_node_structure(input, h),
        PlanNode::CteScan { id, .. } => {
            fnv_mix_str(h, "Cte");
            fnv_mix(h, &(*id as u64).to_le_bytes());
        }
        PlanNode::Values { rows } => {
            fnv_mix_str(h, "Values");
            fnv_mix(h, &(rows.len() as u64).to_le_bytes());
        }
        PlanNode::SingleRow => fnv_mix_str(h, "SingleRow"),
        _ => fnv_mix_str(h, "Other"),
    }
}

/**
 * Render a human-readable multi-stage distributed execution plan for `EXPLAIN SELECT`.
 */
pub fn format_distributed_dag(dag: &DistributedDag) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Distributed DAG (stages: {}, waves: {}, root: stage #{}, fingerprint: {:016x})",
        dag.stages.len(),
        dag.total_waves,
        dag.root_stage,
        dag.plan_fingerprint,
    );
    for stage in &dag.stages {
        let _ = writeln!(
            out,
            "Stage #{} [wave {}, {}]:",
            stage.id,
            stage.wave,
            stage.placement.as_str(),
        );
        format_stage_node(&stage.root, 1, &mut out);
        match &stage.output {
            StageOutput::Distribute(channels) => {
                for ch in channels {
                    match &ch.routing {
                        ExchangeRouting::Broadcast => {
                            let _ = writeln!(
                                out,
                                "  -> Exchange Broadcast -> inbox #{} ({})",
                                ch.input_idx,
                                ch.target_placement.as_str(),
                            );
                        }
                        ExchangeRouting::HashPartition {
                            key_columns,
                            null_policy,
                            ..
                        } => {
                            let _ = writeln!(
                                out,
                                "  -> Exchange HashPartition(cols={key_columns:?}, null={null_policy:?}) -> inbox #{} ({})",
                                ch.input_idx,
                                ch.target_placement.as_str(),
                            );
                        }
                    }
                }
            }
            StageOutput::Gather {
                order_by,
                limit,
                offset,
                with_ties,
                ..
            } => {
                let _ = write!(out, "  -> Gather");
                if !order_by.is_empty() {
                    let _ = write!(out, " (k-way merge, {} keys)", order_by.len());
                }
                if let Some(lim) = limit {
                    let _ = write!(out, " LIMIT {lim}");
                    if *offset > 0 {
                        let _ = write!(out, " OFFSET {offset}");
                    }
                    if *with_ties {
                        let _ = write!(out, " WITH TIES");
                    }
                }
                out.push('\n');
            }
        }
    }
    out
}

fn format_stage_node(node: &PlanNode, depth: usize, out: &mut String) {
    for _ in 0..depth {
        out.push_str("  ");
    }
    match node {
        PlanNode::SeqScan(s) => {
            if s.runtime_filters.is_empty() {
                let _ = writeln!(out, "SeqScan({})", s.table);
            } else {
                let ids: Vec<String> = s
                    .runtime_filters
                    .iter()
                    .map(|rf| format!("#{}", rf.id.0))
                    .collect();
                let _ = writeln!(out, "SeqScan({}) [rf={}]", s.table, ids.join(","));
            }
        }
        PlanNode::SortingKeyScan(s) => {
            let final_tag = if s.final_merge { " FINAL" } else { "" };
            if s.runtime_filters.is_empty() {
                let _ = writeln!(out, "SortingKeyScan({}){final_tag}", s.table);
            } else {
                let ids: Vec<String> = s
                    .runtime_filters
                    .iter()
                    .map(|rf| format!("#{}", rf.id.0))
                    .collect();
                let _ = writeln!(
                    out,
                    "SortingKeyScan({}){final_tag} [rf={}]",
                    s.table,
                    ids.join(",")
                );
            }
        }
        PlanNode::ExchangeScan { input_idx, .. } => {
            let _ = writeln!(out, "ExchangeScan(inbox #{input_idx})");
        }
        PlanNode::SystemTableScan(s) => {
            let _ = writeln!(out, "SystemTableScan({})", s.table.table().name());
        }
        PlanNode::TableFunctionScan(_) => {
            let _ = writeln!(out, "TableFunctionScan");
        }
        PlanNode::Filter { input, .. } => {
            let _ = writeln!(out, "Filter");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Project { input, types, .. } => {
            let _ = writeln!(out, "Project({} cols)", types.len());
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Expand { input, .. } => {
            let _ = writeln!(out, "Expand");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Sort { input, limit, .. } => {
            if let Some(lim) = limit {
                let _ = writeln!(out, "TopN(retain={})", lim.retain);
            } else {
                let _ = writeln!(out, "Sort");
            }
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Limit { input, .. } => {
            let _ = writeln!(out, "Limit");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::Distinct { input, .. } => {
            let _ = writeln!(out, "Distinct");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::DistinctOn(d) => {
            let _ = writeln!(out, "DistinctOn");
            format_stage_node(&d.input, depth + 1, out);
        }
        PlanNode::LimitBy(lb) => {
            let _ = writeln!(out, "LimitBy");
            format_stage_node(&lb.input, depth + 1, out);
        }
        PlanNode::Fill(f) => {
            let _ = writeln!(out, "Fill");
            format_stage_node(&f.input, depth + 1, out);
        }
        PlanNode::Unpivot(u) => {
            let _ = writeln!(out, "Unpivot");
            format_stage_node(&u.input, depth + 1, out);
        }
        PlanNode::Aggregate(a) => {
            let phase = match a.phase {
                AggregatePhase::Single => "Single",
                AggregatePhase::Partial => "Partial",
                AggregatePhase::Final => "Final",
            };
            let _ = writeln!(
                out,
                "Aggregate({phase}, keys={}, aggs={})",
                a.group_by.len(),
                a.aggregates.len()
            );
            format_stage_node(&a.input, depth + 1, out);
        }
        PlanNode::Window(w) => {
            let _ = writeln!(out, "Window({} funcs)", w.functions.len());
            format_stage_node(&w.input, depth + 1, out);
        }
        PlanNode::Join(j) => {
            let strat = match &j.strategy {
                JoinStrategy::Hash { .. } => "Hash",
                JoinStrategy::Asof { .. } => "Asof",
                JoinStrategy::NestedLoop => "NestedLoop",
            };
            if j.runtime_filters.is_empty() {
                let _ = writeln!(out, "Join({:?}, {strat})", j.join_type);
            } else {
                let ids: Vec<String> = j
                    .runtime_filters
                    .iter()
                    .map(|rf| format!("#{}", rf.id.0))
                    .collect();
                let _ = writeln!(
                    out,
                    "Join({:?}, {strat}) [rf_build={}]",
                    j.join_type,
                    ids.join(",")
                );
            }
            format_stage_node(&j.left, depth + 1, out);
            format_stage_node(&j.right, depth + 1, out);
        }
        PlanNode::LateralJoin(lj) => {
            let _ = writeln!(out, "LateralJoin({:?})", lj.join_type);
            format_stage_node(&lj.left, depth + 1, out);
        }
        PlanNode::SetOp(s) => {
            let _ = writeln!(out, "SetOp({:?})", s.op);
            format_stage_node(&s.left, depth + 1, out);
            format_stage_node(&s.right, depth + 1, out);
        }
        PlanNode::Parallel { input } => {
            let _ = writeln!(out, "Parallel");
            format_stage_node(input, depth + 1, out);
        }
        PlanNode::CteScan { id, .. } => {
            let _ = writeln!(out, "CteScan(#{id})");
        }
        PlanNode::Values { rows } => {
            let _ = writeln!(out, "Values({} rows)", rows.len());
        }
        PlanNode::SingleRow => {
            let _ = writeln!(out, "SingleRow");
        }
        _ => {
            let _ = writeln!(out, "Other");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueryPlanner;
    use coordinator_catalog::{CatalogSnapshot, ColumnDef, StorageBinding, TableDef};
    use coordinator_sql::parse;
    use coordinator_types::QueryParams;

    fn col(name: &str, ty: &str) -> ColumnDef {
        ColumnDef::new(name, DataType::from_name(ty).unwrap())
    }

    fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
        TableDef {
            name: name.to_owned(),
            columns,
            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        }
    }

    fn test_catalog() -> CatalogSnapshot {
        CatalogSnapshot::single(
            DatabaseId::DEFAULT,
            vec![
                tdef(
                    "orders",
                    vec![
                        col("order_id", "UInt64"),
                        col("user_id", "UInt64"),
                        col("product_id", "UInt64"),
                        col("region", "String"),
                        col("amount", "Int64"),
                    ],
                ),
                tdef(
                    "users",
                    vec![
                        col("id", "UInt64"),
                        col("country", "String"),
                        col("tier", "UInt8"),
                    ],
                ),
                tdef(
                    "products",
                    vec![
                        col("id", "UInt64"),
                        col("category", "String"),
                        col("price", "Int64"),
                    ],
                ),
            ],
        )
    }

    fn plan_dag(sql: &str, stats: &ClusterStats, cfg: DagPlanConfig) -> DistributedDag {
        let planner = QueryPlanner::new();
        let cat = test_catalog();
        let ast = parse(sql).unwrap();
        planner
            .plan_distributed_dag(
                &ast.statements[0],
                &cat,
                std::sync::Arc::new(coordinator_functions::TableFunctionBindResources::default()),
                crate::StatementAccess::allow_all(),
                &QueryParams::empty(),
                stats,
                cfg,
            )
            .unwrap()
    }

    fn large_stats() -> ClusterStats {
        let mut stats = ClusterStats::new();
        stats.insert(
            ("default".to_owned(), "orders".to_owned()),
            TableStatsSnapshot {
                rows: 50_000_000,
                bytes: 4_000_000_000,
            },
        );
        stats.insert(
            ("default".to_owned(), "users".to_owned()),
            TableStatsSnapshot {
                rows: 2_000_000,
                bytes: 200_000_000,
            },
        );
        stats.insert(
            ("default".to_owned(), "products".to_owned()),
            TableStatsSnapshot {
                rows: 1_000,
                bytes: 64_000,
            },
        );
        stats
    }

    #[test]
    fn three_way_join_builds_multi_wave_dag_with_broadcast_and_hash_shuffle() {
        let stats = large_stats();
        let cfg = DagPlanConfig {
            shard_count: 3,
            ..DagPlanConfig::default()
        };
        let dag = plan_dag(
            "SELECT u.country, p.category, count(), sum(o.amount) \
             FROM orders o \
             INNER JOIN users u ON o.user_id = u.id \
             INNER JOIN products p ON o.product_id = p.id \
             GROUP BY u.country, p.category \
             ORDER BY u.country LIMIT 20",
            &stats,
            cfg,
        );
        assert!(
            dag.total_waves >= 3,
            "expected multi-wave DAG, got {}",
            dag.total_waves
        );
        assert!(
            dag.stages
                .iter()
                .all(|s| s.placement == StagePlacement::AllShards),
            "all stages of 3-way JOIN + GROUP BY + TopN should run on AllShards"
        );
        // Small `products` table should use Broadcast exchange while large sides use HashPartition.
        let has_broadcast = dag.stages.iter().any(|s| {
            matches!(&s.output, StageOutput::Distribute(ch) if ch.iter().any(|c| matches!(c.routing, ExchangeRouting::Broadcast)))
        });
        let has_hash = dag.stages.iter().any(|s| {
            matches!(&s.output, StageOutput::Distribute(ch) if ch.iter().any(|c| matches!(c.routing, ExchangeRouting::HashPartition { .. })))
        });
        assert!(has_broadcast, "expected small products side to broadcast");
        assert!(
            has_hash,
            "expected large sides / partial agg to hash-partition"
        );
        let explain = format_distributed_dag(&dag);
        assert!(explain.contains("Distributed DAG"));
        assert!(explain.contains("Aggregate(Partial"));
        assert!(explain.contains("Aggregate(Final"));
    }

    #[test]
    fn multi_window_different_partitions_splits_into_sequential_parallel_waves() {
        let stats = large_stats();
        let cfg = DagPlanConfig {
            shard_count: 3,
            ..DagPlanConfig::default()
        };
        let dag = plan_dag(
            "SELECT order_id, user_id, region, \
                    row_number() OVER (PARTITION BY user_id ORDER BY order_id) AS rn1, \
                    sum(amount) OVER (PARTITION BY region) AS reg_sum \
             FROM orders",
            &stats,
            cfg,
        );
        assert!(
            dag.total_waves >= 3,
            "two windows with different PARTITION BY keys should produce >= 3 waves, got {}",
            dag.total_waves
        );
        assert!(
            dag.stages
                .iter()
                .all(|s| s.placement == StagePlacement::AllShards),
            "partitioned windows should stay parallel across AllShards"
        );
    }

    #[test]
    fn materialized_cte_fans_out_single_upstream_stage() {
        let stats = large_stats();
        let cfg = DagPlanConfig {
            shard_count: 3,
            ..DagPlanConfig::default()
        };
        let dag = plan_dag(
            "WITH cte AS (SELECT user_id, sum(amount) AS total FROM orders GROUP BY user_id) \
             SELECT a.user_id, a.total, b.total FROM cte a INNER JOIN cte b ON a.user_id = b.user_id",
            &stats,
            cfg,
        );
        let fanout_stage = dag.stages.iter().find(
            |s| matches!(&s.output, StageOutput::Distribute(channels) if channels.len() >= 2),
        );
        assert!(
            fanout_stage.is_some(),
            "materialized CTE referenced twice should fan out from one shared stage"
        );
    }

    #[test]
    fn uncorrelated_in_subquery_broadcasts_upstream_stage() {
        let stats = large_stats();
        let cfg = DagPlanConfig {
            shard_count: 3,
            ..DagPlanConfig::default()
        };
        let dag = plan_dag(
            "SELECT order_id FROM orders WHERE user_id IN (SELECT id FROM users WHERE tier = 1)",
            &stats,
            cfg,
        );
        assert!(dag.total_waves >= 2);
        let root = dag.stage(dag.root_stage).unwrap();
        assert_eq!(root.placement, StagePlacement::AllShards);
    }

    #[test]
    fn fingerprint_is_deterministic_across_compiles() {
        let stats = large_stats();
        let cfg = DagPlanConfig {
            shard_count: 4,
            ..DagPlanConfig::default()
        };
        let sql =
            "SELECT region, count(), avg(amount) FROM orders GROUP BY region HAVING count() > 10";
        let d1 = plan_dag(sql, &stats, cfg);
        let d2 = plan_dag(sql, &stats, cfg);
        assert_eq!(d1.plan_fingerprint, d2.plan_fingerprint);
        assert_ne!(d1.plan_fingerprint, 0);
    }

    #[test]
    fn non_root_search_topk_pushes_local_sort_limit_to_all_shards() {
        let mut docs = tdef(
            "docs",
            vec![col("id", "UInt64"), col("vec", "QBit(Float32, 4)")],
        );
        docs.storage.capabilities = coordinator_catalog::Capability::SortingKey
            | coordinator_catalog::Capability::DataSkippingIndex
            | coordinator_catalog::Capability::ParallelScan;
        docs.storage.sorting_key = Some(coordinator_catalog::SortingKey {
            columns: vec![0],
            primary_len: 1,
        });
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![docs]);
        let planner = QueryPlanner::new();
        let mut stats = ClusterStats::new();
        stats.insert(
            ("default".to_owned(), "docs".to_owned()),
            TableStatsSnapshot {
                rows: 100_000,
                bytes: 64 * 1024 * 1024,
            },
        );
        let cfg = DagPlanConfig {
            shard_count: 3,
            ..DagPlanConfig::default()
        };
        let sql = "WITH hits AS (
            SELECT id, l2_distance_transposed(vec, [1.0, 0.0, 0.0, 0.0], 8) AS dist
            FROM docs
            ORDER BY dist ASC
            LIMIT 10
        )
        SELECT id, dist FROM hits ORDER BY dist ASC LIMIT 5";
        let ast = parse(sql).unwrap();
        let dag = planner
            .plan_distributed_dag(
                &ast.statements[0],
                &catalog,
                Arc::new(coordinator_functions::TableFunctionBindResources::default()),
                crate::StatementAccess::allow_all(),
                &QueryParams::empty(),
                &stats,
                cfg,
            )
            .unwrap();

        let shard_stage = dag
            .stages
            .iter()
            .find(|s| s.placement == StagePlacement::AllShards)
            .expect("expected an AllShards stage for QBit CTE");
        assert!(
            matches!(shard_stage.root, PlanNode::Limit { .. }),
            "expected local Limit->Sort pushdown on AllShards stage, got {:?}",
            shard_stage.root
        );
    }

    #[test]
    fn plan_fingerprint_differs_when_final_merge_changes() {
        let mut events = tdef("events", vec![col("id", "UInt64"), col("val", "Int64")]);
        events.storage.capabilities = coordinator_catalog::Capability::SortingKey
            | coordinator_catalog::Capability::FinalRead
            | coordinator_catalog::Capability::ParallelScan;
        events.storage.merges_rows = true;
        events.storage.sorting_key = Some(coordinator_catalog::SortingKey {
            columns: vec![0],
            primary_len: 1,
        });
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![events]);
        let planner = QueryPlanner::new();
        let mut stats = ClusterStats::new();
        stats.insert(
            ("default".to_owned(), "events".to_owned()),
            TableStatsSnapshot {
                rows: 100_000,
                bytes: 16 * 1024 * 1024,
            },
        );
        let cfg_plain = DagPlanConfig {
            shard_count: 3,
            optimizer: crate::PlannerSettings {
                read_merged_final: false,
                ..crate::PlannerSettings::default()
            },
            ..DagPlanConfig::default()
        };
        let cfg_final = DagPlanConfig {
            optimizer: crate::PlannerSettings {
                read_merged_final: true,
                ..cfg_plain.optimizer
            },
            ..cfg_plain
        };

        let plain_ast = parse("SELECT id, val FROM events").unwrap();
        let explicit_final_ast = parse("SELECT id, val FROM events FINAL").unwrap();

        let dag_plain = planner
            .plan_distributed_dag(
                &plain_ast.statements[0],
                &catalog,
                Arc::new(coordinator_functions::TableFunctionBindResources::default()),
                crate::StatementAccess::allow_all(),
                &QueryParams::empty(),
                &stats,
                cfg_plain,
            )
            .unwrap();
        let dag_explicit_final = planner
            .plan_distributed_dag(
                &explicit_final_ast.statements[0],
                &catalog,
                Arc::new(coordinator_functions::TableFunctionBindResources::default()),
                crate::StatementAccess::allow_all(),
                &QueryParams::empty(),
                &stats,
                cfg_plain,
            )
            .unwrap();
        let dag_setting_final = planner
            .plan_distributed_dag(
                &plain_ast.statements[0],
                &catalog,
                Arc::new(coordinator_functions::TableFunctionBindResources::default()),
                crate::StatementAccess::allow_all(),
                &QueryParams::empty(),
                &stats,
                cfg_final,
            )
            .unwrap();

        assert_ne!(
            dag_plain.plan_fingerprint,
            dag_explicit_final.plan_fingerprint
        );
        assert_ne!(
            dag_plain.plan_fingerprint,
            dag_setting_final.plan_fingerprint
        );
        assert_eq!(
            dag_explicit_final.plan_fingerprint,
            dag_setting_final.plan_fingerprint
        );
    }

    #[test]
    fn replicated_cte_collapsed_to_coordinator_updates_upstream_channel_placement() {
        let stats = large_stats();
        let cfg = DagPlanConfig {
            shard_count: 3,
            ..DagPlanConfig::default()
        };
        // Small `products` CTE is broadcast-fanned out as `Replicated`, then both arms of
        // `UNION ALL` collapse to `CoordinatorOnly`. Every upstream channel's `target_placement`
        // must match its consuming stage's placement so remote shards never receive unconsumed data.
        let dag = plan_dag(
            "WITH p AS (SELECT id, price FROM products) \
             SELECT sum(price) FROM (SELECT price FROM p UNION ALL SELECT price FROM p)",
            &stats,
            cfg,
        );
        let mut consumer_placement: HashMap<u16, StagePlacement> = HashMap::new();
        for stage in &dag.stages {
            for inp in &stage.inputs {
                consumer_placement.insert(inp.input_idx, stage.placement);
            }
        }
        let mut checked_channels = 0usize;
        for stage in &dag.stages {
            if let StageOutput::Distribute(channels) = &stage.output {
                for ch in channels {
                    checked_channels += 1;
                    assert_eq!(
                        consumer_placement.get(&ch.input_idx).copied(),
                        Some(ch.target_placement),
                        "channel inbox #{} target_placement {:?} disagrees with consumer placement",
                        ch.input_idx,
                        ch.target_placement
                    );
                }
            }
        }
        assert!(checked_channels > 0, "expected distributed CTE channels");
    }

    #[test]
    fn join_hash_key_subquery_is_preplanned_broadcast_and_rewritten() {
        let stats = large_stats();
        let cfg = DagPlanConfig {
            shard_count: 3,
            ..DagPlanConfig::default()
        };
        // Broadcast join (`products` is small) with a scalar subquery inside the Hash join key:
        // the subquery over sharded `users` must be pre-planned into an upstream stage and wired
        // as an `ExchangeScan` inbox into the join stage rather than evaluating shard-locally.
        let dag_bcast = plan_dag(
            "SELECT o.order_id FROM orders o \
             INNER JOIN products p ON o.product_id + (SELECT max(id) FROM users) = p.id",
            &stats,
            cfg,
        );
        assert!(
            !dag_bcast.subqueries.is_empty(),
            "expected scalar subquery in join key"
        );
        assert!(
            dag_bcast
                .subqueries
                .iter()
                .all(|sub| matches!(sub.plan, PlanNode::ExchangeScan { .. })),
            "every uncorrelated user-table subquery in join keys must be rewritten to ExchangeScan"
        );

        // Shuffle join (`orders` JOIN `users`, both large) with a scalar subquery inside the Hash
        // join key: the subquery is pre-planned into an upstream stage and wired via `ExchangeScan`
        // (and when consumed by multiple stages, each stage gets its own distinct inbox).
        let dag_shuffle = plan_dag(
            "SELECT o.order_id FROM orders o \
             INNER JOIN users u ON o.user_id + (SELECT max(id) FROM products) = u.id",
            &stats,
            cfg,
        );
        let exchange_inboxes: BTreeSet<u16> = dag_shuffle
            .subqueries
            .iter()
            .filter_map(|sub| match sub.plan {
                PlanNode::ExchangeScan { input_idx, .. } => Some(input_idx),
                _ => None,
            })
            .collect();
        assert_eq!(
            exchange_inboxes.len(),
            dag_shuffle.subqueries.len(),
            "each stage consuming the join-key subquery must have its own ExchangeScan inbox"
        );
        assert!(
            !exchange_inboxes.is_empty(),
            "expected ExchangeScan inbox for shuffle join-key subquery"
        );
    }

    #[test]
    fn right_semi_and_right_anti_preserve_full_join_width_and_shifted_distribution_in_dag() {
        let left_table = tdef("l", vec![col("id", "UInt64"), col("tag", "String")]);
        let right_table = tdef("r", vec![col("id", "UInt64"), col("val", "Int64")]);
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![left_table, right_table]);
        let planner = QueryPlanner::new();
        let mut stats = ClusterStats::new();
        for name in ["l", "r"] {
            stats.insert(
                ("default".to_owned(), name.to_owned()),
                TableStatsSnapshot {
                    rows: 100_000,
                    bytes: 64 * 1024 * 1024,
                },
            );
        }
        let cfg = DagPlanConfig {
            shard_count: 3,
            join_mode: DagJoinMode::Shuffle,
            ..DagPlanConfig::default()
        };

        for sql in [
            "SELECT r.id, count() FROM l RIGHT SEMI JOIN r ON l.id = r.id GROUP BY r.id",
            "SELECT r.id, count() FROM l RIGHT ANTI JOIN r ON l.id = r.id GROUP BY r.id",
        ] {
            let ast = parse(sql).unwrap();
            let dag = planner
                .plan_distributed_dag(
                    &ast.statements[0],
                    &catalog,
                    Arc::new(coordinator_functions::TableFunctionBindResources::default()),
                    crate::StatementAccess::allow_all(),
                    &QueryParams::empty(),
                    &stats,
                    cfg,
                )
                .unwrap();

            let join_stage = dag
                .stages
                .iter()
                .find(|stage| {
                    let mut has_join = false;
                    crate::plan::walk_plan_nodes(&stage.root, &mut |n| {
                        if matches!(n, PlanNode::Join(_)) {
                            has_join = true;
                        }
                    });
                    has_join
                })
                .expect("expected a distributed stage containing the join");
            let mut has_agg = false;
            crate::plan::walk_plan_nodes(&join_stage.root, &mut |n| {
                if matches!(n, PlanNode::Aggregate(_)) {
                    has_agg = true;
                }
            });
            assert!(
                has_agg,
                "GROUP BY r.id should be co-located in the RIGHT SEMI/ANTI shuffle join stage for: {sql}"
            );
        }

        let left_types = vec![DataType::UInt64, DataType::String];
        let right_types = vec![DataType::UInt64, DataType::Int64];
        let mut join = Join {
            left: Box::new(PlanNode::SeqScan(crate::SeqScan {
                db: DatabaseId::DEFAULT,
                table: "l".to_owned(),
                source: None,
                column_count: 2,
                columns: Some(vec![0]),
                include_row_locator: false,
                runtime_filters: Vec::new(),
            })),
            right: Box::new(PlanNode::SeqScan(crate::SeqScan {
                db: DatabaseId::DEFAULT,
                table: "r".to_owned(),
                source: None,
                column_count: 2,
                columns: Some(vec![0, 1]),
                include_row_locator: false,
                runtime_filters: Vec::new(),
            })),
            join_type: JoinType::RightAnti,
            strategy: JoinStrategy::NestedLoop,
            on: None,
            left_width: 2,
            right_width: 2,
            left_fill: vec![
                coordinator_types::Value::Null,
                coordinator_types::Value::Null,
            ],
            right_fill: Vec::new(),
            runtime_filters: Vec::new(),
        };
        let out = join_output_types(&left_types, &right_types, &join);
        assert_eq!(out.len(), 4);
        assert!(out[0].holds_null() && out[1].holds_null());
        assert!(!out[2].holds_null() && !out[3].holds_null());

        let mask = materialized_register_mask(&PlanNode::Join(join.clone()), 4);
        assert_eq!(mask, vec![true, false, true, true]);

        join.join_type = JoinType::RightSemi;
        join.left_fill.clear();
        let out_semi = join_output_types(&left_types, &right_types, &join);
        assert_eq!(out_semi.len(), 4);
    }
}
