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

use std::collections::BTreeMap;

use coordinator_columns::NullKeyPolicy;
use coordinator_storage::TableStatsSnapshot;
use coordinator_types::{Collation, DataType, Error, Result, SortOrder};

use crate::plan::{CtePlan, Plan, PlanNode};

mod builder;
mod distribution;
mod explain;
mod fingerprint;
mod operators;
mod plan_node;
mod subqueries;
mod tables;

#[cfg(test)]
mod tests;

pub use builder::build_distributed_dag;
pub use explain::format_distributed_dag;
pub use tables::{collect_plan_tables, collect_plan_user_tables};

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
