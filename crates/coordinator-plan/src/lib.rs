#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod access;
mod access_control;
mod access_path;
mod bind;
pub mod cbo;
mod colname;
mod compile;
mod distributed;
mod limit;
mod plan;
mod plan_ctx;
mod planner;
mod query_planner;
mod window;
mod window_functions;

#[cfg(test)]
mod tests;

pub use access::{
    AggregateProjection, KeyTerm, ProjectionInput, QBitProbe, RangeBound, SeqScan, SortingKeyScan,
    SystemKey, SystemTableScan, TableFunctionScan, TextProbe, VectorProbe,
};
pub use access_control::{
    ActiveRoleSet, AllowAll, GrantObjectKind, Privilege, RowPolicyDecision, RowPolicyOp,
    RowPolicyPhase, SelectAccess, StatementAccess,
};

pub use distributed::{
    ClusterStats, DEFAULT_DAG_BROADCAST_THRESHOLD_BYTES, DagGroupByMode, DagJoinMode,
    DagPlanConfig, DagStage, DistributedDag, Distribution, ExchangeRouting, GatherSortKey,
    OutputChannel, PartitionKeySpec, StageInput, StageOutput, StagePlacement,
    build_distributed_dag, collect_plan_tables, collect_plan_user_tables, format_distributed_dag,
};
pub use limit::{RowBound, RowCount, check_row_counts, slice};
pub use plan::{
    Aggregate, AggregatePhase, CheckConstraint, CompiledTrigger, CompiledTriggerAction,
    ConflictActionPlan, ConflictMode, ConflictPlan, CtePlan, DeletePlan, DistinctOn,
    ExplainAnalyzePlan, Fill, FillInterpolate, FillKey, FillSpec, GeneratedProgram, GroupingSet,
    InSetKey, Insert, InsertFunction, Join, JoinStrategy, JoinType, LateralJoin, LateralRight,
    LateralTableArg, LimitBy, MaterializedViewPlan, MergeActionPlan, MergeClausePlan, MergePlan,
    NestedFill, NestedSizes, Plan, PlanNode, ReturningPlan, RowFill, RowPolicyCheck, SetOp,
    SetOpKind, SortLimit, SubPlan, TableGenerated, TriggerHooks, Unpivot, UnpivotItem, UpdatePlan,
    Window, WindowFunc, walk_plan_nodes,
};

pub use window::{FrameBound, FrameExclude, FrameUnits, WindowFrame, WindowFuncKind};

pub use planner::Planner;

pub use query_planner::QueryPlanner;

pub use access_path::{
    PrefixEnd, TableAccess, col_reg, key_ranges_with, literal_key_ranges, plan_table_access,
    prewhere_safe, safe_to_defer,
};
pub use bind::{
    Bound, ColumnTypeBinder, Grouping, ResolvedColumn, Scope, Source, bind_expr, bind_typed,
    called_user_function_names, function_is_aggregate, select_called_function_names,
};
pub use cbo::{
    ClusterStatsProvider, ColStat, EmptyStatsProvider, PlanCost, PlanStatsProvider, RelationStats,
    RuntimeFilterConsumer, RuntimeFilterId, RuntimeFilterProducer, StaticStatsProvider,
    StorageStatsProvider,
};
pub use colname::result_column_name;
pub use compile::ctas::{
    CtasColumn, ctas_columns, ctas_columns_with_access, ctas_columns_with_resources,
};
pub use compile::from::list_cluster_object_keys;
pub use compile::insert::validate_materialized_view_cycle;
pub use compile::parallel::{is_parallel_scan_chain, runs_anywhere};
pub use compile::trigger::validate_trigger;
pub use compile::vector::{ROW_LOCATOR_COLUMN, attach_row_locator_to_search_plan};
pub use compile::view::{view_columns, view_columns_with_access, view_columns_with_resources};
pub use compile::{
    Compiled, Relation, compile_delete, compile_merge, compile_result, compile_select,
    compile_subquery, compile_update,
};
pub use coordinator_types::{ParamValue, QueryParams};
pub use plan_ctx::{
    DEFAULT_RUNTIME_FILTER_MAX_BYTES, MAX_MV_DEPTH, MAX_TRIGGER_DEPTH, PlanCtx, PlannerSettings,
};

pub use compile::default::{BoundDefault, bind_column_default, bind_default_fills};
pub use compile::generated::bind_generated_programs;
pub use compile::mutation::{MutationCommandPlan, MutationPlan, PlannedRowExpr};
pub use compile::ttl::{
    PlannedColumnTtl, PlannedTemporal, PlannedTtl, PlannedTtlAction, PlannedTtlRule,
};
