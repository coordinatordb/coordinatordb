/*!
 * [`PlanCtx`] — the mutable per-statement context threaded through binding and
 * compilation. It owns the two side tables that end up in the final [`Plan`]
 * (`subqueries` and `ctes`) and borrows the function registry and catalog the binder
 * resolves against.
 *
 * One `PlanCtx` is created per top-level statement (in the [`QueryPlanner`]) and
 * passed by `&mut` to every binder/compiler function, so subquery and CTE ids are
 * assigned in one shared, monotonic space.
 *
 * [`Plan`]: crate::Plan
 * [`QueryPlanner`]: crate::QueryPlanner
 */

use std::collections::HashMap;

use coordinator_catalog::Catalog;
use coordinator_functions::{FunctionRegistry, TableFunctionBindResources};
use coordinator_types::{DataType, QueryParams};

use crate::plan::{CompiledTrigger, CtePlan, SubPlan};

/** Maximum allowed nesting depth of chained incremental materialized view triggers. */
pub const MAX_MV_DEPTH: usize = 16;

/** Maximum allowed nesting depth of recursive or chained SQL triggers. */
pub const MAX_TRIGGER_DEPTH: usize = 16;

/** Default maximum memory budget in bytes for one runtime Bloom filter (8 MiB). */
pub const DEFAULT_RUNTIME_FILTER_MAX_BYTES: u64 = 8 * 1024 * 1024;

/**
 * Cost-Based Optimizer (CBO) and runtime-filter planning knobs threaded through
 * [`PlanCtx`], [`QueryPlanner`](crate::QueryPlanner), and [`DagPlanConfig`](crate::DagPlanConfig).
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PlannerSettings {
    /** Master switch enabling CBO cardinality/cost estimation and optimizations. */
    pub enable_cbo: bool,
    /** Enable DP/greedy join reordering and build/probe side selection. */
    pub enable_join_reordering: bool,
    /** Enable planning runtime Bloom + Min/Max join filters pushed down to scans. */
    pub enable_runtime_bloom_filters: bool,
    /** Maximum byte budget per runtime Bloom filter (`0` disables runtime filters). */
    pub runtime_filter_max_bytes: u64,
    /** Automatically apply read-time merge folding (`FINAL`) to eligible read scans. */
    pub read_merged_final: bool,
}

impl Default for PlannerSettings {
    fn default() -> Self {
        Self {
            enable_cbo: true,
            enable_join_reordering: true,
            enable_runtime_bloom_filters: true,
            runtime_filter_max_bytes: DEFAULT_RUNTIME_FILTER_MAX_BYTES,
            read_merged_final: false,
        }
    }
}

/**
 * Active substitution state while compiling one incremental materialized view's delta query:
 * replaces the first reference to `table_uuid` with `PlanNode::InsertedBatch { batch_id, types }`.
 */
#[derive(Clone)]
pub(crate) struct InsertedBatchOverride {
    pub(crate) table_uuid: u128,
    pub(crate) batch_id: usize,
    pub(crate) types: Vec<DataType>,
    pub(crate) consumed: bool,
}

/**
 * Per-statement compilation state. Lifetime `'a` borrows the registry and catalog
 * (both read-only for the duration of one `plan()` call).
 *
 * INVARIANT for maintainers: every mutable field a *trial* bind can advance
 * (`subqueries`, `ctes`) is snapshotted by `Savepoint` and rolled back by
 * [`restore`](Self::restore). If you add another such field, extend BOTH or a
 * correlated-subquery re-bind will silently carry the discarded trial's mutation forward
 * (a wrong subquery id surfacing in an unrelated statement).
 */
pub struct PlanCtx<'a> {
    /**
     * The built-in function registry the binder resolves scalar/aggregate names
     * against (owned by the [`QueryPlanner`](crate::QueryPlanner)).
     */
    pub registry: &'a FunctionRegistry,
    /** The schema store, borrowed to look up tables during FROM compilation. */
    pub catalog: &'a dyn Catalog,
    /** Pinned statement storage for optional physical cost estimates. */
    pub(crate) storage: Option<coordinator_storage::StorageView<'a>>,
    /** Optional deterministic cluster-wide table stats for distributed join reordering. */
    pub(crate) cluster_stats: Option<&'a crate::ClusterStats>,
    /** Optional engine-neutral statistics provider for CBO planning. */
    pub(crate) stats_provider: Option<&'a dyn crate::cbo::PlanStatsProvider>,
    /** Cost-Based Optimizer and runtime filter planning settings for this statement. */
    pub(crate) settings: PlannerSettings,
    /** The user and SELECT policy shared by every nested planning pass. */
    pub access: crate::StatementAccess<'a>,
    /**
     * The stored view's creation-session database while its body is compiled.
     * IN resolves columns and CTEs first, then unqualified tables in this database.
     * Kept as a name so a view without references to it survives its removal.
     */
    pub view_database: Option<String>,
    /** Whether the statement being compiled is the source of an INSERT. */
    pub insert_source: bool,
    /** Re-resolve schemas without registering a second copy of view/derived plans. */
    pub schema_only: bool,
    /** Stable seed for sources whose inferred schema is bound more than once. */
    pub schema_seed: u64,
    /** Bounded input services and the inference cache shared by every probe of this statement. */
    pub input_resources: std::sync::Arc<TableFunctionBindResources>,
    /**
     * Expression subqueries collected during binding; moved into `Plan::subqueries`.
     * An `EvalExpr` subquery id is an index into this vector.
     */
    pub subqueries: Vec<SubPlan>,
    /**
     * Materialized / recursive CTEs and inline derived tables; moved into `Plan::ctes`.
     * A reference lowers to a `CteScan { id }` where `id` indexes this vector. Populated
     * by `compile/cte.rs` (the `WITH` clause) and `compile/from.rs` (inline `FROM (…)`).
     */
    pub ctes: Vec<CtePlan>,
    /** Active user-defined SQL function call stack for cycle and depth protection. */
    pub udf_stack: Vec<String>,
    /** Active parameter bindings while compiling a SQL UDTF (`RETURNS TABLE`) SELECT body. */
    pub(crate) udtf_params: Vec<Vec<(String, crate::bind::typed::Bound)>>,
    /** Bound query parameters for resolving `Expr::Param` placeholders into typed literals. */
    pub params: QueryParams,
    /** Active table UUID stack for incremental materialized view cycle and depth protection. */
    pub(crate) mv_stack: Vec<u128>,
    /** Monotonic allocator for `PlanNode::InsertedBatch::batch_id` slots within one statement. */
    pub(crate) next_mv_batch_id: usize,
    /** Active source-table substitution when compiling an incremental MV delta SELECT. */
    pub(crate) inserted_batch_override: Option<InsertedBatchOverride>,
    /** Compiled SQL triggers collected during DML planning; moved into `Plan::triggers`. */
    pub triggers: Vec<CompiledTrigger>,
    /** Deduplication map from trigger UUID to its slot index in `self.triggers` (breaks compile-time cycles). */
    pub(crate) trigger_slots: HashMap<u128, usize>,
}

/**
 * A rollback point produced by [`PlanCtx::savepoint`] and consumed by
 * [`PlanCtx::restore`]. Opaque snapshot of the append-only side-table lengths; carries
 * no borrow, so it can outlive the `&PlanCtx` it was taken from.
 */
#[derive(Clone, Copy)]
pub struct Savepoint {
    /** `subqueries.len()` when the savepoint was taken. */
    subqueries: usize,
    /** `ctes.len()` when the savepoint was taken. */
    ctes: usize,
    /** Whether `inserted_batch_override` had already been consumed when the savepoint was taken. */
    inserted_batch_consumed: Option<bool>,
}

impl<'a> PlanCtx<'a> {
    /** A fresh context for one statement with standalone input resources. */
    pub fn new(registry: &'a FunctionRegistry, catalog: &'a dyn Catalog) -> Self {
        Self::with_resources(
            registry,
            catalog,
            std::sync::Arc::new(TableFunctionBindResources::default()),
        )
    }

    /** A fresh context sharing one statement's bounded input services and inference cache. */
    pub fn with_resources(
        registry: &'a FunctionRegistry,
        catalog: &'a dyn Catalog,
        input_resources: std::sync::Arc<TableFunctionBindResources>,
    ) -> Self {
        Self::with_access(
            registry,
            catalog,
            input_resources,
            crate::StatementAccess::allow_all(),
        )
    }

    pub fn with_access(
        registry: &'a FunctionRegistry,
        catalog: &'a dyn Catalog,
        input_resources: std::sync::Arc<TableFunctionBindResources>,
        access: crate::StatementAccess<'a>,
    ) -> Self {
        use std::hash::{BuildHasher, Hasher};

        let schema_seed = std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish();
        PlanCtx {
            registry,
            catalog,
            storage: None,
            cluster_stats: None,
            stats_provider: None,
            settings: PlannerSettings::default(),
            access,
            view_database: None,
            insert_source: false,
            schema_only: false,
            schema_seed,
            input_resources,
            subqueries: Vec::new(),
            ctes: Vec::new(),
            udf_stack: Vec::new(),
            udtf_params: Vec::new(),
            params: QueryParams::empty(),
            mv_stack: Vec::new(),
            next_mv_batch_id: 0,
            inserted_batch_override: None,
            triggers: Vec::new(),
            trigger_slots: HashMap::new(),
        }
    }

    /** Allocate a fresh `InsertedBatch` slot identifier within this statement plan. */
    pub(crate) fn alloc_mv_batch_id(&mut self) -> usize {
        let id = self.next_mv_batch_id;
        self.next_mv_batch_id += 1;
        id
    }

    /** Resolve an unqualified parameter name against the innermost active SQL UDTF call. */
    pub(crate) fn resolve_udtf_param(
        &self,
        table: Option<&str>,
        name: &str,
    ) -> Option<crate::bind::typed::Bound> {
        if table.is_some() {
            return None;
        }
        let frame = self.udtf_params.last()?;
        frame
            .iter()
            .find(|(param, _)| param == name)
            .map(|(_, bound)| bound.clone())
    }

    /**
     * Resolve an unqualified variable or `record.field` reference from procedural
     * [`QueryParams`] when bare-identifier fallback is enabled on the statement.
     */
    pub(crate) fn resolve_bare_param(
        &self,
        table: Option<&str>,
        name: &str,
    ) -> Option<crate::bind::typed::Bound> {
        let (value, ty) = self.params.lookup_bare(table, name)?;
        Some(crate::bind::typed::Bound::known(value, ty))
    }

    /**
     * Register a compiled subquery and return its [`SubqueryId`](coordinator_expr::SubqueryId)
     * (its index in `subqueries`).
     */
    pub fn register_subquery(&mut self, sub: SubPlan) -> usize {
        let id = self.subqueries.len();
        self.subqueries.push(sub);
        id
    }

    /**
     * Capture a rollback point for a *trial* bind. The two side tables (`subqueries`,
     * `ctes`) are append-only within a compile, so a snapshot of their lengths is enough
     * to undo everything a speculative compilation added.
     *
     * Used by the correlated-subquery compiler: it trial-binds a subquery to discover
     * whether it is correlated, and — when it must re-bind with a different register
     * base — [`restore`](Self::restore)s to this point first, so the re-bind reproduces
     * the *identical* subquery and CTE ids the trial assigned.
     */
    pub fn savepoint(&self) -> Savepoint {
        Savepoint {
            subqueries: self.subqueries.len(),
            ctes: self.ctes.len(),
            inserted_batch_consumed: self.inserted_batch_override.as_ref().map(|o| o.consumed),
        }
    }

    /**
     * Roll back to a [`savepoint`](Self::savepoint): drop any subqueries/CTEs the trial
     * registered. Truncation is sound because both side tables are append-only, so the
     * retained prefix is precisely the pre-trial state.
     */
    pub fn restore(&mut self, sp: Savepoint) {
        self.subqueries.truncate(sp.subqueries);
        self.ctes.truncate(sp.ctes);
        if let (Some(ov), Some(was_consumed)) = (
            self.inserted_batch_override.as_mut(),
            sp.inserted_batch_consumed,
        ) {
            ov.consumed = was_consumed;
        }
    }
}
