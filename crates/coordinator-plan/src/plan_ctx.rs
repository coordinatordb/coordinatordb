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

use coordinator_catalog::Catalog;
use coordinator_functions::{FunctionRegistry, TableFunctionBindResources};

use crate::plan::{CtePlan, SubPlan};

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
            access,
            view_database: None,
            insert_source: false,
            schema_only: false,
            schema_seed,
            input_resources,
            subqueries: Vec::new(),
            ctes: Vec::new(),
            udf_stack: Vec::new(),
        }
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
    }
}
