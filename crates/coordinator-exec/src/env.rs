use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_plan::Plan;
use coordinator_storage::StorageView;

use crate::profile::QueryProfiler;

/**
 * The shared read context threaded through every read operator. All fields are shared
 * references with the same lifetime, so `Env` is `Copy` and covariant.
 */
#[derive(Clone, Copy)]
pub(crate) struct Env<'a> {
    /** Schema lookups (`table`/`table_in`, `index`, `indexes_on`), read-only. */
    pub catalog: &'a dyn Catalog,
    /**
     * The connection's storage, read-only on this path. A base leaf opens its table and
     * reads it through `storage` for its node's namespace.
     */
    pub storage: StorageView<'a>,
    /**
     * The whole plan, so subquery/CTE operators can resolve `subqueries`/`ctes`. The
     * subquery callbacks in `context.rs` read `plan.subqueries[id]` through it; a CTE
     * operator reads `plan.ctes[id]` the same way.
     */
    pub plan: &'a Plan,
    /**
     * Set while evaluating the recursive step of a row-based recursive CTE so nested
     * `RecursiveScan` leaves stay on the row cursor instead of requesting a block frontier.
     */
    pub row_recursive_frontier: bool,
    /**
     * Active execution profiler (`EXPLAIN ANALYZE`), or `None` for normal zero-overhead
     * query execution.
     */
    pub profiler: Option<&'a Arc<QueryProfiler>>,
}

impl<'a> Env<'a> {
    pub(crate) fn new(catalog: &'a dyn Catalog, storage: StorageView<'a>, plan: &'a Plan) -> Self {
        Self {
            catalog,
            storage,
            plan,
            row_recursive_frontier: false,
            profiler: None,
        }
    }

    /** Attach an optional [`QueryProfiler`] to this execution context. */
    pub(crate) fn with_profiler(mut self, profiler: Option<&'a Arc<QueryProfiler>>) -> Self {
        self.profiler = profiler;
        self
    }
}
