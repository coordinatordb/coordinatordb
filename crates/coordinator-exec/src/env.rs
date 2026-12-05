use coordinator_catalog::Catalog;
use coordinator_plan::Plan;
use coordinator_storage::StorageView;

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
}
