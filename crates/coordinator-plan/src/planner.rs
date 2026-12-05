/*!
 * The planning seam: [`Planner`]. It turns one parsed statement into an executable
 * [`Plan`], and it is where the access-path choice lives. Choosing an index seek
 * over a full table scan when an index covers a lookup or range is the planner's
 * job; the executor only runs the plan it is handed. The plan vocabulary lives in
 * [`crate::plan`] / [`crate::access`] and the implementation in
 * [`crate::query_planner`]; this file holds only the seam trait so the route cannot
 * fork.
 */

use coordinator_catalog::Catalog;
use coordinator_sql::Statement;
use coordinator_types::Result;

use crate::plan::Plan;

/**
 * The single planning seam. Declared exactly once, in this crate (enforced by
 * `coordinator/tests/seams.rs`), so the route to planning cannot fork.
 */
pub trait Planner {
    /**
     * Compile ONE parsed statement into an executable plan, borrowing the catalog
     * read-only to choose access paths. Planning never mutates schema or copies
     * data; any schema/data change is expressed as a plan the executor runs.
     *
     * # Arguments
     *
     * * `statement` - One statement from a parsed `Ast`.
     * * `catalog` - The schema the statement's table and index names resolve against.
     *
     * # Errors
     *
     * * The statement does not bind (e.g. `UNKNOWN_TABLE`, `UNKNOWN_COLUMN`,
     *   `FUNCTION_MISUSE` for a misused aggregate), or `INTERNAL_ERROR` when it is not a
     *   plannable kind.
     * * Catalog lookup errors propagate unchanged.
     */
    fn plan(&self, statement: &Statement, catalog: &dyn Catalog) -> Result<Plan>;

    /** Compile with one statement's shared external-input resources; standalone callers use `plan`. */
    fn plan_with_resources(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
    ) -> Result<Plan> {
        let _ = resources;
        self.plan(statement, catalog)
    }

    fn plan_with_access(
        &self,
        statement: &Statement,
        catalog: &dyn Catalog,
        resources: std::sync::Arc<coordinator_functions::TableFunctionBindResources>,
        access: crate::StatementAccess,
    ) -> Result<Plan> {
        let _ = access;
        self.plan_with_resources(statement, catalog, resources)
    }
}
