/*!
 * `FROM` clause resolution and compilation.
 *
 * Phase 1 ([`resolve_from`], [`resolve_from_scoped`]) resolves tables, CTEs, views,
 * derived tables, table functions, `PIVOT`/`UNPIVOT`, and `LATERAL` sources into scoped
 * [`crate::bind::Source`] descriptors. Phase 2 ([`build_from`]) lowers the resolved tree
 * into [`crate::plan::PlanNode`] scans and joins, chooses hash/ASOF/nested-loop join
 * strategies, pushes `WHERE` conjuncts into the join spine, and reorders pure comma joins.
 */

mod build;
mod join_strategy;
mod lateral;
mod leaf;
mod pivot;
mod pushdown;
mod reorder;
mod resolve;
mod schema;
mod table_function;

#[cfg(test)]
mod tests;

pub use build::build_from;
pub(crate) use join_strategy::choose_join_strategy;
pub(crate) use reorder::reorder_comma_join;
pub use resolve::resolve_from;
pub(crate) use resolve::{CorrelationOut, resolve_from_scoped};
#[cfg(test)]
pub(crate) use schema::pending_type;
pub(crate) use schema::{
    derived_schema, derived_schema_with, qualified_table_name, refuse_system_write, resolve_ref_db,
};
pub(crate) use table_function::bind_table_function_sink;
pub use table_function::list_cluster_object_keys;
