/*! Atomic metadata catalog and typed table definitions. */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod access;
mod alter_columns;
mod alter_rewrite;
mod atomic;
mod builder;
mod catalog;
mod constraints;
mod def;
mod drop_checks;
mod sequence_store;
mod show_create;
mod storage;
mod tx;

pub use alter_columns::ColumnChange;
pub use alter_rewrite::flatten_nested_columns;
pub use atomic::{
    AtomicCatalog, CatalogSnapshot, ColumnCommandsPlan, TemporaryCatalog, encode_filename,
};
pub use builder::table_def_from_ast;
pub use catalog::Catalog;
pub use constraints::{check_mv_target_available, check_parent_available, check_source_available};
pub use coordinator_sql::ProjectionAggregateKind;
pub use def::{
    CheckDef, ColumnDef, ColumnExpression, ColumnTypeInference, ConstraintDefs, DictionaryDef,
    ForeignKeyDef, GeneratedColumn, INNER_MV_TABLE_PREFIX, IdentityColumn, IndexDef,
    IndexKeyInputs, MaterializedViewDef, MaterializedViewKind, NestedGroup, ProcedureDef,
    ProjectionAggregate, ProjectionDef, SequenceDef, SkippingIndex, SkippingIndexKind, TableDef,
    TriggerDef, UniqueDef, UserFunctionDef, UserFunctionKind, UserFunctionParam, ViewDef,
    inner_mv_table_name, is_inner_mv_table_name,
};
pub use drop_checks::expr_references_column;
pub use sequence_store::{SequenceRuntimeState, SequenceStateStore};
pub use show_create::{
    TableHome, TableText, column_default, mv_as_select, mv_create_query, mv_leftmost_source,
    mv_table_references, parse_mv, qualify_select_tables, select_leftmost_source,
    select_table_references, table_create_with_metadata, view_as_select, view_create_query,
};
pub use storage::{
    BindPurpose, Capabilities, Capability, PartitionKey, SampleKey, SortingKey, StorageBinder,
    StorageBinding, required_capabilities,
};
pub use tx::{
    CatalogSavepoint, CatalogTxOverlay, PreparedCatalogTx, StagedAlterTable, StagedCreatedTable,
    StagedDropKind, StagedDropObject, StagedReplicationDdl,
};

#[cfg(test)]
mod atomic_tests;
