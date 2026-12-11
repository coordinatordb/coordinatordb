/*! Atomic metadata catalog and typed table definitions. */
mod alter_columns;
mod alter_rewrite;
mod atomic;
mod builder;
mod catalog;
mod constraints;
mod def;
mod drop_checks;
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
pub use constraints::{check_parent_available, check_source_available};
pub use coordinator_sql::ProjectionAggregateKind;
pub use def::{
    CheckDef, ColumnDef, ColumnExpression, ColumnTypeInference, ConstraintDefs, DictionaryDef,
    ForeignKeyDef, GeneratedColumn, IndexDef, IndexKeyInputs, NestedGroup, ProjectionAggregate,
    ProjectionDef, SkippingIndex, SkippingIndexKind, TableDef, UniqueDef, UserFunctionDef, ViewDef,
};
pub use drop_checks::expr_references_column;
pub use show_create::{TableHome, TableText, column_default, view_as_select, view_create_query};
pub use storage::{
    BindPurpose, Capabilities, Capability, SortingKey, StorageBinder, StorageBinding,
    required_capabilities,
};
pub use tx::{
    CatalogSavepoint, CatalogTxOverlay, PreparedCatalogTx, StagedAlterTable, StagedCreatedTable,
    StagedDropKind, StagedDropObject, StagedReplicationDdl,
};

#[cfg(test)]
mod atomic_tests;
