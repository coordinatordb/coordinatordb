/*! Read-only catalog snapshots used by planning, execution, and system tables. */
use crate::{
    DictionaryDef, IndexDef, MaterializedViewDef, ProcedureDef, SequenceDef, TableDef, TriggerDef,
    UserFunctionDef, ViewDef,
};
use coordinator_types::{DatabaseId, DatabaseInfo, Result};
use std::path::Path;

/** A statement's immutable catalog. Database identities survive renames. */
pub trait Catalog {
    fn table(&self, name: &str) -> Result<Option<&TableDef>>;
    fn table_in(&self, database: DatabaseId, name: &str) -> Result<Option<&TableDef>>;
    fn view(&self, name: &str) -> Result<Option<&ViewDef>>;
    fn view_in(&self, database: DatabaseId, name: &str) -> Result<Option<&ViewDef>>;
    fn tables(&self) -> Result<Vec<&TableDef>>;
    fn tables_in(&self, database: DatabaseId) -> Result<Vec<&TableDef>>;
    fn views(&self) -> Result<Vec<&ViewDef>>;
    fn views_in(&self, database: DatabaseId) -> Result<Vec<&ViewDef>>;
    fn dictionary(&self, name: &str) -> Result<Option<&DictionaryDef>> {
        self.dictionary_in(self.current_database(), name)
    }
    fn dictionary_in(&self, _database: DatabaseId, _name: &str) -> Result<Option<&DictionaryDef>> {
        Ok(None)
    }
    fn dictionaries(&self) -> Result<Vec<&DictionaryDef>> {
        Ok(Vec::new())
    }
    fn dictionaries_in(&self, _database: DatabaseId) -> Result<Vec<&DictionaryDef>> {
        Ok(Vec::new())
    }
    fn dictionary_by_uuid(&self, _uuid: u128) -> Option<&DictionaryDef> {
        None
    }
    fn owner_db(&self, name: &str) -> Result<Option<DatabaseId>>;
    fn db_of_schema(&self, name: &str) -> Result<Option<DatabaseId>>;
    fn databases(&self) -> &[DatabaseInfo];
    fn current_database(&self) -> DatabaseId {
        DatabaseId::DEFAULT
    }
    fn database_name(&self, _database: DatabaseId) -> Option<&str> {
        None
    }
    fn data_path(&self) -> Option<&Path> {
        None
    }
    fn table_by_uuid(&self, uuid: u128) -> Option<&TableDef> {
        self.tables()
            .ok()?
            .into_iter()
            .find(|table| table.storage.table_id == uuid)
    }
    fn index(&self, _name: &str) -> Result<Option<&IndexDef>> {
        Ok(None)
    }
    fn index_in(&self, _database: DatabaseId, _name: &str) -> Result<Option<&IndexDef>> {
        Ok(None)
    }
    fn indexes_on(&self, _table: &str) -> Result<Vec<&IndexDef>> {
        Ok(Vec::new())
    }
    fn indexes_on_in(&self, _database: DatabaseId, _table: &str) -> Result<Vec<&IndexDef>> {
        Ok(Vec::new())
    }
    /** Look up one global SQL user-defined function by exact case-sensitive name. */
    fn user_function(&self, _name: &str) -> Result<Option<&UserFunctionDef>> {
        Ok(None)
    }
    /** List all global SQL user-defined functions in name order. */
    fn user_functions(&self) -> Result<Vec<&UserFunctionDef>> {
        Ok(Vec::new())
    }
    /** Look up a sequence in the session's temporary catalog first, then the current database. */
    fn sequence(&self, name: &str) -> Result<Option<&SequenceDef>> {
        if let Some(seq) = self.sequence_in(DatabaseId::TEMPORARY, name)? {
            return Ok(Some(seq));
        }
        self.sequence_in(self.current_database(), name)
    }
    /** Look up a sequence in a specific database (or `DatabaseId::TEMPORARY`). */
    fn sequence_in(&self, _database: DatabaseId, _name: &str) -> Result<Option<&SequenceDef>> {
        Ok(None)
    }
    /** List all persistent sequences across all databases. */
    fn sequences(&self) -> Result<Vec<&SequenceDef>> {
        Ok(Vec::new())
    }
    /** List all sequences in one database (or `DatabaseId::TEMPORARY`). */
    fn sequences_in(&self, _database: DatabaseId) -> Result<Vec<&SequenceDef>> {
        Ok(Vec::new())
    }
    /** Look up a sequence by its stable UUID. */
    fn sequence_by_uuid(&self, _uuid: u128) -> Option<&SequenceDef> {
        None
    }
    /** Resolve the owning database of a sequence UUID, if known. */
    fn database_of_sequence(&self, _uuid: u128) -> Option<DatabaseId> {
        None
    }
    /** Look up a materialized view in the current database. */
    fn materialized_view(&self, name: &str) -> Result<Option<&MaterializedViewDef>> {
        self.materialized_view_in(self.current_database(), name)
    }
    /** Look up a materialized view in a specific database. */
    fn materialized_view_in(
        &self,
        _database: DatabaseId,
        _name: &str,
    ) -> Result<Option<&MaterializedViewDef>> {
        Ok(None)
    }
    /** Look up a materialized view by its stable UUID. */
    fn materialized_view_by_uuid(&self, _uuid: u128) -> Option<&MaterializedViewDef> {
        None
    }
    /** List all materialized views across all databases. */
    fn materialized_views(&self) -> Result<Vec<&MaterializedViewDef>> {
        Ok(Vec::new())
    }
    /** List all materialized views in one database. */
    fn materialized_views_in(&self, _database: DatabaseId) -> Result<Vec<&MaterializedViewDef>> {
        Ok(Vec::new())
    }
    /** Return all incremental materialized views triggered by writes to `source_table_uuid`. */
    fn incremental_mvs_for_source(&self, _source_table_uuid: u128) -> Vec<&MaterializedViewDef> {
        Vec::new()
    }
    /** Look up a trigger in a specific database (or `DatabaseId::TEMPORARY`). */
    fn trigger_in(&self, _database: DatabaseId, _name: &str) -> Result<Option<&TriggerDef>> {
        Ok(None)
    }
    /** List all persistent triggers across all databases. */
    fn triggers(&self) -> Result<Vec<&TriggerDef>> {
        Ok(Vec::new())
    }
    /** List all triggers in one database (or `DatabaseId::TEMPORARY`). */
    fn triggers_in(&self, _database: DatabaseId) -> Result<Vec<&TriggerDef>> {
        Ok(Vec::new())
    }
    /** Return all triggers attached to `table_uuid` in deterministic alphabetical name order. */
    fn triggers_on_table(&self, _table_uuid: u128) -> Vec<&TriggerDef> {
        Vec::new()
    }
    /** Look up a stored procedure in a specific database. */
    fn procedure_in(&self, _database: DatabaseId, _name: &str) -> Result<Option<&ProcedureDef>> {
        Ok(None)
    }
    /** List all persistent stored procedures across all databases. */
    fn procedures(&self) -> Result<Vec<&ProcedureDef>> {
        Ok(Vec::new())
    }
    /** List all persistent stored procedures in one database. */
    fn procedures_in(&self, _database: DatabaseId) -> Result<Vec<&ProcedureDef>> {
        Ok(Vec::new())
    }
}
