/*! Read-only catalog snapshots used by planning, execution, and system tables. */
use crate::{DictionaryDef, IndexDef, TableDef, UserFunctionDef, ViewDef};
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
}
