/*! Resolve a statement against its current database and session-local temporary tables. */
use crate::engine::SqlEngine;
use coordinator_catalog::Catalog;
use coordinator_sql::QualifiedName;
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};
impl SqlEngine {
    pub(crate) fn create_target_db(
        &self,
        temporary: bool,
        name: &QualifiedName,
    ) -> Result<DatabaseId> {
        if temporary {
            if name.schema.is_some() {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    "Temporary table name must be unqualified",
                ));
            }
            return Ok(DatabaseId::TEMPORARY);
        }
        self.explicit_target(name)
    }
    pub(crate) fn explicit_target(&self, name: &QualifiedName) -> Result<DatabaseId> {
        match &name.schema {
            Some(database) => self.db_of_schema(database).ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownDatabase,
                    format!("Unknown database {database}"),
                )
            }),
            None => self.snapshot.current_database_id(),
        }
    }
    pub(crate) fn alter_target_db(&self, name: &QualifiedName) -> Result<DatabaseId> {
        if name.schema.is_some() {
            return self.explicit_target(name);
        }
        Ok(self.snapshot.owner_db(&name.name)?.unwrap_or(self.current))
    }
}
