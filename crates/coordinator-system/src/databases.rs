/*! Persistent databases and their Atomic metadata identities. */

use coordinator_types::{Result, Row};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::{self, Object};
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** The columns of `system.database_catalog`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("object_name", "String", "Database name."),
    SystemColumn::new("engine_name", "String", "Database engine."),
    SystemColumn::new("data_directory", "String", "Data path."),
    SystemColumn::new("definition_path", "String", "Metadata path."),
    SystemColumn::new("uuid", "UUID", "Database UUID."),
    SystemColumn::new(
        "engine_clause",
        "String",
        "Parameters of the database engine.",
    ),
    SystemColumn::new("database_comment", "String", "Database comment."),
    SystemColumn::new(
        "is_external_database",
        "UInt8",
        "Database is external (i.e. PostgreSQL/DataLakeCatalog).",
    ),
    SystemColumn::alias("database_name", "String", "object_name"),
];

/** The column the rows are narrowed by. */
const NAME: usize = column_position(COLUMNS, "object_name");

/** The engine every database shows. */
pub(crate) const ENGINE: &str = "Atomic";

/** `system.database_catalog`. */
pub(crate) struct Databases;

impl SystemTable for Databases {
    fn name(&self) -> &'static str {
        "database_catalog"
    }

    fn engine(&self) -> &'static str {
        "SystemDatabases"
    }

    fn comment(&self) -> &'static str {
        "Lists all databases of the current server."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(objects::databases(ctx, filter, NAME, false)
            .into_iter()
            .map(Object::Database)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Database(database) = object else {
            return Ok(());
        };
        let mut row = Cells::new(need);
        row.put(|| string(database.name()))
            .put(|| string(ENGINE))
            .put(|| string(&database.data_path().unwrap_or_default()))
            .put(|| string(&database.meta.metadata_path))
            .put(|| coordinator_types::Value::from_u128(database.meta.uuid))
            .put(|| string(ENGINE))
            .put(|| string(""))
            .put(|| flag(false));
        out.push(row.finish());
        Ok(())
    }
}
