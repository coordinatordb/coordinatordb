use coordinator_catalog::{Catalog, TableDef};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};

pub(crate) fn resolve_base_table<'a>(
    catalog: &'a dyn Catalog,
    db: DatabaseId,
    name: &str,
) -> Result<&'a TableDef> {
    catalog
        .table_in(db, name)?
        .ok_or_else(|| Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}")))
}
