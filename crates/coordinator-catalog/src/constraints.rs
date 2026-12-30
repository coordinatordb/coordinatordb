/*! Validation and UUID binding of relational constraints in an immutable catalog. */

use crate::{Catalog, CatalogSnapshot, ForeignKeyDef, TableDef};
use coordinator_sql::ReferentialAction;
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};
use std::collections::BTreeSet;

/** Bind and validate every declared key against the complete object snapshot. */
pub(crate) fn link_constraints(
    snapshot: &CatalogSnapshot,
    database: DatabaseId,
    table: &mut TableDef,
) -> Result<()> {
    for unique in &table.constraints.uniques {
        check_key_columns(table, &unique.columns)?;
    }
    for index in 0..table.constraints.foreign_keys.len() {
        let columns = table.constraints.foreign_keys[index].columns.clone();
        check_key_columns(table, &columns)?;
        let (parent, parent_uuid, parent_columns) = {
            let key = &table.constraints.foreign_keys[index];
            bind_parent(snapshot, database, table, key)?
        };
        let key = &mut table.constraints.foreign_keys[index];
        key.parent = parent;
        key.parent_uuid = Some(parent_uuid);
        key.parent_columns = parent_columns;
        if (!matches!(
            key.on_delete,
            ReferentialAction::NoAction | ReferentialAction::Restrict
        ) || !matches!(
            key.on_update,
            ReferentialAction::NoAction | ReferentialAction::Restrict
        )) && table
            .columns
            .iter()
            .any(|column| column.generated.is_some())
        {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Referential actions on tables with generated columns are not supported",
            ));
        }
        for &position in &columns {
            let column = &table.columns[position];
            if (matches!(key.on_delete, ReferentialAction::SetNull)
                || matches!(key.on_update, ReferentialAction::SetNull))
                && !column.data_type.is_nullable_or_lc_nullable()
            {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!(
                        "SET NULL requires Nullable column {}.{}",
                        table.name, column.name
                    ),
                ));
            }
            if (matches!(key.on_delete, ReferentialAction::SetDefault)
                || matches!(key.on_update, ReferentialAction::SetDefault))
                && (column.default.is_none() || column.has_computed_default())
            {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    format!(
                        "SET DEFAULT requires a DEFAULT on column {}.{}",
                        table.name, column.name
                    ),
                ));
            }
        }
    }
    check_cycles(snapshot, table)?;
    Ok(())
}

/** Reject duplicate positions and virtual columns in a stored key. */
fn check_key_columns(table: &TableDef, columns: &[usize]) -> Result<()> {
    let mut seen = BTreeSet::new();
    for &position in columns {
        let column = table.columns.get(position).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidDefinition,
                "Key column position is invalid",
            )
        })?;
        if !seen.insert(position) {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("Column {} is repeated in a key", column.name),
            ));
        }
        if column.is_virtual_generated() {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("ALIAS column {} cannot be used in a key", column.name),
            ));
        }
    }
    Ok(())
}

/** Resolve a parent by its recorded UUID or current name and check the referenced UNIQUE. */
fn bind_parent(
    snapshot: &CatalogSnapshot,
    database: DatabaseId,
    table: &TableDef,
    key: &ForeignKeyDef,
) -> Result<(coordinator_sql::QualifiedName, u128, Vec<String>)> {
    let (parent_db, parent) = match key.parent_uuid {
        Some(uuid) => {
            let db = snapshot.database_of_table(uuid).ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Parent table {uuid} does not exist"),
                )
            })?;
            let parent = snapshot.table_by_uuid(uuid).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, "Parent table does not exist")
            })?;
            (db, parent)
        }
        None => {
            let parent = match key.parent.schema.as_deref() {
                Some(schema) => {
                    let db = snapshot.db_of_schema(schema)?.ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnknownDatabase,
                            format!("Database {schema} does not exist"),
                        )
                    })?;
                    snapshot.table_in(db, &key.parent.name)?
                }
                None => {
                    if database == DatabaseId::TEMPORARY {
                        match snapshot.table_in(DatabaseId::TEMPORARY, &key.parent.name)? {
                            Some(table) => Some(table),
                            None => snapshot.table_in(snapshot.current, &key.parent.name)?,
                        }
                    } else {
                        snapshot.table_in(database, &key.parent.name)?
                    }
                }
            }
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown parent table {}", key.parent.name),
                )
            })?;
            let db = snapshot
                .database_of_table(parent.storage.table_id)
                .unwrap_or(database);
            (db, parent)
        }
    };
    if database != DatabaseId::TEMPORARY && parent_db == DatabaseId::TEMPORARY {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "A persistent table cannot reference a temporary table in a FOREIGN KEY",
        ));
    }
    if parent.storage.table_id == table.storage.table_id {
        return Err(Error::new(
            ErrorCode::CircularReference,
            "Self-referential and cyclic FOREIGN KEY constraints are not supported",
        ));
    }
    if key.columns.len() != key.parent_columns.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "FOREIGN KEY and referenced column counts differ",
        ));
    }
    let unique = parent
        .constraints
        .uniques
        .iter()
        .find(|unique| {
            unique.columns.len() == key.parent_columns.len()
                && unique
                    .columns
                    .iter()
                    .zip(&key.parent_columns)
                    .all(|(&position, name)| {
                        parent.columns[position].name.eq_ignore_ascii_case(name)
                    })
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidDefinition,
                format!(
                    "Parent table {} has no matching UNIQUE constraint",
                    parent.name
                ),
            )
        })?;
    for (&child, &parent_position) in key.columns.iter().zip(&unique.columns) {
        let child_type = &table.columns[child].data_type;
        let parent_type = &parent.columns[parent_position].data_type;
        if child_type.remove_nullable() != parent_type.remove_nullable() {
            return Err(Error::new(
                ErrorCode::TypeMismatch,
                format!("FOREIGN KEY column types differ: {child_type} and {parent_type}"),
            ));
        }
    }
    let parent_database = if parent_db == DatabaseId::TEMPORARY {
        None
    } else {
        Some(snapshot.database(parent_db).ok_or_else(|| {
            Error::new(ErrorCode::UnknownDatabase, "Parent database does not exist")
        })?)
    };
    let parent_name = coordinator_sql::QualifiedName {
        schema: parent_database.map(|database| database.name.clone()),
        name: parent.name.clone(),
    };
    let parent_columns = unique
        .columns
        .iter()
        .map(|&position| parent.columns[position].name.clone())
        .collect();
    Ok((parent_name, parent.storage.table_id, parent_columns))
}

/** Follow parent UUIDs so a newly introduced relation cannot close a cycle. */
fn check_cycles(snapshot: &CatalogSnapshot, table: &TableDef) -> Result<()> {
    let mut visited = BTreeSet::new();
    let mut pending: Vec<u128> = table
        .constraints
        .foreign_keys
        .iter()
        .filter_map(|key| key.parent_uuid)
        .collect();
    while let Some(uuid) = pending.pop() {
        if uuid == table.storage.table_id {
            return Err(Error::new(
                ErrorCode::CircularReference,
                "Cyclic FOREIGN KEY constraints are not supported",
            ));
        }
        if !visited.insert(uuid) {
            // Re-visiting an already explored ancestor in a diamond or multi-FK DAG is not a cycle.
            continue;
        }
        if let Some(parent) = snapshot.table_by_uuid(uuid) {
            pending.extend(
                parent
                    .constraints
                    .foreign_keys
                    .iter()
                    .filter_map(|key| key.parent_uuid),
            );
        }
    }
    Ok(())
}

/** Resolve and validate a dictionary source against one complete catalog snapshot. */
pub(crate) fn link_dictionary(
    snapshot: &CatalogSnapshot,
    database: DatabaseId,
    create: &coordinator_sql::CreateDictionary,
) -> Result<crate::DictionaryDef> {
    let (source_db, source) = match create.source_uuid {
        Some(uuid) => {
            let db = snapshot.database_of_table(uuid).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, "Dictionary source does not exist")
            })?;
            let table = snapshot.table_by_uuid(uuid).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, "Dictionary source does not exist")
            })?;
            (db, table)
        }
        None => {
            let db = match create.source.schema.as_deref() {
                Some(schema) => snapshot.db_of_schema(schema)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownDatabase,
                        format!("Database {schema} does not exist"),
                    )
                })?,
                None => database,
            };
            let table = snapshot.table_in(db, &create.source.name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown dictionary source {}", create.source.name),
                )
            })?;
            (db, table)
        }
    };
    if source_db == DatabaseId::TEMPORARY {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "A persistent dictionary cannot read a temporary table",
        ));
    }
    if !source.constraints.uniques.iter().any(|unique| {
        unique.columns.len() == create.key.len()
            && unique
                .columns
                .iter()
                .zip(&create.key)
                .all(|(&position, name)| source.columns[position].name.eq_ignore_ascii_case(name))
    }) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "Dictionary KEY must match a source UNIQUE constraint in the same column order",
        ));
    }
    let database_name = snapshot
        .database(source_db)
        .map(|database| database.name.clone());
    Ok(crate::DictionaryDef {
        uuid: create.uuid.unwrap_or(0),
        name: create.name.name.clone(),
        source: coordinator_sql::QualifiedName {
            schema: database_name,
            name: source.name.clone(),
        },
        source_uuid: source.storage.table_id,
        key: create.key.clone(),
    })
}

/** Refuse removal of a table still used as a dictionary source. */
pub fn check_source_available(snapshot: &CatalogSnapshot, uuid: u128) -> Result<()> {
    if let Some(dictionary) = snapshot
        .dictionaries()?
        .into_iter()
        .find(|dictionary| dictionary.source_uuid == uuid)
    {
        return Err(Error::new(
            ErrorCode::DependentObjectsExist,
            format!("Dictionary {} depends on this table", dictionary.name),
        ));
    }
    Ok(())
}

/** Refuse removal of a parent still named by another table's FOREIGN KEY. */
pub fn check_parent_available(snapshot: &CatalogSnapshot, uuid: u128) -> Result<()> {
    if let Some(child) = snapshot.tables()?.into_iter().find(|table| {
        table
            .constraints
            .foreign_keys
            .iter()
            .any(|key| key.parent_uuid == Some(uuid))
    }) {
        return Err(Error::new(
            ErrorCode::DependentObjectsExist,
            format!(
                "Table {} has a FOREIGN KEY dependent on this table",
                child.name
            ),
        ));
    }
    Ok(())
}

/** Refuse removal of a table still targeted by a live materialized view. */
pub fn check_mv_target_available(snapshot: &CatalogSnapshot, uuid: u128) -> Result<()> {
    if let Some(mv) = snapshot
        .materialized_views()?
        .into_iter()
        .find(|mv| mv.target_table_uuid == uuid)
    {
        return Err(Error::new(
            ErrorCode::DependentObjectsExist,
            format!("Materialized view {} depends on this table", mv.name),
        ));
    }
    Ok(())
}
