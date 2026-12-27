use coordinator_catalog::{
    MaterializedViewDef, TableDef, TableText, ViewDef, mv_as_select, mv_create_query,
    view_as_select, view_create_query,
};
use coordinator_sql::{Layout, Literal, TypedColumn, quote_identifier};
use coordinator_types::{DatabaseId, Error, Result, Row, Value};

use crate::column::{SystemColumn, column_position};
use crate::context::{SystemContext, Totals};
use crate::databases;
use crate::filter::SystemFilter;
use crate::objects::{self, Database, Include, Object, table_home};
use crate::registry::SystemTableId;
use crate::table::{Cells, Need, SystemTable, create_query};
use crate::values::{empty_array, flag, int, nil_uuid, nullable, string, strings, uint};

/** The columns of `system.table_catalog`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "database_name",
        "String",
        "The name of the database the table is in.",
    ),
    SystemColumn::new("object_name", "String", "Table name."),
    SystemColumn::new("uuid", "UUID", "Table uuid (Atomic database)."),
    SystemColumn::new(
        "engine_name",
        "String",
        "Table engine name (without parameters).",
    ),
    SystemColumn::new(
        "is_session_scoped",
        "UInt8",
        "Flag that indicates whether the table is temporary.",
    ),
    SystemColumn::new(
        "data_directories",
        "Array(String)",
        "Paths to the table data in the file systems.",
    ),
    SystemColumn::new(
        "definition_path",
        "String",
        "Path to the table metadata in the file system.",
    ),
    SystemColumn::new(
        "definition_updated_at",
        "DateTime",
        "Time of latest modification of the table metadata.",
    ),
    SystemColumn::new(
        "definition_version",
        "Int32",
        "Metadata version for ReplicatedMergeTree table, 0 for non ReplicatedMergeTree table.",
    ),
    SystemColumn::new(
        "dependent_databases",
        "Array(String)",
        "Database dependencies.",
    ),
    SystemColumn::new(
        "dependent_tables",
        "Array(String)",
        "Table dependencies (materialized views the current table).",
    ),
    SystemColumn::new(
        "create_statement",
        "String",
        "The query that was used to create the table.",
    ),
    SystemColumn::new("engine_clause", "String", "Parameters of the table engine."),
    SystemColumn::new("view_query", "String", "SELECT query for view."),
    SystemColumn::new(
        "view_parameters",
        "Array(Tuple(name String, type String))",
        "Parameters of parameterized view.",
    ),
    SystemColumn::new(
        "partition_expression",
        "String",
        "The partition key expression specified in the table.",
    ),
    SystemColumn::new(
        "sort_expression",
        "String",
        "The sorting key expression specified in the table.",
    ),
    SystemColumn::new(
        "primary_key_expression",
        "String",
        "The primary key expression specified in the table.",
    ),
    SystemColumn::new(
        "sample_expression",
        "String",
        "The sampling key expression specified in the table.",
    ),
    SystemColumn::new(
        "unique_key_expression",
        "String",
        "The unique key expression specified in the table (UNIQUE KEY clause).",
    ),
    SystemColumn::new(
        "skipping_index_types",
        "Array(String)",
        "Distinct types of data skipping indexes defined on this table: minmax, set, bloom_filter, full_text, or vector_similarity.",
    ),
    SystemColumn::new(
        "placement_policy",
        "String",
        "The storage policy. Relevant for tables using MergeTree and Distributed engines.",
    ),
    SystemColumn::new(
        "row_count",
        "Nullable(UInt64)",
        "Total number of rows, if it is possible to quickly determine exact number of rows in the table, otherwise NULL (including underlying Buffer table).",
    ),
    SystemColumn::new(
        "storage_bytes",
        "Nullable(UInt64)",
        "Total number of bytes, if it is possible to quickly determine exact number of bytes for the table on storage, otherwise NULL (does not includes any underlying storage). If the table stores data on disk, returns used space on disk (i.e. compressed). If the table stores data in memory, returns approximated number of used bytes in memory.",
    ),
    SystemColumn::new(
        "uncompressed_bytes",
        "Nullable(UInt64)",
        "Total number of uncompressed bytes, if it's possible to quickly determine the exact number of bytes from the part checksums for the table on storage, otherwise NULL (does not take underlying storage (if any) into account).",
    ),
    SystemColumn::new(
        "part_count",
        "Nullable(UInt64)",
        "The total number of parts in this table.",
    ),
    SystemColumn::new(
        "active_part_count",
        "Nullable(UInt64)",
        "The number of active parts in this table.",
    ),
    SystemColumn::new(
        "mark_count",
        "Nullable(UInt64)",
        "The total number of marks in all parts in this table.",
    ),
    SystemColumn::new(
        "on_read_data_change_count",
        "UInt64",
        "Total number of active data mutations (UPDATEs and DELETEs) suitable for applying on the fly.",
    ),
    SystemColumn::new(
        "on_read_column_change_count",
        "UInt64",
        "Total number of active alter mutations (MODIFY COLUMN) suitable for applying on the fly.",
    ),
    SystemColumn::new(
        "on_read_metadata_change_count",
        "UInt64",
        "Total number of active metadata mutations (RENAMEs) suitable for applying on the fly.",
    ),
    SystemColumn::new(
        "column_metadata_cache_size",
        "UInt64",
        "Size of columns description cache for *MergeTree tables",
    ),
    SystemColumn::new(
        "rows_inserted_since_start",
        "Nullable(UInt64)",
        "Total number of rows INSERTed since server start (only for Buffer tables).",
    ),
    SystemColumn::new(
        "bytes_inserted_since_start",
        "Nullable(UInt64)",
        "Total number of bytes INSERTed since server start (only for Buffer tables).",
    ),
    SystemColumn::new("table_comment", "String", "The comment for the table."),
    SystemColumn::new(
        "stores_data",
        "UInt8",
        "Flag that indicates whether the table itself stores some data on disk or only accesses some other source.",
    ),
    SystemColumn::new(
        "load_prerequisite_databases",
        "Array(String)",
        "Database loading dependencies (list of objects which should be loaded before the current object).",
    ),
    SystemColumn::new(
        "load_prerequisite_tables",
        "Array(String)",
        "Table loading dependencies (list of objects which should be loaded before the current object).",
    ),
    SystemColumn::new(
        "load_dependent_databases",
        "Array(String)",
        "Dependent loading database.",
    ),
    SystemColumn::new(
        "load_dependent_tables",
        "Array(String)",
        "Dependent loading table.",
    ),
    SystemColumn::new(
        "destination_database",
        "String",
        "For a materialized view, the database of the destination table the view writes to (the `TO` target, or the implicit `.inner.*` table). Empty for other engines.",
    ),
    SystemColumn::new(
        "destination_table",
        "String",
        "For a materialized view, the name of the destination table the view writes to (the `TO` target, or the implicit `.inner.*` table). Empty for other engines.",
    ),
    SystemColumn::new(
        "definer_name",
        "String",
        "SQL security definer's name used for the table.",
    ),
    SystemColumn::alias("table_name", "String", "object_name"),
];

/** The columns the rows are narrowed by. */
const DATABASE: usize = column_position(COLUMNS, "database_name");
const NAME: usize = column_position(COLUMNS, "object_name");

/** The columns written from a table's definition text. */
const TEXT: &[usize] = &[
    column_position(COLUMNS, "create_statement"),
    column_position(COLUMNS, "engine_clause"),
    column_position(COLUMNS, "partition_expression"),
    column_position(COLUMNS, "sort_expression"),
    column_position(COLUMNS, "primary_key_expression"),
    column_position(COLUMNS, "sample_expression"),
];

/** The columns read from the engine's totals. */
const TOTALS: &[usize] = &[
    column_position(COLUMNS, "row_count"),
    column_position(COLUMNS, "storage_bytes"),
];

/** The columns counted from the table's parts. */
const PARTS: &[usize] = &[
    column_position(COLUMNS, "part_count"),
    column_position(COLUMNS, "active_part_count"),
    column_position(COLUMNS, "mark_count"),
    column_position(COLUMNS, "uncompressed_bytes"),
];
const UNCOMPRESSED: usize = column_position(COLUMNS, "uncompressed_bytes");
const ON_READ: &[usize] = &[
    column_position(COLUMNS, "on_read_data_change_count"),
    column_position(COLUMNS, "on_read_column_change_count"),
    column_position(COLUMNS, "on_read_metadata_change_count"),
];

/** The column of the table's data-skipping index types. */
const SKIPPING_INDICES: usize = column_position(COLUMNS, "skipping_index_types");

/** The engine name of a view. */
const VIEW_ENGINE: &str = "View";
/** The engine name of a materialized view. */
const MATERIALIZED_VIEW_ENGINE: &str = "MaterializedView";

/** `system.table_catalog`. */
pub(crate) struct Tables;

impl SystemTable for Tables {
    fn name(&self) -> &'static str {
        "table_catalog"
    }

    fn engine(&self) -> &'static str {
        "SystemTables"
    }

    fn comment(&self) -> &'static str {
        "Lists all tables of the current server."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[DATABASE, NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        objects::objects(
            ctx,
            filter,
            DATABASE,
            NAME,
            Include {
                temporary: true,
                views: true,
                system: true,
            },
        )
    }

    fn rows<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let row = match object {
            Object::SystemTable(id) => system_table_row(*id, need),
            Object::Table { database, def } => table_row(ctx, *database, def, need)?,
            Object::View { database, def } => view_row(ctx, *database, def, need)?,
            Object::MaterializedView { database, def } => {
                materialized_view_row(ctx, *database, def, need)?
            }
            Object::Database(_)
            | Object::AsyncInsert(_)
            | Object::Backup(_)
            | Object::User(_)
            | Object::Role(_)
            | Object::RoleGrant(_)
            | Object::Grant(_)
            | Object::RowPolicy(_)
            | Object::SettingsProfile(_)
            | Object::Quota(_)
            | Object::QuotaUsage(_)
            | Object::Connection(_)
            | Object::Node(_)
            | Object::Metastore(_)
            | Object::Replication(_)
            | Object::Sequence(_)
            | Object::Trigger(_)
            | Object::Procedure(_)
            | Object::Transaction(_)
            | Object::DistributedTransaction(_)
            | Object::MvRefresh(_)
            | Object::Disk(_)
            | Object::StorageCache(_)
            | Object::StorageConnection(_)
            | Object::Error(_)
            | Object::Process(_)
            | Object::Format(_)
            | Object::Function(_)
            | Object::UserFunction(_) => return Ok(()),
        };
        out.push(row);
        Ok(())
    }
}

/**
 * The row of table `def` of `database`. A temporary table shows what the engine shows
 * of one: its definition without the engine's recorded settings, the engine's name
 * as `engine_clause`, its totals, and defaults elsewhere.
 *
 * # Errors
 *
 * The errors of the context methods the read columns need, and of writing the
 * definition (a corrupt stored `DEFAULT`).
 */
fn table_row(
    ctx: &dyn SystemContext<'_>,
    database: Database<'_>,
    def: &TableDef,
    need: &Need,
) -> Result<Row> {
    let db = database.db().unwrap_or(DatabaseId::DEFAULT);
    let temporary = database.is_temporary();
    let text = if need.any(TEXT) {
        Some(table_text(ctx, database, def)?)
    } else {
        None
    };
    let totals = if need.any(TOTALS) {
        ctx.totals(db, def)?
    } else {
        Totals::default()
    };
    let parts = if need.any(PARTS) && !temporary {
        ctx.parts(db, def)?
    } else {
        None
    };
    let on_read = if need.any(ON_READ) {
        ctx.on_read_counts(db, def)?
    } else {
        Default::default()
    };
    let uncompressed = if need.get(UNCOMPRESSED) {
        let mut total = parts.as_ref().map(|_| 0u64);
        for part in parts.iter().flatten().filter(|part| part.active) {
            match ctx.part_sizes(db, def, &part.name)? {
                Some(sizes) => total = total.map(|bytes| bytes + sizes.data_uncompressed_bytes),
                None => total = None,
            }
        }
        total
    } else {
        None
    };
    let skipping = if need.get(SKIPPING_INDICES) {
        let mut kinds = Vec::new();
        for index in def.skipping_indexes() {
            let name = index.kind.name();
            if !kinds.contains(&name) {
                kinds.push(name);
            }
        }
        kinds
    } else {
        Vec::new()
    };
    let own_files = def.storage.own_files && !temporary;
    let text_of =
        |write: &dyn Fn(&TableText) -> String| text.as_ref().map_or_else(String::new, write);
    let (dep_dbs, dep_tables) = if !temporary {
        dependent_mvs_for_table(ctx, database.name(), def)
    } else {
        (Vec::new(), Vec::new())
    };
    let mut row = Cells::new(need);
    row.put(|| string(database.name()))
        .put(|| string(&def.name))
        .put(|| Value::from_u128(if temporary { 0 } else { def.storage.table_id }))
        .put(|| string(&def.storage.engine))
        .put(|| flag(temporary))
        .put(|| {
            let path = own_files
                .then(|| {
                    database.tables_path(&coordinator_types::table_data_path(def.storage.table_id))
                })
                .flatten();
            strings(path.as_deref())
        })
        .put(|| string(&database.table_metadata_path(&def.name)))
        .put(|| uint(0))
        .put(|| int(0))
        .put(|| strings(dep_dbs.iter().map(String::as_str)))
        .put(|| strings(dep_tables.iter().map(String::as_str)))
        .put(|| string(&text_of(&|t| t.create_query(Layout::OneLine))))
        .put(|| match temporary {
            true => string(&def.storage.engine),
            false => string(&text_of(&|t| t.engine_full())),
        })
        .put(|| string(""))
        .put(empty_array)
        .put(|| {
            string(&if temporary {
                String::new()
            } else {
                text_of(&|t| t.partition_key())
            })
        })
        .put(|| {
            string(&if temporary {
                String::new()
            } else {
                text_of(&|t| t.sorting_key())
            })
        })
        .put(|| {
            string(&if temporary {
                String::new()
            } else {
                text_of(&|t| t.primary_key())
            })
        })
        .put(|| {
            string(&if temporary {
                String::new()
            } else {
                text_of(&|t| t.sample_key())
            })
        })
        .put(|| string(""))
        .put(|| strings(skipping.iter().copied()))
        .put(|| {
            let policy = def
                .storage
                .clause
                .as_ref()
                .and_then(|clause| {
                    clause.settings.iter().find_map(|setting| {
                        if setting.name == "storage_policy" {
                            Some(&setting.value)
                        } else {
                            None
                        }
                    })
                })
                .and_then(|value| match value {
                    Literal::Text(policy) => Some(policy.as_str()),
                    _ => None,
                })
                .unwrap_or("default");
            string(if own_files { policy } else { "" })
        })
        .put(|| nullable(totals.rows))
        .put(|| nullable(totals.bytes))
        .put(|| nullable(uncompressed))
        // As the engine counts them: `part_count` and `mark_count` over every part still on
        // disk, `active_part_count` over those a read sees.
        .put(|| nullable(parts.as_ref().map(|p| p.len() as u64)))
        .put(|| {
            nullable(
                parts
                    .as_ref()
                    .map(|p| p.iter().filter(|p| p.active).count() as u64),
            )
        })
        .put(|| nullable(parts.as_ref().map(|p| p.iter().map(|p| p.marks).sum())))
        .put(|| uint(on_read.data))
        .put(|| uint(on_read.columns))
        .put(|| uint(on_read.metadata))
        .put(|| uint(0))
        .put(|| Value::Null)
        .put(|| Value::Null)
        .put(|| string(""))
        .put(|| flag(!temporary && def.storage.own_files));
    defaults_after_has_own_data(&mut row);
    Ok(row.finish())
}

/**
 * The row of view `def` of `database`: engine `View`, its definition with its columns'
 * types (without them for a view whose query no longer compiles), and its query as
 * `view_query`.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for a corrupt stored definition, and the catalog's errors while the
 * tables of its query are looked up.
 */
fn view_row<'c>(
    ctx: &dyn SystemContext<'c>,
    database: Database<'c>,
    def: &'c ViewDef,
    need: &Need,
) -> Result<Row> {
    let mut row = Cells::new(need);
    row.put(|| string(database.name()))
        .put(|| string(&def.name))
        .put(|| Value::from_u128(if database.is_temporary() { 0 } else { def.uuid }))
        .put(|| string(VIEW_ENGINE))
        .put(|| flag(database.is_temporary()))
        .put(empty_array)
        .put(|| string(&database.table_metadata_path(&def.name)))
        .put(|| uint(0))
        .put(|| int(0))
        .put(empty_array)
        .put(empty_array)
        .try_put(|| {
            Ok(string(&create_query_of(
                ctx,
                &Object::View { database, def },
                Layout::OneLine,
            )?))
        })?
        .put(|| string(""))
        .try_put(|| {
            Ok(string(&view_as_select(def, &|table| {
                table_home(ctx.catalog(), table)
            })?))
        })?;
    no_storage(&mut row);
    row.put(|| string("")).put(|| flag(false));
    defaults_after_has_own_data(&mut row);
    Ok(row.finish())
}

/** Collect `(dependent_databases, dependent_tables)` of MVs that depend on `table`. */
fn dependent_mvs_for_table(
    ctx: &dyn SystemContext<'_>,
    table_db: &str,
    table: &TableDef,
) -> (Vec<String>, Vec<String>) {
    let mut deps: Vec<(String, String)> = Vec::new();
    let Ok(mvs) = ctx.catalog().materialized_views() else {
        return (Vec::new(), Vec::new());
    };
    for mv in mvs {
        let triggered = mv.incremental_source_uuid() == Some(table.storage.table_id);
        let referenced = mv
            .dependencies
            .iter()
            .any(|(d, t)| d.eq_ignore_ascii_case(table_db) && t.eq_ignore_ascii_case(&table.name));
        if triggered || referenced {
            let mv_db = ctx
                .catalog()
                .database_name(mv.db)
                .unwrap_or("default")
                .to_string();
            deps.push((mv_db, mv.name.clone()));
        }
    }
    deps.sort();
    deps.dedup();
    let dbs = deps.iter().map(|(d, _)| d.clone()).collect();
    let tables = deps.iter().map(|(_, t)| t.clone()).collect();
    (dbs, tables)
}

/**
 * The row of materialized view `def` of `database`: engine `MaterializedView`,
 * `destination_database`, `destination_table`, `definer_name`, downstream `dependent_*`,
 * and live row/byte totals when backed by an owned inner table.
 */
fn materialized_view_row<'c>(
    ctx: &dyn SystemContext<'c>,
    database: Database<'c>,
    def: &'c MaterializedViewDef,
    need: &Need,
) -> Result<Row> {
    let dest_db = ctx
        .catalog()
        .database_name(def.target_db)
        .unwrap_or(database.name())
        .to_string();
    let dest_table = def.target_table.clone();
    let mut dep_dbs: Vec<String> = Vec::new();
    let mut dep_tables: Vec<String> = Vec::new();
    if let Ok(mvs) = ctx.catalog().materialized_views() {
        let mut deps: Vec<(String, String)> = mvs
            .into_iter()
            .filter(|other| {
                other.uuid != def.uuid
                    && (other.incremental_source_uuid() == Some(def.target_table_uuid)
                        || other.dependencies.iter().any(|(d, t)| {
                            d.eq_ignore_ascii_case(database.name())
                                && t.eq_ignore_ascii_case(&def.name)
                        }))
            })
            .map(|other| {
                (
                    ctx.catalog()
                        .database_name(other.db)
                        .unwrap_or("default")
                        .to_string(),
                    other.name.clone(),
                )
            })
            .collect();
        deps.sort();
        deps.dedup();
        for (d, t) in deps {
            dep_dbs.push(d);
            dep_tables.push(t);
        }
    }
    let inner_table = if def.owns_inner_table {
        ctx.catalog().table_by_uuid(def.target_table_uuid)
    } else {
        None
    };
    let totals = if let Some(inner) = inner_table
        && need.any(TOTALS)
    {
        ctx.totals(def.target_db, inner)?
    } else {
        Totals::default()
    };
    let mut row = Cells::new(need);
    row.put(|| string(database.name()))
        .put(|| string(&def.name))
        .put(|| Value::from_u128(def.uuid))
        .put(|| string(MATERIALIZED_VIEW_ENGINE))
        .put(|| flag(false))
        .put(empty_array)
        .put(|| string(&database.table_metadata_path(&def.name)))
        .put(|| uint(0))
        .put(|| int(0))
        .put(|| strings(dep_dbs.iter().map(String::as_str)))
        .put(|| strings(dep_tables.iter().map(String::as_str)))
        .try_put(|| {
            Ok(string(&create_query_of(
                ctx,
                &Object::MaterializedView { database, def },
                Layout::OneLine,
            )?))
        })?
        .put(|| string(MATERIALIZED_VIEW_ENGINE))
        .try_put(|| {
            Ok(string(&mv_as_select(def, &|table| {
                table_home(ctx.catalog(), table)
            })?))
        })?;
    if inner_table.is_some() {
        // view_parameters..storage_policy (empty), then totals from owned inner table.
        row.put(empty_array);
        for _ in 0..5 {
            row.put(|| string(""));
        }
        row.put(empty_array).put(|| string(""));
        row.put(|| nullable(totals.rows))
            .put(|| nullable(totals.bytes))
            .put(|| Value::Null)
            .put(|| Value::Null)
            .put(|| Value::Null)
            .put(|| Value::Null);
        for _ in 0..4 {
            row.put(|| uint(0));
        }
        row.put(|| Value::Null).put(|| Value::Null);
    } else {
        no_storage(&mut row);
    }
    row.put(|| string(""))
        .put(|| flag(def.owns_inner_table))
        .put(empty_array)
        .put(empty_array)
        .put(empty_array)
        .put(empty_array)
        .put(|| string(&dest_db))
        .put(|| string(&dest_table))
        .put(|| string(&def.definer));
    Ok(row.finish())
}

/**
 * The `CREATE` statement of `object`: `SHOW CREATE` prints it
 * multi-line, `system.table_catalog.create_statement` on one line.
 *
 * A table's is qualified with its database and shows the settings its engine records
 * (`SETTINGS index_step = 8192`); a temporary table's is unqualified and shows
 * neither. A view's lists its columns with their types, without them
 * when its query no longer compiles. A system table's lists its `ALIAS` columns and its
 * comment. A database's is `CREATE DATABASE <name> ENGINE = Atomic`.
 *
 * # Errors
 *
 * The errors of [`SystemContext::recorded_settings`] for a table, those of
 * [`SystemContext::view_columns`] for a view outside the SQL category (a view's own SQL
 * error only drops its column types), and `FORMAT_ERROR` for a corrupt stored definition.
 *
 * # Examples
 *
 * ```ignore
 * let text = create_query_of(&ctx, &Object::SystemTable(lookup("data_parts").unwrap()), Layout::MultiLine)?;
 * assert!(text.starts_with("CREATE TABLE system.data_parts\n(\n    `partition_value` String"));
 * ```
 */
pub fn create_query_of<'c>(
    ctx: &dyn SystemContext<'c>,
    object: &Object<'c>,
    layout: Layout,
) -> Result<String> {
    match object {
        Object::Table { database, def } => {
            Ok(table_text(ctx, *database, def)?.create_query(layout))
        }
        Object::View { database, def } => {
            let name = (!database.is_temporary()).then(|| database.name());
            let db = database.db().unwrap_or(DatabaseId::DEFAULT);
            let home = |table: &str| table_home(ctx.catalog(), table);
            view_create_query(
                name,
                def,
                typed_view_columns(ctx, db, def)?.as_deref(),
                &home,
                layout,
            )
        }
        Object::MaterializedView { database, def } => {
            let home = |table: &str| table_home(ctx.catalog(), table);
            let typed: Option<Vec<TypedColumn>> = if def.owns_inner_table {
                ctx.catalog()
                    .table_by_uuid(def.target_table_uuid)
                    .map(|target| {
                        target
                            .columns
                            .iter()
                            .map(|c| TypedColumn {
                                name: c.name.clone(),
                                type_name: c.data_type.to_string(),
                            })
                            .collect()
                    })
            } else {
                None
            };
            mv_create_query(Some(database.name()), def, typed.as_deref(), &home, layout)
        }
        Object::MvRefresh(_) => Err(Error::internal(
            "materialized view refresh metadata has no CREATE TABLE statement",
        )),
        Object::SystemTable(id) => Ok(create_query(id.table(), layout)),
        Object::Format(_) => Err(Error::internal(
            "format metadata has no CREATE TABLE statement",
        )),
        Object::AsyncInsert(_) => Err(Error::internal(
            "async insert metadata has no CREATE TABLE statement",
        )),
        Object::Connection(_) => Err(Error::internal(
            "connection metadata has no CREATE TABLE statement",
        )),
        Object::Node(_) => Err(Error::internal(
            "node metadata has no CREATE TABLE statement",
        )),
        Object::Metastore(_) => Err(Error::internal(
            "metastore metadata has no CREATE TABLE statement",
        )),
        Object::Replication(_) => Err(Error::internal(
            "replication metadata has no CREATE TABLE statement",
        )),
        Object::Disk(_) | Object::StorageCache(_) | Object::StorageConnection(_) => Err(
            Error::internal("disk metadata has no CREATE TABLE statement"),
        ),
        Object::Error(_) => Err(Error::internal(
            "error metadata has no CREATE TABLE statement",
        )),
        Object::Process(_) => Err(Error::internal(
            "process metadata has no CREATE TABLE statement",
        )),
        Object::Transaction(_) => Err(Error::internal(
            "transaction metadata has no CREATE TABLE statement",
        )),
        Object::Backup(_) => Err(Error::internal(
            "backup metadata has no CREATE TABLE statement",
        )),
        Object::User(_)
        | Object::Role(_)
        | Object::RoleGrant(_)
        | Object::Grant(_)
        | Object::RowPolicy(_)
        | Object::SettingsProfile(_)
        | Object::Quota(_)
        | Object::QuotaUsage(_) => Err(Error::internal(
            "access-control metadata has no CREATE TABLE statement",
        )),
        Object::DistributedTransaction(_) => Err(Error::internal(
            "distributed transaction metadata has no CREATE TABLE statement",
        )),
        Object::Sequence(seq) => Ok(seq.create_statement.clone()),
        Object::Trigger(trig) => Ok(trig.create_statement.clone()),
        Object::Procedure(proc_row) => Ok(proc_row.create_statement.clone()),
        Object::Function(_) => Err(Error::internal(
            "function metadata has no CREATE TABLE statement",
        )),
        Object::UserFunction(function) => Ok(function.sql.clone()),
        Object::Database(database) => {
            let name = quote_identifier(database.name());
            Ok(match layout {
                Layout::OneLine => format!("CREATE DATABASE {name} ENGINE = {}", databases::ENGINE),
                Layout::MultiLine => {
                    format!("CREATE DATABASE {name}\nENGINE = {}", databases::ENGINE)
                }
            })
        }
    }
}

/**
 * The definition of table `def` of `database`: qualified with the database and with the
 * settings its engine records, unless it is temporary.
 *
 * # Errors
 *
 * The errors of [`SystemContext::recorded_settings`], and `FORMAT_ERROR` for a corrupt
 * stored `DEFAULT`.
 */
fn table_text(
    ctx: &dyn SystemContext<'_>,
    database: Database<'_>,
    def: &TableDef,
) -> Result<TableText> {
    if database.is_temporary() {
        return TableText::new(None, def, &[]);
    }
    let recorded = ctx.recorded_settings(database.db().unwrap_or(DatabaseId::DEFAULT), def)?;
    TableText::new(Some(database.name()), def, &recorded)
}

/**
 * The typed columns of view `def` for its definition; `None` when its query no longer
 * compiles, so the definition still shows without them.
 *
 * # Errors
 *
 * The errors of [`objects::view_columns_if_compiled`] other than the view's own SQL errors.
 */
fn typed_view_columns(
    ctx: &dyn SystemContext<'_>,
    db: DatabaseId,
    def: &ViewDef,
) -> Result<Option<Vec<TypedColumn>>> {
    let Some(columns) = objects::view_columns_if_compiled(ctx, db, def)? else {
        return Ok(None);
    };
    Ok(Some(
        columns
            .into_iter()
            .map(|(name, ty)| TypedColumn {
                name,
                type_name: ty.to_string(),
            })
            .collect(),
    ))
}

/** The row of system table `id`: its definition, its engine as `engine_clause`, its comment. */
fn system_table_row(id: SystemTableId, need: &Need) -> Row {
    let table = id.table();
    let mut row = Cells::new(need);
    row.put(|| string(crate::registry::DATABASE))
        .put(|| string(table.name()))
        .put(nil_uuid)
        .put(|| string(table.engine()))
        .put(|| flag(false))
        .put(empty_array)
        .put(|| string(""))
        .put(|| uint(0))
        .put(|| int(0))
        .put(empty_array)
        .put(empty_array)
        .put(|| string(&create_query(table, Layout::OneLine)))
        .put(|| string(table.engine()))
        .put(|| string(""));
    no_storage(&mut row);
    row.put(|| string(table.comment())).put(|| flag(false));
    defaults_after_has_own_data(&mut row);
    row.finish()
}

/**
 * The columns from `view_parameters` to `bytes_inserted_since_start` of an object that
 * keeps no rows (a view, a system table): keys, storage policy, and totals, all empty.
 */
fn no_storage(row: &mut Cells<'_>) {
    row.put(empty_array);
    for _ in 0..5 {
        row.put(|| string(""));
    }
    row.put(empty_array).put(|| string(""));
    for _ in 0..6 {
        row.put(|| Value::Null);
    }
    for _ in 0..4 {
        row.put(|| uint(0));
    }
    row.put(|| Value::Null).put(|| Value::Null);
}

/** The columns after `stores_data`, which hold their defaults for every object. */
fn defaults_after_has_own_data(row: &mut Cells<'_>) {
    row.put(empty_array)
        .put(empty_array)
        .put(empty_array)
        .put(empty_array)
        .put(|| string(""))
        .put(|| string(""))
        .put(|| string(""));
}
