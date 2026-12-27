/*!
 * `system.column_catalog`: one row per column of every table and view, in the order of
 * `system.table_catalog`, then by position.
 *
 * The size columns sum the column's files over the table's active parts, read only when
 * a query reads them. `serialization_preference` is `Default` for each stored column of a
 * table kept in parts (every column there is written whole, never sparse) and `NULL`
 * elsewhere. A column of a system table has the engine's comment.
 * Columns without meaning here hold the engine's default: `column_comment` of a table's
 * column (columns take no comment), the partition key, `codec_name` (no per-column codec),
 * and `statistic_types` (none are kept). `used_in_sample_key` reflects `SAMPLE BY`.
 */

use coordinator_catalog::{TableDef, ViewDef, column_default};
use coordinator_types::{DataType, DatabaseId, Result, Row};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::{self, Database, Include, Object};
use crate::registry::SystemTableId;
use crate::table::{Cells, Need, SystemTable};
use crate::type_facts::TypeFacts;
use crate::values::{flag, nullable, nullable_string, string, uint};

/** The columns of `system.column_catalog`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("database_name", "String", "Database name."),
    SystemColumn::new("table_name", "String", "Table name."),
    SystemColumn::new("column_name", "String", "Column name."),
    SystemColumn::new("data_type", "String", "Column type."),
    SystemColumn::new(
        "ordinal",
        "UInt64",
        "Ordinal position of a column in a table starting with 1.",
    ),
    SystemColumn::new(
        "default_clause_kind",
        "String",
        "Expression type (DEFAULT, REALIZED, ALIAS) for the default value, or an empty string if it is not defined.",
    ),
    SystemColumn::new(
        "default_sql",
        "String",
        "Expression for the default value, or an empty string if it is not defined.",
    ),
    SystemColumn::new(
        "compressed_bytes",
        "UInt64",
        "The size of compressed data, in bytes.",
    ),
    SystemColumn::new(
        "uncompressed_bytes",
        "UInt64",
        "The size of decompressed data, in bytes.",
    ),
    SystemColumn::new("mark_file_bytes", "UInt64", "The size of marks, in bytes."),
    SystemColumn::new(
        "column_comment",
        "String",
        "Comment on the column, or an empty string if it is not defined.",
    ),
    SystemColumn::new(
        "used_in_partition_key",
        "UInt8",
        "Flag that indicates whether the column is in the partition expression.",
    ),
    SystemColumn::new(
        "used_in_sort_key",
        "UInt8",
        "Flag that indicates whether the column is in the sorting key expression.",
    ),
    SystemColumn::new(
        "used_in_primary_key",
        "UInt8",
        "Flag that indicates whether the column is in the primary key expression.",
    ),
    SystemColumn::new(
        "used_in_sample_key",
        "UInt8",
        "Flag that indicates whether the column is in the sampling key expression.",
    ),
    SystemColumn::new("codec_name", "String", "Compression codec name."),
    SystemColumn::new(
        "expiry_expression",
        "String",
        "Expression after which values of this column expire, or an empty string without TTL.",
    ),
    SystemColumn::new(
        "fixed_string_bytes",
        "Nullable(UInt64)",
        "Byte length for FixedString columns; NULL for other data types.",
    ),
    SystemColumn::new(
        "precision_digits",
        "Nullable(UInt64)",
        "Bit width for integer types or precision for Decimal types; NULL for other data types.",
    ),
    SystemColumn::new(
        "precision_base",
        "Nullable(UInt64)",
        "Numeric precision radix: 2 for integer types, 10 for Decimal types, and NULL for other data types.",
    ),
    SystemColumn::new(
        "decimal_scale",
        "Nullable(UInt64)",
        "Scale for Decimal types; NULL for other data types.",
    ),
    SystemColumn::new(
        "fractional_second_digits",
        "Nullable(UInt64)",
        "Decimal precision of DateTime64 data type. For other data types, the NULL value is returned.",
    ),
    SystemColumn::new(
        "serialization_preference",
        "Nullable(String)",
        "A hint for column to choose serialization on inserts according to statistics.",
    ),
    SystemColumn::new(
        "statistic_types",
        "String",
        "The types of statistics created in this columns.",
    ),
    SystemColumn::new(
        "collation",
        "String",
        "Declared ICU collation locale for this column, or empty string for binary byte order.",
    ),
    SystemColumn::alias("field_name", "String", "column_name"),
];

/** The columns the rows are narrowed by. */
const DATABASE: usize = column_position(COLUMNS, "database_name");
const TABLE: usize = column_position(COLUMNS, "table_name");

/** The columns summed from the parts' file sizes. */
const SIZES: &[usize] = &[
    column_position(COLUMNS, "compressed_bytes"),
    column_position(COLUMNS, "uncompressed_bytes"),
    column_position(COLUMNS, "mark_file_bytes"),
];

/** The column that needs to know whether the table is kept in parts. */
const SERIALIZATION_HINT: usize = column_position(COLUMNS, "serialization_preference");

/** The columns written from a column's default. */
const DEFAULTS: &[usize] = &[
    column_position(COLUMNS, "default_clause_kind"),
    column_position(COLUMNS, "default_sql"),
];

/** The type facts columns. */
const FACTS: &[usize] = &[
    column_position(COLUMNS, "fixed_string_bytes"),
    column_position(COLUMNS, "precision_digits"),
    column_position(COLUMNS, "precision_base"),
    column_position(COLUMNS, "decimal_scale"),
    column_position(COLUMNS, "fractional_second_digits"),
];

/** The serialization every stored column of a table kept in parts has. */
const DEFAULT_SERIALIZATION: &str = "Default";

/** `system.column_catalog`. */
pub(crate) struct Columns;

impl SystemTable for Columns {
    fn name(&self) -> &'static str {
        "column_catalog"
    }

    fn engine(&self) -> &'static str {
        "SystemColumns"
    }

    fn comment(&self) -> &'static str {
        "Lists all columns from all tables of the current server."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[DATABASE, TABLE]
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
            TABLE,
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
        match object {
            Object::Table { database, def } => table_rows(
                ctx,
                database.name(),
                &def.name,
                database.db().unwrap_or(DatabaseId::DEFAULT),
                def,
                need,
                out,
            ),
            Object::View { database, def } => view_rows(ctx, *database, def, need, out),
            Object::MaterializedView { database, def } => {
                if let Some(target) = ctx.catalog().table_by_uuid(def.target_table_uuid) {
                    table_rows(
                        ctx,
                        database.name(),
                        &def.name,
                        def.target_db,
                        target,
                        need,
                        out,
                    )
                } else {
                    Ok(())
                }
            }
            Object::SystemTable(id) => {
                system_table_rows(*id, need, out);
                Ok(())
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
            | Object::UserFunction(_) => Ok(()),
        }
    }
}

/** What is known of one column beyond its name and type. */
#[derive(Default)]
struct ColumnFacts {
    /** `default_clause_kind` and `default_sql`; empty for none. */
    default: (&'static str, String),
    /** `column_comment`; empty for none. */
    comment: &'static str,
    /** The compressed, uncompressed, and mark bytes over the active parts. */
    sizes: (u64, u64, u64),
    /** Whether it is in the partition key, sorting key, primary key, and sampling key. */
    keys: (bool, bool, bool, bool),
    /** `serialization_preference`. */
    serialization: Option<&'static str>,
    /** The column expiration expression. */
    ttl: String,
    /** Declared column collation locale; empty for binary ordering. */
    collation: String,
}

/**
 * The rows of the columns of table `def` of `database`.
 *
 * # Errors
 *
 * The errors of reading the table's parts and their sizes when a size column is read,
 * and `FORMAT_ERROR` for a corrupt stored `DEFAULT`.
 */
fn table_rows(
    ctx: &dyn SystemContext<'_>,
    display_database: &str,
    display_table: &str,
    storage_db: DatabaseId,
    def: &TableDef,
    need: &Need,
    out: &mut Vec<Row>,
) -> Result<()> {
    let parts = if need.any(SIZES) || need.get(SERIALIZATION_HINT) {
        ctx.parts(storage_db, def)?
    } else {
        None
    };
    let mut sizes = vec![(0u64, 0u64, 0u64); def.columns.len()];
    if need.any(SIZES) {
        for part in parts.iter().flatten().filter(|p| p.active) {
            let Some(part_sizes) = ctx.part_sizes(storage_db, def, &part.name)? else {
                continue;
            };
            for (position, data, uncompressed, marks) in part_sizes.columns {
                if let Some(total) = sizes.get_mut(position) {
                    total.0 += data;
                    total.1 += uncompressed;
                    total.2 += marks;
                }
            }
        }
    }
    let partition_columns = def
        .storage
        .partition_key
        .as_ref()
        .map_or(&[][..], |part| part.columns.as_slice());
    let (sorting, primary_len) = match &def.storage.sorting_key {
        Some(key) => (key.columns.as_slice(), key.primary_len),
        None => (&[][..], 0),
    };
    let sample_columns = def
        .storage
        .sample_key
        .as_ref()
        .map_or(&[][..], |sample| sample.columns.as_slice());
    for (i, column) in def.columns.iter().enumerate() {
        let default = match need.any(DEFAULTS) {
            true => column_default(column)?.unwrap_or_default(),
            false => Default::default(),
        };
        let key_index = sorting.iter().position(|&p| p == i);
        let facts = ColumnFacts {
            default,
            sizes: sizes[i],
            keys: (
                partition_columns.contains(&i),
                key_index.is_some(),
                key_index.is_some_and(|k| k < primary_len),
                sample_columns.contains(&i),
            ),
            serialization: (parts.is_some() && !column.is_virtual_generated())
                .then_some(DEFAULT_SERIALIZATION),
            comment: "",
            ttl: column
                .ttl
                .as_ref()
                .map(coordinator_sql::format_expr)
                .unwrap_or_default(),
            collation: column.collation.clone().unwrap_or_default(),
        };
        out.push(column_row(
            display_database,
            display_table,
            &column.name,
            &column.data_type,
            i,
            &facts,
            need,
        ));
    }
    Ok(())
}

/**
 * The rows of the columns of view `def`, as a query of it returns them; none for a view
 * whose query no longer compiles (a table it reads was dropped).
 *
 * # Errors
 *
 * The errors of [`objects::view_columns_if_compiled`] other than the view's own SQL errors.
 */
fn view_rows(
    ctx: &dyn SystemContext<'_>,
    database: Database<'_>,
    def: &ViewDef,
    need: &Need,
    out: &mut Vec<Row>,
) -> Result<()> {
    let db = database.db().unwrap_or(DatabaseId::DEFAULT);
    let Some(columns) = objects::view_columns_if_compiled(ctx, db, def)? else {
        return Ok(());
    };
    for (i, (name, ty)) in columns.iter().enumerate() {
        out.push(column_row(
            database.name(),
            &def.name,
            name,
            ty,
            i,
            &ColumnFacts::default(),
            need,
        ));
    }
    Ok(())
}

/** The rows of the columns of system table `id`, its `ALIAS` columns with their target. */
fn system_table_rows(id: SystemTableId, need: &Need, out: &mut Vec<Row>) {
    let table = id.table();
    for (i, column) in table.columns().iter().enumerate() {
        let facts = ColumnFacts {
            default: column
                .alias_of
                .map(|target| {
                    let expression = match column.alias_kind {
                        crate::SystemAliasKind::Column => target.to_owned(),
                        crate::SystemAliasKind::MapKeys => format!("map_keys({target})"),
                        crate::SystemAliasKind::MapValues => format!("map_values({target})"),
                    };
                    ("ALIAS", expression)
                })
                .unwrap_or_default(),
            comment: column.comment,
            ..ColumnFacts::default()
        };
        out.push(column_row(
            crate::registry::DATABASE,
            table.name(),
            column.name,
            &column.data_type(),
            i,
            &facts,
            need,
        ));
    }
}

/** The row of column `name` of type `ty` at `position` (from 0) of table `table` of `database`. */
fn column_row(
    database: &str,
    table: &str,
    name: &str,
    ty: &DataType,
    position: usize,
    facts: &ColumnFacts,
    need: &Need,
) -> Row {
    let type_facts = if need.any(FACTS) {
        TypeFacts::of(ty)
    } else {
        TypeFacts::default()
    };
    let mut row = Cells::new(need);
    row.put(|| string(database))
        .put(|| string(table))
        .put(|| string(name))
        .put(|| string(&ty.to_string()))
        .put(|| uint(position as u64 + 1))
        .put(|| string(facts.default.0))
        .put(|| string(&facts.default.1))
        .put(|| uint(facts.sizes.0))
        .put(|| uint(facts.sizes.1))
        .put(|| uint(facts.sizes.2))
        .put(|| string(facts.comment))
        .put(|| flag(facts.keys.0))
        .put(|| flag(facts.keys.1))
        .put(|| flag(facts.keys.2))
        .put(|| flag(facts.keys.3))
        .put(|| string(""))
        .put(|| string(&facts.ttl))
        .put(|| nullable(type_facts.character_octet_length))
        .put(|| nullable(type_facts.numeric_precision))
        .put(|| nullable(type_facts.numeric_precision_radix))
        .put(|| nullable(type_facts.numeric_scale))
        .put(|| nullable(type_facts.datetime_precision))
        .put(|| nullable_string(facts.serialization))
        .put(|| string(""))
        .put(|| string(&facts.collation));
    row.finish()
}
