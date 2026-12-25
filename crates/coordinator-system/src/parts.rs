/*!
 * `system.data_parts`: one row per part, active or waiting to be removed, of every table whose
 * engine keeps its rows in parts, ordered by database, table, then
 * block order.
 * Temporary tables are listed as `system.table_catalog` lists them, in the database `''` under
 * their own names, with an empty `part_directory`.
 *
 * The part sizes (`file_count`, `compressed_bytes`, `primary_key_file_bytes`, `mark_file_bytes`)
 * are read from the part's metadata only when a query reads them. A part has no
 * partition (`tuple()`, partition id `all`), keeps every column in files of its own
 * (`Wide`), and records its codec and disk. `mark_count` is the number of granules: a part has no
 * final mark. The transaction columns use the nontransactional defaults. Columns
 * without recorded values return defaults: `uuid`, the date and time bounds, the in-memory sizes, the
 * hashes, and projections. TTL ranges come from part metadata.
 */

use coordinator_catalog::TableDef;
use coordinator_types::{DatabaseId, Result, Row, Value};

use crate::column::{SystemColumn, column_position};
use crate::context::{PartSizes, SystemContext, SystemPart, SystemTtlRangeInfo};
use crate::filter::SystemFilter;
use crate::objects::{self, Database, Include, Object};
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, int, nil_uuid, string, transaction_id, uint};

/** The columns of `system.data_parts`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "partition_value",
        "String",
        "Partition identifier (string representation derived from the table partition key expression).",
    ),
    SystemColumn::new(
        "data_part_name",
        "String",
        "Name of an immutable data part: all_<minimum_block_number>_<maximum_block_number>_<level>[_<mutation>]. The all prefix identifies the single partition. Block numbers bound the source inserts. Level is zero for a new part and increases after a merge. The optional mutation suffix records the last applied mutation version.",
    ),
    SystemColumn::new("uuid", "UUID", "The UUID of data part."),
    SystemColumn::new(
        "column_layout",
        "String",
        "The data part storing format. Possible values: `Wide` — each column is stored in a separate file, `Compact` — all columns are stored in one file. Data storing format is controlled by the `min_bytes_for_wide_part` and `min_rows_for_wide_part` settings of the MergeTree table.",
    ),
    SystemColumn::new(
        "file_layout",
        "String",
        "The type of `DataPartStorage`. Possible values: `Packed` - most part files are stored in a single archive (projections and a few service files such as `txn_version.txt` are written separately), `Full` - each file is stored separately.",
    ),
    SystemColumn::new(
        "is_active",
        "UInt8",
        "Flag that indicates whether the data part is active. If a data part is active, it's used in a table. Otherwise, it's about to be deleted. Inactive data parts appear after merging and mutating operations.",
    ),
    SystemColumn::new(
        "mark_count",
        "UInt64",
        "The number of marks. To get the approximate number of rows in a data part, multiply marks by the index granularity (usually 8192) (this hint does not work for adaptive granularity).",
    ),
    SystemColumn::new("row_count", "UInt64", "The number of rows."),
    SystemColumn::new(
        "file_count",
        "UInt64",
        "The number of files in the data part.",
    ),
    SystemColumn::new(
        "storage_bytes",
        "UInt64",
        "Total size of all the data part files in bytes.",
    ),
    SystemColumn::new(
        "compressed_bytes",
        "UInt64",
        "Total size of compressed data in the data part. All the auxiliary files (for example, files with marks) are not included.",
    ),
    SystemColumn::new(
        "uncompressed_bytes",
        "UInt64",
        "Total size of uncompressed data in the data part. All the auxiliary files (for example, files with marks) are not included.",
    ),
    SystemColumn::new(
        "primary_key_file_bytes",
        "UInt64",
        "The amount of memory (in bytes) used by primary key values in the primary.idx/cidx file on disk.",
    ),
    SystemColumn::new(
        "mark_file_bytes",
        "UInt64",
        "The size of the file with marks.",
    ),
    SystemColumn::new(
        "skipping_index_compressed_bytes",
        "UInt64",
        "Compressed bytes of data skipping index blocks in this part.",
    ),
    SystemColumn::new(
        "skipping_index_uncompressed_bytes",
        "UInt64",
        "Uncompressed bytes of data skipping index blocks in this part.",
    ),
    SystemColumn::new(
        "skipping_index_mark_bytes",
        "UInt64",
        "Bytes of marks locating data skipping index blocks in this part.",
    ),
    SystemColumn::new(
        "modified_at",
        "DateTime",
        "The time the directory with the data part was modified. This usually corresponds to the time of data part creation.",
    ),
    SystemColumn::new(
        "deactivated_at",
        "DateTime",
        "The time when the data part became inactive.",
    ),
    SystemColumn::new(
        "reference_count",
        "UInt32",
        "The number of places where the data part is used. A value greater than 2 indicates that the data part is used in queries or merges.",
    ),
    SystemColumn::new(
        "min_key_date",
        "Date",
        "The minimum value of the date key in the data part.",
    ),
    SystemColumn::new(
        "max_key_date",
        "Date",
        "The maximum value of the date key in the data part.",
    ),
    SystemColumn::new(
        "min_key_timestamp",
        "DateTime",
        "The minimum value of the date and time key in the data part.",
    ),
    SystemColumn::new(
        "max_key_timestamp",
        "DateTime",
        "The maximum value of the date and time key in the data part.",
    ),
    SystemColumn::new("partition_id", "String", "ID of the partition."),
    SystemColumn::new(
        "min_source_block",
        "Int64",
        "The minimum number of data parts that make up the current part after merging.",
    ),
    SystemColumn::new(
        "max_source_block",
        "Int64",
        "The maximum number of data parts that make up the current part after merging.",
    ),
    SystemColumn::new(
        "merge_depth",
        "UInt32",
        "Depth of the merge tree. Zero means that the current part was created by insert rather than by merging other parts.",
    ),
    SystemColumn::new(
        "mutation_version",
        "UInt64",
        "Number that is used to determine which mutations should be applied to the data part (mutations with a version higher than mutation_version).",
    ),
    SystemColumn::new(
        "primary_key_memory_bytes",
        "UInt64",
        "The amount of memory (in bytes) used by primary key values. Will be 0 when `primary_key_lazy_load` is enabled and the key is not loaded. When non-zero the bytes live in the part itself and are accounted within `jemalloc.mergetree_arena.active_bytes`. They are NEVER counted in `PrimaryIndexCacheBytes` — those are mutually exclusive per part: an index lives either in the part (this metric) or in the shared `PrimaryIndexCache` (the other), depending on `primary_key_lazy_load` and `use_primary_key_cache`.",
    ),
    SystemColumn::new(
        "primary_key_reserved_bytes",
        "UInt64",
        "The amount of memory (in bytes) reserved for primary key values. Will be 0 when `primary_key_lazy_load` is enabled and the key is not loaded. When non-zero, included in `jemalloc.mergetree_arena.active_bytes`. See the note on `primary_key_memory_bytes` for the relationship with `PrimaryIndexCacheBytes`.",
    ),
    SystemColumn::new(
        "granularity_memory_bytes",
        "UInt64",
        "The amount of memory (in bytes) used by index granularity values (will be 0 in case of primary_key_lazy_load=1 and use_primary_key_cache=1). When non-zero the bytes are part-owned and accounted within `jemalloc.mergetree_arena.active_bytes`.",
    ),
    SystemColumn::new(
        "granularity_reserved_bytes",
        "UInt64",
        "The amount of memory (in bytes) reserved for index granularity values (will be 0 in case of primary_key_lazy_load=1 and use_primary_key_cache=1). When non-zero, included in `jemalloc.mergetree_arena.active_bytes`.",
    ),
    SystemColumn::new(
        "has_frozen_copy",
        "UInt8",
        "Flag that shows that a partition data backup exists. 1, the backup exists. 0, the backup does not exist. For more details, see FREEZE PARTITION.",
    ),
    SystemColumn::new("database_name", "String", "Name of the database."),
    SystemColumn::new("table_name", "String", "Name of the table."),
    SystemColumn::new(
        "engine_name",
        "String",
        "Name of the table engine without parameters.",
    ),
    SystemColumn::new(
        "storage_disk",
        "String",
        "Name of a disk that stores the data part.",
    ),
    SystemColumn::new(
        "part_directory",
        "String",
        "Absolute path to the folder with data part files.",
    ),
    SystemColumn::new(
        "stored_files_hash",
        "String",
        "sipHash128 of compressed files.",
    ),
    SystemColumn::new(
        "uncompressed_files_hash",
        "String",
        "sipHash128 of uncompressed files (files with marks, index file etc.).",
    ),
    SystemColumn::new(
        "decompressed_content_hash",
        "String",
        "sipHash128 of data in the compressed files as if they were uncompressed.",
    ),
    SystemColumn::new(
        "earliest_delete_at",
        "DateTime",
        "The minimum value of the date and time key for TTL DELETE rule.",
    ),
    SystemColumn::new(
        "latest_delete_at",
        "DateTime",
        "The maximum value of the date and time key for TTL DELETE rule.",
    ),
    SystemColumn::new(
        "move_ttl_expressions",
        "Array(String)",
        "Array of expressions. Each expression defines a TTL MOVE rule.",
    ),
    SystemColumn::new(
        "move_ttl_earliest_times",
        "Array(DateTime)",
        "Array of date and time values. Each element describes the minimum key value for a TTL MOVE rule.",
    ),
    SystemColumn::new(
        "move_ttl_latest_times",
        "Array(DateTime)",
        "Array of date and time values. Each element describes the maximum key value for a TTL MOVE rule.",
    ),
    SystemColumn::new(
        "default_codec",
        "String",
        "The name of the codec used to compress this data part when a column has no explicit codec or uses `CODEC(Default)`. With `enable_adaptive_codec_selection`, individual blocks of such columns may use other codecs; see [`mergeTreeCodecBlockCounts`](/reference/functions/table-functions/mergeTreeCodecBlockCounts).",
    ),
    SystemColumn::new(
        "recompression_ttl_expressions",
        "Array(String)",
        "The TTL expression.",
    ),
    SystemColumn::new(
        "recompression_ttl_earliest_times",
        "Array(DateTime)",
        "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL.",
    ),
    SystemColumn::new(
        "recompression_ttl_latest_times",
        "Array(DateTime)",
        "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL.",
    ),
    SystemColumn::new(
        "group_by_ttl_expressions",
        "Array(String)",
        "The TTL expression.",
    ),
    SystemColumn::new(
        "group_by_ttl_earliest_times",
        "Array(DateTime)",
        "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL.",
    ),
    SystemColumn::new(
        "group_by_ttl_latest_times",
        "Array(DateTime)",
        "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL.",
    ),
    SystemColumn::new(
        "conditional_delete_ttl_expressions",
        "Array(String)",
        "The TTL expression.",
    ),
    SystemColumn::new(
        "conditional_delete_ttl_earliest_times",
        "Array(DateTime)",
        "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL.",
    ),
    SystemColumn::new(
        "conditional_delete_ttl_latest_times",
        "Array(DateTime)",
        "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL.",
    ),
    SystemColumn::new(
        "projection_names",
        "Array(String)",
        "The list of projection names calculated for this part.",
    ),
    SystemColumn::new(
        "is_visible",
        "UInt8",
        "Flag which indicated whether this part is visible for SELECT queries.",
    ),
    SystemColumn::new(
        "creation_tid",
        "Tuple(UInt64, UInt64, UUID)",
        "ID of transaction that has created/is trying to create this object.",
    ),
    SystemColumn::new(
        "removal_tid_lock",
        "UInt64",
        "Hash of removal_tid, used to lock an object for removal.",
    ),
    SystemColumn::new(
        "removal_tid",
        "Tuple(UInt64, UInt64, UUID)",
        "ID of transaction that has removed/is trying to remove this object",
    ),
    SystemColumn::new(
        "creation_csn",
        "UInt64",
        "CSN of transaction that has created this object",
    ),
    SystemColumn::new(
        "removal_csn",
        "UInt64",
        "CSN of transaction that has removed this object",
    ),
    SystemColumn::new(
        "has_delete_mask",
        "UInt8",
        "The flag which indicated whether the part has lightweight delete mask.",
    ),
    SystemColumn::new(
        "last_removal_attempt_at",
        "DateTime",
        "The last time the server tried to delete this part.",
    ),
    SystemColumn::new(
        "cleanup_state",
        "String",
        "The current state of part removal process.",
    ),
    SystemColumn::alias("part_size_bytes", "UInt64", "storage_bytes"),
    SystemColumn::alias("mark_storage_bytes", "UInt64", "mark_file_bytes"),
    SystemColumn::alias("object_name", "String", "data_part_name"),
];

/** The columns the rows are narrowed by. */
const DATABASE: usize = column_position(COLUMNS, "database_name");
const TABLE: usize = column_position(COLUMNS, "table_name");

/** The columns read from a part's metadata. */
const SIZES: &[usize] = &[
    column_position(COLUMNS, "file_count"),
    column_position(COLUMNS, "compressed_bytes"),
    column_position(COLUMNS, "uncompressed_bytes"),
    column_position(COLUMNS, "primary_key_file_bytes"),
    column_position(COLUMNS, "mark_file_bytes"),
    column_position(COLUMNS, "skipping_index_compressed_bytes"),
    column_position(COLUMNS, "skipping_index_uncompressed_bytes"),
    column_position(COLUMNS, "skipping_index_mark_bytes"),
];

/** What the engine's `cleanup_state` says of a part its cleanup has not looked at. */
const REMOVAL_STATE: &str = "Cleanup thread hasn't seen this part yet";

/** `system.data_parts`. */
pub(crate) struct Parts;

impl SystemTable for Parts {
    fn name(&self) -> &'static str {
        "data_parts"
    }

    fn engine(&self) -> &'static str {
        "SystemParts"
    }

    fn comment(&self) -> &'static str {
        "Contains a list of currently existing (both active and inactive) parts of all *-MergeTree tables. \
         Each part is represented by a single row."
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
                views: false,
                system: false,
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
        let Object::Table { database, def } = object else {
            return Ok(());
        };
        let db = database.db().unwrap_or(DatabaseId::DEFAULT);
        let Some(parts) = ctx.parts(db, def)? else {
            return Ok(());
        };
        let read_metadata = need.any(SIZES)
            || (!def.projections().is_empty()
                && need.get(column_position(COLUMNS, "projection_names")));
        for part in &parts {
            let sizes = match read_metadata {
                true => ctx.part_sizes(db, def, &part.name)?.unwrap_or_default(),
                false => PartSizes::default(),
            };
            out.push(part_row(*database, def, part, &sizes, need));
        }
        Ok(())
    }
}

/** Convert a nanosecond bound to the `DateTime` (`u32` seconds) exposed by the system schema. */
fn ttl_seconds(instant: Option<i128>) -> u64 {
    instant
        .map(|instant| (instant / 1_000_000_000).clamp(0, i128::from(u32::MAX)) as u64)
        .unwrap_or(0)
}

/** Format lifecycle expressions as `Array(String)`. */
fn ttl_expressions(ranges: &[SystemTtlRangeInfo]) -> Value {
    Value::Array(
        ranges
            .iter()
            .map(|range| string(&range.expression))
            .collect::<Vec<_>>()
            .into(),
    )
}

/** Format one bound of lifecycle rules as `Array(DateTime)`. */
fn ttl_bounds(ranges: &[SystemTtlRangeInfo], maximum: bool) -> Value {
    Value::Array(
        ranges
            .iter()
            .map(|range| uint(ttl_seconds(if maximum { range.max } else { range.min })))
            .collect::<Vec<_>>()
            .into(),
    )
}

/** The row of `part` of table `def` of `database`, with its file `sizes` where read. */
fn part_row(
    database: Database<'_>,
    def: &TableDef,
    part: &SystemPart,
    sizes: &PartSizes,
    need: &Need,
) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&part.partition_value))
        .put(|| string(&part.name))
        .put(nil_uuid)
        .put(|| string("Wide"))
        .put(|| string("Full"))
        .put(|| flag(part.active))
        .put(|| uint(part.marks))
        .put(|| uint(part.rows))
        .put(|| uint(sizes.files))
        .put(|| uint(part.bytes_on_disk))
        .put(|| uint(sizes.data_compressed_bytes))
        .put(|| uint(sizes.data_uncompressed_bytes))
        .put(|| uint(sizes.primary_key_bytes))
        .put(|| uint(sizes.marks_bytes))
        .put(|| uint(sizes.skipping_index_bytes))
        .put(|| uint(sizes.skipping_index_uncompressed_bytes))
        .put(|| uint(sizes.skipping_index_mark_bytes))
        .put(|| uint(part.modification_time))
        .put(|| uint(part.remove_time))
        .put(|| uint(u64::from(part.reference_count)));
    for _ in 0..4 {
        row.put(|| uint(0));
    }
    row.put(|| string(&part.partition_id))
        .put(|| int(part.min_block_number))
        .put(|| int(part.max_block_number))
        .put(|| uint(u64::from(part.level)))
        .put(|| uint(part.data_version));
    for _ in 0..4 {
        row.put(|| uint(0));
    }
    row.put(|| flag(false))
        .put(|| string(database.name()))
        .put(|| string(&def.name))
        .put(|| string(&def.storage.engine))
        .put(|| string(&part.disk_name))
        .put(|| string(&part.path));
    for _ in 0..3 {
        row.put(|| string(""));
    }
    row.put(|| {
        uint(ttl_seconds(
            part.ttl.delete.as_ref().and_then(|rule| rule.min),
        ))
    })
    .put(|| {
        uint(ttl_seconds(
            part.ttl.delete.as_ref().and_then(|rule| rule.max),
        ))
    });
    row.put(|| ttl_expressions(&part.ttl.moves))
        .put(|| ttl_bounds(&part.ttl.moves, false))
        .put(|| ttl_bounds(&part.ttl.moves, true))
        .put(|| string(&part.compression_codec))
        .put(|| ttl_expressions(&part.ttl.recompression))
        .put(|| ttl_bounds(&part.ttl.recompression, false))
        .put(|| ttl_bounds(&part.ttl.recompression, true))
        .put(|| ttl_expressions(&part.ttl.group_by))
        .put(|| ttl_bounds(&part.ttl.group_by, false))
        .put(|| ttl_bounds(&part.ttl.group_by, true))
        .put(|| ttl_expressions(&part.ttl.rows_where))
        .put(|| ttl_bounds(&part.ttl.rows_where, false))
        .put(|| ttl_bounds(&part.ttl.rows_where, true))
        .put(|| {
            Value::Array(
                sizes
                    .projection_names
                    .iter()
                    .map(|name| string(name))
                    .collect::<Vec<_>>()
                    .into(),
            )
        });
    row.put(|| flag(true))
        .put(|| transaction_id(1, 1))
        .put(|| uint(0))
        .put(|| transaction_id(0, 0))
        .put(|| uint(1))
        .put(|| uint(0))
        .put(|| flag(part.has_lightweight_delete))
        .put(|| uint(0))
        .put(|| string(REMOVAL_STATE));
    row.finish()
}
