/*!
 * The `SETTINGS` of a `ColumnStore` table. The names are project-owned; defaults
 * and behavior control part sizing, merges, and background work.
 *
 * | Setting | Takes | Default | Meaning |
 * |---|---|---|---|
 * | `index_step` | 1 to 1048576 | 8192 | Rows per granule: the unit the primary index points at and a scan reads. |
 * | `max_granule_bytes` | 0 to 1073741824 | 0 | Uncompressed byte limit per new granule. Set 10485760 for a 10 MiB limit. Zero uses the row limit alone. |
 * | `max_insert_batch_rows` | 1 to 4294967295 | 1048449 | The most rows a part written by `INSERT` or `UPDATE` holds; a statement's rows are buffered and sorted this many at a time. |
 * | `part_limit` | 1 or more | 3000 | An `INSERT` or an `UPDATE` into a table with this many parts fails with `TOO_MANY_PARTS`. |
 * | `max_merge_parts` | 2 to 10000 | 100 | The most parts one merge reads; a merge holds a granule of each. |
 * | `max_merge_bytes` | 1 or more | 161061273600 | The largest merge (in bytes of its inputs) while the maintenance pool has enough free entries, and of `OPTIMIZE TABLE` without `FINAL`. |
 * | `max_merge_bytes_when_busy` | 1 or more | 1048576 | The largest background merge while the pool has no free entry; between the two, the limit grows exponentially with the free entries. |
 * | `merge_min_free_slots` | 0 or more | 8 | Below this many free entries of the pool, background merges are kept smaller; 0 never lowers them. |
 * | `min_compression_block_size` | 1 to 1073741824 | 262144 | A granule starts a new compressed block once the open one holds this many bytes. |
 * | `max_compression_block_size` | 1 to 1073741824 | 1048576 | A compressed block is cut at this many bytes, inside a granule if need be. |
 * | `sync_on_insert` | 0 or 1 | 0 | Make every file of a part durable before the part takes its name, and every mask a statement writes. A crash of the machine without it may lose the latest rows. |
 * | `sync_on_rename` | 0 or 1 | 0 | Make a table's directory durable after every rename of a part in it. |
 * | `old_parts_retention` | 0 or more | 480 | Seconds a part stays on disk after it is replaced, once no reader holds it. An in-memory database keeps none. |
 * | `max_broken_parts` | 0 or more | 100 | More broken parts than this make a load of the table fail with `TOO_MANY_UNEXPECTED_DATA_PARTS`, moving none. |
 * | `max_broken_parts_bytes` | 0 or more | 1073741824 | The same for the bytes of the broken parts. |
 * | `mutation_history_size` | 0 or more | 100 | How many finished mutations `system.table_changes` and the table's directory keep. |
 * | `merge_ttl_delay` | 0 or more | 14400 | Minimum seconds between lifecycle rewrites of one part. |
 * | `merge_recompress_delay` | 0 or more | 14400 | Minimum seconds between recompression-only rewrites. |
 * | `storage_policy` | a nonempty string | default | The policy that selects the default volume for new parts. |
 * | `merge_mode` | `'standard'`, `'replace'`, or `'sum'` | `'standard'` | Row-folding mode applied during merges and `FINAL` scans. |
 * | `merge_version_column` | nonempty column name | none | Optional version column for `merge_mode = 'replace'`. |
 * | `merge_delete_column` | nonempty column name | none | Optional soft-delete flag column for `merge_mode = 'replace'`. |
 * | `merge_sum_columns` | comma-separated column names | none | Optional explicit list of summed columns for `merge_mode = 'sum'`. |
 *
 * A setting given twice takes its last value, as the engine applies a `SETTINGS` list in
 * order; each value is checked.
 */

use std::collections::HashSet;
use std::sync::Arc;

use coordinator_catalog::TableDef;
use coordinator_sql::{Literal, NumberValue, Setting, StorageClause};
use coordinator_storage::{
    MaintenanceBudget, invalid_setting_value, no_arguments, resolve_sorting_key, unknown_setting,
};
use coordinator_types::{DataType, Error, ErrorCode, Result};

use crate::{ENGINE_NAME, bad_definition};

/** How a `ColumnStore` table folds rows with identical sorting keys during merges and `FINAL` scans. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MergeMode {
    /** Plain append-only storage with no key-based row folding. */
    #[default]
    Standard,
    /** Keep one winning row per sorting key (optionally ordered by a version column and supporting soft-delete tombstones). */
    Replace,
    /** Sum numeric/Decimal columns across equal sorting keys while keeping the latest values for other non-key columns. */
    Sum,
}

impl MergeMode {
    /** Canonical lowercase string representation of this merge mode. */
    pub const fn as_str(self) -> &'static str {
        match self {
            MergeMode::Standard => "standard",
            MergeMode::Replace => "replace",
            MergeMode::Sum => "sum",
        }
    }

    /** Whether this mode actively folds equal sorting keys during compaction and `FINAL` reads. */
    pub const fn is_active(self) -> bool {
        !matches!(self, MergeMode::Standard)
    }
}

/** Unwrap nested `Nullable(...)` and `LowCardinality(...)` wrappers to inspect the inner scalar type. */
pub(crate) fn unwrap_scalar_wrappers(mut ty: &DataType) -> &DataType {
    loop {
        match ty {
            DataType::Nullable(inner) | DataType::LowCardinality(inner) => ty = inner,
            _ => return ty,
        }
    }
}

/** Whether `ty` is allowed for `merge_version_column` in `merge_mode = 'replace'`. */
pub(crate) fn is_valid_version_type(ty: &DataType) -> bool {
    matches!(
        unwrap_scalar_wrappers(ty),
        DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
            | DataType::UInt256
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::Int256
            | DataType::Float16
            | DataType::BFloat16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal { .. }
            | DataType::Date
            | DataType::Date32
            | DataType::DateTime(_)
            | DataType::DateTime64(_, _)
            | DataType::Time
            | DataType::Time64(_)
            | DataType::String
            | DataType::FixedString(_)
            | DataType::Uuid
    )
}

/** Whether `ty` is allowed for `merge_delete_column` in `merge_mode = 'replace'`. */
pub(crate) fn is_valid_delete_type(ty: &DataType) -> bool {
    matches!(
        unwrap_scalar_wrappers(ty),
        DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
            | DataType::UInt256
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::Int256
    )
}

/** Whether `ty` is allowed for summed columns in `merge_mode = 'sum'`. */
pub(crate) fn is_summable_type(ty: &DataType) -> bool {
    matches!(
        unwrap_scalar_wrappers(ty),
        DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
            | DataType::UInt256
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::Int256
            | DataType::Float16
            | DataType::BFloat16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal { .. }
    )
}

/** Resolve a stored column name (case-insensitively) against `table`. */
fn find_stored_column(table: &TableDef, name: &str) -> Result<usize> {
    let Some(pos) = table
        .columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(name))
    else {
        return Err(Error::new(
            ErrorCode::UnknownColumn,
            format!("table {} has no column named {name}", table.name),
        ));
    };
    if !table.stores_column(pos) {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!(
                "column {}.{} is not stored and cannot be used in merge settings",
                table.name, table.columns[pos].name
            ),
        ));
    }
    Ok(pos)
}

/** The settings of one table, as its storage clause gives them. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /** Rows per granule. */
    pub index_step: usize,
    /** A byte limit for new granules, or zero for fixed row counts. */
    pub max_granule_bytes: usize,
    /** The most rows a part written by `INSERT` or `UPDATE` holds. */
    pub max_insert_batch_rows: usize,
    /** The part count at which an `INSERT` or an `UPDATE` fails at its first new row. */
    pub part_limit: u64,
    /** Maximum distinct partitions one `INSERT` statement may touch (`0` = unlimited). */
    pub max_partitions_per_insert_block: u64,
    /** The most parts one merge reads. */
    pub max_merge_parts: usize,
    /** The largest merge while the pool is free enough, in bytes of its inputs. */
    pub max_merge_bytes: u64,
    /** The largest background merge while the pool has no free entry, in bytes of its inputs. */
    pub max_merge_bytes_when_busy: u64,
    /** The free entries of the pool below which background merges are kept smaller; 0 for never. */
    pub merge_min_free_slots: u64,
    /** The size at which a granule starts a new compressed block. */
    pub min_compression_block_size: usize,
    /** The size at which a compressed block is cut. */
    pub max_compression_block_size: usize,
    /** Whether a statement makes the files of a part durable before the part takes its name. */
    pub sync_on_insert: bool,
    /** Whether a table's directory is made durable after every rename of a part in it. */
    pub sync_on_rename: bool,
    /** The seconds a replaced part stays on disk once no reader holds it. */
    pub old_parts_retention: u64,
    /** The broken parts a load moves to `detached/` before it refuses the table. */
    pub max_broken_parts: u64,
    /** The bytes of broken parts a load moves to `detached/` before it refuses the table. */
    pub max_broken_parts_bytes: u64,
    /** How many finished mutations the table remembers. */
    pub mutation_history_size: u64,
    /** Minimum seconds between lifecycle rewrites of one part. */
    pub merge_ttl_delay: u64,
    /** Minimum seconds between recompression-only rewrites of one part. */
    pub merge_recompress_delay: u64,
    /** The policy that selects the default volume for newly written parts. */
    pub storage_policy: Arc<str>,
    /** Row-folding merge mode (`standard`, `replace`, or `sum`). */
    pub merge_mode: MergeMode,
    /** Optional version column for `merge_mode = 'replace'`. */
    pub merge_version_column: Option<Arc<str>>,
    /** Optional soft-delete flag column for `merge_mode = 'replace'`. */
    pub merge_delete_column: Option<Arc<str>>,
    /** Optional explicit list of summed columns for `merge_mode = 'sum'`. */
    pub merge_sum_columns: Option<Vec<Arc<str>>>,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            index_step: 8192,
            max_granule_bytes: 0,
            max_insert_batch_rows: 1_048_449,
            part_limit: 3000,
            max_partitions_per_insert_block: 100,
            max_merge_parts: 100,
            max_merge_bytes: 161_061_273_600,
            max_merge_bytes_when_busy: 1 << 20,
            merge_min_free_slots: 8,
            min_compression_block_size: 262_144,
            max_compression_block_size: 1_048_576,
            sync_on_insert: false,
            sync_on_rename: false,
            old_parts_retention: 480,
            max_broken_parts: 100,
            max_broken_parts_bytes: 1 << 30,
            mutation_history_size: 100,
            merge_ttl_delay: 14_400,
            merge_recompress_delay: 14_400,
            storage_policy: Arc::from("default"),
            merge_mode: MergeMode::Standard,
            merge_version_column: None,
            merge_delete_column: None,
            merge_sum_columns: None,
        }
    }
}

/** Why a setting is refused, before the error is chosen for where it was met. */
pub(crate) enum Refusal<'s> {
    /** The engine has no setting of that name. */
    Unknown(&'s Setting),
    /** The setting does not take the value; the text says what it takes. */
    Invalid(&'s Setting, String),
}

impl Settings {
    /**
     * Check the storage clause of a table for `StorageEngine::validate`, including
     * merge-mode cross-validation against the table's columns and sorting key.
     *
     * # Returns
     *
     * The table's validated settings.
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - `ENGINE = ColumnStore(...)` has arguments.
     * * `UNKNOWN_SETTING` - `unknown setting <name> of table engine ColumnStore: <table>`.
     * * `INVALID_SETTING_VALUE` - `setting <name> of table engine ColumnStore takes
     *   <what>, not <value>: <table>`.
     * * `SETTING_CONSTRAINT_VIOLATION` - incompatible merge settings or empty sorting key.
     * * `UNKNOWN_COLUMN` - a merge setting names a column absent from `table`.
     * * `INVALID_DEFINITION` - a merge setting names a non-stored virtual column.
     * * `ILLEGAL_TYPE_OF_ARGUMENT` - a merge setting column has an incompatible data type.
     */
    pub fn validate(table: &TableDef, clause: Option<&StorageClause>) -> Result<Settings> {
        Self::validate_for_table(table, clause)
    }

    /**
     * Parse settings syntax and ranges without table-level cross-validation, returning
     * standard setting errors.
     */
    pub(crate) fn parse_checked(
        table: &TableDef,
        clause: Option<&StorageClause>,
    ) -> Result<Settings> {
        if let Some(clause) = clause {
            no_arguments(ENGINE_NAME, table, clause)?;
        }
        Settings::parse(clause).map_err(|refusal| match refusal {
            Refusal::Unknown(setting) => unknown_setting(ENGINE_NAME, table, setting),
            Refusal::Invalid(setting, takes) => {
                invalid_setting_value(ENGINE_NAME, table, setting, &takes)
            }
        })
    }

    /** Parse and validate `clause` against `table`'s schema and sorting key. */
    pub fn validate_for_table(
        table: &TableDef,
        clause: Option<&StorageClause>,
    ) -> Result<Settings> {
        let s = Self::parse_checked(table, clause)?;
        if s.merge_mode == MergeMode::Standard {
            if s.merge_version_column.is_some()
                || s.merge_delete_column.is_some()
                || s.merge_sum_columns.is_some()
            {
                return Err(Error::new(
                    ErrorCode::SettingConstraintViolation,
                    format!(
                        "merge_version_column, merge_delete_column, and merge_sum_columns cannot be used when merge_mode = 'standard': {}",
                        table.name
                    ),
                ));
            }
            return Ok(s);
        }

        let sorting_key = if clause.is_some_and(|c| c.order_by.is_some() || c.primary_key.is_some())
        {
            resolve_sorting_key(table, clause)?
        } else if let Some(key) = &table.storage.sorting_key {
            key.clone()
        } else {
            resolve_sorting_key(table, clause)?
        };
        if sorting_key.columns.is_empty() {
            return Err(Error::new(
                ErrorCode::SettingConstraintViolation,
                format!(
                    "merge_mode '{}' requires a non-empty ORDER BY sorting key: {}",
                    s.merge_mode.as_str(),
                    table.name
                ),
            ));
        }

        match s.merge_mode {
            MergeMode::Standard => unreachable!(),
            MergeMode::Replace => {
                if s.merge_sum_columns.is_some() {
                    return Err(Error::new(
                        ErrorCode::SettingConstraintViolation,
                        format!(
                            "merge_sum_columns is only allowed when merge_mode = 'sum': {}",
                            table.name
                        ),
                    ));
                }
                let vpos = if let Some(vname) = &s.merge_version_column {
                    let pos = find_stored_column(table, vname)?;
                    if sorting_key.columns.contains(&pos) {
                        return Err(Error::new(
                            ErrorCode::SettingConstraintViolation,
                            format!(
                                "merge_version_column '{}' must not be part of ORDER BY sorting key: {}",
                                table.columns[pos].name, table.name
                            ),
                        ));
                    }
                    if !is_valid_version_type(&table.columns[pos].data_type) {
                        return Err(Error::new(
                            ErrorCode::IllegalTypeOfArgument,
                            format!(
                                "merge_version_column '{}' has unsupported type {}: {}",
                                table.columns[pos].name, table.columns[pos].data_type, table.name
                            ),
                        ));
                    }
                    Some(pos)
                } else {
                    None
                };
                let dpos = if let Some(dname) = &s.merge_delete_column {
                    let pos = find_stored_column(table, dname)?;
                    if sorting_key.columns.contains(&pos) {
                        return Err(Error::new(
                            ErrorCode::SettingConstraintViolation,
                            format!(
                                "merge_delete_column '{}' must not be part of ORDER BY sorting key: {}",
                                table.columns[pos].name, table.name
                            ),
                        ));
                    }
                    if !is_valid_delete_type(&table.columns[pos].data_type) {
                        return Err(Error::new(
                            ErrorCode::IllegalTypeOfArgument,
                            format!(
                                "merge_delete_column '{}' has unsupported type {}: {}",
                                table.columns[pos].name, table.columns[pos].data_type, table.name
                            ),
                        ));
                    }
                    Some(pos)
                } else {
                    None
                };
                if let (Some(v), Some(d)) = (vpos, dpos)
                    && v == d
                {
                    return Err(Error::new(
                        ErrorCode::SettingConstraintViolation,
                        format!(
                            "merge_version_column and merge_delete_column must reference different columns: {}",
                            table.name
                        ),
                    ));
                }
            }
            MergeMode::Sum => {
                if s.merge_version_column.is_some() || s.merge_delete_column.is_some() {
                    return Err(Error::new(
                        ErrorCode::SettingConstraintViolation,
                        format!(
                            "merge_version_column and merge_delete_column are only allowed when merge_mode = 'replace': {}",
                            table.name
                        ),
                    ));
                }
                if let Some(names) = &s.merge_sum_columns {
                    let partition_cols = table
                        .storage
                        .partition_key
                        .as_ref()
                        .map(|pk| pk.columns.as_slice())
                        .unwrap_or(&[]);
                    let mut seen = HashSet::with_capacity(names.len());
                    for cname in names {
                        let cpos = find_stored_column(table, cname)?;
                        if !seen.insert(cpos) {
                            return Err(Error::new(
                                ErrorCode::InvalidSettingValue,
                                format!(
                                    "duplicate column '{}' in merge_sum_columns: {}",
                                    table.columns[cpos].name, table.name
                                ),
                            ));
                        }
                        if sorting_key.columns.contains(&cpos) {
                            return Err(Error::new(
                                ErrorCode::SettingConstraintViolation,
                                format!(
                                    "merge_sum_columns must not include ORDER BY sorting key column '{}': {}",
                                    table.columns[cpos].name, table.name
                                ),
                            ));
                        }
                        if partition_cols.contains(&cpos) {
                            return Err(Error::new(
                                ErrorCode::SettingConstraintViolation,
                                format!(
                                    "merge_sum_columns must not include PARTITION BY column '{}': {}",
                                    table.columns[cpos].name, table.name
                                ),
                            ));
                        }
                        if !is_summable_type(&table.columns[cpos].data_type) {
                            return Err(Error::new(
                                ErrorCode::IllegalTypeOfArgument,
                                format!(
                                    "merge_sum_columns column '{}' has non-summable type {}: {}",
                                    table.columns[cpos].name,
                                    table.columns[cpos].data_type,
                                    table.name
                                ),
                            ));
                        }
                    }
                }
            }
        }
        Ok(s)
    }

    /**
     * The settings of a table being opened, from the clause its definition keeps.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the kept clause is one `validate` refuses: the catalog no
     * longer holds what `CREATE TABLE` accepted.
     */
    pub fn of(table: &TableDef) -> Result<Settings> {
        let clause = table.storage.clause.as_ref();
        if clause
            .and_then(|c| c.engine.as_ref())
            .is_some_and(|engine| !engine.args.is_empty())
        {
            return Err(bad_definition(table, "engine arguments are kept"));
        }
        Settings::parse(clause).map_err(|refusal| match refusal {
            Refusal::Unknown(setting) => {
                bad_definition(table, format!("unknown setting {} is kept", setting.name))
            }
            Refusal::Invalid(setting, takes) => bad_definition(
                table,
                format!(
                    "setting {} keeps a value it does not take ({takes})",
                    setting.name
                ),
            ),
        })
    }

    /** The settings `clause` gives, or the first one it gives that is refused. */
    pub(crate) fn parse(
        clause: Option<&StorageClause>,
    ) -> std::result::Result<Settings, Refusal<'_>> {
        let mut s = Settings::default();
        for setting in clause.map_or(&[][..], |c| &c.settings[..]) {
            match setting.name.as_str() {
                "index_step" => s.index_step = integer(setting, 1, 1 << 20)? as usize,
                "max_granule_bytes" => s.max_granule_bytes = integer(setting, 0, 1 << 30)? as usize,
                "max_insert_batch_rows" => {
                    s.max_insert_batch_rows = integer(setting, 1, u32::MAX as u64)? as usize
                }
                "part_limit" => s.part_limit = integer(setting, 1, u64::MAX)?,
                "max_partitions_per_insert_block" => {
                    s.max_partitions_per_insert_block = integer(setting, 0, u64::MAX)?;
                }
                "max_merge_parts" => s.max_merge_parts = integer(setting, 2, 10_000)? as usize,
                "max_merge_bytes" => {
                    s.max_merge_bytes = integer(setting, 1, u64::MAX)?;
                }
                "max_merge_bytes_when_busy" => {
                    s.max_merge_bytes_when_busy = integer(setting, 1, u64::MAX)?;
                }
                "merge_min_free_slots" => {
                    s.merge_min_free_slots = integer(setting, 0, u64::MAX)?;
                }
                "min_compression_block_size" => {
                    s.min_compression_block_size = integer(setting, 1, 1 << 30)? as usize
                }
                "max_compression_block_size" => {
                    s.max_compression_block_size = integer(setting, 1, 1 << 30)? as usize
                }
                "sync_on_insert" => s.sync_on_insert = integer(setting, 0, 1)? == 1,
                "sync_on_rename" => s.sync_on_rename = integer(setting, 0, 1)? == 1,
                "old_parts_retention" => s.old_parts_retention = integer(setting, 0, u64::MAX)?,
                "max_broken_parts" => s.max_broken_parts = integer(setting, 0, u64::MAX)?,
                "max_broken_parts_bytes" => {
                    s.max_broken_parts_bytes = integer(setting, 0, u64::MAX)?
                }
                "mutation_history_size" => s.mutation_history_size = integer(setting, 0, u64::MAX)?,
                "merge_ttl_delay" => s.merge_ttl_delay = integer(setting, 0, u64::MAX)?,
                "merge_recompress_delay" => {
                    s.merge_recompress_delay = integer(setting, 0, u64::MAX)?
                }
                "storage_policy" => match &setting.value {
                    Literal::Text(policy) if !policy.is_empty() => {
                        s.storage_policy = Arc::from(policy.as_str())
                    }
                    _ => {
                        return Err(Refusal::Invalid(
                            setting,
                            "a nonempty storage policy name".to_string(),
                        ));
                    }
                },
                "merge_mode" => match &setting.value {
                    Literal::Text(mode) if mode.eq_ignore_ascii_case("standard") => {
                        s.merge_mode = MergeMode::Standard;
                    }
                    Literal::Text(mode) if mode.eq_ignore_ascii_case("replace") => {
                        s.merge_mode = MergeMode::Replace;
                    }
                    Literal::Text(mode) if mode.eq_ignore_ascii_case("sum") => {
                        s.merge_mode = MergeMode::Sum;
                    }
                    _ => {
                        return Err(Refusal::Invalid(
                            setting,
                            "'standard', 'replace', or 'sum'".to_string(),
                        ));
                    }
                },
                "merge_version_column" => match &setting.value {
                    Literal::Text(col) if !col.trim().is_empty() => {
                        s.merge_version_column = Some(Arc::from(col.trim()));
                    }
                    _ => {
                        return Err(Refusal::Invalid(
                            setting,
                            "a nonempty column name".to_string(),
                        ));
                    }
                },
                "merge_delete_column" => match &setting.value {
                    Literal::Text(col) if !col.trim().is_empty() => {
                        s.merge_delete_column = Some(Arc::from(col.trim()));
                    }
                    _ => {
                        return Err(Refusal::Invalid(
                            setting,
                            "a nonempty column name".to_string(),
                        ));
                    }
                },
                "merge_sum_columns" => match &setting.value {
                    Literal::Text(cols) if !cols.trim().is_empty() => {
                        let mut parsed = Vec::new();
                        for item in cols.split(',') {
                            let trimmed = item.trim();
                            if trimmed.is_empty() {
                                return Err(Refusal::Invalid(
                                    setting,
                                    "a comma-separated list of column names".to_string(),
                                ));
                            }
                            parsed.push(Arc::from(trimmed));
                        }
                        if parsed.is_empty() {
                            return Err(Refusal::Invalid(
                                setting,
                                "a comma-separated list of column names".to_string(),
                            ));
                        }
                        s.merge_sum_columns = Some(parsed);
                    }
                    _ => {
                        return Err(Refusal::Invalid(
                            setting,
                            "a comma-separated list of column names".to_string(),
                        ));
                    }
                },
                _ => return Err(Refusal::Unknown(setting)),
            }
        }
        if s.min_compression_block_size > s.max_compression_block_size
            && let Some(setting) = clause
                .map_or(&[][..], |c| &c.settings[..])
                .iter()
                .rev()
                .find(|setting| {
                    matches!(
                        setting.name.as_str(),
                        "min_compression_block_size" | "max_compression_block_size"
                    )
                })
        {
            return Err(Refusal::Invalid(
                setting,
                format!(
                    "min_compression_block_size ({}) must not exceed max_compression_block_size ({})",
                    s.min_compression_block_size, s.max_compression_block_size
                ),
            ));
        }
        Ok(s)
    }

    /**
     * The largest background merge, in bytes of its inputs, when the maintenance pool is
     * as busy as `budget` says: the engine's `getMaxSourcePartsBytesForMerge`
     * (`Compaction/CompactionStatistics.cpp`) without its free-disk-space bound. While at
     * most one task is scheduled, or `merge_min_free_slots`
     * entries or more are free, it is `max_merge_bytes`; below
     * that, it shrinks exponentially with the free entries toward
     * `max_merge_bytes_when_busy` (capped at the former, at least 1), so a
     * busy pool takes small merges that finish soon.
     *
     * # Examples
     *
     * ```ignore
     * let s = Settings::default(); // 150 GiB at max space, 1 MiB at min space, 8 entries
     * let busy = MaintenanceBudget { entries: 32, scheduled: 32 };
     * assert_eq!(s.max_merge_size(busy), 1 << 20);
     * let idle = MaintenanceBudget { entries: 32, scheduled: 2 };
     * assert_eq!(s.max_merge_size(idle), s.max_merge_bytes);
     * ```
     */
    pub fn max_merge_size(&self, budget: MaintenanceBudget) -> u64 {
        let max = self.max_merge_bytes;
        let lower_below = self.merge_min_free_slots;
        let free = budget.free() as u64;
        // The engine: "Always allow maximum size if one or less pool entries is busy" (the
        // busy one is probably the task that selects), which guards against bad settings.
        if budget.scheduled <= 1 || free >= lower_below {
            return max;
        }
        let min = self.max_merge_bytes_when_busy.clamp(1, max);
        // Interpolate exponentially between the busy and idle size limits.
        let ratio = free as f64 / lower_below as f64;
        let size = min as f64 * (max as f64 / min as f64).powf(ratio);
        (size as u64).clamp(min, max)
    }
}

/** The value of `setting`, an integer from `min` to `max`. */
fn integer(setting: &Setting, min: u64, max: u64) -> std::result::Result<u64, Refusal<'_>> {
    match &setting.value {
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(v) if (min..=max).contains(&v) => Ok(v),
            _ => Err(Refusal::Invalid(setting, takes(min, max))),
        },
        _ => Err(Refusal::Invalid(setting, takes(min, max))),
    }
}

/** What an integer setting from `min` to `max` takes, as the refusal words it. */
fn takes(min: u64, max: u64) -> String {
    if max == u64::MAX {
        format!("an integer from {min}")
    } else {
        format!("an integer from {min} to {max}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_sql::{Statement, parse};

    fn clause(settings: &str) -> StorageClause {
        let sql = format!("CREATE TABLE t(a Int64) ENGINE = ColumnStore SETTINGS {settings}");
        let Statement::CreateTable(stmt) = &parse(&sql).unwrap().statements[0] else {
            unreachable!()
        };
        stmt.storage.clone().unwrap()
    }

    #[test]
    fn every_setting_is_read_and_the_last_value_wins() {
        let c = clause(
            "index_step = 3, max_granule_bytes = 10485760, max_insert_batch_rows = 10, part_limit = 5, \
             max_merge_parts = 2, max_merge_bytes = 9, \
             max_merge_bytes_when_busy = 6, \
             merge_min_free_slots = 0, \
             min_compression_block_size = 11, max_compression_block_size = 12, sync_on_insert = 1, \
             sync_on_rename = 1, old_parts_retention = 13, max_broken_parts = 14, \
             max_broken_parts_bytes = 15, index_step = 4",
        );
        let s = Settings::parse(Some(&c)).ok().unwrap();
        assert_eq!(
            s,
            Settings {
                index_step: 4,
                max_granule_bytes: 10_485_760,
                mutation_history_size: 100,
                max_insert_batch_rows: 10,
                part_limit: 5,
                max_partitions_per_insert_block: 100,
                max_merge_parts: 2,
                max_merge_bytes: 9,
                max_merge_bytes_when_busy: 6,
                merge_min_free_slots: 0,
                min_compression_block_size: 11,
                max_compression_block_size: 12,
                sync_on_insert: true,
                sync_on_rename: true,
                old_parts_retention: 13,
                max_broken_parts: 14,
                max_broken_parts_bytes: 15,
                merge_ttl_delay: 14_400,
                merge_recompress_delay: 14_400,
                storage_policy: Arc::from("default"),
                merge_mode: MergeMode::Standard,
                merge_version_column: None,
                merge_delete_column: None,
                merge_sum_columns: None,
            }
        );
        assert_eq!(Settings::parse(None).ok().unwrap(), Settings::default());
    }

    #[test]
    fn values_out_of_range_are_refused() {
        for text in [
            "index_step = 0",
            "index_step = 1048577",
            "max_merge_parts = 1",
            "part_limit = 0",
            "max_compression_block_size = -1",
            "min_compression_block_size = 1.5",
            "max_insert_batch_rows = 'big'",
            "max_insert_batch_rows = 4294967296",
            "max_merge_bytes_when_busy = 0",
            "merge_min_free_slots = -1",
            "sync_on_insert = 2",
            "sync_on_rename = 2",
            "old_parts_retention = -1",
            "max_broken_parts = -1",
            "max_broken_parts_bytes = -1",
        ] {
            let c = clause(text);
            assert!(
                matches!(Settings::parse(Some(&c)), Err(Refusal::Invalid(..))),
                "{text}"
            );
        }
        // The settings of merges after a commit are gone with them: background merges
        // replaced them.
        for gone in [
            "granularity = 1",
            "parts_to_merge_after_commit = 10",
            "max_bytes_to_merge_after_commit = 1",
        ] {
            let c = clause(gone);
            assert!(
                matches!(Settings::parse(Some(&c)), Err(Refusal::Unknown(_))),
                "{gone}"
            );
        }
    }

    #[test]
    fn a_busy_pool_lowers_the_largest_merge_exponentially() {
        let s = Settings::default();
        let max = s.max_merge_bytes;
        let at = |scheduled| {
            s.max_merge_size(MaintenanceBudget {
                entries: 32,
                scheduled,
            })
        };
        assert_eq!(at(0), max);
        assert_eq!(at(24), max, "8 entries free");
        assert_eq!(at(32), 1 << 20, "no entry free");
        // 4 of 8 free: halfway on the log scale, sqrt(1 MiB * 150 GiB).
        let half = ((1u64 << 20) as f64 * max as f64).sqrt();
        assert!(
            (at(28) as f64 - half).abs() / half < 1e-6,
            "{} vs {half}",
            at(28)
        );
        assert!(at(30) < at(28) && at(28) < at(25));
        // One task scheduled is the one planning: the largest size, whatever the settings.
        let tiny_pool = MaintenanceBudget {
            entries: 1,
            scheduled: 1,
        };
        assert_eq!(s.max_merge_size(tiny_pool), max);
        assert_eq!(s.max_merge_size(MaintenanceBudget::idle()), max);
        // 0 entries to lower at: never lowered.
        let never = Settings {
            merge_min_free_slots: 0,
            ..s.clone()
        };
        assert_eq!(
            never.max_merge_size(MaintenanceBudget {
                entries: 32,
                scheduled: 32
            }),
            max
        );
        // A minimum above the maximum is capped at it.
        let capped = Settings {
            max_merge_bytes_when_busy: max + 1,
            ..s
        };
        assert_eq!(
            capped.max_merge_size(MaintenanceBudget {
                entries: 32,
                scheduled: 32
            }),
            max
        );
    }

    fn make_table(cols: Vec<(&str, DataType)>, alias_cols: &[(&str, DataType)]) -> TableDef {
        let mut columns: Vec<coordinator_catalog::ColumnDef> = cols
            .into_iter()
            .map(|(n, ty)| coordinator_catalog::ColumnDef::new(n, ty))
            .collect();
        for (n, ty) in alias_cols {
            let mut col = coordinator_catalog::ColumnDef::new(*n, ty.clone());
            col.generated = Some(coordinator_catalog::GeneratedColumn {
                stored: false,
                expr: coordinator_sql::Expr::Literal(Literal::Null),
            });
            columns.push(col);
        }
        TableDef {
            name: "t".to_owned(),
            columns,
            checks: Vec::new(),
            constraints: Default::default(),
            storage: coordinator_catalog::StorageBinding::default(),
        }
    }

    fn clause_full(tail: &str) -> StorageClause {
        let sql = format!("CREATE TABLE t(id Int64) ENGINE = ColumnStore {tail}");
        let Statement::CreateTable(stmt) = &parse(&sql).unwrap().statements[0] else {
            unreachable!()
        };
        stmt.storage.clone().unwrap()
    }

    #[test]
    fn merge_mode_settings_parse_and_validate() {
        // Case-insensitive merge_mode parsing and comma-separated whitespace trimming.
        let s_rep = Settings::parse(Some(&clause("merge_mode = 'REPLACE'")))
            .ok()
            .unwrap();
        assert_eq!(s_rep.merge_mode, MergeMode::Replace);

        let s_sum = Settings::parse(Some(&clause(
            "merge_mode = 'Sum', merge_sum_columns = ' qty , amount '",
        )))
        .ok()
        .unwrap();
        assert_eq!(s_sum.merge_mode, MergeMode::Sum);
        assert_eq!(
            s_sum.merge_sum_columns,
            Some(vec![Arc::from("qty"), Arc::from("amount")])
        );

        let s_std = Settings::parse(Some(&clause("merge_mode = 'standard'")))
            .ok()
            .unwrap();
        assert_eq!(s_std.merge_mode, MergeMode::Standard);

        // Invalid syntax values.
        for bad in [
            "merge_mode = 'unknown'",
            "merge_mode = 1",
            "merge_version_column = ''",
            "merge_version_column = '   '",
            "merge_delete_column = ''",
            "merge_sum_columns = ''",
            "merge_sum_columns = 'a,'",
            "merge_sum_columns = 'a, , b'",
        ] {
            let c = clause(bad);
            assert!(
                matches!(Settings::parse(Some(&c)), Err(Refusal::Invalid(..))),
                "{bad}"
            );
        }

        let table = make_table(
            vec![
                ("id", DataType::Int64),
                (
                    "ver",
                    DataType::Nullable(Arc::new(DataType::DateTime64(3, None))),
                ),
                ("del", DataType::UInt8),
                ("qty", DataType::Int64),
                (
                    "amt",
                    DataType::Decimal {
                        precision: 18,
                        scale: 2,
                    },
                ),
                ("label", DataType::String),
                ("tags", DataType::Array(Arc::new(DataType::Int64))),
                ("score", DataType::Float64),
            ],
            &[("virt", DataType::Int64)],
        );

        // Valid Replace & Sum configurations.
        let ok_replace = clause_full(
            "ORDER BY id SETTINGS merge_mode = 'REPLACE', merge_version_column = 'ver', merge_delete_column = 'del'",
        );
        Settings::validate(&table, Some(&ok_replace)).unwrap();

        let ok_sum_explicit = clause_full(
            "ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty, amt, score'",
        );
        Settings::validate(&table, Some(&ok_sum_explicit)).unwrap();

        let ok_sum_auto = clause_full("ORDER BY id SETTINGS merge_mode = 'sum'");
        Settings::validate(&table, Some(&ok_sum_auto)).unwrap();

        // Cross-setting & schema validation failures.
        let cases = [
            (
                "SETTINGS merge_mode = 'replace'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "SETTINGS merge_mode = 'sum'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'standard', merge_version_column = 'ver'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_sum_columns = 'qty'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'sum', merge_version_column = 'ver'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'sum', merge_delete_column = 'del'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'id'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_delete_column = 'id'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'del', merge_delete_column = 'del'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 'id, qty'",
                ErrorCode::SettingConstraintViolation,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'no_such'",
                ErrorCode::UnknownColumn,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'virt'",
                ErrorCode::InvalidDefinition,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_version_column = 'tags'",
                ErrorCode::IllegalTypeOfArgument,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_delete_column = 'label'",
                ErrorCode::IllegalTypeOfArgument,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'replace', merge_delete_column = 'score'",
                ErrorCode::IllegalTypeOfArgument,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 'label'",
                ErrorCode::IllegalTypeOfArgument,
            ),
            (
                "ORDER BY id SETTINGS merge_mode = 'sum', merge_sum_columns = 'qty, QTY'",
                ErrorCode::InvalidSettingValue,
            ),
        ];
        for (tail, expected) in cases {
            let c = clause_full(tail);
            let err = Settings::validate(&table, Some(&c)).unwrap_err();
            assert_eq!(err.error_code(), expected, "{tail}: {err}");
        }
    }
}
