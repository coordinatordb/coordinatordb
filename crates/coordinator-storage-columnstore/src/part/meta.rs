/*!
 * [`PartMeta`]: the `meta` file of a part, which says what the part's other files hold,
 * and everything a table keeps in memory of the part: a table's parts are its directories,
 * and a reader of a table learns them from these files.
 *
 * The file is one block (`coordinator_blocks`, so it carries its checksum) whose data is:
 *
 * ```text
 * u8        version (9)
 * VarUInt   rows, index granularity, granules, rows the part's mask removes
 * VarUInt   total length of the part's other files
 * VarUInt   when the part was written, in seconds since the Unix epoch
 * VarUInt   number of sorting key columns
 * VarUInt   length of the sparse update patch, zero when there is none
 * String    each sorting key column's name
 * VarUInt   primary key length (columns), length of primary.idx
 * VarUInt   number of columns, then for each, in the order they were written:
 *   String    name, type                         (VarUInt length, then the bytes)
 *   u8        whether every value expired and its files are intentionally absent
 *   VarUInt   length of the marks file
 *   VarUInt   number of streams, then for each: String path, compressed and raw lengths
 * VarUInt   index records: identity, lengths of payload, raw data and marks, invalid block numbers
 * VarUInt   number of table lifecycle ranges, then for each:
 *   String    canonical rule identity
 *   u8 + i128 optional minimum expiration, then the same for the maximum
 * VarUInt   number of column lifecycle ranges, then for each:
 *   String    column name, u8 fully-expired flag, then its range
 * String    block codec and configured disk
 * values    the primary key of its first row, then of its last row (RowBinary, key order);
 *           none for a part of no rows
 * VarUInt   number of primary index pages
 *           for each page: first granule, file offset (VarUInt), first key (RowBinary)
 * Version 11 follows with the row count of every granule and per-column sparse String offsets.
 * Version 12 adds cardinalities and frequent key fingerprints for up to two leading prefixes.
 * Version 13 adds optional numeric column bounds for the whole part.
 * ```
 *
 * A part names its columns: it holds the columns the table had when it was written, under
 * the names and types they had, whatever `ALTER TABLE` did since, and a reader finds each
 * column it asks for by name (see the `columns` module). A reader checks the part against the
 * table it opens it for (the key, which no `ALTER TABLE` changes) and never reads past a
 * recorded file length.
 */

use coordinator_blocks::{Method, read_block, write_block};
use coordinator_catalog::TableDef;
use coordinator_fileformat::leb128::{read_var_uint, write_var_uint};
use coordinator_fileformat::value_codec::{read_value, write_value};
use coordinator_files::FileStore;
use coordinator_types::{DataType, Error, Result, Value};
use std::sync::Arc;

use super::META_FILE;
use crate::key::Key;

/** The version byte the data of a `meta` file starts with. */
const META_VERSION: u8 = 18;
pub(crate) const STATS_PREFIXES: usize = 2;
pub(crate) const STATS_HOT_KEYS: usize = 4;

/** Distribution of one sorted prefix. Fingerprints are used only to estimate join costs. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PrefixStats {
    pub distinct: u64,
    pub hot: Vec<(u64, u64)>,
}

/** A part's physical row numbering. Empty boundaries use fixed-width arithmetic. */
#[derive(Clone, Copy)]
pub(crate) struct GranuleMap<'a> {
    pub rows: u64,
    pub step: u64,
    pub ends: &'a [u64],
}

impl GranuleMap<'_> {
    /** The first row of a granule, or the part's row count after its last granule. */
    #[inline]
    pub(crate) fn first(self, granule: u64) -> u64 {
        if self.ends.is_empty() {
            granule.saturating_mul(self.step).min(self.rows)
        } else if granule == 0 {
            0
        } else {
            self.ends[(granule - 1) as usize]
        }
    }

    #[inline]
    pub(crate) fn rows(self, granule: u64) -> usize {
        if self.ends.is_empty() {
            self.rows
                .saturating_sub(granule.saturating_mul(self.step))
                .min(self.step) as usize
        } else {
            (self.ends[granule as usize] - self.first(granule)) as usize
        }
    }

    #[inline]
    pub(crate) fn granule(self, row: u64) -> u64 {
        if self.ends.is_empty() {
            row / self.step
        } else {
            self.ends.partition_point(|&end| end <= row) as u64
        }
    }
}

/** Lifecycle statistics and physical storage state of a part. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartTtl {
    /** Table-rule ranges in the definition's order at the last computation. */
    pub rules: Vec<TtlRange>,
    /** Column-rule ranges, including fully expired column state. */
    pub columns: Vec<TtlColumnRange>,
    /** The block codec used by the part's newly written data. */
    pub codec: String,
    /** The configured disk that holds this part. */
    pub disk: String,
}

impl Default for PartTtl {
    fn default() -> Self {
        Self {
            rules: Vec::new(),
            columns: Vec::new(),
            codec: "LZ4".to_string(),
            disk: "default".to_string(),
        }
    }
}

/** The known expiration range of one rule; `None` bounds mean every value was NULL. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TtlRange {
    /** Canonical rule identity. */
    pub id: String,
    /** Earliest expiration in nanoseconds since the epoch. */
    pub min: Option<i128>,
    /** Latest expiration in nanoseconds since the epoch. */
    pub max: Option<i128>,
}

/** Lifecycle statistics attached to one column rule. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TtlColumnRange {
    /** The statistics of the temporal expression. */
    pub range: TtlRange,
    /** Stored column name whose values the rule expires. */
    pub column: String,
    /** Whether all values were eliminated and need no further lifecycle rewrite. */
    pub expired: bool,
}

/** A sparse directory entry for one independently compressed primary index page. */
#[derive(Debug, Clone, PartialEq)]
pub struct PrimaryPage {
    pub granule: u64,
    pub offset: u64,
    pub first: Vec<Value>,
}

/** What a part's `meta` file records. */
#[derive(Debug, Clone, PartialEq)]
pub struct PartMeta {
    /**
     * The part's rows, those its mask removes included; 0 only for a part left when a merge
     * dropped every row, which stays to cover the parts it replaces.
     */
    pub rows: u64,
    pub(crate) key_stats: Arc<[PrefixStats]>,

    /** Maximum rows per granule. */
    pub granularity: u64,
    /** Physical granule ends for a size-limited part. */
    pub granule_ends: Option<Arc<[u64]>>,
    /** The number of granules. */
    pub granules: u64,
    /** The rows its `mask` file removes; 0 when it has none. */
    pub deleted: u64,
    /** The total length of its files but this one. */
    pub bytes: u64,
    /** When it was written, in seconds since the Unix epoch. */
    pub modified: u64,
    /** The length of the sparse update patch; zero when the part has none. */
    pub patch_bytes: u64,
    /** The names of the sorting key's columns the part is sorted by. */
    pub key_columns: Vec<String>,
    /** How many of them `primary.idx` holds per granule. */
    pub primary_len: usize,
    /** The length of `primary.idx`. */
    pub primary_bytes: u64,
    /** File offset and first key of each primary index page, in granule order. */
    pub primary_pages: Vec<PrimaryPage>,
    /** The part's columns, as they were when it was written. */
    pub columns: Vec<ColumnMeta>,
    /** Data skipping index files published with this version of the part. */
    pub indexes: Vec<IndexMeta>,
    /** Lifecycle ranges and the part's compression state. */
    pub ttl: PartTtl,
    /** Partition identity, display value, key tuple, and partition-column bounds. */
    pub partition: crate::partition::PartPartitionMeta,
    /** The primary key of its first row, the least it holds; empty for a part of no rows. */
    pub min_key: Vec<Value>,
    /** The primary key of its last row, the greatest it holds; empty for a part of no rows. */
    pub max_key: Vec<Value>,
}

/** Sizes and invalidated block numbers of an immutable index file pair. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMeta {
    pub id: u128,
    pub bytes: u64,
    pub raw_bytes: u64,
    pub marks_bytes: u64,
    pub invalid: Vec<u64>,
    /** Number of materialized rows for projection cost estimation; zero for other indexes. */
    pub projection_rows: u64,
    /** Number of live input rows at materialization, detecting later delete masks. */
    pub projection_input_rows: u64,
    /** Adjacent physical granules whose ordered-key bounds do not overlap. */
    pub separated_granules: u64,
    /** Ordered projection layout version. Zero denotes the granule-local layout. */
    pub projection_version: u8,
    /** Schema that supplied missing values while building this index. */
    pub default_revision: Option<u128>,
}

/** One column of a part. */
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnMeta {
    /** The column's name in the part, which also names its files. */
    pub name: String,
    /** The column's type in the part. */
    pub ty: DataType,
    /** Whether expiration removed every value; readers synthesize the type default. */
    pub expired: bool,
    /** The length of the column's marks file. */
    pub marks_bytes: u64,
    /** The column's streams, in `coordinator_columns::streams` order. */
    pub streams: Vec<StreamMeta>,
    /** Compressed block offsets at row 64, 128, ... of wide String granules. */
    pub string_marks: Vec<StringMarks>,
    /** Raw 64-bit endpoints in the physical type, absent for unknown bounds. */
    pub(crate) bounds: Option<[u64; 2]>,
    /** Physical position of the first minimum and first maximum, when recorded. */
    pub(crate) bound_rows: Option<[u64; 2]>,
    /** Short binary String cycle verified over every physical row, including the partial tail. */
    pub(crate) string_cycle: Vec<Vec<u8>>,
}

pub(crate) const MAX_CYCLE_ROWS: usize = 64;
pub(crate) const MAX_CYCLE_BYTES: usize = 4096;

pub(crate) const STRING_MARK_ROWS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StringMarks {
    pub granule: u64,
    pub offsets: Vec<u64>,
}

/** One stream file of a column. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamMeta {
    /** The stream's path in its column (`""`, `null`). */
    pub path: String,
    /** The file's length after compression. */
    pub bytes: u64,
    /** The stream bytes passed to the codec before compression. */
    pub uncompressed_bytes: u64,
    /** The length of the stream's `<stem>[.<path>].zdict` file, or `0` when absent. */
    pub dict_bytes: u64,
}

impl PartMeta {
    #[inline]
    pub(crate) fn layout(&self) -> GranuleMap<'_> {
        GranuleMap {
            rows: self.rows,
            step: self.granularity,
            ends: self.granule_ends.as_deref().unwrap_or_default(),
        }
    }
    /**
     * Write the `meta` file into the part directory `dir`; `sync` makes it durable.
     *
     * # Returns
     *
     * The file's length.
     *
     * # Errors
     *
     * `IO_ERROR` from the file store; `INTERNAL_ERROR` when a key value is not of its type.
     */
    pub fn write(&self, files: &dyn FileStore, dir: &str, sync: bool) -> Result<u64> {
        let mut block = Vec::new();
        write_block(Method::Lz4, &self.encode()?, &mut block)?;
        let file = files.create(&format!("{dir}/{META_FILE}"))?;
        file.write_all_at(&block, 0)?;
        if sync {
            file.sync()?;
        }
        Ok(block.len() as u64)
    }

    /**
     * Read the `meta` file of the part directory `dir`.
     *
     * # Errors
     *
     * * `IO_ERROR` - the file is missing or cannot be read.
     * * `CHECKSUM_DOESNT_MATCH`, `CANNOT_DECOMPRESS` - its block is damaged.
     * * `FORMAT_ERROR` - its data is not a `meta` record.
     */
    pub fn read(files: &dyn FileStore, dir: &str) -> Result<PartMeta> {
        PartMeta::read_sized(files, dir).map(|(meta, _)| meta)
    }

    /**
     * Read the `meta` file of the part directory `dir`, as [`read`](PartMeta::read) does.
     *
     * # Returns
     *
     * The record, and the file's length.
     *
     * # Errors
     *
     * As [`read`](PartMeta::read).
     */
    pub fn read_sized(files: &dyn FileStore, dir: &str) -> Result<(PartMeta, u64)> {
        let path = format!("{dir}/{META_FILE}");
        let context = |e: Error| e.with_context(format_args!("part file {path}"));
        let file = files.open(&path).map_err(context)?;
        let mut bytes = vec![0; file.len().map_err(context)? as usize];
        file.read_exact_at(&mut bytes, 0).map_err(context)?;
        let mut data = Vec::new();
        let used = read_block(&bytes, &mut data).map_err(context)?;
        if used != bytes.len() {
            return Err(context(Error::format(format!(
                "{} bytes follow its block",
                bytes.len() - used
            ))));
        }
        Ok((
            PartMeta::decode(&data).map_err(context)?,
            bytes.len() as u64,
        ))
    }

    /**
     * The index among the part's columns of the column named `name`; `hint` is where it
     * probably is (the column's place among the table's stored columns, which a part written
     * since the last `ALTER TABLE` keeps), so asking for every column of a wide part takes
     * one comparison per column.
     */
    pub fn find_column(&self, name: &str, hint: usize) -> Option<usize> {
        if self.columns.get(hint).is_some_and(|c| c.name == name) {
            return Some(hint);
        }
        self.columns.iter().position(|c| c.name == name)
    }

    /** The types of the primary key's columns, as the record's columns have them. */
    fn primary_types(&self) -> Result<Vec<DataType>> {
        self.key_columns[..self.primary_len]
            .iter()
            .map(|name| {
                self.columns
                    .iter()
                    .find(|c| c.name == *name)
                    .map(|c| c.ty.clone())
                    .ok_or_else(|| {
                        Error::format(format!("key column {name} is no column of the meta record"))
                    })
            })
            .collect()
    }

    /**
     * Fail unless the part fits `table`, whose sorting key is `key`: sorted by the same key,
     * whose columns the part holds with the key's types. No `ALTER TABLE` changes a key
     * column's name or type. The part's other columns are whatever the table's were when it
     * was written.
     *
     * # Errors
     *
     * `FORMAT_ERROR` naming the first difference.
     */
    pub fn check(&self, table: &TableDef, key: &Key, dir: &str) -> Result<()> {
        let mismatch = |what: String| {
            Error::format(format!(
                "part {dir} does not fit table {}: {what}",
                table.name
            ))
        };
        if self.key_columns != key.names || self.primary_len != key.primary_len {
            return Err(mismatch(format!(
                "it is sorted by columns {:?}",
                self.key_columns
            )));
        }
        for (name, ty) in key.names.iter().zip(&key.types) {
            match self.columns.iter().find(|c| c.name == *name) {
                Some(column) if column.ty == *ty => {}
                Some(column) => {
                    return Err(mismatch(format!(
                        "key column {name} is {}, the table's is {ty}",
                        column.ty
                    )));
                }
                None => return Err(mismatch(format!("it has no key column {name}"))),
            }
        }
        if self.granularity == 0
            || (self.granule_ends.is_none()
                && self.granules != self.rows.div_ceil(self.granularity))
        {
            return Err(mismatch(format!(
                "{} granules of {} rows for {} rows",
                self.granules, self.granularity, self.rows
            )));
        }
        Ok(())
    }

    /**
     * The record's bytes.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when a key value is not of its column's type; `FORMAT_ERROR` when a
     * key column is no column of the record.
     */
    pub fn encode(&self) -> Result<Vec<u8>> {
        let has_dict = self
            .columns
            .iter()
            .any(|c| c.streams.iter().any(|s| s.dict_bytes > 0));
        let has_partition = self.partition.partition_id != crate::partition::PartitionId::ALL
            || !self.partition.partition_values.is_empty()
            || !self.partition.col_minmax.is_empty();
        let version = if has_dict {
            META_VERSION
        } else if has_partition {
            17
        } else if self.columns.iter().any(|c| !c.string_cycle.is_empty()) {
            16
        } else if self.columns.iter().any(|c| c.bound_rows.is_some()) {
            15
        } else if self.columns.iter().any(|c| c.bounds.is_some()) {
            14
        } else if !self.key_stats.is_empty() {
            12
        } else if self.granule_ends.is_some()
            || self.columns.iter().any(|c| !c.string_marks.is_empty())
        {
            11
        } else if self
            .indexes
            .iter()
            .any(|index| index.projection_version != 0)
        {
            10
        } else {
            9
        };
        let mut out = vec![version];
        for n in [
            self.rows,
            self.granularity,
            self.granules,
            self.deleted,
            self.bytes,
            self.modified,
            self.key_columns.len() as u64,
        ] {
            write_var_uint(n, &mut out);
        }
        write_var_uint(self.patch_bytes, &mut out);
        for name in &self.key_columns {
            write_string(name, &mut out);
        }
        write_var_uint(self.primary_len as u64, &mut out);
        write_var_uint(self.primary_bytes, &mut out);
        write_var_uint(self.columns.len() as u64, &mut out);
        for column in &self.columns {
            write_string(&column.name, &mut out);
            write_string(&column.ty.to_string(), &mut out);
            out.push(u8::from(column.expired));
            write_var_uint(column.marks_bytes, &mut out);
            write_var_uint(column.streams.len() as u64, &mut out);
            for stream in &column.streams {
                write_string(&stream.path, &mut out);
                write_var_uint(stream.bytes, &mut out);
                write_var_uint(stream.uncompressed_bytes, &mut out);
            }
        }
        write_var_uint(self.indexes.len() as u64, &mut out);
        for index in &self.indexes {
            out.extend_from_slice(&index.id.to_le_bytes());
            let has_separation = index.separated_granules > 0;
            let has_version = index.projection_version != 0;
            out.push(
                u8::from(index.default_revision.is_some())
                    | (u8::from(has_separation) << 1)
                    | (u8::from(has_version) << 2),
            );
            if let Some(revision) = index.default_revision {
                out.extend_from_slice(&revision.to_le_bytes());
            }
            if has_separation {
                write_var_uint(index.separated_granules, &mut out);
            }
            if has_version {
                out.push(index.projection_version);
            }
            for value in [
                index.bytes,
                index.raw_bytes,
                index.marks_bytes,
                index.projection_rows,
                index.projection_input_rows,
                index.invalid.len() as u64,
            ] {
                write_var_uint(value, &mut out);
            }
            for &block in &index.invalid {
                write_var_uint(block, &mut out);
            }
        }
        write_var_uint(self.ttl.rules.len() as u64, &mut out);
        for range in &self.ttl.rules {
            write_range(range, &mut out);
        }
        write_var_uint(self.ttl.columns.len() as u64, &mut out);
        for column in &self.ttl.columns {
            write_string(&column.column, &mut out);
            out.push(u8::from(column.expired));
            write_range(&column.range, &mut out);
        }
        write_string(&self.ttl.codec, &mut out);
        write_string(&self.ttl.disk, &mut out);
        if self.rows > 0 {
            let types = self.primary_types()?;
            for key in [&self.min_key, &self.max_key] {
                if key.len() != types.len() {
                    return Err(Error::internal(format!(
                        "a key of {} values for a key of {}",
                        key.len(),
                        types.len()
                    )));
                }
                for (ty, value) in types.iter().zip(key) {
                    write_value(ty, value, &mut out)?;
                }
            }
        }
        write_var_uint(self.primary_pages.len() as u64, &mut out);
        if !self.primary_pages.is_empty() {
            let types = self.primary_types()?;
            for page in &self.primary_pages {
                write_var_uint(page.granule, &mut out);
                write_var_uint(page.offset, &mut out);
                for (ty, value) in types.iter().zip(&page.first) {
                    write_value(ty, value, &mut out)?;
                }
            }
        }
        if version >= 11 {
            let ends = self.granule_ends.as_deref().unwrap_or_default();
            write_var_uint(ends.len() as u64, &mut out);
            let mut first = 0;
            for &end in ends {
                write_var_uint(end - first, &mut out);
                first = end;
            }
            for column in &self.columns {
                write_var_uint(column.string_marks.len() as u64, &mut out);
                for mark in &column.string_marks {
                    write_var_uint(mark.granule, &mut out);
                    for &offset in &mark.offsets {
                        write_var_uint(offset, &mut out);
                    }
                }
            }
        }
        if version >= 12 {
            write_var_uint(self.key_stats.len() as u64, &mut out);
            for prefix in self.key_stats.iter() {
                write_var_uint(prefix.distinct, &mut out);
                write_var_uint(prefix.hot.len() as u64, &mut out);
                for &(key, count) in &prefix.hot {
                    out.extend_from_slice(&key.to_le_bytes());
                    write_var_uint(count, &mut out);
                }
            }
        }
        if version >= 13 {
            for column in &self.columns {
                out.push(u8::from(column.bounds.is_some()));
                if let Some(bounds) = column.bounds {
                    for word in bounds {
                        out.extend_from_slice(&word.to_le_bytes());
                    }
                    if version >= 15 {
                        out.push(u8::from(column.bound_rows.is_some()));
                        if let Some(rows) = column.bound_rows {
                            for row in rows {
                                write_var_uint(row, &mut out);
                            }
                        }
                    }
                }
            }
        }
        if version >= 16 {
            for column in &self.columns {
                write_var_uint(column.string_cycle.len() as u64, &mut out);
                for value in &column.string_cycle {
                    write_var_uint(value.len() as u64, &mut out);
                    out.extend_from_slice(value);
                }
            }
        }
        if version >= 17 {
            write_string(self.partition.partition_id.as_str(), &mut out);
            write_string(&self.partition.partition_value, &mut out);
            write_var_uint(self.partition.partition_values.len() as u64, &mut out);
            for (val, ty) in self
                .partition
                .partition_values
                .iter()
                .zip(self.partition.partition_value_types.iter())
            {
                write_string(&ty.to_string(), &mut out);
                write_value(ty, val, &mut out)?;
            }
            write_var_uint(self.partition.col_minmax.len() as u64, &mut out);
            for ((min, max), ty) in self
                .partition
                .col_minmax
                .iter()
                .zip(self.partition.col_minmax_types.iter())
            {
                write_string(&ty.to_string(), &mut out);
                match min {
                    Some(v) => {
                        out.push(1);
                        write_value(ty, v, &mut out)?;
                    }
                    None => out.push(0),
                }
                match max {
                    Some(v) => {
                        out.push(1);
                        write_value(ty, v, &mut out)?;
                    }
                    None => out.push(0),
                }
            }
        }
        if version >= 18 {
            for column in &self.columns {
                for stream in &column.streams {
                    write_var_uint(stream.dict_bytes, &mut out);
                }
            }
        }
        Ok(out)
    }

    /**
     * The record `bytes` hold.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when they hold no `meta` record.
     */
    pub fn decode(bytes: &[u8]) -> Result<PartMeta> {
        let (&version, mut input) = bytes
            .split_first()
            .ok_or_else(|| Error::format("the meta record is empty"))?;
        if !matches!(version, 5..=META_VERSION) {
            return Err(Error::format(format!("meta record version {version}")));
        }
        let input = &mut input;
        let rows = read_var_uint(input)?;
        let granularity = read_var_uint(input)?;
        let granules = read_var_uint(input)?;
        let deleted = read_var_uint(input)?;
        let bytes = read_var_uint(input)?;
        let modified = read_var_uint(input)?;
        let key_count = count(input)?;
        let patch_bytes = read_var_uint(input)?;
        let key_columns = (0..key_count)
            .map(|_| read_string(input))
            .collect::<Result<Vec<_>>>()?;
        let primary_len = read_index(input)?;
        let primary_bytes = read_var_uint(input)?;
        let mut columns = Vec::new();
        for _ in 0..count(input)? {
            let name = read_string(input)?;
            let ty = DataType::from_name(&read_string(input)?).map_err(|e| {
                Error::format(format!("the type of column {name}: {}", e.message()))
            })?;
            let expired = match read_byte(input)? {
                0 => false,
                1 => true,
                _ => return Err(Error::format("invalid expired-column flag")),
            };
            let marks_bytes = read_var_uint(input)?;
            let mut streams = Vec::new();
            for _ in 0..count(input)? {
                let path = read_string(input)?;
                let bytes = read_var_uint(input)?;
                let uncompressed_bytes = if version >= 7 {
                    read_var_uint(input)?
                } else {
                    0
                };
                streams.push(StreamMeta {
                    path,
                    bytes,
                    uncompressed_bytes,
                    dict_bytes: 0,
                });
            }
            columns.push(ColumnMeta {
                name,
                ty,
                expired,
                marks_bytes,
                streams,
                bounds: None,
                bound_rows: None,
                string_cycle: Vec::new(),
                string_marks: Vec::new(),
            });
        }
        let mut indexes = Vec::new();
        if version >= 6 {
            for _ in 0..count(input)? {
                let id = read_identity(input)?;
                let flags = read_byte(input)?;
                if flags
                    > if version >= 10 {
                        7
                    } else if version >= 9 {
                        3
                    } else {
                        1
                    }
                {
                    return Err(Error::format("invalid index record flags"));
                }
                let default_revision =
                    (flags & 1 != 0).then(|| read_identity(input)).transpose()?;
                let separated_granules = if flags & 2 != 0 {
                    read_var_uint(input)?
                } else {
                    0
                };
                let projection_version = if flags & 4 != 0 { read_byte(input)? } else { 0 };
                let bytes = read_var_uint(input)?;
                let raw_bytes = read_var_uint(input)?;
                let marks_bytes = read_var_uint(input)?;
                let projection_rows = if version >= 9 {
                    read_var_uint(input)?
                } else {
                    0
                };
                let projection_input_rows = if version >= 9 {
                    read_var_uint(input)?
                } else {
                    0
                };
                let invalid = (0..count(input)?)
                    .map(|_| read_var_uint(input))
                    .collect::<Result<Vec<_>>>()?;
                if invalid.windows(2).any(|w| w[0] >= w[1])
                    || indexes.iter().any(|m: &IndexMeta| m.id == id)
                {
                    return Err(Error::format("invalid data skipping index record"));
                }
                indexes.push(IndexMeta {
                    id,
                    bytes,
                    raw_bytes,
                    marks_bytes,
                    invalid,
                    projection_rows,
                    projection_input_rows,
                    separated_granules,
                    projection_version,
                    default_revision,
                });
            }
        }
        let mut rules = Vec::new();
        for _ in 0..count(input)? {
            rules.push(read_range(input)?);
        }
        let mut ttl_columns = Vec::new();
        for _ in 0..count(input)? {
            let column = read_string(input)?;
            let expired = match read_byte(input)? {
                0 => false,
                1 => true,
                _ => return Err(Error::format("invalid TTL column state")),
            };
            ttl_columns.push(TtlColumnRange {
                column,
                expired,
                range: read_range(input)?,
            });
        }
        let ttl = PartTtl {
            rules,
            columns: ttl_columns,
            codec: read_string(input)?,
            disk: read_string(input)?,
        };
        if primary_len > key_columns.len()
            || deleted > rows
            || granularity == 0
            || (version < 11 && granules != rows.div_ceil(granularity))
        {
            return Err(Error::format("the meta record is malformed"));
        }
        let mut meta = PartMeta {
            rows,
            key_stats: Arc::from([]),
            granularity,
            granule_ends: None,
            granules,
            deleted,
            bytes,
            modified,
            patch_bytes,
            key_columns,
            primary_len,
            primary_bytes,
            primary_pages: Vec::new(),
            columns,
            indexes,
            ttl,
            partition: crate::partition::PartPartitionMeta::default(),
            min_key: Vec::new(),
            max_key: Vec::new(),
        };
        if rows > 0 {
            let types = meta.primary_types()?;
            meta.min_key = types
                .iter()
                .map(|ty| read_value(ty, input))
                .collect::<Result<Vec<_>>>()?;
            meta.max_key = types
                .iter()
                .map(|ty| read_value(ty, input))
                .collect::<Result<Vec<_>>>()?;
        }
        if version >= 8 {
            let pages = count(input)?;
            if pages > 0 {
                if pages as u64 > granules || primary_len == 0 {
                    return Err(Error::format("invalid primary index page count"));
                }
                let types = meta.primary_types()?;
                for page in 0..pages {
                    let granule = read_var_uint(input)?;
                    let offset = read_var_uint(input)?;
                    if offset >= primary_bytes
                        || granule >= granules
                        || (page == 0 && (offset != 0 || granule != 0))
                        || meta
                            .primary_pages
                            .last()
                            .is_some_and(|prev| prev.offset >= offset || prev.granule >= granule)
                    {
                        return Err(Error::format("invalid primary index page offset"));
                    }
                    let first = types
                        .iter()
                        .map(|ty| read_value(ty, input))
                        .collect::<Result<Vec<_>>>()?;
                    meta.primary_pages.push(PrimaryPage {
                        granule,
                        offset,
                        first,
                    });
                }
            }
        }
        if version >= 11 {
            let ends = count(input)?;
            if ends != 0 {
                if ends as u64 != granules {
                    return Err(Error::format("invalid variable granule count"));
                }
                let mut lengths = Vec::with_capacity(ends as usize);
                let mut first = 0u64;
                for _ in 0..ends {
                    let length = read_var_uint(input)?;
                    if length == 0 || length > granularity {
                        return Err(Error::format("invalid variable granule length"));
                    }
                    first = first
                        .checked_add(length)
                        .filter(|end| *end <= rows)
                        .ok_or_else(|| Error::format("variable granules extend past the part"))?;
                    lengths.push(first);
                }
                if first != rows {
                    return Err(Error::format("variable granules do not cover the part"));
                }
                meta.granule_ends = Some(lengths.into());
            }
            if granularity == 0 || (ends == 0 && granules != rows.div_ceil(granularity)) {
                return Err(Error::format("invalid granule layout"));
            }
            let layout = GranuleMap {
                rows,
                step: granularity,
                ends: meta.granule_ends.as_deref().unwrap_or_default(),
            };
            for column in &mut meta.columns {
                let entries = count(input)?;
                if entries == 0 {
                    continue;
                }
                if column.expired || column.ty != DataType::String || column.streams.len() != 1 {
                    return Err(Error::format(
                        "sparse String marks belong to a non-String stream",
                    ));
                }
                let stream = &column.streams[0];
                let mut previous_offset = 0;
                for _ in 0..entries {
                    let granule = read_var_uint(input)?;
                    if granule >= granules
                        || column
                            .string_marks
                            .last()
                            .is_some_and(|mark| mark.granule >= granule)
                    {
                        return Err(Error::format("invalid sparse String granule"));
                    }
                    let size = (layout.rows(granule) - 1) / STRING_MARK_ROWS;
                    if size == 0 || size > input.len() {
                        return Err(Error::format("invalid sparse String marks count"));
                    }
                    let mut offsets = Vec::with_capacity(size);
                    for _ in 0..size {
                        let offset = read_var_uint(input)?;
                        if offset <= previous_offset || offset >= stream.bytes {
                            return Err(Error::format("invalid sparse String block offset"));
                        }
                        previous_offset = offset;
                        offsets.push(offset);
                    }
                    column.string_marks.push(StringMarks { granule, offsets });
                }
            }
        }
        if version >= 12 {
            let prefixes = count(input)?;
            if prefixes > STATS_PREFIXES.min(primary_len) as u64 {
                return Err(Error::format("invalid key statistics prefix count"));
            }
            let mut stats = Vec::with_capacity(prefixes as usize);
            for _ in 0..prefixes {
                let distinct = read_var_uint(input)?;
                let entries = count(input)?;
                if distinct == 0 || distinct > rows || entries > STATS_HOT_KEYS as u64 {
                    return Err(Error::format("invalid key statistics"));
                }
                let mut hot = Vec::with_capacity(entries as usize);
                for _ in 0..entries {
                    let (bytes, tail) = input
                        .split_at_checked(8)
                        .ok_or_else(|| Error::format("truncated key fingerprint"))?;
                    let key = u64::from_le_bytes(bytes.try_into().expect("eight bytes"));
                    *input = tail;
                    let frequency = read_var_uint(input)?;
                    if frequency <= 1 || frequency > rows {
                        return Err(Error::format("invalid key frequency"));
                    }
                    hot.push((key, frequency));
                }
                stats.push(PrefixStats { distinct, hot });
            }
            meta.key_stats = stats.into();
        }
        if version >= 13 {
            for column in &mut meta.columns {
                match read_byte(input)? {
                    0 => {}
                    1 if matches!(
                        column.ty,
                        DataType::UInt64 | DataType::Int64 | DataType::Float64
                    ) =>
                    {
                        let (bytes, tail) = input
                            .split_at_checked(16)
                            .ok_or_else(|| Error::format("truncated numeric column bounds"))?;
                        *input = tail;
                        let bounds = [
                            u64::from_le_bytes([
                                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5],
                                bytes[6], bytes[7],
                            ]),
                            u64::from_le_bytes([
                                bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13],
                                bytes[14], bytes[15],
                            ]),
                        ];
                        let valid = match column.ty {
                            DataType::UInt64 => bounds[0] <= bounds[1],
                            DataType::Int64 => (bounds[0] as i64) <= bounds[1] as i64,
                            _ => f64::from_bits(bounds[0]) <= f64::from_bits(bounds[1]),
                        };
                        if !valid {
                            return Err(Error::format("invalid numeric column bounds"));
                        }
                        // Earlier floating-point bounds do not record which signed zero was first.
                        if version >= 14
                            || column.ty != DataType::Float64
                            || bounds.iter().all(|&v| f64::from_bits(v) != 0.0)
                        {
                            column.bounds = Some(bounds);
                        }
                        if version >= 15 {
                            match read_byte(input)? {
                                0 => {}
                                1 => {
                                    let positions = [read_var_uint(input)?, read_var_uint(input)?];
                                    if positions.iter().any(|&r| r >= rows) {
                                        return Err(Error::format(
                                            "numeric extremum row outside part",
                                        ));
                                    }
                                    column.bound_rows = Some(positions);
                                }
                                _ => {
                                    return Err(Error::format("invalid numeric extremum row flag"));
                                }
                            }
                        }
                    }
                    _ => return Err(Error::format("invalid numeric column bounds flag")),
                }
            }
        }
        if version >= 16 {
            for column in &mut meta.columns {
                let period = read_var_uint(input)?;
                if period > MAX_CYCLE_ROWS as u64
                    || period > rows
                    || (period != 0 && column.ty != DataType::String)
                {
                    return Err(Error::format("invalid String cycle length"));
                }
                let mut available = MAX_CYCLE_BYTES;
                for _ in 0..period {
                    let len = read_var_uint(input)?;
                    if len > available as u64 || len > input.len() as u64 {
                        return Err(Error::format("invalid String cycle value length"));
                    }
                    let (value, rest) = input.split_at(len as usize);
                    *input = rest;
                    column.string_cycle.push(value.to_vec());
                    available -= value.len();
                }
            }
        }
        if version >= 17 {
            let pid = read_string(input)?;
            if !crate::partition::PartitionId::is_valid_canonical(&pid) {
                return Err(Error::format("invalid partition_id in meta"));
            }
            let pval = read_string(input)?;
            let pv_count = count(input)?;
            let mut pvalues = Vec::with_capacity(pv_count as usize);
            let mut ptypes = Vec::with_capacity(pv_count as usize);
            for _ in 0..pv_count {
                let ty = DataType::from_name(&read_string(input)?).map_err(|e| {
                    Error::format(format!("invalid partition value type: {}", e.message()))
                })?;
                let val = read_value(&ty, input)?;
                ptypes.push(ty);
                pvalues.push(val);
            }
            let mm_count = count(input)?;
            let mut col_minmax = Vec::with_capacity(mm_count as usize);
            let mut col_types = Vec::with_capacity(mm_count as usize);
            for _ in 0..mm_count {
                let ty = DataType::from_name(&read_string(input)?).map_err(|e| {
                    Error::format(format!("invalid partition column type: {}", e.message()))
                })?;
                let min = match read_byte(input)? {
                    0 => None,
                    1 => Some(read_value(&ty, input)?),
                    _ => return Err(Error::format("invalid partition min flag")),
                };
                let max = match read_byte(input)? {
                    0 => None,
                    1 => Some(read_value(&ty, input)?),
                    _ => return Err(Error::format("invalid partition max flag")),
                };
                col_types.push(ty);
                col_minmax.push((min, max));
            }
            meta.partition = crate::partition::PartPartitionMeta {
                partition_id: crate::partition::PartitionId::from_canonical(&pid),
                partition_value: Arc::from(pval),
                partition_values: pvalues.into(),
                partition_value_types: ptypes.into(),
                col_minmax: col_minmax.into(),
                col_minmax_types: col_types.into(),
            };
        }
        if version >= 18 {
            for column in &mut meta.columns {
                if column.expired && !column.streams.is_empty() {
                    return Err(Error::format("expired column cannot have streams"));
                }
                for stream in &mut column.streams {
                    stream.dict_bytes = read_var_uint(input)?;
                }
            }
        }
        if !input.is_empty() {
            return Err(Error::format("the meta record is malformed"));
        }
        Ok(meta)
    }
}

/** Append one rule identity and its optional signed nanosecond bounds. */
fn write_range(range: &TtlRange, out: &mut Vec<u8>) {
    write_string(&range.id, out);
    for instant in [range.min, range.max] {
        match instant {
            Some(instant) => {
                out.push(1);
                out.extend_from_slice(&instant.to_le_bytes());
            }
            None => out.push(0),
        }
    }
}

/** Read one rule identity and its optional signed nanosecond bounds. */
fn read_range(input: &mut &[u8]) -> Result<TtlRange> {
    let id = read_string(input)?;
    let mut bounds = [None, None];
    for bound in &mut bounds {
        *bound = match read_byte(input)? {
            0 => None,
            1 => {
                if input.len() < 16 {
                    return Err(Error::format("the meta record ends inside a TTL bound"));
                }
                let (bytes, rest) = input.split_at(16);
                *input = rest;
                Some(i128::from_le_bytes(bytes.try_into().expect("16 bytes")))
            }
            _ => return Err(Error::format("invalid optional TTL bound")),
        };
    }
    Ok(TtlRange {
        id,
        min: bounds[0],
        max: bounds[1],
    })
}

/** Read a generation or schema identity. */
fn read_identity(input: &mut &[u8]) -> Result<u128> {
    Ok(u128::from_le_bytes(
        input
            .split_off(..16)
            .ok_or_else(|| Error::format("truncated index identity"))?
            .try_into()
            .expect("16 bytes"),
    ))
}

/** Read one byte or report a truncated metadata record. */
fn read_byte(input: &mut &[u8]) -> Result<u8> {
    let (&byte, rest) = input
        .split_first()
        .ok_or_else(|| Error::format("the meta record ends inside a flag"))?;
    *input = rest;
    Ok(byte)
}

/** Append `text` as a VarUInt length and its bytes. */
fn write_string(text: &str, out: &mut Vec<u8>) {
    write_var_uint(text.len() as u64, out);
    out.extend_from_slice(text.as_bytes());
}

/** Read a string [`write_string`] wrote. */
fn read_string(input: &mut &[u8]) -> Result<String> {
    let len = read_var_uint(input)?;
    if len > input.len() as u64 {
        return Err(Error::format("the meta record ends inside a string"));
    }
    let (bytes, rest) = input.split_at(len as usize);
    *input = rest;
    String::from_utf8(bytes.to_vec())
        .map_err(|_| Error::format("a string of the meta record is not UTF-8"))
}

/** Read a count of entries that follow, each at least one byte. */
fn count(input: &mut &[u8]) -> Result<u64> {
    let n = read_var_uint(input)?;
    if n > input.len() as u64 {
        return Err(Error::format(format!(
            "{n} entries in {} bytes of the meta record",
            input.len()
        )));
    }
    Ok(n)
}

/** Read a length that indexes memory. */
fn read_index(input: &mut &[u8]) -> Result<usize> {
    usize::try_from(read_var_uint(input)?)
        .map_err(|_| Error::format("a length of the meta record is too large"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_files::MemFiles;
    use coordinator_types::ErrorCode;

    fn meta() -> PartMeta {
        PartMeta {
            rows: 10,
            key_stats: Default::default(),
            granularity: 4,
            granule_ends: None,
            granules: 3,
            deleted: 2,
            bytes: 200,
            modified: 1_767_225_600,
            patch_bytes: 0,
            indexes: vec![IndexMeta {
                id: 34,
                bytes: 16,
                raw_bytes: 30,
                marks_bytes: 48,
                invalid: vec![1, 2],
                projection_rows: 0,
                projection_input_rows: 0,
                separated_granules: 0,
                projection_version: 0,
                default_revision: Some(67),
            }],
            key_columns: vec!["a".into()],
            primary_len: 1,
            primary_bytes: 40,
            primary_pages: Vec::new(),
            partition: Default::default(),
            columns: vec![ColumnMeta {
                name: "a".into(),
                ty: DataType::from_name("Nullable(String)").unwrap(),
                expired: false,
                marks_bytes: 109,
                bounds: None,
                bound_rows: None,
                string_cycle: Vec::new(),
                string_marks: Vec::new(),
                streams: vec![
                    StreamMeta {
                        path: "null".into(),
                        bytes: 20,
                        uncompressed_bytes: 100,
                        dict_bytes: 0,
                    },
                    StreamMeta {
                        path: String::new(),
                        bytes: 31,
                        uncompressed_bytes: 200,
                        dict_bytes: 0,
                    },
                ],
            }],
            ttl: Default::default(),
            min_key: vec![Value::string("a")],
            max_key: vec![Value::string("z")],
        }
    }

    #[test]
    fn a_meta_file_round_trips_and_detects_damage() {
        let files = MemFiles::new();
        files.create_dir("1/p").unwrap();
        let len = meta().write(&files, "1/p", true).unwrap();
        assert_eq!(PartMeta::read_sized(&files, "1/p").unwrap(), (meta(), len));
        let file = files.open("1/p/meta").unwrap();
        assert_eq!(file.len().unwrap(), len);
        let mut byte = [0];
        file.read_exact_at(&mut byte, len - 1).unwrap();
        file.write_all_at(&[byte[0] ^ 1], len - 1).unwrap();
        assert_eq!(
            PartMeta::read(&files, "1/p").unwrap_err().error_code(),
            ErrorCode::ChecksumDoesntMatch
        );
        let bytes = meta().encode().unwrap();
        for cut in 0..bytes.len() {
            assert_eq!(
                PartMeta::decode(&bytes[..cut]).unwrap_err().error_code(),
                ErrorCode::FormatError,
                "{cut}"
            );
        }
    }

    #[test]
    fn a_part_of_no_rows_records_no_key() {
        let empty = PartMeta {
            rows: 0,
            key_stats: Default::default(),
            granules: 0,
            deleted: 0,
            min_key: Vec::new(),
            max_key: Vec::new(),
            ..meta()
        };
        assert_eq!(PartMeta::decode(&empty.encode().unwrap()).unwrap(), empty);
    }
}
