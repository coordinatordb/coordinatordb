/*! Engine-neutral scans, column parts, append streams, and mutations. */
use crate::{
    Bm25TermStats, MaintenanceBudget, MaintenanceTask, MutationBody, MutationInfo, NewMutation,
    PendingMutation, PinnedTableSnapshot, ReadCtx, RuntimeFilter, WriteCtx,
};
use coordinator_catalog::{Capability, IndexDef, TableDef};
use coordinator_columns::{Block, BlockSchema};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value};
use std::sync::Arc;

/** Binding of one shared [`RuntimeFilter`] to a logical column position on a table scan. */
#[derive(Debug, Clone)]
pub struct RuntimeFilterBinding {
    /** 0-based column position in `TableDef::columns`. */
    pub column: usize,
    /** Shared lock-free filter populated by an upstream join build side. */
    pub filter: Arc<RuntimeFilter>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ScanRequest<'a> {
    pub columns: Option<&'a [usize]>,
    pub prewhere: Option<&'a coordinator_expr::EvalExpr>,
    /** Only NULL flags are observable for these columns. */
    pub null_maps: &'a [usize],
    /** Plain strings whose consumer can reuse values across verified repeating rows. */
    pub lengths: &'a [usize],
    pub indexes: &'a [crate::IndexFilter],
    pub key_ranges: &'a [KeyRange<'a>],
    /** Conservative partition-level predicates evaluated against part metadata before opening files. */
    pub partition_filter: &'a [PartitionPredicate],
    pub projection_ranges: &'a [ProjectionRange<'a>],
    pub vector: Option<VectorScan<'a>>,
    pub text: Option<TextScan<'a>>,
    pub qbit: Option<QBitScan<'a>>,
    /** Keep adaptive read-ahead for ranges supplied by a join's probe keys. */
    pub probe_read_ahead: bool,
    /**
     * Append a hidden `UInt128` column at index `def.columns.len()` carrying each row's
     * [`RowLocator`] packed via [`RowLocator::to_u128`].
     */
    pub include_row_locator: bool,
    /** Conservative join runtime filters evaluated at part, granule, and row level. */
    pub runtime_filters: &'a [RuntimeFilterBinding],
    /** Optional lock-free telemetry collector populated when `EXPLAIN ANALYZE` is active. */
    pub metrics: Option<&'a Arc<crate::ScanMetrics>>,
    /**
     * Whether the engine should perform read-time merge folding (`FINAL` / `read_merged_final`)
     * across all active parts per partition.
     */
    pub final_merge: bool,
}

/** One conservative predicate tested against a part's partition metadata before opening any files. */
#[derive(Debug, Clone, PartialEq)]
pub enum PartitionPredicate {
    /** Exact comparison against the `item`-th evaluated value of the table's `PARTITION BY` tuple. */
    KeyItem {
        item: usize,
        op: coordinator_types::ComparisonOp,
        value: Value,
    },
    /** Membership (`IN (...)`) against the `item`-th evaluated value of `PARTITION BY`. */
    KeyItemIn { item: usize, values: Vec<Value> },
    /** `IS NULL` / `IS NOT NULL` against the `item`-th evaluated value of `PARTITION BY`. */
    KeyItemNull { item: usize, is_null: bool },
    /** Range comparison against the observed `[min, max]` of the `col_slot`-th column in `partition_key.columns`. */
    ColumnMinMax {
        col_slot: usize,
        op: coordinator_types::ComparisonOp,
        value: Value,
    },
    /** Membership (`IN (...)`) checked against the observed `[min, max]` of the `col_slot`-th partition column. */
    ColumnIn { col_slot: usize, values: Vec<Value> },
    /** Disjunction (`OR`): keep the part if any branch may match. */
    Or(Vec<Vec<PartitionPredicate>>),
}

/** Bounds on the ordered keys of one projection generation. */
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionRange<'a> {
    pub id: u128,
    pub ranges: Vec<KeyRange<'a>>,
}

/** A base block or partial aggregate rows in the declared key and aggregate order. */
pub enum ProjectionBatch {
    Base(Block),
    Groups { id: u128, rows: Vec<Row> },
}

pub trait ProjectionGroups {
    fn next(&mut self) -> Result<Option<ProjectionBatch>>;
}

/** A full-text probe evaluated against immutable index blocks in one statement snapshot. */
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TextScan<'a> {
    pub index: u128,
    pub query: &'a str,
    pub candidates: u64,
    /** Optional cluster-wide BM25 corpus statistics overriding local segment/shard IDF. */
    pub global_stats: Option<&'a Bm25TermStats>,
}

/** Owned full-text probe shared by query workers after statement-constant evaluation. */
#[derive(Debug, Clone, PartialEq)]
pub struct OwnedTextScan {
    pub index: u128,
    pub query: String,
    pub candidates: u64,
    /** Optional cluster-wide BM25 corpus statistics overriding local segment/shard IDF. */
    pub global_stats: Option<Arc<Bm25TermStats>>,
}

impl OwnedTextScan {
    /** Clone a borrowed [`TextScan`] into an owned handle suitable for parallel workers. */
    pub fn from_borrowed(scan: TextScan<'_>) -> Self {
        Self {
            index: scan.index,
            query: scan.query.to_owned(),
            candidates: scan.candidates,
            global_stats: scan.global_stats.cloned().map(Arc::new),
        }
    }

    pub fn borrowed(&self) -> TextScan<'_> {
        TextScan {
            index: self.index,
            query: &self.query,
            candidates: self.candidates,
            global_stats: self.global_stats.as_deref(),
        }
    }
}

/** A nearest-neighbor probe evaluated by an engine that owns the requested index generation. */
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VectorScan<'a> {
    pub index: u128,
    pub reference: &'a Value,
    pub reference_type: &'a coordinator_types::DataType,
    pub candidates: u64,
    pub expansion_search: u64,
    /** Bypass HNSW and score every row admitted by key and skipping indexes. */
    pub exact: bool,
}

/** Owned vector probe shared by query workers after statement-constant evaluation. */
#[derive(Debug, Clone, PartialEq)]
pub struct OwnedVectorScan {
    pub index: u128,
    pub reference: Value,
    pub reference_type: coordinator_types::DataType,
    pub candidates: u64,
    pub expansion_search: u64,
    pub exact: bool,
}

impl OwnedVectorScan {
    pub fn from_borrowed(scan: VectorScan<'_>) -> Self {
        Self {
            index: scan.index,
            reference: scan.reference.clone(),
            reference_type: scan.reference_type.clone(),
            candidates: scan.candidates,
            expansion_search: scan.expansion_search,
            exact: scan.exact,
        }
    }

    pub fn borrowed(&self) -> VectorScan<'_> {
        VectorScan {
            index: self.index,
            reference: &self.reference,
            reference_type: &self.reference_type,
            candidates: self.candidates,
            expansion_search: self.expansion_search,
            exact: self.exact,
        }
    }
}

/** A minimum or maximum key and, optionally, the column returned at its first occurrence. */
#[derive(Debug, Clone, Copy)]
pub struct Extremum {
    pub key: usize,
    pub maximum: bool,
    pub argument: Option<usize>,
}

/** A physical row in the immutable part snapshot held by one scan. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowAddress {
    pub part: usize,
    pub row: u64,
}

/**
 * Opaque physical identifier of one row within a scan's pinned table snapshot.
 *
 * Storage engines pack their native container and physical row offset into `(container, row)`:
 * - `MemoryStore`: `(block_id, row_in_block)`
 * - `ColumnStore`: `(part_index_in_snapshot, physical_row_in_part)`
 *
 * A `RowLocator` is valid only against the exact [`StorageTable`] snapshot that emitted it
 * during the same statement.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowLocator {
    pub container: u64,
    pub row: u64,
}

impl RowLocator {
    /** Construct a locator from its engine-specific `(container, row)` coordinates. */
    #[inline]
    pub const fn new(container: u64, row: u64) -> Self {
        Self { container, row }
    }

    /** Pack into a fixed-width `u128` suitable for a `UInt128` execution column. */
    #[inline]
    pub const fn to_u128(self) -> u128 {
        ((self.container as u128) << 64) | (self.row as u128)
    }

    /** Unpack a `u128` produced by [`Self::to_u128`]. */
    #[inline]
    pub const fn from_u128(packed: u128) -> Self {
        Self {
            container: (packed >> 64) as u64,
            row: packed as u64,
        }
    }
}

/**
 * One row-addressed update staged against a pinned table snapshot.
 *
 * Engines that support sparse column patches (`ColumnStore`) update only `updated_columns`
 * when no sorting-key or unstored column is touched, and fall back to atomic delete + append
 * using `new_row` otherwise.
 */
#[derive(Debug, Clone)]
pub struct RowUpdate {
    /** Physical row location returned by a scan with `ScanRequest::include_row_locator`. */
    pub locator: RowLocator,
    /** Sorted, unique logical column positions modified by this update. */
    pub updated_columns: Vec<usize>,
    /** Complete logical row after assignments, generated-column fills, and CHECK validation. */
    pub new_row: Row,
}

pub use AddressedRows as VectorMaterialization;
pub use RowAddress as VectorAddress;

/** One exact-scored candidate and the dependency row requested for post-filtering. */
#[derive(Debug, Clone)]
pub struct VectorCandidate {
    pub address: VectorAddress,
    pub distance: f64,
    pub row: Row,
}

pub trait VectorCandidateCursor: Send {
    fn next_candidate(&mut self) -> Result<Option<VectorCandidate>>;
}

pub trait AddressedRows: Send {
    fn next_addressed_row(&mut self) -> Result<Option<(RowAddress, Row)>>;
}

/** Vector tasks that can return addresses before full-row materialization. */
pub trait VectorScanMorsels: ScanMorsels {
    fn open_candidates(
        &self,
        morsel: usize,
        filter_columns: &[usize],
        memory: &coordinator_memory::MemoryTracker,
    ) -> Result<Box<dyn VectorCandidateCursor + '_>>;

    fn materialize(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        memory: &coordinator_memory::MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>>;

    fn rows_after_filter(&self, rows: u64);

    /** The next per-block ANN candidate limit, or `None` when every graph is exhausted. */
    fn next_candidate_limit(&self) -> Option<u64> {
        None
    }

    /** Whether this candidate source has already verified the query filter predicate inline. */
    fn inline_filter_applied(&self) -> bool {
        false
    }

    /**
     * Map a snapshot-local [`VectorAddress`] emitted by `open_candidates` to its persistent
     * [`RowLocator`] within the table's pinned snapshot.
     *
     * # Returns
     *
     * `Some(locator)` when the engine supports two-phase locator fetches, or `None` otherwise.
     */
    fn row_locator(&self, _address: VectorAddress) -> Option<RowLocator> {
        None
    }

    fn materialization_granules(&self, addresses: &[VectorAddress]) -> u64;
}

/** A bounded sort reads key columns first and fetches output rows from the same snapshot. */
pub trait RankedScan: Send + Sync {
    /** Count parts by the layout selected for their bounded sort. */
    fn projection_layouts(&self) -> Vec<(Option<u128>, u64)> {
        Vec::new()
    }
    fn lanes(&self, workers: usize) -> usize;
    /** Whether the storage reader can skip blocks using a leading-key threshold. */
    fn uses_threshold(&self) -> bool {
        false
    }
    fn visit(
        &self,
        lane: usize,
        lanes: usize,
        memory: &coordinator_memory::MemoryTracker,
        visitor: &mut dyn RankVisitor,
    ) -> Result<()>;
    /** Fetch selected payload columns in the order of their snapshot addresses. */
    fn fetch_block(
        &self,
        addresses: &[RowAddress],
        columns: &[usize],
        schema: Arc<BlockSchema>,
        memory: &coordinator_memory::MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Block>;
}

/** How rows within a candidate block follow the requested ordering. */
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RankTraversal {
    Unordered,
    Forward,
    Reverse,
}

pub trait RankVisitor {
    /** Whether the caller has stopped this rank traversal before producing a result. */
    fn stopped(&self) -> bool {
        false
    }

    /** Leading key of a worst retained row from any full candidate heap. */
    fn threshold(&self) -> Option<Value> {
        None
    }

    /** Rows whose leading key is at least as competitive as the supplied threshold. */
    fn leading_rows(
        &self,
        column: &coordinator_columns::Column,
        threshold: &Value,
    ) -> Result<coordinator_columns::RowSelection>;

    fn check(&self) -> Result<()>;
    /** An inclusive best possible key, with its earliest possible address for equal keys. */
    fn competitive(&self, bound: &[Value], address: RowAddress) -> bool;
    fn block(
        &mut self,
        block: &Block,
        part: usize,
        first: u64,
        visible: &coordinator_columns::RowSelection,
        traversal: RankTraversal,
    ) -> Result<()>;
}

/** A bounded top-k scan over selected QBit planes. */
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QBitScan<'a> {
    pub column: usize,
    pub reference: &'a Value,
    pub metric: coordinator_types::VectorMetric,
    pub precision: u32,
    pub used_dims: usize,
    pub candidates: u64,
}
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KeyRange<'a> {
    pub low: Option<KeyPrefix<'a>>,
    pub high: Option<KeyPrefix<'a>>,
}
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KeyPrefix<'a> {
    pub values: &'a [Value],
    pub inclusive: bool,
}
/** Commands that still affect at least one active part when it is read. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OnReadCounts {
    pub data: u64,
    pub columns: u64,
    pub metadata: u64,
}

/** Selection of metadata statistics requested from [`StorageTable::statistics`]. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatsRequest {
    /** Populate table-level row count (and total bytes when available). */
    pub rows: bool,
    /** Populate per-column statistics in [`TableStats::columns`]. */
    pub columns: bool,
}

impl StatsRequest {
    /** Request only table-level row/byte counts without reading per-column metadata. */
    #[inline]
    pub const fn rows_only() -> Self {
        Self {
            rows: true,
            columns: false,
        }
    }

    /** Request table-level counts together with per-column statistics. */
    #[inline]
    pub const fn with_columns() -> Self {
        Self {
            rows: true,
            columns: true,
        }
    }
}

/** Per-column metadata statistics returned in [`TableStats::columns`]. */
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColumnStats {
    /** 0-based column index in `TableDef::columns`. */
    pub column: usize,
    /** Observed or estimated number of NULL values in this column. */
    pub null_count: Option<u64>,
    /** Observed or estimated number of distinct non-NULL values (NDV). */
    pub distinct_count: Option<u64>,
    /** Observed minimum non-NULL value across active data. */
    pub min_value: Option<Value>,
    /** Observed maximum non-NULL value across active data. */
    pub max_value: Option<Value>,
    /** Estimated average uncompressed width of one value in bytes. */
    pub avg_byte_width: Option<u32>,
}

/** Table-level and optional per-column metadata statistics returned by [`StorageTable::statistics`]. */
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableStats {
    pub rows: Option<u64>,
    pub total_bytes: Option<u64>,
    pub columns: Vec<ColumnStats>,
}

/** Granules admitted before and after one data skipping index in a table scan. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexPruning {
    pub name: String,
    pub before: u64,
    pub after: u64,
}
/** One rule's canonical expression and its known expiration range in nanoseconds. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TtlRangeInfo {
    /** The canonical lifecycle expression. */
    pub expression: String,
    /** Earliest expiration, absent for an all-NULL range. */
    pub min: Option<i128>,
    /** Latest expiration, absent for an all-NULL range. */
    pub max: Option<i128>,
}

/** Lifecycle ranges exposed by one part without storage-specific types. */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TtlPartInfo {
    /** The first unconditional row deletion rule. */
    pub delete: Option<TtlRangeInfo>,
    /** Conditional row deletion rules. */
    pub rows_where: Vec<TtlRangeInfo>,
    /** Disk and volume move rules. */
    pub moves: Vec<TtlRangeInfo>,
    /** Recompression rules. */
    pub recompression: Vec<TtlRangeInfo>,
    /** Rollup rules. */
    pub group_by: Vec<TtlRangeInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartInfo {
    /** Canonical filesystem-safe partition identifier (`all` for unpartitioned tables). */
    pub partition_id: String,
    /** Human-readable partition key value (`tuple()` for unpartitioned tables). */
    pub partition_value: String,
    /** The part's name, also its directory's: `<partition_id>_<min block>_<max block>_<level>[_<mutation>]`. */
    pub name: String,
    /** The rows the part holds, the ones a `DELETE` removed included. */
    pub rows: u64,
    /** The total size of the part's files, in bytes. */
    pub bytes_on_disk: u64,
    /** How many merges deep the part is: 0 for a part an `INSERT` wrote. */
    pub level: u32,
    /** The first and last insert block the part's rows come from. */
    pub min_block_number: u64,
    pub max_block_number: u64,
    /** The part's granules, one mark each. */
    pub marks: u64,
    /** When the statement that wrote the part published it, in seconds since the Unix epoch. */
    pub modification_time: u64,
    /** A `DELETE` removed rows of the part, which a mask hides until a merge drops them. */
    pub has_lightweight_delete: bool,
    /** The part's directory, relative to the database's `tables/` directory. */
    pub dir: String,
    /** The table reads the part; otherwise it was replaced, and waits to be removed. */
    pub active: bool,
    /** When the part was replaced, in seconds since the Unix epoch; 0 for an active part. */
    pub remove_time: u64,
    /** The version of the part's data: its mutation, or else its first block. */
    pub data_version: u64,
    /** The part-list reference and every live read or background lease. */
    pub reference_count: u32,
    /** The block codec recorded in the part metadata. */
    pub compression_codec: String,
    /** The configured disk holding the part. */
    pub disk_name: String,
    /** Lifecycle ranges known for this part. */
    pub ttl: TtlPartInfo,
}

/**
 * The sizes of one part's files, from the part's own metadata
 * ([`StorageTable::part_sizes`]): the size columns of `system.data_parts`, and per column the
 * part's share of the size columns of `system.column_catalog`.
 *
 * # Examples
 *
 * ```
 * use coordinator_storage::{ColumnSizes, PartSizes};
 *
 * let sizes = PartSizes {
 *     data_compressed_bytes: 120,
 *     marks_bytes: 48,
 *     primary_key_bytes: 8,
 *     files: 5,
 *     columns: vec![ColumnSizes {
 *         column: 0,
 *         data_compressed_bytes: 120,
 *         data_uncompressed_bytes: 120,
 *         marks_bytes: 48,
 *     }],
 *     ..Default::default()
 * };
 * assert_eq!(sizes.columns.iter().map(|c| c.data_compressed_bytes).sum::<u64>(), sizes.data_compressed_bytes);
 * ```
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartSizes {
    /** The bytes of the columns' data files (`data_compressed_bytes`). */
    pub data_compressed_bytes: u64,
    /** The stream bytes before compression, excluding marks and indexes. */
    pub data_uncompressed_bytes: u64,
    /** The bytes of the columns' marks files (`marks_bytes`). */
    pub marks_bytes: u64,
    /** The bytes of the primary index file (`primary_key_size`). */
    pub primary_key_bytes: u64,
    /** Catalog projections materialized in this part. */
    pub projection_names: Vec<String>,
    /** Compressed bytes of data skipping index blocks. */
    pub skipping_index_bytes: u64,
    /** Decoded payload bytes of those index blocks. */
    pub skipping_index_uncompressed_bytes: u64,
    /** Bytes used to locate the individual index blocks. */
    pub skipping_index_mark_bytes: u64,
    /** The files in the part's directory (`files`). */
    pub files: u64,
    /** Each stored column's files, in column order. */
    pub columns: Vec<ColumnSizes>,
}

/** The files of one column in one part ([`PartSizes::columns`]). */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ColumnSizes {
    /** The column's position in the table's columns. */
    pub column: usize,
    /** The bytes of its data files: one per stream (values, null map, offsets). */
    pub data_compressed_bytes: u64,
    /** The bytes of those streams before compression. */
    pub data_uncompressed_bytes: u64,
    /** The bytes of its marks file. */
    pub marks_bytes: u64,
}

/**
 * A stream of rows from a scan, one per call, in the order the request asked for. A
 * cursor reads as it goes and never holds the table.
 */
pub trait ScanCursor {
    /** Physical sorting-key columns when this scan emits a globally ordered stream. */
    fn sorting_key(&self) -> Option<&[usize]> {
        None
    }

    /**
     * The next row, or `None` once the scan is done.
     *
     * # Errors
     *
     * The engine's read errors: `IO_ERROR` from storage, `FORMAT_ERROR` (or
     * `CHECKSUM_DOESNT_MATCH`, `CANNOT_DECOMPRESS`) for stored data that is not what it
     * should be.
     */
    fn next_row(&mut self) -> Result<Option<Row>>;

    /** Return the next bounded block, using the supplied plan-register schema. */
    fn next_block(&mut self, schema: &Arc<BlockSchema>) -> Result<Option<Block>> {
        let mut rows = Vec::with_capacity(65_536);
        while rows.len() < 65_536 {
            match self.next_row()? {
                Some(row) => rows.push(row),
                None => break,
            }
        }
        if rows.is_empty() {
            return Ok(None);
        }
        Ok(Some(Block::from_rows(Arc::clone(schema), rows)?))
    }

    /**
     * Consume the rest of the scan and return how many rows it would still yield. The
     * default pulls and drops them; an engine that knows the count without reading the
     * rows returns it directly, but never a different number.
     *
     * # Errors
     *
     * The errors of [`ScanCursor::next_row`].
     */
    fn count(&mut self) -> Result<u64> {
        let mut n = 0;
        while self.next_row()?.is_some() {
            n += 1;
        }
        Ok(n)
    }
}

/**
 * A scan split into parts, morsels, that threads read at once: what
 * [`StorageTable::parallel_scan`] returns. Its morsels, read one after another in index
 * order, return exactly the rows of the one scan it splits, in that scan's order; each
 * morsel is sized by candidate rows. Filtering may leave a morsel with fewer rows or none.
 *
 * It owns what it reads (the table's files, its definition, the state its snapshot
 * names), so it may outlive the statement's borrow of the table and go to other threads;
 * whoever holds it keeps the statement's snapshot pinned until it is dropped.
 *
 * # Examples
 *
 * ```ignore
 * let morsels = table.parallel_scan(ctx, &ScanRequest::default(), 163_840)?.expect("split");
 * for m in 0..morsels.len() {
 *     let mut rows = morsels.open(m)?; // on any thread
 *     while let Some(row) = rows.next_row()? { /* ... */ }
 * }
 * ```
 */
// A split has at least one morsel, so it has no `is_empty`.
#[allow(clippy::len_without_is_empty)]
pub trait ScanMorsels: Send + Sync {
    /** Charge buffers shared between readers to this statement. */
    fn track_memory(&self, _memory: &coordinator_memory::MemoryTracker) {}
    /** The number of morsels, at least one. */
    fn len(&self) -> usize;

    /**
     * Start reading morsel `morsel` (below [`len`](ScanMorsels::len)).
     *
     * # Errors
     *
     * The engine's read errors, at open or from the cursor (see [`ScanCursor::next_row`]).
     */
    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>>;
}

/** Compact cardinality and skew estimate for a stored prefix of a join key. */
#[derive(Debug, Default)]
pub struct JoinKeyStats {
    pub distinct: u64,
    pub busiest_rows: u64,
}

/** Types whose hash-join equality agrees with binary primary-key comparisons. */
pub fn supports_join_key_stats(ty: &DataType) -> bool {
    matches!(
        ty.remove_nullable(),
        DataType::Bool
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::String
            | DataType::FixedString(_)
    )
}

/** A table opened by one connection. Reads hold snapshots; statements publish complete writes. */
pub trait StorageTable: Send {
    fn projection_groups<'a>(
        &'a self,
        _ctx: ReadCtx<'a>,
        _candidates: &[u128],
        _columns: &[usize],
        _key_ranges: &[KeyRange<'_>],
    ) -> Result<Option<Box<dyn ProjectionGroups + 'a>>> {
        Ok(None)
    }

    /** Count parts assigned to each projection. None is the base layout. */
    fn explain_projections(
        &self,
        _ctx: ReadCtx<'_>,
        _request: &ScanRequest<'_>,
        _group_candidates: &[u128],
    ) -> Result<Vec<(Option<u128>, u64)>> {
        Ok(Vec::new())
    }

    fn ranked_scan(
        &self,
        _ctx: ReadCtx<'_>,
        _req: &ScanRequest<'_>,
        _keys: &[coordinator_expr::SortKey],
        _filter: Option<&coordinator_expr::EvalExpr>,
        _retain: usize,
        _early_stop: bool,
    ) -> Result<Option<Arc<dyn RankedScan>>> {
        Ok(None)
    }

    fn def(&self) -> &TableDef;
    /** Inspect the same index blocks a scan would consult, without opening its data columns. */
    fn explain_indexes(
        &self,
        _ctx: &ReadCtx<'_>,
        _request: ScanRequest<'_>,
    ) -> Result<Vec<IndexPruning>> {
        Ok(Vec::new())
    }
    fn scan<'a>(
        &'a self,
        ctx: ReadCtx<'a>,
        request: &ScanRequest<'_>,
    ) -> Result<Box<dyn ScanCursor + 'a>>;
    fn append(&self, ctx: ReadCtx<'_>, row: Row) -> Result<()>;
    /**
     * Append all rows of a canonical table-schema [`Block`] to the running statement.
     *
     * Engines with native columnar write buffers override this to extend their column
     * buffers directly without per-row `Vec<Value>` materialization.
     */
    fn append_block(&self, ctx: &mut WriteCtx<'_>, block: &Block) -> Result<()> {
        let read = ctx.read();
        for row_idx in 0..block.rows() {
            self.append(read, block.row(row_idx)?)?;
        }
        Ok(())
    }
    fn statistics(&self, ctx: ReadCtx<'_>, request: &StatsRequest) -> Result<TableStats> {
        Ok(TableStats {
            rows: if request.rows {
                self.total_rows(ctx)?
            } else {
                None
            },
            total_bytes: if request.rows || request.columns {
                self.total_bytes(ctx)?
            } else {
                None
            },
            columns: Vec::new(),
        })
    }
    fn parallel_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn ScanMorsels>>> {
        let _ = (ctx, req, morsel_rows);
        Ok(None)
    }

    /** Split an ANN request into tasks capable of returning exact-scored row addresses. */
    fn parallel_vector_scan(
        &self,
        ctx: ReadCtx<'_>,
        req: &ScanRequest<'_>,
        morsel_rows: u64,
    ) -> Result<Option<Arc<dyn VectorScanMorsels>>> {
        let _ = (ctx, req, morsel_rows);
        Ok(None)
    }

    /**
     * Whether `parallel_vector_scan` can evaluate `ScanRequest::prewhere` inline using
     * native payload indexes or filter-aware traversal without `sample_filter`.
     */
    fn supports_inline_candidate_filter(&self) -> bool {
        false
    }

    /**
     * Collect lightweight corpus-level BM25 term statistics `(total_docs, total_field_tokens,
     * df(term))` for full-text `index` and `query` without scanning postings or payload columns.
     *
     * # Returns
     *
     * `Ok(Some(stats))` when the engine owns the requested full-text index, or `Ok(None)` when
     * the engine does not support full-text statistics extraction or does not own `index`.
     *
     * # Errors
     *
     * Returns [`ErrorCode::InvalidArgument`] or [`ErrorCode::CannotParseText`] if `query` cannot
     * be parsed by the full-text analyzer, or storage I/O errors if index metadata cannot be read.
     */
    fn bm25_term_stats(
        &self,
        _ctx: ReadCtx<'_>,
        _index: u128,
        _query: &str,
    ) -> Result<Option<Bm25TermStats>> {
        Ok(None)
    }

    /**
     * Pin a read-only table snapshot handle that stays valid across Phase 1 and Phase 2 of a
     * distributed two-phase search.
     *
     * Holding the returned [`PinnedTableSnapshot`] guarantees that every [`RowLocator`] emitted
     * during Phase 1 resolves to the exact same physical row during Phase 2 regardless of
     * concurrent writes, merges, mutations, or background compaction.
     *
     * # Returns
     *
     * `Ok(Some(snapshot))` when the engine supports locator-based late materialization, or
     * `Ok(None)` when callers should fall back to single-phase execution.
     */
    fn pin_search_snapshot(
        &self,
        _ctx: ReadCtx<'_>,
    ) -> Result<Option<Arc<dyn PinnedTableSnapshot>>> {
        Ok(None)
    }

    /**
     * Materialize `columns` for `locators` in the exact input order against the statement's
     * currently pinned snapshot.
     *
     * Delegates to [`Self::pin_search_snapshot`] and [`PinnedTableSnapshot::fetch_by_locators`]
     * by default so every engine implementing pinned snapshots automatically supports
     * statement-local batch locator fetches.
     *
     * # Returns
     *
     * `Ok(Some(block))` when the engine supports batch locator fetches, or `Ok(None)` otherwise.
     *
     * # Errors
     *
     * Propagates snapshot pinning, bounds, memory-limit, cancellation, and storage I/O errors.
     */
    fn fetch_rows_by_locator(
        &self,
        ctx: ReadCtx<'_>,
        locators: &[RowLocator],
        columns: &[usize],
        memory: &coordinator_memory::MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Option<Block>> {
        let Some(snapshot) = self.pin_search_snapshot(ctx)? else {
            return Ok(None);
        };
        snapshot
            .fetch_by_locators(locators, columns, memory, check)
            .map(Some)
    }

    /** Whether `SYSTEM STOP MERGES` prevents this table's explicit part merges. */
    fn supports_merges(&self) -> bool {
        false
    }

    fn optimize(&self, ctx: ReadCtx<'_>, partition: Option<&str>, final_: bool) -> Result<()> {
        let _ = (ctx, partition, final_);
        Ok(())
    }

    /** Format evaluated partition-key tuple values into the engine's canonical `partition_id`. */
    fn format_partition_id(&self, values: &[Value]) -> Result<String> {
        let _ = values;
        Err(self.refusal(Capability::Partitioning))
    }

    /** Atomically remove all active parts belonging to `partition_id` (no-op if empty). */
    fn drop_partition(&self, ctx: ReadCtx<'_>, partition_id: &str) -> Result<()> {
        let _ = (ctx, partition_id);
        Err(self.refusal(Capability::Partitioning))
    }

    /** Move all active parts of `partition_id` to `detached/` while keeping active readers alive. */
    fn detach_partition(&self, ctx: ReadCtx<'_>, partition_id: &str) -> Result<()> {
        let _ = (ctx, partition_id);
        Err(self.refusal(Capability::Partitioning))
    }

    /** Re-attach all detached parts belonging to `partition_id` as newly published active parts. */
    fn attach_partition(&self, ctx: ReadCtx<'_>, partition_id: &str) -> Result<()> {
        let _ = (ctx, partition_id);
        Err(self.refusal(Capability::Partitioning))
    }

    /** Re-attach one named part from `detached/` as a newly published active part. */
    fn attach_part(&self, ctx: ReadCtx<'_>, part_name: &str) -> Result<()> {
        let _ = (ctx, part_name);
        Err(self.refusal(Capability::Partitioning))
    }

    /** Move all active parts of `partition_id` to a configured disk or volume. */
    fn move_partition(
        &self,
        ctx: ReadCtx<'_>,
        partition_id: &str,
        destination: &coordinator_sql::PartitionMoveTarget,
    ) -> Result<()> {
        let _ = (ctx, partition_id, destination);
        Err(self.refusal(Capability::Partitioning))
    }

    /** Estimate candidate rows and projected uncompressed bytes after primary-key pruning. */
    fn scan_cost(&self, _ctx: ReadCtx<'_>, _req: &ScanRequest<'_>) -> Result<Option<(u64, u64)>> {
        Ok(None)
    }

    /** Estimate distinct and frequent keys for an unfiltered stored key prefix. */
    fn join_key_stats(
        &self,
        _ctx: ReadCtx<'_>,
        _columns: &[usize],
    ) -> Result<Option<JoinKeyStats>> {
        Ok(None)
    }

    /** Estimate the fraction passing a safe predicate from a bounded sample. */
    fn sample_filter(&self, _ctx: ReadCtx<'_>, _req: &ScanRequest<'_>) -> Result<Option<f64>> {
        Ok(None)
    }

    /** Estimate filter selectivity and distinct join keys from a bounded snapshot sample. */
    fn sample_join_keys(
        &self,
        _ctx: ReadCtx<'_>,
        _req: &ScanRequest<'_>,
        _keys: &[usize],
    ) -> Result<Option<(f64, Option<f64>)>> {
        Ok(None)
    }

    /** Remove all rows while keeping the table definition and its future inserts. */
    fn truncate(&self, ctx: ReadCtx<'_>) -> Result<()> {
        let _ = ctx;
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "Table engine {} doesn't support TRUNCATE.",
                self.def().storage.engine
            ),
        ))
    }

    fn plan_maintenance(
        &self,
        ctx: ReadCtx<'_>,
        budget: MaintenanceBudget,
    ) -> Result<Vec<Box<dyn MaintenanceTask>>> {
        let _ = (ctx, budget);
        Ok(Vec::new())
    }

    fn total_rows(&self, ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        let _ = ctx;
        Ok(None)
    }

    /** Exact extrema of unfiltered visible rows, in request order. An empty table or
     * unavailable statistics use ordinary aggregation to preserve the bound default. */
    fn extrema(&self, _ctx: ReadCtx<'_>, _columns: &[Extremum]) -> Result<Option<Row>> {
        Ok(None)
    }

    fn total_bytes(&self, ctx: ReadCtx<'_>) -> Result<Option<u64>> {
        let _ = ctx;
        Ok(None)
    }

    fn part_sizes(&self, ctx: ReadCtx<'_>, part: &str) -> Result<Option<PartSizes>> {
        let _ = (ctx, part);
        Ok(None)
    }

    fn parts(&self, ctx: ReadCtx<'_>) -> Result<Option<Vec<PartInfo>>> {
        let _ = ctx;
        Ok(None)
    }

    fn settings_changed(
        &self,
        ctx: &mut WriteCtx<'_>,
        before: &TableDef,
        after: &TableDef,
    ) -> Result<()> {
        let _ = (ctx, before, after);
        Ok(())
    }

    fn schema_changed(&self, table: &TableDef, indexes: &[&IndexDef]) -> Result<()> {
        let _ = (table, indexes);
        Ok(())
    }

    /** Prepare one statement version without making it visible or durable. */
    fn prepare_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let _ = ctx;
        Ok(())
    }

    fn finish_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let _ = ctx;
        Ok(())
    }

    fn rolled_back(&self, ctx: ReadCtx<'_>) {
        let _ = ctx;
    }

    /**
     * Stage one statement's buffered `INSERT` writes into the active transaction without
     * making them visible to other sessions.
     */
    fn stage_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        self.prepare_statement(ctx)?;
        self.finish_statement(ctx)
    }

    /**
     * Synchronously apply an `UPDATE` or `DELETE` program into the active transaction's
     * private overlay so subsequent reads in the same transaction observe the changes.
     */
    fn stage_data_mutation(&self, ctx: ReadCtx<'_>, program: &crate::DataProgram) -> Result<u64> {
        let _ = (ctx, program);
        Err(self.refusal(Capability::Mutations))
    }

    /** Stage `TRUNCATE TABLE` privately inside the active transaction without publishing yet. */
    fn stage_truncate(&self, ctx: ReadCtx<'_>) -> Result<()> {
        self.truncate(ctx)
    }

    /**
     * Stage row-addressed deletions for the running statement (autocommit or active transaction).
     *
     * Deletions become durable and visible atomically together with any staged updates and
     * `append`ed rows when [`StorageSession::finish_statement`](crate::StorageSession::finish_statement)
     * commits or stages the statement, and are discarded by [`Self::rolled_back`].
     *
     * # Errors
     *
     * `UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE` for engines without row-addressed delete support,
     * or `INTERNAL_ERROR` / `TRANSACTION_CONFLICT` if a locator does not belong to the snapshot.
     */
    fn stage_row_deletes(&self, ctx: ReadCtx<'_>, locators: &[RowLocator]) -> Result<()> {
        let _ = (ctx, locators);
        Err(self.refusal(Capability::LightweightDelete))
    }

    /**
     * Stage row-addressed updates for the running statement (autocommit or active transaction).
     *
     * Updates become durable and visible atomically together with any staged deletes and
     * `append`ed rows when [`StorageSession::finish_statement`](crate::StorageSession::finish_statement)
     * commits or stages the statement, and are discarded by [`Self::rolled_back`].
     *
     * # Errors
     *
     * `UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE` for engines without row-addressed update support,
     * or `UNIQUE_VIOLATION` / `FOREIGN_KEY_VIOLATION` / `TRANSACTION_CONFLICT` / storage errors.
     */
    fn stage_row_updates(&self, ctx: ReadCtx<'_>, updates: &[RowUpdate]) -> Result<()> {
        let _ = (ctx, updates);
        Err(self.refusal(Capability::LightweightUpdate))
    }

    /**
     * Probe the statement's pinned snapshot for an existing live row whose values in `columns`
     * match `key` (SQL equality; NULLs never conflict).
     *
     * Engines maintaining a `UNIQUE` index (`MemoryStore`) answer in O(1). Engines without an
     * exact key index return `Ok(None)` so the executor builds a snapshot hash index instead.
     *
     * # Returns
     *
     * `Some((locator, full_logical_row))` if a matching live row exists in the current snapshot.
     */
    fn probe_unique_key(
        &self,
        ctx: ReadCtx<'_>,
        columns: &[usize],
        key: &[Value],
    ) -> Result<Option<(RowLocator, Row)>> {
        let _ = (ctx, columns, key);
        Ok(None)
    }

    fn add_mutation(
        &self,
        ctx: ReadCtx<'_>,
        mutation: NewMutation,
        after: Option<&TableDef>,
    ) -> Result<u64> {
        let _ = (ctx, mutation, after);
        Err(self.refusal(Capability::Mutations))
    }

    fn commit_mutation(&self, ctx: ReadCtx<'_>, version: u64) -> Result<()> {
        let _ = (ctx, version);
        Ok(())
    }

    fn discard_mutation(&self, ctx: ReadCtx<'_>, version: u64) {
        let _ = (ctx, version);
    }

    fn wait_mutation(&self, ctx: ReadCtx<'_>, version: u64) -> Result<()> {
        let _ = (ctx, version);
        Ok(())
    }

    fn pending_mutations(&self, ctx: ReadCtx<'_>) -> Result<Vec<PendingMutation>> {
        let _ = ctx;
        Ok(Vec::new())
    }

    fn on_read_counts(&self, ctx: ReadCtx<'_>) -> Result<OnReadCounts> {
        let _ = ctx;
        Ok(OnReadCounts::default())
    }

    fn mutations(&self, ctx: ReadCtx<'_>) -> Result<Vec<MutationInfo>> {
        let _ = ctx;
        Ok(Vec::new())
    }

    fn kill_mutation(&self, ctx: ReadCtx<'_>, mutation_id: &str) -> Result<bool> {
        let _ = (ctx, mutation_id);
        Ok(false)
    }

    fn uncompiled_mutations(&self, ctx: ReadCtx<'_>) -> Result<Vec<crate::UncompiledMutation>> {
        let _ = ctx;
        Ok(Vec::new())
    }

    fn install_mutation(&self, ctx: ReadCtx<'_>, version: u64, body: Result<MutationBody>) {
        let _ = (ctx, version, body);
    }

    /**
     * Whether the statement's pinned snapshot of this table has at most one active sorted
     * part so a sequential scan in sorting-key order is already globally ordered.
     */
    fn single_part_snapshot(&self, ctx: ReadCtx<'_>) -> Result<bool> {
        let _ = ctx;
        Ok(false)
    }

    fn refusal(&self, cap: Capability) -> Error {
        let def = self.def();
        def.storage.refusal(cap, &def.name)
    }
}

/** Lightweight local storage row/byte totals read from part/version metadata without scanning disk. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableStatsSnapshot {
    pub rows: u64,
    pub bytes: u64,
}

/**
 * Optional statement-scoped read hook attached to a [`StorageSession`](crate::StorageSession)
 * while executing a distributed read query.
 *
 * Wraps local base-table [`StorageTable`] handles so `SeqScan` and `SortingKeyScan`
 * transparently stream rows from both the local shard and remote cluster shards while
 * leaving `system.*` and `TEMPORARY` tables strictly local.
 */
pub trait DistributedTableProvider: Send + Sync {
    /**
     * Wrap a base table opened for reading in `database_name`.
     *
     * # Errors
     *
     * Returns an error if the distributed table wrapper cannot be initialized.
     */
    fn wrap_table(
        &self,
        database_name: &str,
        def: &TableDef,
        local: Box<dyn StorageTable>,
    ) -> Result<Box<dyn StorageTable>>;
}

/**
 * Statement-scoped provider supplying columnar block cursors for
 * `PlanNode::ExchangeScan` leaves during multi-stage distributed DAG execution.
 */
pub trait ExchangeSource: Send + Sync {
    /**
     * Open the prepared exchange inbox `input_idx` for reading pre-shuffled columnar blocks.
     *
     * # Errors
     *
     * Returns `INTERNAL_ERROR` if `input_idx` was not prepared for the active exchange.
     */
    fn open_exchange(
        &self,
        input_idx: u16,
        memory: coordinator_memory::MemoryTracker,
    ) -> Result<Box<dyn ScanCursor>>;
}
