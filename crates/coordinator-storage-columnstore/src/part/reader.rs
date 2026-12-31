/*!
 * [`PartReader`]: reads the granules of one part, column by column.
 */

use coordinator_memory::{MemoryTracker, Reservation};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use coordinator_blocks::{
    BlockHeader, CompiledZstdDict, DecodedStringDict, DictCodes, HEADER_SIZE, Method,
    StringSubMode, decode_string_block_dict, decode_string_block_selected,
    decode_string_block_uncompressed_lengths, filter_rle_runs, inspect_string_block, read_block,
    read_block_with_dict, rle_constant_value,
};
use coordinator_catalog::TableDef;
use coordinator_columns::{
    Block as ColumnBlock, BlockSchema as ColumnBlockSchema, Column, ColumnBuffer, RowSelection,
};
use coordinator_expr::EvalExpr;
use coordinator_fileformat::value_codec::{fixed_size, read_value};
use coordinator_files::{FileStore, QueryIo, StoreFile};
use coordinator_storage::ScanMetrics;
use coordinator_types::{Collation, ComparisonOp, DataType, Error, Result, Value};

use super::meta::PartMeta;
use super::{
    MARK_SIZE, MARKS_PER_BLOCK, Mark, PATCH_FILE, PRIMARY_FILE, dict_file, marks_file, stream_file,
};
use crate::cache::{IndexPage, PartCache, PartKey};
use crate::key::Key;
use crate::patch::{Patch, PatchColumn, read_patch};
use crate::tx::PartOverlay;

/** Callback evaluating a leading-key `RankSelection` filter against a compact probe column. */
pub(crate) type EncodedRankFilter<'a> = &'a dyn Fn(&Column) -> Result<RowSelection>;

/** File handles and boundary blocks shared by the parallel readers of one query. */
pub struct SharedFiles {
    pub(crate) spans: Box<[SharedSpan]>,
    last_task: Box<dyn Fn(usize, u64) -> usize + Send + Sync>,
    files: RwLock<HashMap<String, SharedFile>>,
    boundaries: Mutex<BoundaryBlocks>,
    pub(crate) memory: OnceLock<MemoryTracker>,
    pub(crate) stage_sample: OnceLock<Arc<crate::scan::StageSample>>,
    observer: Option<Arc<dyn crate::Observer>>,
}

#[derive(Default)]
pub(crate) struct SharedSpan {
    pub(crate) header: OnceLock<Result<(Arc<str>, Arc<PartMeta>)>>,
    columns: OnceLock<Arc<[ColumnHints]>>,
}

/** Weak references let adjacent tasks reuse hot records while the bounded part
 * cache remains free to evict them. Multi-stream images use their full cache key. */
#[derive(Default)]
struct ColumnHints {
    first_marks: OnceLock<Weak<[Mark]>>,
    image: OnceLock<Option<Weak<[u8]>>>,
}

type SharedFile = Arc<OnceLock<Result<Arc<dyn StoreFile>>>>;
type BlockId = (Arc<str>, u64);
type SharedBlock = Arc<OnceLock<Result<(Arc<[u8]>, u64, Reservation)>>>;

#[derive(Default)]
struct BoundaryBlocks {
    blocks: HashMap<BlockId, SharedBlock>,
    expiry: BTreeMap<usize, Vec<BlockId>>,
    finished: BTreeSet<usize>,
    frontier: usize,
}

/** Keep a boundary block until every task that could read it has finished. */
impl SharedFiles {
    pub(crate) fn new(
        observer: Option<Arc<dyn crate::Observer>>,
        spans: usize,
        last_task: impl Fn(usize, u64) -> usize + Send + Sync + 'static,
    ) -> Self {
        Self {
            observer,
            spans: (0..spans).map(|_| SharedSpan::default()).collect(),
            files: RwLock::default(),
            boundaries: Mutex::default(),
            memory: OnceLock::new(),
            stage_sample: OnceLock::new(),
            last_task: Box::new(last_task),
        }
    }
    fn block(&self, path: &Arc<str>, offset: u64, last: usize) -> SharedBlock {
        let mut state = self.boundaries.lock().unwrap_or_else(|e| e.into_inner());
        let key = (path.clone(), offset);
        if let Some(block) = state.blocks.get(&key) {
            return block.clone();
        }
        let block = Arc::new(OnceLock::new());
        state.blocks.insert(key.clone(), block.clone());
        state.expiry.entry(last).or_default().push(key);
        block
    }

    pub(crate) fn finish(&self, task: usize) {
        // Release the block buffers and their memory reservations after unlocking.
        let mut expired = Vec::new();
        let mut state = self.boundaries.lock().unwrap_or_else(|e| e.into_inner());
        state.finished.insert(task);
        loop {
            let next = state.frontier;
            if !state.finished.remove(&next) {
                break;
            }
            if let Some(keys) = state.expiry.remove(&next) {
                for key in keys {
                    expired.extend(state.blocks.remove(&key));
                }
            }
            state.frontier += 1;
        }
    }
}

/**
 * One part opened for reading: its `meta` record, checked against the table. Columns
 * are opened one by one ([`column`](PartReader::column)), so a scan opens only the files
 * of the columns it reads.
 *
 * # Examples
 *
 * ```ignore
 * let part = PartReader::open(files, "store/000/00000000-0000-0000-0000-000000000007/all_1_1_0", &table, &key)?;
 * let mut a = part.column(part.meta().find_column("a", 0).expect("the part holds a"))?;
 * let mut values = Vec::new();
 * a.read_granule(0, &mut values)?;
 * ```
 */
pub struct PartReader<'f> {
    files: &'f dyn FileStore,
    shared_files: Option<Arc<SharedFiles>>,
    task_range: Option<(usize, Range<u64>)>,
    read_ahead: ReadAhead,
    dir: Arc<str>,
    meta: Arc<PartMeta>,
    /** The cache the part's records go through, and the part's key in it; `None` to read them from the files. */
    cached: Option<(Arc<PartCache>, PartKey)>,
    /** The sparse values, loaded once when a patched column is first opened. */
    patches: OnceLock<Result<Arc<Patch>>>,
    /** Transaction-local sparse patch and index invalidation overlay (`None` outside a tx). */
    tx_overlay: Option<Arc<PartOverlay>>,
    /** Optional per-scan telemetry collector (`None` when profiling is disabled). */
    metrics: Option<Arc<ScanMetrics>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadAhead {
    Sequential,
    Selected,
    Probe,
}

impl<'f> PartReader<'f> {
    /**
     * Open the part in directory `dir` for `table`, whose sorting key is `key`, past any
     * cache: what a mutation has written under a temporary name, whose files are not yet those
     * of any part's name, and a test of the format.
     *
     * # Errors
     *
     * The errors of reading the metadata or checking it against the table.
     */
    pub fn open(
        files: &'f dyn FileStore,
        dir: &str,
        table: &TableDef,
        key: &Key,
    ) -> Result<PartReader<'f>> {
        let meta = PartMeta::read(files, dir)?;
        meta.check(table, key, dir)?;
        Ok(Self::staged(files, dir, meta))
    }

    /** Read an unpublished mutation output while its final metadata is still being assembled. */
    pub(crate) fn staged(files: &'f dyn FileStore, dir: &str, meta: PartMeta) -> Self {
        Self::staged_arc(files, Arc::from(dir), Arc::new(meta))
    }

    /** Read an unpublished or transaction-staged part with a shared metadata Arc. */
    pub(crate) fn staged_arc(files: &'f dyn FileStore, dir: Arc<str>, meta: Arc<PartMeta>) -> Self {
        Self {
            files,
            shared_files: None,
            task_range: None,
            read_ahead: ReadAhead::Sequential,
            dir,
            meta,
            cached: None,
            patches: OnceLock::new(),
            tx_overlay: None,
            metrics: None,
        }
    }

    /** Open a cached record already checked against this statement's table definition. */
    pub(crate) fn from_checked(
        files: &'f dyn FileStore,
        dir: Arc<str>,
        meta: Arc<PartMeta>,
        cache: Arc<PartCache>,
        part: PartKey,
    ) -> PartReader<'f> {
        Self {
            files,
            shared_files: None,
            task_range: None,
            read_ahead: ReadAhead::Sequential,
            dir,
            meta,
            cached: Some((cache, part)),
            patches: OnceLock::new(),
            tx_overlay: None,
            metrics: None,
        }
    }

    /** Attach an optional per-scan telemetry collector onto this reader. */
    pub(crate) fn with_metrics(mut self, metrics: Option<Arc<ScanMetrics>>) -> Self {
        self.metrics = metrics;
        self
    }

    /** Borrow the per-scan telemetry collector attached to this reader, if any. */
    #[inline]
    pub(crate) fn metrics(&self) -> Option<&ScanMetrics> {
        self.metrics.as_deref()
    }

    /** Clone the optional per-scan telemetry collector handle for sub-readers. */
    #[inline]
    pub(crate) fn metrics_arc(&self) -> Option<Arc<ScanMetrics>> {
        self.metrics.clone()
    }

    /** Attach a transaction-local sparse patch / index invalidation overlay onto this reader. */
    pub(crate) fn with_tx_overlay(mut self, overlay: Arc<PartOverlay>) -> Self {
        self.tx_overlay = Some(overlay);
        self
    }

    /** Whether this part carries an uncommitted transaction sparse patch. */
    pub(crate) fn has_tx_patch(&self) -> bool {
        self.tx_overlay
            .as_ref()
            .is_some_and(|ov| ov.tx_patch.is_some())
    }

    /** Whether an uncommitted transaction patch invalidated index block `ordinal` of `def`. */
    pub(crate) fn is_index_block_invalid(
        &self,
        def: &coordinator_catalog::SkippingIndex,
        ordinal: u64,
    ) -> bool {
        let Some(ov) = &self.tx_overlay else {
            return false;
        };
        if ov.tx_patch.is_none() || ov.patched_columns.is_empty() {
            return false;
        }
        let touches_col = def
            .dependencies
            .iter()
            .any(|col| ov.patched_columns.contains(col));
        if !touches_col {
            return false;
        }
        let step = def.granularity as u64;
        let start = ordinal.saturating_mul(step);
        let end = start.saturating_add(step);
        (start..end).any(|g| ov.patched_granules.contains(g))
    }

    /** Limit speculative reads following seeks in a range or row-address scan. */
    pub(crate) fn with_read_ahead(mut self, mode: ReadAhead) -> Self {
        self.read_ahead = mode;
        self
    }

    /** Reuse read-only descriptors owned by the query's morsel set. */
    pub fn with_shared_files(
        mut self,
        shared: Arc<SharedFiles>,
        span: usize,
        range: Range<u64>,
    ) -> Self {
        self.task_range = Some((span, range));
        self.shared_files = Some(shared);
        self
    }

    fn open_stream(
        &self,
        path: &str,
        stream_id: Option<(usize, usize)>,
    ) -> Result<Arc<dyn StoreFile>> {
        let open = || match (&self.cached, stream_id) {
            (Some((cache, part)), Some((column, stream))) => {
                cache.stream(*part, column as u32, stream as u32, self.files, path)
            }
            _ => self.files.open_read(path),
        };
        let Some(shared) = &self.shared_files else {
            return open();
        };
        let cached = shared
            .files
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(path)
            .cloned();
        let slot = cached.unwrap_or_else(|| {
            shared
                .files
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .entry(path.to_owned())
                .or_default()
                .clone()
        });
        slot.get_or_init(open).clone()
    }

    /**
     * The part's sparse update values, empty when its metadata records no patch.
     *
     * # Errors
     *
     * `IO_ERROR` or a format/decompression error when the patch file cannot be read and validated.
     */
    pub fn patch(&self) -> Result<Arc<Patch>> {
        self.patches
            .get_or_init(|| {
                let base = if self.meta.patch_bytes == 0 {
                    None
                } else {
                    Some(read_patch(
                        self.files,
                        &format!("{}/{PATCH_FILE}", self.dir),
                        self.meta.rows,
                    )?)
                };
                let tx_patch = self.tx_overlay.as_ref().and_then(|ov| ov.tx_patch.as_ref());
                match (base, tx_patch) {
                    (None, None) => Ok(Arc::new(Patch::default())),
                    (Some(b), None) => Ok(Arc::new(b)),
                    (None, Some(t)) => Ok(Arc::clone(t)),
                    (Some(b), Some(t)) => Ok(Arc::new(b.merge_overlay(t))),
                }
            })
            .clone()
    }

    /** Immutable storage and directory of the files named by this part's metadata. */
    pub(crate) fn location(&self) -> (&dyn FileStore, &str) {
        (self.files, &self.dir)
    }

    pub(crate) fn cache_entry(&self) -> Option<(Arc<PartCache>, PartKey)> {
        self.cached.clone()
    }

    /** The part's `meta` record. */
    pub fn meta(&self) -> &PartMeta {
        &self.meta
    }

    /** The physical row count of one granule. */
    pub fn granule_rows(&self, granule: u64) -> usize {
        self.meta.layout().rows(granule)
    }

    /**
     * The primary index: the primary key of the first row of each granule, flat, the
     * `primary.len()` values of granule `g` at `g * primary.len()`. A part opened through
     * the cache reads `primary.idx` once.
     *
     * # Arguments
     *
     * * `primary` - The types of the primary key's columns.
     *
     * # Errors
     *
     * `IO_ERROR`, `CHECKSUM_DOESNT_MATCH`, `CANNOT_DECOMPRESS`, and `FORMAT_ERROR` when
     * the file is damaged or does not hold one key per granule.
     */
    pub fn primary_index(&self, primary: &[DataType]) -> Result<Arc<[Value]>> {
        match &self.cached {
            Some((cache, part)) => {
                cache.primary_index_with_metrics(*part, &self.meta, self.metrics.as_deref(), || {
                    self.read_primary_index(primary)
                })
            }
            None => Ok(self.read_primary_index(primary)?.into()),
        }
    }

    /** Read the primary index from `primary.idx` ([`primary_index`](PartReader::primary_index)). */
    fn read_primary_index(&self, primary: &[DataType]) -> Result<Vec<Value>> {
        let path = format!("{}/{PRIMARY_FILE}", self.dir);
        let context = |e: Error| e.with_context(format_args!("part file {path}"));
        let file = self.files.open(&path).map_err(context)?;
        let mut raw = vec![0; self.meta.primary_bytes as usize];
        file.read_exact_at(&mut raw, 0).map_err(context)?;
        let mut data = Vec::new();
        let mut at = 0;
        while at < raw.len() {
            at += read_block(&raw[at..], &mut data).map_err(context)?;
        }
        if let Some(m) = &self.metrics {
            m.add_bytes_compressed(raw.len() as u64);
            m.add_bytes_uncompressed(data.len() as u64);
        }
        let mut input = &data[..];
        let mut keys = Vec::with_capacity(self.meta.granules as usize * primary.len());
        for _ in 0..self.meta.granules {
            for ty in primary {
                keys.push(read_value(ty, &mut input).map_err(context)?);
            }
        }
        if !input.is_empty() {
            return Err(context(Error::format(format!(
                "{} bytes follow the {} keys",
                input.len(),
                self.meta.granules
            ))));
        }
        Ok(keys)
    }

    /** Decode only the primary keys on the requested index page. */
    pub(crate) fn primary_page(&self, page: usize, types: &[DataType]) -> Result<Arc<[Value]>> {
        let load = || {
            let offset = self.meta.primary_pages[page].offset;
            let end = self
                .meta
                .primary_pages
                .get(page + 1)
                .map_or(self.meta.primary_bytes, |p| p.offset);
            let path = format!("{}/{PRIMARY_FILE}", self.dir);
            let file = self.open_stream(&path, None)?;
            let data = read_page(&*file, offset, end - offset)
                .map_err(|error| error.with_context(format_args!("part file {path}")))?;
            if let Some(m) = &self.metrics {
                m.add_bytes_compressed(end - offset);
                m.add_bytes_uncompressed(data.len() as u64);
            }
            let rows = self
                .meta
                .primary_pages
                .get(page + 1)
                .map_or(self.meta.granules, |p| p.granule)
                - self.meta.primary_pages[page].granule;
            let mut input = data.as_slice();
            let mut keys = Vec::new();
            for _ in 0..rows {
                for ty in types {
                    keys.push(read_value(ty, &mut input)?);
                }
            }
            if !input.is_empty() {
                return Err(Error::format("trailing primary page data"));
            }
            Ok(IndexPage::Keys(keys.into()))
        };
        let result = match &self.cached {
            Some((cache, part)) => {
                cache.page_with_metrics(*part, None, page as u64, self.metrics.as_deref(), load)?
            }
            None => load()?,
        };
        let IndexPage::Keys(keys) = result else {
            unreachable!()
        };
        Ok(keys)
    }

    /** Use the first physical key, including rows hidden by deletes or filters. */
    pub(crate) fn with_primary_mark<T>(
        &self,
        granule: u64,
        types: &[DataType],
        visit: impl FnOnce(&[Value]) -> T,
    ) -> Result<T> {
        if granule == self.meta.granules {
            return Ok(visit(&self.meta.max_key));
        }
        let count = self
            .meta
            .primary_pages
            .partition_point(|page| page.granule <= granule);
        let (first, keys) = if count > 0 {
            let page = &self.meta.primary_pages[count - 1];
            if page.granule == granule {
                return Ok(visit(&page.first));
            }
            (page.granule, self.primary_page(count - 1, types)?)
        } else {
            (0, self.primary_index(types)?)
        };
        let at = (granule - first) as usize * types.len();
        Ok(visit(&keys[at..at + types.len()]))
    }

    pub(crate) fn column_marks(&self, index: usize) -> Result<MarksReader<'f>> {
        let column = &self.meta.columns[index];
        let path = format!("{}/{}", self.dir, marks_file(&column.name));
        let streams = column.streams.len();
        let row_bytes = streams as u64 * MARK_SIZE as u64;
        let headers = self
            .meta
            .granules
            .div_ceil(MARKS_PER_BLOCK)
            .checked_mul(HEADER_SIZE as u64);
        if streams != 0
            && self
                .meta
                .granules
                .checked_mul(row_bytes)
                .and_then(|v| v.checked_add(headers?))
                != Some(column.marks_bytes)
        {
            return Err(Error::format(format!("invalid marks length for {path}")));
        }
        let hints = self
            .task_range
            .as_ref()
            .zip(self.shared_files.as_ref())
            .and_then(|((span, range), shared)| {
                if range.end - range.start >= self.meta.granules
                    || self.meta.granules > MARKS_PER_BLOCK
                {
                    return None;
                }
                Some(
                    shared.spans[*span]
                        .columns
                        .get_or_init(|| {
                            (0..self.meta.columns.len())
                                .map(|_| ColumnHints::default())
                                .collect()
                        })
                        .clone(),
                )
            });
        Ok(MarksReader {
            files: self.files,
            hints,
            file: None,
            path,
            streams,
            granules: self.meta.granules,
            cached: self.cached.clone(),
            column: index as u32,
            current: None,
            metrics: self.metrics.clone(),
        })
    }

    /**
     * Open the column at `index` of the part's columns ([`PartMeta::find_column`]) for reading.
     *
     * # Errors
     *
     * `IO_ERROR` when one of its files cannot be opened; `INTERNAL_ERROR` for an index
     * past the part's columns.
     */
    pub fn column(&self, index: usize) -> Result<ColumnReader<'f>> {
        let column = self
            .meta
            .columns
            .get(index)
            .ok_or_else(|| Error::internal(format!("no stored column {index}")))?;
        let mut marks = self.column_marks(index)?;
        let mut streams = Vec::with_capacity(column.streams.len());
        let io = QueryIo::current();
        for (stream_index, stream) in column.streams.iter().enumerate() {
            let path = format!("{}/{}", self.dir, stream_file(&column.name, &stream.path));
            let file = OnceLock::new();
            let open = || {
                file.get_or_init(|| {
                    self.open_stream(&path, Some((index, stream_index)))
                        .map_err(|e| e.with_context(format_args!("part file {path}")))
                })
                .clone()
            };
            let compact =
                stream.bytes <= 512 * 1024 && stream.uncompressed_bytes > stream.bytes * 32;
            let image = if let Some((cache, part)) = &self.cached
                && compact
                && !cache.blocks_enabled()
                && matches!(self.read_ahead, ReadAhead::Sequential)
            {
                let load = || {
                    cache.packed_stream_with_metrics(
                        *part,
                        index as u32,
                        stream_index as u32,
                        self.metrics.as_deref(),
                        || {
                            let mut bytes = vec![0; stream.bytes as usize];
                            if let Some(io) = &io {
                                io.add_stream_read(bytes.len());
                            }
                            open()?
                                .read_exact_at(&mut bytes, 0)
                                .map_err(|e| e.with_context(format_args!("part file {path}")))?;
                            Ok(coordinator_blocks::is_progression_stream(&bytes)
                                .then(|| Arc::from(bytes)))
                        },
                    )
                };
                let hint = marks
                    .hints
                    .as_ref()
                    .filter(|_| column.streams.len() == 1)
                    .map(|h| &h[index].image);
                let known = hint
                    .and_then(OnceLock::get)
                    .and_then(|record| match record {
                        None => Some(None),
                        Some(weak) => weak.upgrade().map(Some),
                    });
                match known {
                    Some(image) => image,
                    None => {
                        let image = load()?;
                        if let Some(hint) = hint {
                            let _ = hint.set(image.as_ref().map(Arc::downgrade));
                        }
                        image
                    }
                }
            } else {
                None
            };
            let mut boundaries = Vec::new();
            let mut read_end = stream.bytes;
            if image.is_none()
                && let (Some((span, range)), Some(shared)) = (&self.task_range, &self.shared_files)
            {
                for g in [range.start, range.end] {
                    if g >= self.meta.granules {
                        continue;
                    }
                    let mark = marks.at(g, stream_index)?;
                    if g == range.end {
                        read_end = read_end.min(read_ahead_end(mark));
                    }
                    if mark.offset == 0 {
                        continue;
                    }
                    let lo =
                        marks.after_block(g + 1, self.meta.granules, stream_index, mark.block)?;
                    boundaries.push((mark.block, (shared.last_task)(*span, lo - 1)));
                }
            }
            let zstd_dict = if stream.dict_bytes > 0 {
                let dict_path = format!("{}/{}", self.dir, dict_file(&column.name, &stream.path));
                let load_dict = || -> Result<CompiledZstdDict> {
                    let ctx = |e: Error| e.with_context(format_args!("part file {dict_path}"));
                    let max_raw_dict_bytes = (coordinator_blocks::MAX_DICT_BYTES as u64)
                        .saturating_mul(2)
                        .saturating_add(HEADER_SIZE as u64);
                    if stream.dict_bytes > max_raw_dict_bytes {
                        return Err(ctx(Error::format("ZSTD dictionary file too large")));
                    }
                    let file = self.files.open_read(&dict_path).map_err(ctx)?;
                    let len = usize::try_from(stream.dict_bytes)
                        .map_err(|_| ctx(Error::format("ZSTD dictionary file too large")))?;
                    let mut raw = vec![0u8; len];
                    if let Some(io) = &io {
                        io.add_stream_read(raw.len());
                    }
                    file.read_exact_at(&mut raw, 0).map_err(ctx)?;
                    let hdr = BlockHeader::read(&raw).map_err(ctx)?;
                    if hdr.decompressed as usize > coordinator_blocks::MAX_DICT_BYTES {
                        return Err(ctx(Error::format(
                            "ZSTD dictionary decompressed size exceeds maximum",
                        )));
                    }
                    let mut decoded = Vec::new();
                    let used = read_block(&raw, &mut decoded).map_err(ctx)?;
                    if used != raw.len() {
                        return Err(ctx(Error::format("trailing bytes in ZSTD dictionary file")));
                    }
                    if let Some(m) = &self.metrics {
                        m.add_bytes_compressed(raw.len() as u64);
                        m.add_bytes_uncompressed(decoded.len() as u64);
                    }
                    CompiledZstdDict::for_decode(&decoded).map_err(ctx)
                };
                match &self.cached {
                    Some((cache, part)) => Some(cache.zstd_dict_with_metrics(
                        *part,
                        index as u32,
                        stream_index as u32,
                        self.metrics.as_deref(),
                        load_dict,
                    )?),
                    None => Some(Arc::new(load_dict()?)),
                }
            } else {
                None
            };
            let input = match image {
                Some(image) => StreamInput::Image(image),
                None => StreamInput::File(open()?),
            };
            streams.push(StreamReader {
                io: io.clone(),
                sharing: self.shared_files.clone().filter(|_| !boundaries.is_empty()),
                boundaries,
                observer: self.shared_files.as_ref().and_then(|s| s.observer.clone()),
                path: path.into(),
                input,
                cached: self.cached.as_ref().and_then(|(cache, part)| {
                    cache
                        .blocks_enabled()
                        .then(|| (Arc::clone(cache), *part, index as u32, stream_index as u32))
                }),
                zstd_dict,
                len: stream.bytes,
                read_end,
                read_ahead: self.read_ahead,
                data: Window::default(),
                data_start: 0,
                held: Vec::new(),
                next: 0,
                raw: Vec::new(),
                raw_offset: 0,
                progression: compact.then(Vec::new),
                metrics: self.metrics.clone(),
                last_progression_block: None,
                cached_string_dict: None,
                cached_string_ulens: None,
            });
        }
        let patch = if self.meta.patch_bytes == 0 && !self.has_tx_patch() {
            None
        } else {
            self.patch()?.column(&column.name)
        };
        if patch.as_ref().is_some_and(|patch| patch.ty != column.ty) {
            return Err(Error::format(format!(
                "the patch of column {} has another type",
                column.name
            )));
        }
        Ok(ColumnReader {
            ty: column.ty.clone(),
            meta: Arc::clone(&self.meta),
            column: index,
            streams,
            marks,
            patch,
            start: Vec::new(),
            end: Vec::new(),
            read_through: None,
            ahead_marks: Vec::new(),
            ahead_at: None,
            next_start: Vec::new(),
            next_end: Vec::new(),
        })
    }
}

/**
 * One column of a part, open for reading granules in any order; consecutive granules
 * reuse the blocks they share.
 */
pub struct ColumnReader<'f> {
    ty: DataType,
    meta: Arc<PartMeta>,
    column: usize,
    streams: Vec<StreamReader>,
    marks: MarksReader<'f>,
    /** Sparse values that replace the corresponding physical rows of the base column. */
    patch: Option<Arc<PatchColumn>>,
    /** Scratch: the marks where a granule starts and ends, per stream. */
    start: Vec<Mark>,
    end: Vec<Mark>,
    read_through: Option<ReadWindow>,
    ahead_marks: Vec<Mark>,
    ahead_at: Option<ReadWindow>,
    next_start: Vec<Mark>,
    next_end: Vec<Mark>,
}

/** Consecutive selected granules and the next run, which can share their last block. */
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadWindow {
    pub(crate) end: u64,
    pub(crate) next: Option<(u64, u64)>,
}

impl ColumnReader<'_> {
    /** The next ranges already selected for reading. */
    pub(crate) fn read_through(&mut self, window: Option<ReadWindow>) {
        self.read_through = window;
    }

    /** Decode only selected rows when the underlying stream permits it. Unselected
     * variable-length strings still have their lengths checked without copying their bytes. */
    pub(crate) fn try_read_sparse(
        &mut self,
        granule: u64,
        selection: &coordinator_columns::RowSelection,
        out: &mut ColumnBuffer,
    ) -> Result<bool> {
        if self.patch.is_some() {
            return Ok(false);
        }
        let cycle = &self.meta.columns[self.column].string_cycle;
        if !cycle.is_empty() {
            let layout = self.meta.layout();
            let first = (layout.first(granule) % cycle.len() as u64) as usize;
            for row in 0..selection.len(layout.rows(granule)) {
                out.push_bytes(&cycle[(first + selection.source_row(row)) % cycle.len()])?;
            }
            return Ok(true);
        }
        if self.ty == DataType::String && self.streams.len() == 1 {
            if self.read_indexed_string(granule, selection, out)? {
                return Ok(true);
            }
            if self.try_read_sparse_string_packed(granule, selection, out)? {
                return Ok(true);
            }
            self.with_granule(granule, |_, rows, inputs| {
                let kept = selection.len(rows);
                out.reserve(kept);
                let mut positions = (0..kept).map(|i| selection.source_row(i));
                let mut next = positions.next();
                for row in 0..rows {
                    let bytes = coordinator_fileformat::value_codec::read_bytes(
                        &mut inputs[0],
                        coordinator_types::ErrorCode::FormatError,
                    )?;
                    if next == Some(row) {
                        out.push_bytes(bytes)?;
                        next = positions.next();
                    }
                }
                Ok(())
            })?;
            return Ok(true);
        }
        if matches!(&self.ty, DataType::Nullable(inner) if **inner == DataType::String)
            && self.streams.len() == 2
            && self.try_read_sparse_nullable_string_packed(granule, selection, out)?
        {
            return Ok(true);
        }
        let ty = self.ty.remove_nullable();
        let nullable = matches!(self.ty, DataType::Nullable(_));
        let stream = usize::from(nullable);
        if self.streams.len() != stream + 1
            || !(ty.is_integer()
                || ty.is_decimal()
                || ty.is_date_or_date_time()
                || matches!(
                    ty,
                    DataType::Bool
                        | DataType::Enum8(_)
                        | DataType::Enum16(_)
                        | DataType::Float16
                        | DataType::BFloat16
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Time
                        | DataType::Time64(_)
                        | DataType::Interval(_)
                        | DataType::Uuid
                        | DataType::IPv4
                        | DataType::IPv6
                        | DataType::FixedString(_)
                ))
        {
            return Ok(false);
        }
        let Some(width) = coordinator_fileformat::value_codec::fixed_size(ty).filter(|w| *w != 0)
        else {
            return Ok(false);
        };
        if !nullable
            && self.streams[0].progression.is_some()
            && self.streams[0].cached.is_none()
            && matches!(
                ty,
                DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date32
                    | DataType::DateTime(_)
                    | DataType::Float64
            )
            && granule < self.meta.granules
        {
            let rows = self.meta.layout().rows(granule);
            let kept = selection.len(rows);
            if kept > 0 && kept <= rows / 8 {
                let start = self.marks.at(granule, 0)?;
                let end = if granule + 1 < self.meta.granules {
                    self.marks.at(granule + 1, 0)?
                } else {
                    Mark {
                        block: self.streams[0].len,
                        offset: 0,
                    }
                };
                let stream = &mut self.streams[0];
                let read_end = if matches!(stream.read_ahead, ReadAhead::Sequential) {
                    end.block
                        .max(start.block.saturating_add(64 * 1024).min(stream.len))
                } else {
                    end.block
                };
                if let Some((header, range)) = stream.progression_bounds(start, end, read_end)?
                    && range.len() == rows * width
                {
                    let bytes = stream.parameters(start.block);
                    let mut selected = Vec::with_capacity(kept * width);
                    let owned_indices: Vec<u32>;
                    let indices: &[u32] = match selection {
                        coordinator_columns::RowSelection::Indices(rows_idx) => rows_idx,
                        _ => {
                            owned_indices =
                                (0..kept).map(|i| selection.source_row(i) as u32).collect();
                            &owned_indices
                        }
                    };
                    let decoded = coordinator_blocks::read_progression_indices(
                        bytes,
                        &header,
                        range.start,
                        indices,
                        &mut selected,
                    )
                    .map_err(|e| e.with_context(format_args!("part file {}", stream.path)))?;
                    if decoded && selected.len() == kept * width {
                        out.read_streams(kept, &mut [selected.as_slice()])?;
                        stream.note_progression_decoded(
                            start.block,
                            header.block_len() as u64,
                            selected.len() as u64,
                        );
                        return Ok(true);
                    }
                }
            }
        }
        self.with_granule(granule, |ty, rows, inputs| {
            let raw = std::mem::take(&mut inputs[stream]);
            if rows.checked_mul(width) != Some(raw.len()) {
                return Err(Error::format("invalid fixed-width granule length"));
            }
            let ty = ty.remove_nullable();
            if matches!(
                ty,
                DataType::Bool | DataType::Enum8(_) | DataType::Enum16(_)
            ) {
                for mut value in raw.chunks_exact(width) {
                    read_value(ty, &mut value)?;
                }
            }
            let nulls = if nullable {
                let map = std::mem::take(&mut inputs[0]);
                if map.len() != rows || map.iter().any(|&flag| flag > 1) {
                    return Err(Error::format("invalid null map"));
                }
                map
            } else {
                &[]
            };
            let kept = selection.len(rows);
            let mut bytes = Vec::with_capacity(kept * width);
            let positions = (0..kept).map(|i| selection.source_row(i));
            for row in positions.clone() {
                let start = row * width;
                bytes.extend_from_slice(&raw[start..start + width]);
            }
            if nullable {
                let nulls = positions.map(|row| nulls[row]).collect::<Vec<_>>();
                out.read_streams(kept, &mut [nulls.as_slice(), bytes.as_slice()])
            } else {
                out.read_streams(kept, &mut [bytes.as_slice()])
            }
        })?;
        Ok(true)
    }

    /** Read only compressed slices containing requested physical rows. */
    fn read_indexed_string(
        &mut self,
        granule: u64,
        selection: &coordinator_columns::RowSelection,
        out: &mut ColumnBuffer,
    ) -> Result<bool> {
        use super::meta::STRING_MARK_ROWS;
        let marks = &self.meta.columns[self.column].string_marks;
        let Ok(at) = marks.binary_search_by_key(&granule, |mark| mark.granule) else {
            return Ok(false);
        };
        let offsets = &marks[at].offsets;
        let rows = self.meta.layout().rows(granule);
        let kept = selection.len(rows);
        let first = self.marks.at(granule, 0)?;
        let last = if granule + 1 < self.meta.granules {
            self.marks.at(granule + 1, 0)?
        } else {
            Mark {
                block: self.streams[0].len,
                offset: 0,
            }
        };
        if offsets.first().is_some_and(|&offset| offset <= first.block)
            || offsets.last().is_some_and(|&offset| offset >= last.block)
        {
            return Err(Error::format(
                "sparse String marks extend past their granule",
            ));
        }
        out.reserve(kept);
        let mut next = 0;
        while next < kept {
            let slice = selection.source_row(next) / STRING_MARK_ROWS;
            let mut end_slice = slice;
            let mut through = next + 1;
            while through < kept {
                let slice = selection.source_row(through) / STRING_MARK_ROWS;
                if slice > end_slice + 1 {
                    break;
                }
                end_slice = slice;
                through += 1;
            }
            let mark = |slice: usize| {
                slice.checked_sub(1).map_or(first, |i| {
                    offsets
                        .get(i)
                        .map_or(last, |&block| Mark { block, offset: 0 })
                })
            };
            let ahead = mark(end_slice + 1).block;
            for slice in slice..=end_slice {
                let mut raw = self.streams[0].range(mark(slice), mark(slice + 1), Some(ahead))?;
                let start = slice * STRING_MARK_ROWS;
                let end = (start + STRING_MARK_ROWS).min(rows);
                for row in start..end {
                    let bytes = coordinator_fileformat::value_codec::read_bytes(
                        &mut raw,
                        coordinator_types::ErrorCode::FormatError,
                    )?;
                    if next < through && selection.source_row(next) == row {
                        out.push_bytes(bytes)?;
                        next += 1;
                    }
                }
                if !raw.is_empty() {
                    return Err(Error::format("unexpected data past sparse String rows"));
                }
            }
        }
        Ok(true)
    }

    /**
     * Read granule `granule` and append its values to `out`.
     *
     * # Errors
     *
     * `IO_ERROR`, `CHECKSUM_DOESNT_MATCH`, `CANNOT_DECOMPRESS`, and `FORMAT_ERROR` when a
     * file is damaged: a mark points outside its stream, a granule's bytes do not decode
     * to exactly its rows. `INTERNAL_ERROR` for a granule past the part's.
     */
    pub fn read_granule(&mut self, granule: u64, out: &mut Vec<Value>) -> Result<()> {
        let first_out = out.len();
        self.with_granule(granule, |ty, rows, inputs| {
            coordinator_columns::read_streams(ty, rows, inputs, out)
        })?;
        if let Some(patch) = &self.patch {
            let first = self.meta.layout().first(granule);
            let end = first + (out.len() - first_out) as u64;
            let from = patch.rows.partition_point(|(row, _)| *row < first);
            let to = patch.rows.partition_point(|(row, _)| *row < end);
            for &(row, ref value) in &patch.rows[from..to] {
                out[first_out + (row - first) as usize] = value.clone();
            }
        }
        Ok(())
    }

    /** Read only the planes needed for a `QBit` distance at `precision` and `used_dims`. */
    pub fn read_qbit_granule(
        &mut self,
        granule: u64,
        precision: u32,
        used_dims: usize,
        out: &mut Vec<Value>,
    ) -> Result<()> {
        let DataType::QBit(def) = &self.ty else {
            return Err(Error::internal("partial QBit read requires a QBit column"));
        };
        let def = std::sync::Arc::clone(def);
        if precision == 0
            || precision > def.element_bits()
            || used_dims == 0
            || used_dims > def.dimension as usize
            || !used_dims.is_multiple_of(def.stride.max(1) as usize)
        {
            return Err(Error::new(
                coordinator_types::ErrorCode::InvalidArgument,
                "QBit precision and used dimensions are outside the type's domain",
            ));
        }
        let strides = used_dims.div_ceil(def.stride.max(1) as usize);
        let mut selected = vec![
            false;
            def.element_bits() as usize * def.dimension as usize
                / def.stride.max(1) as usize
        ];
        for stride in 0..strides {
            for plane in 0..precision as usize {
                selected[stride * def.element_bits() as usize + plane] = true;
            }
        }
        let first_out = out.len();
        self.with_granule_selected(granule, Some(&selected), |ty, rows, inputs| {
            coordinator_columns::read_qbit_streams(
                ty, rows, inputs, &selected, precision, used_dims, out,
            )
        })?;
        if let Some(patch) = &self.patch {
            let first = self.meta.layout().first(granule);
            let end = first + (out.len() - first_out) as u64;
            let from = patch.rows.partition_point(|(row, _)| *row < first);
            let to = patch.rows.partition_point(|(row, _)| *row < end);
            for &(row, ref value) in &patch.rows[from..to] {
                out[first_out + (row - first) as usize] =
                    coordinator_columns::approximate_qbit(&def, value, precision, used_dims)?;
            }
        }
        Ok(())
    }

    /**
     * Read granule `granule` and append its rows to `out`, a buffer of the column's type,
     * without a [`Value`] per row when the column has no patch: what a merge reads.
     *
     * # Errors
     *
     * As [`read_granule`](ColumnReader::read_granule).
     */
    pub fn read_granule_into(&mut self, granule: u64, out: &mut ColumnBuffer) -> Result<()> {
        if self.patch.is_none() {
            let cycle = &self.meta.columns[self.column].string_cycle;
            if !cycle.is_empty() && self.ty == DataType::String && granule < self.meta.granules {
                let layout = self.meta.layout();
                let first = (layout.first(granule) % cycle.len() as u64) as usize;
                let rows = layout.rows(granule);
                return out.append_string_cycle(cycle, first, rows);
            }
            if let [stream] = self.streams.as_mut_slice()
                && self.ty == DataType::String
                && stream.cached.is_none()
                && granule < self.meta.granules
                && self.try_read_granule_string_dict(granule, out)?
            {
                return Ok(());
            }
            if let [stream] = self.streams.as_mut_slice()
                && matches!(stream.input, StreamInput::Image(_))
                && stream.progression.is_some()
                && granule < self.meta.granules
            {
                let start = self.marks.at(granule, 0)?;
                let end = if granule + 1 < self.meta.granules {
                    self.marks.at(granule + 1, 0)?
                } else {
                    Mark {
                        block: stream.len,
                        offset: 0,
                    }
                };
                if let Some((header, range)) = stream.progression_bounds(start, end, end.block)? {
                    let decoded_bytes = range.len() as u64;
                    if out
                        .read_packed_range(
                            self.meta.layout().rows(granule),
                            stream.parameters(start.block),
                            &header,
                            range,
                        )
                        .map_err(|e| e.with_context(format_args!("part file {}", stream.path)))?
                    {
                        stream.note_progression_decoded(
                            start.block,
                            header.block_len() as u64,
                            decoded_bytes,
                        );
                        return Ok(());
                    }
                }
            }
            return self.with_granule(granule, |_, rows, inputs| out.read_streams(rows, inputs));
        }
        let mut values = Vec::new();
        self.read_granule(granule, &mut values)?;
        for value in values {
            out.push(value)?;
        }
        Ok(())
    }

    /** Read one binary string period when there are no sparse patches to apply. */
    pub(crate) fn string_period(
        &mut self,
        granule: u64,
        out: &mut ColumnBuffer,
    ) -> Result<Option<usize>> {
        if self.patch.is_some() || self.ty != DataType::String {
            return Ok(None);
        }
        let cycle = &self.meta.columns[self.column].string_cycle;
        if !cycle.is_empty() {
            let layout = self.meta.layout();
            let first = (layout.first(granule) % cycle.len() as u64) as usize;
            let span = layout.rows(granule).min(cycle.len());
            for value in cycle[first..].iter().chain(cycle).take(span) {
                out.push_bytes(value)?;
            }
            return Ok(Some(span));
        }
        let mut period = None;
        self.with_granule(granule, |_, rows, inputs| {
            period = Some(out.read_string_period(rows, &mut inputs[0])?);
            Ok(())
        })?;
        Ok(period)
    }

    /** Read just the validity stream when the consumer only counts a nullable scalar. */
    pub(crate) fn try_read_null_map(
        &mut self,
        granule: u64,
        out: &mut ColumnBuffer,
    ) -> Result<bool> {
        if self.patch.is_some() || self.streams.len() != 2 || !out.supports_null_map() {
            return Ok(false);
        }
        if granule < self.meta.granules && self.streams[0].cached.is_none() {
            let rows = self.meta.layout().rows(granule);
            let (start, end) = self.granule_stream_marks(granule, 0)?;
            if let Some((header, range, block_offset)) =
                self.streams[0].single_block_bounds(start, end, Some(end.block))?
                && header.method == Method::Rle as u8
                && range.len() == rows
            {
                let block_bytes = self.streams[0].block_bytes(block_offset, header.block_len());
                if let Some((_, val)) = rle_constant_value(block_bytes, &header).map_err(|e| {
                    e.with_context(format_args!("part file {}", self.streams[0].path))
                })? && val.len() == 1
                    && val[0] <= 1
                {
                    let flag = val[0];
                    out.append_constant_null_map(flag, rows)?;
                    self.streams[0].note_progression_decoded(
                        block_offset,
                        header.block_len() as u64,
                        rows as u64,
                    );
                    return Ok(true);
                }
            }
        }
        self.with_granule_selected(granule, Some(&[true, false]), |_, rows, inputs| {
            let flags = std::mem::take(&mut inputs[0]);
            if flags.len() != rows {
                return Err(Error::format("invalid null map length"));
            }
            out.append_null_map(flags)
        })?;
        Ok(true)
    }

    /** Return `(start, end)` marks for a single stream of `granule`. */
    fn granule_stream_marks(&mut self, granule: u64, stream_idx: usize) -> Result<(Mark, Mark)> {
        let start = self.marks.at(granule, stream_idx)?;
        let end = if granule + 1 < self.meta.granules {
            self.marks.at(granule + 1, stream_idx)?
        } else {
            Mark {
                block: self.streams[stream_idx].len,
                offset: 0,
            }
        };
        Ok((start, end))
    }

    /**
     * Direct `ColumnBuffer::from_string_dict_u8/u16` fast path for plain `String` columns
     * backed by a single `Method::StringPacked(Dict)` block.
     */
    fn try_read_granule_string_dict(
        &mut self,
        granule: u64,
        out: &mut ColumnBuffer,
    ) -> Result<bool> {
        let rows = self.meta.layout().rows(granule);
        let (start, end) = self.granule_stream_marks(granule, 0)?;
        let Some((header, byte_range, block_offset)) =
            self.streams[0].single_block_bounds(start, end, Some(end.block))?
        else {
            return Ok(false);
        };
        if header.method != Method::StringPacked as u8 {
            return Ok(false);
        }
        let info = {
            let block_bytes = self.streams[0].block_bytes(block_offset, header.block_len());
            inspect_string_block(block_bytes, &header)
                .map_err(|e| e.with_context(format_args!("part file {}", self.streams[0].path)))?
        };
        let Some(info) = info else {
            return Ok(false);
        };
        if info.sub_mode != StringSubMode::Dict {
            return Ok(false);
        }
        let decoded = self.streams[0].get_or_decode_string_dict(block_offset, &header)?;
        let Some(row_range) =
            map_dict_byte_range(&decoded, byte_range, header.decompressed as usize, rows)?
        else {
            return Ok(false);
        };
        if out.is_empty() {
            let keys = ColumnBuffer::from_string_ends(
                decoded.offsets[1..].to_vec(),
                decoded.bytes.clone(),
            )?;
            *out = match &decoded.codes {
                DictCodes::U8(cs) => {
                    ColumnBuffer::from_string_dict_u8(keys, cs[row_range].to_vec())
                }
                DictCodes::U16(cs) => {
                    ColumnBuffer::from_string_dict_u16(keys, cs[row_range].to_vec())
                }
            };
        } else {
            out.reserve(rows);
            match &decoded.codes {
                DictCodes::U8(cs) => {
                    for &c in &cs[row_range] {
                        let idx = c as usize;
                        let s = &decoded.bytes
                            [decoded.offsets[idx] as usize..decoded.offsets[idx + 1] as usize];
                        out.push_bytes(s)?;
                    }
                }
                DictCodes::U16(cs) => {
                    for &c in &cs[row_range] {
                        let idx = c as usize;
                        let s = &decoded.bytes
                            [decoded.offsets[idx] as usize..decoded.offsets[idx + 1] as usize];
                        out.push_bytes(s)?;
                    }
                }
            }
        }
        self.streams[0].note_progression_decoded(
            block_offset,
            header.block_len() as u64,
            (header.decompressed as u64)
                .min(rows as u64 * 16)
                .max(rows as u64),
        );
        Ok(true)
    }

    /**
     * Selective row decoding for a plain `String` column backed by `Method::StringPacked`
     * (`Dict`, `Fsst`, or `Split`), decoding ONLY the selected rows.
     */
    fn try_read_sparse_string_packed(
        &mut self,
        granule: u64,
        selection: &RowSelection,
        out: &mut ColumnBuffer,
    ) -> Result<bool> {
        if granule >= self.meta.granules || self.streams[0].cached.is_some() {
            return Ok(false);
        }
        let rows = self.meta.layout().rows(granule);
        let kept = selection.len(rows);
        if kept == 0 {
            return Ok(true);
        }
        let (start, end) = self.granule_stream_marks(granule, 0)?;
        let Some((header, byte_range, block_offset)) =
            self.streams[0].single_block_bounds(start, end, Some(end.block))?
        else {
            return Ok(false);
        };
        if header.method != Method::StringPacked as u8 {
            return Ok(false);
        }
        let info = {
            let block_bytes = self.streams[0].block_bytes(block_offset, header.block_len());
            inspect_string_block(block_bytes, &header)
                .map_err(|e| e.with_context(format_args!("part file {}", self.streams[0].path)))?
        };
        let Some(info) = info else {
            return Ok(false);
        };
        match info.sub_mode {
            StringSubMode::Dict => {
                let decoded = self.streams[0].get_or_decode_string_dict(block_offset, &header)?;
                let Some(row_range) =
                    map_dict_byte_range(&decoded, byte_range, header.decompressed as usize, rows)?
                else {
                    return Ok(false);
                };
                if out.is_empty() {
                    let keys = ColumnBuffer::from_string_ends(
                        decoded.offsets[1..].to_vec(),
                        decoded.bytes.clone(),
                    )?;
                    *out = match &decoded.codes {
                        DictCodes::U8(cs) => {
                            let mut compact = Vec::with_capacity(kept);
                            for i in 0..kept {
                                compact.push(cs[row_range.start + selection.source_row(i)]);
                            }
                            ColumnBuffer::from_string_dict_u8(keys, compact)
                        }
                        DictCodes::U16(cs) => {
                            let mut compact = Vec::with_capacity(kept);
                            for i in 0..kept {
                                compact.push(cs[row_range.start + selection.source_row(i)]);
                            }
                            ColumnBuffer::from_string_dict_u16(keys, compact)
                        }
                    };
                } else {
                    out.reserve(kept);
                    match &decoded.codes {
                        DictCodes::U8(cs) => {
                            for i in 0..kept {
                                let idx = cs[row_range.start + selection.source_row(i)] as usize;
                                let s = &decoded.bytes[decoded.offsets[idx] as usize
                                    ..decoded.offsets[idx + 1] as usize];
                                out.push_bytes(s)?;
                            }
                        }
                        DictCodes::U16(cs) => {
                            for i in 0..kept {
                                let idx = cs[row_range.start + selection.source_row(i)] as usize;
                                let s = &decoded.bytes[decoded.offsets[idx] as usize
                                    ..decoded.offsets[idx + 1] as usize];
                                out.push_bytes(s)?;
                            }
                        }
                    }
                }
                self.streams[0].note_progression_decoded(
                    block_offset,
                    header.block_len() as u64,
                    kept as u64,
                );
                Ok(true)
            }
            StringSubMode::Fsst | StringSubMode::Split => {
                let row_range =
                    if byte_range.start == 0 && byte_range.end == header.decompressed as usize {
                        if info.row_count as usize != rows {
                            return Err(Error::format("StringPacked row count mismatch"));
                        }
                        0..rows
                    } else {
                        let ulens =
                            self.streams[0].get_or_decode_string_ulens(block_offset, &header)?;
                        let Some(r) = map_ulens_byte_range(
                            &ulens,
                            byte_range,
                            header.decompressed as usize,
                            rows,
                        )?
                        else {
                            return Ok(false);
                        };
                        r
                    };
                let mut selected_rows = Vec::with_capacity(kept);
                for i in 0..kept {
                    selected_rows.push((row_range.start + selection.source_row(i)) as u32);
                }
                let mut ends = Vec::with_capacity(kept);
                let mut bytes = Vec::new();
                let decoded_ok = {
                    let block_bytes = self.streams[0].block_bytes(block_offset, header.block_len());
                    decode_string_block_selected(
                        block_bytes,
                        &header,
                        &selected_rows,
                        self.streams[0].zstd_dict.as_deref(),
                        &mut ends,
                        &mut bytes,
                    )
                    .map_err(|e| {
                        e.with_context(format_args!("part file {}", self.streams[0].path))
                    })?
                };
                if !decoded_ok {
                    return Ok(false);
                }
                let decoded_bytes = bytes.len() as u64;
                if out.is_empty() {
                    *out = ColumnBuffer::from_string_ends(ends, bytes)?;
                } else {
                    out.reserve(kept);
                    let mut prev = 0usize;
                    for end_pos in ends {
                        let e = end_pos as usize;
                        out.push_bytes(&bytes[prev..e])?;
                        prev = e;
                    }
                }
                self.streams[0].note_progression_decoded(
                    block_offset,
                    header.block_len() as u64,
                    decoded_bytes,
                );
                Ok(true)
            }
        }
    }

    /**
     * Selective row decoding for `Nullable(String)` backed by `Method::StringPacked`
     * (and optional RLE null-map bypass).
     */
    fn try_read_sparse_nullable_string_packed(
        &mut self,
        granule: u64,
        selection: &RowSelection,
        out: &mut ColumnBuffer,
    ) -> Result<bool> {
        if granule >= self.meta.granules
            || self.streams[0].cached.is_some()
            || self.streams[1].cached.is_some()
        {
            return Ok(false);
        }
        let rows = self.meta.layout().rows(granule);
        let kept = selection.len(rows);
        if kept == 0 {
            return Ok(true);
        }
        let null_state = self.peek_null_stream_state(granule, rows)?;
        if matches!(null_state, NullStreamState::AllNull) {
            out.reserve(kept);
            for _ in 0..kept {
                out.push(Value::Null)?;
            }
            return Ok(true);
        }
        let (v_start, v_end) = self.granule_stream_marks(granule, 1)?;
        let Some((header, byte_range, block_offset)) =
            self.streams[1].single_block_bounds(v_start, v_end, Some(v_end.block))?
        else {
            return Ok(false);
        };
        if header.method != Method::StringPacked as u8 {
            return Ok(false);
        }
        let info = {
            let block_bytes = self.streams[1].block_bytes(block_offset, header.block_len());
            inspect_string_block(block_bytes, &header)
                .map_err(|e| e.with_context(format_args!("part file {}", self.streams[1].path)))?
        };
        let Some(info) = info else {
            return Ok(false);
        };
        let null_flags: Option<Vec<u8>> = match null_state {
            NullStreamState::AllNonNull => None,
            NullStreamState::AllNull => unreachable!(),
            NullStreamState::Mixed => {
                let (n_start, n_end) = self.granule_stream_marks(granule, 0)?;
                let raw = self.streams[0].range(n_start, n_end, Some(n_end.block))?;
                if raw.len() != rows || raw.iter().any(|&f| f > 1) {
                    return Err(Error::format("invalid null map"));
                }
                Some(raw.to_vec())
            }
        };
        let row_range = match info.sub_mode {
            StringSubMode::Dict => {
                let decoded = self.streams[1].get_or_decode_string_dict(block_offset, &header)?;
                let Some(r) =
                    map_dict_byte_range(&decoded, byte_range, header.decompressed as usize, rows)?
                else {
                    return Ok(false);
                };
                out.reserve(kept);
                for i in 0..kept {
                    let g_row = selection.source_row(i);
                    if null_flags.as_ref().is_some_and(|flags| flags[g_row] != 0) {
                        out.push(Value::Null)?;
                    } else {
                        let idx = match &decoded.codes {
                            DictCodes::U8(cs) => cs[r.start + g_row] as usize,
                            DictCodes::U16(cs) => cs[r.start + g_row] as usize,
                        };
                        let s = &decoded.bytes
                            [decoded.offsets[idx] as usize..decoded.offsets[idx + 1] as usize];
                        out.push(Value::String(s.into()))?;
                    }
                }
                self.streams[1].note_progression_decoded(
                    block_offset,
                    header.block_len() as u64,
                    kept as u64,
                );
                return Ok(true);
            }
            StringSubMode::Fsst | StringSubMode::Split => {
                if byte_range.start == 0 && byte_range.end == header.decompressed as usize {
                    if info.row_count as usize != rows {
                        return Err(Error::format("StringPacked row count mismatch"));
                    }
                    0..rows
                } else {
                    let ulens =
                        self.streams[1].get_or_decode_string_ulens(block_offset, &header)?;
                    let Some(r) = map_ulens_byte_range(
                        &ulens,
                        byte_range,
                        header.decompressed as usize,
                        rows,
                    )?
                    else {
                        return Ok(false);
                    };
                    r
                }
            }
        };
        let mut selected_rows = Vec::with_capacity(kept);
        for i in 0..kept {
            let g_row = selection.source_row(i);
            if !null_flags.as_ref().is_some_and(|flags| flags[g_row] != 0) {
                selected_rows.push((row_range.start + g_row) as u32);
            }
        }
        let mut ends = Vec::with_capacity(selected_rows.len());
        let mut bytes = Vec::new();
        if !selected_rows.is_empty() {
            let block_bytes = self.streams[1].block_bytes(block_offset, header.block_len());
            let ok = decode_string_block_selected(
                block_bytes,
                &header,
                &selected_rows,
                self.streams[1].zstd_dict.as_deref(),
                &mut ends,
                &mut bytes,
            )
            .map_err(|e| e.with_context(format_args!("part file {}", self.streams[1].path)))?;
            if !ok {
                return Ok(false);
            }
        }
        out.reserve(kept);
        let mut dec_idx = 0usize;
        let mut prev_end = 0usize;
        for i in 0..kept {
            let g_row = selection.source_row(i);
            if null_flags.as_ref().is_some_and(|flags| flags[g_row] != 0) {
                out.push(Value::Null)?;
            } else {
                let end_pos = ends[dec_idx] as usize;
                out.push(Value::String(bytes[prev_end..end_pos].into()))?;
                prev_end = end_pos;
                dec_idx += 1;
            }
        }
        self.streams[1].note_progression_decoded(
            block_offset,
            header.block_len() as u64,
            bytes.len() as u64,
        );
        Ok(true)
    }

    /** Inspect stream 0 of a `Nullable(T)` column for a constant RLE all-zero / all-one block. */
    fn peek_null_stream_state(&mut self, granule: u64, rows: usize) -> Result<NullStreamState> {
        let (n_start, n_end) = self.granule_stream_marks(granule, 0)?;
        let Some((header, range, block_offset)) =
            self.streams[0].single_block_bounds(n_start, n_end, Some(n_end.block))?
        else {
            return Ok(NullStreamState::Mixed);
        };
        if header.method != Method::Rle as u8 || range.len() != rows {
            return Ok(NullStreamState::Mixed);
        }
        let block_bytes = self.streams[0].block_bytes(block_offset, header.block_len());
        let constant = rle_constant_value(block_bytes, &header)
            .map_err(|e| e.with_context(format_args!("part file {}", self.streams[0].path)))?;
        match constant {
            Some((_, [0])) => {
                self.streams[0].note_progression_decoded(
                    block_offset,
                    header.block_len() as u64,
                    rows as u64,
                );
                Ok(NullStreamState::AllNonNull)
            }
            Some((_, [1])) => {
                self.streams[0].note_progression_decoded(
                    block_offset,
                    header.block_len() as u64,
                    rows as u64,
                );
                Ok(NullStreamState::AllNull)
            }
            _ => Ok(NullStreamState::Mixed),
        }
    }

    /**
     * Evaluate a single-column `PREWHERE` predicate directly over encoded `Method::Rle` or
     * `Method::StringPacked` (`Dict` / `Fsst` / `Split`) blocks without decoding full granules.
     *
     * Returns `Ok(Some(matching))` containing strictly ascending relative indices into
     * `selection` (`0..selection.len(rows)`), or `Ok(None)` when the column/expression should
     * fall back to standard full-granule decoding.
     *
     * # Safety & Correctness Invariants
     *
     * - Returns `Ok(None)` immediately when `self.patch.is_some()` or uncompressed block
     *   caching is active.
     * - Evaluates arbitrary expressions ONLY on values/dict entries/runs referenced by at
     *   least one live row in `selection` (preventing spurious runtime errors).
     * - Preserves exact NULL and three-valued logic semantics.
     * - Applies FSST byte-length pre-filters ONLY for `Collation::Binary`.
     */
    pub(crate) fn try_eval_encoded_prewhere(
        &mut self,
        granule: u64,
        col_pos: usize,
        expr: Option<&EvalExpr>,
        rank_filter: Option<EncodedRankFilter<'_>>,
        selection: &RowSelection,
        block_schema: &Arc<ColumnBlockSchema>,
    ) -> Result<Option<RowSelection>> {
        if self.patch.is_some()
            || granule >= self.meta.granules
            || (expr.is_none() && rank_filter.is_none())
        {
            return Ok(None);
        }
        if let Some(expr) = expr {
            // Only handle predicates that reference exclusively `col_pos`.
            let refs = coordinator_expr::column_refs(expr);
            if refs.is_empty() || refs.iter().any(|&r| r != col_pos) {
                return Ok(None);
            }
        }
        let rows = self.meta.layout().rows(granule);
        let total = selection.len(rows);
        if total == 0 {
            return Ok(Some(RowSelection::indices(Vec::new())));
        }

        // Fast path 0: Part-verified repeating string cycles evaluate filters once per phase
        // without materializing the granule's full string buffer.
        if self.ty == DataType::String && !self.meta.columns[self.column].string_cycle.is_empty() {
            return self.try_eval_string_cycle_prewhere(
                granule,
                rows,
                col_pos,
                expr,
                rank_filter,
                selection,
                block_schema,
            );
        }

        if self.streams.is_empty() || self.streams.iter().any(|s| s.cached.is_some()) {
            return Ok(None);
        }

        let nullable = matches!(self.ty, DataType::Nullable(_));
        let expected_streams = 1 + usize::from(nullable);
        if self.streams.len() != expected_streams {
            return Ok(None);
        }

        // Fast path A: Nullable `.null` stream RLE checks (AllNull, AllNonNull, or RLE IS [NOT] NULL).
        let null_state = if nullable {
            let state = self.peek_null_stream_state(granule, rows)?;
            match state {
                NullStreamState::AllNull => {
                    let mut tiny = ColumnBuffer::new(&self.ty);
                    tiny.push(Value::Null)?;
                    let matched =
                        eval_tiny_filters(expr, rank_filter, col_pos, block_schema, tiny)?;
                    return Ok(Some(if matched.len(1) == 1 {
                        RowSelection::All
                    } else {
                        RowSelection::indices(Vec::new())
                    }));
                }
                NullStreamState::AllNonNull => {
                    if rank_filter.is_none()
                        && let Some(expr) = expr
                        && let Some(is_null_match) = match_is_null_expr(expr, col_pos)
                    {
                        return Ok(Some(if is_null_match {
                            RowSelection::indices(Vec::new())
                        } else {
                            RowSelection::All
                        }));
                    }
                    NullStreamState::AllNonNull
                }
                NullStreamState::Mixed => {
                    // Direct RLE run-level evaluation for `IS NULL` / `IS NOT NULL` without touching value stream.
                    if rank_filter.is_none()
                        && let Some(expr) = expr
                        && let Some(want_null) = match_is_null_expr(expr, col_pos)
                        && let Some(sel) =
                            self.try_eval_rle_null_check(granule, rows, selection, want_null)?
                    {
                        return Ok(Some(sel));
                    }
                    NullStreamState::Mixed
                }
            }
        } else {
            NullStreamState::AllNonNull
        };

        let val_stream_idx = usize::from(nullable);
        let base_ty = self.ty.remove_nullable().clone();

        // Fast path B: Fixed-width `Method::Rle` run-level predicate pushdown.
        if (!nullable || matches!(null_state, NullStreamState::AllNonNull))
            && let Some(width) = fixed_size(&base_ty).filter(|w| matches!(w, 1 | 2 | 4 | 8 | 16))
            && let Some(sel) = self.try_eval_rle_value_prewhere(
                granule,
                val_stream_idx,
                rows,
                width,
                nullable,
                col_pos,
                expr,
                rank_filter,
                selection,
                block_schema,
            )?
        {
            return Ok(Some(sel));
        }

        // Fast path C: `Method::StringPacked` (`Dict` / `Fsst` / `Split`) pushdown.
        if base_ty == DataType::String {
            return self.try_eval_string_packed_prewhere(
                granule,
                val_stream_idx,
                rows,
                nullable,
                null_state,
                col_pos,
                expr,
                rank_filter,
                selection,
                block_schema,
            );
        }

        Ok(None)
    }

    /** Evaluate `PREWHERE` and/or `RankSelection` once per phase over a verified `string_cycle`. */
    #[allow(clippy::too_many_arguments)]
    fn try_eval_string_cycle_prewhere(
        &self,
        granule: u64,
        rows: usize,
        col_pos: usize,
        expr: Option<&EvalExpr>,
        rank_filter: Option<EncodedRankFilter<'_>>,
        selection: &RowSelection,
        block_schema: &Arc<ColumnBlockSchema>,
    ) -> Result<Option<RowSelection>> {
        let cycle = &self.meta.columns[self.column].string_cycle;
        let period = cycle.len();
        let total = selection.len(rows);
        let first = (self.meta.layout().first(granule) % period as u64) as usize;
        let all_phases_live = total >= period && !matches!(selection, RowSelection::Indices(_));

        let mut phase_ok = vec![false; period];
        let good_count: usize;
        if all_phases_live {
            let mut tiny = ColumnBuffer::new(&self.ty);
            tiny.reserve(period);
            for entry in cycle {
                tiny.push_bytes(entry)?;
            }
            let matched = eval_tiny_filters(expr, rank_filter, col_pos, block_schema, tiny)?;
            good_count = matched.len(period);
            if good_count == 0 {
                return Ok(Some(RowSelection::indices(Vec::new())));
            }
            if good_count == period {
                return Ok(Some(RowSelection::All));
            }
            for i in 0..good_count {
                phase_ok[matched.source_row(i)] = true;
            }
        } else {
            let mut seen = vec![false; period];
            for pos in 0..total {
                let phase = (first + selection.source_row(pos)) % period;
                seen[phase] = true;
            }
            let mut live_phases = Vec::new();
            for (phase, &used) in seen.iter().enumerate() {
                if used {
                    live_phases.push(phase);
                }
            }
            let probe_rows = live_phases.len();
            if probe_rows == 0 {
                return Ok(Some(RowSelection::indices(Vec::new())));
            }
            let mut tiny = ColumnBuffer::new(&self.ty);
            tiny.reserve(probe_rows);
            for &phase in &live_phases {
                tiny.push_bytes(&cycle[phase])?;
            }
            let matched = eval_tiny_filters(expr, rank_filter, col_pos, block_schema, tiny)?;
            good_count = matched.len(probe_rows);
            if good_count == 0 {
                return Ok(Some(RowSelection::indices(Vec::new())));
            }
            if good_count == probe_rows {
                return Ok(Some(RowSelection::All));
            }
            for i in 0..good_count {
                phase_ok[live_phases[matched.source_row(i)]] = true;
            }
        }

        let out = match selection {
            RowSelection::All | RowSelection::Range { .. } => {
                let start = match selection {
                    RowSelection::Range { start, .. } => *start as usize,
                    _ => 0,
                };
                let base_phase = (first + start) % period;
                let mut good_offsets = Vec::with_capacity(good_count);
                for off in 0..period {
                    if phase_ok[(base_phase + off) % period] {
                        good_offsets.push(off);
                    }
                }
                let mut out = Vec::with_capacity((total / period + 1) * good_offsets.len());
                let mut base = 0usize;
                while base < total {
                    for &off in &good_offsets {
                        let pos = base + off;
                        if pos < total {
                            out.push(pos as u32);
                        }
                    }
                    base += period;
                }
                out
            }
            RowSelection::Indices(indices) => {
                let mut out = Vec::new();
                for (pos, &g_row) in indices.iter().enumerate() {
                    if phase_ok[(first + g_row as usize) % period] {
                        out.push(pos as u32);
                    }
                }
                out
            }
        };
        Ok(Some(if out.len() == total {
            RowSelection::All
        } else {
            RowSelection::indices(out)
        }))
    }

    /** Evaluate `IS NULL` / `IS NOT NULL` directly over RLE runs of the `.null` stream. */
    fn try_eval_rle_null_check(
        &mut self,
        granule: u64,
        rows: usize,
        selection: &RowSelection,
        want_null: bool,
    ) -> Result<Option<RowSelection>> {
        let (start, end) = self.granule_stream_marks(granule, 0)?;
        let Some((header, byte_range, block_offset)) =
            self.streams[0].single_block_bounds(start, end, Some(end.block))?
        else {
            return Ok(None);
        };
        if header.method != Method::Rle as u8 || byte_range.len() != rows {
            return Ok(None);
        }
        let start_row = byte_range.start;
        let end_row = byte_range.end;
        let total = selection.len(rows);
        let mut sel_pos = 0usize;
        let mut matching = Vec::new();
        let target_flag = u8::from(want_null);
        let visited = {
            let block_bytes = self.streams[0].block_bytes(block_offset, header.block_len());
            filter_rle_runs(
                block_bytes,
                &header,
                self.streams[0].zstd_dict.as_deref(),
                |val, run_start, run_len| {
                    if val.len() != 1 || val[0] > 1 {
                        return Err(Error::format("invalid null map"));
                    }
                    let r_start = run_start as usize;
                    if r_start >= end_row {
                        return Ok(false);
                    }
                    let r_lo = r_start.max(start_row);
                    let r_hi = (r_start + run_len as usize).min(end_row);
                    if r_hi <= r_lo {
                        return Ok(true);
                    }
                    let g_lo = r_lo - start_row;
                    let g_hi = r_hi - start_row;
                    while sel_pos < total && selection.source_row(sel_pos) < g_lo {
                        sel_pos += 1;
                    }
                    let match_start = sel_pos;
                    while sel_pos < total && selection.source_row(sel_pos) < g_hi {
                        sel_pos += 1;
                    }
                    if val[0] == target_flag {
                        for pos in match_start..sel_pos {
                            matching.push(pos as u32);
                        }
                    }
                    Ok(sel_pos < total)
                },
            )
            .map_err(|e| e.with_context(format_args!("part file {}", self.streams[0].path)))?
        };
        if !visited {
            return Ok(None);
        }
        self.streams[0].note_progression_decoded(
            block_offset,
            header.block_len() as u64,
            rows as u64,
        );
        Ok(Some(if matching.len() == total {
            RowSelection::All
        } else {
            RowSelection::indices(matching)
        }))
    }

    /** Evaluate any single-column predicate once per live run of a fixed-width `Method::Rle` block. */
    #[allow(clippy::too_many_arguments)]
    fn try_eval_rle_value_prewhere(
        &mut self,
        granule: u64,
        stream_idx: usize,
        rows: usize,
        width: usize,
        nullable: bool,
        col_pos: usize,
        expr: Option<&EvalExpr>,
        rank_filter: Option<EncodedRankFilter<'_>>,
        selection: &RowSelection,
        block_schema: &Arc<ColumnBlockSchema>,
    ) -> Result<Option<RowSelection>> {
        let (start, end) = self.granule_stream_marks(granule, stream_idx)?;
        let Some((header, byte_range, block_offset)) =
            self.streams[stream_idx].single_block_bounds(start, end, Some(end.block))?
        else {
            return Ok(None);
        };
        if header.method != Method::Rle as u8 {
            return Ok(None);
        }
        if !byte_range.start.is_multiple_of(width)
            || !byte_range.end.is_multiple_of(width)
            || (byte_range.end - byte_range.start) / width != rows
        {
            return Ok(None);
        }
        let start_row = byte_range.start / width;
        let end_row = byte_range.end / width;
        let total = selection.len(rows);
        let mut sel_pos = 0usize;
        let mut live_bytes: Vec<u8> = Vec::new();
        let mut live_ranges: Vec<Range<usize>> = Vec::new();
        let visited = {
            let block_bytes =
                self.streams[stream_idx].block_bytes(block_offset, header.block_len());
            filter_rle_runs(
                block_bytes,
                &header,
                self.streams[stream_idx].zstd_dict.as_deref(),
                |val, run_start, run_len| {
                    if val.len() != width {
                        return Err(Error::format("invalid RLE element width"));
                    }
                    let r_start = run_start as usize;
                    if r_start >= end_row {
                        return Ok(false);
                    }
                    let r_lo = r_start.max(start_row);
                    let r_hi = (r_start + run_len as usize).min(end_row);
                    if r_hi <= r_lo {
                        return Ok(true);
                    }
                    let g_lo = r_lo - start_row;
                    let g_hi = r_hi - start_row;
                    while sel_pos < total && selection.source_row(sel_pos) < g_lo {
                        sel_pos += 1;
                    }
                    let match_start = sel_pos;
                    while sel_pos < total && selection.source_row(sel_pos) < g_hi {
                        sel_pos += 1;
                    }
                    if sel_pos > match_start {
                        live_bytes.extend_from_slice(val);
                        live_ranges.push(match_start..sel_pos);
                    }
                    Ok(sel_pos < total)
                },
            )
            .map_err(|e| {
                e.with_context(format_args!("part file {}", self.streams[stream_idx].path))
            })?
        };
        if !visited {
            return Ok(None);
        }
        let run_count = live_ranges.len();
        if run_count == 0 {
            return Ok(Some(RowSelection::indices(Vec::new())));
        }
        let mut tiny = ColumnBuffer::new(&self.ty);
        if nullable {
            let nulls = vec![0u8; run_count];
            tiny.read_streams(run_count, &mut [nulls.as_slice(), live_bytes.as_slice()])?;
        } else {
            tiny.read_streams(run_count, &mut [live_bytes.as_slice()])?;
        }
        let run_matches = eval_tiny_filters(expr, rank_filter, col_pos, block_schema, tiny)?;
        self.streams[stream_idx].note_progression_decoded(
            block_offset,
            header.block_len() as u64,
            (run_count * width) as u64,
        );
        let matched_runs = run_matches.len(run_count);
        if matched_runs == 0 {
            return Ok(Some(RowSelection::indices(Vec::new())));
        }
        if matched_runs == run_count {
            return Ok(Some(RowSelection::All));
        }
        let mut out = Vec::new();
        for i in 0..matched_runs {
            let r = run_matches.source_row(i);
            for pos in live_ranges[r].clone() {
                out.push(pos as u32);
            }
        }
        Ok(Some(if out.len() == total {
            RowSelection::All
        } else {
            RowSelection::indices(out)
        }))
    }

    /** Evaluate a `PREWHERE` predicate over a `Method::StringPacked` (`Dict`, `Fsst`, or `Split`) block. */
    #[allow(clippy::too_many_arguments)]
    fn try_eval_string_packed_prewhere(
        &mut self,
        granule: u64,
        stream_idx: usize,
        rows: usize,
        nullable: bool,
        null_state: NullStreamState,
        col_pos: usize,
        expr: Option<&EvalExpr>,
        rank_filter: Option<EncodedRankFilter<'_>>,
        selection: &RowSelection,
        block_schema: &Arc<ColumnBlockSchema>,
    ) -> Result<Option<RowSelection>> {
        let (start, end) = self.granule_stream_marks(granule, stream_idx)?;
        let Some((header, byte_range, block_offset)) =
            self.streams[stream_idx].single_block_bounds(start, end, Some(end.block))?
        else {
            return Ok(None);
        };
        if header.method != Method::StringPacked as u8 {
            return Ok(None);
        }
        let info = {
            let block_bytes =
                self.streams[stream_idx].block_bytes(block_offset, header.block_len());
            inspect_string_block(block_bytes, &header).map_err(|e| {
                e.with_context(format_args!("part file {}", self.streams[stream_idx].path))
            })?
        };
        let Some(info) = info else {
            return Ok(None);
        };
        let total = selection.len(rows);

        match info.sub_mode {
            StringSubMode::Dict => {
                let decoded =
                    self.streams[stream_idx].get_or_decode_string_dict(block_offset, &header)?;
                let Some(row_range) =
                    map_dict_byte_range(&decoded, byte_range, header.decompressed as usize, rows)?
                else {
                    return Ok(None);
                };
                let null_flags: Option<Vec<u8>> =
                    if nullable && matches!(null_state, NullStreamState::Mixed) {
                        let (n_start, n_end) = self.granule_stream_marks(granule, 0)?;
                        let raw = self.streams[0].range(n_start, n_end, Some(n_end.block))?;
                        if raw.len() != rows || raw.iter().any(|&f| f > 1) {
                            return Err(Error::format("invalid null map"));
                        }
                        Some(raw.to_vec())
                    } else {
                        None
                    };

                let dict_count = decoded.offsets.len() - 1;
                let mut has_live_null = false;
                let mut live_ids = Vec::new();
                if null_flags.is_none()
                    && dict_count <= 256
                    && let DictCodes::U8(cs) = &decoded.codes
                {
                    let mut live_seen = [false; 256];
                    match selection.contiguous(&cs[row_range.clone()]) {
                        Some(slice) => {
                            for &code in slice {
                                live_seen[code as usize] = true;
                            }
                        }
                        None => {
                            for pos in 0..total {
                                live_seen
                                    [cs[row_range.start + selection.source_row(pos)] as usize] =
                                    true;
                            }
                        }
                    }
                    for (id, &used) in live_seen[..dict_count].iter().enumerate() {
                        if used {
                            live_ids.push(id);
                        }
                    }
                } else {
                    let mut live_seen = vec![false; dict_count];
                    for pos in 0..total {
                        let g_row = selection.source_row(pos);
                        if null_flags.as_ref().is_some_and(|flags| flags[g_row] != 0) {
                            has_live_null = true;
                            continue;
                        }
                        let code = match &decoded.codes {
                            DictCodes::U8(cs) => cs[row_range.start + g_row] as usize,
                            DictCodes::U16(cs) => cs[row_range.start + g_row] as usize,
                        };
                        live_seen[code] = true;
                    }
                    for (id, &used) in live_seen.iter().enumerate() {
                        if used {
                            live_ids.push(id);
                        }
                    }
                }
                let probe_rows = live_ids.len() + usize::from(has_live_null);
                if probe_rows == 0 {
                    return Ok(Some(RowSelection::indices(Vec::new())));
                }
                let mut tiny = ColumnBuffer::new(&self.ty);
                tiny.reserve(probe_rows);
                for &id in &live_ids {
                    let s = &decoded.bytes
                        [decoded.offsets[id] as usize..decoded.offsets[id + 1] as usize];
                    if nullable {
                        tiny.push(Value::String(s.into()))?;
                    } else {
                        tiny.push_bytes(s)?;
                    }
                }
                if has_live_null {
                    tiny.push(Value::Null)?;
                }
                let probe_matches =
                    eval_tiny_filters(expr, rank_filter, col_pos, block_schema, tiny)?;
                self.streams[stream_idx].note_progression_decoded(
                    block_offset,
                    header.block_len() as u64,
                    decoded.bytes.len() as u64,
                );
                let matched_probes = probe_matches.len(probe_rows);
                if matched_probes == 0 {
                    return Ok(Some(RowSelection::indices(Vec::new())));
                }
                if matched_probes == probe_rows {
                    return Ok(Some(RowSelection::All));
                }

                let mut dict_match = vec![false; dict_count];
                let mut null_matches = false;
                for i in 0..matched_probes {
                    let idx = probe_matches.source_row(i);
                    if idx < live_ids.len() {
                        dict_match[live_ids[idx]] = true;
                    } else {
                        null_matches = true;
                    }
                }

                let mut out = Vec::new();
                if null_flags.is_none()
                    && let DictCodes::U8(cs) = &decoded.codes
                    && let Some(slice) = selection.contiguous(&cs[row_range.clone()])
                {
                    for (pos, &code) in slice.iter().enumerate() {
                        if dict_match[code as usize] {
                            out.push(pos as u32);
                        }
                    }
                } else {
                    for pos in 0..total {
                        let g_row = selection.source_row(pos);
                        let hit = if null_flags.as_ref().is_some_and(|flags| flags[g_row] != 0) {
                            null_matches
                        } else {
                            let code = match &decoded.codes {
                                DictCodes::U8(cs) => cs[row_range.start + g_row] as usize,
                                DictCodes::U16(cs) => cs[row_range.start + g_row] as usize,
                            };
                            dict_match[code]
                        };
                        if hit {
                            out.push(pos as u32);
                        }
                    }
                }
                Ok(Some(if out.len() == total {
                    RowSelection::All
                } else {
                    RowSelection::indices(out)
                }))
            }
            StringSubMode::Fsst | StringSubMode::Split => {
                if rank_filter.is_some() {
                    return Ok(None);
                }
                let Some(expr) = expr else {
                    return Ok(None);
                };
                let Some(filter) = extract_binary_string_length_filter(expr, col_pos) else {
                    return Ok(None);
                };
                let ulens =
                    self.streams[stream_idx].get_or_decode_string_ulens(block_offset, &header)?;
                let Some(row_range) =
                    map_ulens_byte_range(&ulens, byte_range, header.decompressed as usize, rows)?
                else {
                    return Ok(None);
                };
                let null_flags: Option<Vec<u8>> =
                    if nullable && matches!(null_state, NullStreamState::Mixed) {
                        let (n_start, n_end) = self.granule_stream_marks(granule, 0)?;
                        let raw = self.streams[0].range(n_start, n_end, Some(n_end.block))?;
                        if raw.len() != rows || raw.iter().any(|&f| f > 1) {
                            return Err(Error::format("invalid null map"));
                        }
                        Some(raw.to_vec())
                    } else {
                        None
                    };

                let mut accepted_positions: Vec<u32> = Vec::new();
                let mut candidate_positions: Vec<u32> = Vec::new();
                let mut candidate_block_rows: Vec<u32> = Vec::new();

                for pos in 0..total {
                    let g_row = selection.source_row(pos);
                    if null_flags.as_ref().is_some_and(|flags| flags[g_row] != 0) {
                        // All extracted filters are strict non-null-safe predicates: NULL is falsy.
                        continue;
                    }
                    let ulen = ulens[row_range.start + g_row];
                    match filter.classify_len(ulen) {
                        LenDecision::Reject => {}
                        LenDecision::Accept => accepted_positions.push(pos as u32),
                        LenDecision::CheckBytes => {
                            candidate_positions.push(pos as u32);
                            candidate_block_rows.push((row_range.start + g_row) as u32);
                        }
                    }
                }

                // If a LIKE/bound length pre-filter cannot eliminate at least half of the
                // granule's rows, fall back to the standard single-pass block reader to avoid
                // redundant CRC checks, extra String buffer copies, and deferred re-decoding.
                if matches!(filter, BinaryStringLenFilter::MinMaxBounds { .. })
                    && accepted_positions.is_empty()
                    && candidate_block_rows.len().saturating_mul(2) >= rows
                {
                    return Ok(None);
                }

                let mut verified_positions: Vec<u32> = Vec::new();
                let mut decoded_bytes = 0u64;
                if !candidate_block_rows.is_empty() {
                    let mut ends = Vec::with_capacity(candidate_block_rows.len());
                    let mut bytes = Vec::new();
                    {
                        let block_bytes =
                            self.streams[stream_idx].block_bytes(block_offset, header.block_len());
                        let ok = decode_string_block_selected(
                            block_bytes,
                            &header,
                            &candidate_block_rows,
                            self.streams[stream_idx].zstd_dict.as_deref(),
                            &mut ends,
                            &mut bytes,
                        )
                        .map_err(|e| {
                            e.with_context(format_args!(
                                "part file {}",
                                self.streams[stream_idx].path
                            ))
                        })?;
                        if !ok {
                            return Ok(None);
                        }
                    }
                    decoded_bytes = bytes.len() as u64;
                    match &filter {
                        BinaryStringLenFilter::EqOrIn {
                            needles, negate, ..
                        } => {
                            let mut prev = 0usize;
                            for (i, &end_pos) in ends.iter().enumerate() {
                                let s = &bytes[prev..end_pos as usize];
                                prev = end_pos as usize;
                                let hit = needles.iter().any(|n| n.as_slice() == s);
                                if if *negate { !hit } else { hit } {
                                    verified_positions.push(candidate_positions[i]);
                                }
                            }
                        }
                        BinaryStringLenFilter::MinMaxBounds { .. } => {
                            let mut tiny = ColumnBuffer::new(&self.ty);
                            tiny.reserve(ends.len());
                            let mut prev = 0usize;
                            for &end_pos in &ends {
                                let s = &bytes[prev..end_pos as usize];
                                prev = end_pos as usize;
                                if nullable {
                                    tiny.push(Value::String(s.into()))?;
                                } else {
                                    tiny.push_bytes(s)?;
                                }
                            }
                            let matched = eval_tiny_column(expr, col_pos, block_schema, tiny)?;
                            for i in 0..matched.len(ends.len()) {
                                verified_positions.push(candidate_positions[matched.source_row(i)]);
                            }
                        }
                    }
                }
                self.streams[stream_idx].note_progression_decoded(
                    block_offset,
                    header.block_len() as u64,
                    decoded_bytes,
                );

                // Merge two sorted disjoint vectors into one strictly ascending Vec<u32>.
                let merged = if accepted_positions.is_empty() {
                    verified_positions
                } else if verified_positions.is_empty() {
                    accepted_positions
                } else {
                    let mut out =
                        Vec::with_capacity(accepted_positions.len() + verified_positions.len());
                    let (mut i, mut j) = (0usize, 0usize);
                    while i < accepted_positions.len() && j < verified_positions.len() {
                        if accepted_positions[i] < verified_positions[j] {
                            out.push(accepted_positions[i]);
                            i += 1;
                        } else {
                            out.push(verified_positions[j]);
                            j += 1;
                        }
                    }
                    out.extend_from_slice(&accepted_positions[i..]);
                    out.extend_from_slice(&verified_positions[j..]);
                    out
                };
                Ok(Some(if merged.len() == total {
                    RowSelection::All
                } else {
                    RowSelection::indices(merged)
                }))
            }
        }
    }

    /**
     * Find the bytes of granule `granule` in each stream and hand them to `decode` with
     * the column's type and the granule's rows; `decode` advances each input past what it
     * reads, and every byte of the granule must be read.
     */
    fn with_granule(
        &mut self,
        granule: u64,
        decode: impl FnOnce(&DataType, usize, &mut [&[u8]]) -> Result<()>,
    ) -> Result<()> {
        self.with_granule_selected(granule, None, decode)
    }

    fn with_granule_selected(
        &mut self,
        granule: u64,
        selected: Option<&[bool]>,
        decode: impl FnOnce(&DataType, usize, &mut [&[u8]]) -> Result<()>,
    ) -> Result<()> {
        if selected.is_some_and(|selected| selected.len() != self.streams.len()) {
            return Err(Error::internal(
                "QBit stream selection has the wrong length",
            ));
        }
        if granule >= self.meta.granules {
            return Err(Error::internal(format!(
                "granule {granule} of a part of {}",
                self.meta.granules
            )));
        }
        self.marks.read(granule, &mut self.start)?;
        if granule + 1 < self.meta.granules {
            self.marks.read(granule + 1, &mut self.end)?;
        } else {
            self.end.clear();
            self.end.extend(self.streams.iter().map(|s| Mark {
                block: s.len,
                offset: 0,
            }));
        }
        let rows = self.meta.layout().rows(granule);
        // The first stream's path names the column in messages.
        let path = self
            .streams
            .first()
            .map(|s| s.path.clone())
            .unwrap_or_default();
        let through = self.read_through;
        if let Some(window) = through
            && self.ahead_at != Some(window)
        {
            if window.end > granule + 1 && window.end < self.meta.granules {
                self.marks.read(window.end, &mut self.ahead_marks)?;
            }
            if let Some((start, end)) = window.next {
                self.marks.read(start, &mut self.next_start)?;
                if end < self.meta.granules {
                    self.marks.read(end, &mut self.next_end)?;
                }
            }
            self.ahead_at = Some(window);
        }
        let mut inputs = Vec::with_capacity(self.streams.len());
        for (index, ((stream, &start), &end)) in self
            .streams
            .iter_mut()
            .zip(&self.start)
            .zip(&self.end)
            .enumerate()
        {
            if selected.is_some_and(|selected| !selected[index]) {
                inputs.push(&[][..]);
            } else {
                let ahead = through.map(|window| {
                    let bound = if window.end <= granule + 1 {
                        end.block
                    } else if window.end >= self.meta.granules {
                        stream.len
                    } else {
                        self.ahead_marks[index].block
                    };
                    // A gap in selected rows can fall inside a block we must read anyway.
                    if let Some((_, next_end)) = window.next
                        && self.next_start[index].block == bound
                    {
                        if next_end >= self.meta.granules {
                            stream.len
                        } else {
                            self.next_end[index].block
                        }
                    } else {
                        bound
                    }
                });
                inputs.push(stream.range(start, end, ahead)?);
            }
        }
        decode(&self.ty, rows, &mut inputs)
            .map_err(|e| e.with_context(format_args!("granule {granule} of part file {path}")))?;
        if let Some(rest) = inputs.iter().find(|input| !input.is_empty()) {
            return Err(Error::format(format!(
                "granule {granule} of part file {path} has {} bytes past its {rows} rows",
                rest.len()
            )));
        }
        Ok(())
    }
}

/**
 * The decompressed bytes a stream window holds: blocks decoded into the reusable owned
 * buffer, or one block shared with the uncompressed cache, kept without a copy until a
 * following block has to be appended.
 */
enum Window {
    Owned(Vec<u8>),
    Shared(Arc<[u8]>),
}

impl Default for Window {
    fn default() -> Self {
        Self::Owned(Vec::new())
    }
}

impl Window {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Owned(data) => data,
            Self::Shared(data) => data,
        }
    }

    fn len(&self) -> usize {
        self.bytes().len()
    }

    fn clear(&mut self) {
        match self {
            Self::Owned(data) => data.clear(),
            Self::Shared(_) => *self = Self::Owned(Vec::new()),
        }
    }

    fn owned_mut(&mut self) -> &mut Vec<u8> {
        if let Self::Shared(data) = self {
            *self = Self::Owned(data.to_vec());
        }
        match self {
            Self::Owned(data) => data,
            Self::Shared(_) => unreachable!("the window was just made owned"),
        }
    }

    /** Append a block read through the cache, sharing it instead of copying when the window is fresh. */
    fn append_cached(&mut self, block: Arc<[u8]>, fresh: bool) {
        if fresh {
            *self = Self::Shared(block);
        } else {
            self.owned_mut().extend_from_slice(&block);
        }
    }
}

/** An immutable packed stream already in memory can also serve a granule spanning
 * two encoded blocks without opening its file again. */
enum StreamInput {
    File(Arc<dyn StoreFile>),
    Image(Arc<[u8]>),
}

impl StreamInput {
    fn read(&self, offset: u64, bytes: &mut [u8], io: Option<&QueryIo>) -> Result<()> {
        match self {
            Self::File(file) => {
                if let Some(io) = io {
                    io.add_stream_read(bytes.len());
                }
                file.read_exact_at(bytes, offset)
            }
            Self::Image(image) => {
                let part = usize::try_from(offset)
                    .ok()
                    .and_then(|at| image.get(at..))
                    .and_then(|rest| rest.get(..bytes.len()))
                    .ok_or_else(|| Error::format("read past the packed stream"))?;
                bytes.copy_from_slice(part);
                Ok(())
            }
        }
    }
}

/**
 * One stream file, read as a window of consecutive decompressed blocks: a granule that
 * starts in the window's last block reuses it instead of reading it again.
 */
struct StreamReader {
    io: Option<Arc<QueryIo>>,
    sharing: Option<Arc<SharedFiles>>,
    boundaries: Vec<(u64, usize)>,
    observer: Option<Arc<dyn crate::Observer>>,
    path: Arc<str>,
    input: StreamInput,
    cached: Option<(Arc<PartCache>, PartKey, u32, u32)>,
    /** Optional compiled per-stream ZSTD decoder dictionary for `Method::ZstdDict`. */
    zstd_dict: Option<Arc<CompiledZstdDict>>,
    /** The file's recorded length; nothing past it is read. */
    len: u64,
    /** Upper bound for speculative reads within the assigned task. */
    read_end: u64,
    read_ahead: ReadAhead,
    /** The decompressed data of the held blocks, one after another. */
    data: Window,
    /** Bytes before this offset belong to discarded blocks. */
    data_start: usize,
    /** Each held block's file offset and the offset of its data in `data`. */
    held: Vec<(u64, usize)>,
    /** The file offset after the last held block. */
    next: u64,
    /** A large sequential read-ahead buffer; block headers and bodies share it. */
    raw: Vec<u8>,
    raw_offset: u64,
    /** Granule-sized output for parameter-only numeric streams. */
    progression: Option<Vec<u8>>,
    /** Optional per-scan telemetry collector (`None` when profiling is disabled). */
    metrics: Option<Arc<ScanMetrics>>,
    /** Last packed progression block offset whose compressed bytes were recorded. */
    last_progression_block: Option<u64>,
    /** Cached decoded dictionary for consecutive granules sharing one `StringPacked::Dict` block. */
    cached_string_dict: Option<(u64, Arc<DecodedStringDict>)>,
    /** Cached uncompressed string lengths for consecutive granules sharing one `StringPacked` block. */
    cached_string_ulens: Option<(u64, Arc<[u32]>)>,
}

/** A partial last block may need its header and encoded payload before its length is known. */
fn read_ahead_end(mark: Mark) -> u64 {
    mark.block
        .saturating_add(if mark.offset == 0 { 0 } else { 64 << 10 })
}

impl StreamReader {
    /**
     * The bytes from `start` to `end`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when a mark points outside the stream or the bytes it holds; the
     * errors of reading a block.
     */
    fn range(&mut self, start: Mark, end: Mark, ahead: Option<u64>) -> Result<&[u8]> {
        // At an end mark inside a block, read its header and only its encoded payload.
        let bound = ahead.unwrap_or_else(|| match self.read_ahead {
            ReadAhead::Selected => end.block,
            ReadAhead::Probe
                if !self.held.first().is_some_and(|(first, _)| {
                    *first <= start.block && start.block <= self.next
                }) =>
            {
                read_ahead_end(end)
            }
            _ => self.read_end,
        });
        let read_end = self.read_end.min(bound);
        if self.progression.is_some()
            && self.cached.is_none()
            && matches!(self.read_ahead, ReadAhead::Sequential)
            && self.read_progression(start, end, read_end)?
        {
            return Ok(self.progression.as_deref().expect("decoded progression"));
        }
        // Keep the held blocks from `start`'s on; read anew when it is not held.
        match self
            .held
            .iter()
            .position(|&(offset, _)| offset == start.block)
        {
            Some(0) => {}
            Some(i) => {
                let cut = self.held[i].1;
                self.data_start = cut;
                self.held.drain(..i);
                self.compact_window();
            }
            None => {
                self.data.clear();
                self.data_start = 0;
                self.held.clear();
                self.next = start.block;
            }
        }
        // Read on until the block `end` points into is held, or, for an end at a block's
        // start, every block before it.
        loop {
            let done = if end.offset == 0 {
                self.next >= end.block
            } else {
                self.held.iter().any(|&(o, _)| o == end.block)
            };
            if done {
                break;
            }
            self.read_next(read_end)?;
        }
        let begin = self.held.first().map_or(0, |&(_, at)| at) + start.offset as usize;
        let finish = match self.held.iter().find(|&&(o, _)| o == end.block) {
            Some(&(_, at)) => at + end.offset as usize,
            None if end.offset == 0 && end.block == self.next => self.data.len(),
            None => return Err(self.bad_mark(end)),
        };
        if begin > finish || finish > self.data.len() {
            return Err(self.bad_mark(end));
        }
        Ok(&self.data.bytes()[begin..finish])
    }

    /** A compact stream can contain many large decoded blocks. Seek to the requested
     * granule without decompressing the neighboring workers' rows. */
    fn read_progression(&mut self, start: Mark, end: Mark, read_end: u64) -> Result<bool> {
        let Some((header, range)) = self.progression_bounds(start, end, read_end)? else {
            return Ok(false);
        };
        let bytes = match &self.input {
            StreamInput::Image(image) => &image[start.block as usize..],
            StreamInput::File(_) => &self.raw[(start.block - self.raw_offset) as usize..],
        };
        let out = self.progression.as_mut().expect("eligible stream");
        out.clear();
        let decoded = coordinator_blocks::read_progression(bytes, &header, range, out)
            .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?;
        if decoded {
            let uncompressed = out.len() as u64;
            self.note_progression_decoded(start.block, header.block_len() as u64, uncompressed);
        }
        Ok(decoded)
    }

    fn parameters(&self, offset: u64) -> &[u8] {
        match &self.input {
            StreamInput::Image(image) => &image[offset as usize..],
            StreamInput::File(_) => &self.raw[(offset - self.raw_offset) as usize..],
        }
    }

    /** Return the exact compressed block bytes at `offset` (already ensured in `self.raw` / `Image`). */
    fn block_bytes(&self, offset: u64, len: usize) -> &[u8] {
        &self.parameters(offset)[..len]
    }

    /**
     * Locate a granule contained wholly inside one compressed block, ensuring the entire
     * block is resident in `self.raw` (or `StreamInput::Image`) for direct encoded reads.
     */
    fn single_block_bounds(
        &mut self,
        start: Mark,
        end: Mark,
        ahead: Option<u64>,
    ) -> Result<Option<(BlockHeader, Range<usize>, u64)>> {
        const READ_AHEAD: usize = 1 << 20;
        if start.block >= self.len || start.block.saturating_add(HEADER_SIZE as u64) > self.len {
            return Ok(None);
        }
        let bound = ahead.unwrap_or(self.read_end).min(self.read_end);
        let read_ahead = bound
            .saturating_sub(start.block)
            .clamp(HEADER_SIZE as u64, READ_AHEAD as u64) as usize;

        if matches!(self.input, StreamInput::File(_)) {
            let available = start
                .block
                .checked_sub(self.raw_offset)
                .and_then(|pos| self.raw.len().checked_sub(pos as usize))
                .unwrap_or(0);
            if available < HEADER_SIZE {
                let count = read_ahead.min((self.len - start.block) as usize);
                self.raw.resize(count, 0);
                self.input
                    .read(start.block, &mut self.raw, self.io.as_deref())
                    .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?;
                self.raw_offset = start.block;
            }
        }

        let header = BlockHeader::read(self.parameters(start.block))?;
        let block_len = header.block_len();
        if start.block.saturating_add(block_len as u64) > self.len {
            return Err(Error::format(format!(
                "part file {}: a block runs past its {} bytes",
                self.path, self.len
            )));
        }
        let finish = if start.block == end.block {
            end.offset as usize
        } else if end.offset == 0 && end.block == start.block + block_len as u64 {
            header.decompressed as usize
        } else {
            return Ok(None);
        };
        if start.offset as usize > finish || finish > header.decompressed as usize {
            return Ok(None);
        }

        if matches!(self.input, StreamInput::File(_)) {
            let at = (start.block - self.raw_offset) as usize;
            let available = self.raw.len() - at;
            if available < block_len {
                let count = read_ahead
                    .max(block_len)
                    .min((self.len - start.block) as usize);
                self.raw.copy_within(at.., 0);
                self.raw.resize(count, 0);
                self.input
                    .read(
                        start.block + available as u64,
                        &mut self.raw[available..],
                        self.io.as_deref(),
                    )
                    .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?;
                self.raw_offset = start.block;
            }
        }

        Ok(Some((header, start.offset as usize..finish, start.block)))
    }

    /** Decode or reuse the cached `DecodedStringDict` for `block_offset`. */
    fn get_or_decode_string_dict(
        &mut self,
        block_offset: u64,
        header: &BlockHeader,
    ) -> Result<Arc<DecodedStringDict>> {
        if let Some((off, ref dict)) = self.cached_string_dict
            && off == block_offset
        {
            return Ok(Arc::clone(dict));
        }
        let block_bytes = self.block_bytes(block_offset, header.block_len());
        let decoded = decode_string_block_dict(block_bytes, header, self.zstd_dict.as_deref())
            .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?
            .ok_or_else(|| Error::format("expected StringPacked::Dict block"))?;
        let arc = Arc::new(decoded);
        self.cached_string_dict = Some((block_offset, Arc::clone(&arc)));
        Ok(arc)
    }

    /** Decode or reuse the cached uncompressed string lengths for `block_offset`. */
    fn get_or_decode_string_ulens(
        &mut self,
        block_offset: u64,
        header: &BlockHeader,
    ) -> Result<Arc<[u32]>> {
        if let Some((off, ref ulens)) = self.cached_string_ulens
            && off == block_offset
        {
            return Ok(Arc::clone(ulens));
        }
        let block_bytes = self.block_bytes(block_offset, header.block_len());
        let ulens = decode_string_block_uncompressed_lengths(
            block_bytes,
            header,
            self.zstd_dict.as_deref(),
        )
        .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?
        .ok_or_else(|| Error::format("expected StringPacked Split/Fsst block"))?;
        let arc: Arc<[u32]> = ulens.into();
        self.cached_string_ulens = Some((block_offset, Arc::clone(&arc)));
        Ok(arc)
    }

    /** Locate a granule contained in a single packed block, retaining its encoded bytes. */
    fn progression_bounds(
        &mut self,
        start: Mark,
        end: Mark,
        read_end: u64,
    ) -> Result<Option<(BlockHeader, Range<usize>)>> {
        if start.block >= self.len {
            return Ok(None);
        }
        let needed = (self.len - start.block).min((HEADER_SIZE + 34) as u64);
        let available = start
            .block
            .checked_sub(self.raw_offset)
            .and_then(|pos| self.raw.len().checked_sub(pos as usize))
            .unwrap_or(0);
        if matches!(self.input, StreamInput::File(_)) && (available as u64) < needed {
            let size = read_end
                .saturating_sub(start.block)
                .max(needed)
                .min(self.len - start.block) as usize;
            self.raw.resize(size, 0);
            self.input
                .read(start.block, &mut self.raw, self.io.as_deref())
                .map_err(|e| e.with_context(format_args!("part file {}", self.path)))?;
            self.raw_offset = start.block;
        }
        let header = BlockHeader::read(self.parameters(start.block))?;
        if header.method != coordinator_blocks::Method::Packed as u8
            || !matches!(header.compressed, 18 | 34)
        {
            self.progression = None;
            return Ok(None);
        }
        let finish = if start.block == end.block {
            end.offset as usize
        } else if end.offset == 0 && end.block == start.block + header.block_len() as u64 {
            header.decompressed as usize
        } else {
            return Ok(None);
        };
        if start.offset as usize > finish || finish > header.decompressed as usize {
            return Ok(None);
        }
        Ok(Some((header, start.offset as usize..finish)))
    }

    /** Read the block at `next` into the window using sequential read-ahead. */
    fn read_next(&mut self, read_end: u64) -> Result<()> {
        if let Some(shared) = self.sharing.clone()
            && let Some(&(_, last)) = self
                .boundaries
                .iter()
                .find(|(offset, _)| *offset == self.next)
        {
            let start = self.next;
            let slot = shared.block(&self.path, start, last);
            let result = slot.get_or_init(|| {
                let window = std::mem::take(&mut self.data);
                let held = std::mem::take(&mut self.held);
                let discarded = std::mem::take(&mut self.data_start);
                let read = self.read_next_local(read_end);
                let data = std::mem::replace(&mut self.data, window);
                self.held = held;
                self.data_start = discarded;
                read?;
                let bytes = match data {
                    Window::Shared(bytes) => bytes,
                    Window::Owned(bytes) => bytes.into(),
                };
                let mut charge =
                    Reservation::new(shared.memory.get_or_init(MemoryTracker::unlimited));
                charge.grow(bytes.len() as u64)?;
                Ok((bytes, self.next, charge))
            });
            let (data, next, _) = result.as_ref().map_err(Clone::clone)?;
            let fresh = self.data.len() == 0;
            self.held.push((start, self.data.len()));
            self.data.append_cached(data.clone(), fresh);
            self.next = *next;
            return Ok(());
        }
        self.read_next_local(read_end)
    }

    /**
     * Reclaim consumed prefix bytes in `self.data` when discarded blocks exceed half the
     * window (or 1 MiB) so chained granules cannot leak unbounded memory across a scan.
     */
    fn compact_window(&mut self) {
        if self.data_start == 0 {
            return;
        }
        let cut = self.data_start;
        if cut >= self.data.len() {
            self.data.clear();
            self.data_start = 0;
            for held in &mut self.held {
                held.1 = 0;
            }
            return;
        }
        if cut.saturating_mul(2) >= self.data.len() || cut >= (1 << 20) {
            match &mut self.data {
                Window::Owned(bytes) => {
                    bytes.drain(..cut);
                }
                Window::Shared(bytes) => {
                    self.data = Window::Owned(bytes[cut..].to_vec());
                }
            }
            self.data_start = 0;
            for held in &mut self.held {
                held.1 -= cut;
            }
        }
    }

    fn read_next_local(&mut self, read_end: u64) -> Result<()> {
        const READ_AHEAD: usize = 1 << 20;
        self.compact_window();
        let context = |e: Error, path: &str| e.with_context(format_args!("part file {path}"));
        if let Some((cache, part, column, stream)) = &self.cached
            && let Some(block) =
                cache.cached_block(*part, *column as usize, *stream as usize, self.next)
        {
            if let Some(m) = &self.metrics {
                m.add_cache_hits(1);
                m.add_bytes_compressed(block.compressed);
                m.add_bytes_uncompressed(block.data.len() as u64);
            }
            let fresh = self.data_start == 0 && self.data.len() == 0;
            self.held.push((self.next, self.data.len()));
            self.data.append_cached(block.data, fresh);
            self.next += block.compressed;
            return Ok(());
        }
        if self.next.saturating_add(HEADER_SIZE as u64) > self.len {
            return Err(Error::format(format!(
                "part file {}: a mark points past its {} bytes",
                self.path, self.len
            )));
        }
        let ahead = read_end
            .saturating_sub(self.next)
            .clamp(HEADER_SIZE as u64, READ_AHEAD as u64) as usize;
        let available = self
            .next
            .checked_sub(self.raw_offset)
            .and_then(|offset| self.raw.len().checked_sub(offset as usize))
            .unwrap_or(0);
        if available < HEADER_SIZE {
            let count = ahead.min((self.len - self.next) as usize);
            self.raw.resize(count, 0);
            self.input
                .read(self.next, &mut self.raw, self.io.as_deref())
                .map_err(|e| context(e, &self.path))?;
            self.raw_offset = self.next;
        }
        let at = (self.next - self.raw_offset) as usize;
        let header = BlockHeader::read(&self.raw[at..])?;
        let size = header.block_len();
        if self.next + size as u64 > self.len {
            return Err(Error::format(format!(
                "part file {}: a block runs past its {} bytes",
                self.path, self.len
            )));
        }
        let available = self.raw.len() - at;
        if available < size {
            let count = ahead.max(size).min((self.len - self.next) as usize);
            self.raw.copy_within(at.., 0);
            self.raw.resize(count, 0);
            self.input
                .read(
                    self.next + available as u64,
                    &mut self.raw[available..],
                    self.io.as_deref(),
                )
                .map_err(|e| context(e, &self.path))?;
            self.raw_offset = self.next;
        }
        let at = (self.next - self.raw_offset) as usize;
        let fresh = self.data_start == 0 && self.data.len() == 0;
        self.held.push((self.next, self.data.len()));
        if self.cached.is_some() {
            // Decode into a fresh buffer: the cache and a fresh window share it without a copy.
            let mut decoded = Vec::new();
            read_block_with_dict(
                &self.raw[at..at + size],
                self.zstd_dict.as_deref(),
                &mut decoded,
            )
            .map_err(|e| context(e, &self.path))?;
            if let Some(m) = &self.metrics {
                m.add_cache_misses(1);
                m.add_bytes_compressed(size as u64);
                m.add_bytes_uncompressed(decoded.len() as u64);
            }
            let decoded: Arc<[u8]> = decoded.into();
            if let Some((cache, part, column, stream)) = &self.cached {
                cache.cache_block(
                    *part,
                    *column as usize,
                    *stream as usize,
                    self.next,
                    size as u64,
                    Arc::clone(&decoded),
                );
            }
            self.data.append_cached(decoded, fresh);
        } else {
            let before = self.data.len();
            read_block_with_dict(
                &self.raw[at..at + size],
                self.zstd_dict.as_deref(),
                self.data.owned_mut(),
            )
            .map_err(|e| context(e, &self.path))?;
            if let Some(m) = &self.metrics {
                m.add_bytes_compressed(size as u64);
                m.add_bytes_uncompressed((self.data.len() - before) as u64);
            }
        }
        self.note_decoded(self.next);
        self.next += size as u64;
        Ok(())
    }

    fn note_progression_decoded(&mut self, offset: u64, compressed: u64, uncompressed: u64) {
        if let Some(m) = &self.metrics {
            if self.last_progression_block != Some(offset) {
                self.last_progression_block = Some(offset);
                m.add_bytes_compressed(compressed);
            }
            m.add_bytes_uncompressed(uncompressed);
        }
        self.note_decoded(offset);
    }

    fn note_decoded(&self, offset: u64) {
        if let Some(observer) = &self.observer {
            observer.block_decoded(&self.path, offset);
        }
        if let Some(io) = &self.io {
            io.add_stream_block();
        }
    }

    fn bad_mark(&self, mark: Mark) -> Error {
        Error::format(format!(
            "part file {}: mark ({}, {}) is outside its blocks",
            self.path, mark.block, mark.offset
        ))
    }
}

fn read_page(file: &dyn StoreFile, offset: u64, len: u64) -> Result<Vec<u8>> {
    let mut raw = vec![0; usize::try_from(len).map_err(|_| Error::format("index page too large"))?];
    file.read_exact_at(&mut raw, offset)?;
    let mut data = Vec::new();
    if read_block(&raw, &mut data)? != raw.len() {
        return Err(Error::format("invalid index page length"));
    }
    Ok(data)
}

/** Keep the current marks page local while successive granules use it. */
pub(crate) struct MarksReader<'f> {
    hints: Option<Arc<[ColumnHints]>>,
    path: String,
    files: &'f dyn FileStore,
    file: Option<Arc<dyn StoreFile>>,
    cached: Option<(Arc<PartCache>, PartKey)>,
    column: u32,
    current: Option<(u64, Arc<[Mark]>)>,
    streams: usize,
    granules: u64,
    metrics: Option<Arc<ScanMetrics>>,
}

impl MarksReader<'_> {
    fn row(&mut self, granule: u64) -> Result<&[Mark]> {
        if granule >= self.granules {
            return Err(Error::format("mark outside part"));
        }
        if self.streams == 0 {
            return Ok(&[]);
        }
        let page = granule / MARKS_PER_BLOCK;
        let marks = match &self.current {
            Some((n, _)) if *n == page => self.current.as_ref(),
            _ => {
                let loaded = self.load_page(page)?;
                Some(&*self.current.insert((page, loaded)))
            }
        };
        let at = (granule % MARKS_PER_BLOCK) as usize * self.streams;
        let (_, marks) = marks.ok_or_else(|| Error::internal("marks page missing after load"))?;
        Ok(&marks[at..at + self.streams])
    }

    fn load_page(&mut self, page: u64) -> Result<Arc<[Mark]>> {
        let first = self
            .hints
            .as_ref()
            .filter(|_| page == 0)
            .map(|h| &h[self.column as usize].first_marks);
        if let Some(marks) = first.and_then(OnceLock::get).and_then(Weak::upgrade) {
            if let Some(m) = &self.metrics {
                m.add_cache_hits(1);
            }
            return Ok(marks);
        }
        let width = self.streams as u64 * MARK_SIZE as u64;
        let offset = page * (HEADER_SIZE as u64 + MARKS_PER_BLOCK * width);
        let size = (self.granules - page * MARKS_PER_BLOCK).min(MARKS_PER_BLOCK) * width;
        let metrics = self.metrics.as_deref();
        let mut load = || {
            // Opening a file on a cache hit is especially costly for short parallel scans.
            let file = match &self.file {
                Some(file) => file,
                None => self.file.insert(self.files.open_read(&self.path)?),
            };
            let compressed = size + HEADER_SIZE as u64;
            let data = read_page(file.as_ref(), offset, compressed)
                .map_err(|error| error.with_context(format_args!("part file {}", self.path)))?;
            if let Some(m) = metrics {
                m.add_bytes_compressed(compressed);
                m.add_bytes_uncompressed(data.len() as u64);
            }
            if data.len() as u64 != size {
                return Err(Error::format("invalid marks page"));
            }
            let marks: Vec<_> = data
                .as_chunks::<MARK_SIZE>()
                .0
                .iter()
                .map(|mark| Mark {
                    block: u64::from_le_bytes([
                        mark[0], mark[1], mark[2], mark[3], mark[4], mark[5], mark[6], mark[7],
                    ]),
                    offset: u64::from_le_bytes([
                        mark[8], mark[9], mark[10], mark[11], mark[12], mark[13], mark[14],
                        mark[15],
                    ]),
                })
                .collect();
            Ok(IndexPage::Marks(marks.into()))
        };
        let value = match &self.cached {
            Some((cache, part)) => {
                cache.page_with_metrics(*part, Some(self.column), page, metrics, load)?
            }
            None => load()?,
        };
        let IndexPage::Marks(marks) = value else {
            unreachable!()
        };
        if let Some(first) = first {
            let _ = first.set(Arc::downgrade(&marks));
        }
        Ok(marks)
    }

    /** Search near the boundary first, so short compressed blocks need only the local page. */
    pub(crate) fn after_block(
        &mut self,
        start: u64,
        end: u64,
        stream: usize,
        block: u64,
    ) -> Result<u64> {
        let mut lo = start;
        let mut step = 1;
        while lo < end {
            let mut hi = lo.saturating_add(step).min(end);
            if self.at(hi - 1, stream)?.block == block {
                lo = hi;
                step = step.saturating_mul(2);
            } else {
                hi -= 1;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    if self.at(mid, stream)?.block == block {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                break;
            }
        }
        Ok(lo)
    }

    pub(crate) fn at(&mut self, granule: u64, stream: usize) -> Result<Mark> {
        Ok(self.row(granule)?[stream])
    }

    fn read(&mut self, granule: u64, out: &mut Vec<Mark>) -> Result<()> {
        out.clear();
        out.extend_from_slice(self.row(granule)?);
        Ok(())
    }
}

/** O(1) classification of a `Nullable(T)` column's `.null` stream for one granule. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NullStreamState {
    /** Every row in the granule is non-NULL (`Constant(0)` RLE block). */
    AllNonNull,
    /** Every row in the granule is NULL (`Constant(1)` RLE block). */
    AllNull,
    /** Mixed or non-constant null stream; individual flags must be checked. */
    Mixed,
}

#[inline]
fn canonical_varuint_len(len: u32) -> usize {
    len.checked_ilog2()
        .map_or(1, |bits| (bits as usize + 1).div_ceil(7))
}

/** Map canonical `RowBinary` byte range inside a `StringPacked::Dict` block to exact row indices. */
fn map_dict_byte_range(
    decoded: &DecodedStringDict,
    byte_range: Range<usize>,
    decompressed: usize,
    expected_rows: usize,
) -> Result<Option<Range<usize>>> {
    let total_rows = match &decoded.codes {
        DictCodes::U8(cs) => cs.len(),
        DictCodes::U16(cs) => cs.len(),
    };
    if byte_range.start == 0 && byte_range.end == decompressed {
        if total_rows != expected_rows {
            return Err(Error::format("StringPacked::Dict row count mismatch"));
        }
        return Ok(Some(0..total_rows));
    }
    let mut acc = 0usize;
    let mut start_row = None;
    let mut end_row = None;
    for r in 0..total_rows {
        if acc == byte_range.start && start_row.is_none() {
            start_row = Some(r);
        }
        let code = match &decoded.codes {
            DictCodes::U8(cs) => cs[r] as usize,
            DictCodes::U16(cs) => cs[r] as usize,
        };
        let len = decoded.offsets[code + 1] - decoded.offsets[code];
        acc += canonical_varuint_len(len) + len as usize;
        if acc == byte_range.end {
            end_row = Some(r + 1);
            break;
        }
        if acc > byte_range.end {
            return Ok(None);
        }
    }
    match (start_row, end_row) {
        (Some(s), Some(e)) if e - s == expected_rows => Ok(Some(s..e)),
        _ => Ok(None),
    }
}

/** Map canonical `RowBinary` byte range inside a `StringPacked` Split/Fsst block to exact row indices. */
fn map_ulens_byte_range(
    ulens: &[u32],
    byte_range: Range<usize>,
    decompressed: usize,
    expected_rows: usize,
) -> Result<Option<Range<usize>>> {
    if byte_range.start == 0 && byte_range.end == decompressed {
        if ulens.len() != expected_rows {
            return Err(Error::format("StringPacked row count mismatch"));
        }
        return Ok(Some(0..ulens.len()));
    }
    let mut acc = 0usize;
    let mut start_row = None;
    let mut end_row = None;
    for (r, &len) in ulens.iter().enumerate() {
        if acc == byte_range.start && start_row.is_none() {
            start_row = Some(r);
        }
        acc += canonical_varuint_len(len) + len as usize;
        if acc == byte_range.end {
            end_row = Some(r + 1);
            break;
        }
        if acc > byte_range.end {
            return Ok(None);
        }
    }
    match (start_row, end_row) {
        (Some(s), Some(e)) if e - s == expected_rows => Ok(Some(s..e)),
        _ => Ok(None),
    }
}

/** Evaluate a single-column `EvalExpr` on a compact `ColumnBuffer` of unique/live probe values. */
fn eval_tiny_column(
    expr: &EvalExpr,
    col_pos: usize,
    block_schema: &Arc<ColumnBlockSchema>,
    tiny: ColumnBuffer,
) -> Result<RowSelection> {
    eval_tiny_filters(Some(expr), None, col_pos, block_schema, tiny)
}

/**
 * Evaluate an optional `RankSelection` leading-key filter followed by an optional single-column
 * `PREWHERE` predicate on a compact `ColumnBuffer` of unique/live probe values.
 */
fn eval_tiny_filters(
    expr: Option<&EvalExpr>,
    rank_filter: Option<EncodedRankFilter<'_>>,
    col_pos: usize,
    block_schema: &Arc<ColumnBlockSchema>,
    tiny: ColumnBuffer,
) -> Result<RowSelection> {
    let rows = tiny.len();
    let tiny_arc = Arc::new(tiny);
    let mut selection = RowSelection::All;
    if let Some(rf) = rank_filter {
        let col = Column::new(Arc::clone(&tiny_arc));
        selection = rf(&col)?;
        if selection.len(rows) == 0 {
            return Ok(selection);
        }
    }
    if let Some(expr) = expr {
        let sel_rows = selection.len(rows);
        let mut columns = vec![None; block_schema.len()];
        columns[col_pos] = Some(Column::new(tiny_arc).selected(selection.clone()));
        let block = ColumnBlock::new(Arc::clone(block_schema), columns, sel_rows)?;
        let matching = coordinator_expr::eval_block_prewhere_selection(expr, &block)?;
        selection = selection.select(&matching, rows);
    }
    Ok(selection)
}

/** Match `col IS NULL` (`Some(true)`) or `col IS NOT NULL` (`Some(false)`). */
fn match_is_null_expr(expr: &EvalExpr, col_pos: usize) -> Option<bool> {
    match expr {
        EvalExpr::IsNull(inner) if matches!(inner.as_ref(), EvalExpr::Column(r) if *r == col_pos) => {
            Some(true)
        }
        EvalExpr::NotNull(inner) if matches!(inner.as_ref(), EvalExpr::Column(r) if *r == col_pos) => {
            Some(false)
        }
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LenDecision {
    Reject,
    Accept,
    CheckBytes,
}

/** Conservative binary byte-length pre-filter for `StringPacked::Fsst` / `Split` blocks. */
enum BinaryStringLenFilter {
    EqOrIn {
        needles: Vec<Vec<u8>>,
        needle_lens: Vec<u32>,
        negate: bool,
    },
    MinMaxBounds {
        min_bytes: u32,
        max_bytes: Option<u32>,
    },
}

impl BinaryStringLenFilter {
    #[inline]
    fn classify_len(&self, ulen: u32) -> LenDecision {
        match self {
            Self::EqOrIn {
                needle_lens,
                negate,
                ..
            } => {
                let len_hit = needle_lens.contains(&ulen);
                if *negate {
                    if len_hit {
                        LenDecision::CheckBytes
                    } else {
                        LenDecision::Accept
                    }
                } else if len_hit {
                    LenDecision::CheckBytes
                } else {
                    LenDecision::Reject
                }
            }
            Self::MinMaxBounds {
                min_bytes,
                max_bytes,
            } => {
                if ulen < *min_bytes || max_bytes.is_some_and(|max| ulen > max) {
                    LenDecision::Reject
                } else {
                    LenDecision::CheckBytes
                }
            }
        }
    }
}

/**
 * Extract a sound, zero-false-negative byte-length pre-filter from a binary string predicate.
 *
 * Strictly gated on `Collation::Binary` so case-folding collations or `ILIKE` never use
 * byte-length rejection.
 */
fn extract_binary_string_length_filter(
    expr: &EvalExpr,
    col_pos: usize,
) -> Option<BinaryStringLenFilter> {
    match expr {
        EvalExpr::Compare {
            op,
            null_safe: false,
            left,
            right,
            call,
        } if matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals)
            && call.source().collation.whole == Collation::Binary
            && call
                .arg_types()
                .iter()
                .all(|ty| *ty.remove_nullable() == DataType::String) =>
        {
            let (reg, lit) = match (left.as_ref(), right.as_ref()) {
                (EvalExpr::Column(r), EvalExpr::Literal(v)) => (*r, v),
                (EvalExpr::Literal(v), EvalExpr::Column(r)) => (*r, v),
                _ => return None,
            };
            if reg != col_pos {
                return None;
            }
            let bytes = lit.as_bytes()?;
            let len = u32::try_from(bytes.len()).ok()?;
            Some(BinaryStringLenFilter::EqOrIn {
                needles: vec![bytes.to_vec()],
                needle_lens: vec![len],
                negate: *op == ComparisonOp::NotEquals,
            })
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } if items.is_empty()
            && set.ty == DataType::String
            && set.collation == Collation::Binary
            && matches!(subject.as_ref(), EvalExpr::Column(r) if *r == col_pos) =>
        {
            let mut needles = Vec::with_capacity(set.values.len());
            let mut needle_lens = Vec::with_capacity(set.values.len());
            for val in set.values.iter() {
                let bytes = val.as_bytes()?;
                let len = u32::try_from(bytes.len()).ok()?;
                needles.push(bytes.to_vec());
                if !needle_lens.contains(&len) {
                    needle_lens.push(len);
                }
            }
            Some(BinaryStringLenFilter::EqOrIn {
                needles,
                needle_lens,
                negate: *negated,
            })
        }
        EvalExpr::Like {
            prepared: Some(_),
            call,
            kind: coordinator_expr::LikeKind::Like,
            subject,
            pattern,
            escape: None,
        } if !call.source().negated
            && matches!(subject.as_ref(), EvalExpr::Column(r) if *r == col_pos) =>
        {
            let EvalExpr::Literal(lit) = pattern.as_ref() else {
                return None;
            };
            let pat = lit.as_bytes()?;
            let Ok(pat_str) = std::str::from_utf8(pat) else {
                return None;
            };
            let mut min_bytes = 0u32;
            let mut max_bytes: Option<u32> = Some(0);
            let mut chars = pat_str.chars();
            while let Some(ch) = chars.next() {
                match ch {
                    '%' => {
                        max_bytes = None;
                    }
                    '_' => {
                        // One UTF-8 character is 1..=4 bytes.
                        min_bytes = min_bytes.checked_add(1)?;
                        max_bytes = max_bytes.and_then(|m| m.checked_add(4));
                    }
                    '\\' => {
                        let escaped = chars.next()?;
                        if escaped == char::REPLACEMENT_CHARACTER {
                            return None;
                        }
                        let len = escaped.len_utf8() as u32;
                        min_bytes = min_bytes.checked_add(len)?;
                        max_bytes = max_bytes.and_then(|m| m.checked_add(len));
                    }
                    char::REPLACEMENT_CHARACTER => return None,
                    other => {
                        let len = other.len_utf8() as u32;
                        min_bytes = min_bytes.checked_add(len)?;
                        max_bytes = max_bytes.and_then(|m| m.checked_add(len));
                    }
                }
            }
            if min_bytes == 0 && max_bytes.is_none() {
                return None;
            }
            Some(BinaryStringLenFilter::MinMaxBounds {
                min_bytes,
                max_bytes,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{ArgType, Collation, CompareSource, ComparisonOp, DataType};

    #[test]
    fn length_prefilter_rejects_fixed_string_comparison_literal() {
        let fixed_ty = DataType::FixedString(5);
        let fixed_lit = Value::string(b"abc\0\0");
        let call = CompareSource::dispatch(
            ComparisonOp::Equals,
            Collation::Binary,
            ArgType::column(&DataType::String),
            ArgType::constant(&fixed_ty),
        )
        .unwrap();
        let expr = EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            call: Arc::new(call),
            left: Box::new(EvalExpr::Column(0)),
            right: Box::new(EvalExpr::Literal(fixed_lit)),
        };
        assert!(extract_binary_string_length_filter(&expr, 0).is_none());

        let str_lit = Value::string(b"abc");
        let str_call = CompareSource::dispatch(
            ComparisonOp::Equals,
            Collation::Binary,
            ArgType::column(&DataType::String),
            ArgType::constant(&DataType::String),
        )
        .unwrap();
        let str_expr = EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            call: Arc::new(str_call),
            left: Box::new(EvalExpr::Column(0)),
            right: Box::new(EvalExpr::Literal(str_lit)),
        };
        assert!(extract_binary_string_length_filter(&str_expr, 0).is_some());
    }
}
