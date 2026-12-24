/*!
 * [`PartReader`]: reads the granules of one part, column by column.
 */

use coordinator_memory::{MemoryTracker, Reservation};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use coordinator_blocks::{BlockHeader, HEADER_SIZE, read_block};
use coordinator_catalog::TableDef;
use coordinator_columns::ColumnBuffer;
use coordinator_fileformat::value_codec::read_value;
use coordinator_files::{FileStore, QueryIo, StoreFile};
use coordinator_storage::ScanMetrics;
use coordinator_types::{DataType, Error, Result, Value};

use super::meta::PartMeta;
use super::{MARK_SIZE, MARKS_PER_BLOCK, Mark, PATCH_FILE, PRIMARY_FILE, marks_file, stream_file};
use crate::cache::{IndexPage, PartCache, PartKey};
use crate::key::Key;
use crate::patch::{Patch, PatchColumn, read_patch};
use crate::tx::PartOverlay;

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
            if kept > 0 && kept <= rows / 64 {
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
                    for i in 0..kept {
                        let pos = range.start + selection.source_row(i) * width;
                        if !coordinator_blocks::read_progression(
                            bytes,
                            &header,
                            pos..pos + width,
                            &mut selected,
                        )
                        .map_err(|e| e.with_context(format_args!("part file {}", stream.path)))?
                        {
                            break;
                        }
                    }
                    if selected.len() == kept * width {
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
        self.with_granule_selected(granule, Some(&[true, false]), |_, rows, inputs| {
            let flags = std::mem::take(&mut inputs[0]);
            if flags.len() != rows {
                return Err(Error::format("invalid null map length"));
            }
            out.append_null_map(flags)
        })?;
        Ok(true)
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
            read_block(&self.raw[at..at + size], &mut decoded)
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
            read_block(&self.raw[at..at + size], self.data.owned_mut())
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
        if self.current.as_ref().is_none_or(|(n, _)| *n != page) {
            let marks = self.load_page(page)?;
            self.current = Some((page, marks));
        }
        let at = (granule % MARKS_PER_BLOCK) as usize * self.streams;
        Ok(&self.current.as_ref().unwrap().1[at..at + self.streams])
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
                    block: u64::from_le_bytes(mark[..8].try_into().unwrap()),
                    offset: u64::from_le_bytes(mark[8..].try_into().unwrap()),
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
