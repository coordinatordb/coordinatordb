/*!
 * Native disk-backed Tantivy BM25 index over [`FileStore`] (`FileStoreDirectory`).
 *
 * Unlike the `RamDirectory`-blob approach in `MemoryStore`/`ColumnStore`, each segment stores its
 * Tantivy index files directly in `seg_dir/tidx_<id>/` and serves positioned `read_at` slices
 * on demand via [`StoreFile`], keeping heap RSS minimal and cold opens instant. Metadata
 * filter bitmaps and tombstones are applied inline inside a custom Tantivy [`Collector`].
 */

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::io::{self, Write};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use coordinator_files::{FileStore, StoreFile};
use coordinator_storage::Bm25TermStats;
use coordinator_types::{Error, ErrorCode, Result, Row, TextIndexDef, Value};
use roaring::RoaringBitmap;
use tantivy::collector::{Collector, SegmentCollector, TopDocs};
use tantivy::directory::error::{DeleteError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, FileHandle, OwnedBytes, TerminatingWrite, WatchCallback, WatchHandle, WritePtr,
};
use tantivy::query::{
    Bm25StatisticsProvider, Bm25Weight, BooleanQuery, EnableScoring, PhraseQuery, Query,
    QueryParser,
};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, Schema, Term, TextFieldIndexing, TextOptions,
};
use tantivy::{
    DocId, Index, IndexReader, IndexSettings, IndexWriter, ReloadPolicy, Score, SegmentReader,
    TERMINATED, doc,
};

const ROW_FIELD: &str = "_vs_row";
const TEXT_FIELD: &str = "_vs_text";
const WRITER_MEMORY: usize = 32 << 20;

const MAX_CACHED_TEXT_FILE_BYTES: usize = 8 << 20;
/** Process-wide warm Tantivy file cache budget (reclaimed automatically on Drop). */
const WARM_TEXT_BUDGET_BYTES: u64 = 64 << 20;
static WARM_TEXT_USED: AtomicU64 = AtomicU64::new(0);

fn try_reserve_warm_text(bytes: u64) -> bool {
    if bytes == 0 {
        return true;
    }
    let mut cur = WARM_TEXT_USED.load(AtomicOrdering::Relaxed);
    loop {
        if cur.saturating_add(bytes) > WARM_TEXT_BUDGET_BYTES {
            return false;
        }
        match WARM_TEXT_USED.compare_exchange_weak(
            cur,
            cur + bytes,
            AtomicOrdering::AcqRel,
            AtomicOrdering::Relaxed,
        ) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
}

/**
 * `FileHandle` backed by a positioned [`StoreFile`] (`pread` over OS page cache),
 * automatically promoting hot Tantivy index files (`<= 8 MiB`, touched `>= 2` times)
 * to a zero-copy `OwnedBytes` slice cache under a strict process-wide 64 MiB cap so
 * phrase & warm BM25 queries incur zero syscalls without unbounded RSS growth.
 */
struct StoreFileHandle {
    file: Arc<dyn StoreFile>,
    len: usize,
    reads: AtomicU32,
    cached: OnceLock<OwnedBytes>,
    cached_bytes: AtomicU64,
}

impl Drop for StoreFileHandle {
    fn drop(&mut self) {
        let claimed = *self.cached_bytes.get_mut();
        if claimed > 0 {
            WARM_TEXT_USED.fetch_sub(claimed, AtomicOrdering::Relaxed);
        }
    }
}

impl std::fmt::Debug for StoreFileHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreFileHandle")
            .field("len", &self.len)
            .finish()
    }
}

impl tantivy::HasLen for StoreFileHandle {
    fn len(&self) -> usize {
        self.len
    }
}

impl FileHandle for StoreFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        if let Some(full) = self.cached.get() {
            return Ok(full.slice(range));
        }
        let len = range.end.saturating_sub(range.start);
        let hits = self.reads.fetch_add(1, AtomicOrdering::Relaxed);
        let promote = if self.len <= (256 << 10) {
            hits >= 1 || len.saturating_mul(2) >= self.len
        } else {
            self.len <= MAX_CACHED_TEXT_FILE_BYTES
                && (hits >= 4 || len.saturating_mul(2) >= self.len)
        };
        if promote && try_reserve_warm_text(self.len as u64) {
            let mut full_buf = vec![0u8; self.len];
            if self.len > 0
                && let Err(e) = self.file.read_exact_at(&mut full_buf, 0)
            {
                WARM_TEXT_USED.fetch_sub(self.len as u64, AtomicOrdering::Relaxed);
                return Err(io::Error::other(e.to_string()));
            }
            let owned = OwnedBytes::new(full_buf);
            if self.cached.set(owned.clone()).is_ok() {
                self.cached_bytes
                    .store(self.len as u64, AtomicOrdering::Release);
            } else {
                WARM_TEXT_USED.fetch_sub(self.len as u64, AtomicOrdering::Relaxed);
            }
            return Ok(owned.slice(range));
        }
        let mut buf = vec![0u8; len];
        if len > 0 {
            self.file
                .read_exact_at(&mut buf, range.start as u64)
                .map_err(|e| io::Error::other(e.to_string()))?;
        }
        Ok(OwnedBytes::new(buf))
    }
}

/** Buffered writer that flushes into `FileStore::create(path)` on `terminate()`. */
struct StoreWriteSink {
    files: Arc<dyn FileStore>,
    path: String,
    buf: Vec<u8>,
    sync: bool,
}

impl Write for StoreWriteSink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl TerminatingWrite for StoreWriteSink {
    fn terminate_ref(&mut self, _: tantivy::directory::AntiCallToken) -> io::Result<()> {
        let f = self
            .files
            .create(&self.path)
            .map_err(|e| io::Error::other(e.to_string()))?;
        if !self.buf.is_empty() {
            f.write_all_at(&self.buf, 0)
                .map_err(|e| io::Error::other(e.to_string()))?;
        }
        if self.sync {
            f.sync().map_err(|e| io::Error::other(e.to_string()))?;
        }
        Ok(())
    }
}

/** `tantivy::Directory` backed directly by a subdirectory inside [`FileStore`]. */
#[derive(Clone)]
pub struct FileStoreDirectory {
    files: Weak<dyn FileStore>,
    root: String,
    sync: bool,
    handles: Arc<Mutex<HashMap<String, Arc<dyn FileHandle>>>>,
}

impl std::fmt::Debug for FileStoreDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileStoreDirectory")
            .field("root", &self.root)
            .finish()
    }
}

impl FileStoreDirectory {
    pub fn open(files: Arc<dyn FileStore>, root: String, sync: bool) -> Result<Self> {
        files.create_dir(&root)?;
        Ok(Self {
            files: Arc::downgrade(&files),
            root,
            sync,
            handles: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn upgrade_files(&self) -> io::Result<Arc<dyn FileStore>> {
        self.files
            .upgrade()
            .ok_or_else(|| io::Error::other("VectorStore file store has been closed"))
    }

    fn resolve(&self, path: &Path) -> String {
        let rel = path.to_string_lossy().replace('\\', "/");
        let rel = rel.trim_start_matches('/');
        if rel.is_empty() {
            self.root.clone()
        } else {
            format!("{}/{rel}", self.root)
        }
    }
}

impl Directory for FileStoreDirectory {
    fn get_file_handle(
        &self,
        path: &Path,
    ) -> std::result::Result<Arc<dyn FileHandle>, OpenReadError> {
        let full = self.resolve(path);
        if let Some(cached) = self
            .handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&full)
        {
            return Ok(Arc::clone(cached));
        }
        let files = self.upgrade_files().map_err(|e| OpenReadError::IoError {
            io_error: Arc::new(e),
            filepath: path.to_path_buf(),
        })?;
        if !files.exists(&full).map_err(|e| OpenReadError::IoError {
            io_error: Arc::new(io::Error::other(e.to_string())),
            filepath: path.to_path_buf(),
        })? {
            return Err(OpenReadError::FileDoesNotExist(path.to_path_buf()));
        }
        let file = files.open_read(&full).map_err(|e| OpenReadError::IoError {
            io_error: Arc::new(io::Error::other(e.to_string())),
            filepath: path.to_path_buf(),
        })?;
        let len = file.len().map_err(|e| OpenReadError::IoError {
            io_error: Arc::new(io::Error::other(e.to_string())),
            filepath: path.to_path_buf(),
        })? as usize;
        let handle: Arc<dyn FileHandle> = Arc::new(StoreFileHandle {
            file,
            len,
            reads: AtomicU32::new(0),
            cached: OnceLock::new(),
            cached_bytes: AtomicU64::new(0),
        });
        self.handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(full, Arc::clone(&handle));
        Ok(handle)
    }

    fn delete(&self, path: &Path) -> std::result::Result<(), DeleteError> {
        let full = self.resolve(path);
        self.handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&full);
        let files = self.upgrade_files().map_err(|e| DeleteError::IoError {
            io_error: Arc::new(e),
            filepath: path.to_path_buf(),
        })?;
        files.remove_file(&full).map_err(|e| DeleteError::IoError {
            io_error: Arc::new(io::Error::other(e.to_string())),
            filepath: path.to_path_buf(),
        })
    }

    fn exists(&self, path: &Path) -> std::result::Result<bool, OpenReadError> {
        let full = self.resolve(path);
        let files = self.upgrade_files().map_err(|e| OpenReadError::IoError {
            io_error: Arc::new(e),
            filepath: path.to_path_buf(),
        })?;
        files.exists(&full).map_err(|e| OpenReadError::IoError {
            io_error: Arc::new(io::Error::other(e.to_string())),
            filepath: path.to_path_buf(),
        })
    }

    fn open_write(&self, path: &Path) -> std::result::Result<WritePtr, OpenWriteError> {
        let full = self.resolve(path);
        self.handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&full);
        let files = self.upgrade_files().map_err(|e| OpenWriteError::IoError {
            io_error: Arc::new(e),
            filepath: path.to_path_buf(),
        })?;
        Ok(WritePtr::new(Box::new(StoreWriteSink {
            files,
            path: full,
            buf: Vec::new(),
            sync: self.sync,
        })))
    }

    fn atomic_read(&self, path: &Path) -> std::result::Result<Vec<u8>, OpenReadError> {
        let handle = self.get_file_handle(path)?;
        let bytes = handle
            .read_bytes(0..handle.len())
            .map_err(|e| OpenReadError::IoError {
                io_error: Arc::new(e),
                filepath: path.to_path_buf(),
            })?;
        Ok(bytes.to_vec())
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let full = self.resolve(path);
        self.handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&full);
        let files = self.upgrade_files()?;
        let tmp = format!("{full}.tmp");
        let f = files
            .create(&tmp)
            .map_err(|e| io::Error::other(e.to_string()))?;
        if !data.is_empty() {
            f.write_all_at(data, 0)
                .map_err(|e| io::Error::other(e.to_string()))?;
        }
        if self.sync {
            f.sync().map_err(|e| io::Error::other(e.to_string()))?;
        }
        drop(f);
        files
            .rename(&tmp, &full)
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok(())
    }

    fn sync_directory(&self) -> io::Result<()> {
        if self.sync {
            let files = self.upgrade_files()?;
            files
                .sync_dir(&self.root)
                .map_err(|e| io::Error::other(e.to_string()))?;
        }
        Ok(())
    }

    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
}

/**
 * Adapter injecting aggregated multi-segment or cluster-wide [`Bm25TermStats`] into Tantivy's
 * native BM25 scorer and Block-Max WAND upper bounds.
 *
 * Clamps `total_num_tokens >= 1` and `doc_freq <= total_docs` so Tantivy's IDF arithmetic
 * never panics or divides by zero.
 */
struct GlobalBm25StatsProvider<'a> {
    stats: &'a Bm25TermStats,
}

impl Bm25StatisticsProvider for GlobalBm25StatsProvider<'_> {
    fn total_num_tokens(&self, _field: Field) -> tantivy::Result<u64> {
        Ok(self.stats.total_field_tokens.max(1))
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        Ok(self.stats.total_docs)
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        let df = term
            .value()
            .as_str()
            .and_then(|text| self.stats.term_doc_freqs.get(text).copied())
            .unwrap_or(0);
        Ok(df.min(self.stats.total_docs))
    }
}

/** Opened disk-backed Tantivy BM25 index for one segment. */
pub struct SegmentTextIndex {
    pub def: TextIndexDef,
    dir: FileStoreDirectory,
    index: Index,
    reader: IndexReader,
    row_field: Field,
    text_field: Field,
    /** Lazily verified monotonicity of `_vs_row` fast field per segment (for exact WAND tie-break pruning). */
    monotonic_rows: OnceLock<bool>,
    /** Lazily verified identity mapping (`_vs_row[d] == d` in single Tantivy segment, for `scorer.seek`). */
    identity_rows: OnceLock<bool>,
}

impl SegmentTextIndex {
    /** Build a fresh single-segment Tantivy index directly on `FileStore` under `dir_path`. */
    pub fn build(
        files: Arc<dyn FileStore>,
        dir_path: String,
        _def: TextIndexDef,
        rows: &[Row],
        col_idx: usize,
        sync: bool,
    ) -> Result<u64> {
        let dir = FileStoreDirectory::open(Arc::clone(&files), dir_path.clone(), sync)?;
        let (schema, row_field, text_field) = text_schema();
        let index = Index::builder()
            .schema(schema)
            .settings(IndexSettings::default())
            .open_or_create(dir)
            .map_err(|e| Error::io(format!("failed to create text index: {e}")))?;
        let mut writer: IndexWriter = index
            .writer_with_num_threads(1, WRITER_MEMORY)
            .map_err(|e| Error::io(format!("failed to create text index writer: {e}")))?;
        for (doc_id, row) in rows.iter().enumerate() {
            let Value::String(bytes) = &row[col_idx] else {
                continue;
            };
            let text = String::from_utf8_lossy(bytes);
            writer
                .add_document(doc!(
                    row_field => doc_id as u64,
                    text_field => text.as_ref(),
                ))
                .map_err(|e| Error::io(format!("failed to index document: {e}")))?;
        }
        writer
            .commit()
            .map_err(|e| Error::io(format!("failed to commit text index: {e}")))?;
        writer
            .wait_merging_threads()
            .map_err(|e| Error::io(format!("failed to merge text index segments: {e}")))?;

        // Sum file sizes on disk.
        let mut bytes = 0u64;
        for name in files.list(&dir_path)? {
            let p = format!("{dir_path}/{name}");
            if !files.is_dir(&p)? {
                bytes += files.open_read(&p)?.len()?;
            }
        }
        Ok(bytes)
    }

    /** Open an existing disk-backed Tantivy index with near-zero heap allocation. */
    pub fn open(files: Arc<dyn FileStore>, dir_path: String, def: TextIndexDef) -> Result<Self> {
        let dir = FileStoreDirectory::open(files, dir_path, false)?;
        let index = Index::open(dir.clone())
            .map_err(|e| Error::format(format!("failed to open VectorStore text index: {e}")))?;
        let schema = index.schema();
        let row_field = schema
            .get_field(ROW_FIELD)
            .map_err(|e| Error::format(format!("missing row field in text index: {e}")))?;
        let text_field = schema
            .get_field(TEXT_FIELD)
            .map_err(|e| Error::format(format!("missing text field in text index: {e}")))?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(|e| Error::io(format!("failed to open text index reader: {e}")))?;
        Ok(Self {
            def,
            dir,
            index,
            reader,
            row_field,
            text_field,
            monotonic_rows: OnceLock::new(),
            identity_rows: OnceLock::new(),
        })
    }

    /**
     * Bounded startup prewarm: caches compact Tantivy search files (`<= 512 KiB`: `.term`,
     * `.idx`, `.fieldnorm`, `.fast`) into `StoreFileHandle`'s zero-copy RAM slice while within
     * `ram_budget`, eliminating cold-start BM25 `pread` bursts without inflating 1M+ RSS.
     */
    pub fn prewarm_compact_files(&self, ram_budget: &AtomicU64) {
        const MAX_PREWARM_FILE_BYTES: u64 = 512 << 10;
        let Ok(files) = self.dir.upgrade_files() else {
            return;
        };
        let Ok(names) = files.list(&self.dir.root) else {
            return;
        };
        for name in names {
            let want = name.ends_with(".term")
                || name.ends_with(".idx")
                || name.ends_with(".fieldnorm")
                || name.ends_with(".fast");
            if !want {
                continue;
            }
            let Ok(handle) = self.dir.get_file_handle(Path::new(&name)) else {
                continue;
            };
            let len = handle.len() as u64;
            if len == 0 || len > MAX_PREWARM_FILE_BYTES {
                continue;
            }
            // Reserve from shared startup RAM budget atomically.
            let mut cur = ram_budget.load(AtomicOrdering::Relaxed);
            let mut reserved = false;
            while cur >= len {
                match ram_budget.compare_exchange_weak(
                    cur,
                    cur - len,
                    AtomicOrdering::AcqRel,
                    AtomicOrdering::Relaxed,
                ) {
                    Ok(_) => {
                        reserved = true;
                        break;
                    }
                    Err(actual) => cur = actual,
                }
            }
            if !reserved {
                break;
            }
            // Reading full range triggers `StoreFileHandle::cached` promotion in one `pread`.
            let _ = handle.read_bytes(0..handle.len());
        }
    }

    /**
     * Extract lightweight corpus-level BM25 term statistics `(total_docs, total_field_tokens,
     * df(term))` for `query_str` using only segment metadata and `.term` dictionary lookups
     * (zero posting list scans).
     *
     * # Errors
     *
     * Returns [`ErrorCode::InvalidArgument`] if `query_str` cannot be parsed, or
     * [`ErrorCode::IoError`] if segment metadata cannot be read.
     */
    pub fn term_stats(&self, query_str: &str) -> Result<Bm25TermStats> {
        let parser = QueryParser::for_index(&self.index, vec![self.text_field]);
        let query = parser.parse_query(query_str).map_err(|e| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("invalid full_text query '{query_str}': {e}"),
            )
        })?;
        let searcher = self.reader.searcher();
        let total_docs = searcher
            .total_num_docs()
            .map_err(|e| Error::io(format!("full_text total_num_docs failed: {e}")))?;
        let total_field_tokens = searcher
            .total_num_tokens(self.text_field)
            .map_err(|e| Error::io(format!("full_text total_num_tokens failed: {e}")))?;
        let mut terms = Vec::new();
        query.query_terms(&mut |term: &Term, _| {
            if term.field() == self.text_field {
                terms.push(term.clone());
            }
        });
        let mut stats = Bm25TermStats {
            total_docs,
            total_field_tokens,
            term_doc_freqs: BTreeMap::new(),
        };
        for term in terms {
            if let Some(text) = term.value().as_str()
                && !stats.term_doc_freqs.contains_key(text)
            {
                let df = searcher
                    .doc_freq(&term)
                    .map_err(|e| Error::io(format!("full_text doc_freq failed: {e}")))?;
                stats
                    .term_doc_freqs
                    .insert(text.to_owned(), df.min(total_docs));
            }
        }
        Ok(stats)
    }

    /**
     * Search top-`limit` documents matching `query_str` while filtering inline against
     * `tombstones` and optional `allowed` RoaringBitmap.
     *
     * When `global_stats` is `Some`, scores every candidate using the supplied multi-segment or
     * cluster-wide BM25 corpus statistics via Tantivy's [`Bm25StatisticsProvider`]. Returns
     * `(doc_id, bm25_score)` sorted descending by score.
     */
    pub fn search(
        &self,
        query_str: &str,
        limit: usize,
        tombstones: &RoaringBitmap,
        allowed: Option<&RoaringBitmap>,
        global_stats: Option<&Bm25TermStats>,
    ) -> Result<Vec<(u32, f64)>> {
        if limit == 0 || query_str.trim().is_empty() {
            return Ok(Vec::new());
        }
        if let Some(bm) = allowed
            && bm.is_empty()
        {
            return Ok(Vec::new());
        }
        if global_stats.is_some_and(|stats| stats.total_docs == 0) {
            return Ok(Vec::new());
        }
        let parser = QueryParser::for_index(&self.index, vec![self.text_field]);
        let query = parser.parse_query(query_str).map_err(|e| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("invalid full_text query '{query_str}': {e}"),
            )
        })?;
        let searcher = self.reader.searcher();
        if global_stats.is_none()
            && searcher
                .total_num_docs()
                .map_err(|e| Error::io(format!("full_text total_num_docs failed: {e}")))?
                == 0
        {
            return Ok(Vec::new());
        }
        let global_provider = global_stats.map(|stats| GlobalBm25StatsProvider { stats });
        let stats_provider: &dyn Bm25StatisticsProvider = match &global_provider {
            Some(provider) => provider,
            None => &searcher,
        };
        // Exact Block-Max WAND pruning for pure contiguous phrase queries (`"t1 t2 ..."`):
        // Because `phrase_tf(doc) <= tf(t_i, doc)` for every constituent term `t_i`, the
        // rarest term's 128-doc `BlockSegmentPostings::block_max_score` under the exact
        // `Bm25Weight::for_terms` is a mathematically airtight upper bound on phrase BM25
        // inside each block. Blocks below the current top-K threshold (or equal with strictly
        // larger `row_id` when rows are monotonic) are skipped without reading `.pos`!
        if let Some(phrase_terms) = extract_pure_phrase_terms(query.as_ref(), query_str) {
            return self.search_phrase_wand(
                &searcher,
                stats_provider,
                query.as_ref(),
                &phrase_terms,
                limit,
                tombstones,
                allowed,
            );
        }
        let mut hits: Vec<(u32, f64)> = if allowed.is_none() && tombstones.is_empty() {
            // Unfiltered fast path: use Tantivy's built-in TopDocs (Block-Max WAND early termination).
            let top_docs = searcher
                .search_with_statistics_provider(
                    query.as_ref(),
                    &TopDocs::with_limit(limit).order_by_score(),
                    stats_provider,
                )
                .map_err(|e| Error::io(format!("full_text search failed: {e}")))?;
            let mut out = Vec::with_capacity(top_docs.len());
            for (score, addr) in top_docs {
                let seg = searcher.segment_reader(addr.segment_ord);
                let col = seg
                    .fast_fields()
                    .u64(ROW_FIELD)
                    .map_err(|e| Error::format(format!("missing row fast field: {e}")))?;
                if let Some(row_u64) = col.first(addr.doc_id) {
                    out.push((row_u64 as u32, score as f64));
                }
            }
            out
        } else if let Some(bm) = allowed
            && self.is_identity_rows(&searcher)
            && searcher
                .segment_readers()
                .first()
                .is_some_and(|seg| bm.len().saturating_mul(3) <= u64::from(seg.max_doc()))
        {
            // Selective filtered BM25 fast path: drive Tantivy skip-lists via `scorer.seek`
            // directly to allowed `doc_id`s instead of scanning all matching postings!
            self.search_filtered_seek(
                &searcher,
                stats_provider,
                query.as_ref(),
                limit,
                tombstones,
                bm,
            )?
        } else {
            let collector = FilteredTopK {
                limit,
                row_field: self.row_field,
                tombstones: Arc::new(tombstones.clone()),
                allowed: allowed.map(|bm| Arc::new(bm.clone())),
            };
            searcher
                .search_with_statistics_provider(query.as_ref(), &collector, stats_provider)
                .map_err(|e| Error::io(format!("full_text search failed: {e}")))?
        };
        let _ = self.def;
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(hits)
    }

    /** Check once whether this text index has a single segment with identity `_vs_row[d] == d`. */
    fn is_identity_rows(&self, searcher: &tantivy::Searcher) -> bool {
        *self.identity_rows.get_or_init(|| {
            let segs = searcher.segment_readers();
            if segs.len() != 1 {
                return false;
            }
            let seg = &segs[0];
            let max_doc = seg.max_doc();
            if max_doc == 0 {
                return true;
            }
            let Ok(col) = seg.fast_fields().u64(ROW_FIELD) else {
                return false;
            };
            col.first(0) == Some(0)
                && col.first(max_doc - 1) == Some(u64::from(max_doc - 1))
                && self.is_monotonic_rows(searcher)
        })
    }

    /** Skip-list driven filtered BM25 top-K using `scorer.seek` on identity-mapped segments. */
    fn search_filtered_seek(
        &self,
        searcher: &tantivy::Searcher,
        stats_provider: &dyn Bm25StatisticsProvider,
        query: &dyn Query,
        limit: usize,
        tombstones: &RoaringBitmap,
        allowed: &RoaringBitmap,
    ) -> Result<Vec<(u32, f64)>> {
        let Some(seg) = searcher.segment_readers().first() else {
            return Ok(Vec::new());
        };
        let max_doc = seg.max_doc();
        if max_doc == 0 {
            return Ok(Vec::new());
        }
        let weight = query
            .weight(EnableScoring::enabled_from_statistics_provider(
                stats_provider,
                searcher,
            ))
            .map_err(|e| Error::io(format!("full_text weight failed: {e}")))?;
        let mut scorer = weight
            .scorer(seg, 1.0)
            .map_err(|e| Error::io(format!("full_text scorer failed: {e}")))?;
        let mut heap: BinaryHeap<MinScoreHit> = BinaryHeap::with_capacity(limit + 1);
        let has_tombs = !tombstones.is_empty();
        let mut doc = scorer.doc();
        let mut bm_iter = allowed.iter();
        let mut cur_target = bm_iter.next();
        while doc != TERMINATED {
            let Some(target) = cur_target else {
                break;
            };
            if target >= max_doc {
                break;
            }
            if target < doc {
                cur_target = bm_iter.next();
                continue;
            }
            if target == doc {
                if !has_tombs || !tombstones.contains(doc) {
                    let score = scorer.score();
                    let hit = MinScoreHit { score, row_id: doc };
                    if heap.len() < limit {
                        heap.push(hit);
                    } else if let Some(worst) = heap.peek()
                        && hit < *worst
                    {
                        heap.pop();
                        heap.push(hit);
                    }
                }
                cur_target = bm_iter.next();
                doc = scorer.advance();
            } else {
                doc = scorer.seek(target);
            }
        }
        let mut out: Vec<(u32, f64)> = heap
            .into_iter()
            .map(|h| (h.row_id, h.score as f64))
            .collect();
        out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(out)
    }

    /** Check once whether every Tantivy segment stores strictly ascending `_vs_row` IDs. */
    fn is_monotonic_rows(&self, searcher: &tantivy::Searcher) -> bool {
        *self.monotonic_rows.get_or_init(|| {
            for seg in searcher.segment_readers() {
                let Ok(col) = seg.fast_fields().u64(ROW_FIELD) else {
                    return false;
                };
                let max_doc = seg.max_doc();
                let mut prev: Option<u64> = None;
                for d in 0..max_doc {
                    let Some(v) = col.first(d) else {
                        return false;
                    };
                    if let Some(p) = prev
                        && v <= p
                    {
                        return false;
                    }
                    prev = Some(v);
                }
            }
            true
        })
    }

    /** Exact Block-Max WAND execution for pure `PhraseQuery` (`slop == 0`). */
    #[allow(clippy::too_many_arguments)]
    fn search_phrase_wand(
        &self,
        searcher: &tantivy::Searcher,
        stats_provider: &dyn Bm25StatisticsProvider,
        query: &dyn Query,
        phrase_terms: &[Term],
        limit: usize,
        tombstones: &RoaringBitmap,
        allowed: Option<&RoaringBitmap>,
    ) -> Result<Vec<(u32, f64)>> {
        let bm25_weight = Bm25Weight::for_terms(stats_provider, phrase_terms)
            .map_err(|e| Error::io(format!("full_text bm25 weight failed: {e}")))?;
        let weight = query
            .weight(EnableScoring::enabled_from_statistics_provider(
                stats_provider,
                searcher,
            ))
            .map_err(|e| Error::io(format!("full_text phrase weight failed: {e}")))?;
        let monotonic = searcher.segment_readers().len() == 1 && self.is_monotonic_rows(searcher);
        let mut heap: BinaryHeap<MinScoreHit> = BinaryHeap::with_capacity(limit + 1);

        for seg in searcher.segment_readers() {
            let inv = seg
                .inverted_index(self.text_field)
                .map_err(|e| Error::io(format!("full_text inverted index failed: {e}")))?;
            // Pick the rarest term in this segment as the Block-Max WAND driver.
            let mut driver_info = None;
            for t in phrase_terms {
                let Some(info) = inv
                    .get_term_info(t)
                    .map_err(|e| Error::io(format!("full_text term info failed: {e}")))?
                else {
                    driver_info = None;
                    break;
                };
                if driver_info
                    .as_ref()
                    .is_none_or(|best: &tantivy::postings::TermInfo| info.doc_freq < best.doc_freq)
                {
                    driver_info = Some(info);
                }
            }
            let Some(info) = driver_info else {
                continue;
            };
            let mut driver = inv
                .read_block_postings_from_terminfo(&info, IndexRecordOption::WithFreqs)
                .map_err(|e| Error::io(format!("full_text block postings failed: {e}")))?;
            let fieldnorm_reader = seg
                .fieldnorms_readers()
                .get_field(self.text_field)
                .map_err(|e| Error::io(format!("full_text fieldnorm failed: {e}")))?
                .unwrap_or_else(|| tantivy::fieldnorm::FieldNormReader::constant(seg.max_doc(), 1));
            let row_ids = seg
                .fast_fields()
                .u64(ROW_FIELD)
                .map_err(|e| Error::format(format!("missing row fast field: {e}")))?;

            let mut scorer_opt: Option<Box<dyn tantivy::query::Scorer>> = None;
            loop {
                let docs = driver.docs();
                if docs.is_empty() {
                    break;
                }
                let block_first_doc = docs[0];
                let block_last_doc = docs[docs.len() - 1];
                let block_max = driver.block_max_score(&fieldnorm_reader, &bm25_weight);

                let prune = if heap.len() >= limit
                    && let Some(worst) = heap.peek()
                {
                    if block_max < worst.score {
                        true
                    } else if block_max == worst.score && monotonic {
                        row_ids
                            .first(block_first_doc)
                            .is_some_and(|first_row| (first_row as u32) > worst.row_id)
                    } else {
                        false
                    }
                } else {
                    false
                };

                if !prune {
                    let scorer = match scorer_opt.as_mut() {
                        Some(s) => s,
                        None => {
                            let s = weight.scorer(seg, 1.0).map_err(|e| {
                                Error::io(format!("full_text phrase scorer failed: {e}"))
                            })?;
                            scorer_opt.insert(s)
                        }
                    };
                    let mut doc = scorer.doc();
                    if doc < block_first_doc {
                        doc = scorer.seek(block_first_doc);
                    }
                    while doc != TERMINATED && doc <= block_last_doc {
                        let score = scorer.score();
                        let skip_score = heap.len() >= limit
                            && heap.peek().is_some_and(|w| {
                                score < w.score || (score == w.score && monotonic)
                            });
                        if !skip_score && let Some(row_u64) = row_ids.first(doc) {
                            let row_id = row_u64 as u32;
                            let ok = if let Some(bm) = allowed {
                                bm.contains(row_id)
                            } else {
                                !tombstones.contains(row_id)
                            };
                            if ok {
                                let hit = MinScoreHit { score, row_id };
                                if heap.len() < limit {
                                    heap.push(hit);
                                } else if let Some(worst) = heap.peek()
                                    && (score > worst.score
                                        || (score == worst.score && row_id < worst.row_id))
                                {
                                    heap.pop();
                                    heap.push(hit);
                                }
                            }
                        }
                        doc = scorer.advance();
                    }
                }
                driver.advance();
            }
        }

        let mut hits: Vec<(u32, f64)> = heap
            .into_iter()
            .map(|h| (h.row_id, h.score as f64))
            .collect();
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(hits)
    }
}

/** Extract constituent [`Term`]s when `query` is a pure contiguous `PhraseQuery` (`slop == 0`). */
fn extract_pure_phrase_terms(query: &dyn Query, raw_query_str: &str) -> Option<Vec<Term>> {
    let trimmed = raw_query_str.trim();
    if !trimmed.starts_with('"')
        || !trimmed.ends_with('"')
        || trimmed.len() < 3
        || trimmed[1..trimmed.len() - 1].contains('"')
    {
        return None;
    }
    if let Some(pq) = query.as_any().downcast_ref::<PhraseQuery>() {
        let terms = pq.phrase_terms();
        return (terms.len() >= 2).then_some(terms);
    }
    if let Some(bq) = query.as_any().downcast_ref::<BooleanQuery>() {
        let clauses = bq.clauses();
        if clauses.len() == 1
            && let Some(pq) = clauses[0].1.as_any().downcast_ref::<PhraseQuery>()
        {
            let terms = pq.phrase_terms();
            return (terms.len() >= 2).then_some(terms);
        }
    }
    None
}

#[derive(Clone, Copy)]
struct MinScoreHit {
    score: f32,
    row_id: u32,
}

impl PartialEq for MinScoreHit {
    fn eq(&self, other: &Self) -> bool {
        self.row_id == other.row_id && self.score.to_bits() == other.score.to_bits()
    }
}
impl Eq for MinScoreHit {}

impl Ord for MinScoreHit {
    fn cmp(&self, other: &Self) -> Ordering {
        // Min-heap on score so smallest score sits at top and gets evicted.
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.row_id.cmp(&other.row_id))
    }
}
impl PartialOrd for MinScoreHit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct FilteredTopK {
    limit: usize,
    row_field: Field,
    tombstones: Arc<RoaringBitmap>,
    allowed: Option<Arc<RoaringBitmap>>,
}

struct FilteredSegmentCollector {
    limit: usize,
    tombstones: Arc<RoaringBitmap>,
    allowed: Option<Arc<RoaringBitmap>>,
    row_ids: tantivy::columnar::Column<u64>,
    heap: BinaryHeap<MinScoreHit>,
}

impl Collector for FilteredTopK {
    type Fruit = Vec<(u32, f64)>;
    type Child = FilteredSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: tantivy::SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let row_ids = segment
            .fast_fields()
            .u64(ROW_FIELD)
            .map_err(|e| tantivy::TantivyError::SchemaError(e.to_string()))?;
        let _ = self.row_field;
        Ok(FilteredSegmentCollector {
            limit: self.limit,
            tombstones: Arc::clone(&self.tombstones),
            allowed: self.allowed.as_ref().map(Arc::clone),
            row_ids,
            heap: BinaryHeap::with_capacity(self.limit + 1),
        })
    }

    fn requires_scoring(&self) -> bool {
        true
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut all = Vec::new();
        for f in segment_fruits {
            all.extend(f);
        }
        all.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        all.truncate(self.limit);
        Ok(all)
    }
}

impl SegmentCollector for FilteredSegmentCollector {
    type Fruit = Vec<(u32, f64)>;

    #[inline]
    fn collect(&mut self, doc: DocId, score: Score) {
        if self.heap.len() >= self.limit
            && let Some(min_hit) = self.heap.peek()
            && score <= min_hit.score
        {
            return;
        }
        let Some(row_u64) = self.row_ids.first(doc) else {
            return;
        };
        let row_id = row_u64 as u32;
        if let Some(bm) = &self.allowed {
            if !bm.contains(row_id) {
                return;
            }
        } else if self.tombstones.contains(row_id) {
            return;
        }
        let hit = MinScoreHit { score, row_id };
        if self.heap.len() < self.limit {
            self.heap.push(hit);
        } else if let Some(min_hit) = self.heap.peek()
            && score > min_hit.score
        {
            self.heap.pop();
            self.heap.push(hit);
        }
    }

    fn harvest(self) -> Self::Fruit {
        self.heap
            .into_iter()
            .map(|h| (h.row_id, h.score as f64))
            .collect()
    }
}

fn text_schema() -> (Schema, Field, Field) {
    let mut compact_builder = Schema::builder();
    let row_field = compact_builder.add_u64_field(ROW_FIELD, FAST);
    let compact_opts = TextOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer("default")
            .set_index_option(IndexRecordOption::WithFreqsAndPositions),
    );
    let text_field = compact_builder.add_text_field(TEXT_FIELD, compact_opts);
    (compact_builder.build(), row_field, text_field)
}

/**
 * Compute exact BM25 corpus statistics over live documents of an unindexed segment using
 * Tantivy's `"default"` tokenizer and [`QueryParser`] without allocating an [`IndexWriter`].
 *
 * # Errors
 *
 * Returns [`ErrorCode::InvalidArgument`] if `query_str` cannot be parsed.
 */
pub fn exact_term_stats_from_docs(docs: &[String], query_str: &str) -> Result<Bm25TermStats> {
    let (schema, _row_field, text_field) = text_schema();
    let index = Index::create_in_ram(schema);
    let parser = QueryParser::for_index(&index, vec![text_field]);
    let query = parser.parse_query(query_str).map_err(|e| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("invalid full_text query '{query_str}': {e}"),
        )
    })?;
    let mut wanted: HashSet<String> = HashSet::new();
    query.query_terms(&mut |term: &Term, _| {
        if term.field() == text_field
            && let Some(text) = term.value().as_str()
        {
            wanted.insert(text.to_owned());
        }
    });
    let mut stats = Bm25TermStats {
        total_docs: docs.len() as u64,
        total_field_tokens: 0,
        term_doc_freqs: wanted.iter().map(|t| (t.clone(), 0u64)).collect(),
    };
    if docs.is_empty() {
        return Ok(stats);
    }
    let mut analyzer = index
        .tokenizers()
        .get("default")
        .ok_or_else(|| Error::internal("full_text default tokenizer is not registered"))?;
    let mut seen_in_doc: HashSet<String> = HashSet::new();
    for text in docs {
        seen_in_doc.clear();
        let mut stream = analyzer.token_stream(text);
        while let Some(tok) = stream.next() {
            stats.total_field_tokens = stats.total_field_tokens.saturating_add(1);
            if wanted.contains(&tok.text)
                && seen_in_doc.insert(tok.text.clone())
                && let Some(df) = stats.term_doc_freqs.get_mut(&tok.text)
            {
                *df += 1;
            }
        }
    }
    Ok(stats)
}

/**
 * Exact BM25 search fallback over an unindexed segment (for segments created before
 * `ALTER TABLE ... ADD INDEX` or after `ALTER TABLE ... CLEAR INDEX`).
 *
 * Indexes all live `(doc_id, text)` pairs into an ephemeral in-memory Tantivy index so
 * local document lengths, IDF, phrase queries, and boolean queries match disk-backed
 * Tantivy segments identically.
 *
 * # Errors
 *
 * Returns [`ErrorCode::InvalidArgument`] if `query_str` cannot be parsed or
 * [`ErrorCode::IoError`] if ephemeral index construction or search fails.
 */
pub fn exact_search_in_ram(
    docs: &[(u32, String)],
    query_str: &str,
    limit: usize,
    allowed: Option<&RoaringBitmap>,
    global_stats: Option<&Bm25TermStats>,
) -> Result<Vec<(u32, f64)>> {
    if limit == 0 || query_str.trim().is_empty() || docs.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(bm) = allowed
        && bm.is_empty()
    {
        return Ok(Vec::new());
    }
    if global_stats.is_some_and(|stats| stats.total_docs == 0) {
        return Ok(Vec::new());
    }
    let (schema, row_field, text_field) = text_schema();
    let index = Index::create_in_ram(schema);
    let parser = QueryParser::for_index(&index, vec![text_field]);
    let query = parser.parse_query(query_str).map_err(|e| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("invalid full_text query '{query_str}': {e}"),
        )
    })?;
    let mut writer: IndexWriter = index
        .writer_with_num_threads(1, 16 << 20)
        .map_err(|e| Error::io(format!("failed to create ephemeral text index writer: {e}")))?;
    for (doc_id, text) in docs {
        writer
            .add_document(doc!(
                row_field => u64::from(*doc_id),
                text_field => text.as_str(),
            ))
            .map_err(|e| Error::io(format!("failed to index ephemeral document: {e}")))?;
    }
    writer
        .commit()
        .map_err(|e| Error::io(format!("failed to commit ephemeral text index: {e}")))?;
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .map_err(|e| Error::io(format!("failed to open ephemeral text index reader: {e}")))?;
    let searcher = reader.searcher();
    let global_provider = global_stats.map(|stats| GlobalBm25StatsProvider { stats });
    let stats_provider: &dyn Bm25StatisticsProvider = match &global_provider {
        Some(provider) => provider,
        None => &searcher,
    };
    let mut hits: Vec<(u32, f64)> = if allowed.is_none() {
        let top_docs = searcher
            .search_with_statistics_provider(
                query.as_ref(),
                &TopDocs::with_limit(limit).order_by_score(),
                stats_provider,
            )
            .map_err(|e| Error::io(format!("full_text fallback search failed: {e}")))?;
        let mut out = Vec::with_capacity(top_docs.len());
        for (score, addr) in top_docs {
            let seg = searcher.segment_reader(addr.segment_ord);
            let col = seg
                .fast_fields()
                .u64(ROW_FIELD)
                .map_err(|e| Error::format(format!("missing row fast field: {e}")))?;
            if let Some(row_u64) = col.first(addr.doc_id) {
                out.push((row_u64 as u32, score as f64));
            }
        }
        out
    } else {
        let collector = FilteredTopK {
            limit,
            row_field,
            tombstones: Arc::new(RoaringBitmap::new()),
            allowed: allowed.map(|bm| Arc::new(bm.clone())),
        };
        searcher
            .search_with_statistics_provider(query.as_ref(), &collector, stats_provider)
            .map_err(|e| Error::io(format!("full_text fallback search failed: {e}")))?
    };
    hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Ok(hits)
}
