/*!
 * Immutable on-disk [`Segment`] combining row-addressable payload columns, lazy-loaded
 * inverted payload indexes, compact quantized vector + CSR HNSW indexes, and disk-backed
 * Tantivy BM25 indexes.
 */

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

/** Process-wide warm quantized vector promotion budget (reclaimed automatically on Drop). */
const WARM_QUANT_BUDGET_BYTES: u64 = 128 << 20;
/** Maximum single-segment quantized file size eligible for warm background promotion. */
const WARM_QUANT_MAX_SEG_BYTES: u64 = 64 << 20;
/** Maximum concurrent background warm-promotion threads across all segments. */
const MAX_WARM_THREADS: usize = 4;

static WARM_QUANT_USED: AtomicU64 = AtomicU64::new(0);
static WARM_THREADS_ACTIVE: AtomicUsize = AtomicUsize::new(0);

/** RAII claim against `WARM_QUANT_USED` shared across segment snapshots via `Arc`. */
struct WarmQuantClaim(AtomicU64);

impl WarmQuantClaim {
    fn new() -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(0)))
    }
}

impl Drop for WarmQuantClaim {
    fn drop(&mut self) {
        let claimed = *self.0.get_mut();
        if claimed > 0 {
            WARM_QUANT_USED.fetch_sub(claimed, Ordering::Relaxed);
        }
    }
}

fn try_reserve_warm_quant(bytes: u64) -> bool {
    if bytes == 0 || bytes > WARM_QUANT_MAX_SEG_BYTES {
        return false;
    }
    let mut cur = WARM_QUANT_USED.load(Ordering::Relaxed);
    loop {
        if cur.saturating_add(bytes) > WARM_QUANT_BUDGET_BYTES {
            return false;
        }
        match WARM_QUANT_USED.compare_exchange_weak(
            cur,
            cur + bytes,
            Ordering::AcqRel,
            Ordering::Relaxed,
        ) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
}

struct WarmThreadGuard;

impl WarmThreadGuard {
    fn try_acquire() -> Option<Self> {
        let mut cur = WARM_THREADS_ACTIVE.load(Ordering::Relaxed);
        loop {
            if cur >= MAX_WARM_THREADS {
                return None;
            }
            match WARM_THREADS_ACTIVE.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(Self),
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for WarmThreadGuard {
    fn drop(&mut self) {
        WARM_THREADS_ACTIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

use coordinator_catalog::{SkippingIndex, SkippingIndexKind, TableDef};
use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer};
use coordinator_expr::EvalExpr;
use coordinator_files::FileStore;
use coordinator_storage::{Bm25TermStats, RowLocator, ScanMetrics};
use coordinator_types::{
    CastMode, Caster, DataType, Error, Result, Row, TextIndexDef, Value, VectorIndexDef,
    vector_distance, vector_metric_uses_f32,
};
use roaring::RoaringBitmap;

use crate::codec::{
    ColumnStorageKind, OpenColumnFile, SegmentColumnMeta, SegmentMeta, VectorScalar,
    choose_column_kind, read_all_file, value_as_f64, write_all_file, write_column_files,
};
use crate::graph::{VectorGraph, WARM_L0_MAX_SEG_BYTES, exact_all_search, exact_bitmap_search};
use crate::payload_index::{ColumnPayloadIndex, SegmentFilterSource, eval_filter_bitmap};
use crate::quantizer::{
    QuantizedStorage, QuantizedVectors, dot_f32, exact_f32_distance_simd,
    exact_f32_vs_f64_distance_simd, extract_query_vectors,
};
use crate::settings::Settings;
use crate::text::SegmentTextIndex;

#[derive(Debug, Clone, Copy)]
struct MaxF32(f32);

impl PartialEq for MaxF32 {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}
impl Eq for MaxF32 {}

impl Ord for MaxF32 {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.0.total_cmp(&other.0)
    }
}
impl PartialOrd for MaxF32 {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

/**
 * Shared lock-free-friendly approximate cosine distance cutoff across parallel segment morsels
 * for deep multi-segment top-K (`limit >= 64`).
 *
 * Each segment locks this tiny `O(limit)` max-heap ONCE after HNSW search (~0.5 us) to record
 * its calibrated SQ8/F16/BF16 cosine distances and read back the current global `k`-th bound.
 * Any tail candidate strictly worse than `global_kth + MARGIN` cannot enter the global top-`k`
 * and skips raw F32 disk rescoring with zero barriers and zero recall loss.
 */
pub struct SharedCosineCutoff {
    limit: usize,
    num_segments: usize,
    safety_margin: f32,
    front_slack: usize,
    cutoff_bits: AtomicU32,
    heap: Mutex<BinaryHeap<MaxF32>>,
}

impl SharedCosineCutoff {
    pub fn new(limit: usize, num_segments: usize) -> Self {
        Self {
            limit,
            num_segments: num_segments.max(1),
            safety_margin: 0.025,
            front_slack: 24,
            cutoff_bits: AtomicU32::new(f32::INFINITY.to_bits()),
            heap: Mutex::new(BinaryHeap::with_capacity(limit.saturating_add(1))),
        }
    }

    /** Lock-free read of the latest cross-segment approximate cosine cutoff. */
    #[inline]
    pub fn current_cutoff(&self) -> f32 {
        f32::from_bits(self.cutoff_bits.load(Ordering::Acquire))
    }

    /** Record `approx_hits` (sorted ascending by distance) and return `(cutoff, front_batch)`. */
    pub fn update_and_cutoff(&self, approx_hits: &[(u32, f32)], dims: usize) -> (f32, usize) {
        // High-dimensional SQ8/F16/BF16 cosine error shrinks as O(1/sqrt(dims)):
        // at >= 1024d RMS error is < 0.0002, and at >= 128d RMS error is < 0.0005,
        // so 0.010 is >20-sigma while pruning unneeded tail rescores tightly.
        let margin = if dims >= 1_024 {
            0.006
        } else if dims >= 128 {
            0.010
        } else {
            self.safety_margin
        };
        let slack = if dims >= 128 { 12 } else { self.front_slack };
        let front_batch = (self.limit / self.num_segments).saturating_add(slack);
        let mut h = self
            .heap
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for &(_, d) in approx_hits {
            if !d.is_finite() {
                continue;
            }
            if h.len() < self.limit {
                h.push(MaxF32(d));
            } else if let Some(&MaxF32(worst)) = h.peek() {
                if d < worst {
                    h.pop();
                    h.push(MaxF32(d));
                } else {
                    // `approx_hits` is sorted ascending, so remaining distances are >= d >= worst.
                    break;
                }
            }
        }
        let cutoff = if h.len() >= self.limit {
            h.peek().map_or(f32::INFINITY, |&MaxF32(w)| w + margin)
        } else {
            f32::INFINITY
        };
        if cutoff.is_finite() {
            self.cutoff_bits.store(cutoff.to_bits(), Ordering::Release);
        }
        (cutoff, front_batch)
    }
}

/** Per-index lazy handles separating zero-RAM disk quantized codes, warm RAM codes, and HNSW graph. */
struct VectorIndexSlot {
    column: usize,
    def: VectorIndexDef,
    disk_quantized: OnceLock<Arc<QuantizedVectors>>,
    quantized: Arc<OnceLock<Arc<QuantizedVectors>>>,
    quant_budget: Arc<WarmQuantClaim>,
    warm_hits: AtomicU32,
    promoting: AtomicBool,
    l0_promoting: AtomicBool,
    graph: OnceLock<Arc<VectorGraph>>,
}

/** One immutable persisted segment plus its current snapshot's tombstone bitmap. */
pub struct Segment {
    pub meta: SegmentMeta,
    pub dir: String,
    files: Weak<dyn FileStore>,
    pub tombstones: Arc<RoaringBitmap>,
    pub tomb_rev: u64,
    open_cols: Vec<OnceLock<Arc<OpenColumnFile>>>,
    payload_indexes: HashMap<usize, OnceLock<Arc<ColumnPayloadIndex>>>,
    vector_indexes: HashMap<u128, VectorIndexSlot>,
    text_indexes: HashMap<u128, (usize, TextIndexDef, OnceLock<Arc<SegmentTextIndex>>)>,
}

impl std::fmt::Debug for Segment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Segment")
            .field("id", &self.meta.id)
            .field("rows", &self.meta.row_count)
            .field("deleted", &self.tombstones.len())
            .finish()
    }
}

impl Segment {
    /**
     * Open an existing persisted segment from `seg_dir` with near-zero heap allocation:
     * only reads `meta.bin` (~few hundred bytes) and tombstones; columns, payload indexes,
     * vector graphs, and Tantivy readers load lazily on demand.
     */
    pub fn open(
        files: Arc<dyn FileStore>,
        seg_dir: String,
        table: &TableDef,
        tomb_rev: u64,
        tombstones: Arc<RoaringBitmap>,
    ) -> Result<Self> {
        let meta_bytes = read_all_file(files.as_ref(), &format!("{seg_dir}/meta.bin"))?;
        let meta = SegmentMeta::decode(&meta_bytes)?;
        let open_cols = (0..meta.columns.len()).map(|_| OnceLock::new()).collect();
        let mut payload_indexes = HashMap::new();
        for &c in &meta.payload_index_cols {
            payload_indexes.insert(c, OnceLock::new());
        }
        let mut vector_indexes = HashMap::new();
        let mut text_indexes = HashMap::new();
        for idx in table.skipping_indexes() {
            match idx.kind {
                SkippingIndexKind::VectorSimilarity(vdef) => {
                    if meta.vector_index_ids.contains(&idx.id)
                        && let Some(seg_col) =
                            find_seg_col_for_table_col(&meta, table, idx.dependencies[0])
                    {
                        vector_indexes.insert(
                            idx.id,
                            VectorIndexSlot {
                                column: seg_col,
                                def: vdef,
                                disk_quantized: OnceLock::new(),
                                quantized: Arc::new(OnceLock::new()),
                                quant_budget: WarmQuantClaim::new(),
                                warm_hits: AtomicU32::new(0),
                                promoting: AtomicBool::new(false),
                                l0_promoting: AtomicBool::new(false),
                                graph: OnceLock::new(),
                            },
                        );
                    }
                }
                SkippingIndexKind::FullText(tdef) => {
                    if meta.text_index_ids.contains(&idx.id)
                        && let Some(seg_col) =
                            find_seg_col_for_table_col(&meta, table, idx.dependencies[0])
                    {
                        text_indexes.insert(idx.id, (seg_col, tdef, OnceLock::new()));
                    }
                }
                _ => {}
            }
        }
        Ok(Self {
            meta,
            dir: seg_dir,
            files: Arc::downgrade(&files),
            tombstones,
            tomb_rev,
            open_cols,
            payload_indexes,
            vector_indexes,
            text_indexes,
        })
    }

    fn upgrade_files(&self) -> Result<Arc<dyn FileStore>> {
        self.files
            .upgrade()
            .ok_or_else(|| Error::io("VectorStore file store has been closed"))
    }

    /** Clone this segment handle with an updated tombstone snapshot (zero disk I/O, O(1) Arc sharing). */
    pub fn with_tombstones(
        &self,
        _table: &TableDef,
        tomb_rev: u64,
        tombstones: Arc<RoaringBitmap>,
    ) -> Result<Self> {
        let open_cols = self
            .open_cols
            .iter()
            .map(|cell| {
                let dst = OnceLock::new();
                if let Some(opened) = cell.get() {
                    let _ = dst.set(Arc::clone(opened));
                }
                dst
            })
            .collect();
        let mut payload_indexes = HashMap::with_capacity(self.payload_indexes.len());
        for (&col, cell) in &self.payload_indexes {
            let dst = OnceLock::new();
            if let Some(loaded) = cell.get() {
                let _ = dst.set(Arc::clone(loaded));
            }
            payload_indexes.insert(col, dst);
        }
        let mut vector_indexes = HashMap::with_capacity(self.vector_indexes.len());
        for (&id, slot) in &self.vector_indexes {
            let disk_quantized = OnceLock::new();
            if let Some(dq) = slot.disk_quantized.get() {
                let _ = disk_quantized.set(Arc::clone(dq));
            }
            let graph = OnceLock::new();
            if let Some(g) = slot.graph.get() {
                let _ = graph.set(Arc::clone(g));
            }
            vector_indexes.insert(
                id,
                VectorIndexSlot {
                    column: slot.column,
                    def: slot.def,
                    disk_quantized,
                    quantized: Arc::clone(&slot.quantized),
                    quant_budget: Arc::clone(&slot.quant_budget),
                    warm_hits: AtomicU32::new(slot.warm_hits.load(Ordering::Relaxed)),
                    promoting: AtomicBool::new(slot.promoting.load(Ordering::Relaxed)),
                    l0_promoting: AtomicBool::new(slot.l0_promoting.load(Ordering::Relaxed)),
                    graph,
                },
            );
        }
        let mut text_indexes = HashMap::with_capacity(self.text_indexes.len());
        for (&id, (col, def, cell)) in &self.text_indexes {
            let dst = OnceLock::new();
            if let Some(loaded) = cell.get() {
                let _ = dst.set(Arc::clone(loaded));
            }
            text_indexes.insert(id, (*col, *def, dst));
        }
        Ok(Self {
            meta: self.meta.clone(),
            dir: self.dir.clone(),
            files: Weak::clone(&self.files),
            tombstones,
            tomb_rev,
            open_cols,
            payload_indexes,
            vector_indexes,
            text_indexes,
        })
    }

    /** Number of live (non-deleted) rows in this segment. */
    pub fn live_rows(&self) -> u64 {
        u64::from(self.meta.row_count).saturating_sub(self.tombstones.len())
    }

    /**
     * Estimate on-disk bytes read for `rows` of `requested_cols` in this segment.
     *
     * Only invoked when `ScanRequest::metrics` is `Some`.
     */
    pub fn estimate_column_bytes(
        &self,
        table: &TableDef,
        requested_cols: Option<&[usize]>,
        rows: u64,
    ) -> u64 {
        if rows == 0 || self.meta.row_count == 0 {
            return 0;
        }
        let col_bytes: u64 = match requested_cols {
            Some(cols) => cols
                .iter()
                .filter_map(|&idx| table.columns.get(idx))
                .filter(|c| !c.is_virtual_generated())
                .filter_map(|c| self.meta.columns.iter().find(|mc| mc.name == c.name))
                .map(|mc| mc.bytes_on_disk)
                .sum(),
            None => self.meta.columns.iter().map(|mc| mc.bytes_on_disk).sum(),
        };
        let total_rows = u64::from(self.meta.row_count);
        if rows >= total_rows {
            col_bytes
        } else {
            ((u128::from(col_bytes) * u128::from(rows)) / u128::from(total_rows)) as u64
        }
    }

    /** Lazily open one column's disk file handles. */
    pub fn open_column(&self, seg_col: usize) -> Result<&OpenColumnFile> {
        let cell = self
            .open_cols
            .get(seg_col)
            .ok_or_else(|| Error::format("segment column index out of bounds"))?;
        if let Some(open) = cell.get() {
            return Ok(open.as_ref());
        }
        let files = self.upgrade_files()?;
        let opened = Arc::new(OpenColumnFile::open(
            files.as_ref(),
            &self.dir,
            seg_col,
            &self.meta.columns[seg_col],
        )?);
        let _ = cell.set(opened);
        Ok(cell.get().expect("initialized column file").as_ref())
    }

    /**
     * Phase-1 startup pre-warm called during database `recover()`:
     * - Opens lightweight column/text/graph handles so cold queries skip file-open overhead.
     * - Pre-warms tiny high-value metadata first: HNSW upper CSR layers, compact Tantivy files,
     *   and payload indexes (`<= 2 MiB`) so large `vquant` files never starve BM25 or filters.
     * - Returns the total byte size of `vquant` files in this segment so `recover()` can decide
     *   whether all quantized codes fit cleanly in the remaining startup RAM budget.
     */
    pub fn prewarm_meta(&self, ram_budget: &AtomicU64) -> u64 {
        let Ok(files) = self.upgrade_files() else {
            return 0;
        };
        for seg_col in 0..self.meta.columns.len() {
            let _ = self.open_column(seg_col);
        }
        let mut vquant_bytes = 0u64;
        for &index_id in self.vector_indexes.keys() {
            if let Ok(Some(g)) = self.load_graph(index_id) {
                consume_budget(ram_budget, g.memory_bytes());
            }
            let qpath = format!("{}/vquant_{index_id:032x}.bin", self.dir);
            if let Ok(f) = files.open_read(&qpath)
                && let Ok(len) = f.len()
            {
                vquant_bytes = vquant_bytes.saturating_add(len);
            }
        }
        for &index_id in self.text_indexes.keys() {
            if let Ok(Some(loaded)) = self.load_text_index(index_id) {
                loaded.prewarm_compact_files(ram_budget);
            }
        }
        for &seg_col in self.payload_indexes.keys() {
            let ppath = format!("{}/pidx_{seg_col}.bin", self.dir);
            if let Ok(f) = files.open_read(&ppath)
                && let Ok(len) = f.len()
                && len <= (1 << 20)
                && try_reserve_budget(ram_budget, len)
            {
                let _ = self.load_payload_index(seg_col);
            }
        }
        vquant_bytes
    }

    /**
     * Phase-2 startup pre-warm: load quantized codes up to `per_seg_cap` into RAM while within
     * `ram_budget`; larger segments open zero-RAM disk handles (`DiskSq8`) instead.
     */
    pub fn prewarm_vectors(&self, ram_budget: &AtomicU64, per_seg_cap: u64) {
        let Ok(files) = self.upgrade_files() else {
            return;
        };
        for (&index_id, slot) in &self.vector_indexes {
            let qpath = format!("{}/vquant_{index_id:032x}.bin", self.dir);
            if let Ok(f) = files.open_read(&qpath)
                && let Ok(len) = f.len()
            {
                if len <= per_seg_cap && try_reserve_budget(ram_budget, len) {
                    if let Ok(q) = QuantizedVectors::open(files.as_ref(), &qpath) {
                        let _ = slot.quantized.set(Arc::new(q));
                    }
                } else if let Ok(dq) = QuantizedVectors::open_disk_strict(files.as_ref(), &qpath) {
                    let _ = slot.disk_quantized.set(Arc::new(dq));
                }
            }
        }
    }

    /**
     * Phase-3 startup pre-warm: if remaining startup RAM budget allows, promote medium-sized
     * Layer-0 HNSW tables (`<= 10 MiB` per segment) into flat RAM for zero-syscall warm ANN.
     */
    pub fn prewarm_graph_l0(&self, ram_budget: &AtomicU64) {
        for slot in self.vector_indexes.values() {
            if let Some(g) = slot.graph.get()
                && !g.has_l0_ram()
            {
                let l0_bytes = g.l0_bytes();
                if l0_bytes > 0
                    && l0_bytes <= (10 << 20)
                    && try_reserve_budget(ram_budget, l0_bytes)
                {
                    let _ = g.prewarm_l0_ram();
                }
            }
        }
    }

    /** Lazily load one column's payload index from disk. */
    pub fn load_payload_index(&self, seg_col: usize) -> Result<Option<&ColumnPayloadIndex>> {
        let Some(cell) = self.payload_indexes.get(&seg_col) else {
            return Ok(None);
        };
        if let Some(idx) = cell.get() {
            return Ok(Some(idx.as_ref()));
        }
        let files = self.upgrade_files()?;
        let loaded = Arc::new(ColumnPayloadIndex::read_file(
            files.as_ref(),
            &self.dir,
            seg_col,
        )?);
        let _ = cell.set(loaded);
        Ok(cell.get().map(Arc::as_ref))
    }

    /**
     * Load quantized vectors for HNSW graph search:
     * - If already promoted into RAM, returns the in-RAM matrix immediately.
     * - On a cold first query (`warm_hits == 0`), opens a zero-allocation disk-backed handle
     *   (~0.02 ms, 0 MB RSS) so HNSW only `pread`s the ~250-500 nodes it actually visits!
     * - On the second query (`warm_hits >= 1`), keeps serving fast via disk while triggering
     *   a non-blocking background promotion into RAM so warm queries run at full NEON speed
     *   with zero latency spike.
     */
    fn load_quantized_for_graph(&self, index_id: u128) -> Result<Option<Arc<QuantizedVectors>>> {
        let Some(slot) = self.vector_indexes.get(&index_id) else {
            return Ok(None);
        };
        let hits = slot.warm_hits.fetch_add(1, Ordering::Relaxed);
        // On warm queries (`hits >= 1`), asynchronously promote medium-large Layer-0 tables
        // (`<= 20 MiB`) into flat RAM under the strict process-wide 72 MiB warm L0 budget
        // and bounded warm-thread concurrency.
        if hits >= 1
            && let Some(g) = slot.graph.get()
            && !g.has_l0_ram()
            && g.l0_bytes() <= WARM_L0_MAX_SEG_BYTES
            && let Some(thread_guard) = WarmThreadGuard::try_acquire()
            && slot
                .l0_promoting
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            let g_clone = Arc::clone(g);
            if std::thread::Builder::new()
                .name("vs-l0-warm".into())
                .spawn(move || {
                    let _guard = thread_guard;
                    let _ = g_clone.try_promote_l0_ram_warm();
                })
                .is_err()
            {
                slot.l0_promoting.store(false, Ordering::Release);
            }
        }
        if let Some(q) = slot.quantized.get() {
            return Ok(Some(Arc::clone(q)));
        }
        if hits >= 1
            && let Some(thread_guard) = WarmThreadGuard::try_acquire()
            && slot
                .promoting
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            let weak_files = Weak::clone(&self.files);
            let path = format!("{}/vquant_{index_id:032x}.bin", self.dir);
            let target = Arc::clone(&slot.quantized);
            let claim = Arc::clone(&slot.quant_budget);
            if std::thread::Builder::new()
                .name("vs-warm".into())
                .spawn(move || {
                    let _guard = thread_guard;
                    let Some(files) = weak_files.upgrade() else {
                        return;
                    };
                    let Ok(file_len) = files.open_read(&path).and_then(|f| f.len()) else {
                        return;
                    };
                    if !try_reserve_warm_quant(file_len) {
                        return;
                    }
                    match QuantizedVectors::open(files.as_ref(), &path) {
                        Ok(q) => {
                            if target.set(Arc::new(q)).is_ok() {
                                claim.0.store(file_len, Ordering::Release);
                            } else {
                                WARM_QUANT_USED.fetch_sub(file_len, Ordering::Relaxed);
                            }
                        }
                        Err(_) => {
                            WARM_QUANT_USED.fetch_sub(file_len, Ordering::Relaxed);
                        }
                    }
                })
                .is_err()
            {
                slot.promoting.store(false, Ordering::Release);
            }
        }
        if let Some(dq) = slot.disk_quantized.get() {
            return Ok(Some(Arc::clone(dq)));
        }
        let files = self.upgrade_files()?;
        let dq = Arc::new(QuantizedVectors::open_disk(
            files.as_ref(),
            &format!("{}/vquant_{index_id:032x}.bin", self.dir),
        )?);
        if !dq.is_disk_backed() {
            let _ = slot.quantized.set(Arc::clone(&dq));
        }
        let _ = slot.disk_quantized.set(Arc::clone(&dq));
        Ok(Some(Arc::clone(
            slot.disk_quantized
                .get()
                .expect("initialized disk quantized"),
        )))
    }

    /** Lazily load full in-RAM quantized vectors (for bulk exact bitmap scans > 1024 rows). */
    fn load_quantized_ram(&self, index_id: u128) -> Result<Option<Arc<QuantizedVectors>>> {
        let Some(slot) = self.vector_indexes.get(&index_id) else {
            return Ok(None);
        };
        if let Some(q) = slot.quantized.get() {
            return Ok(Some(Arc::clone(q)));
        }
        let files = self.upgrade_files()?;
        let q = Arc::new(QuantizedVectors::open(
            files.as_ref(),
            &format!("{}/vquant_{index_id:032x}.bin", self.dir),
        )?);
        let _ = slot.quantized.set(Arc::clone(&q));
        Ok(Some(Arc::clone(
            slot.quantized.get().expect("initialized quantized"),
        )))
    }

    /** Lazily open the disk-backed graph (`VSG\x03`: only tiny upper CSR layers loaded into RAM). */
    fn load_graph(&self, index_id: u128) -> Result<Option<Arc<VectorGraph>>> {
        let Some(slot) = self.vector_indexes.get(&index_id) else {
            return Ok(None);
        };
        if let Some(g) = slot.graph.get() {
            return Ok(Some(Arc::clone(g)));
        }
        let files = self.upgrade_files()?;
        let g = Arc::new(VectorGraph::open(
            files.as_ref(),
            &format!("{}/vgraph_{index_id:032x}.bin", self.dir),
        )?);
        let _ = slot.graph.set(Arc::clone(&g));
        Ok(Some(Arc::clone(
            slot.graph.get().expect("initialized graph"),
        )))
    }

    /** Lazily open one disk-backed Tantivy full-text index. */
    pub fn load_text_index(&self, index_id: u128) -> Result<Option<Arc<SegmentTextIndex>>> {
        let Some((_, def, cell)) = self.text_indexes.get(&index_id) else {
            return Ok(None);
        };
        if let Some(loaded) = cell.get() {
            return Ok(Some(Arc::clone(loaded)));
        }
        let files = self.upgrade_files()?;
        let opened = Arc::new(SegmentTextIndex::open(
            files,
            format!("{}/tidx_{index_id:032x}", self.dir),
            *def,
        )?);
        let _ = cell.set(Arc::clone(&opened));
        Ok(Some(Arc::clone(
            cell.get().expect("initialized text index"),
        )))
    }

    /**
     * Evaluate `predicate` inline into a live (tombstone-free) [`RoaringBitmap`] of matching
     * `doc_id`s. Returns `Ok(None)` if the predicate cannot be verified inline.
     */
    pub fn evaluate_filter(
        &self,
        table: &TableDef,
        predicate: &EvalExpr,
    ) -> Result<Option<RoaringBitmap>> {
        let adapter = SegmentFilterAdapter { seg: self, table };
        let Some(mut bm) = eval_filter_bitmap(&adapter, predicate)? else {
            return Ok(None);
        };
        if !self.tombstones.is_empty() {
            bm -= self.tombstones.as_ref();
        }
        Ok(Some(bm))
    }

    /**
     * Run vector search on this segment with optional inline filter `allowed`, then perform
     * exact rescoring from the on-disk raw vector column `col_<seg_col>.bin`.
     *
     * When this segment does not have a materialized index for `index_id` (for example after
     * `ALTER TABLE ... ADD INDEX` before `REALIZE INDEX`, or after `CLEAR INDEX`), falls back
     * to an exact scan over the segment's live rows rather than dropping the segment.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn search_vector(
        &self,
        table: &TableDef,
        index_id: u128,
        reference: &Value,
        reference_type: &DataType,
        limit: usize,
        ef_search: usize,
        rescore_multiplier: usize,
        prefilter_threshold: u64,
        exact_forced: bool,
        single_segment: bool,
        shared_cutoff: Option<&SharedCosineCutoff>,
        allowed: Option<&RoaringBitmap>,
        metrics: Option<&ScanMetrics>,
    ) -> Result<Vec<(u32, f64)>> {
        let Some(slot) = self.vector_indexes.get(&index_id) else {
            return self.search_vector_exact_fallback(
                table,
                index_id,
                reference,
                reference_type,
                limit,
                allowed,
                metrics,
            );
        };
        let seg_col = slot.column;
        let vdef = slot.def;
        let dims = vdef.dimensions as usize;
        let (query_f32, query_f64) = extract_query_vectors(reference, dims)?;
        let query_norm_sq = dot_f32(&query_f32, &query_f32);
        let query_norm_sq_f64: f64 = query_f64.iter().map(|&x| x * x).sum();

        let col_elem_ty = match &self.meta.columns[seg_col].kind {
            ColumnStorageKind::FixedVector { scalar, .. } => scalar.elem_type(),
            _ => DataType::Float32,
        };
        let ref_elem_ty = match reference_type {
            DataType::Array(elem) => elem.as_ref(),
            other => other,
        };
        let use_f32 =
            vector_metric_uses_f32(vdef.metric, &col_elem_ty, ref_elem_ty).unwrap_or(false);
        let descending = vdef.metric.descending();

        // Zero-load ultra-selective fast path: if the filter already matched <= 1024 rows
        // in this segment AND `vquant.bin` is NOT yet in RAM (e.g. cold multi-tenant or geo query),
        // score those rows directly from `col_<seg_col>.bin` with NEON SIMD — zero RAM load!
        if let Some(bm) = allowed {
            if bm.is_empty() {
                return Ok(Vec::new());
            }
            if slot.quantized.get().is_none() && bm.len() <= 1_024 {
                let open = self.open_column(seg_col)?;
                let mut raw_buf = Vec::new();
                let mut scored = Vec::with_capacity(bm.len() as usize);
                let mut raw_bytes = 0u64;
                let track = metrics.is_some();
                for doc_id in bm.iter() {
                    let (scalar, d) = open.read_raw_vector_at(doc_id, &mut raw_buf)?;
                    if track {
                        raw_bytes = raw_bytes.saturating_add(raw_buf.len() as u64);
                    }
                    let dist = if use_f32 && scalar == VectorScalar::F32 {
                        exact_f32_distance_simd(vdef.metric, &raw_buf, &query_f32, query_norm_sq)
                    } else if !use_f32 && scalar == VectorScalar::F32 {
                        exact_f32_vs_f64_distance_simd(
                            vdef.metric,
                            &raw_buf,
                            &query_f64,
                            query_norm_sq_f64,
                        )
                    } else if use_f32 {
                        vector_distance(
                            vdef.metric,
                            true,
                            d,
                            |i| scalar.read_f32(&raw_buf, i) as f64,
                            |i| query_f32[i] as f64,
                        )
                    } else {
                        vector_distance(
                            vdef.metric,
                            false,
                            d,
                            |i| scalar.read_f64(&raw_buf, i),
                            |i| query_f64[i],
                        )
                    };
                    if dist.is_finite() {
                        scored.push((doc_id, dist));
                    }
                }
                if let Some(m) = metrics {
                    record_vector_strategy(m, "prefilter");
                    let n = bm.len();
                    m.add_search_candidates(n);
                    m.add_search_rescored(n);
                    m.add_rows_scanned(n);
                    if raw_bytes > 0 {
                        m.add_bytes_compressed(raw_bytes);
                        m.add_bytes_uncompressed(raw_bytes);
                    }
                }
                scored.sort_by(|a, b| {
                    let ord = if descending {
                        b.1.total_cmp(&a.1)
                    } else {
                        a.1.total_cmp(&b.1)
                    };
                    ord.then_with(|| a.0.cmp(&b.0))
                });
                scored.truncate(limit);
                return Ok(scored);
            }
        }

        let eff_prefilter = if exact_forced {
            u64::MAX
        } else if dims >= 64 {
            // Keep unfiltered prefilter work bounded (~512 KiB of SQ8 codes) so high-dim
            // segments (e.g. 1536d) engage HNSW. For low-selectivity filtered queries (<= 25%
            // of this segment) when quantized codes are already in RAM, NEON SIMD bitmap scan
            // up to ~1.5 MiB beats filtered HNSW with 1.0000 exact recall (e.g. 10% at 250K).
            // High-selectivity slices (> 25%, e.g. a 30-60% TTL time window inside a segment
            // whose Layer 0 is in RAM) prefer HNSW (~200 hops) over linearly scanning thousands.
            let base = prefilter_threshold.min((524_288 / dims as u64).max(512));
            if let Some(bm) = allowed {
                let row_count = u64::from(self.meta.row_count);
                let low_selectivity = bm.len().saturating_mul(4) <= row_count;
                if low_selectivity && slot.quantized.get().is_some() {
                    base.max((1_572_864 / dims as u64).clamp(512, 16_384))
                } else if !low_selectivity
                    && row_count > base
                    && slot.graph.get().is_some_and(|g| g.has_l0_ram())
                {
                    (base / 2).max(1_024)
                } else {
                    base
                }
            } else {
                base
            }
        } else {
            prefilter_threshold
        };
        let needs_ram_bulk = match allowed {
            Some(bm) => bm.len() > 1_024 && bm.len() <= eff_prefilter,
            None => u64::from(self.meta.row_count) <= eff_prefilter,
        };
        let Some(quantized) = (if needs_ram_bulk {
            self.load_quantized_ram(index_id)?
        } else {
            self.load_quantized_for_graph(index_id)?
        }) else {
            return Ok(Vec::new());
        };
        let prepared = quantized.prepare_query(&query_f32);
        // Adaptive rescore budget: avoids 4x blowup on deep top-K (`LIMIT 100` -> 150 instead of 400)
        // while keeping wider rescore pools for 1-bit Binary Quantization (`Bq`).
        let max_fetch = limit.saturating_mul(rescore_multiplier).max(limit);
        let (fetch_k, eff_ef) = match &quantized.storage {
            QuantizedStorage::F32 { .. } | QuantizedStorage::DiskF32 { .. } => {
                let fk = limit.saturating_add(16).min(max_fetch);
                (fk, ef_search.max(fk))
            }
            QuantizedStorage::Bq { .. } | QuantizedStorage::DiskBq { .. } => {
                // 1-bit Hamming scoring is ~2ns/vec; at >=1024d Hamming accuracy is much sharper
                // so a tighter rescore pool saves 40% of raw F32 disk reads at ~0.99-1.00 recall.
                let fk = if dims >= 1_024 {
                    limit.saturating_mul(rescore_multiplier.max(6)).max(96)
                } else {
                    limit.saturating_mul(rescore_multiplier.max(10)).max(160)
                };
                (fk, ef_search.max(fk.saturating_mul(2)))
            }
            _ => {
                // High-dim SQ8 (dims >= 64) has <0.03% cosine error: use a wider rescore slack
                // on single-segment compacted tables so recall stays 1.0000, while keeping
                // multi-segment per-segment pools tight to minimize cold raw-vector disk reads.
                let margin = if dims >= 64 {
                    if single_segment {
                        (limit / 2).clamp(16, 32)
                    } else {
                        (limit / 5).clamp(6, 20)
                    }
                } else {
                    (limit / 2).max(32)
                };
                let fk = limit.saturating_add(margin).min(max_fetch);
                (fk, ef_search.max(fk))
            }
        };

        // Fast path: when exact prefilter applies — OR when in-RAM 1-bit `Bq` can run an exact
        // hoisted XOR+POPCNT scan (~2ns/vec, immune to 1-bit Hamming HNSW local-minimum traps!),
        // OR when deep top-K (`eff_ef >= 128`) on compact in-RAM SQ8 streams faster than random hops.
        let bq_exact_scan = allowed.is_none()
            && matches!(quantized.storage, QuantizedStorage::Bq { .. })
            && u64::from(self.meta.row_count) <= 65_536
            && quantized.memory_bytes() <= (8 << 20);
        let deep_simd_scan = bq_exact_scan
            || (allowed.is_none()
                && eff_ef >= 128
                && matches!(
                    quantized.storage,
                    QuantizedStorage::Sq8 { .. } | QuantizedStorage::Bq { .. }
                )
                && ((u64::from(self.meta.row_count) <= (eff_ef as u64).saturating_mul(70)
                    && quantized.memory_bytes() <= (2 << 20))
                    || (u64::from(self.meta.row_count) <= (eff_ef as u64).saturating_mul(16)
                        && quantized.memory_bytes() <= (8 << 20))));
        let mut visited_candidates = 0u64;
        let strategy: &str;
        let mut approx_hits = if let Some(bm) = allowed {
            if bm.len() <= eff_prefilter {
                strategy = "prefilter";
                visited_candidates = bm.len();
                exact_bitmap_search(&quantized, &prepared, bm, fetch_k)
            } else {
                strategy = "acorn";
                let Some(graph) = self.load_graph(index_id)? else {
                    return Ok(Vec::new());
                };
                graph.search(
                    &quantized,
                    &prepared,
                    fetch_k,
                    eff_ef,
                    self.tombstones.as_ref(),
                    Some(bm),
                    eff_prefilter,
                    metrics.map(|_| &mut visited_candidates),
                )
            }
        } else if u64::from(self.meta.row_count) <= eff_prefilter || deep_simd_scan {
            strategy = "prefilter";
            visited_candidates = self.live_rows();
            exact_all_search(
                &quantized,
                &prepared,
                self.meta.row_count,
                self.tombstones.as_ref(),
                fetch_k,
            )
        } else {
            strategy = "hnsw";
            let Some(graph) = self.load_graph(index_id)? else {
                return Ok(Vec::new());
            };
            graph.search(
                &quantized,
                &prepared,
                fetch_k,
                eff_ef,
                self.tombstones.as_ref(),
                None,
                eff_prefilter,
                metrics.map(|_| &mut visited_candidates),
            )
        };
        if let Some(m) = metrics {
            record_vector_strategy(m, strategy);
            m.add_search_candidates(visited_candidates);
            m.add_rows_scanned(visited_candidates);
        }
        if approx_hits.is_empty() {
            return Ok(Vec::new());
        }

        // Two-batch barrier-free cross-segment cosine cutoff pruning for deep multi-segment top-K:
        // 1) Publish our calibrated approximate distances into `SharedCosineCutoff`.
        // 2) Rescore only the front batch (`limit/N + 24` closest candidates) first.
        // 3) Re-check `shared.current_cutoff()` lock-free — by now sibling segments have published
        //    the true global top-K bound, pruning unneeded tail `pread`s on ALL segments (including
        //    the first segment to finish HNSW/SIMD) with zero barriers and zero recall loss!
        if let Some(shared) = shared_cutoff
            && !exact_forced
            && !single_segment
            && dims >= 64
            && limit >= 48
            && vdef.metric == coordinator_types::VectorMetric::CosineDistance
            && !matches!(
                quantized.storage,
                QuantizedStorage::Bq { .. } | QuantizedStorage::DiskBq { .. }
            )
        {
            let (cutoff0, front_batch) = shared.update_and_cutoff(&approx_hits, dims);
            if cutoff0.is_finite() && approx_hits.len() > front_batch {
                let keep = approx_hits
                    .partition_point(|&(_, d)| d <= cutoff0)
                    .max(front_batch)
                    .min(approx_hits.len());
                approx_hits.truncate(keep);
            }
            if approx_hits.len() > front_batch {
                let (front, tail) = approx_hits.split_at_mut(front_batch);
                front.sort_unstable_by_key(|&(doc_id, _)| doc_id);
                let mut scored = Vec::with_capacity(front.len());
                self.rescore_vector_hits_into(
                    seg_col,
                    vdef.metric,
                    use_f32,
                    &query_f32,
                    query_norm_sq,
                    &query_f64,
                    query_norm_sq_f64,
                    front,
                    &mut scored,
                    metrics,
                )?;
                let cutoff1 = shared.current_cutoff();
                let tail_keep = if cutoff1.is_finite() {
                    tail.partition_point(|&(_, d)| d <= cutoff1)
                } else {
                    tail.len()
                };
                if tail_keep > 0 {
                    let active_tail = &mut tail[..tail_keep];
                    active_tail.sort_unstable_by_key(|&(doc_id, _)| doc_id);
                    self.rescore_vector_hits_into(
                        seg_col,
                        vdef.metric,
                        use_f32,
                        &query_f32,
                        query_norm_sq,
                        &query_f64,
                        query_norm_sq_f64,
                        active_tail,
                        &mut scored,
                        metrics,
                    )?;
                }
                scored.sort_by(|a, b| {
                    let ord = if descending {
                        b.1.total_cmp(&a.1)
                    } else {
                        a.1.total_cmp(&b.1)
                    };
                    ord.then_with(|| a.0.cmp(&b.0))
                });
                scored.truncate(limit);
                return Ok(scored);
            }
        }

        // Sort candidates by `doc_id` ascending for sequential OS page-cache pread locality.
        approx_hits.sort_unstable_by_key(|&(doc_id, _)| doc_id);

        // Exact rescore from on-disk raw vector slab (`col_<seg_col>.bin`) using NEON SIMD.
        // Coalesce closely-spaced sorted `doc_id`s (gap <= 4 KiB, chunk <= 64 KiB) so we
        // avoid reading huge useless gaps while still eliminating redundant syscalls on bursts.
        let mut scored = Vec::with_capacity(approx_hits.len());
        self.rescore_vector_hits_into(
            seg_col,
            vdef.metric,
            use_f32,
            &query_f32,
            query_norm_sq,
            &query_f64,
            query_norm_sq_f64,
            &approx_hits,
            &mut scored,
            metrics,
        )?;
        scored.sort_by(|a, b| {
            let ord = if descending {
                b.1.total_cmp(&a.1)
            } else {
                a.1.total_cmp(&b.1)
            };
            ord.then_with(|| a.0.cmp(&b.0))
        });
        scored.truncate(limit);
        Ok(scored)
    }

    #[allow(clippy::too_many_arguments)]
    fn rescore_vector_hits_into(
        &self,
        seg_col: usize,
        metric: coordinator_types::VectorMetric,
        use_f32: bool,
        query_f32: &[f32],
        query_norm_sq: f32,
        query_f64: &[f64],
        query_norm_sq_f64: f64,
        approx_hits: &[(u32, f32)],
        scored: &mut Vec<(u32, f64)>,
        metrics: Option<&ScanMetrics>,
    ) -> Result<()> {
        let open = self.open_column(seg_col)?;
        let mut raw_buf = Vec::new();
        scored.reserve(approx_hits.len());
        let track = metrics.is_some();
        let mut bytes_read = 0u64;
        if let Some((vec_file, scalar, d)) = open.fixed_vector_file() {
            const MAX_COALESCE_GAP_BYTES: u64 = 4 << 10;
            const MAX_COALESCE_CHUNK_BYTES: usize = 64 << 10;
            let stride = d * scalar.width();
            let stride_u64 = stride as u64;
            let mut idx = 0usize;
            while idx < approx_hits.len() {
                let first_doc = approx_hits[idx].0;
                let first_off = u64::from(first_doc) * stride_u64;
                let mut end = idx + 1;
                let mut prev_end_off = first_off + stride_u64;
                while end < approx_hits.len() {
                    let next_off = u64::from(approx_hits[end].0) * stride_u64;
                    let gap = next_off.saturating_sub(prev_end_off);
                    let total = (next_off + stride_u64).saturating_sub(first_off);
                    if gap <= MAX_COALESCE_GAP_BYTES && total <= MAX_COALESCE_CHUNK_BYTES as u64 {
                        prev_end_off = next_off + stride_u64;
                        end += 1;
                    } else {
                        break;
                    }
                }
                let span_bytes = (prev_end_off - first_off) as usize;
                raw_buf.resize(span_bytes, 0);
                vec_file.read_exact_at(&mut raw_buf, first_off)?;
                if track {
                    bytes_read = bytes_read.saturating_add(span_bytes as u64);
                }
                for &(doc_id, _) in &approx_hits[idx..end] {
                    let rel = (u64::from(doc_id) * stride_u64 - first_off) as usize;
                    let slice = &raw_buf[rel..rel + stride];
                    let dist = if use_f32 && scalar == VectorScalar::F32 {
                        exact_f32_distance_simd(metric, slice, query_f32, query_norm_sq)
                    } else if !use_f32 && scalar == VectorScalar::F32 {
                        exact_f32_vs_f64_distance_simd(metric, slice, query_f64, query_norm_sq_f64)
                    } else if use_f32 {
                        vector_distance(
                            metric,
                            true,
                            d,
                            |i| scalar.read_f32(slice, i) as f64,
                            |i| query_f32[i] as f64,
                        )
                    } else {
                        vector_distance(
                            metric,
                            false,
                            d,
                            |i| scalar.read_f64(slice, i),
                            |i| query_f64[i],
                        )
                    };
                    if dist.is_finite() {
                        scored.push((doc_id, dist));
                    }
                }
                idx = end;
            }
        } else {
            for &(doc_id, _) in approx_hits {
                let (scalar, d) = open.read_raw_vector_at(doc_id, &mut raw_buf)?;
                if track {
                    bytes_read = bytes_read.saturating_add(raw_buf.len() as u64);
                }
                let dist = if use_f32 && scalar == VectorScalar::F32 {
                    exact_f32_distance_simd(metric, &raw_buf, query_f32, query_norm_sq)
                } else if !use_f32 && scalar == VectorScalar::F32 {
                    exact_f32_vs_f64_distance_simd(metric, &raw_buf, query_f64, query_norm_sq_f64)
                } else if use_f32 {
                    vector_distance(
                        metric,
                        true,
                        d,
                        |i| scalar.read_f32(&raw_buf, i) as f64,
                        |i| query_f32[i] as f64,
                    )
                } else {
                    vector_distance(
                        metric,
                        false,
                        d,
                        |i| scalar.read_f64(&raw_buf, i),
                        |i| query_f64[i],
                    )
                };
                if dist.is_finite() {
                    scored.push((doc_id, dist));
                }
            }
        }
        if let Some(m) = metrics {
            m.add_search_rescored(approx_hits.len() as u64);
            if bytes_read > 0 {
                m.add_bytes_compressed(bytes_read);
                m.add_bytes_uncompressed(bytes_read);
            }
        }
        Ok(())
    }

    /** Exact vector search fallback for a segment that lacks a materialized `vector_similarity` index. */
    #[allow(clippy::too_many_arguments)]
    fn search_vector_exact_fallback(
        &self,
        table: &TableDef,
        index_id: u128,
        reference: &Value,
        reference_type: &DataType,
        limit: usize,
        allowed: Option<&RoaringBitmap>,
        metrics: Option<&ScanMetrics>,
    ) -> Result<Vec<(u32, f64)>> {
        let Some((table_col, vdef)) = table.skipping_indexes().iter().find_map(|idx| {
            if idx.id == index_id
                && let SkippingIndexKind::VectorSimilarity(vdef) = idx.kind
                && let Some(&col) = idx.dependencies.first()
            {
                Some((col, vdef))
            } else {
                None
            }
        }) else {
            return Ok(Vec::new());
        };
        let dims = vdef.dimensions as usize;
        let (query_f32, query_f64) = extract_query_vectors(reference, dims)?;
        if limit == 0 || allowed.is_some_and(|bm| bm.is_empty()) {
            return Ok(Vec::new());
        }
        let Some(seg_col) = find_seg_col_for_table_col(&self.meta, table, table_col) else {
            return Ok(Vec::new());
        };
        let open = self.open_column(seg_col)?;
        let col_elem_ty = match &self.meta.columns[seg_col].data_type {
            DataType::Array(elem) => elem.as_ref().clone(),
            _ => DataType::Float32,
        };
        let ref_elem_ty = match reference_type {
            DataType::Array(elem) => elem.as_ref(),
            other => other,
        };
        let use_f32 =
            vector_metric_uses_f32(vdef.metric, &col_elem_ty, ref_elem_ty).unwrap_or(false);
        let descending = vdef.metric.descending();
        let query_norm_sq = dot_f32(&query_f32, &query_f32);
        let query_norm_sq_f64: f64 = query_f64.iter().map(|&x| x * x).sum();
        let is_fixed_vec = open.fixed_vector_file().is_some();
        let track = metrics.is_some();
        let mut raw_buf = Vec::new();
        let mut elem_f64 = Vec::with_capacity(dims);
        let mut scored = Vec::new();
        let mut scanned = 0u64;
        let mut raw_bytes = 0u64;

        let mut score_doc = |doc_id: u32| -> Result<()> {
            if !self.tombstones.is_empty() && self.tombstones.contains(doc_id) {
                return Ok(());
            }
            scanned += 1;
            let dist = if is_fixed_vec {
                let (scalar, d) = open.read_raw_vector_at(doc_id, &mut raw_buf)?;
                if track {
                    raw_bytes = raw_bytes.saturating_add(raw_buf.len() as u64);
                }
                if use_f32 && scalar == VectorScalar::F32 {
                    exact_f32_distance_simd(vdef.metric, &raw_buf, &query_f32, query_norm_sq)
                } else if !use_f32 && scalar == VectorScalar::F32 {
                    exact_f32_vs_f64_distance_simd(
                        vdef.metric,
                        &raw_buf,
                        &query_f64,
                        query_norm_sq_f64,
                    )
                } else if use_f32 {
                    vector_distance(
                        vdef.metric,
                        true,
                        d,
                        |i| scalar.read_f32(&raw_buf, i) as f64,
                        |i| query_f32[i] as f64,
                    )
                } else {
                    vector_distance(
                        vdef.metric,
                        false,
                        d,
                        |i| scalar.read_f64(&raw_buf, i),
                        |i| query_f64[i],
                    )
                }
            } else {
                let val = open.read_value_at(doc_id, &mut raw_buf)?;
                if track {
                    raw_bytes = raw_bytes.saturating_add(raw_buf.len() as u64);
                }
                let Value::Array(items) = val else {
                    return Err(Error::new(
                        coordinator_types::ErrorCode::IllegalTypeOfArgument,
                        "vector_similarity column requires Array values",
                    ));
                };
                if items.len() != dims {
                    return Err(Error::new(
                        coordinator_types::ErrorCode::IllegalTypeOfArgument,
                        format!(
                            "vector dimension mismatch: expected {dims}, got {}",
                            items.len()
                        ),
                    ));
                }
                elem_f64.clear();
                for item in items.iter() {
                    elem_f64.push(value_as_f64(item)?);
                }
                if use_f32 {
                    vector_distance(
                        vdef.metric,
                        true,
                        dims,
                        |i| (elem_f64[i] as f32) as f64,
                        |i| query_f32[i] as f64,
                    )
                } else {
                    vector_distance(vdef.metric, false, dims, |i| elem_f64[i], |i| query_f64[i])
                }
            };
            if dist.is_finite() {
                scored.push((doc_id, dist));
            }
            Ok(())
        };

        if let Some(bm) = allowed {
            for doc_id in bm.iter() {
                score_doc(doc_id)?;
            }
        } else {
            for doc_id in 0..self.meta.row_count {
                score_doc(doc_id)?;
            }
        }

        if let Some(m) = metrics {
            record_vector_strategy(m, "prefilter");
            m.add_search_candidates(scanned);
            m.add_search_rescored(scanned);
            m.add_rows_scanned(scanned);
            if raw_bytes > 0 {
                m.add_bytes_compressed(raw_bytes);
                m.add_bytes_uncompressed(raw_bytes);
            }
        }
        scored.sort_by(|a, b| {
            let ord = if descending {
                b.1.total_cmp(&a.1)
            } else {
                a.1.total_cmp(&b.1)
            };
            ord.then_with(|| a.0.cmp(&b.0))
        });
        scored.truncate(limit);
        Ok(scored)
    }

    /** Collect lightweight BM25 corpus statistics for `index_id` and `query` on this segment. */
    pub fn text_term_stats(
        &self,
        table: &TableDef,
        index_id: u128,
        query: &str,
    ) -> Result<Option<Bm25TermStats>> {
        if let Some(loaded) = self.load_text_index(index_id)? {
            return loaded.term_stats(query).map(Some);
        }
        let Some(table_col) = table.skipping_indexes().iter().find_map(|idx| {
            if idx.id == index_id
                && matches!(idx.kind, SkippingIndexKind::FullText(_))
                && let Some(&col) = idx.dependencies.first()
            {
                Some(col)
            } else {
                None
            }
        }) else {
            return Ok(None);
        };
        let Some(seg_col) = find_seg_col_for_table_col(&self.meta, table, table_col) else {
            return Ok(Some(Bm25TermStats::default()));
        };
        let open = self.open_column(seg_col)?;
        let mut scratch = Vec::new();
        let mut docs = Vec::with_capacity(self.live_rows() as usize);
        for d in 0..self.meta.row_count {
            if !self.tombstones.is_empty() && self.tombstones.contains(d) {
                continue;
            }
            if let Value::String(bytes) = open.read_value_at(d, &mut scratch)? {
                docs.push(String::from_utf8_lossy(&bytes).into_owned());
            }
        }
        crate::text::exact_term_stats_from_docs(&docs, query).map(Some)
    }

    /** Run disk-backed Tantivy BM25 search on this segment with optional inline filter bitmap and global IDF stats. */
    pub fn search_text(
        &self,
        table: &TableDef,
        index_id: u128,
        query: &str,
        limit: usize,
        allowed: Option<&RoaringBitmap>,
        global_stats: Option<&Bm25TermStats>,
    ) -> Result<Vec<(u32, f64)>> {
        if let Some(loaded) = self.load_text_index(index_id)? {
            return loaded.search(
                query,
                limit,
                self.tombstones.as_ref(),
                allowed,
                global_stats,
            );
        }
        let Some(table_col) = table.skipping_indexes().iter().find_map(|idx| {
            if idx.id == index_id
                && matches!(idx.kind, SkippingIndexKind::FullText(_))
                && let Some(&col) = idx.dependencies.first()
            {
                Some(col)
            } else {
                None
            }
        }) else {
            return Ok(Vec::new());
        };
        if limit == 0
            || query.trim().is_empty()
            || allowed.is_some_and(|bm| bm.is_empty())
            || global_stats.is_some_and(|stats| stats.total_docs == 0)
        {
            return Ok(Vec::new());
        }
        let Some(seg_col) = find_seg_col_for_table_col(&self.meta, table, table_col) else {
            return Ok(Vec::new());
        };
        let open = self.open_column(seg_col)?;
        let mut scratch = Vec::new();
        let mut docs = Vec::with_capacity(self.live_rows() as usize);
        for d in 0..self.meta.row_count {
            if !self.tombstones.is_empty() && self.tombstones.contains(d) {
                continue;
            }
            if let Value::String(bytes) = open.read_value_at(d, &mut scratch)? {
                docs.push((d, String::from_utf8_lossy(&bytes).into_owned()));
            }
        }
        crate::text::exact_search_in_ram(&docs, query, limit, allowed, global_stats)
    }

    /** Read requested logical `columns` of `doc_id` aligned to current `table` schema. */
    pub fn read_row(
        &self,
        table: &TableDef,
        doc_id: u32,
        columns: Option<&[usize]>,
        scratch: &mut Vec<u8>,
    ) -> Result<Row> {
        let mut row = vec![Value::Null; table.columns.len()];
        let iter_cols: Vec<usize> = match columns {
            Some(list) => list.to_vec(),
            None => (0..table.columns.len()).collect(),
        };
        for col_idx in iter_cols {
            let col_def = &table.columns[col_idx];
            if col_def.is_virtual_generated() {
                continue;
            }
            if let Some(seg_col) = self
                .meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name)
            {
                let open = self.open_column(seg_col)?;
                let val = open.read_value_at(doc_id, scratch)?;
                let seg_ty = &self.meta.columns[seg_col].data_type;
                row[col_idx] = if seg_ty == &col_def.data_type {
                    val
                } else {
                    Caster::new(seg_ty, &col_def.data_type, CastMode::Cast)?.cast(val)?
                };
            } else {
                row[col_idx] = col_def.data_type.default_value();
            }
        }
        Ok(row)
    }

    /**
     * Read a sorted ascending batch of `(doc_id, out_slot)` pairs for `columns` into `out`,
     * resolving each requested column once and using bulk `read_values_batch` I/O instead of
     * per-row `read_row` syscalls and allocations.
     */
    pub fn read_rows_into(
        &self,
        table: &TableDef,
        docs_and_slots: &[(u32, usize)],
        columns: &[usize],
        out: &mut [(coordinator_storage::RowAddress, Row)],
    ) -> Result<()> {
        if docs_and_slots.is_empty() || columns.is_empty() {
            return Ok(());
        }
        let sorted_docs: Vec<u32> = docs_and_slots.iter().map(|&(d, _)| d).collect();
        for &col_idx in columns {
            let col_def = &table.columns[col_idx];
            if col_def.is_virtual_generated() {
                continue;
            }
            if let Some(seg_col) = self
                .meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name)
            {
                let open = self.open_column(seg_col)?;
                let seg_ty = &self.meta.columns[seg_col].data_type;
                let mut k = 0usize;
                if seg_ty == &col_def.data_type {
                    open.read_values_batch(&sorted_docs, |val| {
                        let slot = docs_and_slots[k].1;
                        out[slot].1[col_idx] = val;
                        k += 1;
                        Ok(())
                    })?;
                } else {
                    let caster = Caster::new(seg_ty, &col_def.data_type, CastMode::Cast)?;
                    open.read_values_batch(&sorted_docs, |val| {
                        let slot = docs_and_slots[k].1;
                        out[slot].1[col_idx] = caster.cast(val)?;
                        k += 1;
                        Ok(())
                    })?;
                }
            } else {
                let default_val = col_def.data_type.default_value();
                for &(_, slot) in docs_and_slots {
                    out[slot].1[col_idx] = default_val.clone();
                }
            }
        }
        Ok(())
    }

    /**
     * Read a sorted ascending batch of `docs` directly into a columnar [`Block`] using
     * bulk per-column `read_values_batch` I/O (1–2 syscalls per column instead of per-row reads).
     */
    pub fn read_block(
        &self,
        table: &TableDef,
        schema: &Arc<BlockSchema>,
        docs: &[u32],
        requested_cols: Option<&[usize]>,
        include_row_locator: bool,
    ) -> Result<Block> {
        let total_width = table.columns.len() + usize::from(include_row_locator);
        let active_cols: Vec<usize> = match requested_cols {
            Some(list) => list.to_vec(),
            None => (0..table.columns.len())
                .filter(|&i| !table.columns[i].is_virtual_generated())
                .collect(),
        };
        let mut columns: Vec<Option<Column>> = (0..total_width).map(|_| None).collect();
        for &col_idx in &active_cols {
            let col_def = &table.columns[col_idx];
            if col_def.is_virtual_generated() {
                continue;
            }
            let mut buf = ColumnBuffer::new(&col_def.data_type);
            if let Some(seg_col) = self
                .meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name)
            {
                let open = self.open_column(seg_col)?;
                let seg_ty = &self.meta.columns[seg_col].data_type;
                if seg_ty == &col_def.data_type {
                    open.read_into_buffer(docs, &mut buf)?;
                } else {
                    let caster = Caster::new(seg_ty, &col_def.data_type, CastMode::Cast)?;
                    open.read_values_batch(docs, |val| buf.push(caster.cast(val)?))?;
                }
            } else {
                let default_val = col_def.data_type.default_value();
                for _ in 0..docs.len() {
                    buf.push(default_val.clone())?;
                }
            }
            columns[col_idx] = Some(Column::new(Arc::new(buf)));
        }
        if include_row_locator {
            let mut buf = ColumnBuffer::new(&DataType::UInt128);
            for &d in docs {
                let loc = RowLocator::new(self.meta.id, u64::from(d));
                buf.push(Value::from_u128(loc.to_u128()))?;
            }
            columns[table.columns.len()] = Some(Column::new(Arc::new(buf)));
        }
        Block::new(Arc::clone(schema), columns, docs.len())
    }

    /**
     * Append a sorted ascending batch of `docs` for each logical column in `columns` directly
     * into the corresponding `buffers` slot using coalesced bulk I/O.
     *
     * Used by two-phase locator fetches to read only the winning rows and requested payload
     * columns without constructing intermediate full-width rows.
     */
    pub fn read_columns_into_buffers(
        &self,
        table: &TableDef,
        docs: &[u32],
        columns: &[usize],
        buffers: &mut [ColumnBuffer],
    ) -> Result<()> {
        if docs.is_empty() || columns.is_empty() {
            return Ok(());
        }
        for (&col_idx, buf) in columns.iter().zip(buffers.iter_mut()) {
            let col_def = &table.columns[col_idx];
            if col_def.is_virtual_generated() {
                let default_val = col_def.data_type.default_value();
                for _ in 0..docs.len() {
                    buf.push(default_val.clone())?;
                }
                continue;
            }
            if let Some(seg_col) = self
                .meta
                .columns
                .iter()
                .position(|c| c.name == col_def.name)
            {
                let open = self.open_column(seg_col)?;
                let seg_ty = &self.meta.columns[seg_col].data_type;
                if seg_ty == &col_def.data_type {
                    open.read_into_buffer(docs, buf)?;
                } else {
                    let caster = Caster::new(seg_ty, &col_def.data_type, CastMode::Cast)?;
                    open.read_values_batch(docs, |val| buf.push(caster.cast(val)?))?;
                }
            } else {
                let default_val = col_def.data_type.default_value();
                for _ in 0..docs.len() {
                    buf.push(default_val.clone())?;
                }
            }
        }
        Ok(())
    }
}

struct SegmentFilterAdapter<'a> {
    seg: &'a Segment,
    table: &'a TableDef,
}

impl SegmentFilterSource for SegmentFilterAdapter<'_> {
    fn row_count(&self) -> u32 {
        self.seg.meta.row_count
    }

    fn column_meta(&self, table_col: usize) -> Option<(usize, &SegmentColumnMeta)> {
        let col_def = self.table.columns.get(table_col)?;
        let seg_col = self
            .seg
            .meta
            .columns
            .iter()
            .position(|c| c.name == col_def.name)?;
        let meta = &self.seg.meta.columns[seg_col];
        if meta.data_type != col_def.data_type {
            return None;
        }
        Some((seg_col, meta))
    }

    fn payload_index(&self, seg_col: usize) -> Result<Option<&ColumnPayloadIndex>> {
        self.seg.load_payload_index(seg_col)
    }

    fn open_column(&self, seg_col: usize) -> Result<&OpenColumnFile> {
        self.seg.open_column(seg_col)
    }
}

/**
 * Build and persist a complete immutable segment (columns + payload indexes + vector graphs +
 * disk-backed Tantivy BM25 indexes + `meta.bin`) into `seg_dir`.
 */
#[allow(clippy::too_many_arguments)]
pub fn build_segment(
    files: Arc<dyn FileStore>,
    seg_dir: String,
    seg_id: u64,
    level: u32,
    table: &TableDef,
    settings: Settings,
    rows: &[Row],
) -> Result<Arc<Segment>> {
    build_segment_with_skip_indexes(
        files,
        seg_dir,
        seg_id,
        level,
        table,
        settings,
        rows,
        &HashSet::new(),
    )
}

/**
 * Build and persist an immutable segment while omitting any skipping index whose ID is in
 * `skip_indexes` (used by `ALTER TABLE ... CLEAR INDEX` and targeted `REALIZE INDEX`).
 */
#[allow(clippy::too_many_arguments)]
pub fn build_segment_with_skip_indexes(
    files: Arc<dyn FileStore>,
    seg_dir: String,
    seg_id: u64,
    level: u32,
    table: &TableDef,
    settings: Settings,
    rows: &[Row],
    skip_indexes: &HashSet<u128>,
) -> Result<Arc<Segment>> {
    files.create_dir(&seg_dir)?;
    let row_count = u32::try_from(rows.len())
        .map_err(|_| Error::format("VectorStore segment exceeds u32::MAX rows"))?;

    // Identify vector-indexed columns and their fixed dimensions.
    let mut vec_dims_by_col: HashMap<usize, u32> = HashMap::new();
    for idx in table.skipping_indexes() {
        if let SkippingIndexKind::VectorSimilarity(vdef) = idx.kind
            && let Some(&col) = idx.dependencies.first()
        {
            vec_dims_by_col.insert(col, vdef.dimensions);
        }
    }

    // Stored table columns in declaration order.
    let stored_cols: Vec<usize> = (0..table.columns.len())
        .filter(|&i| !table.columns[i].is_virtual_generated())
        .collect();

    // Pack rows projected onto stored columns so `col_idx` aligns cleanly with `meta.columns`.
    let mut col_metas = Vec::with_capacity(stored_cols.len());
    let mut total_bytes = 0u64;
    let mut seg_rows_by_col: Vec<usize> = vec![usize::MAX; table.columns.len()];
    for (seg_col, &table_col) in stored_cols.iter().enumerate() {
        seg_rows_by_col[table_col] = seg_col;
        let col_def = &table.columns[table_col];
        let kind = choose_column_kind(&col_def.data_type, vec_dims_by_col.get(&table_col).copied());
        let bytes = write_projected_column(
            files.as_ref(),
            &seg_dir,
            seg_col,
            table_col,
            &col_def.data_type,
            &kind,
            rows,
            settings.sync_on_insert,
        )?;
        total_bytes += bytes;
        col_metas.push(SegmentColumnMeta {
            name: col_def.name.clone(),
            data_type: col_def.data_type.clone(),
            kind,
            bytes_on_disk: bytes,
        });
    }

    // Build automatic payload indexes for non-vector columns.
    let mut payload_index_cols = Vec::new();
    let mut built_payload_indexes: HashMap<usize, ColumnPayloadIndex> = HashMap::new();
    if settings.auto_payload_index && !rows.is_empty() {
        for (seg_col, &table_col) in stored_cols.iter().enumerate() {
            if vec_dims_by_col.contains_key(&table_col) {
                continue;
            }
            // Skip columns with full_text index (high-cardinality document bodies).
            let is_text_body = table.skipping_indexes().iter().any(|idx| {
                matches!(idx.kind, SkippingIndexKind::FullText(_))
                    && idx.dependencies.contains(&table_col)
            });
            if is_text_body {
                continue;
            }
            if let Some(pidx) =
                ColumnPayloadIndex::build(&table.columns[table_col].data_type, rows, table_col)
            {
                let bytes =
                    pidx.write_file(files.as_ref(), &seg_dir, seg_col, settings.sync_on_insert)?;
                total_bytes += bytes;
                payload_index_cols.push(seg_col);
                built_payload_indexes.insert(seg_col, pidx);
            }
        }
    }

    // Build vector similarity indexes.
    let mut vector_index_ids = Vec::new();
    let mut built_vectors: HashMap<u128, (Arc<QuantizedVectors>, Arc<VectorGraph>)> =
        HashMap::new();
    let mut text_index_ids = Vec::new();
    for idx in table.skipping_indexes() {
        if skip_indexes.contains(&idx.id) {
            continue;
        }
        match idx.kind {
            SkippingIndexKind::VectorSimilarity(vdef) => {
                let table_col = idx.dependencies[0];
                let (q, g) = build_vector_index(
                    files.as_ref(),
                    &seg_dir,
                    idx,
                    vdef,
                    table_col,
                    rows,
                    settings,
                    &mut total_bytes,
                )?;
                vector_index_ids.push(idx.id);
                built_vectors.insert(idx.id, (q, g));
            }
            SkippingIndexKind::FullText(tdef) => {
                let table_col = idx.dependencies[0];
                let tidx_dir = format!("{seg_dir}/tidx_{:032x}", idx.id);
                let bytes = SegmentTextIndex::build(
                    Arc::clone(&files),
                    tidx_dir,
                    tdef,
                    rows,
                    table_col,
                    settings.sync_on_insert,
                )?;
                total_bytes += bytes;
                text_index_ids.push(idx.id);
            }
            _ => {}
        }
    }

    let meta = SegmentMeta {
        id: seg_id,
        level,
        row_count,
        columns: col_metas,
        vector_index_ids,
        text_index_ids,
        payload_index_cols,
        total_bytes,
        schema_rev: table.storage.metadata_revision,
    };
    let meta_bytes = meta.encode()?;
    write_all_file(
        files.as_ref(),
        &format!("{seg_dir}/meta.bin"),
        &meta_bytes,
        settings.sync_on_insert,
    )?;
    if settings.sync_on_insert {
        files.sync_dir(&seg_dir)?;
    }

    let seg = Segment::open(files, seg_dir, table, 0, Arc::new(RoaringBitmap::new()))?;
    // Warm the lazy caches with the just-built compact indexes so immediate queries have 0 reload cost.
    for (id, (q, g)) in built_vectors {
        if let Some(slot) = seg.vector_indexes.get(&id) {
            let _ = slot.quantized.set(q);
            let _ = slot.graph.set(g);
        }
    }
    for (col, pidx) in built_payload_indexes {
        if let Some(cell) = seg.payload_indexes.get(&col) {
            let _ = cell.set(Arc::new(pidx));
        }
    }
    Ok(Arc::new(seg))
}

#[allow(clippy::too_many_arguments)]
fn build_vector_index(
    files: &dyn FileStore,
    seg_dir: &str,
    idx: &SkippingIndex,
    vdef: VectorIndexDef,
    table_col: usize,
    rows: &[Row],
    settings: Settings,
    total_bytes: &mut u64,
) -> Result<(Arc<QuantizedVectors>, Arc<VectorGraph>)> {
    let dims = vdef.dimensions as usize;
    let mut raw_f32 = Vec::with_capacity(rows.len() * dims);
    for row in rows {
        let Value::Array(items) = &row[table_col] else {
            return Err(Error::new(
                coordinator_types::ErrorCode::IllegalTypeOfArgument,
                format!("vector_similarity index {} requires Array values", idx.name),
            ));
        };
        if items.len() != dims {
            return Err(Error::new(
                coordinator_types::ErrorCode::IllegalTypeOfArgument,
                format!(
                    "vector_similarity index {} expected {dims} dimensions, got {}",
                    idx.name,
                    items.len()
                ),
            ));
        }
        for item in items.iter() {
            raw_f32.push(value_as_f64(item)? as f32);
        }
    }
    let quant = settings.quantization.resolve(vdef.quantization, dims);
    let quantized = QuantizedVectors::build_from_f32(vdef.metric, quant, dims, &raw_f32);
    drop(raw_f32);
    let m = (vdef.connectivity as usize).min(settings.graph_m).max(4);
    let ef_c = (vdef.expansion_add as usize).max(settings.graph_ef_construction);
    let qbytes = quantized.encode();
    write_all_file(
        files,
        &format!("{seg_dir}/vquant_{:032x}.bin", idx.id),
        &qbytes,
        settings.sync_on_insert,
    )?;
    let (graph, gbytes_len) = VectorGraph::build_and_write(
        files,
        &format!("{seg_dir}/vgraph_{:032x}.bin", idx.id),
        &quantized,
        m,
        ef_c,
        settings.sync_on_insert,
    )?;
    *total_bytes += qbytes.len() as u64 + gbytes_len;

    Ok((Arc::new(quantized), Arc::new(graph)))
}

#[allow(clippy::too_many_arguments)]
fn write_projected_column(
    files: &dyn FileStore,
    seg_dir: &str,
    seg_col: usize,
    table_col: usize,
    ty: &DataType,
    kind: &ColumnStorageKind,
    rows: &[Row],
    sync: bool,
) -> Result<u64> {
    if seg_col == table_col {
        return write_column_files(files, seg_dir, seg_col, ty, kind, rows, sync);
    }
    // Remap when virtual generated columns precede this stored column.
    let projected: Vec<Row> = rows.iter().map(|r| vec![r[table_col].clone()]).collect();
    // Write using index 0 in projected row while naming the output file `col_{seg_col}`.
    match kind {
        ColumnStorageKind::Fixed { width } => {
            let w = *width as usize;
            let mut buf = Vec::with_capacity(projected.len().saturating_mul(w));
            for r in &projected {
                coordinator_fileformat::value_codec::write_value(ty, &r[0], &mut buf)?;
            }
            write_all_file(files, &format!("{seg_dir}/col_{seg_col}.bin"), &buf, sync)?;
            Ok(buf.len() as u64)
        }
        ColumnStorageKind::FixedVector { scalar, dims } => {
            let mut buf = Vec::with_capacity(
                projected
                    .len()
                    .saturating_mul(*dims as usize * scalar.width()),
            );
            for r in &projected {
                scalar.write_value_slice(*dims as usize, &r[0], &mut buf)?;
            }
            write_all_file(files, &format!("{seg_dir}/col_{seg_col}.bin"), &buf, sync)?;
            Ok(buf.len() as u64)
        }
        ColumnStorageKind::PlainString => {
            let mut offsets = Vec::with_capacity((projected.len() + 1) * 8);
            let mut data = Vec::new();
            offsets.extend_from_slice(&0u64.to_le_bytes());
            for r in &projected {
                let Value::String(bytes) = &r[0] else {
                    return Err(Error::new(
                        coordinator_types::ErrorCode::IllegalTypeOfArgument,
                        "expected String value",
                    ));
                };
                data.extend_from_slice(bytes);
                offsets.extend_from_slice(&(data.len() as u64).to_le_bytes());
            }
            write_all_file(
                files,
                &format!("{seg_dir}/col_{seg_col}.off"),
                &offsets,
                sync,
            )?;
            write_all_file(files, &format!("{seg_dir}/col_{seg_col}.dat"), &data, sync)?;
            Ok((offsets.len() + data.len()) as u64)
        }
        ColumnStorageKind::VarCodec => {
            let mut offsets = Vec::with_capacity((projected.len() + 1) * 8);
            let mut data = Vec::new();
            offsets.extend_from_slice(&0u64.to_le_bytes());
            for r in &projected {
                coordinator_fileformat::value_codec::write_value(ty, &r[0], &mut data)?;
                offsets.extend_from_slice(&(data.len() as u64).to_le_bytes());
            }
            write_all_file(
                files,
                &format!("{seg_dir}/col_{seg_col}.off"),
                &offsets,
                sync,
            )?;
            write_all_file(files, &format!("{seg_dir}/col_{seg_col}.dat"), &data, sync)?;
            Ok((offsets.len() + data.len()) as u64)
        }
    }
}

fn try_reserve_budget(budget: &AtomicU64, amount: u64) -> bool {
    let mut cur = budget.load(Ordering::Relaxed);
    loop {
        if cur < amount {
            return false;
        }
        match budget.compare_exchange_weak(cur, cur - amount, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(next) => cur = next,
        }
    }
}

fn consume_budget(budget: &AtomicU64, amount: u64) {
    let mut cur = budget.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(amount);
        match budget.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return,
            Err(observed) => cur = observed,
        }
    }
}

/** Record vector search strategy with graph strategies (`"hnsw"`, `"acorn"`) taking precedence over `"prefilter"` on mixed-size segments. */
fn record_vector_strategy(m: &ScanMetrics, strategy: &str) {
    if strategy == "prefilter" {
        let mut guard = m.search_strategy.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            *guard = Some("prefilter".to_owned());
        }
    } else {
        m.set_search_strategy(strategy);
    }
}

fn find_seg_col_for_table_col(
    meta: &SegmentMeta,
    table: &TableDef,
    table_col: usize,
) -> Option<usize> {
    let col_def = table.columns.get(table_col)?;
    meta.columns.iter().position(|c| c.name == col_def.name)
}
