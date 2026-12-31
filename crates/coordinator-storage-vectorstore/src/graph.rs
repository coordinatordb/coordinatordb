/*!
 * Disk-backed zero-duplicate-vector HNSW graph (`VSG\x03`) with native inline filter-aware
 * ACORN 2-hop traversal and exact SIMD bitmap prefiltering.
 *
 * **Memory architecture:**
 * - Upper HNSW layers (`level >= 1`, ~6% of nodes, ~2–4 MB per 1M rows) live as flat CSR
 *   arrays in RAM for nanosecond coarse descent.
 * - Layer-0 adjacency lists (`100%` of nodes, ~130 MB per 1M rows at `M0 = 32`) stay
 *   **strictly on disk** in fixed-stride records `[deg: u32, neighbors: [u32; m0]]` inside
 *   `vgraph_<id>.bin` and are fetched on demand via [`StoreFile::read_exact_at`] (`pread`
 *   over OS page cache).
 * - Because a query visits only ~200–400 Layer-0 nodes out of 1,000,000, this cuts graph
 *   heap RSS by **~30×** and cold-start graph open time by **~20×** while allowing high
 *   degree (`M = 16, M0 = 32`) for `recall@k -> 1.0000`.
 */

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock};

use coordinator_files::{FileStore, StoreFile};
use coordinator_types::{Error, ErrorCode, Result};
use roaring::RoaringBitmap;

use crate::quantizer::{PreparedQuery, QuantizedVectors};

const GMAGIC: &[u8; 4] = b"VSG\x03";
const HEADER_LEN: usize = 25;
const MAX_M0: usize = 96;
/** Segments whose Layer-0 table fits within 4 MiB keep Layer 0 in flat RAM for zero-syscall concurrent QPS. */
const L0_RAM_THRESHOLD_BYTES: u64 = 4 << 20;
/** Process-wide warm Layer-0 promotion budget (strictly bounded and reclaimed on Drop). */
const WARM_L0_BUDGET_BYTES: u64 = 72 << 20;
/** Maximum single-segment Layer-0 size eligible for warm background promotion into flat RAM. */
pub(crate) const WARM_L0_MAX_SEG_BYTES: u64 = 20 << 20;
static WARM_L0_USED: AtomicU64 = AtomicU64::new(0);

/** Flat CSR representation of one sparse upper HNSW layer (zero per-node Vec allocations). */
#[derive(Debug)]
pub struct UpperLayerCsr {
    /** Sorted node IDs present on this layer. */
    pub nodes: Vec<u32>,
    /** CSR offsets (`len = nodes.len() + 1`). */
    pub offsets: Vec<u32>,
    /** Packed neighbor node IDs. */
    pub edges: Vec<u32>,
}

/** Hybrid HNSW graph: upper CSR layers in RAM; Layer 0 in flat RAM for small/medium segments (`<= 4 MiB`) and on disk via `pread` for large segments. */
pub struct VectorGraph {
    pub count: u32,
    pub m: u16,
    pub m0: u16,
    pub entry_point: u32,
    pub max_level: u8,
    /** Byte stride of one Layer-0 record: `(1 + m0) * 4` bytes. */
    l0_stride: usize,
    /** Optional flat in-RAM Layer-0 table (`count * (1 + m0)` u32s) for compact/prewarmed segments. */
    l0_ram: OnceLock<Vec<u32>>,
    /** Bytes claimed from `WARM_L0_USED` by this graph's warm L0 promotion (reclaimed on Drop). */
    l0_budget_claimed: AtomicU64,
    /** Opened immutable file handle for Layer-0 positioned reads (`pread`). */
    file: Arc<dyn StoreFile>,
    /** Sparse upper layers (`level = 1..=max_level`) stored as flat CSR in RAM. */
    pub upper_layers: Vec<UpperLayerCsr>,
}

impl Drop for VectorGraph {
    fn drop(&mut self) {
        let claimed = *self.l0_budget_claimed.get_mut();
        if claimed > 0 {
            WARM_L0_USED.fetch_sub(claimed, AtomicOrdering::Relaxed);
        }
    }
}

impl std::fmt::Debug for VectorGraph {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VectorGraph")
            .field("count", &self.count)
            .field("m", &self.m)
            .field("m0", &self.m0)
            .field("max_level", &self.max_level)
            .finish()
    }
}

#[derive(Debug, Clone, Copy)]
struct Scored {
    dist: f32,
    id: u32,
}

impl PartialEq for Scored {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.dist.to_bits() == other.dist.to_bits()
    }
}
impl Eq for Scored {}

/** Max-heap wrapper (worst/largest distance at top). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WorstFirst(Scored);

impl Ord for WorstFirst {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .dist
            .total_cmp(&other.0.dist)
            .then_with(|| self.0.id.cmp(&other.0.id))
    }
}
impl PartialOrd for WorstFirst {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/** Min-heap wrapper (closest/smallest distance at top). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BestFirst(Scored);

impl Ord for BestFirst {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .0
            .dist
            .total_cmp(&self.0.dist)
            .then_with(|| other.0.id.cmp(&self.0.id))
    }
}
impl PartialOrd for BestFirst {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

const EMPTY_SLOT: u32 = u32::MAX;
const INIT_VISITED_CAP: usize = 2048;
/** Segments with `count <= 65_536` use a flat L1-resident bitset (<= 8 KiB) for O(1) visited checks. */
const BITSET_MAX_NODES: u32 = 65_536;

/**
 * Zero-allocation per-thread search scratchpad:
 * - For segments `<= 65_536` rows: uses a flat L1-resident `Vec<u64>` bitset (`<= 8 KiB`),
 *   giving 1-cycle branchless visited checks with zero hashing, probing, or rehashing.
 * - For larger segments: uses a compact open-addressed hash set so RAM stays O(visited).
 */
struct SearchScratch {
    bitset: Vec<u64>,
    use_bitset: bool,
    visited_slots: Vec<u32>,
    visited_touched: Vec<u32>,
    visited_len: usize,
    candidates: BinaryHeap<BestFirst>,
    results: BinaryHeap<WorstFirst>,
}

impl SearchScratch {
    fn new() -> Self {
        Self {
            bitset: Vec::new(),
            use_bitset: false,
            visited_slots: vec![EMPTY_SLOT; INIT_VISITED_CAP],
            visited_touched: Vec::with_capacity(512),
            visited_len: 0,
            candidates: BinaryHeap::with_capacity(256),
            results: BinaryHeap::with_capacity(256),
        }
    }

    #[inline]
    fn reset(&mut self, node_count: u32) {
        if node_count <= BITSET_MAX_NODES {
            self.use_bitset = true;
            let words = (node_count as usize).div_ceil(64);
            if self.bitset.len() < words {
                self.bitset.resize(words, 0);
            }
            self.bitset[..words].fill(0);
        } else {
            self.use_bitset = false;
            if self.visited_slots.len() > 32_768 {
                self.visited_slots = vec![EMPTY_SLOT; INIT_VISITED_CAP];
                self.visited_touched.clear();
            } else if self.visited_touched.len() * 4 <= self.visited_slots.len() {
                for &pos in &self.visited_touched {
                    self.visited_slots[pos as usize] = EMPTY_SLOT;
                }
                self.visited_touched.clear();
            } else {
                self.visited_slots.fill(EMPTY_SLOT);
                self.visited_touched.clear();
            }
            self.visited_len = 0;
        }
        self.candidates.clear();
        self.results.clear();
    }

    fn visited_count(&self, node_count: u32) -> u64 {
        if self.use_bitset {
            let words = (node_count as usize).div_ceil(64);
            self.bitset[..words]
                .iter()
                .map(|w| u64::from(w.count_ones()))
                .sum()
        } else {
            self.visited_len as u64
        }
    }

    #[cold]
    fn grow_visited(&mut self) {
        let new_cap = (self.visited_slots.len() * 2).max(INIT_VISITED_CAP);
        let mask = new_cap - 1;
        let mut new_slots = vec![EMPTY_SLOT; new_cap];
        self.visited_touched.clear();
        for &id in &self.visited_slots {
            if id != EMPTY_SLOT {
                let mut pos = (hash_u32(id) as usize) & mask;
                while new_slots[pos] != EMPTY_SLOT {
                    pos = (pos + 1) & mask;
                }
                new_slots[pos] = id;
                self.visited_touched.push(pos as u32);
            }
        }
        self.visited_slots = new_slots;
    }

    #[inline]
    fn mark_visited(&mut self, id: u32) -> bool {
        if self.use_bitset {
            let word = (id as usize) >> 6;
            let mask = 1u64 << (id & 63);
            let slot = &mut self.bitset[word];
            if (*slot & mask) != 0 {
                return false;
            }
            *slot |= mask;
            return true;
        }
        if (self.visited_len + 1) * 2 >= self.visited_slots.len() {
            self.grow_visited();
        }
        let mask = self.visited_slots.len() - 1;
        let mut pos = (hash_u32(id) as usize) & mask;
        loop {
            let slot = self.visited_slots[pos];
            if slot == id {
                return false;
            }
            if slot == EMPTY_SLOT {
                self.visited_slots[pos] = id;
                self.visited_touched.push(pos as u32);
                self.visited_len += 1;
                return true;
            }
            pos = (pos + 1) & mask;
        }
    }
}

#[inline]
fn hash_u32(mut x: u32) -> u32 {
    x ^= x >> 16;
    x = x.wrapping_mul(0x7feb_352d);
    x ^= x >> 15;
    x = x.wrapping_mul(0x846c_a68b);
    x ^ (x >> 16)
}

thread_local! {
    static SCRATCH: RefCell<SearchScratch> = RefCell::new(SearchScratch::new());
}

impl VectorGraph {
    /** Approximate heap bytes owned by this graph (upper CSR layers + optional cached Layer 0). */
    #[allow(dead_code)]
    pub fn memory_bytes(&self) -> u64 {
        let mut bytes = self.l0_ram.get().map_or(0, |v| v.len() * 4);
        for layer in &self.upper_layers {
            bytes += (layer.nodes.len() + layer.offsets.len() + layer.edges.len()) * 4;
        }
        bytes as u64
    }

    /** Byte size of this graph's Layer-0 adjacency table on disk. */
    pub fn l0_bytes(&self) -> u64 {
        u64::from(self.count) * (self.l0_stride as u64)
    }

    /** Whether Layer-0 adjacency lists are already resident in RAM. */
    pub fn has_l0_ram(&self) -> bool {
        self.l0_ram.get().is_some()
    }

    /** Promote Layer-0 adjacency lists from disk into flat RAM once (used by bounded startup prewarm). */
    pub fn prewarm_l0_ram(&self) -> Result<bool> {
        if self.l0_ram.get().is_some() || self.count == 0 {
            return Ok(false);
        }
        let l0_bytes = self.l0_bytes();
        let total_u32 = (self.count as usize) * (1 + self.m0 as usize);
        let mut ram = vec![0u32; total_u32];
        #[cfg(target_endian = "little")]
        {
            // SAFETY: `ram` has `total_u32 * 4 == l0_bytes` initialized bytes and `u32` has no invalid bit patterns.
            let byte_slice = unsafe {
                std::slice::from_raw_parts_mut(ram.as_mut_ptr().cast::<u8>(), l0_bytes as usize)
            };
            self.file.read_exact_at(byte_slice, HEADER_LEN as u64)?;
        }
        #[cfg(not(target_endian = "little"))]
        {
            let mut raw = vec![0u8; l0_bytes as usize];
            self.file.read_exact_at(&mut raw, HEADER_LEN as u64)?;
            for (dst, c) in ram.iter_mut().zip(raw.as_chunks::<4>().0) {
                *dst = u32::from_le_bytes(*c);
            }
        }
        Ok(self.l0_ram.set(ram).is_ok())
    }

    /**
     * Promote Layer-0 adjacency lists from disk into flat RAM on warm queries under a strict
     * process-wide `WARM_L0_BUDGET_BYTES` cap. Reclaimed automatically on [`Drop`].
     */
    pub fn try_promote_l0_ram_warm(&self) -> Result<bool> {
        if self.l0_ram.get().is_some() || self.count == 0 {
            return Ok(false);
        }
        let l0_bytes = self.l0_bytes();
        if l0_bytes == 0 || l0_bytes > WARM_L0_MAX_SEG_BYTES {
            return Ok(false);
        }
        let mut cur = WARM_L0_USED.load(AtomicOrdering::Relaxed);
        loop {
            if cur.saturating_add(l0_bytes) > WARM_L0_BUDGET_BYTES {
                return Ok(false);
            }
            match WARM_L0_USED.compare_exchange_weak(
                cur,
                cur + l0_bytes,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        match self.prewarm_l0_ram() {
            Ok(true) => {
                self.l0_budget_claimed
                    .store(l0_bytes, AtomicOrdering::Release);
                Ok(true)
            }
            Ok(false) => {
                WARM_L0_USED.fetch_sub(l0_bytes, AtomicOrdering::Relaxed);
                Ok(false)
            }
            Err(e) => {
                WARM_L0_USED.fetch_sub(l0_bytes, AtomicOrdering::Relaxed);
                Err(e)
            }
        }
    }

    /**
     * Build a compact HNSW graph in parallel over `vectors`, persist Layer 0 as fixed-stride
     * disk records + upper CSR layers into `path`, and return an opened [`VectorGraph`] handle
     * with Layer 0 immediately released from heap RAM.
     */
    pub fn build_and_write(
        files: &dyn FileStore,
        path: &str,
        vectors: &QuantizedVectors,
        m: usize,
        ef_construction: usize,
        sync: bool,
    ) -> Result<(Self, u64)> {
        let n = vectors.count;
        let m = m.clamp(4, 48);
        let m0 = (m * 2).min(MAX_M0);
        let l0_stride = (1 + m0) * 4;

        let (entry_point_val, max_level_val, l0_lists, upper_layers) = if n == 0 {
            (0u32, 0u8, Vec::new(), Vec::new())
        } else {
            let ml = 1.0 / (m as f64).ln();
            let mut levels = vec![0u8; n];
            let mut max_level_all = 0u8;
            for (i, lvl) in levels.iter_mut().enumerate() {
                let u = splitmix_uniform(i as u64 + 0x9E37_79B9_7F4A_7C15);
                let l = ((-u.ln()) * ml).floor() as usize;
                let clamped = l.min(12) as u8;
                *lvl = clamped;
                if clamped > max_level_all {
                    max_level_all = clamped;
                }
            }

            let l0: Vec<Mutex<Vec<u32>>> = (0..n).map(|_| Mutex::new(Vec::new())).collect();
            let upper_count = max_level_all as usize;
            let upper: Vec<Vec<Option<Mutex<Vec<u32>>>>> = (0..upper_count)
                .map(|lvl_idx| {
                    let req = (lvl_idx + 1) as u8;
                    (0..n)
                        .map(|i| {
                            if levels[i] >= req {
                                Some(Mutex::new(Vec::new()))
                            } else {
                                None
                            }
                        })
                        .collect()
                })
                .collect();

            // Deterministic Fisher-Yates insertion order so clustered vectors (RAG chunks,
            // time-ordered streams, `clustered_candidates`) populate all clusters uniformly
            // across upper layers and avoid parallel mutex hotspots.
            let mut order: Vec<u32> = (0..n as u32).collect();
            let mut rng = 0x517c_c1b7_2722_0a95u64;
            for i in (1..n).rev() {
                rng = rng
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                let j = ((rng >> 33) as usize) % (i + 1);
                order.swap(i, j);
            }

            let first_id = order[0];
            // Pack `(max_level: u32, entry_point: u32)` in one `AtomicU64` so concurrent
            // parallel inserts never observe or write a mismatched `(entry_point, max_level)`.
            let entry_state = AtomicU64::new(pack_entry_state(
                levels[first_id as usize] as usize,
                first_id,
            ));
            let next_pos = AtomicUsize::new(1);

            let workers = std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(4)
                .min(8)
                .min(n.max(1));

            let seed_end = n.min(256);
            for &id in &order[1..seed_end] {
                insert_node(
                    id,
                    levels[id as usize] as usize,
                    vectors,
                    &l0,
                    &upper,
                    &entry_state,
                    m,
                    m0,
                    ef_construction,
                );
            }
            next_pos.store(seed_end, AtomicOrdering::Relaxed);

            if seed_end < n {
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        let order_ref = &order;
                        scope.spawn(|| {
                            loop {
                                let start = next_pos.fetch_add(64, AtomicOrdering::Relaxed);
                                if start >= n {
                                    break;
                                }
                                let end = (start + 64).min(n);
                                for &id in &order_ref[start..end] {
                                    insert_node(
                                        id,
                                        levels[id as usize] as usize,
                                        vectors,
                                        &l0,
                                        &upper,
                                        &entry_state,
                                        m,
                                        m0,
                                        ef_construction,
                                    );
                                }
                            }
                        });
                    }
                });
            }

            let mut upper_layers = Vec::with_capacity(upper.len());
            for layer in upper {
                let mut nodes = Vec::new();
                let mut offsets = vec![0u32];
                let mut edges = Vec::new();
                for (i, slot) in layer.into_iter().enumerate() {
                    if let Some(mtx) = slot {
                        let e = mtx
                            .into_inner()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        nodes.push(i as u32);
                        edges.extend_from_slice(&e);
                        offsets.push(edges.len() as u32);
                    }
                }
                upper_layers.push(UpperLayerCsr {
                    nodes,
                    offsets,
                    edges,
                });
            }

            let (final_level, final_ep) =
                unpack_entry_state(entry_state.load(AtomicOrdering::Relaxed));
            (final_ep, final_level as u8, l0, upper_layers)
        };

        // Stream fixed-stride Layer 0 directly to disk in 1 MiB chunks (low peak write RAM).
        let upper_offset = (HEADER_LEN as u64) + (n as u64) * (l0_stride as u64);
        let mut header = [0u8; HEADER_LEN];
        header[0..4].copy_from_slice(GMAGIC);
        header[4..8].copy_from_slice(&(n as u32).to_le_bytes());
        header[8..10].copy_from_slice(&(m as u16).to_le_bytes());
        header[10..12].copy_from_slice(&(m0 as u16).to_le_bytes());
        header[12..16].copy_from_slice(&entry_point_val.to_le_bytes());
        header[16] = max_level_val;
        header[17..25].copy_from_slice(&upper_offset.to_le_bytes());

        let file_w = files.create(path)?;
        file_w.write_all_at(&header, 0)?;

        let l0_bytes = (n as u64) * (l0_stride as u64);
        let mut l0_ram = if l0_bytes <= L0_RAM_THRESHOLD_BYTES {
            Some(Vec::with_capacity(n * (1 + m0)))
        } else {
            None
        };
        let mut chunk_buf = Vec::with_capacity(1 << 20);
        let mut write_off = HEADER_LEN as u64;
        for mtx in l0_lists {
            let edges = mtx
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let deg = edges.len().min(m0) as u32;
            if let Some(ref mut ram) = l0_ram {
                ram.push(deg);
                ram.extend_from_slice(&edges[..deg as usize]);
                if (deg as usize) < m0 {
                    ram.resize(ram.len() + (m0 - deg as usize), 0);
                }
            }
            chunk_buf.extend_from_slice(&deg.to_le_bytes());
            write_u32_slice(&edges[..deg as usize], &mut chunk_buf);
            let pad = (m0 - deg as usize) * 4;
            if pad > 0 {
                chunk_buf.resize(chunk_buf.len() + pad, 0);
            }
            if chunk_buf.len() >= (1 << 20) {
                file_w.write_all_at(&chunk_buf, write_off)?;
                write_off += chunk_buf.len() as u64;
                chunk_buf.clear();
            }
        }
        if !chunk_buf.is_empty() {
            file_w.write_all_at(&chunk_buf, write_off)?;
            write_off += chunk_buf.len() as u64;
            chunk_buf.clear();
        }
        debug_assert_eq!(write_off, upper_offset);

        // Encode upper CSR layers + CRC32C trailer.
        let mut upper_buf = Vec::new();
        upper_buf.extend_from_slice(&(upper_layers.len() as u32).to_le_bytes());
        for layer in &upper_layers {
            upper_buf.extend_from_slice(&(layer.nodes.len() as u32).to_le_bytes());
            upper_buf.extend_from_slice(&(layer.edges.len() as u32).to_le_bytes());
            write_u32_slice(&layer.nodes, &mut upper_buf);
            write_u32_slice(&layer.offsets, &mut upper_buf);
            write_u32_slice(&layer.edges, &mut upper_buf);
        }
        let mut crc = crc32c::crc32c(&header);
        crc = crc32c::crc32c_append(crc, &upper_buf);
        upper_buf.extend_from_slice(&crc.to_le_bytes());
        file_w.write_all_at(&upper_buf, upper_offset)?;
        let total_bytes = upper_offset + upper_buf.len() as u64;
        if sync {
            file_w.sync()?;
        }
        drop(file_w);

        let file = files.open_read(path)?;
        let l0_cell = OnceLock::new();
        if let Some(ram) = l0_ram {
            let _ = l0_cell.set(ram);
        }
        Ok((
            Self {
                count: n as u32,
                m: m as u16,
                m0: m0 as u16,
                entry_point: entry_point_val,
                max_level: max_level_val,
                l0_stride,
                l0_ram: l0_cell,
                l0_budget_claimed: AtomicU64::new(0),
                file,
                upper_layers,
            },
            total_bytes,
        ))
    }

    /**
     * Open a disk-backed graph instantly: reads ONLY the 25-byte header + tiny upper CSR layers
     * (~2–4 MB per 1M rows), leaving Layer 0 strictly on disk!
     */
    pub fn open(files: &dyn FileStore, path: &str) -> Result<Self> {
        let file = files.open_read(path)?;
        let file_len = file.len()?;
        if file_len < (HEADER_LEN + 8) as u64 {
            return Err(Error::format("truncated VectorStore graph file"));
        }
        let mut header = [0u8; HEADER_LEN];
        file.read_exact_at(&mut header, 0)?;
        if &header[0..4] != GMAGIC {
            return Err(Error::format("invalid VectorStore graph magic"));
        }
        let count = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
        let m = u16::from_le_bytes([header[8], header[9]]);
        let m0 = u16::from_le_bytes([header[10], header[11]]);
        let entry_point = u32::from_le_bytes([header[12], header[13], header[14], header[15]]);
        let max_level = header[16];
        let upper_offset = u64::from_le_bytes([
            header[17], header[18], header[19], header[20], header[21], header[22], header[23],
            header[24],
        ]);
        let l0_stride = (1 + m0 as usize) * 4;
        let l0_bytes = u64::from(count) * (l0_stride as u64);
        let expected_l0_end = (HEADER_LEN as u64)
            .checked_add(l0_bytes)
            .ok_or_else(|| Error::format("VectorStore graph Layer-0 byte size overflow"))?;
        if (m0 as usize) > MAX_M0
            || upper_offset < expected_l0_end
            || upper_offset > file_len
            || file_len - upper_offset < 8
        {
            return Err(Error::format("corrupt VectorStore graph header"));
        }
        let upper_len_bytes = (file_len - upper_offset) as usize;
        let mut upper_buf = vec![0u8; upper_len_bytes];
        file.read_exact_at(&mut upper_buf, upper_offset)?;
        let payload = &upper_buf[..upper_len_bytes - 4];
        let want_crc_bytes: [u8; 4] = upper_buf[upper_len_bytes - 4..]
            .try_into()
            .map_err(|_| Error::format("truncated VectorStore graph trailer"))?;
        let want_crc = u32::from_le_bytes(want_crc_bytes);
        let got_crc = crc32c::crc32c_append(crc32c::crc32c(&header), payload);
        if got_crc != want_crc {
            return Err(Error::new(
                ErrorCode::ChecksumDoesntMatch,
                "VectorStore graph header/upper-layer checksum mismatch",
            ));
        }
        let mut pos = 0usize;
        let upper_count = read_u32(payload, &mut pos)? as usize;
        // Each upper layer encodes at least 12 bytes (n, e, and 1 offset entry).
        if upper_count > payload.len().saturating_sub(pos) / 12 {
            return Err(Error::format("corrupt VectorStore graph upper-layer count"));
        }
        let mut upper_layers = Vec::with_capacity(upper_count.min(64));
        for _ in 0..upper_count {
            let n = read_u32(payload, &mut pos)? as usize;
            let e = read_u32(payload, &mut pos)? as usize;
            let nodes = read_u32_vec(payload, &mut pos, n)?;
            let offsets_len = n.checked_add(1).ok_or_else(|| {
                Error::format("VectorStore graph upper-layer offset count overflow")
            })?;
            let offsets = read_u32_vec(payload, &mut pos, offsets_len)?;
            let edges = read_u32_vec(payload, &mut pos, e)?;
            upper_layers.push(UpperLayerCsr {
                nodes,
                offsets,
                edges,
            });
        }
        let l0_ram = if l0_bytes > 0 && l0_bytes <= L0_RAM_THRESHOLD_BYTES {
            let total_u32 = (count as usize) * (1 + m0 as usize);
            let mut ram = vec![0u32; total_u32];
            #[cfg(target_endian = "little")]
            {
                // SAFETY: `ram` has `total_u32 * 4 == l0_bytes` initialized bytes and `u32` has no invalid bit patterns.
                let byte_slice = unsafe {
                    std::slice::from_raw_parts_mut(ram.as_mut_ptr().cast::<u8>(), l0_bytes as usize)
                };
                file.read_exact_at(byte_slice, HEADER_LEN as u64)?;
            }
            #[cfg(not(target_endian = "little"))]
            {
                let mut raw = vec![0u8; l0_bytes as usize];
                file.read_exact_at(&mut raw, HEADER_LEN as u64)?;
                for (dst, c) in ram.iter_mut().zip(raw.as_chunks::<4>().0) {
                    *dst = u32::from_le_bytes(*c);
                }
            }
            Some(ram)
        } else {
            None
        };
        let l0_cell = OnceLock::new();
        if let Some(ram) = l0_ram {
            let _ = l0_cell.set(ram);
        }
        Ok(Self {
            count,
            m,
            m0,
            entry_point,
            max_level,
            l0_stride,
            l0_ram: l0_cell,
            l0_budget_claimed: AtomicU64::new(0),
            file,
            upper_layers,
        })
    }

    /** Return Layer-0 neighbors of `node` directly from flat RAM (zero-copy) or disk via `buf`. */
    #[inline]
    fn l0_neighbors<'a>(&'a self, node: u32, buf: &'a mut [u32; MAX_M0 + 1]) -> &'a [u32] {
        if node >= self.count {
            return &[];
        }
        if let Some(ram) = self.l0_ram.get() {
            let row_u32 = 1 + (self.m0 as usize);
            let base = (node as usize) * row_u32;
            let deg = (ram[base] as usize).min(self.m0 as usize);
            return &ram[base + 1..base + 1 + deg];
        }
        let stride = self.l0_stride;
        let off = (HEADER_LEN as u64) + u64::from(node) * (stride as u64);
        #[cfg(target_endian = "little")]
        {
            // SAFETY: `stride == (1 + m0) * 4 <= (MAX_M0 + 1) * 4 == size_of_val(buf)` and `u32` accepts any bit pattern.
            let byte_slice =
                unsafe { std::slice::from_raw_parts_mut(buf.as_mut_ptr().cast::<u8>(), stride) };
            if self.file.read_exact_at(byte_slice, off).is_err() {
                return &[];
            }
            let deg = (buf[0] as usize).min(self.m0 as usize);
            &buf[1..=deg]
        }
        #[cfg(not(target_endian = "little"))]
        {
            let mut raw = [0u8; (MAX_M0 + 1) * 4];
            if self.file.read_exact_at(&mut raw[..stride], off).is_err() {
                return &[];
            }
            let deg = (u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize)
                .min(self.m0 as usize);
            buf[0] = deg as u32;
            for i in 0..deg {
                let off = (i + 1) * 4;
                buf[i + 1] =
                    u32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]]);
            }
            &buf[1..=deg]
        }
    }

    /** Neighbors of `node` on upper layer `level >= 1` (in RAM). */
    #[inline]
    fn upper_neighbors(&self, level: usize, node: u32) -> &[u32] {
        let layer = &self.upper_layers[level - 1];
        match layer.nodes.binary_search(&node) {
            Ok(pos) => {
                let start = layer.offsets[pos] as usize;
                let end = layer.offsets[pos + 1] as usize;
                &layer.edges[start..end]
            }
            Err(_) => &[],
        }
    }

    /**
     * Search top-`limit` candidates in this segment using `vectors` and optional `allowed`
     * live+filtered bitmap.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn search(
        &self,
        vectors: &QuantizedVectors,
        query: &PreparedQuery,
        limit: usize,
        ef_search: usize,
        tombstones: &RoaringBitmap,
        allowed: Option<&RoaringBitmap>,
        prefilter_threshold: u64,
        visited_out: Option<&mut u64>,
    ) -> Vec<(u32, f32)> {
        if self.count == 0 || limit == 0 {
            if let Some(v) = visited_out {
                *v = 0;
            }
            return Vec::new();
        }
        if let Some(bm) = allowed {
            if bm.is_empty() {
                if let Some(v) = visited_out {
                    *v = 0;
                }
                return Vec::new();
            }
            if bm.len() <= prefilter_threshold {
                if let Some(v) = visited_out {
                    *v = bm.len();
                }
                return exact_bitmap_search(vectors, query, bm, limit);
            }
        }
        if u64::from(self.count) <= prefilter_threshold && allowed.is_none() {
            if let Some(v) = visited_out {
                *v = u64::from(self.count).saturating_sub(tombstones.len());
            }
            return exact_all_search(vectors, query, self.count, tombstones, limit);
        }

        let ef = ef_search.max(limit);
        // Step 1: greedy descent on in-RAM upper layers.
        let mut curr = self.entry_point;
        let mut curr_dist = vectors.approx_order_distance(query, curr as usize);
        for level in (1..=self.max_level as usize).rev() {
            loop {
                let mut improved = false;
                for &nb in self.upper_neighbors(level, curr) {
                    let d = vectors.approx_order_distance(query, nb as usize);
                    if d < curr_dist {
                        curr_dist = d;
                        curr = nb;
                        improved = true;
                    }
                }
                if !improved {
                    break;
                }
            }
        }

        // Step 2: Layer-0 beam search reading adjacency lists from flat RAM or disk `pread`.
        SCRATCH.with(|cell| {
            let mut s = cell.borrow_mut();
            s.reset(self.count);
            s.mark_visited(curr);
            s.candidates.push(BestFirst(Scored {
                dist: curr_dist,
                id: curr,
            }));

            let is_valid = |id: u32| -> bool {
                if let Some(bm) = allowed {
                    bm.contains(id)
                } else {
                    !tombstones.contains(id)
                }
            };

            if is_valid(curr) {
                s.results.push(WorstFirst(Scored {
                    dist: curr_dist,
                    id: curr,
                }));
            }

            let mut nb_buf = [0u32; MAX_M0 + 1];
            let mut nb2_buf = [0u32; MAX_M0 + 1];

            if allowed.is_none() && tombstones.is_empty() {
                while let Some(BestFirst(cur)) = s.candidates.pop() {
                    if s.results.len() >= ef
                        && let Some(WorstFirst(worst)) = s.results.peek()
                        && cur.dist > worst.dist
                    {
                        break;
                    }
                    let neighbors = self.l0_neighbors(cur.id, &mut nb_buf);
                    for &nb in neighbors {
                        if !s.mark_visited(nb) {
                            continue;
                        }
                        let d = vectors.approx_order_distance(query, nb as usize);
                        let accept = s.results.len() < ef
                            || s.results
                                .peek()
                                .is_none_or(|WorstFirst(worst)| d < worst.dist);
                        if accept {
                            let item = Scored { dist: d, id: nb };
                            s.candidates.push(BestFirst(item));
                            s.results.push(WorstFirst(item));
                            if s.results.len() > ef {
                                s.results.pop();
                            }
                        }
                    }
                }
            } else {
                let selectivity = if let Some(bm) = allowed {
                    (bm.len() as f64 / self.count as f64).max(1e-4)
                } else {
                    1.0 - (tombstones.len() as f64 / self.count as f64)
                };
                // Multi-entry filtered HNSW seeding: when the filter excludes the entry point or
                // is correlated with vector clusters (e.g. an entire cluster is filtered out),
                // sample up to 32 strided valid IDs from `bm` (~2 us) and seed the closest valid
                // nodes so Layer-0 search immediately teleports into the closest valid cluster!
                if let Some(bm) = allowed
                    && (!is_valid(curr) || selectivity < 0.60)
                {
                    let bm_len = bm.len();
                    let broad_valid = is_valid(curr) && selectivity >= 0.35;
                    let sample_count = bm_len.min(if broad_valid { 16 } else { 32 });
                    let seed_cap = if broad_valid { 2 } else { 6 };
                    let stride = (bm_len / sample_count.max(1)).max(1);
                    let mut seeds_buf: [(f32, u32); 6] = [(f32::INFINITY, u32::MAX); 6];
                    let seeds = &mut seeds_buf[..seed_cap];
                    for i in 0..sample_count {
                        let rank = (i * stride).min(bm_len - 1) as u32;
                        let Some(seed_id) = bm.select(rank) else {
                            continue;
                        };
                        if seed_id >= self.count {
                            continue;
                        }
                        let d = vectors.approx_order_distance(query, seed_id as usize);
                        // Insert into tiny sorted top-`seed_cap` seed array.
                        if d < seeds[seeds.len() - 1].0 {
                            let mut pos = seeds.len() - 1;
                            seeds[pos] = (d, seed_id);
                            while pos > 0 && seeds[pos].0 < seeds[pos - 1].0 {
                                seeds.swap(pos, pos - 1);
                                pos -= 1;
                            }
                        }
                    }
                    for &(d, seed_id) in seeds.iter() {
                        if seed_id == u32::MAX || !s.mark_visited(seed_id) {
                            continue;
                        }
                        let item = Scored {
                            dist: d,
                            id: seed_id,
                        };
                        s.candidates.push(BestFirst(item));
                        s.results.push(WorstFirst(item));
                        if s.results.len() > ef {
                            s.results.pop();
                        }
                    }
                }
                let high_sel = selectivity >= 0.40;
                let in_ram_l0 = self.l0_ram.get().is_some();
                let target_ef = if allowed.is_some() && !high_sel && !in_ram_l0 {
                    limit.saturating_mul(2).clamp(limit.saturating_add(16), ef)
                } else {
                    ef
                };
                let max_expansions = if high_sel || in_ram_l0 {
                    (target_ef * 4).clamp(target_ef * 3, 4_096)
                } else {
                    ((target_ef as f64 / selectivity.sqrt()).ceil() as usize)
                        .clamp(target_ef * 2, 4_096)
                };
                let max_two_hop = if in_ram_l0 { 256usize } else { 64usize };
                let two_hop_fanout = if in_ram_l0 { 6usize } else { 4usize };
                let mut two_hop_reads = 0usize;
                let mut expansions = 0usize;

                while let Some(BestFirst(cur)) = s.candidates.pop() {
                    if s.results.len() >= target_ef
                        && let Some(WorstFirst(worst)) = s.results.peek()
                        && cur.dist > worst.dist
                    {
                        break;
                    }
                    expansions += 1;
                    if expansions > max_expansions && s.results.len() >= limit {
                        break;
                    }
                    let neighbors = self.l0_neighbors(cur.id, &mut nb_buf);
                    let mut valid_hits = 0usize;
                    let worst_dist = if s.results.len() >= target_ef {
                        s.results
                            .peek()
                            .map_or(f32::INFINITY, |WorstFirst(w)| w.dist)
                    } else {
                        f32::INFINITY
                    };
                    for &nb in neighbors {
                        if !s.mark_visited(nb) {
                            continue;
                        }
                        let ok = is_valid(nb);
                        if high_sel && !ok && s.results.len() >= target_ef {
                            continue;
                        }
                        let d = vectors.approx_order_distance(query, nb as usize);
                        let cur_worst = if s.results.len() >= target_ef {
                            s.results.peek().map_or(worst_dist, |WorstFirst(w)| w.dist)
                        } else {
                            f32::INFINITY
                        };
                        if ok {
                            valid_hits += 1;
                            if d < cur_worst || s.results.len() < target_ef {
                                let item = Scored { dist: d, id: nb };
                                s.candidates.push(BestFirst(item));
                                s.results.push(WorstFirst(item));
                                if s.results.len() > target_ef {
                                    s.results.pop();
                                }
                            }
                        } else if s.results.len() < target_ef || d < cur_worst {
                            s.candidates.push(BestFirst(Scored { dist: d, id: nb }));
                        }
                    }
                    let need_two_hop = valid_hits == 0
                        && s.results.len() < target_ef
                        && two_hop_reads < max_two_hop;
                    if need_two_hop {
                        let fanout = neighbors.len().min(two_hop_fanout);
                        for &nb in &neighbors[..fanout] {
                            if two_hop_reads >= max_two_hop {
                                break;
                            }
                            two_hop_reads += 1;
                            let neighbors2 = self.l0_neighbors(nb, &mut nb2_buf);
                            for &nb2 in &neighbors2[..neighbors2.len().min(8)] {
                                if !is_valid(nb2) || !s.mark_visited(nb2) {
                                    continue;
                                }
                                let d2 = vectors.approx_order_distance(query, nb2 as usize);
                                let cur_worst = if s.results.len() >= target_ef {
                                    s.results
                                        .peek()
                                        .map_or(f32::INFINITY, |WorstFirst(w)| w.dist)
                                } else {
                                    f32::INFINITY
                                };
                                if d2 < cur_worst || s.results.len() < target_ef {
                                    let item = Scored { dist: d2, id: nb2 };
                                    s.candidates.push(BestFirst(item));
                                    s.results.push(WorstFirst(item));
                                    if s.results.len() > target_ef {
                                        s.results.pop();
                                    }
                                }
                            }
                        }
                    }
                }
            }

            if let Some(v) = visited_out {
                *v = s.visited_count(self.count);
            }
            let mut out: Vec<(u32, f32)> = s
                .results
                .drain()
                .map(|WorstFirst(x)| (x.id, x.dist))
                .collect();
            out.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
            out.truncate(limit);
            out
        })
    }
}

/** Exact SIMD scan strictly over the `doc_id`s inside `allowed` bitmap. */
pub fn exact_bitmap_search(
    vectors: &QuantizedVectors,
    query: &PreparedQuery,
    allowed: &RoaringBitmap,
    limit: usize,
) -> Vec<(u32, f32)> {
    if limit == 0 {
        return Vec::new();
    }
    let mut heap: BinaryHeap<WorstFirst> = BinaryHeap::with_capacity(limit + 1);
    let mut worst_dist = f32::INFINITY;
    for id in allowed.iter() {
        let d = vectors.approx_order_distance(query, id as usize);
        if heap.len() < limit {
            heap.push(WorstFirst(Scored { dist: d, id }));
            if heap.len() == limit {
                worst_dist = heap.peek().map_or(f32::INFINITY, |WorstFirst(w)| w.dist);
            }
        } else if d < worst_dist {
            heap.pop();
            heap.push(WorstFirst(Scored { dist: d, id }));
            worst_dist = heap.peek().map_or(f32::INFINITY, |WorstFirst(w)| w.dist);
        }
    }
    let mut out: Vec<(u32, f32)> = heap
        .into_iter()
        .map(|WorstFirst(x)| (x.id, x.dist))
        .collect();
    out.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    out
}

/** Exact SIMD scan over all live rows in a small/deep-top-K segment. */
pub fn exact_all_search(
    vectors: &QuantizedVectors,
    query: &PreparedQuery,
    count: u32,
    tombstones: &RoaringBitmap,
    limit: usize,
) -> Vec<(u32, f32)> {
    if limit == 0 || count == 0 {
        return Vec::new();
    }
    let mut heap: BinaryHeap<WorstFirst> = BinaryHeap::with_capacity(limit + 1);
    let mut worst_dist = f32::INFINITY;
    let has_tombs = !tombstones.is_empty();
    // Hoisted zero-branch fast path for in-RAM SQ8 cosine/dot (eliminates enum dispatch per row).
    if !has_tombs
        && let (
            crate::quantizer::QuantizedStorage::Sq8 {
                codes, zero_norm, ..
            },
            PreparedQuery::Sq8 {
                scaled_q,
                min_dot,
                q_norm_zero,
                ..
            },
        ) = (&vectors.storage, query)
        && matches!(
            vectors.metric,
            coordinator_types::VectorMetric::CosineDistance
                | coordinator_types::VectorMetric::DotProduct
        )
    {
        if *q_norm_zero {
            let take = usize::try_from(count).unwrap_or(usize::MAX).min(limit) as u32;
            return (0..take).map(|id| (id, f32::INFINITY)).collect();
        }
        let dims = vectors.dims;
        let is_cosine = vectors.metric == coordinator_types::VectorMetric::CosineDistance;
        let min_d = *min_dot;
        for id in 0..count {
            let row = id as usize;
            let d = if zero_norm[row] != 0 {
                f32::INFINITY
            } else {
                let code = &codes[row * dims..(row + 1) * dims];
                let dot = min_d + crate::quantizer::dot_f32_u8(scaled_q, code);
                if is_cosine { 1.0 - dot } else { -dot }
            };
            if heap.len() < limit {
                heap.push(WorstFirst(Scored { dist: d, id }));
                if heap.len() == limit {
                    worst_dist = heap.peek().map_or(f32::INFINITY, |WorstFirst(w)| w.dist);
                }
            } else if d < worst_dist {
                heap.pop();
                heap.push(WorstFirst(Scored { dist: d, id }));
                worst_dist = heap.peek().map_or(f32::INFINITY, |WorstFirst(w)| w.dist);
            }
        }
        let mut out: Vec<(u32, f32)> = heap
            .into_iter()
            .map(|WorstFirst(x)| (x.id, x.dist))
            .collect();
        out.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        return out;
    }
    // Hoisted zero-branch integer XOR+POPCNT fast path for in-RAM 1-bit Binary Quantization (`Bq`).
    if !has_tombs
        && let (
            crate::quantizer::QuantizedStorage::Bq {
                words_per_vec,
                bits,
                zero_norm,
                ..
            },
            PreparedQuery::Bq {
                bits: qbits,
                q_norm_zero,
            },
        ) = (&vectors.storage, query)
    {
        if *q_norm_zero {
            let take = usize::try_from(count).unwrap_or(usize::MAX).min(limit) as u32;
            return (0..take).map(|id| (id, f32::INFINITY)).collect();
        }
        let wpv = *words_per_vec;
        let mut iheap: BinaryHeap<(u32, u32)> = BinaryHeap::with_capacity(limit + 1);
        let mut worst_h = u32::MAX;
        for id in 0..count {
            let row = id as usize;
            let h = if zero_norm[row] != 0 {
                u32::MAX
            } else {
                let rbits = &bits[row * wpv..(row + 1) * wpv];
                let mut h = 0u32;
                for w in 0..wpv {
                    h += (qbits[w] ^ rbits[w]).count_ones();
                }
                h
            };
            if iheap.len() < limit {
                iheap.push((h, id));
                if iheap.len() == limit {
                    worst_h = iheap.peek().map_or(u32::MAX, |&(wh, _)| wh);
                }
            } else if h < worst_h {
                iheap.pop();
                iheap.push((h, id));
                worst_h = iheap.peek().map_or(u32::MAX, |&(wh, _)| wh);
            }
        }
        let mut out: Vec<(u32, f32)> = iheap
            .into_iter()
            .map(|(h, id)| {
                (
                    id,
                    if h == u32::MAX {
                        f32::INFINITY
                    } else {
                        h as f32
                    },
                )
            })
            .collect();
        out.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        return out;
    }
    for id in 0..count {
        if has_tombs && tombstones.contains(id) {
            continue;
        }
        let d = vectors.approx_order_distance(query, id as usize);
        if heap.len() < limit {
            heap.push(WorstFirst(Scored { dist: d, id }));
            if heap.len() == limit {
                worst_dist = heap.peek().map_or(f32::INFINITY, |WorstFirst(w)| w.dist);
            }
        } else if d < worst_dist {
            heap.pop();
            heap.push(WorstFirst(Scored { dist: d, id }));
            worst_dist = heap.peek().map_or(f32::INFINITY, |WorstFirst(w)| w.dist);
        }
    }
    let mut out: Vec<(u32, f32)> = heap
        .into_iter()
        .map(|WorstFirst(x)| (x.id, x.dist))
        .collect();
    out.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    out
}

#[inline]
fn pack_entry_state(level: usize, entry_point: u32) -> u64 {
    ((level as u64) << 32) | u64::from(entry_point)
}

#[inline]
fn unpack_entry_state(packed: u64) -> (usize, u32) {
    ((packed >> 32) as usize, packed as u32)
}

#[allow(clippy::too_many_arguments)]
fn insert_node(
    id: u32,
    level: usize,
    vectors: &QuantizedVectors,
    l0: &[Mutex<Vec<u32>>],
    upper: &[Vec<Option<Mutex<Vec<u32>>>>],
    entry_state: &AtomicU64,
    m: usize,
    m0: usize,
    ef_construction: usize,
) {
    let (top_level, mut ep) = unpack_entry_state(entry_state.load(AtomicOrdering::Acquire));
    let query = vectors.prepare_row_query(id as usize);
    let mut ep_dist = vectors.approx_order_distance(&query, ep as usize);

    for lc in (level + 1..=top_level).rev() {
        loop {
            let neighbors = {
                let Some(mtx) = &upper[lc - 1][ep as usize] else {
                    break;
                };
                mtx.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            };
            let mut changed = false;
            for nb in neighbors {
                let d = vectors.approx_order_distance(&query, nb as usize);
                if d < ep_dist {
                    ep_dist = d;
                    ep = nb;
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
    }

    let connect_top = level.min(top_level);
    for lc in (0..=connect_top).rev() {
        let max_deg = if lc == 0 { m0 } else { m };
        let candidates = search_layer_build(
            id,
            &query,
            ep,
            ep_dist,
            lc,
            ef_construction,
            vectors,
            l0,
            upper,
        );
        if let Some(best) = candidates.first() {
            ep = best.id;
            ep_dist = best.dist;
        }
        let selected = select_neighbors_heuristic(&candidates, max_deg, vectors);
        if lc == 0 {
            *l0[id as usize]
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = selected.clone();
        } else if let Some(mtx) = &upper[lc - 1][id as usize] {
            *mtx.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = selected.clone();
        }
        for nb in selected {
            let mtx = if lc == 0 {
                &l0[nb as usize]
            } else if let Some(m_ref) = &upper[lc - 1][nb as usize] {
                m_ref
            } else {
                continue;
            };
            let mut guard = mtx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !guard.contains(&id) {
                guard.push(id);
                if guard.len() > max_deg {
                    let mut scored: Vec<Scored> = guard
                        .iter()
                        .map(|&other| Scored {
                            dist: vectors.pair_order_distance(nb as usize, other as usize),
                            id: other,
                        })
                        .collect();
                    scored.sort_by(|a, b| a.dist.total_cmp(&b.dist));
                    *guard = select_neighbors_heuristic(&scored, max_deg, vectors);
                }
            }
        }
    }

    if level > top_level {
        let desired = pack_entry_state(level, id);
        let mut cur = entry_state.load(AtomicOrdering::Acquire);
        while level > unpack_entry_state(cur).0 {
            match entry_state.compare_exchange_weak(
                cur,
                desired,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_layer_build(
    query_id: u32,
    query: &PreparedQuery,
    ep: u32,
    ep_dist: f32,
    level: usize,
    ef: usize,
    vectors: &QuantizedVectors,
    l0: &[Mutex<Vec<u32>>],
    upper: &[Vec<Option<Mutex<Vec<u32>>>>],
) -> Vec<Scored> {
    SCRATCH.with(|cell| {
        let mut s = cell.borrow_mut();
        s.reset(l0.len() as u32);
        s.mark_visited(query_id);
        s.mark_visited(ep);
        let start = Scored {
            dist: ep_dist,
            id: ep,
        };
        s.candidates.push(BestFirst(start));
        s.results.push(WorstFirst(start));
        let mut nb_buf = Vec::with_capacity(64);

        while let Some(BestFirst(cur)) = s.candidates.pop() {
            if s.results.len() >= ef
                && let Some(WorstFirst(worst)) = s.results.peek()
                && cur.dist > worst.dist
            {
                break;
            }
            nb_buf.clear();
            if level == 0 {
                nb_buf.extend_from_slice(
                    &l0[cur.id as usize]
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                );
            } else if let Some(mtx) = &upper[level - 1][cur.id as usize] {
                nb_buf.extend_from_slice(
                    &mtx.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                );
            }
            for &nb in &nb_buf {
                if !s.mark_visited(nb) {
                    continue;
                }
                let d = vectors.approx_order_distance(query, nb as usize);
                let accept = s.results.len() < ef
                    || s.results
                        .peek()
                        .is_none_or(|WorstFirst(worst)| d < worst.dist);
                if accept {
                    let item = Scored { dist: d, id: nb };
                    s.candidates.push(BestFirst(item));
                    s.results.push(WorstFirst(item));
                    if s.results.len() > ef {
                        s.results.pop();
                    }
                }
            }
        }
        let mut out: Vec<Scored> = s.results.drain().map(|WorstFirst(x)| x).collect();
        out.sort_by(|a, b| a.dist.total_cmp(&b.dist).then_with(|| a.id.cmp(&b.id)));
        out
    })
}

/** HNSW Algorithm 4 diverse neighbor selection. */
fn select_neighbors_heuristic(
    candidates: &[Scored],
    max_deg: usize,
    vectors: &QuantizedVectors,
) -> Vec<u32> {
    if candidates.len() <= max_deg {
        return candidates.iter().map(|c| c.id).collect();
    }
    let mut selected: Vec<u32> = Vec::with_capacity(max_deg);
    let mut discarded: Vec<u32> = Vec::new();
    for cand in candidates {
        if selected.len() >= max_deg {
            break;
        }
        let mut closer_to_selected = false;
        for &sel in &selected {
            if vectors.pair_order_distance(cand.id as usize, sel as usize) < cand.dist {
                closer_to_selected = true;
                break;
            }
        }
        if !closer_to_selected {
            selected.push(cand.id);
        } else {
            discarded.push(cand.id);
        }
    }
    for id in discarded {
        if selected.len() >= max_deg {
            break;
        }
        selected.push(id);
    }
    selected
}

#[inline]
fn splitmix_uniform(mut x: u64) -> f64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    ((x >> 11) as f64 + 1.0) / ((1u64 << 53) as f64)
}

fn write_u32_slice(slice: &[u32], out: &mut Vec<u8>) {
    #[cfg(target_endian = "little")]
    if !slice.is_empty() {
        // SAFETY: `slice` is initialized and contiguous; viewing `[u32]` as `size_of_val(slice)` bytes is valid.
        let bytes = unsafe {
            std::slice::from_raw_parts(slice.as_ptr().cast::<u8>(), std::mem::size_of_val(slice))
        };
        out.extend_from_slice(bytes);
        return;
    }
    for &x in slice {
        out.extend_from_slice(&x.to_le_bytes());
    }
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let raw: [u8; 4] = read_slice(buf, pos, 4)?
        .try_into()
        .map_err(|_| Error::format("truncated VectorStore graph payload"))?;
    Ok(u32::from_le_bytes(raw))
}

fn read_u32_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<u32>> {
    let byte_len = count
        .checked_mul(4)
        .ok_or_else(|| Error::format("VectorStore graph u32 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0u32; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        // SAFETY: `raw` and `out` do not overlap, `raw.len() == count * 4 == size_of_val(out.as_slice())`, and `u32` accepts any bit pattern.
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<4>().0) {
        *dst = u32::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_slice<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::format("overflow in graph"))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::format("unexpected EOF in graph"))?;
    *pos = end;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{VectorMetric, VectorQuantization};

    #[test]
    fn exact_all_search_preserves_zero_norm_rows_and_queries_like_bitmap_search() {
        let raw: Vec<f32> = vec![
            0.0, 0.0, 0.0, // row 0: zero vector
            1.0, 0.0, 0.0, // row 1: unit x
            0.0, 1.0, 0.0, // row 2: unit y
        ];
        let all_bm: RoaringBitmap = (0u32..3).collect();
        let empty_tombs = RoaringBitmap::new();

        for quant in [VectorQuantization::I8, VectorQuantization::B1] {
            let vecs =
                QuantizedVectors::build_from_f32(VectorMetric::CosineDistance, quant, 3, &raw);

            // Non-zero query with limit covering all rows: finite rows rank first, zero-norm row
            // stays at the tail with `f32::INFINITY` (matching `exact_bitmap_search`).
            let q = vecs.prepare_query(&[1.0, 0.0, 0.0]);
            let all = exact_all_search(&vecs, &q, 3, &empty_tombs, 3);
            let bm = exact_bitmap_search(&vecs, &q, &all_bm, 3);
            assert_eq!(
                all.len(),
                3,
                "zero-norm row must not be dropped ({quant:?})"
            );
            assert_eq!(
                all, bm,
                "fast path must match exact_bitmap_search ({quant:?})"
            );
            assert_eq!(all[2], (0, f32::INFINITY));

            // Zero-norm query: must still return `limit` rows with `f32::INFINITY`.
            let q_zero = vecs.prepare_query(&[0.0, 0.0, 0.0]);
            let all_z = exact_all_search(&vecs, &q_zero, 3, &empty_tombs, 2);
            let bm_z = exact_bitmap_search(&vecs, &q_zero, &all_bm, 2);
            assert_eq!(all_z, vec![(0, f32::INFINITY), (1, f32::INFINITY)]);
            assert_eq!(all_z, bm_z);

            // `limit == 0` must always return empty.
            assert!(exact_all_search(&vecs, &q, 3, &empty_tombs, 0).is_empty());
            assert!(exact_bitmap_search(&vecs, &q, &all_bm, 0).is_empty());
        }
    }
}
