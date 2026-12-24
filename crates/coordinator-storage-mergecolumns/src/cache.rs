/*!
 * [`PartCache`]: the `meta` record, the primary index, and the delete mask of the parts a
 * database's tables read, kept in memory so that a scan, a count, or a merge does not read
 * and decode them again for every part (the engine holds the first two in memory for every
 * part it has loaded). [`PartSource`] reads through it.
 *
 * A part's files never change once it has its name, and a name never names another part:
 * block numbers and versions are not given out twice, a merge is one level above its inputs,
 * and a table's entries leave when its id may be given out again
 * ([`evict_table`](PartCache::evict_table)). So an entry, keyed by table id and part name,
 * stays true for as long as the database is open in the process, which is as long as the
 * cache lives ([`StoreCaches`](coordinator_files::StoreCaches)).
 */

use std::collections::{BTreeMap, HashMap};
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use coordinator_catalog::TableDef;
use coordinator_columns::value_bytes;
use coordinator_files::{FileStore, StoreFile};
use coordinator_memory::MemoryTracker;
use coordinator_storage::{EngineCacheStats, ScanMetrics};
use coordinator_types::{Result, Value};
use roaring::RoaringTreemap;

use crate::key::Key;
use crate::mask::read_mask;
use crate::part::meta::{ColumnMeta, PartMeta, StreamMeta};
use crate::part::reader::{PartReader, SharedFiles};
use crate::part::{MASK_FILE, Mark, PartName, part_dir};
use crate::parts::PartEntry;
use crate::text_index::LoadedTextIndex;
use crate::vector_index::LoadedVectorIndex;

/**
 * The bytes the records of one database's parts may take in each metadata or search-index
 * partition of its [`PartCache`]: 64 MiB. Search blocks use four larger LRU shards so a
 * block is not evicted merely for exceeding the small metadata-shard limit. Past each
 * capacity, the least recently used entries are dropped; a part whose records alone take
 * more, or a mask that takes more than a quarter of it ([`MASK_SHARE`]), is read from its
 * files every time.
 */
pub const PART_CACHE_BYTES: usize = 64 << 20;

/**
 * The largest share of the capacity one mask may take in the cache: a quarter. A mask
 * that takes more (one of scattered rows of a part of billions) is read for each scan
 * instead: kept, it would push out the records of thousands of parts for the rows of one.
 */
pub const MASK_SHARE: usize = 4;

/** A part in the cache: its table's id and its name. */
pub type PartKey = (u128, PartName);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct BlockKey {
    part: PartKey,
    column: u32,
    stream: u32,
    offset: u64,
}

pub(crate) struct CachedBlock {
    pub(crate) data: Arc<[u8]>,
    pub(crate) compressed: u64,
}

struct BlockEntry {
    block: CachedBlock,
    used: u64,
    bytes: usize,
}

#[derive(Default)]
struct BlockLru {
    entries: HashMap<BlockKey, BlockEntry>,
    by_use: BTreeMap<u64, BlockKey>,
    clock: u64,
    bytes: usize,
}

/** What an entry of the cache holds: a part's records, its mask, or a search index block. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum EntryKey {
    Part(PartKey),
    Mask(PartKey),
    Page(PartKey, Option<u32>, u64),
    Stream(PartKey, u32, u32),
    Packed(PartKey, u32, u32),
    ZstdDict(PartKey, u32, u32),
    Projection(PartKey, u128),
    Vector(PartKey, u128, u64),
    Text(PartKey, u128, u64),
}

impl EntryKey {
    /** The table whose part the entry is of. */
    fn table(&self) -> u128 {
        self.part().0
    }

    fn part(&self) -> PartKey {
        match *self {
            EntryKey::Part(part)
            | EntryKey::Mask(part)
            | EntryKey::Projection(part, _)
            | EntryKey::Packed(part, _, _)
            | EntryKey::ZstdDict(part, _, _)
            | EntryKey::Stream(part, _, _)
            | EntryKey::Page(part, _, _)
            | EntryKey::Vector(part, _, _)
            | EntryKey::Text(part, _, _) => part,
        }
    }
}

/**
 * The `meta` records, primary indexes, masks, and search index blocks of a database's parts, by table id and
 * part name, least recently used dropped first once they take more than the capacity ([`PART_CACHE_BYTES`] by default). One per database,
 * shared by the connections of the process (`files.caches().get::<PartCache>()`); see the
 * [module documentation](self) for why an entry stays true.
 *
 * A record is loaded outside the cache's lock, so connections reading other parts do not
 * wait for the files; two that miss the same part at once both load it and the first
 * one kept wins.
 *
 * # Examples
 *
 * ```ignore
 * let cache = PartCache::with_capacity(1 << 20);
 * let meta = cache.meta((7, name), || PartMeta::read(files, "store/000/00000000-0000-0000-0000-000000000007/all_1_1_0"))?; // read
 * let again = cache.meta((7, name), || unreachable!())?; // kept
 * assert!(Arc::ptr_eq(&meta, &again));
 * ```
 */
pub struct PartCache {
    capacity: usize,
    shards: usize,
    server: MemoryTracker,
    lru: Vec<Mutex<Lru>>,
    search: Vec<Mutex<Lru>>,
    block_capacity: usize,
    blocks: Vec<Mutex<BlockLru>>,
    meta_hits: AtomicU64,
    meta_misses: AtomicU64,
    meta_evictions: AtomicU64,
    block_hits: AtomicU64,
    block_misses: AtomicU64,
    block_evictions: AtomicU64,
}

#[derive(Clone)]
pub(crate) enum IndexPage {
    Stream(Arc<dyn StoreFile>, usize),
    Packed(Option<Arc<[u8]>>),
    ZstdDict(Arc<coordinator_blocks::CompiledZstdDict>),
    Marks(Arc<[Mark]>),
    Projection(Arc<crate::part::projection::Directory>),
    Keys(Arc<[Value]>),
    Mask(Arc<RoaringTreemap>),
    Vector(Arc<LoadedVectorIndex>),
    Text(Arc<LoadedTextIndex>),
}

impl IndexPage {
    fn bytes(&self) -> usize {
        match self {
            Self::Mask(mask) => mask_bytes(mask),
            Self::Vector(index) => size_of::<Entry>() + index.memory_usage(),
            Self::Text(index) => size_of::<Entry>() + index.memory_usage(),
            Self::Stream(_, path_bytes) => {
                size_of::<Entry>() + *path_bytes + size_of::<std::fs::File>()
            }
            Self::Packed(image) => {
                size_of::<Entry>() + image.as_ref().map_or(0, |bytes| bytes.len())
            }
            Self::ZstdDict(dict) => size_of::<Entry>() + dict.estimated_bytes(),
            Self::Marks(marks) => size_of::<Entry>() + std::mem::size_of_val(&**marks),
            Self::Keys(keys) => size_of::<Entry>() + index_bytes(keys),
            Self::Projection(dir) => size_of::<Entry>() + dir.bytes(),
        }
    }
}

/** The entries of a [`PartCache`] and the order of their last use. */
#[derive(Default)]
struct Lru {
    /** Keep at most one immutable stream descriptor per shard. */
    stream: Option<EntryKey>,
    entries: HashMap<EntryKey, Entry>,
    loading: HashMap<EntryKey, Arc<std::sync::OnceLock<Result<IndexPage>>>>,
    /** The entries by the tick of their last use, least recent first. */
    by_use: BTreeMap<u64, EntryKey>,
    /** The tick of the last use. */
    clock: u64,
    /** The bytes of every entry. */
    bytes: usize,
}

/** One entry: what it holds, and when it was last used. */
struct Entry {
    held: Held,
    /** The estimated record bytes or the search index block's reported memory usage. */
    bytes: usize,
    /** The tick of its last use, its key in `by_use`. */
    used: u64,
}

/** What an entry holds. */
enum Held {
    /** A part's records. */
    Part {
        meta: Arc<PartMeta>,
        /** The primary index, once a reader asked for it. */
        primary: Option<Arc<[Value]>>,
    },
    /** A part's mask. */
    Mask(Arc<RoaringTreemap>),
    Page(IndexPage),
    Vector(Arc<LoadedVectorIndex>),
    Text(Arc<LoadedTextIndex>),
}

impl Default for PartCache {
    fn default() -> PartCache {
        PartCache::with_capacity(PART_CACHE_BYTES)
    }
}

impl Lru {
    /** Promote a hit. Consecutive readers of the newest entry already agree on its position. */
    fn get(&mut self, key: EntryKey) -> Option<&mut Entry> {
        let entry = self.entries.get_mut(&key)?;
        if entry.used != self.clock {
            self.clock += 1;
            self.by_use.remove(&entry.used);
            entry.used = self.clock;
            self.by_use.insert(self.clock, key);
        }
        Some(entry)
    }

    fn touch(&mut self, key: EntryKey) -> &mut Entry {
        self.get(key).expect("the caller found the entry")
    }

    /** Add the entry of `key`, which does not exist, holding `held`, as used now. */
    fn insert(&mut self, key: EntryKey, held: Held) {
        self.clock += 1;
        let bytes = match &held {
            Held::Part { meta, primary } => {
                meta_bytes(meta) + primary.as_deref().map_or(0, index_bytes)
            }
            Held::Mask(mask) => mask_bytes(mask),
            Held::Page(page) => page.bytes(),
            Held::Vector(index) => size_of::<Entry>() + index.memory_usage(),
            Held::Text(index) => size_of::<Entry>() + index.memory_usage(),
        };
        self.bytes += bytes;
        self.by_use.insert(self.clock, key);
        self.entries.insert(
            key,
            Entry {
                held,
                bytes,
                used: self.clock,
            },
        );
    }

    /** The records of the part `key`, which has an entry, marked as used now. */
    fn touch_part(&mut self, key: PartKey) -> (&Arc<PartMeta>, &mut Option<Arc<[Value]>>) {
        match &mut self.touch(EntryKey::Part(key)).held {
            Held::Part { meta, primary } => (meta, primary),
            Held::Mask(_) | Held::Page(_) | Held::Vector(_) | Held::Text(_) => {
                unreachable!("a part's key holds its records")
            }
        }
    }

    fn remove(&mut self, key: &EntryKey) -> usize {
        let Some(entry) = self.entries.remove(key) else {
            return 0;
        };
        self.by_use.remove(&entry.used);
        self.bytes -= entry.bytes;
        entry.bytes
    }

    /** Drop least-recently-used entries and return `(freed_bytes, evicted_entries)`. */
    fn shrink(&mut self, capacity: usize) -> (usize, u64) {
        let mut freed = 0;
        let mut evicted = 0u64;
        while self.bytes > capacity {
            let Some((_, key)) = self.by_use.pop_first() else {
                break;
            };
            if let Some(entry) = self.entries.remove(&key) {
                self.bytes -= entry.bytes;
                freed += entry.bytes;
                evicted += 1;
            }
        }
        (freed, evicted)
    }
}

impl PartCache {
    /** An empty cache whose entries may take `capacity` bytes. */
    pub fn with_capacity(capacity: usize) -> PartCache {
        Self::with_memory(capacity, MemoryTracker::unlimited())
    }

    /** An empty cache that also charges retained bytes to the process `server` budget. */
    pub fn with_memory(capacity: usize, server: MemoryTracker) -> PartCache {
        Self::with_blocks(capacity, 0, server)
    }

    pub fn with_blocks(capacity: usize, block_capacity: usize, server: MemoryTracker) -> PartCache {
        let shards = if capacity < (1 << 20) { 1 } else { 32 };
        PartCache {
            capacity,
            shards,
            server,
            lru: (0..shards).map(|_| Mutex::default()).collect(),
            search: (0..4).map(|_| Mutex::default()).collect(),
            block_capacity,
            blocks: (0..32).map(|_| Mutex::default()).collect(),
            meta_hits: AtomicU64::new(0),
            meta_misses: AtomicU64::new(0),
            meta_evictions: AtomicU64::new(0),
            block_hits: AtomicU64::new(0),
            block_misses: AtomicU64::new(0),
            block_evictions: AtomicU64::new(0),
        }
    }

    /**
     * Snapshot byte usage, entry counts, and cumulative hit/miss/eviction counters for both
     * the metadata/search partition (`"part_cache"`) and the decompressed block cache
     * (`"uncompressed_cache"`), locking at most one shard at a time.
     *
     * # Returns
     *
     * Two [`EngineCacheStats`] entries in deterministic order (`"part_cache"`, `"uncompressed_cache"`).
     */
    pub fn stats_snapshot(&self) -> Vec<EngineCacheStats> {
        let mut meta_entries = 0u64;
        let mut meta_bytes = 0u64;
        for shard in self.lru.iter().chain(self.search.iter()) {
            let lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
            meta_entries = meta_entries.saturating_add(lru.entries.len() as u64);
            meta_bytes = meta_bytes.saturating_add(lru.bytes as u64);
        }
        let mut block_entries = 0u64;
        let mut block_bytes = 0u64;
        for shard in &self.blocks {
            let lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
            block_entries = block_entries.saturating_add(lru.entries.len() as u64);
            block_bytes = block_bytes.saturating_add(lru.bytes as u64);
        }
        vec![
            EngineCacheStats {
                name: "part_cache",
                capacity_bytes: self.capacity.saturating_mul(2) as u64,
                used_bytes: meta_bytes,
                entries: meta_entries,
                hits: self.meta_hits.load(Ordering::Relaxed),
                misses: self.meta_misses.load(Ordering::Relaxed),
                evictions: self.meta_evictions.load(Ordering::Relaxed),
            },
            EngineCacheStats {
                name: "uncompressed_cache",
                capacity_bytes: self.block_capacity as u64,
                used_bytes: block_bytes,
                entries: block_entries,
                hits: self.block_hits.load(Ordering::Relaxed),
                misses: self.block_misses.load(Ordering::Relaxed),
                evictions: self.block_evictions.load(Ordering::Relaxed),
            },
        ]
    }

    pub(crate) fn memory(&self) -> MemoryTracker {
        self.server.clone()
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /**
     * The entries, locked. Each change of them is complete before the lock is let go, so
     * a panic elsewhere cannot leave them half-updated: a poisoned lock is taken over.
     */
    fn lru(&self, key: EntryKey) -> MutexGuard<'_, Lru> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        let shards = if matches!(key, EntryKey::Vector(..) | EntryKey::Text(..)) {
            &self.search
        } else {
            &self.lru
        };
        let shard = hasher.finish() as usize % shards.len();
        shards[shard].lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn shard_capacity(&self) -> usize {
        self.capacity / self.shards
    }

    fn search_shard_capacity(&self) -> usize {
        self.capacity / self.search.len()
    }

    /** Reserve cache bytes, evicting old entries or refusing the optional insertion. */
    fn reserve(&self, lru: &mut Lru, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let mut evicted = 0u64;
        while self.server.reserve(bytes as u64).is_err() {
            let Some((_, key)) = lru.by_use.pop_first() else {
                if evicted > 0 {
                    self.meta_evictions.fetch_add(evicted, Ordering::Relaxed);
                }
                return false;
            };
            if let Some(entry) = lru.entries.remove(&key) {
                lru.bytes -= entry.bytes;
                self.server.release(entry.bytes as u64);
                evicted += 1;
            }
        }
        if evicted > 0 {
            self.meta_evictions.fetch_add(evicted, Ordering::Relaxed);
        }
        true
    }

    fn shrink_and_release(&self, lru: &mut Lru) {
        let (freed, evicted) = lru.shrink(self.shard_capacity());
        if evicted > 0 {
            self.meta_evictions.fetch_add(evicted, Ordering::Relaxed);
        }
        self.server.release(freed as u64);
    }

    fn shrink_search_and_release(&self, lru: &mut Lru) {
        let (freed, evicted) = lru.shrink(self.search_shard_capacity());
        if evicted > 0 {
            self.meta_evictions.fetch_add(evicted, Ordering::Relaxed);
        }
        self.server.release(freed as u64);
    }

    /**
     * The `meta` record of the part `key`: the cached one, or what `load` reads, which is
     * kept.
     *
     * # Errors
     *
     * The errors of `load`; nothing is kept then.
     */
    #[cfg(test)]
    pub fn meta(
        &self,
        key: PartKey,
        load: impl FnOnce() -> Result<PartMeta>,
    ) -> Result<Arc<PartMeta>> {
        self.meta_with_metrics(key, None, load)
    }

    /** Load or fetch cached `PartMeta`, recording cache hits/misses when `metrics` is `Some`. */
    pub(crate) fn meta_with_metrics(
        &self,
        key: PartKey,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<PartMeta>,
    ) -> Result<Arc<PartMeta>> {
        {
            let mut lru = self.lru(EntryKey::Part(key));
            if let Some(entry) = lru.get(EntryKey::Part(key)) {
                let Held::Part { meta, .. } = &entry.held else {
                    unreachable!()
                };
                self.meta_hits.fetch_add(1, Ordering::Relaxed);
                if let Some(m) = metrics {
                    m.add_cache_hits(1);
                }
                return Ok(Arc::clone(meta));
            }
        }
        let meta = Arc::new(load()?);
        self.meta_misses.fetch_add(1, Ordering::Relaxed);
        if let Some(m) = metrics {
            m.add_cache_misses(1);
        }
        let mut lru = self.lru(EntryKey::Part(key));
        if let Some(entry) = lru.get(EntryKey::Part(key)) {
            let Held::Part { meta, .. } = &entry.held else {
                unreachable!()
            };
            return Ok(Arc::clone(meta));
        }
        if !self.reserve(&mut lru, meta_bytes(&meta)) {
            return Ok(meta);
        }
        lru.insert(
            EntryKey::Part(key),
            Held::Part {
                meta: Arc::clone(&meta),
                primary: None,
            },
        );
        self.shrink_and_release(&mut lru);
        Ok(meta)
    }

    /**
     * The primary index of the part `key`, whose `meta` record is `meta`: the cached one,
     * or what `load` reads, which is kept with the record.
     *
     * # Errors
     *
     * The errors of `load`; nothing is kept then.
     */
    #[cfg(test)]
    pub fn primary_index(
        &self,
        key: PartKey,
        meta: &Arc<PartMeta>,
        load: impl FnOnce() -> Result<Vec<Value>>,
    ) -> Result<Arc<[Value]>> {
        self.primary_index_with_metrics(key, meta, None, load)
    }

    /** Load or fetch cached primary index, recording cache hits/misses when `metrics` is `Some`. */
    pub(crate) fn primary_index_with_metrics(
        &self,
        key: PartKey,
        meta: &Arc<PartMeta>,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<Vec<Value>>,
    ) -> Result<Arc<[Value]>> {
        let has_index = |lru: &Lru| match lru
            .entries
            .get(&EntryKey::Part(key))
            .map(|entry| &entry.held)
        {
            Some(Held::Part { primary, .. }) => Some(primary.is_some()),
            _ => None,
        };
        {
            let mut lru = self.lru(EntryKey::Part(key));
            if has_index(&lru) == Some(true) {
                self.meta_hits.fetch_add(1, Ordering::Relaxed);
                if let Some(m) = metrics {
                    m.add_cache_hits(1);
                }
                return Ok(Arc::clone(
                    lru.touch_part(key).1.as_ref().expect("checked above"),
                ));
            }
        }
        let index: Arc<[Value]> = load()?.into();
        self.meta_misses.fetch_add(1, Ordering::Relaxed);
        if let Some(m) = metrics {
            m.add_cache_misses(1);
        }
        let mut lru = self.lru(EntryKey::Part(key));
        match has_index(&lru) {
            Some(true) => {
                return Ok(Arc::clone(
                    lru.touch_part(key).1.as_ref().expect("checked above"),
                ));
            }
            Some(false) => {
                let added = index_bytes(&index);
                if !self.reserve(&mut lru, added) {
                    return Ok(index);
                }
                if !lru.entries.contains_key(&EntryKey::Part(key)) {
                    // Making room for the index can evict its metadata.
                    self.server.release(added as u64);
                    return Ok(index);
                }
                *lru.touch_part(key).1 = Some(Arc::clone(&index));
                let entry = lru
                    .entries
                    .get_mut(&EntryKey::Part(key))
                    .expect("touched above");
                entry.bytes += added;
                lru.bytes += added;
            }
            // Dropped since its record was read: kept anew, with that record.
            None => {
                if !self.reserve(&mut lru, meta_bytes(meta) + index_bytes(&index)) {
                    return Ok(index);
                }
                lru.insert(
                    EntryKey::Part(key),
                    Held::Part {
                        meta: Arc::clone(meta),
                        primary: Some(Arc::clone(&index)),
                    },
                );
            }
        }
        self.shrink_and_release(&mut lru);
        Ok(index)
    }

    /**
     * The mask of the part `key`: the cached one, or what `load` reads, which is kept
     * unless it takes more than `1 / MASK_SHARE` of the capacity.
     *
     * # Errors
     *
     * The errors of `load`; nothing is kept then.
     */
    #[cfg(test)]
    pub fn mask(
        &self,
        key: PartKey,
        load: impl FnOnce() -> Result<RoaringTreemap>,
    ) -> Result<Arc<RoaringTreemap>> {
        self.mask_with_metrics(key, None, load)
    }

    /** Load or fetch cached delete mask, recording cache hits/misses when `metrics` is `Some`. */
    pub(crate) fn mask_with_metrics(
        &self,
        key: PartKey,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<RoaringTreemap>,
    ) -> Result<Arc<RoaringTreemap>> {
        let page = self.load_page(EntryKey::Mask(key), metrics, || {
            Ok(IndexPage::Mask(Arc::new(load()?)))
        })?;
        let IndexPage::Mask(mask) = page else {
            unreachable!("a mask's key holds the mask")
        };
        Ok(mask)
    }

    /** Share one in-flight decode per immutable page. Failed loads may be retried. */
    #[cfg(test)]
    pub(crate) fn page(
        &self,
        part: PartKey,
        column: Option<u32>,
        page: u64,
        load: impl FnOnce() -> Result<IndexPage>,
    ) -> Result<IndexPage> {
        self.page_with_metrics(part, column, page, None, load)
    }

    /** Share one in-flight decode per immutable page, recording cache hits/misses when `metrics` is `Some`. */
    pub(crate) fn page_with_metrics(
        &self,
        part: PartKey,
        column: Option<u32>,
        page: u64,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<IndexPage>,
    ) -> Result<IndexPage> {
        self.load_page(EntryKey::Page(part, column, page), metrics, load)
    }

    /** Reuse the read-only file of a published part across scans until eviction. */
    pub(crate) fn stream(
        &self,
        part: PartKey,
        column: u32,
        stream: u32,
        files: &dyn FileStore,
        path: &str,
    ) -> Result<Arc<dyn StoreFile>> {
        let page = self.load_page(EntryKey::Stream(part, column, stream), None, || {
            Ok(IndexPage::Stream(files.open_read(path)?, path.len()))
        })?;
        let IndexPage::Stream(file, _) = page else {
            unreachable!("stream cache key")
        };
        Ok(file)
    }

    /** Keep compact seekable block parameters in the bounded metadata cache. */
    pub(crate) fn packed_stream_with_metrics(
        &self,
        part: PartKey,
        column: u32,
        stream: u32,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<Option<Arc<[u8]>>>,
    ) -> Result<Option<Arc<[u8]>>> {
        let page = self.load_page(EntryKey::Packed(part, column, stream), metrics, || {
            Ok(IndexPage::Packed(load()?))
        })?;
        let IndexPage::Packed(image) = page else {
            unreachable!("packed stream cache key")
        };
        Ok(image)
    }

    /**
     * Load and cache a prepared per-stream ZSTD decoder dictionary with single-flight
     * deduplication and `MemoryTracker` accounting.
     */
    pub(crate) fn zstd_dict_with_metrics(
        &self,
        part: PartKey,
        column: u32,
        stream: u32,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<coordinator_blocks::CompiledZstdDict>,
    ) -> Result<Arc<coordinator_blocks::CompiledZstdDict>> {
        let page = self.load_page(EntryKey::ZstdDict(part, column, stream), metrics, || {
            Ok(IndexPage::ZstdDict(Arc::new(load()?)))
        })?;
        let IndexPage::ZstdDict(dict) = page else {
            unreachable!("zstd dict cache key")
        };
        Ok(dict)
    }

    pub(crate) fn projection_directory_with_metrics(
        &self,
        part: PartKey,
        id: u128,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<crate::part::projection::Directory>,
    ) -> Result<Arc<crate::part::projection::Directory>> {
        let page = self.load_page(EntryKey::Projection(part, id), metrics, || {
            Ok(IndexPage::Projection(Arc::new(load()?)))
        })?;
        let IndexPage::Projection(dir) = page else {
            unreachable!("a projection key holds a directory")
        };
        Ok(dir)
    }

    fn load_page(
        &self,
        key: EntryKey,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<IndexPage>,
    ) -> Result<IndexPage> {
        let is_search = matches!(key, EntryKey::Vector(..) | EntryKey::Text(..));
        let track_cache = !matches!(key, EntryKey::Stream(..));
        let shard_key = match key {
            EntryKey::Mask(part) => EntryKey::Part(part),
            other => other,
        };
        let slot = {
            let mut lru = self.lru(shard_key);
            if let Some(entry) = lru.get(key) {
                if track_cache {
                    self.meta_hits.fetch_add(1, Ordering::Relaxed);
                    if let Some(m) = metrics {
                        m.add_cache_hits(1);
                    }
                }
                let value = match &entry.held {
                    Held::Page(value) => value.clone(),
                    Held::Mask(mask) => IndexPage::Mask(Arc::clone(mask)),
                    Held::Vector(index) => IndexPage::Vector(Arc::clone(index)),
                    Held::Text(index) => IndexPage::Text(Arc::clone(index)),
                    Held::Part { .. } => unreachable!("a page/search key never holds a Part entry"),
                };
                return Ok(value);
            }
            Arc::clone(lru.loading.entry(key).or_default())
        };
        let mut loaded_here = false;
        let result = slot
            .get_or_init(|| {
                loaded_here = true;
                let result = load();
                let mut lru = self.lru(shard_key);
                // Eviction may have invalidated this load and started one for a new part.
                if !lru
                    .loading
                    .get(&key)
                    .is_some_and(|current| Arc::ptr_eq(current, &slot))
                {
                    return result;
                }
                lru.loading.remove(&key);
                if let Ok(value) = &result {
                    let bytes = value.bytes();
                    let limit = if is_search {
                        self.search_shard_capacity()
                    } else if matches!(key, EntryKey::Mask(_)) {
                        self.shard_capacity() / MASK_SHARE
                    } else {
                        self.shard_capacity()
                    };
                    if bytes <= limit && self.reserve(&mut lru, bytes) {
                        if matches!(key, EntryKey::Stream(..))
                            && let Some(old) = lru.stream.replace(key)
                        {
                            self.server.release(lru.remove(&old) as u64);
                        }
                        let held = match value {
                            IndexPage::Mask(mask) => Held::Mask(Arc::clone(mask)),
                            IndexPage::Vector(index) => Held::Vector(Arc::clone(index)),
                            IndexPage::Text(index) => Held::Text(Arc::clone(index)),
                            other => Held::Page(other.clone()),
                        };
                        lru.insert(key, held);
                        if is_search {
                            self.shrink_search_and_release(&mut lru);
                        } else {
                            self.shrink_and_release(&mut lru);
                        }
                    }
                }
                result
            })
            .clone();
        if track_cache {
            if loaded_here {
                self.meta_misses.fetch_add(1, Ordering::Relaxed);
                if let Some(m) = metrics {
                    m.add_cache_misses(1);
                }
            } else {
                self.meta_hits.fetch_add(1, Ordering::Relaxed);
                if let Some(m) = metrics {
                    m.add_cache_hits(1);
                }
            }
        }
        result
    }

    /** Load and cache one immutable HNSW block with single-flight deduplication in the search shards. */
    pub(crate) fn vector_with_metrics(
        &self,
        key: PartKey,
        index: u128,
        ordinal: u64,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<LoadedVectorIndex>,
    ) -> Result<Arc<LoadedVectorIndex>> {
        let entry = EntryKey::Vector(key, index, ordinal);
        let page = self.load_page(entry, metrics, || Ok(IndexPage::Vector(Arc::new(load()?))))?;
        let IndexPage::Vector(index) = page else {
            unreachable!("a vector key holds a vector index")
        };
        Ok(index)
    }

    /** Load and cache one immutable full-text block with single-flight deduplication in the search shards. */
    pub(crate) fn text_with_metrics(
        &self,
        key: PartKey,
        index: u128,
        ordinal: u64,
        metrics: Option<&ScanMetrics>,
        load: impl FnOnce() -> Result<LoadedTextIndex>,
    ) -> Result<Arc<LoadedTextIndex>> {
        let entry = EntryKey::Text(key, index, ordinal);
        let page = self.load_page(entry, metrics, || Ok(IndexPage::Text(Arc::new(load()?))))?;
        let IndexPage::Text(index) = page else {
            unreachable!("a full-text key holds a full-text index")
        };
        Ok(index)
    }

    fn block_lock(&self, key: BlockKey) -> MutexGuard<'_, BlockLru> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        let shard = hasher.finish() as usize % self.blocks.len();
        self.blocks[shard]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /** Whether decompressed blocks are cached at all; without it readers skip the block-cache path. */
    pub(crate) fn blocks_enabled(&self) -> bool {
        self.block_capacity > 0
    }

    /** Return a hot decompressed block and its compressed length without touching the file. */
    pub(crate) fn cached_block(
        &self,
        part: PartKey,
        column: usize,
        stream: usize,
        offset: u64,
    ) -> Option<CachedBlock> {
        if self.block_capacity == 0 {
            return None;
        }
        let key = BlockKey {
            part,
            column: column as u32,
            stream: stream as u32,
            offset,
        };
        let mut lru = self.block_lock(key);
        let used = lru.clock.wrapping_add(1);
        lru.clock = used;
        let (previous, block) = {
            let Some(entry) = lru.entries.get_mut(&key) else {
                self.block_misses.fetch_add(1, Ordering::Relaxed);
                return None;
            };
            let block = CachedBlock {
                data: Arc::clone(&entry.block.data),
                compressed: entry.block.compressed,
            };
            let previous = entry.used;
            entry.used = used;
            (previous, block)
        };
        lru.by_use.remove(&previous);
        lru.by_use.insert(used, key);
        self.block_hits.fetch_add(1, Ordering::Relaxed);
        Some(block)
    }

    /** Keep one decompressed block, bounded independently of metadata and full-scan rows. */
    pub(crate) fn cache_block(
        &self,
        part: PartKey,
        column: usize,
        stream: usize,
        offset: u64,
        compressed: u64,
        data: Arc<[u8]>,
    ) {
        let shard_capacity = self.block_capacity / self.blocks.len();
        let bytes = size_of::<BlockEntry>() + data.len();
        if shard_capacity == 0 || bytes > shard_capacity / 4 {
            return;
        }
        let key = BlockKey {
            part,
            column: column as u32,
            stream: stream as u32,
            offset,
        };
        let mut lru = self.block_lock(key);
        if lru.entries.contains_key(&key) {
            return;
        }
        let mut evicted = 0u64;
        while lru.bytes + bytes > shard_capacity {
            let Some((_, oldest)) = lru.by_use.pop_first() else {
                break;
            };
            if let Some(entry) = lru.entries.remove(&oldest) {
                lru.bytes -= entry.bytes;
                self.server.release(entry.bytes as u64);
                evicted += 1;
            }
        }
        if evicted > 0 {
            self.block_evictions.fetch_add(evicted, Ordering::Relaxed);
        }
        if self.server.reserve(bytes as u64).is_err() {
            return;
        }
        lru.clock += 1;
        let used = lru.clock;
        lru.by_use.insert(used, key);
        lru.bytes += bytes;
        lru.entries.insert(
            key,
            BlockEntry {
                block: CachedBlock { data, compressed },
                used,
                bytes,
            },
        );
    }

    /** Drop the entries of the part `name` of table `table_id`, a part no longer on disk. */
    pub fn evict(&self, table_id: u128, name: PartName) {
        let mut freed = 0;
        for shard in &self.lru {
            let mut lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
            lru.loading.retain(|key, _| key.part() != (table_id, name));
            let keys: Vec<_> = lru
                .entries
                .keys()
                .copied()
                .filter(|key| key.part() == (table_id, name))
                .collect();
            for key in keys {
                freed += lru.remove(&key);
            }
        }
        for shard in &self.search {
            let mut lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
            lru.loading.retain(|key, _| key.part() != (table_id, name));
            let keys: Vec<_> = lru
                .entries
                .keys()
                .copied()
                .filter(|key| key.part() == (table_id, name))
                .collect();
            for key in keys {
                freed += lru.remove(&key);
            }
        }
        for shard in &self.blocks {
            let mut lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
            let keys: Vec<BlockKey> = lru
                .entries
                .keys()
                .copied()
                .filter(|key| key.part == (table_id, name))
                .collect();
            for key in keys {
                if let Some(entry) = lru.entries.remove(&key) {
                    lru.by_use.remove(&entry.used);
                    lru.bytes -= entry.bytes;
                    freed += entry.bytes;
                }
            }
        }
        self.server.release(freed as u64);
    }

    /**
     * Drop every entry of table `table_id`: the table is gone, and its id may be given out
     * again. A pass over the cache, for a `DROP TABLE`.
     */
    pub fn evict_table(&self, table_id: u128) {
        let mut freed = 0;
        for shard in &self.lru {
            let mut lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
            lru.loading.retain(|key, _| key.table() != table_id);
            let keys: Vec<EntryKey> = lru
                .entries
                .keys()
                .copied()
                .filter(|key| key.table() == table_id)
                .collect();
            for key in keys {
                freed += lru.remove(&key);
            }
        }
        for shard in &self.search {
            let mut lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
            lru.loading.retain(|key, _| key.table() != table_id);
            let keys: Vec<_> = lru
                .entries
                .keys()
                .copied()
                .filter(|key| key.table() == table_id)
                .collect();
            for key in keys {
                freed += lru.remove(&key);
            }
        }
        for shard in &self.blocks {
            let mut lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
            let keys: Vec<BlockKey> = lru
                .entries
                .keys()
                .copied()
                .filter(|key| key.part.0 == table_id)
                .collect();
            for key in keys {
                if let Some(entry) = lru.entries.remove(&key) {
                    lru.by_use.remove(&entry.used);
                    lru.bytes -= entry.bytes;
                    freed += entry.bytes;
                }
            }
        }
        self.server.release(freed as u64);
    }

    /** The number of parts held, and the bytes their records take. */
    #[cfg(test)]
    pub fn usage(&self) -> (usize, usize) {
        self.lru
            .iter()
            .chain(self.search.iter())
            .fold((0, 0), |(entries, bytes), shard| {
                let lru = shard.lock().unwrap_or_else(PoisonError::into_inner);
                (entries + lru.entries.len(), bytes + lru.bytes)
            })
    }
}

impl Drop for PartCache {
    fn drop(&mut self) {
        self.server.release(
            self.lru
                .iter_mut()
                .map(|shard| {
                    shard
                        .get_mut()
                        .unwrap_or_else(PoisonError::into_inner)
                        .bytes as u64
                })
                .sum::<u64>()
                + self
                    .search
                    .iter_mut()
                    .map(|shard| {
                        shard
                            .get_mut()
                            .unwrap_or_else(PoisonError::into_inner)
                            .bytes as u64
                    })
                    .sum::<u64>()
                + self
                    .blocks
                    .iter_mut()
                    .map(|shard| {
                        shard
                            .get_mut()
                            .unwrap_or_else(PoisonError::into_inner)
                            .bytes as u64
                    })
                    .sum::<u64>(),
        );
    }
}

/**
 * The bytes a decoded `meta` record holds: its fields, its column and stream lists, and
 * their names. The types are not counted: a type takes a few words.
 */
fn meta_bytes(meta: &PartMeta) -> usize {
    let column = |c: &ColumnMeta| {
        size_of::<ColumnMeta>()
            + c.name.len()
            + c.string_cycle.capacity() * size_of::<Vec<u8>>()
            + c.string_cycle.iter().map(Vec::capacity).sum::<usize>()
            + c.string_marks
                .iter()
                .map(|mark| size_of_val(mark) + size_of_val(mark.offsets.as_slice()))
                .sum::<usize>()
            + c.streams
                .iter()
                .map(|s| size_of::<StreamMeta>() + s.path.len())
                .sum::<usize>()
    };
    size_of::<Entry>()
        + size_of::<PartMeta>()
        + size_of_val(meta.granule_ends.as_deref().unwrap_or_default())
        + meta
            .primary_pages
            .iter()
            .map(|page| std::mem::size_of_val(page) + index_bytes(&page.first))
            .sum::<usize>()
        + meta
            .indexes
            .iter()
            .map(|index| std::mem::size_of_val(index) + index.invalid.capacity() * size_of::<u64>())
            .sum::<usize>()
        + meta
            .key_columns
            .iter()
            .map(|name| size_of::<String>() + name.len())
            .sum::<usize>()
        + meta.columns.iter().map(column).sum::<usize>()
}

/** The bytes a mask holds: about its serialized size, which is how Roaring keeps it. */
fn mask_bytes(mask: &RoaringTreemap) -> usize {
    size_of::<Entry>() + size_of::<RoaringTreemap>() + mask.serialized_size()
}

/** The bytes a primary index holds: its values, and what they hold on the heap. */
fn index_bytes(index: &[Value]) -> usize {
    index.iter().map(value_bytes).sum()
}

/**
 * Where the parts of one table are read from: its files, with their records and masks
 * through the database's [`PartCache`].
 *
 * # Examples
 *
 * ```ignore
 * let source = PartSource::new(ctx.files(), table_id);
 * let part = source.open(entry.name, &table, &key)?;
 * let mask = source.mask(&entry)?;
 * ```
 */
pub struct PartSource<'f> {
    files: &'f dyn FileStore,
    cache: Arc<PartCache>,
    table_id: u128,
    overlay: Option<Arc<crate::tx::TxOverlay>>,
    metrics: Option<Arc<ScanMetrics>>,
}

impl<'f> PartSource<'f> {
    /** The parts of table `table_id` in `files`, the database's. */
    pub fn new(files: &'f dyn FileStore, table_id: u128) -> PartSource<'f> {
        PartSource {
            files,
            cache: files.caches().get::<PartCache>(),
            table_id,
            overlay: None,
            metrics: None,
        }
    }

    /** Attach a transaction-local read overlay (staged parts, masks, and patches). */
    pub(crate) fn with_overlay(
        files: &'f dyn FileStore,
        table_id: u128,
        overlay: Option<Arc<crate::tx::TxOverlay>>,
    ) -> PartSource<'f> {
        PartSource {
            files,
            cache: files.caches().get::<PartCache>(),
            table_id,
            overlay,
            metrics: None,
        }
    }

    /** Attach an optional per-scan telemetry collector propagated to every opened reader. */
    pub(crate) fn with_metrics(mut self, metrics: Option<Arc<ScanMetrics>>) -> Self {
        self.metrics = metrics;
        self
    }

    /** Set or replace the per-scan telemetry collector in place. */
    pub(crate) fn set_metrics(&mut self, metrics: Option<Arc<ScanMetrics>>) {
        self.metrics = metrics;
    }

    /** Whether `name` carries any uncommitted transaction delete mask or sparse patch. */
    pub(crate) fn has_tx_changes(&self, name: PartName) -> bool {
        self.overlay
            .as_ref()
            .and_then(|ov| ov.parts.get(&name))
            .is_some_and(|p| p.tx_mask.is_some() || p.tx_patch.is_some())
    }

    /** Whether `name` carries an uncommitted transaction sparse patch. */
    pub(crate) fn has_tx_patch(&self, name: PartName) -> bool {
        self.overlay
            .as_ref()
            .and_then(|ov| ov.parts.get(&name))
            .is_some_and(|p| p.tx_patch.is_some())
    }

    /** The files the parts are in: the database's. */
    pub fn files(&self) -> &'f dyn FileStore {
        self.files
    }

    /** The process budget shared by this database's part cache and maintenance work. */
    pub fn memory(&self) -> MemoryTracker {
        self.cache.memory()
    }

    /**
     * The `meta` record of the part `name`, through the cache.
     *
     * # Errors
     *
     * Those of [`PartMeta::read`].
     */
    pub fn meta(&self, name: PartName) -> Result<Arc<PartMeta>> {
        if let Some(ov) = self.overlay.as_ref().and_then(|o| o.parts.get(&name))
            && let Some(meta) = &ov.staged_meta
        {
            return Ok(Arc::clone(meta));
        }
        let dir = part_dir(self.table_id, &name.to_string());
        self.cache
            .meta_with_metrics((self.table_id, name), self.metrics.as_deref(), || {
                PartMeta::read(self.files, &dir)
            })
    }

    /**
     * Open the part `name` of `table`, whose sorting key is `key`.
     *
     * # Errors
     *
     * The errors of reading the metadata or checking it against the table.
     */
    pub fn open(&self, name: PartName, table: &TableDef, key: &Key) -> Result<PartReader<'f>> {
        if let Some(ov) = self.overlay.as_ref().and_then(|o| o.parts.get(&name)) {
            if let (Some(tmp_dir), Some(meta)) = (&ov.tmp_dir, &ov.staged_meta) {
                let dir: Arc<str> = Arc::from(part_dir(self.table_id, tmp_dir));
                meta.check(table, key, &dir)?;
                let mut reader = PartReader::staged_arc(self.files, dir, Arc::clone(meta))
                    .with_metrics(self.metrics.clone());
                if ov.tx_patch.is_some() {
                    reader = reader.with_tx_overlay(Arc::clone(ov));
                }
                return Ok(reader);
            }
            let (dir, meta) = self.checked(name, table, key)?;
            let mut reader = PartReader::from_checked(
                self.files,
                dir,
                meta,
                self.cache.clone(),
                (self.table_id, name),
            )
            .with_metrics(self.metrics.clone());
            if ov.tx_patch.is_some() {
                reader = reader.with_tx_overlay(Arc::clone(ov));
            }
            return Ok(reader);
        }
        let (dir, meta) = self.checked(name, table, key)?;
        Ok(PartReader::from_checked(
            self.files,
            dir,
            meta,
            self.cache.clone(),
            (self.table_id, name),
        )
        .with_metrics(self.metrics.clone()))
    }

    /** Tasks in one span share both the immutable part and the table definition used to check it. */
    pub(crate) fn open_shared(
        &self,
        name: PartName,
        table: &TableDef,
        key: &Key,
        shared: &SharedFiles,
        span: usize,
    ) -> Result<PartReader<'f>> {
        if let Some(ov) = self.overlay.as_ref().and_then(|o| o.parts.get(&name)) {
            if let (Some(tmp_dir), Some(meta)) = (&ov.tmp_dir, &ov.staged_meta) {
                let dir: Arc<str> = Arc::from(part_dir(self.table_id, tmp_dir));
                meta.check(table, key, &dir)?;
                let mut reader = PartReader::staged_arc(self.files, dir, Arc::clone(meta))
                    .with_metrics(self.metrics.clone());
                if ov.tx_patch.is_some() {
                    reader = reader.with_tx_overlay(Arc::clone(ov));
                }
                return Ok(reader);
            }
            let (dir, meta) = shared.spans[span]
                .header
                .get_or_init(|| self.checked(name, table, key))
                .clone()?;
            let mut reader = PartReader::from_checked(
                self.files,
                dir,
                meta,
                self.cache.clone(),
                (self.table_id, name),
            )
            .with_metrics(self.metrics.clone());
            if ov.tx_patch.is_some() {
                reader = reader.with_tx_overlay(Arc::clone(ov));
            }
            return Ok(reader);
        }
        let (dir, meta) = shared.spans[span]
            .header
            .get_or_init(|| self.checked(name, table, key))
            .clone()?;
        Ok(PartReader::from_checked(
            self.files,
            dir,
            meta,
            self.cache.clone(),
            (self.table_id, name),
        )
        .with_metrics(self.metrics.clone()))
    }

    fn checked(
        &self,
        name: PartName,
        table: &TableDef,
        key: &Key,
    ) -> Result<(Arc<str>, Arc<PartMeta>)> {
        let dir = part_dir(self.table_id, &name.to_string());
        let meta =
            self.cache
                .meta_with_metrics((self.table_id, name), self.metrics.as_deref(), || {
                    PartMeta::read(self.files, &dir)
                })?;
        meta.check(table, key, &dir)?;
        Ok((Arc::from(dir), meta))
    }

    /**
     * The delete mask of `part`; `None` when no row of it is removed.
     *
     * # Errors
     *
     * Those of [`read_mask`]: the file is missing or damaged, or does not hold what the
     * entry says.
     */
    pub fn mask(&self, part: &PartEntry) -> Result<Option<Arc<RoaringTreemap>>> {
        if let Some(ov) = self.overlay.as_ref().and_then(|o| o.parts.get(&part.name)) {
            if ov.tmp_dir.is_some() {
                return Ok(ov.tx_mask.clone());
            }
            if let Some(tx_mask) = &ov.tx_mask {
                if ov.base_deleted == 0 {
                    return Ok(Some(Arc::clone(tx_mask)));
                }
                if let Some(merged) = ov.merged_mask.get() {
                    return Ok(Some(Arc::clone(merged)));
                }
                let path = format!(
                    "{}/{MASK_FILE}",
                    part_dir(self.table_id, &part.name.to_string())
                );
                let base = self.cache.mask_with_metrics(
                    (self.table_id, part.name),
                    self.metrics.as_deref(),
                    || read_mask(self.files, &path, part.rows, ov.base_deleted),
                )?;
                let mut combined = &*base | &**tx_mask;
                combined.optimize();
                let arc = Arc::new(combined);
                let _ = ov.merged_mask.set(Arc::clone(&arc));
                return Ok(Some(arc));
            }
        }
        if part.deleted == 0 {
            return Ok(None);
        }
        let path = format!(
            "{}/{MASK_FILE}",
            part_dir(self.table_id, &part.name.to_string())
        );
        self.cache
            .mask_with_metrics((self.table_id, part.name), self.metrics.as_deref(), || {
                read_mask(self.files, &path, part.rows, part.deleted)
            })
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /** A record of `columns` columns with no streams. */
    fn meta(columns: usize) -> PartMeta {
        PartMeta {
            rows: 1,
            key_stats: Default::default(),
            granularity: 1,
            granule_ends: None,
            granules: 1,
            deleted: 0,
            bytes: 0,
            modified: 0,
            patch_bytes: 0,
            indexes: Vec::new(),
            key_columns: vec!["k".to_string()],
            primary_len: 1,
            primary_bytes: 1,
            primary_pages: Vec::new(),
            min_key: vec![Value::Int64(1)],
            max_key: vec![Value::Int64(1)],
            partition: Default::default(),
            columns: (0..columns)
                .map(|position| ColumnMeta {
                    name: format!("c{position}"),
                    ty: coordinator_types::DataType::Int64,
                    expired: false,
                    marks_bytes: 0,
                    bounds: None,
                    bound_rows: None,
                    string_cycle: Vec::new(),
                    string_marks: Vec::new(),
                    streams: Vec::new(),
                })
                .collect(),
            ttl: Default::default(),
        }
    }

    fn part(block: u64) -> PartKey {
        (7, PartName::new_block(block))
    }

    #[test]
    fn records_are_read_once_and_kept() {
        let cache = PartCache::default();
        let first = cache.meta(part(1), || Ok(meta(2))).unwrap();
        let again = cache.meta(part(1), || panic!("read again")).unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        let index = cache
            .primary_index(part(1), &first, || Ok(vec![Value::Int64(5)]))
            .unwrap();
        let again = cache
            .primary_index(part(1), &first, || panic!("read again"))
            .unwrap();
        assert!(Arc::ptr_eq(&index, &again));
        assert_eq!(cache.usage(), (1, meta_bytes(&first) + index_bytes(&index)));
    }

    #[test]
    fn an_evicted_page_load_cannot_overwrite_its_replacement() {
        let cache = PartCache::default();
        let key = part(1);
        let page = |n| IndexPage::Keys(Arc::from([Value::Int64(n)]));
        cache
            .page(key, None, 0, || {
                cache.evict(key.0, key.1);
                cache.page(key, None, 0, || Ok(page(2)))?;
                Ok(page(1))
            })
            .unwrap();
        let IndexPage::Keys(keys) = cache.page(key, None, 0, || panic!("read again")).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(keys.as_ref(), &[Value::Int64(2)]);
    }

    #[test]
    fn a_failed_read_keeps_nothing() {
        let cache = PartCache::default();
        let err = cache
            .meta(part(1), || Err(coordinator_types::Error::format("bad")))
            .unwrap_err();
        assert_eq!(err.error_code(), coordinator_types::ErrorCode::FormatError);
        assert_eq!(cache.usage(), (0, 0));
        let record = cache.meta(part(1), || Ok(meta(1))).unwrap();
        assert!(
            cache
                .primary_index(part(1), &record, || Err(coordinator_types::Error::format(
                    "bad"
                )))
                .is_err()
        );
        assert_eq!(cache.usage(), (1, meta_bytes(&record)));
    }

    #[test]
    fn the_least_recently_used_parts_go_first() {
        let size = meta_bytes(&meta(1));
        let files = coordinator_files::MemFiles::new();
        let engine = crate::MergeColumnsEngine::with_part_cache_bytes(3 * size);
        let cache = engine.part_cache(&files);
        for block in 1..=3 {
            cache.meta(part(block), || Ok(meta(1))).unwrap();
        }
        cache.meta(part(1), || panic!("held")).unwrap(); // 2 is now the least recent
        cache.meta(part(4), || Ok(meta(1))).unwrap();
        assert_eq!(cache.usage(), (3, 3 * size));
        let mut read = false;
        cache
            .meta(part(2), || {
                read = true;
                Ok(meta(1))
            })
            .unwrap();
        assert!(read, "part 2 was dropped");
        for block in [1, 4] {
            cache
                .meta(part(block), || panic!("part {block} is held"))
                .unwrap();
        }
    }

    #[test]
    fn the_process_budget_bypasses_or_releases_cached_records() {
        let tiny = MemoryTracker::new_server(1);
        let cache = PartCache::with_memory(usize::MAX, tiny.clone());
        cache.meta(part(1), || Ok(meta(1))).unwrap();
        assert_eq!(cache.usage().0, 0, "an optional cache is bypassed");
        assert_eq!(tiny.used(), 0);

        let server = MemoryTracker::new_server(100_000);
        let cache = PartCache::with_memory(usize::MAX, server.clone());
        cache.meta(part(1), || Ok(meta(1))).unwrap();
        assert_eq!(cache.usage().0, 1);
        assert_eq!(server.used(), meta_bytes(&meta(1)) as u64);
        cache.evict_table(7);
        assert_eq!(server.used(), 0);
    }

    #[test]
    fn a_record_larger_than_the_cache_is_not_kept() {
        let cache = PartCache::with_capacity(meta_bytes(&meta(1)));
        cache.meta(part(1), || Ok(meta(1))).unwrap();
        let big = cache.meta(part(2), || Ok(meta(50))).unwrap();
        assert_eq!(big.columns.len(), 50, "returned all the same");
        assert_eq!(
            cache.usage().0,
            0,
            "the large record pushed out the small one and itself"
        );
        let record = cache.meta(part(3), || Ok(meta(1))).unwrap();
        let index = cache
            .primary_index(part(3), &record, || {
                Ok(vec![Value::string("x".repeat(1000))])
            })
            .unwrap();
        assert_eq!(index.len(), 1);
        assert_eq!(cache.usage(), (0, 0));
    }

    #[test]
    fn evicted_parts_are_read_again() {
        let cache = PartCache::default();
        let record = cache.meta(part(1), || Ok(meta(1))).unwrap();
        cache.meta(part(2), || Ok(meta(1))).unwrap();
        cache.evict(7, PartName::new_block(1));
        assert_eq!(cache.usage(), (1, meta_bytes(&record)));
        // An index asked for after its record left is kept with that record.
        cache
            .primary_index(part(1), &record, || Ok(vec![Value::Int64(1)]))
            .unwrap();
        cache
            .meta(part(1), || panic!("held with its index"))
            .unwrap();
        cache.evict(8, PartName::new_block(2));
        assert_eq!(cache.usage().0, 2, "another table's part is another part");
        cache.evict_table(7);
        assert_eq!(cache.usage(), (0, 0));
    }

    #[test]
    fn masks_are_kept_by_part() {
        let cache = PartCache::default();
        let v1 = cache
            .mask(part(1), || Ok(RoaringTreemap::from_iter([3u64])))
            .unwrap();
        let again = cache.mask(part(1), || panic!("read again")).unwrap();
        assert!(Arc::ptr_eq(&v1, &again));
        let v2 = cache
            .mask(
                (
                    7,
                    PartName {
                        mutation: 2,
                        ..PartName::new_block(1)
                    },
                ),
                || Ok(RoaringTreemap::from_iter([3u64, 4])),
            )
            .unwrap();
        assert_eq!(v2.len(), 2, "another version is another part");
        // A part's records and its mask are separate entries.
        cache.meta(part(1), || Ok(meta(1))).unwrap();
        assert_eq!(cache.usage().0, 3);
        cache.evict(7, PartName::new_block(1));
        assert_eq!(cache.usage(), (1, mask_bytes(&v2)));
        let mut read = false;
        cache
            .mask(part(1), || {
                read = true;
                Ok(RoaringTreemap::new())
            })
            .unwrap();
        assert!(read, "an evicted mask is read again");
    }

    #[test]
    fn a_mask_larger_than_its_share_is_not_kept() {
        let mask = RoaringTreemap::from_iter((0..100_000u64).step_by(2));
        let cache = PartCache::with_capacity(4 * mask_bytes(&mask));
        cache.mask(part(1), || Ok(mask.clone())).unwrap();
        assert_eq!(cache.usage().0, 1, "a mask of exactly its share is kept");
        let larger: RoaringTreemap = mask.iter().chain([1 << 40]).collect();
        cache.mask(part(2), || Ok(larger.clone())).unwrap();
        assert_eq!(
            cache.usage(),
            (1, mask_bytes(&mask)),
            "a larger one pushes nothing out"
        );
        let mut read = false;
        cache
            .mask(part(2), || {
                read = true;
                Ok(larger)
            })
            .unwrap();
        assert!(read, "and is read again");
    }
}
