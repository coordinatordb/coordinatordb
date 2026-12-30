/*!
 * Persistent, 16-sharded local disk block cache ([`LocalBlockCache`]) for immutable remote blobs.
 *
 * Features:
 * - Fixed-size aligned chunks (default `1 MiB`) keyed by `(blob_id, chunk_index)`.
 * - 16-sharded LRU eviction bounded by `max_size`.
 * - Single-flight deduplication so parallel query threads hitting the same cold chunk issue
 *   exactly one HTTP Range GET.
 * - Range coalescing so a multi-chunk sequential read issues one contiguous HTTP Range GET
 *   (up to 8 chunks per request) instead of N small requests.
 * - Optional write-through population for newly uploaded parts and CRC32C self-healing.
 */

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use bytes::Bytes;
use coordinator_files::{ObjectCacheConfig, StorageCacheStats};
use coordinator_types::{Error, ErrorCode, Result};

use crate::backend::{BackendMetricsSnapshot, ObjectBackend};

const CACHE_SHARDS: usize = 16;
const MAX_COALESCE_CHUNKS: u64 = 8;
const BLOCK_HEADER_BYTES: usize = 4;
const BLOCK_SIZE_MARKER: &str = "block_size";

static NEXT_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/** Immutable cache key addressing one aligned block of one remote blob. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub blob_id: u128,
    pub chunk_index: u64,
}

impl CacheKey {
    fn shard_index(self) -> usize {
        let mix = (self.blob_id as u64)
            ^ ((self.blob_id >> 64) as u64).rotate_left(17)
            ^ self.chunk_index.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        (mix as usize) % CACHE_SHARDS
    }

    fn relative_path(self) -> String {
        let hex = format!("{:032x}", self.blob_id);
        let dir = &hex[..2];
        format!("b/{dir}/{hex}_{}.blk", self.chunk_index)
    }
}

#[derive(Debug, Clone, Copy)]
struct ShardEntry {
    payload_len: u64,
    crc32c: u32,
}

#[derive(Debug, Default)]
struct CacheShard {
    entries: HashMap<CacheKey, ShardEntry>,
    order: VecDeque<CacheKey>,
    used_bytes: u64,
}

enum InFlightOutcome {
    Pending,
    Ready(Bytes),
    Failed(String),
}

struct InFlightSlot {
    state: Mutex<InFlightOutcome>,
    ready: Condvar,
}

impl InFlightSlot {
    fn new() -> Self {
        Self {
            state: Mutex::new(InFlightOutcome::Pending),
            ready: Condvar::new(),
        }
    }

    fn finish_ok(&self, data: Bytes) {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = InFlightOutcome::Ready(data);
        self.ready.notify_all();
    }

    fn finish_err(&self, msg: String) {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = InFlightOutcome::Failed(msg);
        self.ready.notify_all();
    }

    fn wait(&self) -> Result<Bytes> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            match &*guard {
                InFlightOutcome::Pending => {
                    guard = self
                        .ready
                        .wait(guard)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                InFlightOutcome::Ready(bytes) => return Ok(bytes.clone()),
                InFlightOutcome::Failed(msg) => {
                    return Err(Error::new(ErrorCode::ObjectStorageError, msg.clone()));
                }
            }
        }
    }
}

/** Persistent local NVMe/SSD block cache sitting in front of [`ObjectBackend`]. */
pub struct LocalBlockCache {
    root: PathBuf,
    max_bytes: u64,
    shard_limit: u64,
    block_size: u64,
    write_through: bool,
    verify_checksums: bool,
    shards: [Mutex<CacheShard>; CACHE_SHARDS],
    inflight: Mutex<HashMap<CacheKey, Arc<InFlightSlot>>>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    single_flight_dedups: AtomicU64,
}

impl LocalBlockCache {
    /**
     * Open or create a persistent local block cache according to `cfg`, scanning any
     * previously cached blocks so warm data survives server restarts.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if the cache directory cannot be created.
     */
    pub fn open(cfg: &ObjectCacheConfig) -> Result<Self> {
        if cfg.max_size > 0 && cfg.block_size == 0 {
            return Err(Error::new(
                ErrorCode::ConfigurationError,
                "object cache block_size must be greater than zero when cache is enabled",
            ));
        }
        fs::create_dir_all(cfg.path.join("b")).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "cannot create object cache directory {}: {err}",
                    cfg.path.display()
                ),
            )
        })?;
        if cfg.max_size > 0 {
            reconcile_block_size_marker(&cfg.path, cfg.block_size)?;
        }

        let shard_limit = if cfg.max_size == 0 {
            0
        } else {
            (cfg.max_size / CACHE_SHARDS as u64).max(cfg.block_size)
        };

        let cache = Self {
            root: cfg.path.clone(),
            max_bytes: cfg.max_size,
            shard_limit,
            block_size: cfg.block_size,
            write_through: cfg.write_through,
            verify_checksums: cfg.verify_checksums,
            shards: std::array::from_fn(|_| Mutex::new(CacheShard::default())),
            inflight: Mutex::new(HashMap::new()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            single_flight_dedups: AtomicU64::new(0),
        };
        cache.hydrate_from_disk();
        Ok(cache)
    }

    /** Root directory of this local block cache. */
    pub fn directory(&self) -> &Path {
        &self.root
    }

    /** Whether caching is active (`max_bytes > 0`). */
    pub const fn enabled(&self) -> bool {
        self.max_bytes > 0
    }

    /** Whether newly written blobs should be inserted into the cache immediately. */
    pub const fn write_through(&self) -> bool {
        self.write_through && self.max_bytes > 0
    }

    /** Lock-free point-in-time `(hits, misses)` snapshot for query profiling. */
    #[inline]
    pub fn hit_miss_counters(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }

    /**
     * Read exact bytes `[offset, offset + dst.len())` of immutable remote blob `blob_id`,
     * serving hits from local SSD and coalescing consecutive misses into single Range GETs.
     */
    pub fn read_exact_at(
        &self,
        blob_id: u128,
        remote_key: &str,
        blob_size: u64,
        offset: u64,
        dst: &mut [u8],
        backend: &ObjectBackend,
    ) -> Result<()> {
        if dst.is_empty() {
            return Ok(());
        }
        let end = offset
            .checked_add(dst.len() as u64)
            .ok_or_else(|| Error::format("object read offset overflow"))?;
        if end > blob_size {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "remote object {remote_key} ends at byte {blob_size}, before requested {} bytes at {offset}",
                    dst.len()
                ),
            ));
        }

        if !self.enabled() {
            self.misses.fetch_add(1, Ordering::Relaxed);
            let bytes = backend.get_range(remote_key, offset..end)?;
            if bytes.len() != dst.len() {
                return Err(Error::new(
                    ErrorCode::ObjectStorageError,
                    format!(
                        "short remote range read for {remote_key}: expected {}, got {}",
                        dst.len(),
                        bytes.len()
                    ),
                ));
            }
            dst.copy_from_slice(&bytes);
            return Ok(());
        }

        let first_chunk = offset / self.block_size;
        let last_chunk = (end - 1) / self.block_size;

        let mut chunk = first_chunk;
        while chunk <= last_chunk {
            let key = CacheKey {
                blob_id,
                chunk_index: chunk,
            };
            let expected_chunk_len =
                (blob_size - chunk * self.block_size).min(self.block_size) as usize;
            if let Some(chunk_bytes) = self.try_read_cached(key, expected_chunk_len) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                copy_chunk_into_dst(chunk, self.block_size, offset, dst, &chunk_bytes);
                chunk += 1;
                continue;
            }

            // Check if another worker is already fetching this exact chunk (single-flight).
            if let Some(slot) = self.lookup_inflight(key) {
                self.single_flight_dedups.fetch_add(1, Ordering::Relaxed);
                let chunk_bytes = slot.wait()?;
                if chunk_bytes.len() != expected_chunk_len {
                    return Err(Error::new(
                        ErrorCode::ObjectStorageError,
                        format!(
                            "short remote chunk for {remote_key} chunk {chunk}: expected {expected_chunk_len}, got {}",
                            chunk_bytes.len()
                        ),
                    ));
                }
                copy_chunk_into_dst(chunk, self.block_size, offset, dst, &chunk_bytes);
                chunk += 1;
                continue;
            }

            // Coalesce consecutive missing & non-inflight chunks up to MAX_COALESCE_CHUNKS.
            let mut span_end = chunk;
            while span_end < last_chunk && (span_end - chunk + 1) < MAX_COALESCE_CHUNKS {
                let next_key = CacheKey {
                    blob_id,
                    chunk_index: span_end + 1,
                };
                if self.contains_in_shard(next_key) || self.has_inflight(next_key) {
                    break;
                }
                span_end += 1;
            }

            let span_keys: Vec<CacheKey> = (chunk..=span_end)
                .map(|idx| CacheKey {
                    blob_id,
                    chunk_index: idx,
                })
                .collect();

            // Register single-flight slots atomically for every chunk in our span.
            // Guard with RAII so any panic during the remote GET releases all waiters
            // instead of deadlocking them permanently in `InFlightSlot::wait()`.
            struct InFlightGuard<'a> {
                cache: &'a LocalBlockCache,
                claimed: Vec<(CacheKey, Arc<InFlightSlot>)>,
                completed: bool,
            }
            impl Drop for InFlightGuard<'_> {
                fn drop(&mut self) {
                    if !self.completed && !self.claimed.is_empty() {
                        self.cache
                            .release_inflight_err(&self.claimed, "remote object fetch aborted");
                    }
                }
            }
            let claimed = self.claim_inflight_span(&span_keys);
            if claimed.is_empty() {
                // Lost race to another thread for the lead chunk; retry loop to wait on it.
                continue;
            }
            let mut inflight_guard = InFlightGuard {
                cache: self,
                claimed,
                completed: false,
            };

            let actual_end = chunk + (inflight_guard.claimed.len() as u64) - 1;
            let byte_start = chunk * self.block_size;
            let byte_end = ((actual_end + 1) * self.block_size).min(blob_size);
            self.misses
                .fetch_add(inflight_guard.claimed.len() as u64, Ordering::Relaxed);

            let fetched = backend.get_range(remote_key, byte_start..byte_end);
            match fetched {
                Ok(span_bytes) => {
                    let expected_span_len = (byte_end - byte_start) as usize;
                    if span_bytes.len() != expected_span_len {
                        let msg = format!(
                            "short remote range read for {remote_key}: expected {expected_span_len}, got {}",
                            span_bytes.len()
                        );
                        self.release_inflight_err(&inflight_guard.claimed, &msg);
                        inflight_guard.completed = true;
                        return Err(Error::new(ErrorCode::ObjectStorageError, msg));
                    }
                    let mut rel = 0usize;
                    for (idx, (k, slot)) in inflight_guard.claimed.iter().enumerate() {
                        let c_idx = chunk + idx as u64;
                        let c_len =
                            (blob_size - c_idx * self.block_size).min(self.block_size) as usize;
                        let slice = span_bytes.slice(rel..rel + c_len);
                        rel += c_len;
                        self.store_chunk(*k, &slice);
                        slot.finish_ok(slice.clone());
                        copy_chunk_into_dst(c_idx, self.block_size, offset, dst, &slice);
                    }
                    self.clear_inflight_keys(&inflight_guard.claimed);
                    inflight_guard.completed = true;
                    chunk = actual_end + 1;
                }
                Err(err) => {
                    let msg = err.message().to_string();
                    self.release_inflight_err(&inflight_guard.claimed, &msg);
                    inflight_guard.completed = true;
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    /** Write-through cache population from an in-memory uploaded blob buffer. */
    pub fn populate_from_bytes(&self, blob_id: u128, data: &[u8]) {
        if !self.write_through() || data.is_empty() {
            return;
        }
        // Avoid letting a single huge merge part wipe out the entire hot working set.
        if (data.len() as u64) > (self.max_bytes / 4).max(self.block_size) {
            return;
        }
        let bs = self.block_size as usize;
        for (idx, chunk) in data.chunks(bs).enumerate() {
            let key = CacheKey {
                blob_id,
                chunk_index: idx as u64,
            };
            self.store_chunk(key, chunk);
        }
    }

    /** Write-through cache population from a staged local file. */
    pub fn populate_from_file(&self, blob_id: u128, file: &File, total_len: u64) {
        if !self.write_through() || total_len == 0 {
            return;
        }
        if total_len > (self.max_bytes / 4).max(self.block_size) {
            return;
        }
        let bs = self.block_size as usize;
        let mut buf = vec![0u8; bs];
        let mut offset = 0u64;
        let mut idx = 0u64;
        while offset < total_len {
            let to_read = (total_len - offset).min(self.block_size) as usize;
            if file.read_exact_at(&mut buf[..to_read], offset).is_err() {
                break;
            }
            self.store_chunk(
                CacheKey {
                    blob_id,
                    chunk_index: idx,
                },
                &buf[..to_read],
            );
            offset += to_read as u64;
            idx += 1;
        }
    }

    /** Drop every cached block on disk and in memory (`SYSTEM DROP FILESYSTEM CACHE`). */
    pub fn drop_all(&self) -> Result<u64> {
        let mut evicted = 0u64;
        for shard in &self.shards {
            let mut guard = shard.lock().unwrap_or_else(PoisonError::into_inner);
            evicted = evicted.saturating_add(guard.used_bytes);
            guard.entries.clear();
            guard.order.clear();
            guard.used_bytes = 0;
        }
        let blocks_dir = self.root.join("b");
        if blocks_dir.exists() {
            let _ = fs::remove_dir_all(&blocks_dir);
        }
        fs::create_dir_all(&blocks_dir).map_err(|err| {
            Error::new(
                ErrorCode::IoError,
                format!(
                    "failed to recreate cache directory {}: {err}",
                    blocks_dir.display()
                ),
            )
        })?;
        Ok(evicted)
    }

    /** Build a combined [`StorageCacheStats`] snapshot for `system.storage_cache`. */
    pub fn stats_snapshot(
        &self,
        disk_name: &str,
        backend_metrics: BackendMetricsSnapshot,
    ) -> StorageCacheStats {
        let mut used_bytes = 0u64;
        let mut entries = 0u64;
        for shard in &self.shards {
            let guard = shard.lock().unwrap_or_else(PoisonError::into_inner);
            used_bytes = used_bytes.saturating_add(guard.used_bytes);
            entries = entries.saturating_add(guard.entries.len() as u64);
        }
        StorageCacheStats {
            disk_name: disk_name.to_string(),
            cache_directory: self.root.to_string_lossy().into_owned(),
            max_bytes: self.max_bytes,
            used_bytes,
            entries,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            remote_get_requests: backend_metrics.get_requests,
            remote_get_bytes: backend_metrics.get_bytes,
            remote_put_requests: backend_metrics.put_requests,
            remote_put_bytes: backend_metrics.put_bytes,
            remote_delete_requests: backend_metrics.delete_requests,
            single_flight_dedups: self.single_flight_dedups.load(Ordering::Relaxed),
        }
    }

    fn contains_in_shard(&self, key: CacheKey) -> bool {
        let shard = self.shards[key.shard_index()]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        shard.entries.contains_key(&key)
    }

    fn try_read_cached(&self, key: CacheKey, expected_len: usize) -> Option<Bytes> {
        let meta = {
            let mut shard = self.shards[key.shard_index()]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let entry = *shard.entries.get(&key)?;
            // Touch LRU order.
            if let Some(pos) = shard.order.iter().position(|k| *k == key) {
                shard.order.remove(pos);
            }
            shard.order.push_back(key);
            entry
        };

        if meta.payload_len as usize != expected_len {
            // Cached block size does not match the expected chunk length; evict and self-heal.
            self.evict_key(key);
            return None;
        }

        let path = self.root.join(key.relative_path());
        match fs::read(&path) {
            Ok(raw) if raw.len() == BLOCK_HEADER_BYTES + expected_len => {
                let stored_crc = u32::from_be_bytes(raw[..4].try_into().expect("4 bytes"));
                let payload = &raw[4..];
                if !self.verify_checksums
                    || (stored_crc == meta.crc32c && crc32c::crc32c(payload) == stored_crc)
                {
                    return Some(Bytes::copy_from_slice(payload));
                }
                // Corrupt cache file: evict silently and self-heal from remote storage.
                self.evict_key(key);
                None
            }
            _ => {
                // Missing or truncated local cache file: evict and re-fetch transparently.
                self.evict_key(key);
                None
            }
        }
    }

    fn store_chunk(&self, key: CacheKey, payload: &[u8]) {
        if !self.enabled() || payload.is_empty() {
            return;
        }
        let crc = crc32c::crc32c(payload);
        let rel = key.relative_path();
        let final_path = self.root.join(&rel);
        if let Some(parent) = final_path.parent()
            && fs::create_dir_all(parent).is_err()
        {
            return;
        }
        let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = final_path.with_extension(format!("tmp.{seq}"));
        let write_ok = (|| -> std::io::Result<()> {
            let mut file = File::create(&tmp_path)?;
            file.write_all(&crc.to_be_bytes())?;
            file.write_all(payload)?;
            Ok(())
        })();
        if write_ok.is_err() {
            let _ = fs::remove_file(&tmp_path);
            return;
        }
        if fs::rename(&tmp_path, &final_path).is_err() {
            let _ = fs::remove_file(&tmp_path);
            return;
        }

        let payload_len = payload.len() as u64;
        let mut evicted_paths = Vec::new();
        {
            let mut shard = self.shards[key.shard_index()]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(prev) = shard.entries.insert(
                key,
                ShardEntry {
                    payload_len,
                    crc32c: crc,
                },
            ) {
                shard.used_bytes = shard.used_bytes.saturating_sub(prev.payload_len);
                if let Some(pos) = shard.order.iter().position(|k| *k == key) {
                    shard.order.remove(pos);
                }
            }
            shard.used_bytes = shard.used_bytes.saturating_add(payload_len);
            shard.order.push_back(key);

            while shard.used_bytes > self.shard_limit && shard.order.len() > 1 {
                let Some(victim) = shard.order.pop_front() else {
                    break;
                };
                if victim == key {
                    shard.order.push_back(victim);
                    break;
                }
                if let Some(removed) = shard.entries.remove(&victim) {
                    shard.used_bytes = shard.used_bytes.saturating_sub(removed.payload_len);
                    self.evictions.fetch_add(1, Ordering::Relaxed);
                    evicted_paths.push(self.root.join(victim.relative_path()));
                }
            }
        }
        for p in evicted_paths {
            let _ = fs::remove_file(p);
        }
    }

    fn evict_key(&self, key: CacheKey) {
        {
            let mut shard = self.shards[key.shard_index()]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(removed) = shard.entries.remove(&key) {
                shard.used_bytes = shard.used_bytes.saturating_sub(removed.payload_len);
            }
            if let Some(pos) = shard.order.iter().position(|k| *k == key) {
                shard.order.remove(pos);
            }
        }
        let _ = fs::remove_file(self.root.join(key.relative_path()));
    }

    fn lookup_inflight(&self, key: CacheKey) -> Option<Arc<InFlightSlot>> {
        self.inflight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .cloned()
    }

    fn has_inflight(&self, key: CacheKey) -> bool {
        self.inflight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&key)
    }

    fn claim_inflight_span(&self, keys: &[CacheKey]) -> Vec<(CacheKey, Arc<InFlightSlot>)> {
        let mut map = self.inflight.lock().unwrap_or_else(PoisonError::into_inner);
        let mut claimed = Vec::with_capacity(keys.len());
        for &key in keys {
            if map.contains_key(&key) {
                // Stop claiming at the first chunk already being fetched by another worker.
                break;
            }
            let slot = Arc::new(InFlightSlot::new());
            map.insert(key, Arc::clone(&slot));
            claimed.push((key, slot));
        }
        claimed
    }

    fn clear_inflight_keys(&self, claimed: &[(CacheKey, Arc<InFlightSlot>)]) {
        let mut map = self.inflight.lock().unwrap_or_else(PoisonError::into_inner);
        for (key, _) in claimed {
            map.remove(key);
        }
    }

    fn release_inflight_err(&self, claimed: &[(CacheKey, Arc<InFlightSlot>)], msg: &str) {
        self.clear_inflight_keys(claimed);
        for (_, slot) in claimed {
            slot.finish_err(msg.to_string());
        }
    }

    fn hydrate_from_disk(&self) {
        if !self.enabled() {
            return;
        }
        let base = self.root.join("b");
        let Ok(subdirs) = fs::read_dir(&base) else {
            return;
        };
        for sub in subdirs.flatten() {
            let Ok(files) = fs::read_dir(sub.path()) else {
                continue;
            };
            for entry in files.flatten() {
                let path = entry.path();
                let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                if name.contains(".tmp.") {
                    let _ = fs::remove_file(&path);
                    continue;
                }
                let Some(stem) = name.strip_suffix(".blk") else {
                    continue;
                };
                let Some((blob_hex, chunk_str)) = stem.split_once('_') else {
                    continue;
                };
                let (Ok(blob_id), Ok(chunk_index)) =
                    (u128::from_str_radix(blob_hex, 16), chunk_str.parse::<u64>())
                else {
                    continue;
                };
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                if meta.len() < BLOCK_HEADER_BYTES as u64 {
                    let _ = fs::remove_file(&path);
                    continue;
                }
                let payload_len = meta.len() - BLOCK_HEADER_BYTES as u64;
                if payload_len == 0 || payload_len > self.block_size {
                    let _ = fs::remove_file(&path);
                    continue;
                }
                let mut hdr = [0u8; BLOCK_HEADER_BYTES];
                let ok_hdr = File::open(&path)
                    .and_then(|f| f.read_exact_at(&mut hdr, 0))
                    .is_ok();
                if !ok_hdr {
                    let _ = fs::remove_file(&path);
                    continue;
                }
                let crc32c = u32::from_be_bytes(hdr);
                let key = CacheKey {
                    blob_id,
                    chunk_index,
                };
                let mut shard = self.shards[key.shard_index()]
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if shard.used_bytes.saturating_add(payload_len) > self.shard_limit {
                    let _ = fs::remove_file(&path);
                    continue;
                }
                shard.entries.insert(
                    key,
                    ShardEntry {
                        payload_len,
                        crc32c,
                    },
                );
                shard.order.push_back(key);
                shard.used_bytes = shard.used_bytes.saturating_add(payload_len);
            }
        }
    }
}

/**
 * Verify that the on-disk cache's persisted `block_size` matches `block_size`.
 *
 * Chunk filenames address `[chunk_index * block_size .. (chunk_index + 1) * block_size)`.
 * If the configured `block_size` changed across restarts (or the marker is missing/corrupt),
 * purge `b/` so stale chunks from a different alignment can never be served at the wrong offset.
 */
fn reconcile_block_size_marker(root: &Path, block_size: u64) -> Result<()> {
    let marker_path = root.join(BLOCK_SIZE_MARKER);
    let existing = fs::read(&marker_path)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .map(u64::from_le_bytes);
    if existing == Some(block_size) {
        return Ok(());
    }
    let blocks_dir = root.join("b");
    if blocks_dir.exists() {
        let _ = fs::remove_dir_all(&blocks_dir);
    }
    fs::create_dir_all(&blocks_dir).map_err(|err| {
        Error::new(
            ErrorCode::IoError,
            format!(
                "cannot recreate object cache directory {}: {err}",
                blocks_dir.display()
            ),
        )
    })?;
    let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = root.join(format!("{BLOCK_SIZE_MARKER}.tmp.{seq}"));
    let write_res = (|| -> std::io::Result<()> {
        let mut file = File::create(&tmp_path)?;
        file.write_all(&block_size.to_le_bytes())?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::new(
            ErrorCode::IoError,
            format!(
                "cannot write object cache block_size marker {}: {err}",
                marker_path.display()
            ),
        ));
    }
    if let Err(err) = fs::rename(&tmp_path, &marker_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::new(
            ErrorCode::IoError,
            format!(
                "cannot publish object cache block_size marker {}: {err}",
                marker_path.display()
            ),
        ));
    }
    Ok(())
}

fn copy_chunk_into_dst(
    chunk_idx: u64,
    block_size: u64,
    read_offset: u64,
    dst: &mut [u8],
    chunk_bytes: &[u8],
) {
    let chunk_start = chunk_idx * block_size;
    let chunk_end = chunk_start + chunk_bytes.len() as u64;
    let read_end = read_offset + dst.len() as u64;

    let copy_start = read_offset.max(chunk_start);
    let copy_end = read_end.min(chunk_end);
    if copy_start >= copy_end {
        return;
    }
    let src_off = (copy_start - chunk_start) as usize;
    let dst_off = (copy_start - read_offset) as usize;
    let len = (copy_end - copy_start) as usize;
    dst[dst_off..dst_off + len].copy_from_slice(&chunk_bytes[src_off..src_off + len]);
}
