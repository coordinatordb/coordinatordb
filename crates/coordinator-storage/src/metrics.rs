/*!
 * Lock-free storage scan telemetry collected during `EXPLAIN ANALYZE`.
 *
 * When profiling is disabled, [`crate::ScanRequest::metrics`] is `None` and storage
 * engines perform zero atomic updates or string allocations. When profiling is active,
 * a single `Arc<ScanMetrics>` is shared across sequential and parallel scan workers so
 * every thread accumulates into one counter set using `Ordering::Relaxed`.
 */

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/**
 * Engine-neutral point-in-time snapshot of one in-memory storage engine cache.
 *
 * # Examples
 *
 * ```
 * use coordinator_storage::EngineCacheStats;
 *
 * let stats = EngineCacheStats {
 *     name: "part_cache",
 *     capacity_bytes: 64 << 20,
 *     used_bytes: 4096,
 *     entries: 3,
 *     hits: 10,
 *     misses: 3,
 *     evictions: 0,
 * };
 * assert_eq!(stats.name, "part_cache");
 * ```
 */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineCacheStats {
    /** Canonical cache identifier (for example `"part_cache"` or `"uncompressed_cache"`). */
    pub name: &'static str,
    /** Configured maximum capacity of the cache in bytes. */
    pub capacity_bytes: u64,
    /** Current bytes retained by cached entries. */
    pub used_bytes: u64,
    /** Current number of entries stored in the cache. */
    pub entries: u64,
    /** Cumulative cache hits. */
    pub hits: u64,
    /** Cumulative cache misses. */
    pub misses: u64,
    /** Cumulative LRU capacity evictions. */
    pub evictions: u64,
}

/**
 * Shared, lock-free per-scan telemetry counters populated by storage engines when
 * [`crate::ScanRequest::metrics`] is `Some`.
 *
 * All numeric counters use [`AtomicU64`] with relaxed ordering so parallel morsel
 * workers can update them without lock contention. Low-frequency metadata strings
 * (`projection_used`, `search_strategy`) use a [`Mutex`] since they are written at most
 * once per scan or layout selection rather than on any per-row path.
 *
 * # Examples
 *
 * ```
 * use coordinator_storage::ScanMetrics;
 *
 * let metrics = ScanMetrics::new();
 * metrics.add_parts_total(4);
 * metrics.add_parts_read(2);
 * metrics.add_parts_pruned_pk(2);
 * metrics.set_projection_used("by_customer");
 *
 * let snap = metrics.snapshot();
 * assert_eq!(snap.parts_total, 4);
 * assert_eq!(snap.parts_read, 2);
 * assert_eq!(snap.parts_pruned_pk, 2);
 * assert_eq!(snap.projection_used.as_deref(), Some("by_customer"));
 * ```
 */
#[derive(Debug, Default)]
pub struct ScanMetrics {
    /** Total active parts considered by the scan before pruning. */
    pub parts_total: AtomicU64,
    /** Parts actually opened and read by the scan. */
    pub parts_read: AtomicU64,
    /** Parts eliminated by partition metadata predicates before opening files. */
    pub parts_pruned_partition: AtomicU64,
    /** Parts eliminated by primary-key / sorting-key range pruning. */
    pub parts_pruned_pk: AtomicU64,
    /** Parts eliminated by data-skipping secondary indexes. */
    pub parts_pruned_index: AtomicU64,
    /** Parts eliminated by join runtime filters. */
    pub parts_pruned_runtime_filter: AtomicU64,

    /** Total granules in surviving parts before granule-level pruning. */
    pub granules_total: AtomicU64,
    /** Granules actually read from storage. */
    pub granules_read: AtomicU64,
    /** Granules eliminated by primary-key mark pruning. */
    pub granules_pruned_pk: AtomicU64,
    /** Granules eliminated by data-skipping indexes. */
    pub granules_pruned_index: AtomicU64,
    /** Granules eliminated by join runtime filters. */
    pub granules_pruned_runtime_filter: AtomicU64,
    /** Granules eliminated after PREWHERE column evaluation. */
    pub granules_pruned_prewhere: AtomicU64,

    /** Raw rows scanned from storage before PREWHERE filtering. */
    pub rows_scanned: AtomicU64,
    /** Rows surviving PREWHERE filtering. */
    pub rows_after_prewhere: AtomicU64,
    /** Rows dropped by row-level runtime filter evaluation. */
    pub rows_pruned_runtime_filter: AtomicU64,

    /** Compressed column and index bytes read from storage or cache. */
    pub bytes_compressed: AtomicU64,
    /** Uncompressed bytes decoded from storage or cache. */
    pub bytes_uncompressed: AtomicU64,

    /** Local block or mark cache hits. */
    pub cache_hits: AtomicU64,
    /** Local block or mark cache misses. */
    pub cache_misses: AtomicU64,

    /** Remote object-store requests issued by this scan. */
    pub remote_requests: AtomicU64,
    /** Bytes transferred from remote object storage. */
    pub remote_bytes_read: AtomicU64,
    /** Local disk cache hits for remote object-store segments. */
    pub remote_cache_hits: AtomicU64,
    /** Local disk cache misses for remote object-store segments. */
    pub remote_cache_misses: AtomicU64,

    /** Candidate rows examined during vector, full-text, or QBit search. */
    pub search_candidates: AtomicU64,
    /** Candidate rows exact-rescored during vector or QBit search. */
    pub search_rescored: AtomicU64,
    /** Candidate rows surviving post-search filter predicates. */
    pub search_after_filter: AtomicU64,
    /** Adaptive expansion or search rounds executed by the scan. */
    pub search_rounds: AtomicU64,

    /** Name of the projection layout selected for this scan, if any. */
    pub projection_used: Mutex<Option<String>>,
    /** Search execution strategy selected (for example `"hnsw"`, `"exact"`, `"bm25"`, `"qbit"`). */
    pub search_strategy: Mutex<Option<String>>,
}

/**
 * Immutable point-in-time snapshot of [`ScanMetrics`] suitable for `EXPLAIN ANALYZE`
 * rendering and serialization.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanMetricsSnapshot {
    pub parts_total: u64,
    pub parts_read: u64,
    pub parts_pruned_partition: u64,
    pub parts_pruned_pk: u64,
    pub parts_pruned_index: u64,
    pub parts_pruned_runtime_filter: u64,

    pub granules_total: u64,
    pub granules_read: u64,
    pub granules_pruned_pk: u64,
    pub granules_pruned_index: u64,
    pub granules_pruned_runtime_filter: u64,
    pub granules_pruned_prewhere: u64,

    pub rows_scanned: u64,
    pub rows_after_prewhere: u64,
    pub rows_pruned_runtime_filter: u64,

    pub bytes_compressed: u64,
    pub bytes_uncompressed: u64,

    pub cache_hits: u64,
    pub cache_misses: u64,

    pub remote_requests: u64,
    pub remote_bytes_read: u64,
    pub remote_cache_hits: u64,
    pub remote_cache_misses: u64,

    pub search_candidates: u64,
    pub search_rescored: u64,
    pub search_after_filter: u64,
    pub search_rounds: u64,

    pub projection_used: Option<String>,
    pub search_strategy: Option<String>,
}

impl ScanMetrics {
    /** Create a zero-initialized [`ScanMetrics`] collector. */
    pub fn new() -> Self {
        Self::default()
    }

    /** Record the selected projection layout name for this scan. */
    pub fn set_projection_used(&self, name: impl Into<String>) {
        let mut guard = self
            .projection_used
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(name.into());
    }

    /** Record the search execution strategy selected for this scan. */
    pub fn set_search_strategy(&self, strategy: impl Into<String>) {
        let mut guard = self
            .search_strategy
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = Some(strategy.into());
    }

    /** Add `n` to [`Self::parts_total`]. */
    #[inline]
    pub fn add_parts_total(&self, n: u64) {
        self.parts_total.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::parts_read`]. */
    #[inline]
    pub fn add_parts_read(&self, n: u64) {
        self.parts_read.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::parts_pruned_partition`]. */
    #[inline]
    pub fn add_parts_pruned_partition(&self, n: u64) {
        self.parts_pruned_partition.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::parts_pruned_pk`]. */
    #[inline]
    pub fn add_parts_pruned_pk(&self, n: u64) {
        self.parts_pruned_pk.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::parts_pruned_index`]. */
    #[inline]
    pub fn add_parts_pruned_index(&self, n: u64) {
        self.parts_pruned_index.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::parts_pruned_runtime_filter`]. */
    #[inline]
    pub fn add_parts_pruned_runtime_filter(&self, n: u64) {
        self.parts_pruned_runtime_filter
            .fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::granules_total`]. */
    #[inline]
    pub fn add_granules_total(&self, n: u64) {
        self.granules_total.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::granules_read`]. */
    #[inline]
    pub fn add_granules_read(&self, n: u64) {
        self.granules_read.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::granules_pruned_pk`]. */
    #[inline]
    pub fn add_granules_pruned_pk(&self, n: u64) {
        self.granules_pruned_pk.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::granules_pruned_index`]. */
    #[inline]
    pub fn add_granules_pruned_index(&self, n: u64) {
        self.granules_pruned_index.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::granules_pruned_runtime_filter`]. */
    #[inline]
    pub fn add_granules_pruned_runtime_filter(&self, n: u64) {
        self.granules_pruned_runtime_filter
            .fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::granules_pruned_prewhere`]. */
    #[inline]
    pub fn add_granules_pruned_prewhere(&self, n: u64) {
        self.granules_pruned_prewhere
            .fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::rows_scanned`]. */
    #[inline]
    pub fn add_rows_scanned(&self, n: u64) {
        self.rows_scanned.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::rows_after_prewhere`]. */
    #[inline]
    pub fn add_rows_after_prewhere(&self, n: u64) {
        self.rows_after_prewhere.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::rows_pruned_runtime_filter`]. */
    #[inline]
    pub fn add_rows_pruned_runtime_filter(&self, n: u64) {
        self.rows_pruned_runtime_filter
            .fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::bytes_compressed`]. */
    #[inline]
    pub fn add_bytes_compressed(&self, n: u64) {
        self.bytes_compressed.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::bytes_uncompressed`]. */
    #[inline]
    pub fn add_bytes_uncompressed(&self, n: u64) {
        self.bytes_uncompressed.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::cache_hits`]. */
    #[inline]
    pub fn add_cache_hits(&self, n: u64) {
        self.cache_hits.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::cache_misses`]. */
    #[inline]
    pub fn add_cache_misses(&self, n: u64) {
        self.cache_misses.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::remote_requests`]. */
    #[inline]
    pub fn add_remote_requests(&self, n: u64) {
        self.remote_requests.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::remote_bytes_read`]. */
    #[inline]
    pub fn add_remote_bytes_read(&self, n: u64) {
        self.remote_bytes_read.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::remote_cache_hits`]. */
    #[inline]
    pub fn add_remote_cache_hits(&self, n: u64) {
        self.remote_cache_hits.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::remote_cache_misses`]. */
    #[inline]
    pub fn add_remote_cache_misses(&self, n: u64) {
        self.remote_cache_misses.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::search_candidates`]. */
    #[inline]
    pub fn add_search_candidates(&self, n: u64) {
        self.search_candidates.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::search_rescored`]. */
    #[inline]
    pub fn add_search_rescored(&self, n: u64) {
        self.search_rescored.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::search_after_filter`]. */
    #[inline]
    pub fn add_search_after_filter(&self, n: u64) {
        self.search_after_filter.fetch_add(n, Ordering::Relaxed);
    }

    /** Add `n` to [`Self::search_rounds`]. */
    #[inline]
    pub fn add_search_rounds(&self, n: u64) {
        self.search_rounds.fetch_add(n, Ordering::Relaxed);
    }

    /**
     * Capture a point-in-time [`ScanMetricsSnapshot`] of all counters and metadata fields.
     *
     * # Returns
     *
     * Plain-value copy of every counter and optional metadata string.
     */
    pub fn snapshot(&self) -> ScanMetricsSnapshot {
        ScanMetricsSnapshot {
            parts_total: self.parts_total.load(Ordering::Relaxed),
            parts_read: self.parts_read.load(Ordering::Relaxed),
            parts_pruned_partition: self.parts_pruned_partition.load(Ordering::Relaxed),
            parts_pruned_pk: self.parts_pruned_pk.load(Ordering::Relaxed),
            parts_pruned_index: self.parts_pruned_index.load(Ordering::Relaxed),
            parts_pruned_runtime_filter: self.parts_pruned_runtime_filter.load(Ordering::Relaxed),

            granules_total: self.granules_total.load(Ordering::Relaxed),
            granules_read: self.granules_read.load(Ordering::Relaxed),
            granules_pruned_pk: self.granules_pruned_pk.load(Ordering::Relaxed),
            granules_pruned_index: self.granules_pruned_index.load(Ordering::Relaxed),
            granules_pruned_runtime_filter: self
                .granules_pruned_runtime_filter
                .load(Ordering::Relaxed),
            granules_pruned_prewhere: self.granules_pruned_prewhere.load(Ordering::Relaxed),

            rows_scanned: self.rows_scanned.load(Ordering::Relaxed),
            rows_after_prewhere: self.rows_after_prewhere.load(Ordering::Relaxed),
            rows_pruned_runtime_filter: self.rows_pruned_runtime_filter.load(Ordering::Relaxed),

            bytes_compressed: self.bytes_compressed.load(Ordering::Relaxed),
            bytes_uncompressed: self.bytes_uncompressed.load(Ordering::Relaxed),

            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),

            remote_requests: self.remote_requests.load(Ordering::Relaxed),
            remote_bytes_read: self.remote_bytes_read.load(Ordering::Relaxed),
            remote_cache_hits: self.remote_cache_hits.load(Ordering::Relaxed),
            remote_cache_misses: self.remote_cache_misses.load(Ordering::Relaxed),

            search_candidates: self.search_candidates.load(Ordering::Relaxed),
            search_rescored: self.search_rescored.load(Ordering::Relaxed),
            search_after_filter: self.search_after_filter.load(Ordering::Relaxed),
            search_rounds: self.search_rounds.load(Ordering::Relaxed),

            projection_used: self
                .projection_used
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            search_strategy: self
                .search_strategy
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ScanRequest;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn default_snapshot_is_zeroed() {
        let metrics = ScanMetrics::new();
        assert_eq!(metrics.snapshot(), ScanMetricsSnapshot::default());
    }

    #[test]
    fn counters_and_metadata_round_trip_in_snapshot() {
        let metrics = ScanMetrics::new();
        metrics.add_parts_total(10);
        metrics.add_parts_read(4);
        metrics.add_parts_pruned_partition(2);
        metrics.add_parts_pruned_pk(2);
        metrics.add_parts_pruned_index(1);
        metrics.add_parts_pruned_runtime_filter(1);

        metrics.add_granules_total(100);
        metrics.add_granules_read(25);
        metrics.add_granules_pruned_pk(40);
        metrics.add_granules_pruned_index(15);
        metrics.add_granules_pruned_runtime_filter(10);
        metrics.add_granules_pruned_prewhere(10);

        metrics.add_rows_scanned(50_000);
        metrics.add_rows_after_prewhere(12_000);
        metrics.add_rows_pruned_runtime_filter(3_000);

        metrics.add_bytes_compressed(128_000);
        metrics.add_bytes_uncompressed(512_000);

        metrics.add_cache_hits(18);
        metrics.add_cache_misses(7);

        metrics.add_remote_requests(3);
        metrics.add_remote_bytes_read(64_000);
        metrics.add_remote_cache_hits(2);
        metrics.add_remote_cache_misses(1);

        metrics.add_search_candidates(400);
        metrics.add_search_rescored(120);
        metrics.add_search_after_filter(50);
        metrics.add_search_rounds(2);

        metrics.set_projection_used("proj_sales_by_day");
        metrics.set_search_strategy("hnsw");

        let snap = metrics.snapshot();
        assert_eq!(snap.parts_total, 10);
        assert_eq!(snap.parts_read, 4);
        assert_eq!(snap.parts_pruned_partition, 2);
        assert_eq!(snap.parts_pruned_pk, 2);
        assert_eq!(snap.parts_pruned_index, 1);
        assert_eq!(snap.parts_pruned_runtime_filter, 1);

        assert_eq!(snap.granules_total, 100);
        assert_eq!(snap.granules_read, 25);
        assert_eq!(snap.granules_pruned_pk, 40);
        assert_eq!(snap.granules_pruned_index, 15);
        assert_eq!(snap.granules_pruned_runtime_filter, 10);
        assert_eq!(snap.granules_pruned_prewhere, 10);

        assert_eq!(snap.rows_scanned, 50_000);
        assert_eq!(snap.rows_after_prewhere, 12_000);
        assert_eq!(snap.rows_pruned_runtime_filter, 3_000);

        assert_eq!(snap.bytes_compressed, 128_000);
        assert_eq!(snap.bytes_uncompressed, 512_000);

        assert_eq!(snap.cache_hits, 18);
        assert_eq!(snap.cache_misses, 7);

        assert_eq!(snap.remote_requests, 3);
        assert_eq!(snap.remote_bytes_read, 64_000);
        assert_eq!(snap.remote_cache_hits, 2);
        assert_eq!(snap.remote_cache_misses, 1);

        assert_eq!(snap.search_candidates, 400);
        assert_eq!(snap.search_rescored, 120);
        assert_eq!(snap.search_after_filter, 50);
        assert_eq!(snap.search_rounds, 2);

        assert_eq!(snap.projection_used.as_deref(), Some("proj_sales_by_day"));
        assert_eq!(snap.search_strategy.as_deref(), Some("hnsw"));
    }

    #[test]
    fn concurrent_worker_updates_accumulate_without_loss() {
        let metrics = Arc::new(ScanMetrics::new());
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let m = Arc::clone(&metrics);
                thread::spawn(move || {
                    for _ in 0..1_000 {
                        m.add_rows_scanned(10);
                        m.add_granules_read(1);
                        m.add_cache_hits(2);
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        let snap = metrics.snapshot();
        assert_eq!(snap.rows_scanned, 40_000);
        assert_eq!(snap.granules_read, 4_000);
        assert_eq!(snap.cache_hits, 8_000);
    }

    #[test]
    fn scan_request_preserves_copy_and_default_with_metrics() {
        let default_req = ScanRequest::default();
        assert!(default_req.metrics.is_none());

        let metrics = Arc::new(ScanMetrics::new());
        let req = ScanRequest {
            metrics: Some(&metrics),
            ..ScanRequest::default()
        };
        let copied = req;
        assert!(copied.metrics.is_some());
        copied.metrics.unwrap().add_rows_scanned(42);
        assert_eq!(metrics.snapshot().rows_scanned, 42);
    }
}
