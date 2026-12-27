/*!
 * Engine-neutral search contracts for cluster-wide BM25 IDF scoring and two-phase
 * late payload materialization across pinned table snapshots.
 *
 * Storage engines implement [`StorageTable::bm25_term_stats`](crate::StorageTable::bm25_term_stats)
 * and [`StorageTable::pin_search_snapshot`](crate::StorageTable::pin_search_snapshot) without
 * leaking engine-specific types into planning, execution, or cluster coordination.
 */

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use coordinator_catalog::TableDef;
use coordinator_columns::Block;
use coordinator_types::{Error, ErrorCode, Result};

use crate::RowLocator;

/** Maximum number of concurrently pinned search snapshot leases retained per node. */
pub const MAX_ACTIVE_SEARCH_SNAPSHOTS: usize = 256;
/** Minimum lease TTL allowed for remote Phase-1/Phase-2 search snapshots. */
pub const MIN_SEARCH_SNAPSHOT_TTL: Duration = Duration::from_secs(1);
/** Default lease TTL for pinned search snapshots when no tighter query deadline applies. */
pub const DEFAULT_SEARCH_SNAPSHOT_TTL: Duration = Duration::from_secs(30);
/** Hard upper bound on a single pinned search snapshot lease TTL. */
pub const MAX_SEARCH_SNAPSHOT_TTL: Duration = Duration::from_secs(30);

/**
 * Clamp a wire-supplied snapshot lease TTL in milliseconds to the safe server bounds
 * (`MIN_SEARCH_SNAPSHOT_TTL..=MAX_SEARCH_SNAPSHOT_TTL`).
 *
 * # Returns
 *
 * A bounded [`Duration`] between 1 second and 30 seconds inclusive.
 */
#[inline]
pub fn clamp_search_snapshot_ttl(ttl_ms: u64) -> Duration {
    Duration::from_millis(ttl_ms).clamp(MIN_SEARCH_SNAPSHOT_TTL, MAX_SEARCH_SNAPSHOT_TTL)
}

/**
 * Aggregated BM25 corpus statistics for one full-text index and query term set.
 *
 * All counts are additive across storage segments and cluster shards so the coordinator can sum
 * per-shard statistics into a single cluster-wide corpus view before Phase-1 scoring.
 *
 * # Examples
 *
 * ```
 * use std::collections::BTreeMap;
 * use coordinator_storage::Bm25TermStats;
 *
 * let mut shard_a = Bm25TermStats {
 *     total_docs: 10,
 *     total_field_tokens: 120,
 *     term_doc_freqs: BTreeMap::from([("rust".to_owned(), 3)]),
 * };
 * let shard_b = Bm25TermStats {
 *     total_docs: 20,
 *     total_field_tokens: 280,
 *     term_doc_freqs: BTreeMap::from([("rust".to_owned(), 7)]),
 * };
 * shard_a.merge_from(&shard_b);
 * shard_a.clamp_invariants();
 * assert_eq!(shard_a.total_docs, 30);
 * assert_eq!(shard_a.total_field_tokens, 400);
 * assert_eq!(shard_a.term_doc_freqs.get("rust"), Some(&10));
 * ```
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bm25TermStats {
    /** Total indexed documents (`N`) across participating segments/shards. */
    pub total_docs: u64,
    /** Total indexed tokens across the target text field (`sum(|d|)`). */
    pub total_field_tokens: u64,
    /** Document frequency (`df(t)`) for each unique analyzed query term `t`. */
    pub term_doc_freqs: BTreeMap<String, u64>,
}

impl Bm25TermStats {
    /**
     * Merge another shard or segment contribution into `self` with saturating arithmetic.
     */
    pub fn merge_from(&mut self, other: &Self) {
        self.total_docs = self.total_docs.saturating_add(other.total_docs);
        self.total_field_tokens = self
            .total_field_tokens
            .saturating_add(other.total_field_tokens);
        for (term, &df) in &other.term_doc_freqs {
            let entry = self.term_doc_freqs.entry(term.clone()).or_insert(0);
            *entry = entry.saturating_add(df);
        }
    }

    /**
     * Clamp every `df(t)` to `total_docs` so IDF arithmetic and full-text scorer assertions
     * never encounter `df(t) > N`.
     */
    pub fn clamp_invariants(&mut self) {
        for df in self.term_doc_freqs.values_mut() {
            if *df > self.total_docs {
                *df = self.total_docs;
            }
        }
    }

    /**
     * Average document length (`avgdl`), guarded against division by zero and overflow.
     *
     * # Returns
     *
     * `0.0` when `total_docs == 0`, otherwise `total_field_tokens.max(1) / total_docs`.
     */
    pub fn avg_field_len(&self) -> f64 {
        if self.total_docs == 0 {
            0.0
        } else {
            self.total_field_tokens.max(1) as f64 / self.total_docs as f64
        }
    }
}

/**
 * Map of cluster-wide BM25 corpus statistics injected into query execution when
 * `bm25_global_idf = 1`.
 *
 * Keyed by `(index_id, query_text)` and `(column_name_lowercase, query_text)` so multiple
 * BM25 branches inside one hybrid query never collide.
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bm25GlobalStats {
    /** Per-probe global statistics keyed by `(index_id, query_text)`. */
    pub by_index: BTreeMap<(u128, String), Arc<Bm25TermStats>>,
    /** Fallback lookup keyed by `(column_name_lowercase, query_text)` for planner/RPC binding. */
    pub by_column: BTreeMap<(String, String), Arc<Bm25TermStats>>,
}

impl Bm25GlobalStats {
    /** Return whether no global BM25 statistics entries are registered. */
    pub fn is_empty(&self) -> bool {
        self.by_index.is_empty() && self.by_column.is_empty()
    }

    /**
     * Look up global statistics for an index ID or column name and exact query string.
     *
     * # Returns
     *
     * Matching shared [`Bm25TermStats`], checking `(index_id, query)` first and falling back
     * to `(column_name.to_ascii_lowercase(), query)`.
     */
    pub fn lookup(
        &self,
        index_id: u128,
        column_name: Option<&str>,
        query: &str,
    ) -> Option<Arc<Bm25TermStats>> {
        if let Some(stats) = self.by_index.get(&(index_id, query.to_owned())) {
            return Some(Arc::clone(stats));
        }
        column_name.and_then(|col| {
            self.by_column
                .get(&(col.to_ascii_lowercase(), query.to_owned()))
                .cloned()
        })
    }
}

/**
 * Read-only table snapshot pinned across Phase 1 and Phase 2 of a distributed two-phase search.
 *
 * Holding this handle guarantees that every [`RowLocator`] emitted during Phase 1 continues to
 * resolve to the exact same physical row during Phase 2 regardless of concurrent inserts,
 * merges, mutations, or background compaction.
 */
pub trait PinnedTableSnapshot: Send + Sync {
    /** Table UUID owning this pinned snapshot. */
    fn table_id(&self) -> u128;

    /** Logical column definitions captured in this snapshot. */
    fn table_def(&self) -> &TableDef;

    /**
     * Materialize `columns` for the given `locators` in the exact input order.
     *
     * # Returns
     *
     * A columnar [`Block`] whose schema matches `columns` and whose row count equals
     * `locators.len()`.
     *
     * # Errors
     *
     * Returns [`ErrorCode::InternalError`] if a locator or column index is out of range for this
     * snapshot, [`ErrorCode::QueryMemoryLimitExceeded`] if `memory` is exhausted, or
     * [`ErrorCode::TimeoutExceeded`] / [`ErrorCode::QueryWasCancelled`] when `check` trips.
     */
    fn fetch_by_locators(
        &self,
        locators: &[RowLocator],
        columns: &[usize],
        memory: &coordinator_memory::MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Block>;
}

struct SnapshotLease {
    token: u64,
    #[allow(dead_code)]
    table_id: u128,
    snapshot: Arc<dyn PinnedTableSnapshot>,
    created_at: Instant,
    expires_at: Instant,
}

/**
 * Per-node bounded registry of pinned [`PinnedTableSnapshot`] leases stored in
 * `FileStore::caches()`.
 *
 * Enforces a hard capacity cap ([`MAX_ACTIVE_SEARCH_SNAPSHOTS`]) with oldest-first eviction and
 * TTL expiration so abandoned Phase-1 queries can never pin storage segments indefinitely.
 */
pub struct SearchSnapshotLeaseRegistry {
    next_token: AtomicU64,
    max_active: usize,
    leases: Mutex<HashMap<u64, SnapshotLease>>,
}

impl Default for SearchSnapshotLeaseRegistry {
    fn default() -> Self {
        Self::with_capacity(MAX_ACTIVE_SEARCH_SNAPSHOTS)
    }
}

impl SearchSnapshotLeaseRegistry {
    /**
     * Create a lease registry bounded to at most `max_active` live snapshots (at least 1).
     */
    pub fn with_capacity(max_active: usize) -> Self {
        Self {
            next_token: AtomicU64::new(1),
            max_active: max_active.max(1),
            leases: Mutex::new(HashMap::new()),
        }
    }

    /**
     * Register `snapshot` with the given `ttl` (capped at [`MAX_SEARCH_SNAPSHOT_TTL`]) and
     * return its unique nonzero lease token.
     *
     * Expired leases are swept first. If the registry is still at capacity, the oldest active
     * lease is evicted so memory and retained storage versions remain strictly bounded.
     *
     * # Returns
     *
     * Nonzero `u64` lease token (`0` is reserved to mean "no snapshot lease").
     */
    pub fn register(&self, snapshot: Arc<dyn PinnedTableSnapshot>, ttl: Duration) -> u64 {
        let now = Instant::now();
        let bounded_ttl = ttl.min(MAX_SEARCH_SNAPSHOT_TTL);
        let expires_at = now.checked_add(bounded_ttl).unwrap_or(now);
        let table_id = snapshot.table_id();
        let token = self.alloc_token();

        let mut leases = self.leases.lock().unwrap_or_else(PoisonError::into_inner);
        leases.retain(|_, lease| lease.expires_at > now);
        while leases.len() >= self.max_active {
            let oldest = leases
                .values()
                .min_by_key(|lease| (lease.created_at, lease.token))
                .map(|lease| lease.token);
            let Some(evict_token) = oldest else {
                break;
            };
            leases.remove(&evict_token);
        }
        leases.insert(
            token,
            SnapshotLease {
                token,
                table_id,
                snapshot,
                created_at: now,
                expires_at,
            },
        );
        token
    }

    /**
     * Borrow the pinned snapshot for `token` without removing the lease.
     *
     * # Errors
     *
     * Returns [`ErrorCode::SearchSnapshotExpired`] when `token` is `0`, unknown, evicted, or
     * past its expiration timestamp.
     */
    pub fn get(&self, token: u64) -> Result<Arc<dyn PinnedTableSnapshot>> {
        self.fetch_lease(token, false)
    }

    /**
     * Atomically remove and return the pinned snapshot for `token`.
     *
     * # Errors
     *
     * Returns [`ErrorCode::SearchSnapshotExpired`] when `token` is `0`, unknown, evicted, or
     * past its expiration timestamp.
     */
    pub fn take(&self, token: u64) -> Result<Arc<dyn PinnedTableSnapshot>> {
        self.fetch_lease(token, true)
    }

    /**
     * Look up `token`, optionally removing the lease atomically when `release` is `true`.
     *
     * # Errors
     *
     * Returns [`ErrorCode::SearchSnapshotExpired`] when `token` is missing or expired.
     */
    pub fn fetch_lease(&self, token: u64, release: bool) -> Result<Arc<dyn PinnedTableSnapshot>> {
        if token == 0 {
            return Err(expired_error(token));
        }
        let now = Instant::now();
        let mut leases = self.leases.lock().unwrap_or_else(PoisonError::into_inner);
        leases.retain(|_, lease| lease.expires_at > now);
        if release {
            leases
                .remove(&token)
                .map(|lease| lease.snapshot)
                .ok_or_else(|| expired_error(token))
        } else {
            leases
                .get(&token)
                .map(|lease| Arc::clone(&lease.snapshot))
                .ok_or_else(|| expired_error(token))
        }
    }

    /**
     * Idempotently release `token` and drop its pinned snapshot handle.
     *
     * # Returns
     *
     * `true` if an active lease with `token` was present and removed, `false` otherwise.
     */
    pub fn release(&self, token: u64) -> bool {
        let now = Instant::now();
        let mut leases = self.leases.lock().unwrap_or_else(PoisonError::into_inner);
        leases.retain(|_, lease| lease.expires_at > now);
        leases.remove(&token).is_some()
    }

    /** Remove all expired leases immediately and return how many were dropped. */
    pub fn sweep_expired(&self) -> usize {
        let now = Instant::now();
        let mut leases = self.leases.lock().unwrap_or_else(PoisonError::into_inner);
        let before = leases.len();
        leases.retain(|_, lease| lease.expires_at > now);
        before.saturating_sub(leases.len())
    }

    /** Number of currently registered leases (sweeping expired entries first). */
    pub fn len(&self) -> usize {
        let now = Instant::now();
        let mut leases = self.leases.lock().unwrap_or_else(PoisonError::into_inner);
        leases.retain(|_, lease| lease.expires_at > now);
        leases.len()
    }

    /** Return whether no unexpired leases are active. */
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn alloc_token(&self) -> u64 {
        loop {
            let token = self.next_token.fetch_add(1, Ordering::Relaxed);
            if token != 0 {
                return token;
            }
        }
    }
}

fn expired_error(token: u64) -> Error {
    Error::new(
        ErrorCode::SearchSnapshotExpired,
        format!("search snapshot lease {token} expired or was evicted"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{ColumnDef, ConstraintDefs, StorageBinding, TableDef};
    use coordinator_columns::BlockSchema;
    use coordinator_memory::MemoryTracker;
    use coordinator_types::DataType;

    struct DummySnapshot {
        def: TableDef,
    }

    impl DummySnapshot {
        fn new(table_id: u128) -> Arc<Self> {
            let def = TableDef {
                name: "docs".to_owned(),
                columns: vec![ColumnDef::new("id", DataType::UInt64)],
                checks: Vec::new(),
                constraints: ConstraintDefs::default(),
                storage: StorageBinding {
                    table_id,
                    ..StorageBinding::default()
                },
            };
            Arc::new(Self { def })
        }
    }

    impl PinnedTableSnapshot for DummySnapshot {
        fn table_id(&self) -> u128 {
            self.def.storage.table_id
        }

        fn table_def(&self) -> &TableDef {
            &self.def
        }

        fn fetch_by_locators(
            &self,
            _locators: &[RowLocator],
            _columns: &[usize],
            _memory: &MemoryTracker,
            _check: &dyn Fn() -> Result<()>,
        ) -> Result<Block> {
            let schema = Arc::new(BlockSchema::new(Vec::new()));
            Block::new(schema, Vec::new(), 0)
        }
    }

    #[test]
    fn bm25_term_stats_merge_and_clamp() {
        let mut a = Bm25TermStats {
            total_docs: 10,
            total_field_tokens: 100,
            term_doc_freqs: BTreeMap::from([("alpha".to_owned(), 12), ("beta".to_owned(), 4)]),
        };
        let b = Bm25TermStats {
            total_docs: 5,
            total_field_tokens: 50,
            term_doc_freqs: BTreeMap::from([("beta".to_owned(), 3), ("gamma".to_owned(), 20)]),
        };
        a.merge_from(&b);
        assert_eq!(a.total_docs, 15);
        assert_eq!(a.total_field_tokens, 150);
        assert_eq!(a.avg_field_len(), 10.0);
        a.clamp_invariants();
        assert_eq!(a.term_doc_freqs.get("alpha"), Some(&12));
        assert_eq!(a.term_doc_freqs.get("beta"), Some(&7));
        assert_eq!(a.term_doc_freqs.get("gamma"), Some(&15));
    }

    #[test]
    fn bm25_global_stats_lookup_by_index_and_column() {
        let stats_idx = Arc::new(Bm25TermStats {
            total_docs: 42,
            total_field_tokens: 420,
            term_doc_freqs: BTreeMap::from([("search".to_owned(), 5)]),
        });
        let stats_col = Arc::new(Bm25TermStats {
            total_docs: 99,
            total_field_tokens: 990,
            term_doc_freqs: BTreeMap::from([("search".to_owned(), 11)]),
        });
        let mut global = Bm25GlobalStats::default();
        global
            .by_index
            .insert((7, "search".to_owned()), Arc::clone(&stats_idx));
        global.by_column.insert(
            ("body".to_owned(), "search".to_owned()),
            Arc::clone(&stats_col),
        );

        assert_eq!(global.lookup(7, Some("BODY"), "search"), Some(stats_idx));
        assert_eq!(global.lookup(8, Some("BODY"), "search"), Some(stats_col));
        assert_eq!(global.lookup(8, Some("title"), "search"), None);
    }

    #[test]
    fn lease_registry_expires_and_evicts_snapshots() {
        let reg = SearchSnapshotLeaseRegistry::with_capacity(2);
        let expired_token = reg.register(DummySnapshot::new(1), Duration::ZERO);
        let err = reg.get(expired_token).err().expect("expired lease");
        assert_eq!(err.error_code(), ErrorCode::SearchSnapshotExpired);

        let t1 = reg.register(DummySnapshot::new(1), Duration::from_secs(10));
        let t2 = reg.register(DummySnapshot::new(2), Duration::from_secs(10));
        assert_eq!(reg.len(), 2);

        // Registering a 3rd lease evicts the oldest (`t1`).
        let t3 = reg.register(DummySnapshot::new(3), Duration::from_secs(10));
        assert_eq!(reg.len(), 2);
        assert_eq!(
            reg.get(t1).err().expect("evicted lease").error_code(),
            ErrorCode::SearchSnapshotExpired
        );
        assert_eq!(reg.get(t2).expect("t2 still alive").table_id(), 2);
        assert_eq!(reg.take(t2).expect("take t2").table_id(), 2);
        assert_eq!(
            reg.get(t2).err().expect("taken lease").error_code(),
            ErrorCode::SearchSnapshotExpired
        );
        assert!(reg.release(t3));
        assert!(!reg.release(t3));
        assert!(reg.is_empty());
    }

    #[test]
    fn lease_registry_handles_zero_unknown_tokens_ttl_clamping_and_empty_stats() {
        assert_eq!(clamp_search_snapshot_ttl(0), MIN_SEARCH_SNAPSHOT_TTL);
        assert_eq!(clamp_search_snapshot_ttl(500), MIN_SEARCH_SNAPSHOT_TTL);
        assert_eq!(
            clamp_search_snapshot_ttl(5_000),
            Duration::from_millis(5_000)
        );
        assert_eq!(clamp_search_snapshot_ttl(999_999), MAX_SEARCH_SNAPSHOT_TTL);

        let empty_stats = Bm25TermStats::default();
        assert_eq!(empty_stats.avg_field_len(), 0.0);
        let zero_tokens = Bm25TermStats {
            total_docs: 4,
            total_field_tokens: 0,
            term_doc_freqs: BTreeMap::new(),
        };
        assert_eq!(zero_tokens.avg_field_len(), 0.25);

        let reg = SearchSnapshotLeaseRegistry::with_capacity(4);
        assert_eq!(
            reg.get(0).err().expect("token 0 rejected").error_code(),
            ErrorCode::SearchSnapshotExpired
        );
        assert_eq!(
            reg.take(999_999)
                .err()
                .expect("unknown token rejected")
                .error_code(),
            ErrorCode::SearchSnapshotExpired
        );
        let tok = reg.register(DummySnapshot::new(7), Duration::from_secs(10));
        assert_eq!(reg.fetch_lease(tok, false).unwrap().table_id(), 7);
        assert_eq!(reg.len(), 1);
        assert_eq!(reg.fetch_lease(tok, true).unwrap().table_id(), 7);
        assert_eq!(reg.len(), 0);
        assert_eq!(
            reg.fetch_lease(tok, false)
                .err()
                .expect("released token rejected")
                .error_code(),
            ErrorCode::SearchSnapshotExpired
        );
    }
}
