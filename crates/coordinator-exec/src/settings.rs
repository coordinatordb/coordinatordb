/*!
 * [`QuerySettings`]: the query settings a statement runs with, with project-owned names
 * and  defaults and behavior. A connection keeps its own
 * (`SET name = value`), and a `SELECT` statement's
 * `SETTINGS` clause overrides them for that statement alone; the engine resolves both
 * into the value the [`Runtime`](crate::Runtime) holds while the statement runs.
 */

use coordinator_fileformat::options::FormatOptions;
use std::num::NonZeroUsize;
use std::sync::OnceLock;

/**
 * The query settings of one statement.
 *
 * # Examples
 *
 * ```
 * use coordinator_exec::QuerySettings;
 *
 * let settings = QuerySettings::default();
 * assert_eq!((settings.max_workers, settings.max_query_memory), (0, 0));
 * assert_eq!(settings.merge_min_rows_per_task, 16_384);
 * assert!(settings.workers() >= 1);
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorFilterStrategy {
    Auto,
    PreFilter,
    PostFilter,
}

impl VectorFilterStrategy {
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "auto" => Some(Self::Auto),
            "prefilter" => Some(Self::PreFilter),
            "postfilter" => Some(Self::PostFilter),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::PreFilter => "prefilter",
            Self::PostFilter => "postfilter",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuerySettings {
    /**
     * The most threads one statement reads and computes with; `0` is the machine's
     * parallelism ([`std::thread::available_parallelism`]). A
     * statement takes more than one only for a part of its plan the planner marked
     * parallel, over a table whose engine splits its scan.
     */
    pub max_workers: u64,
    /**
     * The most bytes the rows and states one statement buffers may take at once; `0` for
     * no limit, the engine's default. Over it the statement fails with
     * `QUERY_MEMORY_LIMIT_EXCEEDED` (see [`MemoryTracker`](crate::MemoryTracker)).
     */
    pub max_query_memory: u64,
    /** Query execution deadline in seconds; 0 disables it. */
    pub max_query_time: u64,
    /** Bytes ORDER BY may buffer before spilling; 0 disables external sort. */
    pub max_sort_memory: u64,
    /** Bytes GROUP BY may buffer before spilling; 0 disables external aggregation. */
    pub max_group_by_memory: u64,
    /**
     * The fewest rows one part of a parallel scan (a morsel) holds: a table of no more
     * rows is read by one thread.
     */
    pub merge_min_rows_per_task: u64,
    /**
     * Whether `ALTER TABLE ... DELETE|UPDATE` waits for its mutation: `0` returns at once,
     * and any other value waits until every part has reached it.
     */
    pub wait_for_mutations: u64,
    /**
     * Whether `DELETE FROM` waits for its mutation: `0` returns at once, and any other value
     * waits. The default is `2`.
     */
    pub wait_for_deletes: u64,
    /**
     * Whether an `ALTER TABLE` of columns waits for its mutation: `0` returns at once, and any
     * other value waits. The default is `1`.
     */
    pub wait_for_alter: u64,
    /** Whether `UPDATE` and `DELETE` without a `WHERE` clause are permitted (default `false`). */
    pub allow_unfiltered_mutations: bool,
    /** Whether system event tables include rows whose counters are zero. */
    pub system_events_show_zero_values: bool,
    /** HNSW candidate list size during one graph search; the recall/latency control. */
    pub hnsw_candidate_list_size_for_search: u64,
    /** Initial candidate oversampling before post-filtering and the global top-k. */
    pub vector_search_index_fetch_multiplier: f64,
    /** Largest LIMIT accepted for an ANN query. */
    pub max_limit_for_vector_search_queries: u64,
    /** Fixed ANN post-filter, exact pre-filter, or statistics-driven adaptive search. */
    pub vector_search_filter_strategy: VectorFilterStrategy,
    /**
     * Per-shard candidate oversampling multiplier (`1..=64`, default `2`) for distributed
     * hybrid RRF and ANN search (`ceil(limit * oversample)`).
     */
    pub distributed_search_oversample: u64,
    /**
     * Enable two-step cluster-wide BM25 IDF and `avgdl` computation across shards
     * (default `false`; zero overhead when disabled).
     */
    pub bm25_global_idf: bool,
    /**
     * Enable two-phase late payload materialization by [`RowLocator`](coordinator_storage::RowLocator)
     * during distributed search when heavy payload columns are projected (default `true`).
     */
    pub distributed_search_two_phase: bool,
    /** Session override for distributed execution mode (`auto`, `dag`, `coordinator`). */
    pub distributed_execution_mode: Option<String>,
    /** Session override for distributed JOIN mode (`auto`, `shuffle`, `broadcast`, `coordinator`). */
    pub distributed_join_mode: Option<String>,
    /** Session override for distributed GROUP BY mode (`auto`, `shuffle`, `scatter`, `coordinator`). */
    pub distributed_group_by_mode: Option<String>,
    /** Session override for inter-shard columnar compression (`lz4`, `zstd`, `none`). */
    pub cluster_compression: Option<String>,
    /** Session override for broadcast join threshold in bytes. */
    pub shuffle_broadcast_threshold_bytes: Option<u64>,
    /** Master switch enabling the Cost-Based Optimizer (CBO). */
    pub enable_cbo: bool,
    /** Enable CBO join reordering and build/probe side selection. */
    pub enable_join_reordering: bool,
    /** Enable planning and execution of runtime Bloom + Min/Max join filters. */
    pub enable_runtime_bloom_filters: bool,
    /** Maximum byte budget per runtime Bloom filter (`0` disables runtime filters). */
    pub runtime_filter_max_bytes: u64,
    /** Enable asynchronous insert buffering for eligible small INSERT statements. */
    pub async_insert: bool,
    /** Wait until the coalesced async insert batch is durably flushed before returning. */
    pub wait_for_async_insert: bool,
    /** Maximum seconds to wait for an async insert batch when `wait_for_async_insert = 1` (0 = unlimited). */
    pub wait_for_async_insert_timeout: u64,
    /** Per-bucket buffered columnar byte threshold triggering an immediate flush. */
    pub async_insert_max_data_size: u64,
    /** Maximum ms from first entry in a Collecting bucket until forced flush (0 = disabled). */
    pub async_insert_busy_timeout_ms: u64,
    /** Maximum idle ms since last entry in a Collecting bucket until flush (0 = disabled). */
    pub async_insert_stale_timeout_ms: u64,
    /** Typed input/output format options resolved for this statement. */
    pub format_options: FormatOptions,
}

/** The default of [`QuerySettings::merge_min_rows_per_task`]: two granules of 8192 rows. */
pub const DEFAULT_MERGE_MIN_ROWS_PER_TASK: u64 = 2 * 8192;
/** Default of [`QuerySettings::wait_for_async_insert_timeout`] in seconds. */
pub const DEFAULT_WAIT_FOR_ASYNC_INSERT_TIMEOUT: u64 = 120;
/** Default of [`QuerySettings::async_insert_max_data_size`] in bytes (10 MiB). */
pub const DEFAULT_ASYNC_INSERT_MAX_DATA_SIZE: u64 = 10 * 1024 * 1024;
/** Default of [`QuerySettings::async_insert_busy_timeout_ms`] in milliseconds. */
pub const DEFAULT_ASYNC_INSERT_BUSY_TIMEOUT_MS: u64 = 200;
/** Default of [`QuerySettings::async_insert_stale_timeout_ms`] in milliseconds. */
pub const DEFAULT_ASYNC_INSERT_STALE_TIMEOUT_MS: u64 = 0;
/** Default of [`QuerySettings::distributed_search_oversample`]. */
pub const DEFAULT_DISTRIBUTED_SEARCH_OVERSAMPLE: u64 = 2;
/** Maximum allowed value of [`QuerySettings::distributed_search_oversample`]. */
pub const MAX_DISTRIBUTED_SEARCH_OVERSAMPLE: u64 = 64;

impl Default for QuerySettings {
    fn default() -> QuerySettings {
        QuerySettings {
            max_workers: 0,
            max_query_memory: 0,
            max_query_time: 0,
            max_sort_memory: 0,
            max_group_by_memory: 0,
            merge_min_rows_per_task: DEFAULT_MERGE_MIN_ROWS_PER_TASK,
            wait_for_mutations: 0,
            wait_for_deletes: 2,
            wait_for_alter: 1,
            allow_unfiltered_mutations: false,
            system_events_show_zero_values: false,
            hnsw_candidate_list_size_for_search: 256,
            vector_search_index_fetch_multiplier: 1.0,
            max_limit_for_vector_search_queries: 100,
            vector_search_filter_strategy: VectorFilterStrategy::Auto,
            distributed_search_oversample: DEFAULT_DISTRIBUTED_SEARCH_OVERSAMPLE,
            bm25_global_idf: false,
            distributed_search_two_phase: true,
            distributed_execution_mode: None,
            distributed_join_mode: None,
            distributed_group_by_mode: None,
            cluster_compression: None,
            shuffle_broadcast_threshold_bytes: None,
            enable_cbo: true,
            enable_join_reordering: true,
            enable_runtime_bloom_filters: true,
            runtime_filter_max_bytes: coordinator_plan::DEFAULT_RUNTIME_FILTER_MAX_BYTES,
            async_insert: false,
            wait_for_async_insert: true,
            wait_for_async_insert_timeout: DEFAULT_WAIT_FOR_ASYNC_INSERT_TIMEOUT,
            async_insert_max_data_size: DEFAULT_ASYNC_INSERT_MAX_DATA_SIZE,
            async_insert_busy_timeout_ms: DEFAULT_ASYNC_INSERT_BUSY_TIMEOUT_MS,
            async_insert_stale_timeout_ms: DEFAULT_ASYNC_INSERT_STALE_TIMEOUT_MS,
            format_options: FormatOptions::default(),
        }
    }
}

impl QuerySettings {
    /**
     * The threads a parallel part of a statement may take: `max_workers`, or the
     * machine's parallelism when it is `0` (one when that cannot be read), read once per
     * process since the call asks the system each time.
     */
    pub fn workers(&self) -> usize {
        static CORES: OnceLock<usize> = OnceLock::new();
        match self.max_workers {
            0 => *CORES
                .get_or_init(|| std::thread::available_parallelism().map_or(1, NonZeroUsize::get)),
            n => usize::try_from(n).unwrap_or(usize::MAX),
        }
    }
}
