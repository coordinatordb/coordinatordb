/*!
 * Engine- and transport-neutral RPC DTOs, safety bounds, and effective settings for
 * distributed Vector, Full-Text BM25, and Hybrid RRF search.
 *
 * Keeps all wire structures decoupled from `coordinator-cli` and networking crates so
 * `coordinator-cluster` orchestrates Step A (global BM25 IDF statistics), Step B (Phase-1
 * candidate scatter), and Step D (Phase-2 late payload fetch by [`RowLocator`]) strictly
 * through [`LocalExecutor`](crate::LocalExecutor) and [`NodeTransport`](crate::NodeTransport).
 */

use std::collections::BTreeMap;
use std::sync::Arc;

use coordinator_columns::{Block, WireCompression};
use coordinator_sql::{Literal, NumberValue, Setting};
use coordinator_storage::{Bm25GlobalStats, Bm25TermStats, RowLocator};
use coordinator_types::{DataType, ExecutionIdentity};
use serde::{Deserialize, Serialize};

use crate::topology::NodeEndpoint;

/** Maximum number of search branches accepted in one Phase-1 scatter or term-stats RPC. */
pub const MAX_SEARCH_BRANCHES: usize = 16;
/** Maximum number of winner rows eligible for Phase-2 `FetchByLocator` materialization. */
pub const MAX_TWO_PHASE_FETCH_ROWS: usize = 10_000;
/** Maximum number of projected payload columns requested in one Phase-2 `FetchByLocator` RPC. */
pub const MAX_TWO_PHASE_FETCH_COLUMNS: usize = 4_096;
/** Maximum number of distinct analyzed terms carried in one `Bm25TermStatsDto` response. */
pub const MAX_TERM_STATS_TERMS: usize = 4_096;
/** Default per-shard oversampling factor for distributed ANN and hybrid RRF search. */
pub const DEFAULT_DISTRIBUTED_SEARCH_OVERSAMPLE: u64 = 2;
/** Hard upper bound for `distributed_search_oversample`. */
pub const MAX_DISTRIBUTED_SEARCH_OVERSAMPLE: u64 = 64;
/** Hard upper bound on candidate rows requested from a single shard per search branch. */
pub const MAX_DISTRIBUTED_SEARCH_CANDIDATES_PER_SHARD: usize = 100_000;
/** Default value of `max_limit_for_vector_search_queries` when not overridden. */
pub const DEFAULT_MAX_LIMIT_FOR_VECTOR_SEARCH_QUERIES: u64 = 100;
/** Default server-side snapshot lease TTL requested during Phase-1 two-phase search (30 s). */
pub const DEFAULT_SEARCH_SNAPSHOT_TTL_MS: u64 = 30_000;

/**
 * Effective distributed search settings resolved from session overrides, request settings,
 * and statement-level `SETTINGS`.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectiveSearchSettings {
    /** Per-shard candidate oversampling factor (`1..=64`, default `2`). */
    pub oversample: u64,
    /** Whether two-step cluster-wide BM25 IDF (`bm25_global_idf = 1`) is enabled. */
    pub bm25_global_idf: bool,
    /** Whether two-phase late payload fetch (`distributed_search_two_phase = 1`) is enabled. */
    pub two_phase: bool,
    /** Maximum query memory budget in bytes (`0` = unlimited). */
    pub max_query_memory: u64,
    /** Maximum query wall-clock deadline in seconds (`0` = unlimited). */
    pub max_query_time: u64,
    /** Configured user limit for ANN/full-text index scans (`max_limit_for_vector_search_queries`). */
    pub max_limit_for_vector_search_queries: u64,
}

impl Default for EffectiveSearchSettings {
    fn default() -> Self {
        Self {
            oversample: DEFAULT_DISTRIBUTED_SEARCH_OVERSAMPLE,
            bm25_global_idf: false,
            two_phase: true,
            max_query_memory: 0,
            max_query_time: 0,
            max_limit_for_vector_search_queries: DEFAULT_MAX_LIMIT_FOR_VECTOR_SEARCH_QUERIES,
        }
    }
}

/**
 * Extract [`EffectiveSearchSettings`] from an ordered slice of SQL [`Setting`] entries
 * (later entries override earlier ones, matching session -> request -> statement precedence).
 *
 * # Returns
 *
 * Resolved [`EffectiveSearchSettings`] with `oversample` clamped to `1..=64`.
 */
pub fn effective_search_settings(settings: &[Setting]) -> EffectiveSearchSettings {
    let mut out = EffectiveSearchSettings::default();
    for s in settings {
        if s.name.eq_ignore_ascii_case("distributed_search_oversample") {
            if let Some(v) = parse_u64_setting(&s.value) {
                out.oversample = v.clamp(1, MAX_DISTRIBUTED_SEARCH_OVERSAMPLE);
            }
        } else if s.name.eq_ignore_ascii_case("bm25_global_idf") {
            if let Some(b) = parse_bool_setting(&s.value) {
                out.bm25_global_idf = b;
            }
        } else if s.name.eq_ignore_ascii_case("distributed_search_two_phase") {
            if let Some(b) = parse_bool_setting(&s.value) {
                out.two_phase = b;
            }
        } else if s.name.eq_ignore_ascii_case("max_query_memory") {
            if let Some(v) = parse_u64_setting(&s.value) {
                out.max_query_memory = v;
            }
        } else if s.name.eq_ignore_ascii_case("max_query_time") {
            if let Some(v) = parse_u64_setting(&s.value) {
                out.max_query_time = v;
            }
        } else if s
            .name
            .eq_ignore_ascii_case("max_limit_for_vector_search_queries")
            && let Some(v) = parse_u64_setting(&s.value)
        {
            out.max_limit_for_vector_search_queries = v;
        }
    }
    out
}

fn parse_u64_setting(val: &Literal) -> Option<u64> {
    match val {
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(v) => Some(v),
            _ => n.text.parse::<u64>().ok(),
        },
        Literal::Text(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

fn parse_bool_setting(val: &Literal) -> Option<bool> {
    match val {
        Literal::True => Some(true),
        Literal::False => Some(false),
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(0) => Some(false),
            NumberValue::UInt64(_) => Some(true),
            _ => match n.text.as_str() {
                "0" => Some(false),
                "1" => Some(true),
                _ => None,
            },
        },
        Literal::Text(s) => {
            if s.eq_ignore_ascii_case("true") || s == "1" || s.eq_ignore_ascii_case("on") {
                Some(true)
            } else if s.eq_ignore_ascii_case("false") || s == "0" || s.eq_ignore_ascii_case("off") {
                Some(false)
            } else {
                None
            }
        }
        _ => None,
    }
}

/** One deduplicated `(column, query)` BM25 corpus statistics probe for Step A. */
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Bm25TermStatsProbe {
    /** Full-text indexed column name on the target table. */
    pub column: String,
    /** Constant full-text query string passed to `bm25(column, query)`. */
    pub query: String,
}

/** Wire-serializable request payload for `REQUEST_SEARCH_TERM_STATS` (opcode 52). */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchTermStatsRequest {
    /** Target database name. */
    pub database: String,
    /** Target table name. */
    pub table: String,
    /** Minimum Raft metastore `catalog_version` required on the worker shard. */
    pub catalog_version: u64,
    /** Deduplicated `(column, query)` probes (capped at [`MAX_SEARCH_BRANCHES`]). */
    pub probes: Vec<Bm25TermStatsProbe>,
}

/** Wire-serializable BM25 corpus statistics for one probe. */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bm25TermStatsDto {
    /** Total indexed documents (`N`) on the reporting shard. */
    pub total_docs: u64,
    /** Total indexed tokens across the target field (`sum(|d|)`). */
    pub total_field_tokens: u64,
    /** Document frequency (`df(t)`) for each unique analyzed query term `t`. */
    pub term_doc_freqs: BTreeMap<String, u64>,
}

impl From<&Bm25TermStats> for Bm25TermStatsDto {
    fn from(stats: &Bm25TermStats) -> Self {
        Self {
            total_docs: stats.total_docs,
            total_field_tokens: stats.total_field_tokens,
            term_doc_freqs: stats.term_doc_freqs.clone(),
        }
    }
}

impl From<Bm25TermStats> for Bm25TermStatsDto {
    fn from(stats: Bm25TermStats) -> Self {
        Self {
            total_docs: stats.total_docs,
            total_field_tokens: stats.total_field_tokens,
            term_doc_freqs: stats.term_doc_freqs,
        }
    }
}

impl From<Bm25TermStatsDto> for Bm25TermStats {
    fn from(dto: Bm25TermStatsDto) -> Self {
        Self {
            total_docs: dto.total_docs,
            total_field_tokens: dto.total_field_tokens,
            term_doc_freqs: dto.term_doc_freqs,
        }
    }
}

/** Wire-serializable response payload for `REQUEST_SEARCH_TERM_STATS` (opcode 52). */
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchTermStatsResponse {
    /** One entry per requested probe in exact request order (`None` if table/index absent). */
    pub stats: Vec<Option<Bm25TermStatsDto>>,
}

/** Wire-serializable entry carrying cluster-wide BM25 IDF statistics into Phase 1. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bm25GlobalStatsEntry {
    /** Lowercased column name matching the `bm25(column, query)` call. */
    pub column: String,
    /** Exact query string matching the `bm25(column, query)` call. */
    pub query: String,
    /** Cluster-wide summed and invariant-clamped BM25 corpus statistics. */
    pub stats: Bm25TermStatsDto,
}

/**
 * Convert an in-memory [`Bm25GlobalStats`] map into wire-serializable
 * [`Bm25GlobalStatsEntry`] entries for `REQUEST_SEARCH_SCATTER`.
 */
pub fn bm25_global_stats_to_entries(global: &Bm25GlobalStats) -> Vec<Bm25GlobalStatsEntry> {
    global
        .by_column
        .iter()
        .map(|((column, query), stats)| Bm25GlobalStatsEntry {
            column: column.clone(),
            query: query.clone(),
            stats: Bm25TermStatsDto::from(stats.as_ref()),
        })
        .collect()
}

/**
 * Reconstruct an in-memory [`Bm25GlobalStats`] lookup map from wire-decoded
 * [`Bm25GlobalStatsEntry`] entries, clamping every term frequency to `total_docs`.
 */
pub fn bm25_global_stats_from_entries(entries: &[Bm25GlobalStatsEntry]) -> Bm25GlobalStats {
    let mut global = Bm25GlobalStats::default();
    for entry in entries {
        let mut stats = Bm25TermStats::from(entry.stats.clone());
        stats.clamp_invariants();
        global.by_column.insert(
            (entry.column.to_ascii_lowercase(), entry.query.clone()),
            Arc::new(stats),
        );
    }
    global
}

/** One candidate-search branch dispatched inside [`SearchScatterRequest`]. */
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchScatterBranch {
    /** Zero-based branch identifier preserved in [`SearchScatterBranchResult::branch_id`]. */
    pub branch_id: u16,
    /** Rewritten single-table candidate `SELECT` SQL for this branch. */
    pub sql: String,
    /** Whether to append the trailing `_row_locator: UInt128` column for Phase-2 fetch. */
    pub include_row_locator: bool,
}

/**
 * Phase-1 distributed search scatter request (`REQUEST_SEARCH_SCATTER`, opcode 53).
 *
 * All branches within one request target the same `(database, table)` so the receiving
 * shard opens and pins a single consistent snapshot once across every branch.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct SearchScatterRequest {
    /** Target database name. */
    pub database: String,
    /** Target table name. */
    pub table: String,
    /** Authenticated session user forwarded for audit/authorization. */
    pub user: String,
    /** Minimum Raft metastore `catalog_version` required on the worker shard. */
    pub catalog_version: u64,
    /** Ordered candidate branches (`1` for Vector/BM25/weighted, `2..=16` for Hybrid RRF). */
    pub branches: Vec<SearchScatterBranch>,
    /** Merged request, session, and internal search settings. */
    pub settings: Vec<Setting>,
    /** Optional cluster-wide BM25 corpus statistics when `bm25_global_idf = 1`. */
    pub bm25_global_stats: Option<Arc<Bm25GlobalStats>>,
    /** Whether to pin a `PinnedTableSnapshot` lease and return a nonzero `snapshot_token`. */
    pub pin_snapshot: bool,
    /** Requested snapshot lease TTL in milliseconds (server clamps to `1_000..=30_000`). */
    pub snapshot_ttl_ms: u64,
    /** Preferred wire compression for streamed candidate blocks. */
    pub compression: WireCompression,
    /** Optional end-user RBAC execution identity enforced on the remote shard. */
    pub identity: Option<ExecutionIdentity>,
}

/** Columnar candidate output returned by one shard for one Phase-1 branch. */
#[derive(Debug, Clone)]
pub struct SearchScatterBranchResult {
    /** Branch identifier matching [`SearchScatterBranch::branch_id`]. */
    pub branch_id: u16,
    /** Output column names (trailing `"_row_locator"` when `has_row_locator` is `true`). */
    pub columns: Vec<String>,
    /** Output column types (trailing `DataType::UInt128` when `has_row_locator` is `true`). */
    pub types: Vec<DataType>,
    /** Whether `_row_locator` was attached to every returned block. */
    pub has_row_locator: bool,
    /** Columnar candidate blocks emitted by this branch. */
    pub blocks: Vec<Block>,
}

impl SearchScatterBranchResult {
    /** Total candidate rows emitted across all blocks of this branch. */
    pub fn total_rows(&self) -> u64 {
        self.blocks
            .iter()
            .fold(0u64, |acc, b| acc.saturating_add(b.rows() as u64))
    }
}

/** Combined Phase-1 scatter response returned by one shard (`REQUEST_SEARCH_SCATTER`). */
#[derive(Debug, Clone, Default)]
pub struct SearchScatterResponse {
    /**
     * Nonzero server-side snapshot lease token when `pin_snapshot` was requested, the engine
     * supports pinned snapshots, and at least one candidate row was emitted; `0` otherwise.
     */
    pub snapshot_token: u64,
    /** Per-branch columnar results in request order. */
    pub branches: Vec<SearchScatterBranchResult>,
    /** Total wire bytes read from the remote peer (`0` for local execution). */
    pub wire_bytes: u64,
}

impl SearchScatterResponse {
    /** Total candidate rows emitted across all branches in this shard response. */
    pub fn total_rows(&self) -> u64 {
        self.branches
            .iter()
            .fold(0u64, |acc, b| acc.saturating_add(b.total_rows()))
    }
}

/** Phase-2 batch payload materialization request (`REQUEST_FETCH_BY_LOCATOR`, opcode 54). */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchByLocatorRequest {
    /** Nonzero snapshot lease token returned by the same node during Phase 1. */
    pub snapshot_token: u64,
    /** Atomically remove and drop the server-side snapshot lease immediately after reading. */
    pub release_snapshot: bool,
    /** Preferred wire compression for streamed payload blocks. */
    pub compression: WireCompression,
    /** Zero-based logical column indices in the pinned table's `TableDef`. */
    pub columns: Vec<u32>,
    /** Winner [`RowLocator`]s in the exact order to materialize. */
    pub locators: Vec<RowLocator>,
}

/** Columnar payload response returned by one winning shard (`REQUEST_FETCH_BY_LOCATOR`). */
#[derive(Debug, Clone, Default)]
pub struct FetchByLocatorResponse {
    /** Streamed payload blocks whose concatenated row order matches `req.locators`. */
    pub blocks: Vec<Block>,
    /** Total wire bytes read from the remote peer (`0` for local execution). */
    pub wire_bytes: u64,
}

impl FetchByLocatorResponse {
    /** Total payload rows materialized across all blocks. */
    pub fn total_rows(&self) -> u64 {
        self.blocks
            .iter()
            .fold(0u64, |acc, b| acc.saturating_add(b.rows() as u64))
    }
}

/** Ordered replica-failover candidates paired with a Step-A BM25 term-stats request. */
#[derive(Debug, Clone)]
pub struct ShardTermStatsFallbackRequest {
    /** Logical shard identifier. */
    pub shard_id: String,
    /** Primary member endpoint ID of this shard. */
    pub primary_id: String,
    /** Ordered candidate endpoints (`0` = preferred, `1..` = fallbacks). */
    pub candidates: Vec<NodeEndpoint>,
    /** Term-stats payload to execute. */
    pub request: SearchTermStatsRequest,
}

/** Ordered replica-failover candidates paired with a Phase-1 search scatter request. */
#[derive(Debug, Clone)]
pub struct ShardSearchScatterFallbackRequest {
    /** Logical shard identifier. */
    pub shard_id: String,
    /** Primary member endpoint ID of this shard. */
    pub primary_id: String,
    /** Ordered candidate endpoints (`0` = preferred, `1..` = fallbacks). */
    pub candidates: Vec<NodeEndpoint>,
    /** Phase-1 scatter payload to execute. */
    pub request: SearchScatterRequest,
}
