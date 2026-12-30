/*!
 * Distributed Vector, Full-Text BM25, and Hybrid RRF search orchestration
 * ([`DistributedSearchState`], global BM25 IDF collection, exact global Reciprocal Rank
 * Fusion across shards, and Two-Phase late payload materialization with automatic 1-phase
 * fallback).
 *
 * Execution follows an explicit finite state machine:
 * `CollectingStats -> ScatteringTopK -> MergingScores -> FetchingPayload -> Completed | Aborted`.
 * Every intermediate buffer is bounded by [`MemoryTracker`] / [`Reservation`], deadlines are
 * checked inside merge loops, and server-side snapshot leases are cleaned up via RAII
 * [`SearchLeaseGuard`].
 */

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use coordinator_catalog::TableDef;
use coordinator_columns::WireCompression;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_sql::{ExplainOptions, Literal, Setting};
use coordinator_storage::{Bm25GlobalStats, Bm25TermStats, RowLocator};
use coordinator_types::{
    DataType, Error, ErrorCode, QueryResult, Row, SortOrder, Value, reciprocal_rank,
};

use crate::coordinator::{
    ClusterLogLevel, NodeCoordinator, offline_error, ordered_shard_candidates,
};
use crate::dag_executor::DistributedExecutionMode;
use crate::explain_analyze::{
    DistributedAnalyzeProfile, DistributedSearchAnalyzeMetrics, DistributedStageProfile,
    SearchStageTimingMs, ShardStageMetrics, elapsed_ns, format_distributed_search_explain,
    ns_to_ms,
};
use crate::gather::ChunkedResultStream;
use crate::search_plan::{
    DistributedSearchPlan, OutputColumnSource, ResolvedSearchExecution, SearchKind, SearchPlanMode,
    SearchSortTarget,
};
use crate::search_rpc::{
    DEFAULT_SEARCH_SNAPSHOT_TTL_MS, EffectiveSearchSettings, FetchByLocatorRequest,
    FetchByLocatorResponse, SearchScatterRequest, SearchScatterResponse, SearchTermStatsRequest,
    ShardSearchScatterFallbackRequest, ShardTermStatsFallbackRequest, effective_search_settings,
};
use crate::topology::{NodeEndpoint, OnNodeError, RemoteMember, RemoteShard};
use crate::transport::{
    LocalBlockStream, LocalExecutor, NodeTransport, is_missing_object_error, is_transport_error,
};

/**
 * Explicit lifecycle state machine for one distributed search query.
 *
 * Allowed transitions:
 * - `CollectingStats` -> `ScatteringTopK` | `Completed` | `Aborted`
 * - `ScatteringTopK` -> `MergingScores` | `Completed` | `Aborted`
 * - `MergingScores` -> `FetchingPayload` | `Completed` | `Aborted`
 * - `FetchingPayload` -> `Completed` | `ScatteringTopK` (once for 1-phase fallback) | `Aborted`
 * - `Completed` | `Aborted` are terminal.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistributedSearchState {
    /** Step A: collecting per-shard BM25 `(total_docs, total_tokens, df)` when `bm25_global_idf = 1`. */
    CollectingStats,
    /** Step B / Phase 1: scattering top-K candidate probes across local + remote shards. */
    ScatteringTopK,
    /** Merging shard candidates, computing global top-K or global RRF ranks, applying OFFSET/LIMIT. */
    MergingScores,
    /** Phase 2: batch-fetching heavy payload columns by `(shard_id, RowLocator)` for winners only. */
    FetchingPayload,
    /** Final result blocks produced and all snapshot leases cleanly released. */
    Completed,
    /** Execution cancelled, timed out, or failed; all leases and remote streams aborted. */
    Aborted,
}

impl DistributedSearchState {
    /** Return whether transitioning from `self` to `next` is permitted by the search state machine. */
    pub const fn can_transition(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::CollectingStats,
                Self::ScatteringTopK | Self::Completed | Self::Aborted
            ) | (
                Self::ScatteringTopK,
                Self::MergingScores | Self::Completed | Self::Aborted
            ) | (
                Self::MergingScores,
                Self::FetchingPayload | Self::Completed | Self::Aborted
            ) | (
                Self::FetchingPayload,
                Self::Completed | Self::ScatteringTopK | Self::Aborted
            )
        )
    }

    /**
     * Advance the state machine from `self` to `next`.
     *
     * # Errors
     *
     * Returns [`ErrorCode::InternalError`] if the transition violates the explicit state graph.
     */
    pub fn transition(&mut self, next: Self) -> Result<(), Error> {
        if !self.can_transition(next) {
            return Err(Error::internal(format!(
                "invalid distributed search state transition: {:?} -> {:?}",
                *self, next
            )));
        }
        *self = next;
        Ok(())
    }
}

/**
 * RAII guard tracking pinned remote search snapshot leases across Phase 1 and Phase 2.
 *
 * Dropping the guard releases every still-armed remote snapshot token via best-effort
 * `REQUEST_SEARCH_RELEASE_SNAPSHOT` so errors, cancellations, memory-limit aborts, or
 * non-winning shards never leak server-side snapshot pins.
 */
struct SearchLeaseGuard {
    transport: Arc<dyn NodeTransport>,
    remote_leases: Vec<(NodeEndpoint, u64)>,
}

impl SearchLeaseGuard {
    fn new(transport: Arc<dyn NodeTransport>) -> Self {
        Self {
            transport,
            remote_leases: Vec::new(),
        }
    }

    fn register_remote(&mut self, endpoint: NodeEndpoint, token: u64) {
        if token != 0 {
            self.remote_leases.push((endpoint, token));
        }
    }

    fn disarm_remote(&mut self, endpoint_id: &str, token: u64) {
        if let Some(pos) = self
            .remote_leases
            .iter()
            .position(|(ep, tok)| ep.id == endpoint_id && *tok == token)
        {
            self.remote_leases.swap_remove(pos);
        }
    }

    /** Release remote snapshot leases belonging to shards that produced zero winning rows. */
    fn release_non_winning_remotes(&mut self, winning_tokens: &HashSet<(String, u64)>) {
        let mut to_release = Vec::new();
        let mut keep = Vec::with_capacity(self.remote_leases.len());
        for (ep, tok) in self.remote_leases.drain(..) {
            if winning_tokens.contains(&(ep.id.clone(), tok)) {
                keep.push((ep, tok));
            } else {
                to_release.push((ep, tok));
            }
        }
        self.remote_leases = keep;
        if !to_release.is_empty() {
            Arc::clone(&self.transport).release_search_snapshot_many(to_release);
        }
    }

    /** Release all remaining armed remote snapshot leases immediately. */
    fn release_all_remotes(&mut self) {
        if !self.remote_leases.is_empty() {
            let drained = std::mem::take(&mut self.remote_leases);
            Arc::clone(&self.transport).release_search_snapshot_many(drained);
        }
    }
}

impl Drop for SearchLeaseGuard {
    fn drop(&mut self) {
        self.release_all_remotes();
    }
}

/** Optional per-query runtime telemetry collected solely during `EXPLAIN ANALYZE`. */
#[derive(Debug, Default)]
struct SearchTelemetryCollector {
    planning_ms: f64,
    stats_ms: f64,
    scatter_ms: f64,
    merge_ms: f64,
    fetch_ms: f64,
    search_candidates: u64,
    two_phase_fetch: bool,
    two_phase_fallback: bool,
    bm25_global_idf: bool,
    oversample: u64,
    stages: Vec<DistributedStageProfile>,
}

struct ShardScatterCapture {
    shard_idx: usize,
    shard_id: String,
    answered_endpoint: Option<NodeEndpoint>,
    answered_member: Option<Arc<RemoteMember>>,
    snapshot_token: u64,
    response: SearchScatterResponse,
}

struct SingleBranchWinner {
    shard_idx: usize,
    locator: Option<RowLocator>,
    phase1_row: Row,
}

struct RrfWinner {
    shard_idx: usize,
    locator: Option<RowLocator>,
    group_key: Vec<Value>,
    rrf_score: f64,
    phase1_extras: Vec<Value>,
}

enum MergedWinners {
    Single {
        phase1_columns: Vec<String>,
        phase1_types: Vec<DataType>,
        winners: Vec<SingleBranchWinner>,
    },
    Rrf {
        group_key_types: Vec<DataType>,
        extra_types: Vec<DataType>,
        winners: Vec<RrfWinner>,
    },
}

impl MergedWinners {
    fn len(&self) -> usize {
        match self {
            Self::Single { winners, .. } => winners.len(),
            Self::Rrf { winners, .. } => winners.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl NodeCoordinator {
    /**
     * Execute a classified [`DistributedSearchPlan`] and return a pull-based columnar stream.
     *
     * Respects `distributed_execution_mode = 'coordinator'` and active distributed 2PC
     * transactions (`active_gtx.is_some()`) by safely delegating to Level-2 coordinator
     * streaming execution.
     */
    pub(crate) fn run_distributed_search_stream<'a>(
        &'a self,
        local: &'a mut dyn LocalExecutor,
        current_db: &str,
        plan: &DistributedSearchPlan,
        settings: &[Setting],
    ) -> Result<Box<dyn LocalBlockStream + 'a>, Error> {
        let eff_shuffle = self.effective_settings_for_query(local, settings, &plan.select_settings);
        if eff_shuffle.execution_mode == DistributedExecutionMode::Coordinator
            || local.active_dtx_id().is_some()
        {
            return self.run_level2_stream(local, current_db, &plan.original_sql, settings);
        }
        let result = self.execute_distributed_search_inner(
            local,
            plan,
            settings,
            eff_shuffle.compression,
            None,
        )?;
        Ok(Box::new(ChunkedResultStream::new(result)))
    }

    /**
     * Render static `EXPLAIN [(options...)]` for a distributed search query (`TREE`, `TEXT`, or `JSON`).
     */
    pub(crate) fn run_explain_search_distributed(
        &self,
        local: &mut dyn LocalExecutor,
        options: ExplainOptions,
        plan: &DistributedSearchPlan,
        request_settings: &[Setting],
        select_settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        let merged = merge_search_settings(
            local.session_cluster_settings(),
            request_settings,
            select_settings,
        );
        let eff = effective_search_settings(&merged);
        let snap = self.topology.snapshot();
        let remote_count = snap.remote_shards.len();
        let shard_count = 1 + remote_count;
        let table_def = local.table_def(&plan.db, &plan.table);
        let allow_two_phase = local.active_dtx_id().is_none()
            && (remote_count > 0)
            && (self.transport.supports_search_rpc() || table_def.is_some());
        let resolved =
            plan.resolve_execution(table_def.as_ref(), &eff, remote_count, allow_two_phase);
        Ok(format_distributed_search_explain(
            plan,
            &eff,
            &resolved,
            shard_count,
            options.format,
        ))
    }

    /**
     * Execute `EXPLAIN ANALYZE` on a [`DistributedSearchPlan`], collecting per-phase timing,
     * candidate counts, per-shard latency/row/wire-byte metrics, and two-phase / global-IDF flags.
     */
    pub(crate) fn run_explain_analyze_search(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        plan: &DistributedSearchPlan,
        request_settings: &[Setting],
        select_settings: &[Setting],
    ) -> Result<DistributedAnalyzeProfile, Error> {
        let eff_shuffle =
            self.effective_settings_for_query(local, request_settings, select_settings);
        if eff_shuffle.execution_mode == DistributedExecutionMode::Coordinator
            || local.active_dtx_id().is_some()
        {
            return self.run_explain_analyze_coordinator(
                local,
                current_db,
                &plan.original_sql,
                request_settings,
            );
        }

        let exec_start = Instant::now();
        let mut telemetry = SearchTelemetryCollector::default();
        let result = self.execute_distributed_search_inner(
            local,
            plan,
            request_settings,
            eff_shuffle.compression,
            Some(&mut telemetry),
        )?;
        let exec_ms = ns_to_ms(elapsed_ns(exec_start));

        Ok(DistributedAnalyzeProfile {
            execution_mode: "distributed_search",
            planning_ms: telemetry.planning_ms,
            execution_ms: exec_ms,
            output_rows: result.rows.len() as u64,
            output_columns: result.columns,
            plan_fingerprint: None,
            stages: telemetry.stages,
            search_metrics: Some(DistributedSearchAnalyzeMetrics {
                search_kind: plan.kind.as_str(),
                search_candidates: telemetry.search_candidates,
                search_stage_ms: SearchStageTimingMs {
                    stats_ms: telemetry.stats_ms,
                    scatter_ms: telemetry.scatter_ms,
                    merge_ms: telemetry.merge_ms,
                    fetch_ms: telemetry.fetch_ms,
                },
                two_phase_fetch: telemetry.two_phase_fetch,
                two_phase_fallback: telemetry.two_phase_fallback,
                bm25_global_idf: telemetry.bm25_global_idf,
                oversample: telemetry.oversample,
            }),
        })
    }

    /**
     * Core distributed search execution engine driving [`DistributedSearchState`] end-to-end.
     */
    fn execute_distributed_search_inner(
        &self,
        local: &mut dyn LocalExecutor,
        plan: &DistributedSearchPlan,
        request_settings: &[Setting],
        compression: WireCompression,
        mut telemetry: Option<&mut SearchTelemetryCollector>,
    ) -> Result<QueryResult, Error> {
        let planning_start = telemetry.as_ref().map(|_| Instant::now());
        let merged_settings = merge_search_settings(
            local.session_cluster_settings(),
            request_settings,
            &plan.select_settings,
        );
        let eff = effective_search_settings(&merged_settings);
        let deadline = (eff.max_query_time > 0)
            .then(|| Instant::now().checked_add(Duration::from_secs(eff.max_query_time)))
            .flatten();
        let snapshot_ttl_ms = if eff.max_query_time > 0 {
            eff.max_query_time
                .saturating_mul(1000)
                .clamp(1_000, DEFAULT_SEARCH_SNAPSHOT_TTL_MS)
        } else {
            DEFAULT_SEARCH_SNAPSHOT_TTL_MS
        };

        let snap = self.topology.snapshot();
        let catalog_version = self.local_catalog_version();
        let table_def = local.table_def(&plan.db, &plan.table);
        let local_shard_id = snap.self_config.id.clone();

        if let (Some(t0), Some(tel)) = (planning_start, telemetry.as_deref_mut()) {
            tel.planning_ms = ns_to_ms(elapsed_ns(t0));
            tel.oversample = eff.oversample;
        }

        // Initial state depends on whether Step A (`bm25_global_idf = 1`) applies.
        let need_global_idf = eff.bm25_global_idf && !plan.bm25_probes.is_empty();
        let mut state = if need_global_idf {
            DistributedSearchState::CollectingStats
        } else {
            DistributedSearchState::ScatteringTopK
        };

        // Fast-path LIMIT 0: zero remote RPCs, zero snapshot leases, exact output schema.
        if plan.limit == 0 {
            state.transition(DistributedSearchState::Completed)?;
            return infer_empty_result(local, plan, &merged_settings, table_def.as_ref());
        }

        // ---- Step A: CollectingStats (only when bm25_global_idf = 1 and BM25 probes exist) ----
        let bm25_global_stats: Option<Arc<Bm25GlobalStats>> = if need_global_idf {
            let step_a_start = Instant::now();
            match self.run_step_a_collect_bm25_stats(
                local,
                plan,
                &snap.remote_shards,
                &local_shard_id,
                catalog_version,
                deadline,
                telemetry.as_deref_mut(),
            ) {
                Ok((global_stats, empty_corpus_short_circuit)) => {
                    if let Some(tel) = telemetry.as_deref_mut() {
                        tel.stats_ms = ns_to_ms(elapsed_ns(step_a_start));
                        tel.bm25_global_idf = true;
                    }
                    if empty_corpus_short_circuit {
                        state.transition(DistributedSearchState::Completed)?;
                        return infer_empty_result(
                            local,
                            plan,
                            &merged_settings,
                            table_def.as_ref(),
                        );
                    }
                    state.transition(DistributedSearchState::ScatteringTopK)?;
                    Some(global_stats)
                }
                Err(err) => {
                    let _ = state.transition(DistributedSearchState::Aborted);
                    return Err(err);
                }
            }
        } else {
            None
        };

        // ---- Step B -> Step C -> Optional Step D (with single automatic 1-phase fallback) ----
        let mut allow_two_phase =
            self.transport.supports_search_rpc() && !snap.remote_shards.is_empty();
        let mut fell_back_to_one_phase = false;

        loop {
            check_deadline(deadline)?;
            let resolved = plan.resolve_execution(
                table_def.as_ref(),
                &eff,
                snap.remote_shards.len(),
                allow_two_phase,
            );
            let scatter_settings = build_scatter_settings(&merged_settings, &eff, &resolved);

            let mut lease_guard = SearchLeaseGuard::new(Arc::clone(&self.transport));
            let mut local_token: Option<u64> = None;

            // ---- Step B: ScatteringTopK ----
            let scatter_start = Instant::now();
            let captures = match self.run_step_b_scatter(
                local,
                plan,
                &resolved,
                &scatter_settings,
                bm25_global_stats.clone(),
                compression,
                snapshot_ttl_ms,
                catalog_version,
                &snap.remote_shards,
                &local_shard_id,
                deadline,
                &mut lease_guard,
                &mut local_token,
                telemetry.as_deref_mut(),
            ) {
                Ok(c) => c,
                Err(err) => {
                    release_local_token(local, &mut local_token);
                    lease_guard.release_all_remotes();
                    let _ = state.transition(DistributedSearchState::Aborted);
                    return Err(err);
                }
            };
            if let Some(tel) = telemetry.as_deref_mut() {
                tel.scatter_ms += ns_to_ms(elapsed_ns(scatter_start));
            }

            // If Two-Phase was requested, verify that every shard with rows actually pinned a
            // snapshot and emitted `_row_locator`. If an engine/shard does not support pinning,
            // fall back once to 1-phase cleanly.
            if resolved.two_phase && !all_non_empty_shards_have_locators(&captures) {
                release_local_token(local, &mut local_token);
                lease_guard.release_all_remotes();
                if !fell_back_to_one_phase {
                    self.log_cluster(
                        ClusterLogLevel::Debug,
                        "Distributed search: shard did not pin snapshot or emit _row_locator; retrying in 1-phase mode",
                    );
                    allow_two_phase = false;
                    fell_back_to_one_phase = true;
                    if let Some(tel) = telemetry.as_deref_mut() {
                        tel.two_phase_fallback = true;
                    }
                    continue;
                }
                let _ = state.transition(DistributedSearchState::Aborted);
                return Err(Error::internal(
                    "two-phase search fallback exhausted without row locators",
                ));
            }

            state.transition(DistributedSearchState::MergingScores)?;

            // ---- Step C: MergingScores ----
            let merge_start = Instant::now();
            let merge_res =
                merge_search_candidates(plan, &resolved, &captures, eff.max_query_memory, deadline);
            let (merged_winners, candidate_count) = match merge_res {
                Ok(res) => res,
                Err(err) => {
                    release_local_token(local, &mut local_token);
                    lease_guard.release_all_remotes();
                    let _ = state.transition(DistributedSearchState::Aborted);
                    return Err(err);
                }
            };
            let merge_ms = ns_to_ms(elapsed_ns(merge_start));
            if let Some(tel) = telemetry.as_deref_mut() {
                tel.merge_ms += merge_ms;
                tel.search_candidates = tel.search_candidates.saturating_add(candidate_count);
                let stage_id = tel.stages.len() as u16;
                tel.stages.push(DistributedStageProfile::new(
                    stage_id,
                    stage_id,
                    "CoordinatorOnly",
                    "Gather",
                    match plan.kind {
                        SearchKind::HybridRrf => format!(
                            "GlobalRrfMerge(candidates={candidate_count}, winners={})",
                            merged_winners.len()
                        ),
                        _ => format!(
                            "CoordinatorTopKMerge(candidates={candidate_count}, winners={})",
                            merged_winners.len()
                        ),
                    },
                    merge_ms,
                    merged_winners.len() as u64,
                    0,
                    vec![ShardStageMetrics {
                        shard_id: local_shard_id.clone(),
                        wall_ms: merge_ms,
                        rows: merged_winners.len() as u64,
                        wire_bytes: 0,
                    }],
                ));
            }

            // If 1-phase OR zero winners, release all snapshot leases and return immediately.
            if !resolved.two_phase || merged_winners.is_empty() {
                release_local_token(local, &mut local_token);
                lease_guard.release_all_remotes();
                if let Some(tel) = telemetry.as_deref_mut() {
                    tel.two_phase_fetch = false;
                }
                let final_res = if merged_winners.is_empty() {
                    build_empty_or_inferred_result(
                        local,
                        plan,
                        &resolved,
                        &merged_winners,
                        &merged_settings,
                        table_def.as_ref(),
                    )?
                } else {
                    stitch_one_phase_result(&resolved, merged_winners)?
                };
                state.transition(DistributedSearchState::Completed)?;
                return Ok(final_res);
            }

            // ---- Step D: FetchingPayload (Two-Phase late materialization) ----
            state.transition(DistributedSearchState::FetchingPayload)?;
            let fetch_start = Instant::now();
            match self.run_step_d_fetch_payload(
                local,
                &resolved,
                &captures,
                &merged_winners,
                compression,
                deadline,
                &mut lease_guard,
                &mut local_token,
                telemetry.as_deref_mut(),
            ) {
                Ok(payload_by_winner) => {
                    release_local_token(local, &mut local_token);
                    lease_guard.release_all_remotes();
                    if let Some(tel) = telemetry.as_deref_mut() {
                        tel.fetch_ms += ns_to_ms(elapsed_ns(fetch_start));
                        tel.two_phase_fetch = true;
                    }
                    let final_res =
                        stitch_two_phase_result(&resolved, merged_winners, payload_by_winner)?;
                    state.transition(DistributedSearchState::Completed)?;
                    return Ok(final_res);
                }
                Err(FetchStepError::FallbackToOnePhase(err)) => {
                    release_local_token(local, &mut local_token);
                    lease_guard.release_all_remotes();
                    if !fell_back_to_one_phase {
                        self.log_cluster(
                            ClusterLogLevel::Warning,
                            &format!(
                                "Distributed search Phase-2 FetchByLocator failed ({err}); falling back to 1-phase execution"
                            ),
                        );
                        state.transition(DistributedSearchState::ScatteringTopK)?;
                        allow_two_phase = false;
                        fell_back_to_one_phase = true;
                        if let Some(tel) = telemetry.as_deref_mut() {
                            tel.fetch_ms += ns_to_ms(elapsed_ns(fetch_start));
                            tel.two_phase_fallback = true;
                        }
                        continue;
                    }
                    let _ = state.transition(DistributedSearchState::Aborted);
                    return Err(err);
                }
                Err(FetchStepError::Fatal(err)) => {
                    release_local_token(local, &mut local_token);
                    lease_guard.release_all_remotes();
                    let _ = state.transition(DistributedSearchState::Aborted);
                    return Err(err);
                }
            }
        }
    }

    /**
     * Step A (`CollectingStats`): gather per-shard BM25 corpus statistics in parallel with
     * replica failover and sum them into cluster-wide [`Bm25GlobalStats`].
     */
    #[allow(clippy::too_many_arguments)]
    fn run_step_a_collect_bm25_stats(
        &self,
        local: &mut dyn LocalExecutor,
        plan: &DistributedSearchPlan,
        remote_shards: &[RemoteShard],
        local_shard_id: &str,
        catalog_version: u64,
        deadline: Option<Instant>,
        telemetry: Option<&mut SearchTelemetryCollector>,
    ) -> Result<(Arc<Bm25GlobalStats>, bool), Error> {
        check_deadline(deadline)?;
        let stage_t0 = Instant::now();
        let probe_count = plan.bm25_probes.len();

        struct StatsShardMeta<'a> {
            shard: &'a RemoteShard,
            members: Vec<Arc<RemoteMember>>,
            skipped_err: Option<Error>,
        }

        let mut fatal_err: Option<Error> = None;
        let mut any_shard_skipped = false;
        let mut requests = Vec::with_capacity(remote_shards.len());
        let mut shard_meta: Vec<StatsShardMeta<'_>> = Vec::with_capacity(remote_shards.len());

        let base_req = SearchTermStatsRequest {
            database: plan.db.clone(),
            table: plan.table.clone(),
            catalog_version,
            probes: plan.bm25_probes.clone(),
        };

        for shard in remote_shards {
            let candidates = ordered_shard_candidates(&self.config, &self.read_rr, shard);
            let mut active_members = Vec::new();
            let mut active_endpoints = Vec::new();
            let mut skipped_err: Option<Error> = None;
            for member in candidates {
                if self.should_skip_known_offline_member(member) {
                    skipped_err.get_or_insert_with(|| offline_error(member));
                    continue;
                }
                active_endpoints.push(member.endpoint.clone());
                active_members.push(Arc::clone(member));
            }
            if active_endpoints.is_empty() {
                any_shard_skipped = true;
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(skipped_err.unwrap_or_else(|| {
                        Error::new(
                            ErrorCode::IoError,
                            format!("all members of shard '{}' are unavailable", shard.id),
                        )
                    }));
                }
                continue;
            }
            requests.push(ShardTermStatsFallbackRequest {
                shard_id: shard.id.clone(),
                primary_id: shard.primary.endpoint.id.clone(),
                candidates: active_endpoints,
                request: base_req.clone(),
            });
            shard_meta.push(StatsShardMeta {
                shard,
                members: active_members,
                skipped_err,
            });
        }

        if let Some(err) = fatal_err {
            return Err(err);
        }

        let pending = Arc::clone(&self.transport).start_search_term_stats_many(requests);
        let local_probes: Vec<(String, String)> = plan
            .bm25_probes
            .iter()
            .map(|p| (p.column.clone(), p.query.clone()))
            .collect();
        let local_t0 = Instant::now();
        let local_stats_res = local.collect_bm25_term_stats(&plan.db, &plan.table, &local_probes);
        let local_ns = elapsed_ns(local_t0);
        let remote_outcomes = pending.wait();

        check_deadline(deadline)?;

        let mut merged_per_probe: Vec<Bm25TermStats> = vec![Bm25TermStats::default(); probe_count];
        let mut all_shards_reported = vec![!any_shard_skipped; probe_count];
        let mut shard_metrics: Vec<ShardStageMetrics> = if telemetry.is_some() {
            Vec::with_capacity(1 + remote_outcomes.len())
        } else {
            Vec::new()
        };
        let mut any_remote_found = false;

        for (
            StatsShardMeta {
                shard,
                members,
                skipped_err,
            },
            (outcome, open_ns),
        ) in shard_meta.into_iter().zip(remote_outcomes)
        {
            for (failed_id, err) in &outcome.failed {
                if let Some(member) = members.iter().find(|m| m.endpoint.id == *failed_id) {
                    if is_transport_error(err) {
                        self.mark_member_offline(member, err);
                    }
                    self.log_cluster(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Shard '{}': BM25 term stats on {} '{}' failed: {err}",
                            shard.id,
                            member.role.as_str(),
                            member.endpoint.id
                        ),
                    );
                }
            }
            match outcome.result {
                Ok(Some(resp)) => {
                    any_remote_found = true;
                    if let Some(idx) = outcome.answered_index
                        && (idx > 0 || skipped_err.is_some())
                        && let Some(id) = &outcome.answered_id
                        && id != &shard.primary.endpoint.id
                    {
                        self.log_cluster(
                            ClusterLogLevel::Warning,
                            &format!(
                                "Shard '{}': primary '{}' unavailable; collected BM25 stats from replica '{id}'",
                                shard.id, shard.primary.endpoint.id
                            ),
                        );
                    }
                    let mut shard_docs = 0u64;
                    for (idx, opt_dto) in resp.stats.into_iter().enumerate().take(probe_count) {
                        if let Some(dto) = opt_dto {
                            let st = Bm25TermStats::from(dto);
                            shard_docs = shard_docs.max(st.total_docs);
                            merged_per_probe[idx].merge_from(&st);
                        } else {
                            all_shards_reported[idx] = false;
                        }
                    }
                    if telemetry.is_some() {
                        shard_metrics.push(ShardStageMetrics {
                            shard_id: shard.id.clone(),
                            wall_ms: ns_to_ms(open_ns),
                            rows: shard_docs,
                            wire_bytes: 0,
                        });
                    }
                }
                Ok(None) => {
                    // Shard does not hold the table yet -> 0 docs contribution.
                    if telemetry.is_some() {
                        shard_metrics.push(ShardStageMetrics {
                            shard_id: shard.id.clone(),
                            wall_ms: ns_to_ms(open_ns),
                            rows: 0,
                            wire_bytes: 0,
                        });
                    }
                }
                Err(err) => {
                    all_shards_reported.fill(false);
                    if (!is_transport_error(&err) || self.config.on_node_error == OnNodeError::Fail)
                        && fatal_err.is_none()
                    {
                        fatal_err = Some(err);
                    }
                }
            }
        }

        // Mirror Step B's missing-object handling: if the local shard does not hold the table
        // yet while remote shards do, treat local corpus contribution as 0 docs.
        match local_stats_res {
            Ok(local_stats) => {
                let mut local_docs = 0u64;
                for (idx, opt_stats) in local_stats.into_iter().enumerate().take(probe_count) {
                    if let Some(st) = opt_stats {
                        local_docs = local_docs.max(st.total_docs);
                        merged_per_probe[idx].merge_from(&st);
                    } else {
                        all_shards_reported[idx] = false;
                    }
                }
                if telemetry.is_some() {
                    shard_metrics.insert(
                        0,
                        ShardStageMetrics {
                            shard_id: local_shard_id.to_owned(),
                            wall_ms: ns_to_ms(local_ns),
                            rows: local_docs,
                            wire_bytes: 0,
                        },
                    );
                }
            }
            Err(err) if is_missing_object_error(&err) && any_remote_found => {
                if telemetry.is_some() {
                    shard_metrics.insert(
                        0,
                        ShardStageMetrics {
                            shard_id: local_shard_id.to_owned(),
                            wall_ms: ns_to_ms(local_ns),
                            rows: 0,
                            wire_bytes: 0,
                        },
                    );
                }
            }
            Err(err) => return Err(err),
        }

        if let Some(err) = fatal_err {
            return Err(err);
        }

        let mut global = Bm25GlobalStats::default();
        for (probe, mut stats) in plan.bm25_probes.iter().zip(merged_per_probe) {
            stats.clamp_invariants();
            global.by_column.insert(
                (probe.column.to_ascii_lowercase(), probe.query.clone()),
                Arc::new(stats),
            );
        }

        let empty_corpus_short_circuit = plan.kind == SearchKind::Bm25
            && probe_count == 1
            && all_shards_reported[0]
            && global
                .by_column
                .values()
                .next()
                .is_some_and(|st| st.total_docs == 0);

        if let Some(tel) = telemetry {
            let wall_ms = ns_to_ms(elapsed_ns(stage_t0));
            let total_docs = shard_metrics
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.rows));
            let stage_id = tel.stages.len() as u16;
            tel.stages.push(DistributedStageProfile::new(
                stage_id,
                stage_id,
                "AllShards",
                "Gather",
                format!("CollectBm25TermStats(probes={probe_count})"),
                wall_ms,
                total_docs,
                0,
                shard_metrics,
            ));
        }

        Ok((Arc::new(global), empty_corpus_short_circuit))
    }

    /**
     * Step B (`ScatteringTopK`): scatter candidate probes across local and remote shards in
     * parallel with replica failover and immediate lease registration.
     */
    #[allow(clippy::too_many_arguments)]
    fn run_step_b_scatter(
        &self,
        local: &mut dyn LocalExecutor,
        plan: &DistributedSearchPlan,
        resolved: &ResolvedSearchExecution,
        scatter_settings: &[Setting],
        bm25_global_stats: Option<Arc<Bm25GlobalStats>>,
        compression: WireCompression,
        snapshot_ttl_ms: u64,
        catalog_version: u64,
        remote_shards: &[RemoteShard],
        local_shard_id: &str,
        deadline: Option<Instant>,
        lease_guard: &mut SearchLeaseGuard,
        local_token: &mut Option<u64>,
        telemetry: Option<&mut SearchTelemetryCollector>,
    ) -> Result<Vec<ShardScatterCapture>, Error> {
        check_deadline(deadline)?;
        let stage_t0 = Instant::now();

        struct ScatterShardMeta<'a> {
            shard_idx: usize,
            shard: &'a RemoteShard,
            members: Vec<Arc<RemoteMember>>,
            skipped_err: Option<Error>,
        }

        let mut fatal_err: Option<Error> = None;
        let mut requests = Vec::with_capacity(remote_shards.len());
        let mut shard_meta: Vec<ScatterShardMeta<'_>> = Vec::with_capacity(remote_shards.len());

        let base_req = SearchScatterRequest {
            database: plan.db.clone(),
            table: plan.table.clone(),
            user: local.current_user().to_owned(),
            catalog_version,
            branches: resolved.branches.clone(),
            settings: scatter_settings.to_vec(),
            bm25_global_stats: bm25_global_stats.clone(),
            pin_snapshot: resolved.two_phase,
            snapshot_ttl_ms,
            compression,
            identity: local.execution_identity(),
        };

        for (r_idx, shard) in remote_shards.iter().enumerate() {
            let candidates = ordered_shard_candidates(&self.config, &self.read_rr, shard);
            let mut active_members = Vec::new();
            let mut active_endpoints = Vec::new();
            let mut skipped_err: Option<Error> = None;
            for member in candidates {
                if self.should_skip_known_offline_member(member) {
                    skipped_err.get_or_insert_with(|| offline_error(member));
                    continue;
                }
                active_endpoints.push(member.endpoint.clone());
                active_members.push(Arc::clone(member));
            }
            if active_endpoints.is_empty() {
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(skipped_err.unwrap_or_else(|| {
                        Error::new(
                            ErrorCode::IoError,
                            format!("all members of shard '{}' are unavailable", shard.id),
                        )
                    }));
                }
                continue;
            }
            requests.push(ShardSearchScatterFallbackRequest {
                shard_id: shard.id.clone(),
                primary_id: shard.primary.endpoint.id.clone(),
                candidates: active_endpoints,
                request: base_req.clone(),
            });
            shard_meta.push(ScatterShardMeta {
                shard_idx: r_idx + 1,
                shard,
                members: active_members,
                skipped_err,
            });
        }

        if let Some(err) = fatal_err {
            return Err(err);
        }

        let pending = Arc::clone(&self.transport).start_search_scatter_many(requests);
        let local_t0 = Instant::now();
        let local_res = local.execute_search_scatter(
            &plan.db,
            &plan.table,
            &resolved.branches,
            scatter_settings,
            bm25_global_stats,
            resolved.two_phase,
            snapshot_ttl_ms,
        );
        let local_ns = elapsed_ns(local_t0);
        let remote_outcomes = pending.wait();

        let mut captures = Vec::with_capacity(1 + remote_outcomes.len());
        let mut shard_metrics: Vec<ShardStageMetrics> = if telemetry.is_some() {
            Vec::with_capacity(1 + remote_outcomes.len())
        } else {
            Vec::new()
        };

        // Register remote tokens immediately even if `local_res` failed, so Drop cleans up.
        let mut remote_fatal: Option<Error> = None;
        for (
            ScatterShardMeta {
                shard_idx,
                shard,
                members,
                skipped_err,
            },
            (outcome, elapsed),
        ) in shard_meta.into_iter().zip(remote_outcomes)
        {
            for (failed_id, err) in &outcome.failed {
                if let Some(member) = members.iter().find(|m| m.endpoint.id == *failed_id) {
                    if is_transport_error(err) {
                        self.mark_member_offline(member, err);
                    }
                    self.log_cluster(
                        ClusterLogLevel::Warning,
                        &format!(
                            "Shard '{}': search scatter on {} '{}' failed: {err}",
                            shard.id,
                            member.role.as_str(),
                            member.endpoint.id
                        ),
                    );
                }
            }
            match outcome.result {
                Ok(Some(resp)) => {
                    let answered_member = outcome
                        .answered_id
                        .as_ref()
                        .and_then(|id| members.iter().find(|m| m.endpoint.id == *id))
                        .cloned();
                    let answered_endpoint = answered_member.as_ref().map(|m| m.endpoint.clone());
                    if let Some(idx) = outcome.answered_index
                        && (idx > 0 || skipped_err.is_some())
                        && let Some(id) = &outcome.answered_id
                        && id != &shard.primary.endpoint.id
                    {
                        self.log_cluster(
                            ClusterLogLevel::Warning,
                            &format!(
                                "Shard '{}': primary '{}' unavailable; served search scatter from replica '{id}'",
                                shard.id, shard.primary.endpoint.id
                            ),
                        );
                    }
                    let token = resp.snapshot_token;
                    if token != 0
                        && let Some(ep) = answered_endpoint.clone()
                    {
                        lease_guard.register_remote(ep, token);
                    }
                    if telemetry.is_some() {
                        shard_metrics.push(ShardStageMetrics {
                            shard_id: shard.id.clone(),
                            wall_ms: ns_to_ms(elapsed),
                            rows: resp.total_rows(),
                            wire_bytes: resp.wire_bytes,
                        });
                    }
                    captures.push(ShardScatterCapture {
                        shard_idx,
                        shard_id: shard.id.clone(),
                        answered_endpoint,
                        answered_member,
                        snapshot_token: token,
                        response: resp,
                    });
                }
                Ok(None) => {
                    if telemetry.is_some() {
                        shard_metrics.push(ShardStageMetrics {
                            shard_id: shard.id.clone(),
                            wall_ms: ns_to_ms(elapsed),
                            rows: 0,
                            wire_bytes: 0,
                        });
                    }
                }
                Err(err) => {
                    if (!is_transport_error(&err) || self.config.on_node_error == OnNodeError::Fail)
                        && remote_fatal.is_none()
                    {
                        remote_fatal = Some(err);
                    }
                }
            }
        }

        // Now inspect the local shard outcome (treating missing table on local shard cleanly if
        // remote shards hold the data).
        match local_res {
            Ok(local_resp) => {
                let tok = local_resp.snapshot_token;
                if tok != 0 {
                    *local_token = Some(tok);
                }
                if telemetry.is_some() {
                    shard_metrics.insert(
                        0,
                        ShardStageMetrics {
                            shard_id: local_shard_id.to_owned(),
                            wall_ms: ns_to_ms(local_ns),
                            rows: local_resp.total_rows(),
                            wire_bytes: 0,
                        },
                    );
                }
                captures.insert(
                    0,
                    ShardScatterCapture {
                        shard_idx: 0,
                        shard_id: local_shard_id.to_owned(),
                        answered_endpoint: None,
                        answered_member: None,
                        snapshot_token: tok,
                        response: local_resp,
                    },
                );
            }
            Err(err) if is_missing_object_error(&err) && !captures.is_empty() => {
                if telemetry.is_some() {
                    shard_metrics.insert(
                        0,
                        ShardStageMetrics {
                            shard_id: local_shard_id.to_owned(),
                            wall_ms: ns_to_ms(local_ns),
                            rows: 0,
                            wire_bytes: 0,
                        },
                    );
                }
            }
            Err(err) => return Err(err),
        }

        if let Some(err) = remote_fatal {
            return Err(err);
        }
        check_deadline(deadline)?;

        if let Some(tel) = telemetry {
            let wall_ms = ns_to_ms(elapsed_ns(stage_t0));
            let rows = shard_metrics
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.rows));
            let exchange_bytes = shard_metrics
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.wire_bytes));
            let stage_id = tel.stages.len() as u16;
            tel.stages.push(DistributedStageProfile::new(
                stage_id,
                stage_id,
                "AllShards",
                "Gather",
                format!(
                    "ScatterTopK(branches={}, two_phase={})",
                    resolved.branches.len(),
                    resolved.two_phase
                ),
                wall_ms,
                rows,
                exchange_bytes,
                shard_metrics,
            ));
        }

        Ok(captures)
    }

    /**
     * Step D (`FetchingPayload`): batch-fetch deferred heavy payload columns exclusively from
     * winning shards strictly using the exact node and `snapshot_token` from Phase 1.
     */
    #[allow(clippy::too_many_arguments)]
    fn run_step_d_fetch_payload(
        &self,
        local: &mut dyn LocalExecutor,
        resolved: &ResolvedSearchExecution,
        captures: &[ShardScatterCapture],
        merged: &MergedWinners,
        compression: WireCompression,
        deadline: Option<Instant>,
        lease_guard: &mut SearchLeaseGuard,
        local_token: &mut Option<u64>,
        telemetry: Option<&mut SearchTelemetryCollector>,
    ) -> Result<Vec<Vec<Value>>, FetchStepError> {
        check_deadline(deadline).map_err(FetchStepError::Fatal)?;
        let stage_t0 = Instant::now();
        let winner_count = merged.len();

        // Map shard_idx -> capture lookup.
        let capture_by_shard: HashMap<usize, &ShardScatterCapture> =
            captures.iter().map(|c| (c.shard_idx, c)).collect();

        // Group `(winner_pos, RowLocator)` by `shard_idx`.
        let mut by_shard: HashMap<usize, Vec<(usize, RowLocator)>> = HashMap::new();
        match merged {
            MergedWinners::Single { winners, .. } => {
                for (w_pos, w) in winners.iter().enumerate() {
                    let Some(loc) = w.locator else {
                        return Err(FetchStepError::FallbackToOnePhase(Error::internal(
                            "missing row locator for Phase-2 fetch winner",
                        )));
                    };
                    by_shard.entry(w.shard_idx).or_default().push((w_pos, loc));
                }
            }
            MergedWinners::Rrf { winners, .. } => {
                for (w_pos, w) in winners.iter().enumerate() {
                    let Some(loc) = w.locator else {
                        return Err(FetchStepError::FallbackToOnePhase(Error::internal(
                            "missing row locator for Phase-2 RRF fetch winner",
                        )));
                    };
                    by_shard.entry(w.shard_idx).or_default().push((w_pos, loc));
                }
            }
        }

        // Release leases on every non-winning shard before issuing Phase-2 fetches.
        let mut winning_remote_tokens: HashSet<(String, u64)> = HashSet::new();
        for &shard_idx in by_shard.keys() {
            if shard_idx != 0
                && let Some(cap) = capture_by_shard.get(&shard_idx)
                && let Some(ref ep) = cap.answered_endpoint
                && cap.snapshot_token != 0
            {
                winning_remote_tokens.insert((ep.id.clone(), cap.snapshot_token));
            }
        }
        lease_guard.release_non_winning_remotes(&winning_remote_tokens);
        if !by_shard.contains_key(&0) {
            release_local_token(local, local_token);
        }

        // Prepare parallel remote `FetchByLocator` tasks (strictly targeting Phase-1 endpoints).
        let remote_col_u32: Vec<u32> = resolved
            .phase2_table_columns
            .iter()
            .map(|&c| u32::try_from(c).unwrap_or(u32::MAX))
            .collect();

        struct RemoteFetchMeta<'a> {
            capture: &'a ShardScatterCapture,
            winner_positions: Vec<usize>,
        }

        let mut remote_tasks: Vec<(NodeEndpoint, FetchByLocatorRequest)> = Vec::new();
        let mut remote_meta: Vec<RemoteFetchMeta<'_>> = Vec::new();
        let mut local_work: Option<(Vec<usize>, Vec<RowLocator>)> = None;

        for (shard_idx, pairs) in by_shard {
            let (positions, locators): (Vec<usize>, Vec<RowLocator>) = pairs.into_iter().unzip();
            if shard_idx == 0 {
                local_work = Some((positions, locators));
                continue;
            }
            let Some(&cap) = capture_by_shard.get(&shard_idx) else {
                return Err(FetchStepError::FallbackToOnePhase(Error::internal(
                    "missing shard capture for Phase-2 fetch",
                )));
            };
            let Some(ref ep) = cap.answered_endpoint else {
                return Err(FetchStepError::FallbackToOnePhase(Error::internal(
                    "missing answered endpoint for Phase-2 fetch",
                )));
            };
            if cap.snapshot_token == 0 {
                return Err(FetchStepError::FallbackToOnePhase(Error::new(
                    ErrorCode::SearchSnapshotExpired,
                    "missing snapshot token for Phase-2 fetch",
                )));
            }
            remote_tasks.push((
                ep.clone(),
                FetchByLocatorRequest {
                    snapshot_token: cap.snapshot_token,
                    release_snapshot: true,
                    compression,
                    columns: remote_col_u32.clone(),
                    locators,
                },
            ));
            remote_meta.push(RemoteFetchMeta {
                capture: cap,
                winner_positions: positions,
            });
        }

        let pending = if remote_tasks.is_empty() {
            None
        } else {
            Some(Arc::clone(&self.transport).start_fetch_by_locator_many(remote_tasks))
        };

        // Run local Phase-2 fetch concurrently with remote fetches.
        let mut payload_by_winner: Vec<Option<Vec<Value>>> = vec![None; winner_count];
        let mut shard_metrics: Vec<ShardStageMetrics> = Vec::new();
        let mut local_err: Option<FetchStepError> = None;

        if let Some((positions, locators)) = local_work {
            let tok = local_token.take().unwrap_or(0);
            let local_t0 = Instant::now();
            match local.fetch_rows_by_locator(tok, &locators, &resolved.phase2_table_columns, true)
            {
                Ok(block) => {
                    let ns = elapsed_ns(local_t0);
                    let fetched_rows = block.to_rows().map_err(FetchStepError::Fatal)?;
                    let expected_cols = resolved.phase2_table_columns.len();
                    if fetched_rows.len() != positions.len()
                        || block.schema().types().len() != expected_cols
                    {
                        local_err = Some(FetchStepError::FallbackToOnePhase(Error::internal(
                            format!(
                                "local Phase-2 fetch returned {}x{} shape, expected {}x{expected_cols}",
                                fetched_rows.len(),
                                block.schema().types().len(),
                                positions.len()
                            ),
                        )));
                    } else {
                        if telemetry.is_some()
                            && let Some(local_cap) = capture_by_shard.get(&0)
                        {
                            shard_metrics.push(ShardStageMetrics {
                                shard_id: local_cap.shard_id.clone(),
                                wall_ms: ns_to_ms(ns),
                                rows: fetched_rows.len() as u64,
                                wire_bytes: 0,
                            });
                        }
                        for (w_pos, vals) in positions.into_iter().zip(fetched_rows) {
                            payload_by_winner[w_pos] = Some(vals);
                        }
                    }
                }
                Err(err) => {
                    local_err = Some(classify_fetch_error(err));
                }
            }
        }

        let remote_outcomes = pending.map_or_else(Vec::new, |p| p.wait());
        let mut remote_err: Option<FetchStepError> = None;

        for (meta, (res, elapsed)) in remote_meta.into_iter().zip(remote_outcomes) {
            let cap = meta.capture;
            match res {
                Ok(FetchByLocatorResponse { blocks, wire_bytes }) => {
                    if let Some(ref ep) = cap.answered_endpoint {
                        lease_guard.disarm_remote(&ep.id, cap.snapshot_token);
                    }
                    let expected_cols = resolved.phase2_table_columns.len();
                    let mut fetched_rows = Vec::with_capacity(meta.winner_positions.len());
                    let mut width_mismatch = false;
                    for block in blocks {
                        if block.rows() > 0 {
                            if block.schema().types().len() != expected_cols {
                                width_mismatch = true;
                                break;
                            }
                            fetched_rows.extend(block.to_rows().map_err(FetchStepError::Fatal)?);
                        }
                    }
                    if width_mismatch || fetched_rows.len() != meta.winner_positions.len() {
                        if remote_err.is_none() {
                            remote_err = Some(FetchStepError::FallbackToOnePhase(Error::new(
                                ErrorCode::ProtocolError,
                                format!(
                                    "shard '{}' Phase-2 fetch returned unexpected block shape (rows={}, expected={}, cols={expected_cols})",
                                    cap.shard_id,
                                    fetched_rows.len(),
                                    meta.winner_positions.len()
                                ),
                            )));
                        }
                        continue;
                    }
                    if telemetry.is_some() {
                        shard_metrics.push(ShardStageMetrics {
                            shard_id: cap.shard_id.clone(),
                            wall_ms: ns_to_ms(elapsed),
                            rows: fetched_rows.len() as u64,
                            wire_bytes,
                        });
                    }
                    for (w_pos, vals) in meta.winner_positions.into_iter().zip(fetched_rows) {
                        payload_by_winner[w_pos] = Some(vals);
                    }
                }
                Err(err) => {
                    if err.error_code() == ErrorCode::SearchSnapshotExpired
                        && let Some(ref ep) = cap.answered_endpoint
                    {
                        lease_guard.disarm_remote(&ep.id, cap.snapshot_token);
                    }
                    if is_transport_error(&err)
                        && let Some(ref member) = cap.answered_member
                    {
                        self.mark_member_offline(member, &err);
                    }
                    if remote_err.is_none() {
                        remote_err = Some(classify_fetch_error(err));
                    }
                }
            }
        }

        if let Some(err) = local_err.or(remote_err) {
            return Err(err);
        }
        check_deadline(deadline).map_err(FetchStepError::Fatal)?;

        let mut out = Vec::with_capacity(winner_count);
        for slot in payload_by_winner {
            match slot {
                Some(vals) => out.push(vals),
                None => {
                    return Err(FetchStepError::FallbackToOnePhase(Error::internal(
                        "incomplete Phase-2 payload stitch",
                    )));
                }
            }
        }

        if let Some(tel) = telemetry {
            let wall_ms = ns_to_ms(elapsed_ns(stage_t0));
            let rows = shard_metrics
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.rows));
            let exchange_bytes = shard_metrics
                .iter()
                .fold(0u64, |acc, m| acc.saturating_add(m.wire_bytes));
            let stage_id = tel.stages.len() as u16;
            tel.stages.push(DistributedStageProfile::new(
                stage_id,
                stage_id,
                "WinningShards",
                "Gather",
                format!(
                    "FetchByLocator(cols={}, winners={winner_count})",
                    resolved.phase2_column_names.join(", ")
                ),
                wall_ms,
                rows,
                exchange_bytes,
                shard_metrics,
            ));
        }

        Ok(out)
    }

    fn should_skip_known_offline_member(&self, member: &RemoteMember) -> bool {
        let h = member.health();
        if !h.probed || h.alive {
            return false;
        }
        let Some(last) = h.last_checked else {
            return false;
        };
        last.elapsed() < Duration::from_millis(self.config.health_interval_ms)
    }
}

enum FetchStepError {
    FallbackToOnePhase(Error),
    Fatal(Error),
}

fn classify_fetch_error(err: Error) -> FetchStepError {
    if err.error_code() == ErrorCode::SearchSnapshotExpired || is_transport_error(&err) {
        FetchStepError::FallbackToOnePhase(err)
    } else {
        FetchStepError::Fatal(err)
    }
}

fn release_local_token(local: &dyn LocalExecutor, token: &mut Option<u64>) {
    if let Some(tok) = token.take()
        && tok != 0
    {
        let _ = local.release_search_snapshot(tok);
    }
}

fn check_deadline(deadline: Option<Instant>) -> Result<(), Error> {
    if let Some(dl) = deadline
        && Instant::now() >= dl
    {
        return Err(Error::new(
            ErrorCode::TimeoutExceeded,
            "distributed search exceeded max_query_time",
        ));
    }
    Ok(())
}

fn all_non_empty_shards_have_locators(captures: &[ShardScatterCapture]) -> bool {
    for cap in captures {
        let shard_rows = cap.response.total_rows();
        if shard_rows == 0 {
            continue;
        }
        if cap.snapshot_token == 0 {
            return false;
        }
        for branch in &cap.response.branches {
            if branch.total_rows() > 0 && !branch.has_row_locator {
                return false;
            }
        }
    }
    true
}

/**
 * Merge session overrides, request settings, and statement-level `SETTINGS` in exact precedence order.
 */
fn merge_search_settings(
    session: Vec<Setting>,
    request: &[Setting],
    stmt: &[Setting],
) -> Vec<Setting> {
    let mut merged = session;
    for s in request.iter().chain(stmt.iter()) {
        if let Some(existing) = merged
            .iter_mut()
            .find(|e| e.name.eq_ignore_ascii_case(&s.name))
        {
            existing.value = s.value.clone();
        } else {
            merged.push(s.clone());
        }
    }
    merged
}

/**
 * Build internal Phase-1 scatter settings, lifting `max_limit_for_vector_search_queries`
 * when oversampling expands a valid user `LIMIT` above the configured limit.
 */
fn build_scatter_settings(
    base: &[Setting],
    eff: &EffectiveSearchSettings,
    resolved: &ResolvedSearchExecution,
) -> Vec<Setting> {
    let mut out = base.to_vec();
    let max_logical = resolved.logical_limits.iter().copied().max().unwrap_or(0) as u64;
    let max_shard = resolved.shard_limits.iter().copied().max().unwrap_or(0) as u64;

    if max_logical <= eff.max_limit_for_vector_search_queries
        && max_shard > eff.max_limit_for_vector_search_queries
    {
        if let Some(existing) = out.iter_mut().find(|s| {
            s.name
                .eq_ignore_ascii_case("max_limit_for_vector_search_queries")
        }) {
            existing.value = Literal::number(max_shard);
        } else {
            out.push(Setting {
                name: "max_limit_for_vector_search_queries".to_owned(),
                value: Literal::number(max_shard),
            });
        }
    }
    out
}

/**
 * Step C (`MergingScores`): merge Phase-1 shard candidates with [`MemoryTracker`] /
 * [`Reservation`] accounting, deadline checks, exact global RRF fusion, deterministic
 * tie-breaking, and `OFFSET`/`LIMIT` slicing.
 */
fn merge_search_candidates(
    plan: &DistributedSearchPlan,
    resolved: &ResolvedSearchExecution,
    captures: &[ShardScatterCapture],
    max_query_memory: u64,
    deadline: Option<Instant>,
) -> Result<(MergedWinners, u64), Error> {
    let tracker = if max_query_memory > 0 {
        MemoryTracker::new(max_query_memory)
    } else {
        MemoryTracker::unlimited()
    };
    let mut reservation = Reservation::batched(&tracker);

    let out = match &plan.mode {
        SearchPlanMode::SingleBranch(_) => {
            merge_single_branch(plan, resolved, captures, &mut reservation, deadline)?
        }
        SearchPlanMode::HybridRrf(rrf) => {
            merge_hybrid_rrf(plan, rrf, resolved, captures, &mut reservation, deadline)?
        }
    };
    reservation.settle();
    Ok(out)
}

fn merge_single_branch(
    plan: &DistributedSearchPlan,
    resolved: &ResolvedSearchExecution,
    captures: &[ShardScatterCapture],
    reservation: &mut Reservation,
    deadline: Option<Instant>,
) -> Result<(MergedWinners, u64), Error> {
    // Locate the Phase-1 schema (stripping trailing `_row_locator` when present).
    let mut phase1_columns: Vec<String> = Vec::new();
    let mut phase1_types: Vec<DataType> = Vec::new();

    for cap in captures {
        if let Some(branch) = cap.response.branches.first()
            && !branch.columns.is_empty()
        {
            let keep = if branch.has_row_locator {
                branch.columns.len().saturating_sub(1)
            } else {
                branch.columns.len()
            };
            phase1_columns = branch.columns[..keep].to_vec();
            phase1_types = branch.types[..keep].to_vec();
            break;
        }
    }

    if phase1_columns.is_empty() {
        return Ok((
            MergedWinners::Single {
                phase1_columns,
                phase1_types,
                winners: Vec::new(),
            },
            0,
        ));
    }

    let expected_p1_cols = phase1_columns.len();
    let visible_p1_cols = expected_p1_cols.saturating_sub(resolved.single_hidden_sort_count);

    // Resolve sort key indices against Phase-1 columns.
    let mut sort_keys: Vec<(usize, SortOrder)> =
        Vec::with_capacity(resolved.single_sort_keys.len());
    for (target, order) in &resolved.single_sort_keys {
        let idx = match target {
            SearchSortTarget::VisibleIndex(i) => {
                if *i >= expected_p1_cols {
                    return Err(Error::internal(format!(
                        "search sort column index {i} out of bounds ({expected_p1_cols} columns)"
                    )));
                }
                *i
            }
            SearchSortTarget::ByName(name) => phase1_columns[..visible_p1_cols]
                .iter()
                .position(|c| c.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    Error::internal(format!(
                        "search ORDER BY column '{name}' not found in Phase-1 schema"
                    ))
                })?,
            SearchSortTarget::Hidden(h) => {
                let idx = visible_p1_cols + *h;
                if idx >= expected_p1_cols {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "search hidden sort column index {idx} out of bounds ({expected_p1_cols} columns)"
                        ),
                    ));
                }
                idx
            }
        };
        sort_keys.push((idx, *order));
    }

    struct Candidate {
        shard_idx: usize,
        shard_id: String,
        row_in_shard: usize,
        locator: Option<RowLocator>,
        row: Row,
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    let mut total_candidates = 0u64;

    for cap in captures {
        check_deadline(deadline)?;
        let Some(branch) = cap.response.branches.first() else {
            continue;
        };
        let expected_raw_cols = if branch.has_row_locator {
            expected_p1_cols + 1
        } else {
            expected_p1_cols
        };
        if !branch.columns.is_empty() && branch.columns.len() != expected_raw_cols {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "shard '{}' returned {} columns, expected {expected_raw_cols}",
                    cap.shard_id,
                    branch.columns.len()
                ),
            ));
        }

        let mut row_in_shard = 0usize;
        for block in &branch.blocks {
            check_deadline(deadline)?;
            if block.rows() == 0 {
                continue;
            }
            if block.schema().types().len() != expected_raw_cols {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "shard '{}' returned block with {} columns, expected {expected_raw_cols}",
                        cap.shard_id,
                        block.schema().types().len()
                    ),
                ));
            }
            for mut row in block.to_rows()? {
                let locator = if branch.has_row_locator {
                    let loc_val = row.pop().ok_or_else(|| {
                        Error::new(ErrorCode::ProtocolError, "missing trailing _row_locator")
                    })?;
                    Some(decode_row_locator(&loc_val)?)
                } else {
                    None
                };
                let bytes = estimate_row_bytes(&row).saturating_add(64);
                reservation.grow(bytes)?;
                total_candidates = total_candidates.saturating_add(1);
                candidates.push(Candidate {
                    shard_idx: cap.shard_idx,
                    shard_id: cap.shard_id.clone(),
                    row_in_shard,
                    locator,
                    row,
                });
                row_in_shard += 1;
            }
        }
    }

    check_deadline(deadline)?;
    candidates.sort_by(|a, b| {
        for &(col_idx, order) in &sort_keys {
            let ord = order.compare(&phase1_types[col_idx], &a.row[col_idx], &b.row[col_idx]);
            if !ord.is_eq() {
                return ord;
            }
        }
        a.shard_id
            .cmp(&b.shard_id)
            .then_with(|| a.row_in_shard.cmp(&b.row_in_shard))
    });

    // Apply OFFSET and LIMIT.
    let winners: Vec<SingleBranchWinner> = candidates
        .into_iter()
        .skip(plan.offset)
        .take(plan.limit)
        .map(|mut c| {
            c.row.truncate(visible_p1_cols);
            SingleBranchWinner {
                shard_idx: c.shard_idx,
                locator: c.locator,
                phase1_row: c.row,
            }
        })
        .collect();

    phase1_columns.truncate(visible_p1_cols);
    phase1_types.truncate(visible_p1_cols);

    Ok((
        MergedWinners::Single {
            phase1_columns,
            phase1_types,
            winners,
        },
        total_candidates,
    ))
}

/**
 * Mathematically exact global Reciprocal Rank Fusion across shards:
 * 1. For each branch `b`, merge all shard candidates in exact `(score_b, tie_breakers_b)` order,
 *    truncate to the branch's global `K_b`, and assign exact 1-based global ranks `1..=m_b`.
 * 2. Accumulate `sum(w_b * reciprocal_rank(rank, k_b))` per `FusionKey` (group key tuple).
 * 3. Sort fused rows by outer `ORDER BY` + deterministic `FusionKey` tie-breaker and apply
 *    `OFFSET`/`LIMIT`.
 */
fn merge_hybrid_rrf(
    plan: &DistributedSearchPlan,
    rrf: &crate::search_plan::HybridRrfPlan,
    resolved: &ResolvedSearchExecution,
    captures: &[ShardScatterCapture],
    reservation: &mut Reservation,
    deadline: Option<Instant>,
) -> Result<(MergedWinners, u64), Error> {
    let group_key_count = resolved.rrf_group_key_count;
    let mut group_key_types: Vec<DataType> = Vec::new();
    let mut extra_types: Vec<DataType> = Vec::new();
    let mut total_candidates = 0u64;

    struct FusedEntry {
        rrf_score: f64,
        /** Best (lowest) global rank that populated `shard_idx`/`locator`/`phase1_extras`. */
        best_rank: usize,
        best_branch_id: u16,
        best_shard_id: String,
        best_row_in_shard: usize,
        shard_idx: usize,
        locator: Option<RowLocator>,
        phase1_extras: Vec<Value>,
    }

    let mut fused: HashMap<Vec<Value>, FusedEntry> = HashMap::new();

    for (b_idx, branch_spec) in rrf.branches.iter().enumerate() {
        check_deadline(deadline)?;
        let branch_id = branch_spec.branch_id;
        let tie_count = branch_spec.tie_breakers.len();
        let extra_start = resolved
            .rrf_branch_extra_start
            .get(b_idx)
            .copied()
            .unwrap_or(group_key_count + 1 + tie_count);

        let mut score_type: Option<DataType> = None;
        let mut tie_types: Vec<DataType> = Vec::new();

        struct BranchHit {
            shard_idx: usize,
            shard_id: String,
            row_in_shard: usize,
            locator: Option<RowLocator>,
            group_key: Vec<Value>,
            score: Value,
            ties: Vec<Value>,
            extras: Vec<Value>,
        }

        let mut branch_hits: Vec<BranchHit> = Vec::new();

        for cap in captures {
            check_deadline(deadline)?;
            let Some(branch_out) = cap
                .response
                .branches
                .iter()
                .find(|b| b.branch_id == branch_id)
            else {
                continue;
            };
            let logical_cols = if branch_out.has_row_locator {
                branch_out.types.len().saturating_sub(1)
            } else {
                branch_out.types.len()
            };
            if logical_cols < group_key_count + 1 + tie_count {
                if branch_out.total_rows() == 0 {
                    continue;
                }
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "shard '{}' branch #{branch_id} returned {logical_cols} columns, expected at least {}",
                        cap.shard_id,
                        group_key_count + 1 + tie_count
                    ),
                ));
            }
            if group_key_types.is_empty() && logical_cols >= group_key_count {
                group_key_types = branch_out.types[..group_key_count].to_vec();
            }
            if score_type.is_none() {
                score_type = Some(branch_out.types[group_key_count].clone());
                tie_types =
                    branch_out.types[group_key_count + 1..group_key_count + 1 + tie_count].to_vec();
            }
            if extra_types.is_empty() && logical_cols > extra_start {
                extra_types = branch_out.types[extra_start..logical_cols].to_vec();
            }

            let mut row_in_shard = 0usize;
            for block in &branch_out.blocks {
                check_deadline(deadline)?;
                if block.rows() == 0 {
                    continue;
                }
                if block.schema().types().len() != branch_out.types.len() {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "shard '{}' branch #{branch_id} block has {} columns, header declared {}",
                            cap.shard_id,
                            block.schema().types().len(),
                            branch_out.types.len()
                        ),
                    ));
                }
                for mut row in block.to_rows()? {
                    let locator = if branch_out.has_row_locator {
                        let loc_val = row.pop().ok_or_else(|| {
                            Error::new(ErrorCode::ProtocolError, "missing trailing _row_locator")
                        })?;
                        Some(decode_row_locator(&loc_val)?)
                    } else {
                        None
                    };
                    if row.len() < group_key_count + 1 + tie_count {
                        return Err(Error::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "shard '{}' branch #{branch_id} row has {} columns, expected at least {}",
                                cap.shard_id,
                                row.len(),
                                group_key_count + 1 + tie_count
                            ),
                        ));
                    }
                    let bytes = estimate_row_bytes(&row).saturating_add(64);
                    reservation.grow(bytes)?;
                    total_candidates = total_candidates.saturating_add(1);

                    let extras = if row.len() > extra_start {
                        row.split_off(extra_start)
                    } else {
                        Vec::new()
                    };
                    let mut rest = row.split_off(group_key_count);
                    let score = rest.remove(0);
                    let ties = rest;
                    let group_key = row;

                    branch_hits.push(BranchHit {
                        shard_idx: cap.shard_idx,
                        shard_id: cap.shard_id.clone(),
                        row_in_shard,
                        locator,
                        group_key,
                        score,
                        ties,
                        extras,
                    });
                    row_in_shard += 1;
                }
            }
        }

        if branch_hits.is_empty() {
            continue;
        }
        let Some(score_ty) = score_type else {
            continue;
        };

        // Sort branch candidates globally in exact `(score_b, tie_breakers_b...)` order.
        branch_hits.sort_by(|a, b| {
            let ord = branch_spec
                .score_order
                .compare(&score_ty, &a.score, &b.score);
            if !ord.is_eq() {
                return ord;
            }
            for (t_idx, (_, tie_ord)) in branch_spec.tie_breakers.iter().enumerate() {
                let ord = tie_ord.compare(&tie_types[t_idx], &a.ties[t_idx], &b.ties[t_idx]);
                if !ord.is_eq() {
                    return ord;
                }
            }
            a.shard_id
                .cmp(&b.shard_id)
                .then_with(|| a.row_in_shard.cmp(&b.row_in_shard))
        });

        // Truncate to the branch's global `LIMIT K_b` and assign exact 1-based global ranks.
        branch_hits.truncate(branch_spec.branch_limit);

        for (zero_rank, hit) in branch_hits.into_iter().enumerate() {
            if zero_rank % 1024 == 0 {
                check_deadline(deadline)?;
            }
            let rank = (zero_rank + 1) as u64;
            let base_rrf = reciprocal_rank(rank, branch_spec.rrf_k).ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "rrf_score rank must be positive and rank + rank_constant must not overflow",
                )
            })?;
            let contrib = branch_spec.weight * base_rrf;
            if !contrib.is_finite() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "rrf_score weighted contribution must be finite",
                ));
            }

            if let Some(entry) = fused.get_mut(&hit.group_key) {
                let next_score = entry.rrf_score + contrib;
                if !next_score.is_finite() {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "accumulated rrf_score overflowed finite float range",
                    ));
                }
                entry.rrf_score = next_score;
                let better_provenance = (zero_rank, branch_id, &hit.shard_id, hit.row_in_shard)
                    < (
                        entry.best_rank,
                        entry.best_branch_id,
                        &entry.best_shard_id,
                        entry.best_row_in_shard,
                    );
                if better_provenance {
                    entry.best_rank = zero_rank;
                    entry.best_branch_id = branch_id;
                    entry.best_shard_id = hit.shard_id;
                    entry.best_row_in_shard = hit.row_in_shard;
                    entry.shard_idx = hit.shard_idx;
                    entry.locator = hit.locator;
                    entry.phase1_extras = hit.extras;
                }
            } else {
                let key_bytes = estimate_row_bytes(&hit.group_key)
                    .saturating_add(estimate_row_bytes(&hit.extras))
                    .saturating_add(128);
                reservation.grow(key_bytes)?;
                fused.insert(
                    hit.group_key,
                    FusedEntry {
                        rrf_score: contrib,
                        best_rank: zero_rank,
                        best_branch_id: branch_id,
                        best_shard_id: hit.shard_id,
                        best_row_in_shard: hit.row_in_shard,
                        shard_idx: hit.shard_idx,
                        locator: hit.locator,
                        phase1_extras: hit.extras,
                    },
                );
            }
        }
    }

    check_deadline(deadline)?;

    // Collect fused entries and sort deterministically by outer `ORDER BY` + `FusionKey`.
    let mut entries: Vec<(Vec<Value>, FusedEntry)> = fused.into_iter().collect();

    // Precompute types of each outer output slot that can participate in outer ORDER BY.
    let outer_sort_types: Vec<DataType> = rrf
        .outer_sort_keys
        .iter()
        .map(|&(out_idx, _)| match &resolved.output_sources[out_idx] {
            OutputColumnSource::RrfGroupKey { key_idx, .. } => group_key_types
                .get(*key_idx)
                .cloned()
                .unwrap_or(DataType::UInt64),
            OutputColumnSource::RrfScore { .. } => DataType::Float64,
            OutputColumnSource::RrfExtraPhase1 { extra_idx, .. } => extra_types
                .get(*extra_idx)
                .cloned()
                .unwrap_or(DataType::String),
            OutputColumnSource::Phase2 { data_type, .. } => data_type.clone(),
            OutputColumnSource::Phase1 { .. } => DataType::Float64,
        })
        .collect();

    entries.sort_by(|(ka, ea), (kb, eb)| {
        for (s_pos, &(out_idx, order)) in rrf.outer_sort_keys.iter().enumerate() {
            let ty = &outer_sort_types[s_pos];
            let ord = match &resolved.output_sources[out_idx] {
                OutputColumnSource::RrfGroupKey { key_idx, .. } => {
                    order.compare(ty, &ka[*key_idx], &kb[*key_idx])
                }
                OutputColumnSource::RrfScore { .. } => order.compare(
                    &DataType::Float64,
                    &Value::Float64(ea.rrf_score),
                    &Value::Float64(eb.rrf_score),
                ),
                OutputColumnSource::RrfExtraPhase1 { extra_idx, .. } => order.compare(
                    ty,
                    ea.phase1_extras.get(*extra_idx).unwrap_or(&Value::Null),
                    eb.phase1_extras.get(*extra_idx).unwrap_or(&Value::Null),
                ),
                OutputColumnSource::Phase1 { .. } | OutputColumnSource::Phase2 { .. } => {
                    Ordering::Equal
                }
            };
            if !ord.is_eq() {
                return ord;
            }
        }
        // Deterministic tie-break on FusionKey values.
        for (k_idx, (va, vb)) in ka.iter().zip(kb.iter()).enumerate() {
            let ty = group_key_types.get(k_idx).unwrap_or(&DataType::UInt64);
            let ord = SortOrder::ASC.compare(ty, va, vb);
            if !ord.is_eq() {
                return ord;
            }
        }
        Ordering::Equal
    });

    let winners: Vec<RrfWinner> = entries
        .into_iter()
        .skip(plan.offset)
        .take(plan.limit)
        .map(|(group_key, e)| RrfWinner {
            shard_idx: e.shard_idx,
            locator: e.locator,
            group_key,
            rrf_score: e.rrf_score,
            phase1_extras: e.phase1_extras,
        })
        .collect();

    Ok((
        MergedWinners::Rrf {
            group_key_types,
            extra_types,
            winners,
        },
        total_candidates,
    ))
}

fn stitch_one_phase_result(
    resolved: &ResolvedSearchExecution,
    merged: MergedWinners,
) -> Result<QueryResult, Error> {
    match merged {
        MergedWinners::Single {
            phase1_columns,
            phase1_types,
            winners,
        } => {
            let rows = winners.into_iter().map(|w| w.phase1_row).collect();
            Ok(QueryResult {
                columns: phase1_columns,
                types: phase1_types,
                rows,
            })
        }
        MergedWinners::Rrf {
            group_key_types,
            extra_types,
            winners,
        } => {
            let mut columns = Vec::with_capacity(resolved.output_sources.len());
            let mut types = Vec::with_capacity(resolved.output_sources.len());
            for src in &resolved.output_sources {
                match src {
                    OutputColumnSource::RrfGroupKey { key_idx, name } => {
                        columns.push(name.clone());
                        types.push(
                            group_key_types
                                .get(*key_idx)
                                .cloned()
                                .unwrap_or(DataType::UInt64),
                        );
                    }
                    OutputColumnSource::RrfScore { name } => {
                        columns.push(name.clone());
                        types.push(DataType::Float64);
                    }
                    OutputColumnSource::RrfExtraPhase1 { extra_idx, name } => {
                        columns.push(name.clone());
                        types.push(
                            extra_types
                                .get(*extra_idx)
                                .cloned()
                                .unwrap_or(DataType::String),
                        );
                    }
                    OutputColumnSource::Phase2 {
                        name, data_type, ..
                    } => {
                        columns.push(name.clone());
                        types.push(data_type.clone());
                    }
                    OutputColumnSource::Phase1 { .. } => {
                        return Err(Error::internal(
                            "unexpected Phase1 output source in RRF stitch",
                        ));
                    }
                }
            }
            let mut rows = Vec::with_capacity(winners.len());
            for w in winners {
                let mut row = Vec::with_capacity(resolved.output_sources.len());
                for src in &resolved.output_sources {
                    match src {
                        OutputColumnSource::RrfGroupKey { key_idx, .. } => {
                            row.push(w.group_key[*key_idx].clone());
                        }
                        OutputColumnSource::RrfScore { .. } => {
                            row.push(Value::Float64(w.rrf_score));
                        }
                        OutputColumnSource::RrfExtraPhase1 { extra_idx, .. } => {
                            row.push(
                                w.phase1_extras
                                    .get(*extra_idx)
                                    .cloned()
                                    .unwrap_or(Value::Null),
                            );
                        }
                        OutputColumnSource::Phase2 { .. } | OutputColumnSource::Phase1 { .. } => {
                            row.push(Value::Null);
                        }
                    }
                }
                rows.push(row);
            }
            Ok(QueryResult {
                columns,
                types,
                rows,
            })
        }
    }
}

fn stitch_two_phase_result(
    resolved: &ResolvedSearchExecution,
    merged: MergedWinners,
    payload_by_winner: Vec<Vec<Value>>,
) -> Result<QueryResult, Error> {
    match merged {
        MergedWinners::Single {
            phase1_columns,
            phase1_types,
            winners,
        } => {
            let mut columns = Vec::with_capacity(resolved.output_sources.len());
            let mut types = Vec::with_capacity(resolved.output_sources.len());
            for src in &resolved.output_sources {
                match src {
                    OutputColumnSource::Phase1 { phase1_idx } => {
                        columns.push(phase1_columns[*phase1_idx].clone());
                        types.push(phase1_types[*phase1_idx].clone());
                    }
                    OutputColumnSource::Phase2 {
                        name, data_type, ..
                    } => {
                        columns.push(name.clone());
                        types.push(data_type.clone());
                    }
                    _ => {
                        return Err(Error::internal(
                            "unexpected RRF output source in single-branch two-phase stitch",
                        ));
                    }
                }
            }
            let mut rows = Vec::with_capacity(winners.len());
            for (w, payload) in winners.into_iter().zip(payload_by_winner) {
                let mut row = Vec::with_capacity(resolved.output_sources.len());
                for src in &resolved.output_sources {
                    match src {
                        OutputColumnSource::Phase1 { phase1_idx } => {
                            row.push(w.phase1_row[*phase1_idx].clone());
                        }
                        OutputColumnSource::Phase2 { payload_pos, .. } => {
                            row.push(payload[*payload_pos].clone());
                        }
                        _ => unreachable!(),
                    }
                }
                rows.push(row);
            }
            Ok(QueryResult {
                columns,
                types,
                rows,
            })
        }
        MergedWinners::Rrf {
            group_key_types,
            extra_types,
            winners,
        } => {
            let mut columns = Vec::with_capacity(resolved.output_sources.len());
            let mut types = Vec::with_capacity(resolved.output_sources.len());
            for src in &resolved.output_sources {
                match src {
                    OutputColumnSource::RrfGroupKey { key_idx, name } => {
                        columns.push(name.clone());
                        types.push(
                            group_key_types
                                .get(*key_idx)
                                .cloned()
                                .unwrap_or(DataType::UInt64),
                        );
                    }
                    OutputColumnSource::RrfScore { name } => {
                        columns.push(name.clone());
                        types.push(DataType::Float64);
                    }
                    OutputColumnSource::RrfExtraPhase1 { extra_idx, name } => {
                        columns.push(name.clone());
                        types.push(
                            extra_types
                                .get(*extra_idx)
                                .cloned()
                                .unwrap_or(DataType::String),
                        );
                    }
                    OutputColumnSource::Phase2 {
                        name, data_type, ..
                    } => {
                        columns.push(name.clone());
                        types.push(data_type.clone());
                    }
                    OutputColumnSource::Phase1 { .. } => {
                        return Err(Error::internal(
                            "unexpected Phase1 output source in RRF two-phase stitch",
                        ));
                    }
                }
            }
            let mut rows = Vec::with_capacity(winners.len());
            for (w, payload) in winners.into_iter().zip(payload_by_winner) {
                let mut row = Vec::with_capacity(resolved.output_sources.len());
                for src in &resolved.output_sources {
                    match src {
                        OutputColumnSource::RrfGroupKey { key_idx, .. } => {
                            row.push(w.group_key[*key_idx].clone());
                        }
                        OutputColumnSource::RrfScore { .. } => {
                            row.push(Value::Float64(w.rrf_score));
                        }
                        OutputColumnSource::RrfExtraPhase1 { extra_idx, .. } => {
                            row.push(
                                w.phase1_extras
                                    .get(*extra_idx)
                                    .cloned()
                                    .unwrap_or(Value::Null),
                            );
                        }
                        OutputColumnSource::Phase2 { payload_pos, .. } => {
                            row.push(payload[*payload_pos].clone());
                        }
                        OutputColumnSource::Phase1 { .. } => unreachable!(),
                    }
                }
                rows.push(row);
            }
            Ok(QueryResult {
                columns,
                types,
                rows,
            })
        }
    }
}

fn build_empty_or_inferred_result(
    local: &mut dyn LocalExecutor,
    plan: &DistributedSearchPlan,
    resolved: &ResolvedSearchExecution,
    merged: &MergedWinners,
    settings: &[Setting],
    table_def: Option<&TableDef>,
) -> Result<QueryResult, Error> {
    match merged {
        MergedWinners::Single {
            phase1_columns,
            phase1_types,
            ..
        } if !phase1_columns.is_empty() => {
            let mut columns = Vec::with_capacity(resolved.output_sources.len());
            let mut types = Vec::with_capacity(resolved.output_sources.len());
            for src in &resolved.output_sources {
                match src {
                    OutputColumnSource::Phase1 { phase1_idx } => {
                        columns.push(phase1_columns[*phase1_idx].clone());
                        types.push(phase1_types[*phase1_idx].clone());
                    }
                    OutputColumnSource::Phase2 {
                        name, data_type, ..
                    } => {
                        columns.push(name.clone());
                        types.push(data_type.clone());
                    }
                    _ => {}
                }
            }
            Ok(QueryResult {
                columns,
                types,
                rows: Vec::new(),
            })
        }
        MergedWinners::Rrf {
            group_key_types,
            extra_types,
            ..
        } if !group_key_types.is_empty() => stitch_one_phase_result(
            resolved,
            MergedWinners::Rrf {
                group_key_types: group_key_types.clone(),
                extra_types: extra_types.clone(),
                winners: Vec::new(),
            },
        ),
        _ => infer_empty_result(local, plan, settings, table_def),
    }
}

fn infer_empty_result(
    local: &mut dyn LocalExecutor,
    plan: &DistributedSearchPlan,
    settings: &[Setting],
    table_def: Option<&TableDef>,
) -> Result<QueryResult, Error> {
    match local.infer_select_schema(&plan.original_sql, settings, None) {
        Ok((columns, types)) => Ok(QueryResult {
            columns,
            types,
            rows: Vec::new(),
        }),
        Err(err) if err.error_code() == ErrorCode::UnsupportedFeature => {
            // Minimal mock executors in unit tests may not implement `infer_select_schema`;
            // construct schema from the plan / TableDef or fall back to empty metadata.
            Ok(fallback_empty_schema(plan, table_def))
        }
        Err(err) => Err(err),
    }
}

fn fallback_empty_schema(
    plan: &DistributedSearchPlan,
    table_def: Option<&TableDef>,
) -> QueryResult {
    match &plan.mode {
        SearchPlanMode::HybridRrf(rrf) => {
            let mut columns = Vec::with_capacity(rrf.outer_outputs.len());
            let mut types = Vec::with_capacity(rrf.outer_outputs.len());
            for out in &rrf.outer_outputs {
                columns.push(out.output_name().to_owned());
                let ty = match out {
                    crate::search_plan::RrfOuterOutput::RrfScore { .. } => DataType::Float64,
                    crate::search_plan::RrfOuterOutput::GroupKey { name, .. } => table_def
                        .and_then(|d| {
                            d.columns
                                .iter()
                                .find(|c| c.name.eq_ignore_ascii_case(name))
                                .map(|c| c.data_type.clone())
                        })
                        .unwrap_or(DataType::UInt64),
                    crate::search_plan::RrfOuterOutput::ExtraColumn { source_column, .. } => {
                        table_def
                            .and_then(|d| {
                                d.columns
                                    .iter()
                                    .find(|c| c.name.eq_ignore_ascii_case(source_column))
                                    .map(|c| c.data_type.clone())
                            })
                            .unwrap_or(DataType::String)
                    }
                };
                types.push(ty);
            }
            QueryResult {
                columns,
                types,
                rows: Vec::new(),
            }
        }
        SearchPlanMode::SingleBranch(sb) => {
            let mut columns = Vec::new();
            let mut types = Vec::new();
            for col in &sb.columns {
                if let coordinator_sql::ResultColumn::Expr { expr, alias } = col {
                    let name = alias
                        .clone()
                        .unwrap_or_else(|| coordinator_sql::format_expr(expr));
                    let ty = table_def
                        .and_then(|d| {
                            d.columns
                                .iter()
                                .find(|c| c.name.eq_ignore_ascii_case(&name))
                                .map(|c| c.data_type.clone())
                        })
                        .unwrap_or(DataType::Float64);
                    columns.push(name);
                    types.push(ty);
                }
            }
            QueryResult {
                columns,
                types,
                rows: Vec::new(),
            }
        }
    }
}

fn decode_row_locator(value: &Value) -> Result<RowLocator, Error> {
    match value {
        Value::UInt128([lo, hi]) => {
            let packed = (u128::from(*hi) << 64) | u128::from(*lo);
            Ok(RowLocator::from_u128(packed))
        }
        other => Err(Error::new(
            ErrorCode::ProtocolError,
            format!("expected UInt128 _row_locator column, got {other:?}"),
        )),
    }
}

fn estimate_row_bytes(values: &[Value]) -> u64 {
    let mut bytes = (values.len() as u64).saturating_mul(24);
    for v in values {
        match v {
            Value::String(s) => bytes = bytes.saturating_add(s.len() as u64),
            Value::Array(items) | Value::Tuple(items) => {
                bytes = bytes.saturating_add(estimate_row_bytes(items));
            }
            _ => {}
        }
    }
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search_plan::{SearchKind, try_plan_distributed_search};
    use crate::search_rpc::{
        Bm25TermStatsDto, SearchScatterBranch, SearchScatterBranchResult, SearchTermStatsResponse,
    };
    use crate::topology::{
        ClusterConfig, NodeAuth, NodeEndpoint, NodeTls, RemoteShardConfig, SelfNodeConfig,
    };
    use crate::transport::{LocalDiskProbe, NodeStatusInfo, RemoteInsertStream};
    use coordinator_catalog::{ColumnDef, ConstraintDefs, StorageBinding, TableDef};
    use coordinator_columns::{Block, BlockSchema};
    use coordinator_sql::{Statement, parse};
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};

    struct NoopDiskProbe;
    impl LocalDiskProbe for NoopDiskProbe {
        fn disk_space(&self) -> Result<Option<coordinator_files::DiskSpace>, Error> {
            Ok(None)
        }
    }

    fn docs_table_def() -> TableDef {
        TableDef {
            name: "docs".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("title", DataType::String),
                ColumnDef::new("body", DataType::String),
                ColumnDef::new("embedding", DataType::Array(Arc::new(DataType::Float32))),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding::default(),
        }
    }

    fn test_config_with_remote(remote_ids: &[&str]) -> ClusterConfig {
        let mut cfg = ClusterConfig {
            configured: true,
            self_node: SelfNodeConfig {
                id: "node-local".to_owned(),
                address: Some("127.0.0.1:9000".to_owned()),
                ..SelfNodeConfig::default()
            },
            ..ClusterConfig::default()
        };
        for (idx, id) in remote_ids.iter().enumerate() {
            cfg.remote_shards.push(RemoteShardConfig {
                id: format!("shard-{}", idx + 1),
                primary: NodeEndpoint {
                    id: (*id).to_owned(),
                    address: format!("127.0.0.1:{}", 9001 + idx),
                    auth: NodeAuth::Anonymous,
                    tls: NodeTls::default(),
                    weight: 1,
                    max_disk_usage_percent: 80,
                    timeout_ms: 5000,
                },
                replicas: Vec::new(),
            });
        }
        cfg
    }

    fn make_block(types: Vec<DataType>, rows: Vec<Row>) -> Block {
        let schema = Arc::new(BlockSchema::new(types));
        Block::from_rows(schema, rows).expect("valid test block")
    }

    fn loc_value(container: u64, row: u64) -> Value {
        let packed = RowLocator::new(container, row).to_u128();
        Value::UInt128([packed as u64, (packed >> 64) as u64])
    }

    #[test]
    fn state_machine_validates_allowed_and_forbidden_transitions() {
        let mut s = DistributedSearchState::CollectingStats;
        assert!(s.transition(DistributedSearchState::ScatteringTopK).is_ok());
        assert!(s.transition(DistributedSearchState::MergingScores).is_ok());
        assert!(
            s.transition(DistributedSearchState::FetchingPayload)
                .is_ok()
        );
        // Single 1-phase fallback transition is permitted.
        assert!(s.transition(DistributedSearchState::ScatteringTopK).is_ok());
        assert!(s.transition(DistributedSearchState::MergingScores).is_ok());
        assert!(s.transition(DistributedSearchState::Completed).is_ok());
        // Terminal states cannot transition further.
        assert!(
            s.transition(DistributedSearchState::ScatteringTopK)
                .is_err()
        );
        assert!(s.transition(DistributedSearchState::Aborted).is_err());

        // Invalid direct jump CollectingStats -> FetchingPayload fails.
        let mut bad = DistributedSearchState::CollectingStats;
        assert!(
            bad.transition(DistributedSearchState::FetchingPayload)
                .is_err()
        );
    }

    #[test]
    fn classifier_recognizes_vector_bm25_weighted_rrf_and_rejects_unsupported() {
        let plan_of = |sql: &str| {
            let ast = parse(sql).expect("valid SQL");
            let Statement::Select(sel) = &ast.statements[0] else {
                panic!("expected SELECT");
            };
            try_plan_distributed_search(sel, "default", &|_| false, &|_, _| false)
                .expect("classifier error")
        };

        // Vector Top-K (canonical + camelCase aliases + QBit transposed)
        for sql in [
            "SELECT id, cosine_distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC LIMIT 5",
            "SELECT id, L2Distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC, id ASC LIMIT 5 OFFSET 2",
            "SELECT id FROM docs ORDER BY dotProduct(embedding, [1, 0]) DESC LIMIT 5",
            "SELECT id FROM docs ORDER BY cosine_distance_transposed(q, [1, 0], 8) ASC LIMIT 5",
        ] {
            let p = plan_of(sql).unwrap_or_else(|| panic!("expected Vector plan for: {sql}"));
            assert_eq!(p.kind, SearchKind::Vector);
        }

        // BM25 Top-K
        let bm25 = plan_of(
            "SELECT id, body, bm25(body, 'columnar vector') AS score FROM docs WHERE id > 0 ORDER BY score DESC LIMIT 10 OFFSET 3",
        )
        .expect("BM25 plan");
        assert_eq!(bm25.kind, SearchKind::Bm25);
        assert_eq!(bm25.limit, 10);
        assert_eq!(bm25.offset, 3);
        assert_eq!(bm25.bm25_probes.len(), 1);
        assert_eq!(bm25.bm25_probes[0].column, "body");
        assert_eq!(bm25.bm25_probes[0].query, "columnar vector");

        // Scalar weighted hybrid
        let weighted = plan_of(
            "SELECT id, 0.4 * bm25(body, 'rust') + 0.6 * (1.0 - cosine_distance(embedding, [1, 0])) AS score FROM docs ORDER BY score DESC LIMIT 5",
        )
        .expect("weighted hybrid plan");
        assert_eq!(weighted.kind, SearchKind::HybridWeighted);
        assert_eq!(weighted.bm25_probes.len(), 1);

        // Canonical CTE Hybrid RRF (2 branches + custom k)
        let rrf_sql = "WITH \
            text_hits AS (SELECT id, bm25(body, 'rust') AS rel FROM docs ORDER BY rel DESC LIMIT 20), \
            text_ranked AS (SELECT id, row_number() OVER (ORDER BY rel DESC) AS rank FROM text_hits), \
            vec_hits AS (SELECT id, cosine_distance(embedding, [1, 0]) AS dist FROM docs ORDER BY dist ASC LIMIT 20), \
            vec_ranked AS (SELECT id, row_number() OVER (ORDER BY dist ASC) AS rank FROM vec_hits), \
            ranked AS (SELECT id, rank FROM text_ranked UNION ALL SELECT id, rank FROM vec_ranked) \
            SELECT id, sum(rrf_score(rank, 40)) AS score FROM ranked GROUP BY id ORDER BY score DESC, id ASC LIMIT 5 OFFSET 1";
        let rrf = plan_of(rrf_sql).expect("Hybrid RRF plan");
        assert_eq!(rrf.kind, SearchKind::HybridRrf);
        assert_eq!(rrf.limit, 5);
        assert_eq!(rrf.offset, 1);
        assert_eq!(rrf.bm25_probes.len(), 1);

        // Safe fallbacks -> Ok(None)
        for unsupported_sql in [
            "SELECT id, cosine_distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC",
            "SELECT DISTINCT id, cosine_distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC LIMIT 5",
            "SELECT id, cosine_distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC LIMIT 5 WITH TIES",
            "SELECT a.id FROM docs a JOIN other b ON a.id = b.id ORDER BY cosine_distance(a.embedding, [1, 0]) ASC LIMIT 5",
            "SELECT id FROM docs ORDER BY id ASC LIMIT 5",
        ] {
            assert!(
                plan_of(unsupported_sql).is_none(),
                "expected fallback None for: {unsupported_sql}"
            );
        }
    }

    #[test]
    fn global_rrf_ranks_skewed_shards_mathematically_exact() {
        // Shard 0 (local) has two strong text matches (scores 10.0, 9.5) and vector hits.
        // Shard 1 (remote) has ONE weak text match (score 1.2) and one vector hit.
        // Local shard-level row_number() would falsely give doc 3 (score 1.2) rank 1,
        // beating doc 2 (score 9.5, rank 2)! Global RRF must assign doc 3 rank 3.
        struct SkewTransport;
        impl NodeTransport for SkewTransport {
            fn probe_status(&self, _: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
                Ok(NodeStatusInfo::default())
            }
            fn query(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn begin_insert(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<Box<dyn RemoteInsertStream>, Error> {
                unreachable!()
            }
            fn supports_search_rpc(&self) -> bool {
                true
            }
            fn search_scatter(
                &self,
                _: &NodeEndpoint,
                _: &SearchScatterRequest,
            ) -> Result<SearchScatterResponse, Error> {
                Ok(SearchScatterResponse {
                    snapshot_token: 0,
                    branches: vec![
                        SearchScatterBranchResult {
                            branch_id: 0,
                            columns: vec!["__cdb_rrf_k0".to_owned(), "__cdb_rrf_score".to_owned()],
                            types: vec![DataType::UInt64, DataType::Float64],
                            has_row_locator: false,
                            blocks: vec![make_block(
                                vec![DataType::UInt64, DataType::Float64],
                                vec![vec![Value::UInt64(3), Value::Float64(1.2)]],
                            )],
                        },
                        SearchScatterBranchResult {
                            branch_id: 1,
                            columns: vec!["__cdb_rrf_k0".to_owned(), "__cdb_rrf_score".to_owned()],
                            types: vec![DataType::UInt64, DataType::Float64],
                            has_row_locator: false,
                            blocks: vec![make_block(
                                vec![DataType::UInt64, DataType::Float64],
                                vec![vec![Value::UInt64(3), Value::Float64(0.9)]],
                            )],
                        },
                    ],
                    wire_bytes: 128,
                })
            }
        }

        struct SkewLocal;
        impl LocalExecutor for SkewLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _: &str) -> bool {
                false
            }
            fn table_def(&self, _: &str, _: &str) -> Option<TableDef> {
                Some(docs_table_def())
            }
            fn query_local(&mut self, _: &str, _: &[Setting]) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn insert_local_tsv(&mut self, _: &str, _: &[u8], _: &[Setting]) -> Result<(), Error> {
                unreachable!()
            }
            fn execute_search_scatter(
                &mut self,
                _: &str,
                _: &str,
                _: &[SearchScatterBranch],
                _: &[Setting],
                _: Option<Arc<Bm25GlobalStats>>,
                _: bool,
                _: u64,
            ) -> Result<SearchScatterResponse, Error> {
                Ok(SearchScatterResponse {
                    snapshot_token: 0,
                    branches: vec![
                        SearchScatterBranchResult {
                            branch_id: 0,
                            columns: vec!["__cdb_rrf_k0".to_owned(), "__cdb_rrf_score".to_owned()],
                            types: vec![DataType::UInt64, DataType::Float64],
                            has_row_locator: false,
                            blocks: vec![make_block(
                                vec![DataType::UInt64, DataType::Float64],
                                vec![
                                    vec![Value::UInt64(1), Value::Float64(10.0)],
                                    vec![Value::UInt64(2), Value::Float64(9.5)],
                                ],
                            )],
                        },
                        SearchScatterBranchResult {
                            branch_id: 1,
                            columns: vec!["__cdb_rrf_k0".to_owned(), "__cdb_rrf_score".to_owned()],
                            types: vec![DataType::UInt64, DataType::Float64],
                            has_row_locator: false,
                            blocks: vec![make_block(
                                vec![DataType::UInt64, DataType::Float64],
                                vec![
                                    vec![Value::UInt64(1), Value::Float64(0.1)],
                                    vec![Value::UInt64(2), Value::Float64(0.2)],
                                ],
                            )],
                        },
                    ],
                    wire_bytes: 0,
                })
            }
        }

        let coord = NodeCoordinator::start(
            test_config_with_remote(&["node-1"]),
            "0.1.41",
            Arc::new(SkewTransport),
            Arc::new(NoopDiskProbe),
            Arc::new(|_, _| {}),
        );
        let mut local = SkewLocal;
        let sql = "WITH \
            text_hits AS (SELECT id, bm25(body, 'rust') AS rel FROM docs ORDER BY rel DESC LIMIT 10), \
            text_ranked AS (SELECT id, row_number() OVER (ORDER BY rel DESC) AS rank FROM text_hits), \
            vec_hits AS (SELECT id, cosine_distance(embedding, [1, 0]) AS dist FROM docs ORDER BY dist ASC LIMIT 10), \
            vec_ranked AS (SELECT id, row_number() OVER (ORDER BY dist ASC) AS rank FROM vec_hits), \
            ranked AS (SELECT id, rank FROM text_ranked UNION ALL SELECT id, rank FROM vec_ranked) \
            SELECT id, sum(rrf_score(rank, 60)) AS score FROM ranked GROUP BY id ORDER BY score DESC, id ASC LIMIT 3";
        let res = coord
            .execute_query(&mut local, sql, &[])
            .expect("RRF query");
        let ids: Vec<u64> = res
            .rows
            .iter()
            .map(|r| r[0].as_u64().expect("u64 id"))
            .collect();
        assert_eq!(ids, vec![1, 2, 3]);
        // Exact global RRF scores:
        // doc 1: rank 1 + rank 1 = 2 / 61
        // doc 2: rank 2 + rank 2 = 2 / 62
        // doc 3: rank 3 + rank 3 = 2 / 63
        let expected = [2.0 / 61.0, 2.0 / 62.0, 2.0 / 63.0];
        for (row, exp) in res.rows.iter().zip(expected) {
            let Value::Float64(score) = row[1] else {
                panic!("expected Float64 score");
            };
            assert!((score - exp).abs() < 1e-12, "got {score}, expected {exp}");
        }
    }

    #[test]
    fn two_phase_fetch_falls_back_once_on_expired_snapshot_and_collects_explain_analyze() {
        struct TwoPhaseMockTransport {
            expire_once: AtomicBool,
            scatter_calls: AtomicUsize,
            fetch_calls: AtomicUsize,
            released_tokens: Mutex<Vec<u64>>,
        }
        impl NodeTransport for TwoPhaseMockTransport {
            fn probe_status(&self, _: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
                Ok(NodeStatusInfo::default())
            }
            fn query(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn begin_insert(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<Box<dyn RemoteInsertStream>, Error> {
                unreachable!()
            }
            fn supports_search_rpc(&self) -> bool {
                true
            }
            fn search_term_stats(
                &self,
                _: &NodeEndpoint,
                _: &SearchTermStatsRequest,
            ) -> Result<SearchTermStatsResponse, Error> {
                Ok(SearchTermStatsResponse {
                    stats: vec![Some(Bm25TermStatsDto {
                        total_docs: 10,
                        total_field_tokens: 100,
                        term_doc_freqs: BTreeMap::from([("rust".to_owned(), 4)]),
                    })],
                })
            }
            fn search_scatter(
                &self,
                _: &NodeEndpoint,
                req: &SearchScatterRequest,
            ) -> Result<SearchScatterResponse, Error> {
                self.scatter_calls.fetch_add(1, AtomicOrdering::SeqCst);
                if req.pin_snapshot {
                    Ok(SearchScatterResponse {
                        snapshot_token: 77,
                        branches: vec![SearchScatterBranchResult {
                            branch_id: 0,
                            columns: vec![
                                "id".to_owned(),
                                "score".to_owned(),
                                "_row_locator".to_owned(),
                            ],
                            types: vec![DataType::UInt64, DataType::Float64, DataType::UInt128],
                            has_row_locator: true,
                            blocks: vec![make_block(
                                vec![DataType::UInt64, DataType::Float64, DataType::UInt128],
                                vec![vec![Value::UInt64(2), Value::Float64(9.0), loc_value(1, 0)]],
                            )],
                        }],
                        wire_bytes: 64,
                    })
                } else {
                    Ok(SearchScatterResponse {
                        snapshot_token: 0,
                        branches: vec![SearchScatterBranchResult {
                            branch_id: 0,
                            columns: vec!["id".to_owned(), "body".to_owned(), "score".to_owned()],
                            types: vec![DataType::UInt64, DataType::String, DataType::Float64],
                            has_row_locator: false,
                            blocks: vec![make_block(
                                vec![DataType::UInt64, DataType::String, DataType::Float64],
                                vec![vec![
                                    Value::UInt64(2),
                                    Value::string("remote payload"),
                                    Value::Float64(9.0),
                                ]],
                            )],
                        }],
                        wire_bytes: 256,
                    })
                }
            }
            fn fetch_by_locator(
                &self,
                _: &NodeEndpoint,
                _: &FetchByLocatorRequest,
            ) -> Result<FetchByLocatorResponse, Error> {
                self.fetch_calls.fetch_add(1, AtomicOrdering::SeqCst);
                if self.expire_once.swap(false, AtomicOrdering::SeqCst) {
                    return Err(Error::new(
                        ErrorCode::SearchSnapshotExpired,
                        "lease expired",
                    ));
                }
                Ok(FetchByLocatorResponse {
                    blocks: vec![make_block(
                        vec![DataType::String],
                        vec![vec![Value::string("remote payload")]],
                    )],
                    wire_bytes: 48,
                })
            }
            fn release_search_snapshot(&self, _: &NodeEndpoint, tok: u64) -> Result<(), Error> {
                self.released_tokens.lock().unwrap().push(tok);
                Ok(())
            }
        }

        struct TwoPhaseLocal;
        impl LocalExecutor for TwoPhaseLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _: &str) -> bool {
                false
            }
            fn table_def(&self, _: &str, _: &str) -> Option<TableDef> {
                Some(docs_table_def())
            }
            fn query_local(&mut self, _: &str, _: &[Setting]) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn insert_local_tsv(&mut self, _: &str, _: &[u8], _: &[Setting]) -> Result<(), Error> {
                unreachable!()
            }
            fn collect_bm25_term_stats(
                &mut self,
                _: &str,
                _: &str,
                _: &[(String, String)],
            ) -> Result<Vec<Option<Bm25TermStats>>, Error> {
                Ok(vec![Some(Bm25TermStats {
                    total_docs: 5,
                    total_field_tokens: 50,
                    term_doc_freqs: BTreeMap::from([("rust".to_owned(), 2)]),
                })])
            }
            fn execute_search_scatter(
                &mut self,
                _: &str,
                _: &str,
                _: &[SearchScatterBranch],
                _: &[Setting],
                global_stats: Option<Arc<Bm25GlobalStats>>,
                pin_snapshot: bool,
                _: u64,
            ) -> Result<SearchScatterResponse, Error> {
                // Verify global IDF merged local (5) + remote (10) = 15 docs!
                let stats = global_stats
                    .expect("bm25_global_idf passed")
                    .lookup(0, Some("body"), "rust")
                    .expect("probe stats");
                assert_eq!(stats.total_docs, 15);
                assert_eq!(stats.term_doc_freqs.get("rust"), Some(&6));
                if pin_snapshot {
                    Ok(SearchScatterResponse {
                        snapshot_token: 55,
                        branches: vec![SearchScatterBranchResult {
                            branch_id: 0,
                            columns: vec![
                                "id".to_owned(),
                                "score".to_owned(),
                                "_row_locator".to_owned(),
                            ],
                            types: vec![DataType::UInt64, DataType::Float64, DataType::UInt128],
                            has_row_locator: true,
                            blocks: vec![make_block(
                                vec![DataType::UInt64, DataType::Float64, DataType::UInt128],
                                vec![vec![Value::UInt64(1), Value::Float64(5.0), loc_value(0, 0)]],
                            )],
                        }],
                        wire_bytes: 0,
                    })
                } else {
                    Ok(SearchScatterResponse {
                        snapshot_token: 0,
                        branches: vec![SearchScatterBranchResult {
                            branch_id: 0,
                            columns: vec!["id".to_owned(), "body".to_owned(), "score".to_owned()],
                            types: vec![DataType::UInt64, DataType::String, DataType::Float64],
                            has_row_locator: false,
                            blocks: vec![make_block(
                                vec![DataType::UInt64, DataType::String, DataType::Float64],
                                vec![vec![
                                    Value::UInt64(1),
                                    Value::string("local payload"),
                                    Value::Float64(5.0),
                                ]],
                            )],
                        }],
                        wire_bytes: 0,
                    })
                }
            }
            fn fetch_rows_by_locator(
                &mut self,
                _: u64,
                _: &[RowLocator],
                _: &[usize],
                _: bool,
            ) -> Result<Block, Error> {
                Ok(make_block(
                    vec![DataType::String],
                    vec![vec![Value::string("local payload")]],
                ))
            }
        }

        let transport = Arc::new(TwoPhaseMockTransport {
            expire_once: AtomicBool::new(true),
            scatter_calls: AtomicUsize::new(0),
            fetch_calls: AtomicUsize::new(0),
            released_tokens: Mutex::new(Vec::new()),
        });
        let coord = NodeCoordinator::start(
            test_config_with_remote(&["node-1"]),
            "0.1.41",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(NoopDiskProbe),
            Arc::new(|_, _| {}),
        );
        let mut local = TwoPhaseLocal;

        let sql = "EXPLAIN ANALYZE (FORMAT JSON) SELECT id, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 2 SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 1";
        let res = coord
            .execute_query(&mut local, sql, &[])
            .expect("EXPLAIN ANALYZE with fallback");
        let json = String::from_utf8(res.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(
            json.contains("\"execution_mode\":\"distributed_search\""),
            "{json}"
        );
        assert!(json.contains("\"bm25_global_idf\":true"), "{json}");
        assert!(json.contains("\"two_phase_fallback\":true"), "{json}");
        assert!(json.contains("\"two_phase_fetch\":false"), "{json}");
        assert!(json.contains("\"search_stage_ms\""), "{json}");
        assert_eq!(transport.scatter_calls.load(AtomicOrdering::SeqCst), 2);
        assert_eq!(transport.fetch_calls.load(AtomicOrdering::SeqCst), 1);

        // Second call succeeds in true Two-Phase mode without fallback!
        let res2 = coord
            .execute_query(&mut local, sql, &[])
            .expect("EXPLAIN ANALYZE two-phase");
        let json2 = String::from_utf8(res2.rows[0][0].as_bytes().unwrap().to_vec()).unwrap();
        assert!(json2.contains("\"two_phase_fetch\":true"), "{json2}");
        assert!(json2.contains("\"two_phase_fallback\":false"), "{json2}");
    }

    #[test]
    fn router_classifies_search_variants_filters_limit_zero_explain_and_fallbacks() {
        use crate::router::{RoutePlan, classify_statement};

        let route_of = |sql: &str| {
            let ast = parse(sql).expect("valid SQL");
            classify_statement(&ast.statements[0], "default", |_| false, |_, _| false)
                .expect("router error")
        };

        // Vector Top-K with WHERE metadata + distance threshold filter, OFFSET, LIMIT 0.
        match route_of(
            "SELECT id, title, cosine_distance(embedding, [1, 0]) AS d FROM docs WHERE title = 'tech' AND cosine_distance(embedding, [1, 0]) < 0.5 ORDER BY d ASC, id ASC LIMIT 10 OFFSET 2",
        ) {
            RoutePlan::SelectSearch(p) => {
                assert_eq!(p.kind, SearchKind::Vector);
                assert_eq!(p.limit, 10);
                assert_eq!(p.offset, 2);
            }
            other => panic!("expected SelectSearch, got {other:?}"),
        }
        match route_of(
            "SELECT id, cosine_distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC LIMIT 0",
        ) {
            RoutePlan::SelectSearch(p) => {
                assert_eq!(p.kind, SearchKind::Vector);
                assert_eq!(p.limit, 0);
            }
            other => panic!("expected SelectSearch for LIMIT 0, got {other:?}"),
        }

        // BM25 Top-K with score threshold filter and LIMIT 0.
        match route_of(
            "SELECT id, body, bm25(body, 'rust database') AS score FROM docs WHERE bm25(body, 'rust database') > 1.5 ORDER BY score DESC LIMIT 0",
        ) {
            RoutePlan::SelectSearch(p) => {
                assert_eq!(p.kind, SearchKind::Bm25);
                assert_eq!(p.limit, 0);
                assert_eq!(p.bm25_probes.len(), 1);
            }
            other => panic!("expected SelectSearch for BM25, got {other:?}"),
        }

        // 3-branch multi-vector + BM25 CTE Hybrid RRF with custom k and weighted sum.
        let multi_rrf = "WITH \
            t_hits AS (SELECT id, bm25(body, 'vector') AS s FROM docs WHERE id > 0 ORDER BY s DESC LIMIT 15), \
            t_ranked AS (SELECT id, row_number() OVER (ORDER BY s DESC, id ASC) AS rank FROM t_hits), \
            v1_hits AS (SELECT id, cosine_distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC LIMIT 15), \
            v1_ranked AS (SELECT id, row_number() OVER (ORDER BY d ASC, id ASC) AS rank FROM v1_hits), \
            v2_hits AS (SELECT id, l2_distance(embedding, [0, 1]) AS d FROM docs ORDER BY d ASC LIMIT 15), \
            v2_ranked AS (SELECT id, row_number() OVER (ORDER BY d ASC, id ASC) AS rank FROM v2_hits), \
            ranked AS ( \
                SELECT id, rank FROM t_ranked \
                UNION ALL SELECT id, rank FROM v1_ranked \
                UNION ALL SELECT id, rank FROM v2_ranked \
            ) \
            SELECT id, sum(rrf_score(rank, 20)) AS score FROM ranked GROUP BY id ORDER BY score DESC, id ASC LIMIT 5 OFFSET 1";
        match route_of(multi_rrf) {
            RoutePlan::SelectSearch(p) => {
                assert_eq!(p.kind, SearchKind::HybridRrf);
                assert_eq!(p.limit, 5);
                assert_eq!(p.offset, 1);
                assert_eq!(p.bm25_probes.len(), 1);
            }
            other => panic!("expected SelectSearch for 3-branch Hybrid RRF, got {other:?}"),
        }

        // EXPLAIN and EXPLAIN ANALYZE route to distributed search explain paths.
        match route_of(
            "EXPLAIN (FORMAT JSON) SELECT id, body, bm25(body, 'rust') AS s FROM docs ORDER BY s DESC LIMIT 5",
        ) {
            RoutePlan::ExplainSearchDistributed { plan, .. } => {
                assert_eq!(plan.kind, SearchKind::Bm25);
            }
            other => panic!("expected ExplainSearchDistributed, got {other:?}"),
        }
        match route_of(
            "EXPLAIN ANALYZE (FORMAT JSON) SELECT id, body, bm25(body, 'rust') AS s FROM docs ORDER BY s DESC LIMIT 5",
        ) {
            RoutePlan::ExplainAnalyzeDistributed { inner_route, .. } => {
                assert!(matches!(inner_route.as_ref(), RoutePlan::SelectSearch(_)));
            }
            other => {
                panic!("expected ExplainAnalyzeDistributed wrapping SelectSearch, got {other:?}")
            }
        }

        // Safe fallbacks: GROUP BY, HAVING, JOIN, unbounded SELECT, DISTINCT, LIMIT BY, subquery.
        for fallback_sql in [
            "SELECT title, count() FROM docs GROUP BY title LIMIT 5",
            "SELECT title, max(bm25(body, 'rust')) AS m FROM docs GROUP BY title HAVING m > 1.0 ORDER BY m DESC LIMIT 5",
            "SELECT a.id FROM docs a JOIN docs b ON a.id = b.id ORDER BY cosine_distance(a.embedding, [1, 0]) ASC LIMIT 5",
            "SELECT id, bm25(body, 'rust') AS s FROM docs ORDER BY s DESC",
            "SELECT id, cosine_distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC LIMIT 5 BY title",
            "SELECT id, bm25(body, 'rust') AS s FROM docs WHERE id IN (SELECT id FROM other) ORDER BY s DESC LIMIT 5",
        ] {
            let route = route_of(fallback_sql);
            assert!(
                !matches!(route, RoutePlan::SelectSearch(_)),
                "expected safe fallback (not SelectSearch) for: {fallback_sql}, got {route:?}"
            );
        }
    }

    #[test]
    fn global_rrf_equivalence_with_three_shards_missing_signals_custom_k_and_offset() {
        // 3 shards, 3 branches (BM25 + cosine_distance + l2_distance), custom k=20, OFFSET 1 LIMIT 4.
        // Includes docs present in only 1 branch, docs present in 2 branches, and docs in all 3.
        struct ThreeBranchTransport;
        impl NodeTransport for ThreeBranchTransport {
            fn probe_status(&self, _: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
                Ok(NodeStatusInfo::default())
            }
            fn query(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn begin_insert(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<Box<dyn RemoteInsertStream>, Error> {
                unreachable!()
            }
            fn supports_search_rpc(&self) -> bool {
                true
            }
            fn search_scatter(
                &self,
                endpoint: &NodeEndpoint,
                _: &SearchScatterRequest,
            ) -> Result<SearchScatterResponse, Error> {
                let (b0, b1, b2) = if endpoint.id == "node-1" {
                    (
                        vec![
                            vec![Value::UInt64(20), Value::Float64(8.0)],
                            vec![Value::UInt64(21), Value::Float64(4.0)],
                        ],
                        vec![vec![Value::UInt64(20), Value::Float64(0.25)]],
                        vec![vec![Value::UInt64(22), Value::Float64(0.10)]],
                    )
                } else {
                    (
                        vec![vec![Value::UInt64(30), Value::Float64(9.0)]],
                        vec![
                            vec![Value::UInt64(30), Value::Float64(0.05)],
                            vec![Value::UInt64(31), Value::Float64(0.40)],
                        ],
                        vec![vec![Value::UInt64(30), Value::Float64(0.30)]],
                    )
                };
                let mk = |id, rows| SearchScatterBranchResult {
                    branch_id: id,
                    columns: vec!["__cdb_rrf_k0".to_owned(), "__cdb_rrf_score".to_owned()],
                    types: vec![DataType::UInt64, DataType::Float64],
                    has_row_locator: false,
                    blocks: vec![make_block(vec![DataType::UInt64, DataType::Float64], rows)],
                };
                Ok(SearchScatterResponse {
                    snapshot_token: 0,
                    branches: vec![mk(0, b0), mk(1, b1), mk(2, b2)],
                    wire_bytes: 96,
                })
            }
        }

        struct ThreeBranchLocal;
        impl LocalExecutor for ThreeBranchLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _: &str) -> bool {
                false
            }
            fn table_def(&self, _: &str, _: &str) -> Option<TableDef> {
                Some(docs_table_def())
            }
            fn query_local(&mut self, _: &str, _: &[Setting]) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn insert_local_tsv(&mut self, _: &str, _: &[u8], _: &[Setting]) -> Result<(), Error> {
                unreachable!()
            }
            fn execute_search_scatter(
                &mut self,
                _: &str,
                _: &str,
                _: &[SearchScatterBranch],
                _: &[Setting],
                _: Option<Arc<Bm25GlobalStats>>,
                _: bool,
                _: u64,
            ) -> Result<SearchScatterResponse, Error> {
                let mk = |id, rows| SearchScatterBranchResult {
                    branch_id: id,
                    columns: vec!["__cdb_rrf_k0".to_owned(), "__cdb_rrf_score".to_owned()],
                    types: vec![DataType::UInt64, DataType::Float64],
                    has_row_locator: false,
                    blocks: vec![make_block(vec![DataType::UInt64, DataType::Float64], rows)],
                };
                Ok(SearchScatterResponse {
                    snapshot_token: 0,
                    branches: vec![
                        mk(
                            0,
                            vec![
                                vec![Value::UInt64(10), Value::Float64(10.0)],
                                vec![Value::UInt64(11), Value::Float64(6.0)],
                            ],
                        ),
                        mk(
                            1,
                            vec![
                                vec![Value::UInt64(10), Value::Float64(0.15)],
                                vec![Value::UInt64(11), Value::Float64(0.50)],
                            ],
                        ),
                        mk(2, vec![vec![Value::UInt64(10), Value::Float64(0.20)]]),
                    ],
                    wire_bytes: 0,
                })
            }
        }

        // Ground-truth single-node RRF with k=20:
        // Branch 0 (DESC, limit 10): 10(10.0)->r1, 30(9.0)->r2, 20(8.0)->r3, 11(6.0)->r4, 21(4.0)->r5
        // Branch 1 (ASC,  limit 10): 30(0.05)->r1, 10(0.15)->r2, 20(0.25)->r3, 31(0.40)->r4, 11(0.50)->r5
        // Branch 2 (ASC,  limit 10): 22(0.10)->r1, 10(0.20)->r2, 30(0.30)->r3
        let mut expected_scores: HashMap<u64, f64> = HashMap::new();
        for (id, rank) in [(10, 1u64), (30, 2), (20, 3), (11, 4), (21, 5)] {
            *expected_scores.entry(id).or_default() += 1.0 / (rank as f64 + 20.0);
        }
        for (id, rank) in [(30, 1u64), (10, 2), (20, 3), (31, 4), (11, 5)] {
            *expected_scores.entry(id).or_default() += 1.0 / (rank as f64 + 20.0);
        }
        for (id, rank) in [(22, 1u64), (10, 2), (30, 3)] {
            *expected_scores.entry(id).or_default() += 1.0 / (rank as f64 + 20.0);
        }
        let mut expected_ranked: Vec<(u64, f64)> = expected_scores.into_iter().collect();
        expected_ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let expected_slice: Vec<(u64, f64)> = expected_ranked.into_iter().skip(1).take(4).collect();

        let coord = NodeCoordinator::start(
            test_config_with_remote(&["node-1", "node-2"]),
            "0.1.41",
            Arc::new(ThreeBranchTransport),
            Arc::new(NoopDiskProbe),
            Arc::new(|_, _| {}),
        );
        let mut local = ThreeBranchLocal;
        let sql = "WITH \
            b0 AS (SELECT id, bm25(body, 'rust') AS s FROM docs ORDER BY s DESC LIMIT 10), \
            r0 AS (SELECT id, row_number() OVER (ORDER BY s DESC) AS rank FROM b0), \
            b1 AS (SELECT id, cosine_distance(embedding, [1, 0]) AS d FROM docs ORDER BY d ASC LIMIT 10), \
            r1 AS (SELECT id, row_number() OVER (ORDER BY d ASC) AS rank FROM b1), \
            b2 AS (SELECT id, l2_distance(embedding, [0, 1]) AS d FROM docs ORDER BY d ASC LIMIT 10), \
            r2 AS (SELECT id, row_number() OVER (ORDER BY d ASC) AS rank FROM b2), \
            ranked AS (SELECT id, rank FROM r0 UNION ALL SELECT id, rank FROM r1 UNION ALL SELECT id, rank FROM r2) \
            SELECT id, sum(rrf_score(rank, 20)) AS score FROM ranked GROUP BY id ORDER BY score DESC, id ASC LIMIT 4 OFFSET 1";
        let res = coord
            .execute_query(&mut local, sql, &[])
            .expect("3-branch RRF");
        assert_eq!(res.rows.len(), expected_slice.len());
        for (row, (exp_id, exp_score)) in res.rows.iter().zip(expected_slice) {
            assert_eq!(row[0].as_u64(), Some(exp_id));
            let Value::Float64(got_score) = row[1] else {
                panic!("expected Float64 score");
            };
            assert!(
                (got_score - exp_score).abs() < 1e-12,
                "id {exp_id}: got {got_score}, expected {exp_score}"
            );
        }
    }

    #[test]
    fn abort_cleanup_releases_leases_on_error_oom_non_winners_offset_and_limit_zero() {
        struct CleanupTransport {
            fail_node2: AtomicBool,
            stats_calls: AtomicUsize,
            scatter_calls: AtomicUsize,
            fetch_calls: AtomicUsize,
            fetched_tokens: Mutex<Vec<u64>>,
            released_tokens: Mutex<Vec<u64>>,
        }
        impl NodeTransport for CleanupTransport {
            fn probe_status(&self, _: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
                Ok(NodeStatusInfo::default())
            }
            fn query(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn begin_insert(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<Box<dyn RemoteInsertStream>, Error> {
                unreachable!()
            }
            fn supports_search_rpc(&self) -> bool {
                true
            }
            fn search_term_stats(
                &self,
                _: &NodeEndpoint,
                _: &SearchTermStatsRequest,
            ) -> Result<SearchTermStatsResponse, Error> {
                self.stats_calls.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(SearchTermStatsResponse {
                    stats: vec![Some(Bm25TermStatsDto {
                        total_docs: 10,
                        total_field_tokens: 100,
                        term_doc_freqs: BTreeMap::from([("rust".to_owned(), 3)]),
                    })],
                })
            }
            fn search_scatter(
                &self,
                ep: &NodeEndpoint,
                req: &SearchScatterRequest,
            ) -> Result<SearchScatterResponse, Error> {
                self.scatter_calls.fetch_add(1, AtomicOrdering::SeqCst);
                if ep.id == "node-2" && self.fail_node2.load(AtomicOrdering::SeqCst) {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "simulated bad query",
                    ));
                }
                let (tok, id, score) = if ep.id == "node-1" {
                    (101, 200u64, 9.0f64)
                } else {
                    (202, 300u64, 1.0f64)
                };
                Ok(SearchScatterResponse {
                    snapshot_token: if req.pin_snapshot { tok } else { 0 },
                    branches: vec![SearchScatterBranchResult {
                        branch_id: 0,
                        columns: vec![
                            "id".to_owned(),
                            "score".to_owned(),
                            "_row_locator".to_owned(),
                        ],
                        types: vec![DataType::UInt64, DataType::Float64, DataType::UInt128],
                        has_row_locator: req.pin_snapshot,
                        blocks: vec![make_block(
                            vec![DataType::UInt64, DataType::Float64, DataType::UInt128],
                            vec![vec![
                                Value::UInt64(id),
                                Value::Float64(score),
                                loc_value(1, 0),
                            ]],
                        )],
                    }],
                    wire_bytes: 64,
                })
            }
            fn fetch_by_locator(
                &self,
                _: &NodeEndpoint,
                req: &FetchByLocatorRequest,
            ) -> Result<FetchByLocatorResponse, Error> {
                self.fetch_calls.fetch_add(1, AtomicOrdering::SeqCst);
                self.fetched_tokens.lock().unwrap().push(req.snapshot_token);
                Ok(FetchByLocatorResponse {
                    blocks: vec![make_block(
                        vec![DataType::String],
                        vec![vec![Value::string("payload")]],
                    )],
                    wire_bytes: 32,
                })
            }
            fn release_search_snapshot(&self, _: &NodeEndpoint, tok: u64) -> Result<(), Error> {
                self.released_tokens.lock().unwrap().push(tok);
                Ok(())
            }
        }

        struct CleanupLocal {
            released_local: Mutex<Vec<u64>>,
        }
        impl LocalExecutor for CleanupLocal {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _: &str) -> bool {
                false
            }
            fn table_def(&self, _: &str, _: &str) -> Option<TableDef> {
                Some(docs_table_def())
            }
            fn query_local(&mut self, _: &str, _: &[Setting]) -> Result<QueryResult, Error> {
                Ok(QueryResult {
                    columns: vec!["id".to_owned(), "body".to_owned(), "score".to_owned()],
                    types: vec![DataType::UInt64, DataType::String, DataType::Float64],
                    rows: Vec::new(),
                })
            }
            fn insert_local_tsv(&mut self, _: &str, _: &[u8], _: &[Setting]) -> Result<(), Error> {
                unreachable!()
            }
            fn collect_bm25_term_stats(
                &mut self,
                _: &str,
                _: &str,
                _: &[(String, String)],
            ) -> Result<Vec<Option<Bm25TermStats>>, Error> {
                Ok(vec![Some(Bm25TermStats {
                    total_docs: 5,
                    total_field_tokens: 50,
                    term_doc_freqs: BTreeMap::from([("rust".to_owned(), 2)]),
                })])
            }
            fn execute_search_scatter(
                &mut self,
                _: &str,
                _: &str,
                _: &[SearchScatterBranch],
                _: &[Setting],
                _: Option<Arc<Bm25GlobalStats>>,
                pin_snapshot: bool,
                _: u64,
            ) -> Result<SearchScatterResponse, Error> {
                Ok(SearchScatterResponse {
                    snapshot_token: if pin_snapshot { 55 } else { 0 },
                    branches: vec![SearchScatterBranchResult {
                        branch_id: 0,
                        columns: vec![
                            "id".to_owned(),
                            "score".to_owned(),
                            "_row_locator".to_owned(),
                        ],
                        types: vec![DataType::UInt64, DataType::Float64, DataType::UInt128],
                        has_row_locator: pin_snapshot,
                        blocks: vec![make_block(
                            vec![DataType::UInt64, DataType::Float64, DataType::UInt128],
                            vec![vec![
                                Value::UInt64(100),
                                Value::Float64(2.0),
                                loc_value(0, 0),
                            ]],
                        )],
                    }],
                    wire_bytes: 0,
                })
            }
            fn fetch_rows_by_locator(
                &mut self,
                _: u64,
                _: &[RowLocator],
                _: &[usize],
                _: bool,
            ) -> Result<Block, Error> {
                Ok(make_block(
                    vec![DataType::String],
                    vec![vec![Value::string("local")]],
                ))
            }
            fn release_search_snapshot(&self, token: u64) -> bool {
                self.released_local.lock().unwrap().push(token);
                true
            }
        }

        let transport = Arc::new(CleanupTransport {
            fail_node2: AtomicBool::new(false),
            stats_calls: AtomicUsize::new(0),
            scatter_calls: AtomicUsize::new(0),
            fetch_calls: AtomicUsize::new(0),
            fetched_tokens: Mutex::new(Vec::new()),
            released_tokens: Mutex::new(Vec::new()),
        });
        let coord = NodeCoordinator::start(
            test_config_with_remote(&["node-1", "node-2"]),
            "0.1.41",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(NoopDiskProbe),
            Arc::new(|_, _| {}),
        );
        let mut local = CleanupLocal {
            released_local: Mutex::new(Vec::new()),
        };

        // 1. LIMIT 0 executes zero remote RPCs (no stats, no scatter, no fetch).
        let lim0 = coord
            .execute_query(
                &mut local,
                "SELECT id, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 0 SETTINGS bm25_global_idf = 1",
                &[],
            )
            .expect("LIMIT 0");
        assert!(lim0.rows.is_empty());
        assert_eq!(transport.stats_calls.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(transport.scatter_calls.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(transport.fetch_calls.load(AtomicOrdering::SeqCst), 0);

        // 2. Top-1 comes solely from node-1 (score 9.0): node-2 (token 202) and local (token 55)
        //    are non-winners and must be released without a fetch_by_locator call.
        let top1 = coord
            .execute_query(
                &mut local,
                "SELECT id, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 1 SETTINGS distributed_search_two_phase = 1",
                &[],
            )
            .expect("top 1");
        assert_eq!(top1.rows.len(), 1);
        assert_eq!(top1.rows[0][0], Value::UInt64(200));
        assert_eq!(*transport.fetched_tokens.lock().unwrap(), vec![101]);
        assert!(transport.released_tokens.lock().unwrap().contains(&202));
        assert!(local.released_local.lock().unwrap().contains(&55));

        // 3. OFFSET > total matches skips Phase-2 fetch and releases all leases.
        transport.fetched_tokens.lock().unwrap().clear();
        transport.released_tokens.lock().unwrap().clear();
        local.released_local.lock().unwrap().clear();
        let off = coord
            .execute_query(
                &mut local,
                "SELECT id, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 5 OFFSET 50 SETTINGS distributed_search_two_phase = 1",
                &[],
            )
            .expect("large offset");
        assert!(off.rows.is_empty());
        assert!(transport.fetched_tokens.lock().unwrap().is_empty());
        let released = transport.released_tokens.lock().unwrap().clone();
        assert!(released.contains(&101) && released.contains(&202));
        assert!(local.released_local.lock().unwrap().contains(&55));

        // 4. OOM in MergingScores aborts cleanly and releases every pinned lease.
        transport.released_tokens.lock().unwrap().clear();
        local.released_local.lock().unwrap().clear();
        let oom_err = coord
            .execute_query(
                &mut local,
                "SELECT id, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 2 SETTINGS max_query_memory = 1, distributed_search_two_phase = 1",
                &[],
            )
            .unwrap_err();
        assert_eq!(oom_err.error_code(), ErrorCode::QueryMemoryLimitExceeded);
        let released_oom = transport.released_tokens.lock().unwrap().clone();
        assert!(released_oom.contains(&101) && released_oom.contains(&202));
        assert!(local.released_local.lock().unwrap().contains(&55));

        // 5. Phase-1 error from node-2 aborts cleanly and releases node-1's + local's pinned leases.
        transport.released_tokens.lock().unwrap().clear();
        local.released_local.lock().unwrap().clear();
        transport.fail_node2.store(true, AtomicOrdering::SeqCst);
        let err = coord
            .execute_query(
                &mut local,
                "SELECT id, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 2 SETTINGS distributed_search_two_phase = 1",
                &[],
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
        assert!(transport.released_tokens.lock().unwrap().contains(&101));
        assert!(local.released_local.lock().unwrap().contains(&55));

        // 6. Static EXPLAIN renders TREE, TEXT, and JSON for distributed search plans.
        for (fmt, needle) in [
            ("", "Distributed Search Plan"),
            ("(FORMAT TEXT) ", "ScatterTopK"),
            (
                "(FORMAT JSON) ",
                "\"execution_mode\":\"distributed_search\"",
            ),
        ] {
            let ex = coord
                .execute_query(
                    &mut local,
                    &format!(
                        "EXPLAIN {fmt}SELECT id, body, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 2 SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 1"
                    ),
                    &[],
                )
                .expect("EXPLAIN");
            let text = ex
                .rows
                .iter()
                .map(|r| String::from_utf8_lossy(r[0].as_bytes().unwrap()).into_owned())
                .collect::<Vec<_>>()
                .join("\n");
            assert!(text.contains(needle), "missing {needle} in:\n{text}");
        }
    }

    #[test]
    fn huge_max_query_time_and_missing_local_table_with_bm25_global_idf_succeed() {
        struct RemoteOnlyTransport;
        impl NodeTransport for RemoteOnlyTransport {
            fn probe_status(&self, _: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
                Ok(NodeStatusInfo::default())
            }
            fn query(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn begin_insert(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<Box<dyn RemoteInsertStream>, Error> {
                unreachable!()
            }
            fn supports_search_rpc(&self) -> bool {
                true
            }
            fn search_term_stats(
                &self,
                _: &NodeEndpoint,
                _: &SearchTermStatsRequest,
            ) -> Result<SearchTermStatsResponse, Error> {
                Ok(SearchTermStatsResponse {
                    stats: vec![Some(Bm25TermStatsDto {
                        total_docs: 3,
                        total_field_tokens: 30,
                        term_doc_freqs: BTreeMap::from([("rust".to_owned(), 2)]),
                    })],
                })
            }
            fn search_scatter(
                &self,
                _: &NodeEndpoint,
                _: &SearchScatterRequest,
            ) -> Result<SearchScatterResponse, Error> {
                Ok(SearchScatterResponse {
                    snapshot_token: 0,
                    branches: vec![SearchScatterBranchResult {
                        branch_id: 0,
                        columns: vec!["id".to_owned(), "score".to_owned()],
                        types: vec![DataType::UInt64, DataType::Float64],
                        has_row_locator: false,
                        blocks: vec![make_block(
                            vec![DataType::UInt64, DataType::Float64],
                            vec![vec![Value::UInt64(9), Value::Float64(4.2)]],
                        )],
                    }],
                    wire_bytes: 32,
                })
            }
        }

        struct MissingLocalTable;
        impl LocalExecutor for MissingLocalTable {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _: &str) -> bool {
                false
            }
            fn table_def(&self, _: &str, _: &str) -> Option<TableDef> {
                None
            }
            fn query_local(&mut self, _: &str, _: &[Setting]) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn insert_local_tsv(&mut self, _: &str, _: &[u8], _: &[Setting]) -> Result<(), Error> {
                unreachable!()
            }
            fn collect_bm25_term_stats(
                &mut self,
                _: &str,
                table: &str,
                _: &[(String, String)],
            ) -> Result<Vec<Option<Bm25TermStats>>, Error> {
                Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {table}"),
                ))
            }
            fn execute_search_scatter(
                &mut self,
                _: &str,
                table: &str,
                _: &[SearchScatterBranch],
                _: &[Setting],
                _: Option<Arc<Bm25GlobalStats>>,
                _: bool,
                _: u64,
            ) -> Result<SearchScatterResponse, Error> {
                Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {table}"),
                ))
            }
        }

        let coord = NodeCoordinator::start(
            test_config_with_remote(&["node-1"]),
            "0.1.44",
            Arc::new(RemoteOnlyTransport),
            Arc::new(NoopDiskProbe),
            Arc::new(|_, _| {}),
        );
        let mut local = MissingLocalTable;
        // Huge `max_query_time` must not panic, and missing local table must succeed using remote shard.
        let sql = "SELECT id, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 5 SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 0, max_query_time = 10000000000000";
        let res = coord.execute_query(&mut local, sql, &[]).expect("search");
        assert_eq!(res.rows.len(), 1);
        assert_eq!(res.rows[0][0], Value::UInt64(9));
    }

    #[test]
    fn skipped_remote_shard_in_step_a_does_not_short_circuit_empty_corpus() {
        struct FailStatsServeScatterTransport {
            scatter_calls: AtomicUsize,
        }
        impl NodeTransport for FailStatsServeScatterTransport {
            fn probe_status(&self, _: &NodeEndpoint) -> Result<NodeStatusInfo, Error> {
                Ok(NodeStatusInfo::default())
            }
            fn query(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn begin_insert(
                &self,
                _: &NodeEndpoint,
                _: &str,
                _: &str,
                _: &str,
                _: &[Setting],
            ) -> Result<Box<dyn RemoteInsertStream>, Error> {
                unreachable!()
            }
            fn supports_search_rpc(&self) -> bool {
                true
            }
            fn search_term_stats(
                &self,
                _: &NodeEndpoint,
                _: &SearchTermStatsRequest,
            ) -> Result<SearchTermStatsResponse, Error> {
                Err(Error::new(ErrorCode::IoError, "transient disconnect"))
            }
            fn search_scatter(
                &self,
                _: &NodeEndpoint,
                _: &SearchScatterRequest,
            ) -> Result<SearchScatterResponse, Error> {
                self.scatter_calls.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(SearchScatterResponse::default())
            }
        }

        struct EmptyLocalShard {
            scatter_calls: AtomicUsize,
        }
        impl LocalExecutor for EmptyLocalShard {
            fn current_database(&self) -> &str {
                "default"
            }
            fn has_temporary_object(&self, _: &str) -> bool {
                false
            }
            fn table_def(&self, _: &str, _: &str) -> Option<TableDef> {
                Some(docs_table_def())
            }
            fn query_local(&mut self, _: &str, _: &[Setting]) -> Result<QueryResult, Error> {
                unreachable!()
            }
            fn insert_local_tsv(&mut self, _: &str, _: &[u8], _: &[Setting]) -> Result<(), Error> {
                unreachable!()
            }
            fn collect_bm25_term_stats(
                &mut self,
                _: &str,
                _: &str,
                _: &[(String, String)],
            ) -> Result<Vec<Option<Bm25TermStats>>, Error> {
                Ok(vec![Some(Bm25TermStats::default())])
            }
            fn execute_search_scatter(
                &mut self,
                _: &str,
                _: &str,
                _: &[SearchScatterBranch],
                _: &[Setting],
                _: Option<Arc<Bm25GlobalStats>>,
                _: bool,
                _: u64,
            ) -> Result<SearchScatterResponse, Error> {
                self.scatter_calls.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(SearchScatterResponse {
                    snapshot_token: 0,
                    branches: vec![SearchScatterBranchResult {
                        branch_id: 0,
                        columns: vec!["id".to_owned(), "score".to_owned()],
                        types: vec![DataType::UInt64, DataType::Float64],
                        has_row_locator: false,
                        blocks: Vec::new(),
                    }],
                    wire_bytes: 0,
                })
            }
        }

        let transport = Arc::new(FailStatsServeScatterTransport {
            scatter_calls: AtomicUsize::new(0),
        });
        let coord = NodeCoordinator::start(
            test_config_with_remote(&["node-1"]),
            "0.1.44",
            Arc::clone(&transport) as Arc<dyn NodeTransport>,
            Arc::new(NoopDiskProbe),
            Arc::new(|_, _| {}),
        );
        let mut local = EmptyLocalShard {
            scatter_calls: AtomicUsize::new(0),
        };
        let sql = "SELECT id, bm25(body, 'rust') AS score FROM docs ORDER BY score DESC LIMIT 5 SETTINGS bm25_global_idf = 1, distributed_search_two_phase = 0";
        let res = coord.execute_query(&mut local, sql, &[]).expect("search");
        assert!(res.rows.is_empty());
        // Step B must still run because Step A did not receive stats from every shard.
        assert_eq!(local.scatter_calls.load(AtomicOrdering::SeqCst), 1);
    }
}
